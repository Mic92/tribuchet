//! Which session a queued build is left to: one with a build slot
//! free takes it before a worker with every slot busy stages it ahead,
//! and of those with a free slot the one with the most cores a build.

use std::cmp;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::poll_fn;
use std::mem;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use tokio::sync::Notify;

use super::state::Replay;
use super::{Admission, Job, Router, WorkerCaps};

/// What a scan by another session reads of one worker session.
pub(super) struct Room {
    admission: Arc<Mutex<Admission>>,
    caps: WorkerCaps,
    /// Holds the builds the session runs or is being sent.
    router: Router,
    /// What its worker registered, where that is a number of cores.
    cores: Option<u32>,
    /// Its hand-over waits on a client: it takes nothing meanwhile.
    handing: AtomicBool,
    /// Stored, so that a wake sent while its loop is busy is not lost.
    pub(super) wake: Notify,
    /// The builds with a client a scan left away from it, or kept from
    /// it, only for its builds with no client, by id, until the
    /// clientless decider takes them.
    wants: Mutex<HashMap<String, Arc<Replay>>>,
}

/// The connected sessions by id: the oldest comes first.
pub(super) type Rooms = Mutex<BTreeMap<u64, Arc<Room>>>;

impl Room {
    pub(super) fn new(
        admission: Arc<Mutex<Admission>>,
        caps: WorkerCaps,
        router: &Router,
        cores: Option<u32>,
    ) -> Self {
        Self {
            admission,
            caps,
            router: router.clone(),
            cores: cores.filter(|c| *c > 0),
            handing: AtomicBool::new(false),
            wake: Notify::new(),
            wants: Mutex::default(),
        }
    }

    /// Whether its worker's last declaration left it a build to take.
    pub(super) fn has_free(&self) -> bool {
        self.admission.lock().unwrap().free > 0
    }

    /// The builds with a client that its builds with no client kept from
    /// it since the last call.
    pub(super) fn take_wants(&self) -> HashMap<String, Arc<Replay>> {
        mem::take(&mut *self.wants.lock().unwrap())
    }
}

/// How `a` builds on `a_cores` cores compare with `b` builds on
/// `b_cores`, each counting one build more, in builds per core.
pub(super) fn fuller((a, a_cores): (u64, u32), (b, b_cores): (u64, u32)) -> cmp::Ordering {
    let with_one_more = |builds: u64, cores: u32| (u128::from(builds) + 1) * u128::from(cores);
    with_one_more(a, b_cores).cmp(&with_one_more(b, a_cores))
}

/// Every session looks at the queue again.
pub(super) fn wake_all(rooms: &Rooms) {
    let rooms = rooms.lock().unwrap();
    for room in rooms.values() {
        room.wake.notify_one();
    }
}

/// Tell the clients of a build its session just took. While that
/// waits on a stalled client the session takes no further build, so
/// none is left to it and the others look again.
pub(super) async fn hand_over(rooms: &Rooms, room: &Room, publish: impl Future<Output = ()>) {
    let mut publish = pin!(publish);
    let first = poll_fn(|cx| Poll::Ready(publish.as_mut().poll(cx))).await;
    if first.is_pending() {
        room.handing.store(true, Ordering::SeqCst);
        wake_all(rooms);
        publish.await;
        room.handing.store(false, Ordering::SeqCst);
    }
}

/// A session as one scan counts it: its idle slots and its builds,
/// with the builds this scan left it.
struct Seat {
    room: Arc<Room>,
    asks: bool,
    idle: u32,
    builds: u64,
    /// Of its builds, those the clientless decider may give up.
    clientless: u64,
}

/// One session's look at the queue. A session whose slots are all busy
/// leaves a build to one with an idle slot, and one with an idle slot
/// to one with fewer builds per core, where all with an idle slot
/// registered their cores. One whose worker does not tell its idle
/// slots keeps what it finds.
pub(super) struct Scan<'a> {
    /// Keys the asking session holds: those builds are its own.
    own: Option<&'a HashSet<String>>,
    /// Empty unless the asking session tells its idle slots.
    seats: Vec<Seat>,
}

impl<'a> Scan<'a> {
    /// `open`: the builds the clientless decider may give up now.
    pub(super) fn new(
        rooms: &Rooms,
        asker: u64,
        own: Option<&'a HashSet<String>>,
        open: &HashSet<String>,
    ) -> Self {
        let rooms = rooms.lock().unwrap();
        let idle_of = |r: &Room| r.admission.lock().unwrap().idle();
        let mut seats = Vec::new();
        if rooms.get(&asker).is_some_and(|a| idle_of(a).is_some()) {
            for (id, room) in &*rooms {
                if !room.handing.load(Ordering::SeqCst) {
                    let builds = room.router.builds.lock().unwrap();
                    seats.push(Seat {
                        room: room.clone(),
                        asks: *id == asker,
                        idle: idle_of(room).unwrap_or(0),
                        builds: builds.len() as u64,
                        clientless: builds.keys().filter(|b| open.contains(*b)).count() as u64,
                    });
                }
            }
        }
        Self { own, seats }
    }

    /// Whether the asking session takes `job` if it comes to it. If
    /// not, the session it is left to is woken and has a slot less
    /// and a build more. A session with an idle slot that would take it
    /// were its builds with no client given up, and does not, wants it.
    pub(super) fn keeps(&mut self, job: &Job) -> bool {
        if self.own.is_some_and(|keys| keys.contains(&job.key)) {
            return true;
        }
        let free = |s: &Seat| s.idle > 0 && s.room.caps.serves(&job.req.system, &job.features);
        let known = |s: &Seat| !free(s) || s.room.cores.is_some();
        let weigh = self.seats.iter().all(known);
        let order = |a: &Seat, b: &Seat| match (a.room.cores, b.room.cores) {
            (Some(a_cores), Some(b_cores)) if weigh => {
                fuller((a.builds, a_cores), (b.builds, b_cores))
            }
            _ => cmp::Ordering::Equal,
        };
        // Of equals the asker, then the first, which is the oldest.
        let seats = self.seats.iter().enumerate().filter(|(_, s)| free(s));
        let least = seats.min_by(|(_, a), (_, b)| order(a, b).then(b.asks.cmp(&a.asks)));
        let least = least.map(|(i, _)| i);
        // A seat with an idle slot that would take the build were its
        // builds with no client given up, and does not, wants them given up.
        let freed = |s: &Seat, win: &Seat| match (s.room.cores, win.room.cores) {
            (Some(cores), Some(win_cores)) if weigh => {
                let without = s.builds.saturating_sub(s.clientless);
                fuller((without, cores), (win.builds, win_cores)).is_lt()
            }
            _ => false,
        };
        if let Some(win) = least.map(|i| &self.seats[i]) {
            for (i, s) in self.seats.iter().enumerate().filter(|(_, s)| free(s)) {
                if Some(i) != least && freed(s, win) {
                    let mut wants = s.room.wants.lock().unwrap();
                    wants.insert(job.id.clone(), job.replay.clone());
                }
            }
        }
        let Some(seat) = least.map(|i| &mut self.seats[i]).filter(|s| !s.asks) else {
            return true;
        };
        seat.idle -= 1;
        seat.builds += 1;
        seat.room.wake.notify_one();
        false
    }
}
