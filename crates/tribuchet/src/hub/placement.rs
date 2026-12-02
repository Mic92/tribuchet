//! Which session a queued build is left to: one with a build slot
//! free takes it before a worker with every slot busy stages it ahead,
//! and of those with a free slot the one whose builds, by the cores
//! builds of their names used, weigh least on its cores.

mod follows;
mod order;
mod used;
pub(super) use order::{Priority, enqueue};
pub(super) use used::Used;

use std::cmp;
use std::collections::{BTreeMap, HashSet};
use std::future::poll_fn;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use tokio::sync::Notify;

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
        }
    }
}

/// How builds of `a` milli-cores on `a_cores` cores compare with
/// builds of `b` on `b_cores`, in milli-cores per core.
pub(super) fn fuller((a, a_cores): (u64, u32), (b, b_cores): (u64, u32)) -> cmp::Ordering {
    let on = |builds: u64, cores: u32| u128::from(builds) * u128::from(cores);
    on(a, b_cores).cmp(&on(b, a_cores))
}

/// The least dominant share (Dominant Resource Fairness) among
/// `owners`, a build's clients: the milli-cores the builds the sessions
/// route hold for a client, over the sessions' cores, registered or else
/// their max-jobs. Cores are what a build is expected to use here. 0
/// for no client.
pub(super) fn share(rooms: &Rooms, owners: &[Option<Arc<str>>]) -> f64 {
    let rooms = rooms.lock().unwrap();
    let (mut total, mut held) = (0, vec![0; owners.len()]);
    for room in rooms.values() {
        total += u64::from(room.cores.unwrap_or(room.caps.max_jobs).max(1)) * 1000;
        for routed in room.router.builds.lock().unwrap().values() {
            for (owner, held) in owners.iter().zip(&mut held) {
                if routed.owners.contains(owner) {
                    *held += routed.weight;
                }
            }
        }
    }
    let f = |n: u64| f64::from(u32::try_from(n).unwrap_or(u32::MAX));
    let least = held.into_iter().min().filter(|_| total > 0);
    least.map_or(0.0, |least| f(least) / f(total))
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

/// A session as one scan counts it: its idle slots and what its
/// builds weigh in milli-cores, with the builds this scan left it.
struct Seat {
    room: Arc<Room>,
    asks: bool,
    idle: u32,
    builds: u64,
}

/// One session's look at the queue. A session whose slots are all busy
/// leaves a build to one with an idle slot, and one with an idle slot
/// to one whose builds weigh less per core, where all with an idle
/// slot registered their cores. One whose worker does not tell its idle
/// slots keeps what it finds.
pub(super) struct Scan<'a> {
    /// Keys the asking session holds: those builds are its own.
    own: Option<&'a HashSet<String>>,
    used: &'a Used,
    /// Empty unless the asking session tells its idle slots.
    seats: Vec<Seat>,
}

impl<'a> Scan<'a> {
    pub(super) fn new(
        rooms: &Rooms,
        used: &'a Used,
        asker: u64,
        own: Option<&'a HashSet<String>>,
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
                        builds: builds.values().map(|b| b.weight).sum(),
                    });
                }
            }
        }
        Self { own, used, seats }
    }

    /// Whether the asking session takes `job` if it comes to it. If
    /// not, the session it is left to is woken and has a slot less
    /// and a build more.
    pub(super) fn keeps(&mut self, job: &Job) -> bool {
        if self.own.is_some_and(|keys| keys.contains(&job.key)) {
            return true;
        }
        let more = self.used.expect(&job.req);
        let free = |s: &Seat| s.idle > 0 && s.room.caps.serves(&job.req.system, &job.features);
        let known = |s: &Seat| !free(s) || s.room.cores.is_some();
        let weigh = self.seats.iter().all(known);
        let order = |a: &Seat, b: &Seat| match (a.room.cores, b.room.cores) {
            (Some(a_cores), Some(b_cores)) if weigh => {
                fuller((a.builds + more, a_cores), (b.builds + more, b_cores))
            }
            _ => cmp::Ordering::Equal,
        };
        // Of equals the asker, then the first, which is the oldest.
        let seats = self.seats.iter_mut().filter(|s| free(s));
        let least = seats.min_by(|a, b| order(a, b).then(b.asks.cmp(&a.asks)));
        let Some(seat) = least.filter(|s| !s.asks) else {
            return true;
        };
        seat.idle -= 1;
        seat.builds += more;
        seat.room.wake.notify_one();
        false
    }
}
