//! Which session a queued build is left to: one with a build slot
//! free takes it before a worker with every slot busy stages it ahead,
//! and of those with a free slot the one whose builds, by the cores
//! and the memory builds of their names used, weigh least on its
//! cores or on its memory, whichever they fill more.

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

use super::metrics::bytes_f64;
use super::{Admission, Job, Router, WorkerCaps};

/// What a scan by another session reads of one worker session.
pub(super) struct Room {
    admission: Arc<Mutex<Admission>>,
    caps: WorkerCaps,
    /// Holds the builds the session runs or is being sent.
    router: Router,
    /// What its worker registered, where that is a number of cores.
    cores: Option<u32>,
    /// And where that is a number of bytes its builds may use.
    memory: Option<u64>,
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
        memory: Option<u64>,
    ) -> Self {
        Self {
            admission,
            caps,
            router: router.clone(),
            cores: cores.filter(|c| *c > 0),
            memory: memory.filter(|m| *m > 0),
            handing: AtomicBool::new(false),
            wake: Notify::new(),
        }
    }
}

/// How builds of `a` on a size of `a_size` compare with builds of `b`
/// on `b_size`: milli-cores on milli-cores, or bytes on bytes.
pub(super) fn fuller((a, a_size): (u64, u64), (b, b_size): (u64, u64)) -> cmp::Ordering {
    let on = |builds: u64, size: u64| u128::from(builds) * u128::from(size);
    on(a, b_size).cmp(&on(b, a_size))
}

/// The least dominant share (Dominant Resource Fairness) among
/// `owners`, a build's clients: of the milli-cores and the bytes the
/// builds the sessions route hold for a client, over the sessions'
/// cores, registered or else their max-jobs, and their memory, the
/// larger part. A session whose worker registered no memory counts
/// none, in the total or in a share. 0 for no client.
pub(super) fn share(rooms: &Rooms, owners: &[Option<Arc<str>>]) -> f64 {
    let rooms = rooms.lock().unwrap();
    let mut total: (u64, u64) = (0, 0);
    let mut held: Vec<(u64, u64)> = vec![(0, 0); owners.len()];
    for room in rooms.values() {
        let memory = room.memory;
        total.0 += u64::from(room.cores.unwrap_or(room.caps.max_jobs).max(1)) * 1000;
        total.1 = total.1.saturating_add(memory.unwrap_or(0));
        for routed in room.router.builds.lock().unwrap().values() {
            for (owner, held) in owners.iter().zip(&mut held) {
                if routed.owners.contains(owner) {
                    held.0 += routed.weight;
                    held.1 = held.1.saturating_add(memory.map_or(0, |_| routed.bytes));
                }
            }
        }
    }
    let f = |n: u64| f64::from(u32::try_from(n).unwrap_or(u32::MAX));
    let frac = |x: f64, of: f64| if of > 0.0 { x / of } else { 0.0 };
    let dominant = |(milli, bytes): (u64, u64)| {
        let cores = frac(f(milli), f(total.0));
        cores.max(frac(bytes_f64(bytes), bytes_f64(total.1)))
    };
    held.into_iter()
        .map(dominant)
        .reduce(f64::min)
        .unwrap_or(0.0)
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
/// builds weigh in milli-cores and in bytes, with the builds this
/// scan left it.
struct Seat {
    room: Arc<Room>,
    asks: bool,
    idle: u32,
    builds: u64,
    bytes: u64,
}

/// One session's look at the queue. A session whose slots are all busy
/// leaves a build to one with an idle slot, and one with an idle slot
/// to one whose builds weigh less per core, where all with an idle
/// slot registered their cores, or less on its memory if that is the
/// more, where all registered that too. One whose worker does not
/// tell its idle slots keeps what it finds.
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
                    let bytes = builds.values().map(|b| b.bytes);
                    seats.push(Seat {
                        room: room.clone(),
                        asks: *id == asker,
                        idle: idle_of(room).unwrap_or(0),
                        builds: builds.values().map(|b| b.weight).sum(),
                        bytes: bytes.fold(0, u64::saturating_add),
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
        let bytes = self.used.peak(&job.req);
        let free = |s: &Seat| s.idle > 0 && s.room.caps.serves(&job.req.system, &job.features);
        let known = |s: &Seat| !free(s) || s.room.cores.is_some();
        let weigh = self.seats.iter().all(known);
        let sized = |s: &Seat| !free(s) || s.room.memory.is_some();
        let by_memory = self.seats.iter().all(sized);
        // With the build: milli-cores on those of its cores, or its
        // bytes on its memory where they are the larger part of it.
        let full = |s: &Seat, cores: u32| {
            let on_cores = (s.builds + more, u64::from(cores) * 1000);
            let memory = s.room.memory.filter(|_| by_memory);
            let on_memory = memory.map(|m| (s.bytes.saturating_add(bytes), m));
            let larger = |m| cmp::max_by(on_cores, m, |a, b| fuller(*a, *b));
            on_memory.map_or(on_cores, larger)
        };
        let order = |a: &Seat, b: &Seat| match (a.room.cores, b.room.cores) {
            (Some(a_cores), Some(b_cores)) if weigh => fuller(full(a, a_cores), full(b, b_cores)),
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
        seat.bytes = seat.bytes.saturating_add(bytes);
        seat.room.wake.notify_one();
        false
    }
}
