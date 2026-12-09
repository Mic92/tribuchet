//! Which session a queued build is left to: one with a build slot
//! free takes it before a worker with every slot busy stages it ahead,
//! and of those with a free slot the one whose builds, by the cores
//! and the memory builds of their names used, weigh least on its
//! cores or on its memory, whichever they fill more.

mod follows;
mod order;
mod used;
pub(super) use order::enqueue;
pub(super) use used::{Expected, Used, declared, name_of};

use std::cmp;
use std::collections::{BTreeMap, HashSet};
use std::future::poll_fn;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use tokio::sync::Notify;

use super::record::{Dispatched, cores};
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

/// What session `to` taking `job`, taken to use `e`, finds: how many
/// other sessions that serve it have an idle slot, its own load with
/// it in milli-cores and bytes, its memory and its cores.
pub(super) fn placed(
    rooms: &Rooms,
    to: u64,
    job: &Job,
    e: &Expected,
) -> (u64, (u64, u64), Option<u64>, Option<u32>) {
    let rooms = rooms.lock().unwrap();
    let idle = |r: &Room| r.admission.lock().unwrap().idle().unwrap_or(0) > 0;
    let serves = |r: &Room| r.caps.serves(&job.req.system, &job.features);
    let others = rooms.iter().filter(|(id, _)| **id != to);
    let others = others.filter(|(_, r)| idle(r) && serves(r)).count();
    let elsewhere = u64::try_from(others).unwrap_or(u64::MAX);
    let Some(room) = rooms.get(&to) else {
        return (elsewhere, (e.milli, e.bytes), None, None);
    };
    let builds = room.router.builds.lock().unwrap();
    let milli = builds.values().map(|b| b.weight);
    let bytes = builds.values().map(|b| b.bytes);
    let load = (
        milli.fold(e.milli, u64::saturating_add),
        bytes.fold(e.bytes, u64::saturating_add),
    );
    (elsewhere, load, room.memory, room.cores)
}

/// Log build `id`'s dispatch to `worker`: what it is taken to use and
/// from which runs, how many other sessions that serve it have an idle
/// slot, and the worker's size and load with it. A load of more memory
/// than the worker has is said so: nothing holds a build back for it.
pub(super) fn log_dispatch(id: &str, worker: &str, d: &Dispatched) {
    let e = &d.expected;
    let (load_milli, load_mem) = d.load;
    tracing::info!(
        id,
        worker,
        idle_elsewhere = d.idle_elsewhere,
        learned = e.level.name(),
        expect_mem = e.bytes,
        expect_cores = cores(e.milli),
        expect_secs = e.secs,
        oom_runs = e.oom,
        load_mem,
        load_cores = cores(load_milli),
        memory = d.memory,
        cores = d.cores,
        "dispatching build"
    );
    if let Some(memory) = d.memory.filter(|m| load_mem > *m) {
        tracing::info!(id, worker, load_mem, memory, "placed over predicted memory");
    }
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
        let e = self.used.expected_of(&job.req, job.sources.as_deref());
        let (more, bytes) = (e.milli, e.bytes);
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
