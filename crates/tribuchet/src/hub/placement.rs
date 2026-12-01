//! Which session a queued build is left to: one with a build slot
//! free takes it before a worker with every slot busy stages it ahead,
//! and of those with a free slot the one where it would finish first
//! by its name's runs and the workers' speeds; where those are not
//! known, the one whose builds, by the cores builds of their names
//! used, weigh least on its cores. A short build goes to the slowest
//! workers it fits on.

mod speed;
mod used;
pub(super) use speed::quiet;
pub(super) use used::{Used, name_of};

use std::cmp;
use std::collections::{BTreeMap, HashSet};
use std::future::poll_fn;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Instant;

use tokio::sync::Notify;

use super::{Admission, Job, Router, WorkerCaps};

/// The seconds at factor 1 under which a build is short: it is left
/// to the slowest workers it fits on, which keeps the faster ones'
/// slots for longer builds. In one deployment the slower kind of
/// worker took, under 10 s, 0.67 to 1.01 times one faster worker's
/// time and 1.08 to 1.44 times another's.
const SHORT: f64 = 10.0;
/// Workers whose factor is at most this many times the slowest are
/// one tier. In that deployment the factors of one kind of machine
/// differed by about 1 %, those of its two kinds by 20 % or more.
const TIER: f64 = 1.1;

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
    /// Its worker's speed factor, where it was compared with another.
    speed: Option<f64>,
}

/// How long a build of `unit` seconds at factor 1 takes on a worker
/// of factor `speed` with `load` milli-cores on its cores: its
/// seconds there, times one plus how full that makes the worker.
fn finish(unit: f64, speed: f64, (load, cores): (u64, u32)) -> f64 {
    let load = f64::from(u32::try_from(load).unwrap_or(u32::MAX));
    unit / speed * (1.0 + load / (1000.0 * f64::from(cores)))
}

/// One session's look at the queue. A session whose slots are all busy
/// leaves a build to one with an idle slot, and one with an idle slot
/// to one where it would finish sooner or whose builds weigh less per
/// core (`keeps`), where all with an idle slot registered their cores.
/// One whose worker does not tell its idle slots keeps what it finds.
pub(super) struct Scan<'a> {
    /// Keys the asking session holds: those builds are its own.
    own: Option<&'a HashSet<String>>,
    used: &'a Used,
    /// Empty unless the asking session tells its idle slots.
    seats: Vec<Seat>,
    /// Why the last build it left was left, as its log line says.
    pub(super) why: &'static str,
    /// The builds it left at their first pass: id, to whom and why.
    pub(super) left: Vec<(String, String, &'static str)>,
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
                        speed: used.speed(&room.caps.name),
                    });
                }
            }
        }
        Self {
            own,
            used,
            seats,
            why: "",
            left: Vec::new(),
        }
    }

    /// Whether the asking session takes `job` if it comes to it. If
    /// not, the session it is left to is woken and has a slot less
    /// and a build more, and the leave is told in `left` if `first`.
    pub(super) fn keeps(&mut self, job: &Job, first: bool) -> bool {
        if self.own.is_some_and(|keys| keys.contains(&job.key)) {
            return true;
        }
        let more = self.used.expect(&job.req);
        let free = |s: &Seat| s.idle > 0 && s.room.caps.serves(&job.req.system, &job.features);
        let known = |s: &Seat| !free(s) || s.room.cores.is_some();
        let weigh = self.seats.iter().all(known);
        // The build's seconds, where every free session's worker has a
        // factor: the order is then by where it would finish first.
        let timed = |s: &Seat| !free(s) || s.speed.is_some();
        let unit = self.used.secs(&job.req);
        let unit = unit.filter(|_| weigh && self.seats.iter().all(timed));
        let factor = |s: &Seat| s.speed.filter(|_| free(s));
        let slowest = self.seats.iter().filter_map(factor);
        let slowest = slowest.fold(f64::INFINITY, f64::min);
        // A short build: not where the worker's builds with it exceed
        // its cores, not on a worker faster than the slowest tier.
        let avoid = |speed: f64, (load, cores): (u64, u32)| {
            (load > 1000 * u64::from(cores), speed > slowest * TIER)
        };
        let order = |a: &Seat, b: &Seat| match (a.room.cores, b.room.cores) {
            (Some(a_cores), Some(b_cores)) if weigh => {
                let (a_load, b_load) = ((a.builds + more, a_cores), (b.builds + more, b_cores));
                match (unit, a.speed, b.speed) {
                    (Some(unit), Some(a_speed), Some(b_speed)) if unit < SHORT => {
                        let a_avoid = avoid(a_speed, a_load);
                        let b_avoid = avoid(b_speed, b_load);
                        a_avoid.cmp(&b_avoid).then(fuller(a_load, b_load))
                    }
                    (Some(unit), Some(a_speed), Some(b_speed)) => {
                        finish(unit, a_speed, a_load).total_cmp(&finish(unit, b_speed, b_load))
                    }
                    _ => fuller(a_load, b_load),
                }
            }
            _ => cmp::Ordering::Equal,
        };
        // Of equals the asker, then the first, which is the oldest.
        let seats = self.seats.iter().enumerate().filter(|(_, s)| free(s));
        let least = seats.min_by(|(_, a), (_, b)| order(a, b).then(b.asks.cmp(&a.asks)));
        let Some((at, seat)) = least.filter(|(_, s)| !s.asks) else {
            return true;
        };
        // What of the order put it before the asker's own seat.
        let sized = |s: &Seat| s.speed.zip(s.room.cores);
        self.why = match self.seats.iter().find(|s| s.asks).filter(|s| free(s)) {
            None => "an idle agent",
            Some(mine) => match (unit, sized(seat), sized(mine)) {
                (Some(unit), Some((its, cores)), Some((my, my_cores))) if unit < SHORT => {
                    let it = avoid(its, (seat.builds + more, cores));
                    let me = avoid(my, (mine.builds + more, my_cores));
                    if it.0 != me.0 {
                        "it fits"
                    } else if it.1 != me.1 {
                        "a slower worker's tier"
                    } else {
                        "less full"
                    }
                }
                (Some(_), Some(_), Some(_)) => "it finishes first",
                _ => "less full",
            },
        };
        if first {
            let to = seat.room.caps.name.clone();
            self.left.push((job.id.clone(), to, self.why));
        }
        let seat = &mut self.seats[at];
        seat.idle -= 1;
        seat.builds += more;
        seat.room.wake.notify_one();
        false
    }
}

impl Scan<'_> {
    /// Whether the asking session takes `job`, as `keeps` says. A build
    /// passed over keeps when it first was since it queued, and only
    /// that first pass is told in `left`.
    pub(super) fn takes(&mut self, job: &mut Job) -> bool {
        let keeps = self.keeps(job, job.deferred.is_none());
        if !keeps {
            job.deferred.get_or_insert_with(Instant::now);
        }
        keeps
    }
}
