//! Which session a queued build is left to: one with a build slot
//! free takes it before a worker with every slot busy stages it ahead,
//! and of those with a free slot the one where it would finish first:
//! its seconds by its name's runs and the worker's speed, times one
//! plus how full the worker would be; where those are not known, the
//! least full. Full is what its builds, by the cores and the memory
//! builds of their names used, weigh on its cores or on its memory,
//! whichever they fill more. A short build goes to the slowest workers
//! it fits on. A session whose worker declared a running-time limit
//! takes only builds it has the memory for (DESIGN.md, Scale & state).

mod speed;
mod used;
pub(super) use speed::quiet;
pub(super) use used::{Expected, Used, declared, name_of};

use std::cmp;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::poll_fn;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use super::{Admission, Job, Router, WorkerCaps};

/// How long a build waits for memory before a worker is kept for it
/// (Scan::keeps). Integration's value, not measured here.
pub(super) const AGE: Duration = Duration::from_mins(50);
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
    pub(super) router: Router,
    /// What its worker registered, where that is a number of cores.
    cores: Option<u32>,
    /// And the bytes its builds may use: 0 is full by memory.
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
            memory,
            handing: AtomicBool::new(false),
            wake: Notify::new(),
        }
    }
}

/// How builds of `a` on a size of `a_size` compare with builds of `b`
/// on `b_size`: milli-cores on milli-cores, or bytes on bytes. Builds
/// on a size of 0 are the fullest, unless there are none.
pub(super) fn fuller((a, a_size): (u64, u64), (b, b_size): (u64, u64)) -> cmp::Ordering {
    if a == 0 || b == 0 {
        return a.cmp(&b);
    }
    let on = |builds: u64, size: u64| u128::from(builds) * u128::from(size);
    on(a, b_size).cmp(&on(b, a_size))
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
    /// Its worker's speed factor, where it was compared with another.
    speed: Option<f64>,
    /// Its worker declared a running-time limit: it admits by memory.
    limited: bool,
    /// It holds a build, routed or left it by this scan.
    holds: bool,
    /// Each routed build's expected end and bytes.
    ends: Vec<(Option<Instant>, u64)>,
}

impl Seat {
    /// Whether it admits a build of `bytes`: its builds' bytes and these
    /// fit its memory, or it holds nothing and is the largest of the
    /// limited seats serving the build. One with no limit or no memory
    /// reported admits any.
    fn admits(&self, bytes: u64, largest: Option<u64>) -> bool {
        let fits = |m: u64| self.bytes.saturating_add(bytes) <= m;
        let alone = |m: u64| !self.holds && largest.is_none_or(|l| m >= l);
        !self.limited || self.room.memory.is_none_or(|m| fits(m) || alone(m))
    }

    /// When it is expected to have room for `bytes`, from `now`: as its
    /// builds end, by their expected ends, enough of them (all, for a
    /// build larger than it), and the bytes left beside it then. None
    /// where a build that must end has no expected end.
    fn frees(&self, bytes: u64, now: Instant) -> Option<(Instant, i128)> {
        let m = self.room.memory?;
        let routed: u64 = self.ends.iter().map(|e| e.1).sum();
        let mut need = i128::from(routed) + i128::from(bytes) - i128::from(m);
        let mut ends = self.ends.clone();
        ends.sort_by_key(|(end, _)| (end.is_none(), *end));
        let mut at = now;
        for (end, b) in ends {
            if need <= 0 {
                break;
            }
            at = at.max(end?);
            need -= i128::from(b);
        }
        Some((at, -need))
    }
}

/// A seat kept for a build that waited AGE: its shadow start
/// (Seat::frees; None, unknown) and the bytes left beside it then.
struct Kept {
    shadow: Option<Instant>,
    beside: i128,
}

impl Kept {
    /// Whether a later build of `bytes` expected to run `secs` may go
    /// first (EASY's backfill): only before the shadow start, and only if
    /// it ends by then or fits beside the kept build.
    fn backfills(&self, bytes: u64, secs: Option<f64>, now: Instant) -> bool {
        let ends = |s: Instant| secs.is_some_and(|x| now + Duration::from_secs_f64(x) <= s);
        (self.shadow.filter(|s| *s > now))
            .is_some_and(|s| ends(s) || i128::from(bytes) <= self.beside)
    }
}

/// How long a build of `unit` seconds at factor 1 takes on a worker
/// of factor `speed` it would fill to `used` of `size` (Scan::keeps'
/// `full`): its seconds there, times one plus that fullness.
#[allow(clippy::cast_precision_loss)]
fn finish(unit: f64, speed: f64, (used, size): (u64, u64)) -> f64 {
    unit / speed * (1.0 + used as f64 / size as f64)
}

/// One session's look at the queue. A session whose slots are all busy
/// leaves a build to one with an idle slot, and one with an idle slot
/// to one where it would finish sooner or whose builds weigh less per
/// core (`keeps`), where all with an idle slot registered their cores,
/// or less on its memory if that is the more, where all registered
/// that too. One whose worker does not tell its idle slots keeps what
/// it finds.
pub(super) struct Scan<'a> {
    /// Keys the asking session holds: those builds are its own.
    own: Option<&'a HashSet<String>>,
    used: &'a Used,
    /// Empty unless the asking session tells its idle slots.
    seats: Vec<Seat>,
    /// The keys of the builds sessions with a limit take or route.
    held: HashSet<String>,
    now: Instant,
    /// Seats kept by this scan, by index, for the builds that waited AGE.
    kept: HashMap<usize, Kept>,
}

impl<'a> Scan<'a> {
    /// `limits`: each session's declared running-time limit.
    pub(super) fn new(
        rooms: &Rooms,
        used: &'a Used,
        asker: u64,
        own: Option<&'a HashSet<String>>,
        limits: &HashMap<u64, Option<Duration>>,
        now: Instant,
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
                        speed: used.speed(&room.caps.name),
                        limited: limits.get(id).is_some_and(Option::is_some),
                        holds: !builds.is_empty(),
                        ends: builds.values().map(|b| (b.ends, b.bytes)).collect(),
                    });
                }
            }
        }
        let mut held = HashSet::new();
        let limited = |id: &u64| limits.get(id).is_some_and(Option::is_some);
        for room in rooms.iter().filter_map(|(id, r)| limited(id).then_some(r)) {
            let builds = room.router.builds.lock().unwrap();
            held.extend(builds.values().filter_map(|b| b.key.clone()));
            held.extend(room.router.taking.lock().unwrap().clone());
        }
        let kept = HashMap::new();
        Self {
            own,
            used,
            seats,
            held,
            now,
            kept,
        }
    }

    /// Whether the asking session takes `job` if it comes to it. If
    /// not, the session it is left to is woken and has a slot less
    /// and a build more; or, where no seat with an idle slot admits it
    /// (Seat::admits) nor the asker, it waits. Past AGE it keeps the
    /// limited seat serving it that has room for it soonest (frees; a
    /// tie, the oldest), one build to a seat, which takes later builds
    /// of this scan only as EASY's backfill (Mu'alem and Feitelson, 2001).
    pub(super) fn keeps(&mut self, job: &Job) -> bool {
        if self.own.is_some_and(|keys| keys.contains(&job.key)) {
            return true;
        }
        // A key with no measured success goes one build at a time.
        let key = Used::key(&job.req).filter(|_| !self.used.ran(&job.req));
        if key.is_some_and(|k| self.held.contains(&k)) {
            return false;
        }
        let more = self.used.expect(&job.req);
        let bytes = self.used.peak(&job.req);
        let secs = self.used.expected(&job.req).secs;
        let serves = |s: &Seat| s.room.caps.serves(&job.req.system, &job.features);
        // The largest of the seats serving it that admit by memory.
        let serving = self.seats.iter().filter(|s| s.limited && serves(s));
        let largest = serving.filter_map(|s| s.room.memory).max();
        let at = self.seats.iter().position(|s| s.asks);
        let kept = at.and_then(|i| self.kept.get(&i));
        if kept.is_some_and(|k| !k.backfills(bytes, secs, self.now)) {
            return false;
        }
        let free = |s: &Seat| s.idle > 0 && serves(s) && s.admits(bytes, largest);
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
                let milli = |(load, cores): (u64, u32)| (load, 1000 * u64::from(cores));
                match (unit, a.speed, b.speed) {
                    (Some(unit), Some(a_speed), Some(b_speed)) if unit < SHORT => {
                        let a_avoid = avoid(a_speed, a_load);
                        let b_avoid = avoid(b_speed, b_load);
                        a_avoid
                            .cmp(&b_avoid)
                            .then(fuller(milli(a_load), milli(b_load)))
                    }
                    (Some(unit), Some(a_speed), Some(b_speed)) => {
                        let (a_full, b_full) = (full(a, a_cores), full(b, b_cores));
                        finish(unit, a_speed, a_full).total_cmp(&finish(unit, b_speed, b_full))
                    }
                    _ => fuller(full(a, a_cores), full(b, b_cores)),
                }
            }
            _ => cmp::Ordering::Equal,
        };
        // Of equals the asker, then the first, which is the oldest.
        let seats = self.seats.iter_mut().filter(|s| free(s));
        let least = seats.min_by(|a, b| order(a, b).then(b.asks.cmp(&a.asks)));
        if let Some(seat) = least.filter(|s| !s.asks) {
            seat.idle -= 1;
            seat.builds += more;
            seat.bytes = seat.bytes.saturating_add(bytes);
            seat.holds = true;
            seat.room.wake.notify_one();
            return false;
        }
        if at.is_none_or(|i| self.seats[i].admits(bytes, largest)) {
            return true;
        }
        let aged = self.now.saturating_duration_since(job.queued_at) >= AGE;
        if aged {
            let fit = |m: u64| bytes <= m || Some(m) == largest;
            let fits = |s: &Seat| s.limited && serves(s) && s.room.memory.is_some_and(fit);
            let soonest = (self.seats.iter().enumerate())
                .filter(|(i, s)| fits(s) && !self.kept.contains_key(i))
                .map(|(i, s)| (s.frees(bytes, self.now), i))
                .min_by_key(|(start, i)| (start.is_none(), start.map(|s| s.0), *i));
            if let Some((start, i)) = soonest {
                let (shadow, beside) = start.map_or((None, 0), |(s, b)| (Some(s), b));
                self.kept.insert(i, Kept { shadow, beside });
            }
        }
        false
    }
}
