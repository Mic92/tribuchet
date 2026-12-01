//! Which session a queued build is left to: one with a build slot
//! free takes it before a worker with every slot busy stages it ahead.

use std::collections::{BTreeMap, HashSet};
use std::future::poll_fn;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use tokio::sync::Notify;

use super::{Admission, Job, WorkerCaps};

/// What a scan by another session reads of one worker session.
pub(super) struct Room {
    admission: Arc<Mutex<Admission>>,
    caps: WorkerCaps,
    /// Its hand-over waits on a client: it takes nothing meanwhile.
    handing: AtomicBool,
    /// Stored, so that a wake sent while its loop is busy is not lost.
    pub(super) wake: Notify,
}

/// The connected sessions by id: the oldest comes first.
pub(super) type Rooms = Mutex<BTreeMap<u64, Arc<Room>>>;

impl Room {
    pub(super) fn new(admission: Arc<Mutex<Admission>>, caps: WorkerCaps) -> Self {
        Self {
            admission,
            caps,
            handing: AtomicBool::new(false),
            wake: Notify::new(),
        }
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

/// One session's look at the queue. A session whose slots are all busy
/// leaves a build to one with an idle slot; any other keeps what it
/// finds, as does one whose worker does not tell its idle slots.
pub(super) struct Scan<'a> {
    /// Keys the asking session holds: those builds are its own.
    own: Option<&'a HashSet<String>>,
    /// Idle slots not yet counted against a build this scan left.
    idle: Vec<(Arc<Room>, u32)>,
}

impl<'a> Scan<'a> {
    pub(super) fn new(rooms: &Rooms, asker: u64, own: Option<&'a HashSet<String>>) -> Self {
        let rooms = rooms.lock().unwrap();
        let idle_of = |r: &Room| r.admission.lock().unwrap().idle();
        let mut idle = Vec::new();
        if rooms.get(&asker).is_some_and(|a| idle_of(a) == Some(0)) {
            for room in rooms.values() {
                if !room.handing.load(Ordering::SeqCst) {
                    idle.push((room.clone(), idle_of(room).unwrap_or(0)));
                }
            }
        }
        Self { own, idle }
    }

    /// Whether the asking session takes `job` if it comes to it. If
    /// not, the session it is left to has a slot less, and is woken if
    /// `wake`.
    pub(super) fn keeps(&mut self, job: &Job, wake: bool) -> bool {
        if self.own.is_some_and(|keys| keys.contains(&job.key)) {
            return true;
        }
        let serves = |r: &Room| r.caps.serves(&job.req.system, &job.features);
        let Some((room, slots)) = self.idle.iter_mut().find(|(r, n)| *n > 0 && serves(r)) else {
            return true;
        };
        *slots -= 1;
        if wake {
            room.wake.notify_one();
        }
        false
    }
}

/// How long after it was first passed over a build may be passed over
/// again: the woken session's time to take it, not a wait for room.
pub(super) const GRACE: Duration = Duration::from_secs(2);

impl Scan<'_> {
    /// Whether the asking session takes `job`: as `keeps` says until
    /// GRACE after the build was first passed over, and from then on
    /// always. A build passed over keeps when that first was; only that
    /// first pass wakes the session it is left to.
    pub(super) fn takes(&mut self, job: &mut Job) -> bool {
        let now = tokio::time::Instant::now().into_std();
        let over = |at| now.duration_since(at) >= GRACE;
        if job.deferred.is_some_and(over) {
            return true;
        }
        let keeps = self.keeps(job, job.deferred.is_none());
        if !keeps {
            job.deferred.get_or_insert(now);
        }
        keeps
    }
}
