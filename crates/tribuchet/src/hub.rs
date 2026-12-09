//! `tribuchet hub`: scheduler and NAR relay, colocated with nix-daemon.
//!
//! - accepts build submissions from `attach` over a unix socket (gRPC/UDS)
//! - dedupes in-flight builds by scratch-output set; later identical
//!   submissions replay buffered events and then follow live
//! - queues per system type; submitters block until a worker is free
//! - serves the WorkerHub gRPC service over mTLS; workers dial in
//! - reads input store paths directly from local disk
//! - verifies output chunks against their manifest while relaying

#[cfg(test)]
mod bulk_tests;

use std::collections::HashMap;
#[cfg(test)]
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tonic::Status;

use crate::chunkio;

use crate::proto::{CancelBuild, HubMessage, RequestJob, hub_message, worker_message};
#[cfg(test)]
use crate::proto::{Register, WorkerMessage, attach_event};

mod chunkcache;
mod link;
#[cfg(test)]
mod loss_tests;
mod losses;
mod metrics;
mod placement;
mod producer;
mod record;
mod relay;
mod runs;
#[cfg(test)]
mod semantics;
mod serve;
mod state;
mod submit;
#[cfg(test)]
mod testlog;
mod worker_loop;
pub use serve::run;
#[cfg(test)]
use worker_loop::{route_loop, worker_loop};
#[cfg(test)]
mod build_timeout_tests;

use crate::errors::{Error, Result, chain};
use link::Pending;
use losses::{Dispatch, count, give_up};
use metrics::Metrics;
#[cfg(test)]
use placement::hand_over;
use placement::{Expected, Room, wake_all};
use record::Dispatched;
use relay::{Inbox, WorkerSession, run_job, send};
use state::{HubState, Job, WorkerCaps};

/// No worker message for this long tears the session down and fails
/// its builds: heartbeats flow every 30s, so silence means a dead
/// worker that would otherwise pin its builds (and dedupe keys) forever.
const WORKER_SILENCE_TIMEOUT: Duration = chunkio::SILENCE_TIMEOUT;
/// Losses of a started run (hub/losses.rs), and failures before an
/// assignment went out on a live session, that a build survives.
const MAX_JOB_ATTEMPTS: u32 = 3;
/// A loss in transport (hub/losses.rs) says nothing about the build:
/// such losses are counted apart, to this cap.
const MAX_TRANSPORT_LOSSES: u32 = 12;

/// In tailscale mode the hub asks tailscaled who the peer is on every
/// session and uses that as the worker name; mTLS mode trusts the
/// transport layer (only certs signed by our CA can connect) and the
/// self-reported name.
enum PeerAuth {
    Mtls,
    Tailscale {
        socket: PathBuf,
        allowed_tags: Vec<String>,
    },
}

struct WorkerSvc {
    state: Arc<HubState>,
    auth: Arc<PeerAuth>,
    pending: Pending,
}

/// Registers the worker's capabilities while alive; removes them on
/// drop so admission control tracks actual capacity.
struct CapsGuard {
    state: Arc<HubState>,
    id: u64,
    caps: WorkerCaps,
    room: Arc<Room>,
}

impl CapsGuard {
    fn new(state: Arc<HubState>, caps: WorkerCaps, room: Room) -> Self {
        let id = state.next_worker_id.fetch_add(1, Ordering::Relaxed);
        state.worker_caps.lock().unwrap().insert(id, caps.clone());
        let room = Arc::new(room);
        state.rooms.lock().unwrap().insert(id, room.clone());
        // Wake submissions waiting for a capable worker to appear.
        state.caps_changed.notify_waiters();
        state.regen_nix_config();
        Self {
            state,
            id,
            caps,
            room,
        }
    }
}

impl Drop for CapsGuard {
    fn drop(&mut self) {
        self.state.build_timeouts.lock().unwrap().remove(&self.id);
        self.state.worker_caps.lock().unwrap().remove(&self.id);
        self.state.rooms.lock().unwrap().remove(&self.id);
        wake_all(&self.state.rooms);
        self.state.held.lock().unwrap().remove(&self.id);
        self.state.listed.lock().unwrap().remove(&self.id);
        self.state.regen_nix_config();
        // Remember the platform so a build for it briefly waits for the
        // worker to reconnect instead of declining immediately.
        self.state.record_departed(self.caps.clone());
    }
}

/// What a build's Inbox is fed by: control, never waited on, and output
/// chunks, bounded so that a build slow to take them slows its worker.
type Inlet = (
    mpsc::UnboundedSender<worker_message::Msg>,
    mpsc::Sender<worker_message::Msg>,
);

/// Routes a worker session's messages to per-build inboxes so multiple
/// jobs share one session. Dropping the senders closes the job's inbox,
/// which it observes as the worker going away.
#[derive(Default, Clone)]
struct Router {
    builds: Arc<Mutex<HashMap<String, Routed>>>,
    /// The key of the build its session took and does not route yet.
    taking: Arc<Mutex<Option<String>>>,
    closed: Arc<AtomicBool>,
}

/// A build a session routes: its channel, and the milli-cores and
/// the bytes it was taken to use when the session took it, and when
/// it is expected to end (its dispatch and expected seconds), and the
/// key it is known by (Used::key).
struct Routed {
    inlet: Inlet,
    weight: u64,
    bytes: u64,
    ends: Option<Instant>,
    key: Option<String>,
}

impl Router {
    /// Route a build taken to use `weight` and `bytes`, expected to run
    /// `secs` from now, known by `key`: the session's take of it ends.
    fn register(
        &self,
        build_id: &str,
        (weight, bytes): (u64, u64),
        secs: Option<f64>,
        key: Option<String>,
    ) -> Inbox {
        let (ctl_tx, ctl) = mpsc::unbounded_channel();
        let (bulk_tx, bulk) = mpsc::channel(64);
        let inlet = (ctl_tx, bulk_tx);
        let ends = secs.map(|s| Instant::now() + Duration::from_secs_f64(s));
        let mut builds = self.builds.lock().unwrap();
        let routed = Routed {
            inlet,
            weight,
            bytes,
            ends,
            key,
        };
        builds.insert(build_id.to_string(), routed);
        self.taking.lock().unwrap().take();
        Inbox { ctl, bulk }
    }

    /// Hand `m` to its build: an output chunk once the build has room.
    async fn route(&self, m: worker_message::Msg) {
        let Some(id) = msg_build_id(&m).map(str::to_string) else {
            return;
        };
        // clone outside the lock: a send must not block other routing
        let inlet = self
            .builds
            .lock()
            .unwrap()
            .get(&id)
            .map(|b| b.inlet.clone());
        // send error = job already ended; drop the message
        match inlet {
            Some((_, bulk)) if matches!(m, worker_message::Msg::Chunk(_)) => {
                drop(bulk.send(m).await);
            }
            Some((ctl, _)) => drop(ctl.send(m)),
            None => tracing::warn!(id, "dropping worker message for unknown build"),
        }
    }

    fn unregister(&self, build_id: &str) {
        self.builds.lock().unwrap().remove(build_id);
    }

    fn close_all(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.builds.lock().unwrap().clear();
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

/// What the hub may still send one worker session. The worker alone
/// decides its capacity; the hub only takes off the assignments it sent
/// that a declaration had not counted yet.
#[derive(Default)]
struct Admission {
    /// Left of the worker's last declaration.
    free: u32,
    /// Builds handed to this session, each sent as one assignment.
    sent: u64,
    /// The one build `free` held beyond the worker's free slots at its
    /// last declaration. A worker that does not tell them has none.
    lookahead: Option<u32>,
    /// The last declaration's capacity and assignments, for the record.
    capacity: u32,
    assignments: Option<u64>,
}

impl Admission {
    /// What the record keeps of a dispatch, by the last declaration.
    fn dispatched(&self, resumed: bool, expected: Expected, cores: Option<u32>) -> Dispatched {
        Dispatched {
            resumed,
            capacity: self.capacity,
            assignments: self.assignments,
            free: self.free,
            sent: self.sent,
            expected,
            cores,
        }
    }

    /// A declaration replaces the count, less what it had not seen.
    /// A worker predating `assignments` sends none and its value
    /// stands as is, as before.
    fn declare(&mut self, r: &RequestJob) {
        let unseen = r
            .assignments
            .map_or(0, |seen| self.sent.saturating_sub(seen));
        self.free = r
            .capacity
            .saturating_sub(u32::try_from(unseen).unwrap_or(u32::MAX));
        self.lookahead = r.free_slots.map(|free| r.capacity.saturating_sub(free));
        (self.capacity, self.assignments) = (r.capacity, r.assignments);
    }

    /// Build slots with no build in them or on its way to them.
    fn idle(&self) -> Option<u32> {
        self.lookahead.map(|ahead| self.free.saturating_sub(ahead))
    }
}

fn msg_build_id(msg: &worker_message::Msg) -> Option<&str> {
    match msg {
        worker_message::Msg::Log(l) => Some(&l.build_id),
        worker_message::Msg::Result(r) => Some(&r.build_id),
        worker_message::Msg::Chunk(c) => Some(&c.build_id),
        worker_message::Msg::Resumed(r) => Some(&r.build_id),
        worker_message::Msg::Need(n) => Some(&n.build_id),
        worker_message::Msg::Started(s) => Some(&s.build_id),
        worker_message::Msg::Register(_)
        | worker_message::Msg::Heartbeat(_)
        | worker_message::Msg::RequestJob(_) => None,
    }
}

/// Run one dispatched job and settle it: finish, requeue, decline or fail.
/// `worker` is the session's id and worker name.
async fn supervise_job(
    state: Arc<HubState>,
    mut job: Job,
    router: Router,
    out_tx: mpsc::Sender<Result<HubMessage, Status>>,
    in_rx: Inbox,
    sess: Arc<WorkerSession>,
    admission: Arc<Mutex<Admission>>,
    worker: (u64, String),
) {
    let _running = state.metrics.running(&job.req.system);
    let mut dispatch = Dispatch::default();
    let res = run_job(&state, &job, &out_tx, worker.0, in_rx, sess, &mut dispatch).await;
    router.unregister(&job.id);
    if !dispatch.sent {
        // The worker will never count an assignment that was not sent.
        let mut a = admission.lock().unwrap();
        a.sent = a.sent.saturating_sub(1);
    }
    // run_job counts the build verdict. Only session/hub-side errors
    // reach the branches below.
    let Err(err) = res else {
        state.finish(&job).await;
        return;
    };
    // A worker that no longer lists a build it resumed lost it as much
    // as one whose session died, though the session lives on.
    let gone = matches!(err, Error::Unlisted);
    if matches!(err, Error::Relayed) {
        // A fresh run of a relayed producer: stopped before it staged.
        cancel(&out_tx, &job).await;
        let _ = producer::lost_relayed(&state, job, "staged afresh").await;
        return;
    }
    let err = chain(&err);
    let session_dead = gone || router.is_closed() || out_tx.is_closed();
    if session_dead && dispatch.sent {
        // What the dispatch said settles how its loss counts (losses.rs).
        let Some(job) = losses::lost(&state, job, &dispatch, gone, worker).await else {
            return;
        };
        tracing::warn!(id = job.id, "dispatch lost, requeueing build: {err}");
        Metrics::inc(&state.metrics.requeued);
        state.requeue(job).await;
        return;
    }
    let (why, lost) = if session_dead || !dispatch.sent {
        // Neither a dead session nor a failure before the worker saw the
        // assignment is a build verdict: requeue so this worker (by dedupe
        // key) or another one picks it up.
        match count(&mut job, session_dead) {
            Ok(()) => {
                tracing::warn!(id = job.id, "dispatch lost, requeueing build: {err}");
                Metrics::inc(&state.metrics.requeued);
                state.requeue(job).await;
                return;
            }
            Err(why) => (why, true),
        }
    } else {
        (err, false)
    };
    // The session may still be up and hold a half-staged or running
    // build for this id. Cancel frees that slot.
    cancel(&out_tx, &job).await;
    if let Some(job) = give_up(&state, job, why, lost).await {
        Metrics::inc(&state.metrics.requeued);
        state.requeue(job).await;
    }
}

/// Tell the worker to cancel `job`. A worker that does not hold the build
/// ignores it; a gone session holds nothing to cancel.
async fn cancel(out_tx: &mpsc::Sender<Result<HubMessage, Status>>, job: &Job) {
    let _ = send(
        out_tx,
        hub_message::Msg::Cancel(CancelBuild {
            build_id: job.id.clone(),
            dedupe_key: job.key.clone(),
        }),
    )
    .await;
}

#[cfg(test)]
mod tests;
