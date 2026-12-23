//! `tribuchet hub`: scheduler and NAR relay, colocated with nix-daemon.
//!
//! - accepts build submissions from `attach` over a unix socket (gRPC/UDS)
//! - dedupes in-flight builds by scratch-output set; later identical
//!   submissions replay buffered events and then follow live
//! - queues per system type; submitters block until a worker is free
//! - serves the WorkerHub gRPC service over mTLS; workers dial in
//! - reads input store paths directly from local disk
//! - verifies output chunks against their manifest while relaying

use std::collections::{HashMap, HashSet};
use std::mem;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::TcpConnectInfo;
use tonic::{Request, Response, Status, Streaming};

use crate::proto::worker_hub_server::WorkerHub;
use crate::tailscale;

use crate::proto::{
    CancelBuild, HubMessage, Register, RequestJob, WorkerMessage, attach_event, hub_message,
    worker_message,
};

#[cfg(test)]
mod abandon_tests;
mod chunkcache;
#[cfg(test)]
mod clientless_tests;
mod metrics;
mod placement;
mod record;
mod relay;
mod serve;
mod state;
mod submit;
#[cfg(test)]
mod testlog;
pub use serve::run;
#[cfg(test)]
mod build_timeout_tests;

use crate::errors::{Result, chain};
use metrics::Metrics;
use placement::{Room, Used, hand_over, wake_all};
use record::{Dispatched, Of};
use relay::{WorkerSession, run_job, send};
use state::{HubState, Job, WorkerCaps};

/// No worker message for this long tears the session down and fails
/// its builds: heartbeats flow every 30s, so silence means a dead
/// worker that would otherwise pin its builds (and dedupe keys) forever.
const WORKER_SILENCE_TIMEOUT: Duration = Duration::from_mins(3);
/// A worker-session loss requeues a job at most this many times.
const MAX_JOB_ATTEMPTS: u32 = 3;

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
        self.state.regen_nix_config();
        // Remember the platform so a build for it briefly waits for the
        // worker to reconnect instead of declining immediately.
        self.state.record_departed(self.caps.clone());
    }
}

/// Routes the single worker stream to per-build channels so multiple
/// jobs share one session. Dropping a sender closes the job's receiver,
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
    tx: mpsc::Sender<worker_message::Msg>,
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
    ) -> mpsc::Receiver<worker_message::Msg> {
        let (tx, rx) = mpsc::channel(64);
        let ends = secs.map(|s| Instant::now() + Duration::from_secs_f64(s));
        let mut builds = self.builds.lock().unwrap();
        let routed = Routed {
            tx,
            weight,
            bytes,
            ends,
            key,
        };
        builds.insert(build_id.to_string(), routed);
        self.taking.lock().unwrap().take();
        rx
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
        worker_message::Msg::Register(_)
        | worker_message::Msg::Heartbeat(_)
        | worker_message::Msg::RequestJob(_) => None,
    }
}

/// Demux worker messages to their builds and enforce the session-wide
/// silence deadline; closes every build channel on the way out.
async fn route_loop(
    mut in_rx: mpsc::Receiver<WorkerMessage>,
    router: Router,
    admission: Arc<Mutex<Admission>>,
    state: Arc<HubState>,
    worker: u64,
) {
    loop {
        let m = match tokio::time::timeout(WORKER_SILENCE_TIMEOUT, in_rx.recv()).await {
            Err(_) => {
                tracing::warn!(
                    "worker sent nothing for {}s; assuming it is dead",
                    WORKER_SILENCE_TIMEOUT.as_secs()
                );
                break;
            }
            Ok(None) => break,
            Ok(Some(WorkerMessage { msg: Some(m) })) => m,
            Ok(Some(WorkerMessage { msg: None })) => continue,
        };
        state
            .metrics
            .count_msg(relay::msg_name(&m), m.encoded_len());
        if let worker_message::Msg::RequestJob(r) = &m {
            admission.lock().unwrap().declare(r);
            state.notify.notify_waiters();
            wake_all(&state.rooms);
            continue;
        }
        if let worker_message::Msg::Heartbeat(h) = &m {
            let keys: HashSet<String> = h.resumable_keys.iter().cloned().collect();
            state.held.lock().unwrap().insert(worker, keys);
            let changed = h.max_jobs.is_some_and(|jobs| {
                let mut caps = state.worker_caps.lock().unwrap();
                caps.get_mut(&worker)
                    .is_some_and(|c| mem::replace(&mut c.max_jobs, jobs) != jobs)
            });
            if changed {
                state.regen_nix_config();
            }
        }
        let Some(id) = msg_build_id(&m).map(str::to_string) else {
            continue;
        };
        // clone outside the lock: a send must not block other routing
        let tx = router.builds.lock().unwrap().get(&id).map(|b| b.tx.clone());
        if let Some(tx) = tx {
            // send error = job already ended; drop the message
            drop(tx.send(m).await);
        } else {
            tracing::warn!(id, "dropping worker message for unknown build");
        }
    }
    router.close_all();
}

#[tonic::async_trait]
impl WorkerHub for WorkerSvc {
    type SessionStream = ReceiverStream<Result<HubMessage, Status>>;

    async fn session(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        let remote = request
            .extensions()
            .get::<TcpConnectInfo>()
            .and_then(|i| i.remote_addr);
        let mut inbound = request.into_inner();
        let Some(WorkerMessage {
            msg: Some(worker_message::Msg::Register(mut register)),
        }) = inbound.message().await?
        else {
            return Err(Status::invalid_argument("first message must be Register"));
        };
        if let PeerAuth::Tailscale {
            socket,
            allowed_tags,
        } = self.auth.as_ref()
        {
            let Some(addr) = remote else {
                return Err(Status::unauthenticated("no peer address"));
            };
            let who = tailscale::whois(socket, addr).await.map_err(|e| {
                tracing::warn!(%addr, "tailscale whois failed: {}", chain(&e));
                Status::unauthenticated("peer is not on the tailnet")
            })?;
            if !allowed_tags.is_empty() && !who.tags.iter().any(|t| allowed_tags.contains(t)) {
                tracing::warn!(
                    node = who.node_name,
                    tags = ?who.tags,
                    "rejecting worker without an allowed tailscale tag"
                );
                return Err(Status::permission_denied(
                    "tailscale node tag not in tailscale-allowed-tags",
                ));
            }
            // The tailnet-asserted name is authoritative; the worker's
            // self-reported one would let any tailnet peer impersonate
            // another in logs and metrics.
            register.worker_name = who.node_name;
        }
        tracing::info!(
            worker = register.worker_name,
            caps = ?register.caps,
            cores = register.cores,
            build_memory = register.build_memory,
            "worker registered"
        );

        let (out_tx, out_rx) = mpsc::channel::<Result<HubMessage, Status>>(64);
        let (in_tx, in_rx) = mpsc::channel::<WorkerMessage>(64);
        tokio::spawn(async move {
            while let Ok(Some(m)) = inbound.message().await {
                if in_tx.send(m).await.is_err() {
                    break;
                }
            }
        });
        tokio::spawn(worker_loop(self.state.clone(), register, out_tx, in_rx));
        Ok(Response::new(ReceiverStream::new(out_rx)))
    }
}

/// Note what worker session `worker_id` registered for later dispatches:
/// its build time limit, the builds it holds and its admission.
fn enrol(state: &HubState, worker_id: u64, register: &Register, adm: &Arc<Mutex<Admission>>) {
    let limit = register.build_timeout_secs.map(Duration::from_secs);
    state
        .build_timeouts
        .lock()
        .unwrap()
        .insert(worker_id, limit);
    state
        .held
        .lock()
        .unwrap()
        .insert(worker_id, register.resumable_keys.iter().cloned().collect());
    // Read by the clientless decider: a session with a free slot takes
    // a build it serves, which then waits for no other's slot.
    let free = &state.clientless.free;
    free.lock().unwrap().insert(worker_id, adm.clone());
}

async fn worker_loop(
    state: Arc<HubState>,
    register: Register,
    out_tx: mpsc::Sender<Result<HubMessage, Status>>,
    in_rx: mpsc::Receiver<WorkerMessage>,
) {
    let caps = WorkerCaps {
        name: register.worker_name.clone(),
        connected_at: Instant::now(),
        systems: register
            .caps
            .iter()
            .map(|c| (c.system.clone(), c.features.iter().cloned().collect()))
            .collect(),
        max_jobs: register.max_jobs,
    };
    let admission = Arc::new(Mutex::new(Admission::default()));
    let router = Router::default();
    let (cores, memory) = (register.cores, register.build_memory);
    let room = Room::new(admission.clone(), caps.clone(), &router, cores, memory);
    let caps_guard = CapsGuard::new(state.clone(), caps.clone(), room);
    // Builds this worker still holds from before a hub restart; jobs
    // with these keys go to it regardless of capacity (their slots are
    // already occupied by them).
    let worker_id = caps_guard.id;
    enrol(&state, worker_id, &register, &admission);
    let mut route = tokio::spawn(route_loop(
        in_rx,
        router.clone(),
        admission.clone(),
        state.clone(),
        worker_id,
    ));
    let sess = Arc::new(WorkerSession::new());

    'outer: loop {
        let (job, resumed) = loop {
            if out_tx.is_closed() || route.is_finished() {
                break 'outer;
            }
            // resumed builds already occupy their slot on the worker
            if let Some(job) = state.take_job_by_key(&caps, worker_id).await {
                admission.lock().unwrap().sent += 1;
                break (job, true);
            }
            let free = admission.lock().unwrap().free;
            if free > 0
                && let Some(job) = state.take_job(&caps, worker_id).await
            {
                let mut a = admission.lock().unwrap();
                a.free = a.free.saturating_sub(1);
                a.sent += 1;
                break (job, false);
            }
            // notify_waiters() wakes only current waiters; the timeout
            // closes the race between checking the queue and awaiting.
            tokio::select! {
                () = state.notify.notified() => {}
                () = caps_guard.room.wake.notified() => {}
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = &mut route => break 'outer,
            }
        };
        tracing::info!(
            id = job.id,
            worker = register.worker_name,
            "dispatching build"
        );
        let (expected, k) = (state.used.expected(&job.req), Used::key(&job.req));
        let dispatched = {
            let a = admission.lock().unwrap();
            Dispatched {
                resumed,
                capacity: a.capacity,
                assignments: a.assignments,
                free: a.free,
                sent: a.sent,
                expected,
                cores: register.cores,
            }
        };
        let (of, worker) = (Of::new(&job), &register.worker_name);
        state.record.dispatch(&job.req, &of, worker, &dispatched);
        // Tell the attach client where its build runs.
        let told = attach_event::Event::Dispatched(register.worker_name.clone());
        let told = job.replay.publish(told);
        hand_over(&state.rooms, &caps_guard.room, told).await;
        state
            .metrics
            .observe_queue(&job.req.system, job.queued_at.elapsed());
        let in_rx = router.register(&job.id, (expected.milli, expected.bytes), expected.secs, k);
        wake_all(&state.rooms);
        tokio::spawn(supervise_job(
            state.clone(),
            job,
            router.clone(),
            out_tx.clone(),
            in_rx,
            (sess.clone(), admission.clone()),
            (worker_id, resumed),
        ));
    }
    // Builds in flight fail through their closed router channels.
    route.abort();
    router.close_all();
    state.clientless.free.lock().unwrap().remove(&worker_id);
    drop(caps_guard);
    state.fail_unservable().await;
    tracing::info!(worker = register.worker_name, "worker disconnected");
}

/// Run one dispatched job and settle it: finish, requeue or fail.
/// `session`: the worker session's id, and whether it took the job back
/// by key.
async fn supervise_job(
    state: Arc<HubState>,
    job: Job,
    router: Router,
    out_tx: mpsc::Sender<Result<HubMessage, Status>>,
    in_rx: mpsc::Receiver<worker_message::Msg>,
    (sess, admission): (Arc<WorkerSession>, Arc<Mutex<Admission>>),
    session: (u64, bool),
) {
    let _running = state.metrics.running(&job.req.system);
    let listed = state.list_dispatch(&job, session.0, session.1);
    let mut dispatched = false;
    let res = run_job(&state, &job, &out_tx, in_rx, sess, &mut dispatched).await;
    // Before a requeue lists the build again elsewhere.
    drop(listed);
    router.unregister(&job.id);
    if !dispatched {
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
    let err = chain(&err);
    // Neither a dead session nor a failure before the worker saw the
    // assignment is a build verdict: requeue so this worker (by dedupe
    // key) or another one picks it up.
    let session_dead = router.is_closed() || out_tx.is_closed();
    if (session_dead || !dispatched) && job.attempts < MAX_JOB_ATTEMPTS {
        tracing::warn!(id = job.id, "dispatch lost, requeueing build: {err}");
        Metrics::inc(&state.metrics.requeued);
        state.requeue(job).await;
    } else {
        tracing::warn!(id = job.id, "build failed: {err}");
        Metrics::inc(&state.metrics.failed);
        // The session is still up and may hold a half-staged or
        // running build for this id. Cancel frees that slot.
        let _ = send(
            &out_tx,
            hub_message::Msg::Cancel(CancelBuild {
                build_id: job.id.clone(),
                dedupe_key: job.key.clone(),
            }),
        )
        .await;
        job.replay.publish(attach_event::Event::Error(err)).await;
        state.finish(&job).await;
    }
}

#[cfg(test)]
mod tests;
