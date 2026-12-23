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
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::TcpConnectInfo;
use tonic::{Request, Response, Status, Streaming};

use crate::proto::worker_hub_server::WorkerHub;
use crate::tailscale;

use crate::proto::{
    CancelBuild, HubMessage, Register, WorkerMessage, attach_event, hub_message, worker_message,
};

mod chunkcache;
#[cfg(test)]
mod loss_tests;
mod losses;
mod metrics;
mod relay;
mod serve;
mod state;
mod submit;
#[cfg(test)]
mod testlog;
pub use serve::run;

use crate::errors::{Result, chain};
use crate::proto::DECLINE_EXIT_CODE;
use losses::Dispatch;
use metrics::Metrics;
use relay::{WorkerSession, run_job, send};
use state::{HubState, Job, WorkerCaps};

/// No worker message for this long tears the session down and fails
/// its builds: heartbeats flow every 30s, so silence means a dead
/// worker that would otherwise pin its builds (and dedupe keys) forever.
const WORKER_SILENCE_TIMEOUT: Duration = Duration::from_mins(3);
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
}

/// Registers the worker's capabilities while alive; removes them on
/// drop so admission control tracks actual capacity.
struct CapsGuard {
    state: Arc<HubState>,
    id: u64,
    caps: WorkerCaps,
}

impl CapsGuard {
    fn new(state: Arc<HubState>, caps: WorkerCaps) -> Self {
        let id = state.next_worker_id.fetch_add(1, Ordering::Relaxed);
        state.worker_caps.lock().unwrap().insert(id, caps.clone());
        // Wake submissions waiting for a capable worker to appear.
        state.caps_changed.notify_waiters();
        state.regen_nix_config();
        Self { state, id, caps }
    }
}

impl Drop for CapsGuard {
    fn drop(&mut self) {
        self.state.worker_caps.lock().unwrap().remove(&self.id);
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
    builds: Arc<Mutex<HashMap<String, mpsc::Sender<worker_message::Msg>>>>,
    closed: Arc<AtomicBool>,
}

impl Router {
    fn register(&self, build_id: &str) -> mpsc::Receiver<worker_message::Msg> {
        let (tx, rx) = mpsc::channel(64);
        self.builds.lock().unwrap().insert(build_id.to_string(), tx);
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

/// Demux worker messages to their builds and enforce the session-wide
/// silence deadline; closes every build channel on the way out.
async fn route_loop(
    mut in_rx: mpsc::Receiver<WorkerMessage>,
    router: Router,
    capacity: Arc<AtomicU32>,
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
            capacity.store(r.capacity, Ordering::SeqCst);
            state.notify.notify_waiters();
            continue;
        }
        if let worker_message::Msg::Heartbeat(h) = &m {
            let keys: HashSet<String> = h.resumable_keys.iter().cloned().collect();
            state.held.lock().unwrap().insert(worker, keys);
        }
        let Some(id) = msg_build_id(&m).map(str::to_string) else {
            continue;
        };
        // clone outside the lock: a send must not block other routing
        let tx = router.builds.lock().unwrap().get(&id).cloned();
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
    let caps_guard = CapsGuard::new(state.clone(), caps.clone());
    let router = Router::default();
    // Builds this worker still holds from before a hub restart; jobs
    // with these keys go to it regardless of capacity (their slots are
    // already occupied by them).
    let worker_id = caps_guard.id;
    state
        .held
        .lock()
        .unwrap()
        .insert(worker_id, register.resumable_keys.iter().cloned().collect());
    // The worker's last declared free capacity, decremented per
    // dispatch until its next declaration replaces it.
    let capacity = Arc::new(AtomicU32::new(0));
    let mut route = tokio::spawn(route_loop(
        in_rx,
        router.clone(),
        capacity.clone(),
        state.clone(),
        worker_id,
    ));
    let sess = Arc::new(WorkerSession::new());

    'outer: loop {
        let job = loop {
            if out_tx.is_closed() || route.is_finished() {
                break 'outer;
            }
            let name = &register.worker_name;
            // resumed builds already occupy their slot on the worker
            if let Some(job) = state.take_job_by_key(&caps, worker_id).await {
                let Some(job) = losses::settle(&state, job, name, true).await else {
                    continue;
                };
                break job;
            }
            if capacity.load(Ordering::SeqCst) > 0
                && let Some(job) = state.take_job(&caps, worker_id).await
            {
                let Some(job) = losses::settle(&state, job, name, false).await else {
                    continue;
                };
                capacity.fetch_sub(1, Ordering::SeqCst);
                break job;
            }
            // notify_waiters() wakes only current waiters; the timeout
            // closes the race between checking the queue and awaiting.
            tokio::select! {
                () = state.notify.notified() => {}
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = &mut route => break 'outer,
            }
        };
        tracing::info!(
            id = job.id,
            worker = register.worker_name,
            "dispatching build"
        );
        // Tell the attach client where its build runs.
        job.replay
            .publish(attach_event::Event::Dispatched(
                register.worker_name.clone(),
            ))
            .await;
        state
            .metrics
            .observe_queue(&job.req.system, job.queued_at.elapsed());
        let in_rx = router.register(&job.id);
        tokio::spawn(supervise_job(
            state.clone(),
            job,
            router.clone(),
            out_tx.clone(),
            in_rx,
            sess.clone(),
            (worker_id, register.worker_name.clone()),
        ));
    }
    // Builds in flight fail through their closed router channels.
    route.abort();
    router.close_all();
    drop(caps_guard);
    state.fail_unservable().await;
    tracing::info!(worker = register.worker_name, "worker disconnected");
}

/// Count a lost dispatch of `job`, in `transport` or against the attempt
/// cap; past that count's cap, why the build is given up.
fn count(job: &mut Job, transport: bool) -> Result<(), String> {
    let (n, cap, how) = if transport {
        (
            &mut job.transport_losses,
            MAX_TRANSPORT_LOSSES,
            "in transport",
        )
    } else {
        (&mut job.attempts, MAX_JOB_ATTEMPTS, "without a resume")
    };
    *n += 1;
    if *n <= cap {
        return Ok(());
    }
    Err(format!("build lost {n} times {how}"))
}

/// Give up a build lost too often (`lost`), or one the hub cannot carry:
/// neither is the build's own outcome, so each client whose own Nix
/// builds it (canLocal) gets it back. One with network is not declined,
/// which would build it in the client host's network: it fails with
/// `why`. The other clients of a build first lost past a cap wait on, the
/// build kept for them (Some) to run again; at its next loss past a cap,
/// or when the hub cannot carry it, they fail with `why`.
async fn give_up(state: &HubState, job: Job, why: String, lost: bool) -> Option<Job> {
    // The answer is decided at one instant: a client that comes after
    // starts a build of its own (Replay::decide).
    if job.req.fixed_output {
        job.replay.decide(Vec::new(), false, false).await;
    } else {
        let keep = lost && first_past_a_cap(&job);
        let waiting = decline(state, &job, &why, keep).await;
        if waiting > 0 && keep {
            tracing::warn!(id = job.id, waiting, "{why}; its other clients wait on");
            return Some(job);
        }
        if waiting == 0 {
            state.finish(&job).await;
            return None;
        }
    }
    tracing::warn!(id = job.id, "build failed: {why}");
    Metrics::inc(&state.metrics.failed);
    job.replay.publish(attach_event::Event::Error(why)).await;
    state.finish(&job).await;
    None
}

/// The loss just counted took `job` past a cap for the first time: one
/// count is one over its cap and the other within its own. A build kept
/// for its other clients runs again with both counts, so its next loss
/// past a cap fails it.
fn first_past_a_cap(job: &Job) -> bool {
    let attempts = job.attempts.saturating_sub(MAX_JOB_ATTEMPTS);
    let transport = job.transport_losses.saturating_sub(MAX_TRANSPORT_LOSSES);
    attempts + transport == 1
}

/// Hand a build back for `why` to each client whose own Nix builds it,
/// as one no worker serves is: a lost run, or the hub's own failure, is
/// no outcome of the build. Their output transfers are dropped first.
/// How many other clients still wait; they are kept if `keep`.
async fn decline(state: &HubState, job: &Job, why: &str, keep: bool) -> usize {
    let restarts = job.req.outputs.values();
    let mut events: Vec<_> = (restarts.cloned())
        .map(attach_event::Event::OutputRestart)
        .collect();
    let log = format!("tribuchet: {why}; declining it\n");
    events.push(attach_event::Event::Log(log.into_bytes()));
    events.push(attach_event::Event::ExitCode(DECLINE_EXIT_CODE));
    let (declined, waiting) = job.replay.decide(events, true, keep).await;
    // Counted as before when no other client waits, a decline of no one.
    if declined > 0 || waiting == 0 {
        tracing::warn!(id = job.id, declined, "build declined: {why}");
        Metrics::inc(&state.metrics.declined);
    }
    waiting
}

/// Run one dispatched job and settle it: finish, requeue, decline or fail.
/// `worker` is the session's id and worker name.
async fn supervise_job(
    state: Arc<HubState>,
    mut job: Job,
    router: Router,
    out_tx: mpsc::Sender<Result<HubMessage, Status>>,
    in_rx: mpsc::Receiver<worker_message::Msg>,
    sess: Arc<WorkerSession>,
    worker: (u64, String),
) {
    let _running = state.metrics.running(&job.req.system);
    let mut dispatch = Dispatch::default();
    let res = run_job(&state, &job, &out_tx, in_rx, sess, &mut dispatch).await;
    router.unregister(&job.id);
    // run_job counts the build verdict. Only session/hub-side errors
    // reach the branches below.
    let Err(err) = res else {
        state.finish(&job).await;
        return;
    };
    let err = chain(&err);
    let session_dead = router.is_closed() || out_tx.is_closed();
    if session_dead && dispatch.sent {
        // What the dispatch said settles how its loss counts (losses.rs).
        let Some(job) = losses::lost(&state, job, &dispatch, worker).await else {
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
    let _ = send(
        &out_tx,
        hub_message::Msg::Cancel(CancelBuild {
            build_id: job.id.clone(),
            dedupe_key: job.key.clone(),
        }),
    )
    .await;
    if let Some(job) = give_up(&state, job, why, lost).await {
        Metrics::inc(&state.metrics.requeued);
        state.requeue(job).await;
    }
}
