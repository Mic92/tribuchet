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
mod metrics;
mod relay;
mod serve;
mod state;
mod submit;
pub use serve::run;

use crate::errors::{Result, chain};
use metrics::Metrics;
use relay::{WorkerSession, run_job, send};
use state::{HubState, Inflight, Job, WorkerCaps};

/// No worker message for this long tears the session down and fails
/// its builds: heartbeats flow every 30s, so silence means a dead
/// worker that would otherwise pin its builds (and dedupe keys) forever.
const WORKER_SILENCE_TIMEOUT: Duration = Duration::from_mins(3);
/// A job is requeued at most this many times after a lost run or a
/// failure to assign it. A worker lost before the run starts says nothing
/// about the build and is not counted.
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

/// A worker's place in the hub: its capabilities while connected, then,
/// for the grace, what is kept for its return. Dropping it forgets both.
struct CapsGuard {
    state: Arc<HubState>,
    id: u64,
    caps: WorkerCaps,
}

impl CapsGuard {
    /// `keys` are the builds the worker still holds. They replace what
    /// was kept for it since its last session.
    fn new(state: Arc<HubState>, caps: WorkerCaps, keys: HashSet<String>) -> Self {
        let id = state.next_worker_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut held = state.held.lock().unwrap();
            let mut workers = state.worker_caps.lock().unwrap();
            state.departed.lock().unwrap().retain(|old, (c, _)| {
                let back = c.name == caps.name;
                if back {
                    held.remove(old);
                }
                !back
            });
            held.insert(id, keys);
            workers.insert(id, caps.clone());
        }
        // Wake submissions waiting for a capable worker to appear.
        state.caps_changed.notify_waiters();
        state.regen_nix_config();
        Self { state, id, caps }
    }

    /// The session ended. The worker likely still runs its builds and
    /// returns shortly: they and its platform wait for it, unless it is
    /// back already.
    fn depart(&self) {
        {
            let mut held = self.state.held.lock().unwrap();
            let mut workers = self.state.worker_caps.lock().unwrap();
            workers.remove(&self.id);
            let back = |(id, c): (&u64, &WorkerCaps)| *id > self.id && c.name == self.caps.name;
            if workers.iter().any(back) {
                held.remove(&self.id);
            } else {
                let left = (self.caps.clone(), Instant::now());
                self.state.departed.lock().unwrap().insert(self.id, left);
            }
        }
        self.state.regen_nix_config();
    }
}

impl Drop for CapsGuard {
    fn drop(&mut self) {
        self.state.worker_caps.lock().unwrap().remove(&self.id);
        self.state.departed.lock().unwrap().remove(&self.id);
        self.state.held.lock().unwrap().remove(&self.id);
        self.state.regen_nix_config();
    }
}

/// A dispatched build's place in the session.
struct Route {
    key: String,
    /// None once the session closed or the worker lost the build.
    tx: Option<mpsc::Sender<worker_message::Msg>>,
    since: Instant,
    /// The worker sent more than a Need: the build has run or has ended.
    started: bool,
    /// The last heartbeat listed the key, perhaps for an earlier run.
    listed: bool,
}

/// Routes the single worker stream to per-build channels so multiple
/// jobs share one session. Dropping a sender closes the job's receiver,
/// which it observes as the worker going away.
#[derive(Default, Clone)]
struct Router {
    builds: Arc<Mutex<HashMap<String, Route>>>,
    closed: Arc<AtomicBool>,
}

impl Router {
    fn register(&self, job: &Job) -> mpsc::Receiver<worker_message::Msg> {
        let (tx, rx) = mpsc::channel(64);
        let route = Route {
            key: job.key.clone(),
            tx: Some(tx),
            since: Instant::now(),
            started: false,
            listed: false,
        };
        self.builds.lock().unwrap().insert(job.id.clone(), route);
        rx
    }

    fn unregister(&self, build_id: &str) -> Option<Route> {
        self.builds.lock().unwrap().remove(build_id)
    }

    /// The worker holds the builds `keys`, and no others: one that
    /// started and is not among them will never have a result.
    fn holds(&self, keys: &HashSet<String>) {
        for (id, r) in self.builds.lock().unwrap().iter_mut() {
            r.listed = keys.contains(&r.key);
            if r.started && !r.listed && r.tx.take().is_some() {
                tracing::warn!(id, "worker no longer holds the build");
            }
        }
    }

    fn close_all(&self) {
        self.closed.store(true, Ordering::SeqCst);
        for r in self.builds.lock().unwrap().values_mut() {
            r.tx = None;
        }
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
        worker_message::Msg::Started(s) => Some(&s.build_id),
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
            // This adds no key: the hub may have settled the build since.
            // Once the session is closed, what it held stays as it was.
            if let Some(held) = state.held.lock().unwrap().get_mut(&worker)
                && !router.is_closed()
            {
                held.retain(|k| keys.contains(k));
            }
            router.holds(&keys);
        }
        let Some(id) = msg_build_id(&m).map(str::to_string) else {
            continue;
        };
        // clone outside the lock: a send must not block other routing
        let route = router.builds.lock().unwrap().get_mut(&id).map(|r| {
            r.started |= !matches!(m, worker_message::Msg::Need(_));
            (r.tx.clone(), r.since)
        });
        let Some((Some(tx), since)) = route else {
            tracing::warn!(id, "dropping worker message for unknown build");
            continue;
        };
        if matches!(m, worker_message::Msg::Started(_)) {
            let staging_ms = since.elapsed().as_millis();
            tracing::info!(id, staging_ms, "build started");
            continue;
        }
        // send error = job already ended; drop the message
        drop(tx.send(m).await);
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
    // Builds this worker still holds from before a restart; jobs with
    // these keys go to it regardless of capacity (their slots are
    // already occupied by them).
    let keys = register.resumable_keys.iter().cloned().collect();
    let caps_guard = CapsGuard::new(state.clone(), caps.clone(), keys);
    let worker_id = caps_guard.id;
    let router = Router::default();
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
            // resumed builds already occupy their slot on the worker
            if let Some(job) = state.take_job_by_key(worker_id).await {
                break job;
            }
            if capacity.load(Ordering::SeqCst) > 0
                && let Some(job) = state.take_job(&caps).await
            {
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
        let in_rx = router.register(&job);
        tokio::spawn(supervise_job(
            state.clone(),
            worker_id,
            job,
            router.clone(),
            out_tx.clone(),
            in_rx,
            sess.clone(),
        ));
    }
    // Builds in flight are requeued through their closed router channels.
    route.abort();
    router.close_all();
    drop(out_tx);
    caps_guard.depart();
    let grace = tokio::time::sleep(state.worker_grace);
    state.fail_unservable().await;
    tracing::info!(worker = register.worker_name, "worker disconnected");
    grace.await;
    drop(caps_guard);
}

/// Run one dispatched job and settle it: finish, requeue or fail.
async fn supervise_job(
    state: Arc<HubState>,
    worker: u64,
    mut job: Job,
    router: Router,
    out_tx: mpsc::Sender<Result<HubMessage, Status>>,
    in_rx: mpsc::Receiver<worker_message::Msg>,
    sess: Arc<WorkerSession>,
) {
    let _running = state.metrics.running(&job.req.system);
    let mut dispatched = false;
    let res = run_job(&state, &job, &out_tx, in_rx, sess, &mut dispatched).await;
    let route = router.unregister(&job.id);
    // A worker without Started only lists the build.
    let started = route.as_ref().is_some_and(|r| r.started || r.listed);
    let gone = route.is_some_and(|r| r.tx.is_none());
    let unsent = !dispatched && job.attempts < MAX_JOB_ATTEMPTS;
    // An unlisted job may have a successor of its key.
    let verdict = res.is_ok() && job.listing.lock().unwrap().is_some();
    let session_dead = {
        let mut held = state.held.lock().unwrap();
        let dead = router.is_closed() || out_tx.is_closed();
        if dead {
            router.close_all();
        }
        if let Some(held) = held.get_mut(&worker) {
            if dead && started && res.is_err() {
                // The worker may still run it: nobody else gets it until
                // the worker is back or the grace ends (see CapsGuard).
                held.insert(job.key.clone());
            } else if verdict || (!dead && !unsent) {
                // Settled. The next build of this key is a new one.
                held.remove(&job.key);
            }
        }
        dead
    };
    // run_job counts the build verdict, and unlists a build nobody waits
    // for. Only session/hub-side errors reach the branches below.
    let listed = {
        let mut listing = job.listing.lock().unwrap();
        if session_dead && res.is_err() && listing.is_none() {
            // Its Cancel may be lost. Listed again, it follows the worker
            // like any build, unless the same one is asked for already.
            let paths = job.req.outputs.values().cloned().collect();
            *listing = Inflight::list(&state.inflight, &job.key, paths, &job.replay);
        }
        listing.is_some()
    };
    let err = match res {
        Err(e) if listed => chain(&e),
        _ => {
            state.finish(&job).await;
            return;
        }
    };
    // Neither a dead session nor a failure before the worker saw the
    // assignment is a build verdict: requeue so this worker (by dedupe
    // key) or another one picks it up. take_job counts the run as lost if
    // the worker does not resume it.
    job.lost |= (session_dead || gone) && started;
    if session_dead || gone || unsent {
        tracing::warn!(id = job.id, "dispatch lost, requeueing build: {err}");
        Metrics::inc(&state.metrics.requeued);
        if !session_dead && !gone {
            job.attempts += 1;
        }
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
        job.fail(err);
    }
}

impl Job {
    /// End the build with an error. No submission joins it any more, and
    /// a client that stalls holds up nobody.
    fn fail(self, error: String) {
        self.unlist();
        tokio::spawn(async move {
            self.replay.publish(attach_event::Event::Error(error)).await;
            self.replay.finish().await;
        });
    }
}

#[cfg(test)]
mod tests;
