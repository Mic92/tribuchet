//! Hub session: connect, register, and drive the per-build message loop.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

use super::build::{ActiveBuild, StagingStatus, Wake, validate_assignment};
use super::caps::{build_memory, cores, system_caps};
use super::resume::{
    ResumableBuild, ack_delivery, execute_to_finished, record_finished, serve_chunks, try_deliver,
};
use super::{WorkerCtx, hostname, loadavg1, msg};
use crate::chunkio;
use crate::config::{Auth, WorkerConfig};
use crate::errors::{Error, Result, chain, err_ctx, err_msg};
use crate::proto::{
    BuildAssignment, BuildResult, CancelBuild, Heartbeat, HubMessage, MAX_MSG_SIZE, Need, Register,
    RequestJob, Resumed, WorkerMessage, hub_message, worker_hub_client::WorkerHubClient,
    worker_message,
};
use crate::sd;

/// nix/flakelet-worker.nix greps the unit's StatusText for this.
pub const CONNECTED_STATUS: &str = "connected to hub";

pub(super) async fn session(opts: &WorkerConfig, ctx: &Arc<WorkerCtx>) -> Result<()> {
    let mut endpoint = Endpoint::from_shared(opts.hub.clone())?;
    if matches!(opts.auth, Auth::Mtls) {
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(
                fs::read(&opts.ca_cert).map_err(err_ctx("reading CA cert"))?,
            ))
            .identity(Identity::from_pem(
                fs::read(&opts.cert).map_err(err_ctx("reading worker cert"))?,
                fs::read(&opts.key).map_err(err_ctx("reading worker key"))?,
            ));
        endpoint = endpoint.tls_config(tls)?;
    }
    let channel = endpoint
        // Detect a silently dead hub connection instead of waiting on a
        // half-open TCP session forever.
        .http2_keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .initial_stream_window_size(Some(chunkio::H2_STREAM_WINDOW))
        .initial_connection_window_size(Some(chunkio::H2_CONNECTION_WINDOW))
        .connect()
        .await
        .map_err(err_ctx("connecting to hub"))?;
    let mut client = WorkerHubClient::new(channel)
        .max_decoding_message_size(MAX_MSG_SIZE)
        .max_encoding_message_size(MAX_MSG_SIZE);

    let (out_tx, out_rx) = mpsc::channel::<WorkerMessage>(64);
    // Register must be the first message the hub reads; it fits in the
    // channel buffer, so queue it before the stream is consumed.
    out_tx
        .send(msg(worker_message::Msg::Register(Register {
            worker_name: hostname(),
            cores: cores(),
            build_memory: build_memory(Path::new("/proc/meminfo"), Path::new("/sys/fs/cgroup")),
            caps: system_caps(opts, ctx),
            resumable_keys: ctx.resumable_keys(),
            max_jobs: u32::try_from(ctx.jobs()).unwrap_or(u32::MAX),
        })))
        .await?;

    let mut inbound = client
        .session(ReceiverStream::new(out_rx))
        .await?
        .into_inner();
    tracing::info!(hub = opts.hub, systems = ?opts.systems, "connected to hub");
    sd::notify_status(CONNECTED_STATUS);

    let mut active: HashMap<String, ActiveBuild> = HashMap::new();
    let result = session_loop(
        &mut inbound,
        &mut active,
        &out_tx,
        ctx,
        Duration::from_secs(opts.build_timeout_secs),
    )
    .await;
    // Builds still staging when the session dies must not keep their
    // unpackers writing; executing builds finish on their own threads.
    for (_, build) in active.drain() {
        build.abort().await;
    }
    result
}

async fn session_loop(
    inbound: &mut tonic::Streaming<HubMessage>,
    active: &mut HashMap<String, ActiveBuild>,
    out_tx: &mpsc::Sender<WorkerMessage>,
    ctx: &Arc<WorkerCtx>,
    build_timeout: Duration,
) -> Result<()> {
    let env = LaunchEnv {
        ctx,
        out_tx,
        build_timeout,
        assignments: AtomicU64::default(),
    };
    // Builds staged to completion but waiting for a free slot.
    let mut ready: VecDeque<String> = VecDeque::new();
    let mut heartbeat = tokio::time::interval(Duration::from_secs(30));
    let (wake_tx, mut wake_rx) = mpsc::unbounded_channel::<Wake>();
    declare_capacity(active, &ready, &env).await?;
    loop {
        let m = tokio::select! {
            () = ctx.slot_freed.notified() => {
                grant_slots(active, &mut ready, &env);
                declare_capacity(active, &ready, &env).await?;
                continue;
            }
            _ = heartbeat.tick() => {
                let staging = active.values().filter(|b| b.slot.is_some()).count();
                let running = ctx.held.lock().unwrap().saturating_sub(staging);
                out_tx.send(msg(worker_message::Msg::Heartbeat(Heartbeat {
                    running_jobs: u32::try_from(running).unwrap_or(u32::MAX),
                    load1: loadavg1(),
                    resumable_keys: ctx.resumable_keys(),
                    max_jobs: u32::try_from(ctx.jobs()).ok(),
                }))).await?;
                declare_capacity(active, &ready, &env).await?;
                continue;
            }
            Some(w) = wake_rx.recv() => {
                if let Some(build) = active.get_mut(&w.build_id) {
                    let res = build.woken(&w.path);
                    advance_staging(active, &mut ready, &w.build_id, res, &env).await?;
                }
                continue;
            }
            m = inbound.message() => {
                m?.ok_or_else(|| err_msg("hub closed the session"))?
            }
        };
        let Some(m) = m.msg else { continue };
        match m {
            hub_message::Msg::Assignment(a) => {
                env.assignments.fetch_add(1, Ordering::Relaxed);
                if let Some(id) = handle_assignment(a, active, &wake_tx, out_tx, ctx).await? {
                    let res = active.get_mut(&id).unwrap().negotiate().await;
                    advance_staging(active, &mut ready, &id, res, &env).await?;
                }
                declare_capacity(active, &ready, &env).await?;
            }
            hub_message::Msg::TmpDir(t) => {
                let id = t.build_id.clone();
                if let Some(build) = active.get_mut(&id) {
                    let res = build.feed_tmp_dir(t).await.map(|s| (None, s));
                    advance_staging(active, &mut ready, &id, res, &env).await?;
                }
            }
            hub_message::Msg::Manifest(m) => {
                let id = m.build_id.clone();
                if let Some(build) = active.get_mut(&id) {
                    let res = build.feed_manifest(&m);
                    advance_staging(active, &mut ready, &id, res, &env).await?;
                }
            }
            hub_message::Msg::Chunk(c) => {
                let id = c.build_id.clone();
                if let Some(build) = active.get_mut(&id) {
                    let res = build.feed_chunk(&c);
                    advance_staging(active, &mut ready, &id, res, &env).await?;
                }
            }
            hub_message::Msg::Cancel(c) => {
                handle_cancel(c, active, out_tx, ctx).await?;
                declare_capacity(active, &ready, &env).await?;
            }
            hub_message::Msg::Need(n) => {
                serve_chunks(ctx, n.build_id, &n.hashes, out_tx.clone());
            }
            hub_message::Msg::ResultAck(a) => {
                ack_delivery(ctx, &a.dedupe_key, &a.build_id);
            }
        }
    }
}

/// Free slots, plus one lookahead build staged while every slot is
/// busy so a finishing build hands over without a round trip. None
/// with no agent reachable.
async fn declare_capacity(
    active: &HashMap<String, ActiveBuild>,
    ready: &VecDeque<String>,
    env: &LaunchEnv<'_>,
) -> Result<()> {
    let lookahead =
        env.ctx.jobs() > 0 && ready.is_empty() && active.values().all(|b| b.slot.is_some());
    let free = env.ctx.free_slots();
    let capacity = free + usize::from(lookahead);
    env.out_tx
        .send(msg(worker_message::Msg::RequestJob(RequestJob {
            capacity: u32::try_from(capacity).unwrap_or(u32::MAX),
            assignments: Some(env.assignments.load(Ordering::Relaxed)),
            free_slots: Some(u32::try_from(free).unwrap_or(u32::MAX)),
        })))
        .await?;
    Ok(())
}

/// Act on a staging step: forward a Need, launch, or abort.
async fn advance_staging(
    active: &mut HashMap<String, ActiveBuild>,
    ready: &mut VecDeque<String>,
    id: &str,
    res: Result<(Option<Need>, StagingStatus)>,
    env: &LaunchEnv<'_>,
) -> Result<()> {
    let status = match res {
        Err(e) => {
            abort_active(active, id, env.out_tx, &e).await?;
            return declare_capacity(active, ready, env).await;
        }
        Ok((need, status)) => {
            if let Some(n) = need {
                env.out_tx.send(msg(worker_message::Msg::Need(n))).await?;
            }
            status
        }
    };
    match status {
        StagingStatus::InProgress => {}
        StagingStatus::Ready => {
            let build = active.get_mut(id).unwrap();
            if build.slot.is_none() {
                build.slot = env.ctx.try_slot();
            }
            if build.slot.is_none() {
                ready.push_back(id.to_string());
                return Ok(());
            }
            let build = active.remove(id).unwrap();
            launch_build(env.ctx, build, env.out_tx, env.build_timeout);
            declare_capacity(active, ready, env).await?;
        }
    }
    Ok(())
}

/// Cancel a build. Still staging: tear it down right here. Already
/// executing: flag its dedupe key for the supervising loop. The key
/// is the stable identity, the build_id the hub knows may predate a
/// concurrent resume.
async fn handle_cancel(
    c: CancelBuild,
    active: &mut HashMap<String, ActiveBuild>,
    out_tx: &mpsc::Sender<WorkerMessage>,
    ctx: &Arc<WorkerCtx>,
) -> Result<()> {
    tracing::info!(id = c.build_id, "hub cancelled the build");
    if let Some(build) = active.remove(&c.build_id) {
        build.abort().await;
        fail_build(out_tx, &c.build_id, &err_msg("build cancelled")).await?;
    } else {
        // Only flag builds that are still running: a key flagged for
        // an already-finished build would never be consumed and would
        // kill the next build sharing that dedupe key. The flag is
        // set while holding the registry lock so a build finishing
        // concurrently in record_finished cannot slip between the
        // check and the insert.
        let map = ctx.resumable.lock().unwrap();
        if map.get(&c.dedupe_key).is_some_and(|e| e.finished.is_none()) {
            ctx.cancelled.lock().unwrap().insert(c.dedupe_key);
        }
    }
    Ok(())
}

/// Everything needed to launch a staged build.
struct LaunchEnv<'a> {
    ctx: &'a Arc<WorkerCtx>,
    out_tx: &'a mpsc::Sender<WorkerMessage>,
    build_timeout: Duration,
    /// Assignments received this session, declared with the capacity.
    assignments: AtomicU64,
}

/// Hand freed slots to staged builds waiting for one.
fn grant_slots(
    active: &mut HashMap<String, ActiveBuild>,
    ready: &mut VecDeque<String>,
    env: &LaunchEnv<'_>,
) {
    while let Some(id) = ready.front() {
        // cancel may have removed it from active
        let Some(build) = active.get_mut(id) else {
            ready.pop_front();
            continue;
        };
        let Some(slot) = env.ctx.try_slot() else {
            break;
        };
        build.slot = Some(slot);
        let build = active.remove(&ready.pop_front().unwrap()).unwrap();
        launch_build(env.ctx, build, env.out_tx, env.build_timeout);
    }
}

/// Adopt a re-dispatched build or register a fresh one for staging.
async fn handle_assignment(
    a: BuildAssignment,
    active: &mut HashMap<String, ActiveBuild>,
    wake: &mpsc::UnboundedSender<Wake>,
    out_tx: &mpsc::Sender<WorkerMessage>,
    ctx: &Arc<WorkerCtx>,
) -> Result<Option<String>> {
    // A key we already hold means a hub (likely freshly restarted)
    // re-dispatched a build we are running or have finished: adopt
    // the new build_id and deliver the result when there is one,
    // instead of building again.
    if ctx.adopt_assignment(&a, out_tx) {
        tracing::info!(id = a.build_id, key = a.dedupe_key, "build resumed");
        out_tx
            .send(msg(worker_message::Msg::Resumed(Resumed {
                build_id: a.build_id.clone(),
            })))
            .await?;
        let ctx = ctx.clone();
        tokio::task::spawn_blocking(move || try_deliver(&ctx, &a.dedupe_key));
        return Ok(None);
    }
    tracing::info!(id = a.build_id, "build assigned");
    // build ids are never reused; a duplicate is a confused hub
    if let Some(old) = active.remove(&a.build_id) {
        tracing::warn!(id = old.assignment.build_id, "discarding duplicate build");
        old.abort().await;
    }
    let build_id = a.build_id.clone();
    match validate_assignment(&a).and_then(|()| ActiveBuild::new(a, ctx.clone(), wake.clone())) {
        Ok(mut b) => {
            b.slot = ctx.try_slot();
            active.insert(build_id.clone(), b);
            Ok(Some(build_id))
        }
        Err(e) => {
            fail_build(out_tx, &build_id, &e).await?;
            Ok(None)
        }
    }
}

/// Register a fully-staged build as resumable and run it on a blocking
/// thread; the result is delivered via the resumable registry, so the
/// build outlives this session.
fn launch_build(
    ctx: &Arc<WorkerCtx>,
    build: ActiveBuild,
    out_tx: &mpsc::Sender<WorkerMessage>,
    build_timeout: Duration,
) {
    let ctx = ctx.clone();
    let out_tx = out_tx.clone();
    let key = build.assignment.dedupe_key.clone();
    ctx.resumable.lock().unwrap().insert(
        key.clone(),
        ResumableBuild {
            build_id: build.assignment.build_id.clone(),
            out_tx: Some(out_tx.clone()),
            finished: None,
            delivering: false,
            dir: build.dir.clone(),
            // execute() streams the log live itself
            log_tail: None,
        },
    );
    tokio::task::spawn_blocking(move || {
        let fin = execute_to_finished(&build, &out_tx, build_timeout);
        drop(build);
        record_finished(&ctx, &key, fin);
    });
}

/// Tear down a still-staging build and report the error to the hub.
async fn abort_active(
    active: &mut HashMap<String, ActiveBuild>,
    id: &str,
    out_tx: &mpsc::Sender<WorkerMessage>,
    e: &Error,
) -> Result<()> {
    if let Some(build) = active.remove(id) {
        build.abort().await;
    }
    fail_build(out_tx, id, e).await
}

/// Report a per-build failure to the hub without tearing the session down.
async fn fail_build(
    out_tx: &mpsc::Sender<WorkerMessage>,
    build_id: &str,
    err: &Error,
) -> Result<()> {
    let err = chain(err);
    tracing::error!(id = build_id, "build setup failed: {err}");
    out_tx
        .send(msg(worker_message::Msg::Result(BuildResult {
            build_id: build_id.into(),
            exit_code: 1,
            outputs: vec![],
            extras: vec![],
            error: err,
            usage: None,
        })))
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::hint;
    use std::io;
    use std::pin::pin;
    use std::sync::Mutex;
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::task::{Context, Wake, Waker};
    use std::thread;
    use std::time::Instant;

    use hyper_util::rt::TokioIo;
    use tonic::transport::{Server, Uri};
    use tonic::{Request, Response, Status, Streaming};
    use tower::service_fn;

    use super::*;
    use crate::proto::worker_hub_server::{WorkerHub, WorkerHubServer};
    use crate::sockpath;
    use crate::worker::resume::{FinishedBuild, Usage, sweep_orphaned_agent_builds};

    type ToWorker = mpsc::Receiver<Result<HubMessage, Status>>;

    /// A hub that sends its one worker what the test puts on a channel.
    struct Hub(Mutex<Option<ToWorker>>);

    #[tonic::async_trait]
    impl WorkerHub for Hub {
        type SessionStream = ReceiverStream<Result<HubMessage, Status>>;

        async fn session(
            &self,
            _: Request<Streaming<WorkerMessage>>,
        ) -> Result<Response<Self::SessionStream>, Status> {
            let to_worker = self.0.lock().unwrap().take();
            let to_worker = to_worker.ok_or_else(|| Status::unavailable("one session"))?;
            Ok(Response::new(ReceiverStream::new(to_worker)))
        }
    }

    /// A session's stream from such a hub, over a connection in memory.
    async fn hub_stream(to_worker: ToWorker) -> Streaming<HubMessage> {
        let (client, server) = tokio::io::duplex(1 << 16);
        tokio::spawn(
            Server::builder()
                .add_service(WorkerHubServer::new(Hub(Mutex::new(Some(to_worker)))))
                .serve_with_incoming(tokio_stream::once(Ok::<_, io::Error>(server))),
        );
        let mut client = Some(client);
        let channel = Endpoint::from_static("http://hub.invalid")
            .connect_with_connector(service_fn(move |_: Uri| {
                let io = client.take().map(TokioIo::new);
                async move { io.ok_or_else(|| io::Error::other("connected once")) }
            }))
            .await
            .unwrap();
        let mut hub = WorkerHubClient::new(channel);
        let session = hub.session(tokio_stream::pending()).await;
        session.unwrap().into_inner()
    }

    /// The session's next message that `pick` takes, within 10 s.
    async fn next<T>(
        rx: &mut mpsc::Receiver<WorkerMessage>,
        pick: impl Fn(worker_message::Msg) -> Option<T>,
    ) -> T {
        loop {
            let m = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
            if let Some(t) = m.expect("no such message").unwrap().msg.and_then(&pick) {
                return t;
            }
        }
    }

    /// Each capacity declaration carries the number of assignments the
    /// session has received, those the worker refuses among them: the
    /// hub counts each one it sent.
    #[tokio::test]
    async fn a_declaration_counts_the_assignments_received() {
        let dir = tempfile::tempdir().unwrap();
        // Two agents listed: a slot is an agent's (none is started here).
        let agents = vec![dir.path().join("1.sock"), dir.path().join("2.sock")];
        let ctx = WorkerCtx::for_test(dir.path(), 2, agents).unwrap();
        let (to_worker, from_hub) = mpsc::channel(64);
        let mut inbound = hub_stream(from_hub).await;
        let (out_tx, mut out_rx) = mpsc::channel(64);
        let mut active = HashMap::new();
        let build_timeout = Duration::from_mins(1);
        let session = session_loop(&mut inbound, &mut active, &out_tx, &ctx, build_timeout);
        let declared = |m| match m {
            worker_message::Msg::RequestJob(r) => Some(r),
            _ => None,
        };
        let answered = |m| match m {
            worker_message::Msg::Need(_) | worker_message::Msg::Result(_) => Some(()),
            _ => None,
        };
        let send = |m| to_worker.send(Ok(HubMessage { msg: Some(m) }));
        let counts = async {
            // Two free slots and one lookahead, nothing received yet.
            let at_start = next(&mut out_rx, declared).await;
            assert_eq!((at_start.capacity, at_start.assignments), (3, Some(0)));
            assert_eq!(at_start.free_slots, Some(2), "the lookahead told as a slot");
            // A cancel is no assignment: the counts below stay as they are.
            let cancel = hub_message::Msg::Cancel(CancelBuild::default());
            send(cancel).await.unwrap();
            for n in 1..=3 {
                // Without a build id it is refused before any staging,
                // so the test needs no nix-daemon.
                let a = hub_message::Msg::Assignment(BuildAssignment::default());
                send(a).await.unwrap();
                next(&mut out_rx, answered).await;
                let after = next(&mut out_rx, declared).await;
                assert_eq!(after.assignments, Some(n), "after {n} assignments");
            }
            // This one the worker accepts for staging. It answers with
            // a Need, or without a nix-daemon with a failed Result.
            let a = hub_message::Msg::Assignment(BuildAssignment {
                build_id: "0".repeat(32),
                builder: "/bin/sh".into(),
                tmp_dir_in_sandbox: "/build".into(),
                ..Default::default()
            });
            send(a).await.unwrap();
            next(&mut out_rx, answered).await;
            let after = next(&mut out_rx, declared).await;
            assert_eq!(after.assignments, Some(4), "the staged one was not counted");
        };
        tokio::select! {
            r = session => panic!("the session ended: {r:?}"),
            () = counts => {}
        }
    }

    /// An assignment for a build the worker holds under its key is
    /// resumed, not staged. It is counted like any other: the hub
    /// counts it as sent.
    async fn resumed_is_counted(finished: bool) {
        let dir = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]).unwrap();
        let finished = finished.then(|| FinishedBuild {
            exit_code: 0,
            usage: Usage::default(),
            error: String::new(),
            outputs: vec![],
            extras: vec![],
            dir: dir.path().into(),
            finished_at: Instant::now(),
        });
        ResumableBuild::insert(&ctx, "k".into(), String::new(), dir.path().into(), finished);
        let (to_worker, from_hub) = mpsc::channel(64);
        let mut inbound = hub_stream(from_hub).await;
        let (out_tx, mut out_rx) = mpsc::channel(64);
        let mut active = HashMap::new();
        let session = session_loop(&mut inbound, &mut active, &out_tx, &ctx, Duration::ZERO);
        let by_key = hub_message::Msg::Assignment(BuildAssignment {
            dedupe_key: "k".into(),
            ..Default::default()
        });
        let by_key = HubMessage { msg: Some(by_key) };
        let counted = async {
            to_worker.send(Ok(by_key)).await.unwrap();
            let resumed = |m| matches!(m, worker_message::Msg::Resumed(_)).then_some(());
            next(&mut out_rx, resumed).await;
            let declared = next(&mut out_rx, |m| match m {
                worker_message::Msg::RequestJob(r) => Some(r.assignments),
                _ => None,
            });
            assert_eq!(declared.await, Some(1), "the resumed one was not counted");
        };
        tokio::select! {
            r = session => panic!("the session ended: {r:?}"),
            () = counted => {}
        }
    }

    /// The held build is still running.
    #[tokio::test]
    async fn a_resumed_assignment_is_counted() {
        resumed_is_counted(false).await;
    }

    /// The held build has finished and awaits delivery.
    #[tokio::test]
    async fn a_resumed_assignment_of_a_finished_build_is_counted() {
        resumed_is_counted(true).await;
    }

    /// The free slots the session loop finds when it is woken.
    struct Woken(Arc<WorkerCtx>, Mutex<Option<usize>>);

    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            *self.1.lock().unwrap() = Some(self.0.free_slots());
        }
    }

    /// A slot is free by the time its release wakes the session loop,
    /// which hands it to a staged build (grant_slots). Were the loop
    /// woken first, it would find no free slot and wait for a wake that
    /// never comes: the staged build would be stranded.
    #[test]
    fn a_freed_slot_is_free_when_the_session_loop_wakes_for_it() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![dir.path().join("1.sock")])?;
        let slot = ctx.try_slot().expect("a free slot");
        let woken = Arc::new(Woken(ctx.clone(), Mutex::new(None)));
        let waker = Waker::from(woken.clone());
        let mut notified = pin!(ctx.slot_freed.notified());
        let polled = notified.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(polled.is_pending());
        drop(slot);
        assert_eq!(*woken.1.lock().unwrap(), Some(1), "free slots when woken");
        Ok(())
    }

    /// Builds asking at once never hold more slots than there are. With
    /// fewer agents than max-jobs, a try_slot that checks free_slots, then
    /// takes a permit of a semaphore of max-jobs, which does not bind,
    /// lets two callers both pass the check.
    #[test]
    fn callers_at_once_never_hold_more_slots_than_there_are() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ctx = WorkerCtx::for_test(dir.path(), 8, vec![dir.path().join("1.sock")])?;
        assert_eq!(ctx.jobs(), 1, "one usable agent");
        let (held, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for _ in 0..100_000 {
                        if let Some(slot) = ctx.try_slot() {
                            most.fetch_max(held.fetch_add(1, SeqCst) + 1, SeqCst);
                            thread::yield_now();
                            held.fetch_sub(1, SeqCst);
                            drop(slot);
                        }
                    }
                });
            }
        });
        assert_eq!(most.load(SeqCst), 1, "the most slots held at once");
        Ok(())
    }

    /// The slot an agent back from down frees goes to the orphan cleanup
    /// that reserves the agent, not to a build asking meanwhile. Were
    /// the agent reserved first and a slot asked for after, a build
    /// asking between would take it, and the cleanup run without one.
    #[test]
    fn a_reserved_agents_slot_goes_to_the_reservation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let socket = dir.path().join("1.sock");
        let ctx = WorkerCtx::for_test(dir.path(), 8, vec![socket.clone()])?;
        let rounds = 2_000;
        let mut lost = 0;
        for _ in 0..rounds {
            ctx.agents.mark_down(&socket);
            let (asking, done) = (AtomicBool::new(false), AtomicBool::new(false));
            let (reserved, taken) = thread::scope(|s| {
                let taker = s.spawn(|| {
                    loop {
                        asking.store(true, SeqCst);
                        let slot = ctx.try_slot();
                        if slot.is_some() || done.load(SeqCst) {
                            break slot;
                        }
                    }
                });
                while !asking.load(SeqCst) {
                    hint::spin_loop();
                }
                let reserved = ctx.reserve(&socket);
                done.store(true, SeqCst);
                (reserved, taker.join().unwrap())
            });
            lost += usize::from(reserved.is_none() || taken.is_some());
        }
        assert_eq!(
            lost, 0,
            "a build took the reserved slot in {lost} of {rounds} rounds"
        );
        Ok(())
    }

    /// An agent that does not answer is not offered to the hub, and
    /// with none reachable not even a lookahead build is.
    #[tokio::test]
    async fn capacity_counts_only_reachable_agents() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let stale = dir.path().join("1.sock");
        drop(sockpath::bind(&stale)?);
        let ctx = WorkerCtx::for_test(dir.path(), 4, vec![stale])?;
        sweep_orphaned_agent_builds(&ctx, ctx.agents.idle_sockets());
        let (out_tx, mut out_rx) = mpsc::channel(1);
        let env = LaunchEnv {
            ctx: &ctx,
            out_tx: &out_tx,
            build_timeout: Duration::ZERO,
            assignments: AtomicU64::default(),
        };
        declare_capacity(&HashMap::new(), &VecDeque::new(), &env).await?;
        let Some(worker_message::Msg::RequestJob(r)) = out_rx.recv().await.unwrap().msg else {
            panic!("expected RequestJob");
        };
        assert_eq!(r.capacity, 0);
        Ok(())
    }
}
