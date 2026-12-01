//! Hub session: connect, register, and drive the per-build message loop.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

use super::build::{ActiveBuild, StagingStatus, Wake, validate_assignment};
use super::caps::system_caps;
use super::lease::Lease;
use super::resume::{
    ResumableBuild, ack_delivery, execute_to_finished, record_finished, serve_chunks, try_deliver,
};
use super::{WorkerCtx, hostname, loadavg1, msg};
use crate::chunkio;
use crate::config::{Auth, WorkerConfig};
use crate::errors::{Error, Result, chain, err_ctx, err_msg};
use crate::proto::{
    BuildAssignment, BuildResult, CancelBuild, Heartbeat, HubMessage, MAX_MSG_SIZE, Need, Register,
    Resumed, WorkerMessage, hub_message, worker_hub_client::WorkerHubClient, worker_message,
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
            caps: system_caps(opts, ctx),
            resumable_keys: ctx.resumable_keys(),
            max_jobs: u32::try_from(ctx.agents.room().capacity).unwrap_or(u32::MAX),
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
        opts.build_timeout_secs.map(Duration::from_secs),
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
    build_timeout: Option<Duration>,
) -> Result<()> {
    let env = LaunchEnv {
        ctx,
        out_tx,
        build_timeout,
    };
    // Builds staged to completion but waiting for a free slot.
    let mut ready: VecDeque<String> = VecDeque::new();
    let mut heartbeat = tokio::time::interval(Duration::from_secs(30));
    let (wake_tx, mut wake_rx) = mpsc::unbounded_channel::<Wake>();
    declare_capacity(active, &ready, &env).await?;
    loop {
        let m = tokio::select! {
            () = ctx.agents.changed.notified() => {
                grant_slots(active, &mut ready, &env);
                declare_capacity(active, &ready, &env).await?;
                continue;
            }
            _ = heartbeat.tick() => {
                out_tx.send(beat(active, ctx)).await?;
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

/// The heartbeat, after each build not started says where it stands if
/// its REPORT is due.
fn beat(active: &mut HashMap<String, ActiveBuild>, ctx: &WorkerCtx) -> WorkerMessage {
    active.values_mut().for_each(ActiveBuild::report_if_due);
    let staging = active.values().filter(|b| b.lease.is_some()).count();
    let room = ctx.agents.room();
    let running = room.leases.saturating_sub(staging);
    msg(worker_message::Msg::Heartbeat(Heartbeat {
        running_jobs: u32::try_from(running).unwrap_or(u32::MAX),
        load1: loadavg1(),
        resumable_keys: ctx.resumable_keys(),
        max_jobs: u32::try_from(room.capacity).ok(),
    }))
}

/// Free slots, plus one lookahead build staged while every slot is
/// busy so a finishing build hands over without a round trip. None
/// with no agent reachable.
async fn declare_capacity(
    active: &HashMap<String, ActiveBuild>,
    ready: &VecDeque<String>,
    env: &LaunchEnv<'_>,
) -> Result<()> {
    let lookahead = ready.is_empty() && active.values().all(|b| b.lease.is_some());
    let asked = env.ctx.agents.room().request(lookahead);
    env.out_tx
        .send(msg(worker_message::Msg::RequestJob(asked)))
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
            let Some(lease) = build.lease.take().or_else(|| env.ctx.agents.lease()) else {
                ready.push_back(id.to_string());
                return Ok(());
            };
            let build = active.remove(id).unwrap();
            launch_build(env.ctx, build, lease, env.out_tx, env.build_timeout);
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
        drop(map);
        // A build waiting for an agent looks at its cancel now.
        ctx.agents.wake();
    }
    Ok(())
}

/// Everything needed to launch a staged build.
struct LaunchEnv<'a> {
    ctx: &'a Arc<WorkerCtx>,
    out_tx: &'a mpsc::Sender<WorkerMessage>,
    build_timeout: Option<Duration>,
}

/// Hand freed slots to staged builds waiting for one.
fn grant_slots(
    active: &mut HashMap<String, ActiveBuild>,
    ready: &mut VecDeque<String>,
    env: &LaunchEnv<'_>,
) {
    while let Some(id) = ready.front() {
        // cancel may have removed it from active
        if !active.contains_key(id) {
            ready.pop_front();
            continue;
        }
        let Some(lease) = env.ctx.agents.lease() else {
            break;
        };
        let build = active.remove(&ready.pop_front().unwrap()).unwrap();
        launch_build(env.ctx, build, lease, env.out_tx, env.build_timeout);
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
            b.lease = ctx.agents.lease();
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
    mut lease: Lease,
    out_tx: &mpsc::Sender<WorkerMessage>,
    build_timeout: Option<Duration>,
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
            waiting_for_agent: false,
            wait: 0,
            worker_name: build.assignment.worker_name.clone(),
        },
    );
    tokio::task::spawn_blocking(move || {
        let fin = execute_to_finished(&build, &mut lease, &out_tx, build_timeout);
        drop((build, lease));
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
    use super::*;
    use crate::sockpath;
    use crate::worker::agents::tests::{spawn_test_agent, start_on_thread, until_waiting, within};
    use crate::worker::resume::sweep_orphaned_agent_builds;

    /// The hub cancels a build whose start waits for an agent: the cancel
    /// wakes the start, which fails as cancelled.
    #[tokio::test]
    async fn a_cancel_wakes_a_start_waiting_for_an_agent() -> Result<()> {
        let dir = tempfile::tempdir()?;
        spawn_test_agent(dir.path())?;
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![dir.path().join("down.sock")])?;
        let id = "00000000000000000000000000000007";
        let key = "k".to_string();
        ResumableBuild::insert(&ctx, key.clone(), id.into(), dir.path().join("b"), None);
        let looked = ctx.clone();
        let look = move || looked.cancelled.lock().unwrap().remove("k");
        let (started, looks) = start_on_thread(ctx.agents.lease().unwrap(), dir.path(), id, look);
        until_waiting(&looks);
        let (out_tx, _out_rx) = mpsc::channel(1);
        let cancel = CancelBuild {
            build_id: id.into(),
            dedupe_key: key,
        };
        handle_cancel(cancel, &mut HashMap::new(), &out_tx, &ctx).await?;
        let (_lease, started) = within(&started);
        let cancelled = started.err().map(|e| chain(&e));
        assert_eq!(cancelled.as_deref(), Some("build cancelled"));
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
            build_timeout: Some(Duration::ZERO),
        };
        declare_capacity(&HashMap::new(), &VecDeque::new(), &env).await?;
        let Some(worker_message::Msg::RequestJob(r)) = out_rx.recv().await.unwrap().msg else {
            panic!("expected RequestJob");
        };
        assert_eq!(r.capacity, 0);
        Ok(())
    }
}

#[cfg(test)]
mod report_tests;
#[cfg(test)]
mod wait_tests;
