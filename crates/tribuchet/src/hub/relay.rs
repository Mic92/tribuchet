//! Per-job protocol with a worker: input staging, output relay and verification.

pub(super) mod daemon;
mod extras;
mod outputs;
mod serve;
#[cfg(test)]
mod shadow_tests;
mod staging;
#[cfg(test)]
mod usage_tests;
pub(super) use daemon::{ANSWER as DAEMON_ANSWER, Evidence as DaemonEvidence};
use outputs::{deliver_outputs, parse_extras, verify_set};
use staging::Staging;
pub(super) use staging::WorkerSession;

#[cfg(test)]
pub(super) fn verify_set_for_test(
    reported: Vec<String>,
    requested: &BTreeMap<String, String>,
) -> Result<()> {
    let manifests = reported.into_iter().map(|store_path| Manifest {
        store_path,
        ..Default::default()
    });
    verify_set(manifests.collect(), requested).map(drop)
}
#[cfg(test)]
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::Instant;
use tonic::Status;

use super::losses::{Dispatch, Run};
use super::metrics::Metrics;
use super::producer;
use super::record::Of;
use super::state::{HubState, Job, Replay};
use crate::errors::{Error, Result, err_msg};
#[cfg(test)]
use crate::proto::Manifest;
use crate::proto::RunId;
use crate::proto::{
    BuildAssignment, BuildResult, CancelBuild, HubMessage, ResultAck, attach_event, hub_message,
    worker_message,
};

/// How long a dispatched build may run with no attach client listening
/// before the hub cancels it on the worker.
const CANCEL_GRACE: Duration = Duration::from_secs(10);

pub(super) async fn send(
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    msg: hub_message::Msg,
) -> Result<()> {
    out_tx
        .send(Ok(HubMessage { msg: Some(msg) }))
        .await
        .map_err(|_| err_msg("worker connection lost"))
}

/// What the abandonment check keeps between its ticks.
#[derive(Default)]
struct Watch {
    abandoned_since: Option<Instant>,
    cancel_sent: bool,
    /// The worker's heartbeats when it said it holds the build already.
    resumed_after: Option<u64>,
}

impl Watch {
    /// One abandonment check of `job`'s run `run` on worker session
    /// `session`: an `Err` once the worker no longer lists the build it
    /// resumed, and the build cancelled once no attach client listened for
    /// CANCEL_GRACE.
    async fn tick(
        &mut self,
        state: &HubState,
        job: &Job,
        (session, run): (u64, &RunId),
        out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    ) -> Result<(), Box<Error>> {
        let unlisted = |n| state.unlisted(session, &job.key, n);
        if self.resumed_after.is_some_and(unlisted) {
            tracing::warn!(
                id = job.id,
                "the worker no longer lists the build it resumed"
            );
            state.shadow.gone("unlisted", Some(run));
            return Err(Box::new(Error::Unlisted));
        }
        if self.cancel_sent {
            return Ok(());
        }
        if job.replay.has_subscribers().await {
            self.abandoned_since = None;
            return Ok(());
        }
        let since = self.abandoned_since.get_or_insert_with(Instant::now);
        if since.elapsed() > CANCEL_GRACE {
            tracing::info!(id = job.id, "no attach client left; cancelling build");
            state.shadow.abort("clientless give-up", Some(run));
            job.unlist();
            send(
                out_tx,
                hub_message::Msg::Cancel(CancelBuild {
                    build_id: job.id.clone(),
                    dedupe_key: job.key.clone(),
                }),
            )
            .await?;
            self.cancel_sent = true;
        }
        Ok(())
    }
}

/// Drive one dispatched build to its verdict on the worker the hub knows
/// as `worker`, in session `session`. A failed build is not an `Err`.
/// `dispatch` gets what the worker said of the build's run, which settles
/// a loss of the session (hub/losses.rs).
pub(super) async fn run_job(
    state: &HubState,
    job: &Job,
    (out_tx, worker, session): (&mpsc::Sender<Result<HubMessage, Status>>, &str, u64),
    mut in_rx: Inbox,
    sess: Arc<WorkerSession>,
    dispatch: &mut Dispatch,
) -> Result<()> {
    let req = &job.req;
    let mut staging = Staging::new(state, job, &sess).with_tmp_dir();
    let inputs = staging.assignment_inputs().await?;
    let run = state.runs.next();
    state.shadow.assigned(&run, &job.key, worker);
    dispatch.sent = true;
    let token = producer::token(job);
    send(
        out_tx,
        hub_message::Msg::Assignment(BuildAssignment {
            build_id: job.id.clone(),
            system: req.system.clone(),
            builder: req.builder.clone(),
            args: req.args.clone(),
            env: req.env.clone(),
            outputs: req.outputs.clone(),
            tmp_dir_in_sandbox: req.tmp_dir_in_sandbox.clone(),
            store_dir: req.store_dir.clone(),
            fixed_output: req.fixed_output,
            dedupe_key: job.key.clone(),
            inputs,
            required_features: job.features.clone(),
            local_networking: req.local_networking,
            timeout_secs: req.timeout_secs,
            max_silent_secs: req.max_silent_secs,
            run: Some(run),
            handoff_token: token.clone(),
        }),
    )
    .await?;

    let mut watch = Watch::default();
    // An interval, not a per-iteration sleep: a build that logs
    // continuously must not starve the abandonment check.
    let mut abandon_check = tokio::time::interval(Duration::from_secs(2));
    abandon_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let m = tokio::select! {
            r = staging.progress(&sess.bulk.0), if staging.busy() => {
                r?;
                continue;
            }
            _ = abandon_check.tick() => {
                watch.tick(state, job, (session, &run), out_tx).await.map_err(|e| *e)?;
                continue;
            }
            m = recv(&mut in_rx) => m?,
        };
        refuse_relayed_need(job, &m).map_err(|e| *e)?;
        let staged = dispatch.staged;
        dispatch.heard(&m);
        match m {
            // The worker already holds this build (it survived a hub
            // restart). Its result arrives like any other. Its run may
            // go on whatever happens to this session.
            worker_message::Msg::Resumed(r) => {
                state.shadow.resumed(Some(&run), r.run.as_ref(), &job.key);
                watch.resumed_after = Some(state.heartbeats(session));
                tracing::info!(id = job.id, "worker resumed an in-flight build");
                producer::relay_ready(job, &token, false).await;
            }
            worker_message::Msg::Started(s) => {
                staging.summarize();
                state.shadow.started(s.run.as_ref());
                producer::relay_ready(job, &token, true).await;
            }
            worker_message::Msg::Log(l) => {
                job.replay.publish(attach_event::Event::Log(l.data)).await;
            }
            worker_message::Msg::Need(n) => {
                if !staged {
                    state.shadow.need(Some(&run));
                }
                staging.handle_need(n, &sess.bulk.0).await?;
            }
            worker_message::Msg::Result(res) => {
                observe_usage(state, job, &res);
                let expired = refuse_expired(state, out_tx, job, dispatch, &res);
                expired.await.map_err(|e| *e)?;
                let waiting = usize::from(job.replay.has_subscribers().await);
                state
                    .shadow
                    .result(job, res.run.as_ref(), res.exit_code, waiting);
                if res.exit_code != 0 {
                    return publish_worker_failure(state, out_tx, job, &res).await;
                }
                // The run succeeded: a loss from here on is its delivery's.
                dispatch.reached = Run::Finished;
                let outputs = verify_set(res.outputs, &producer::outputs(job))?;
                let extras = parse_extras(res.extras)?;
                deliver_outputs(state, job, out_tx, &mut in_rx, outputs, extras).await?;
                let waiting = usize::from(job.replay.has_subscribers().await);
                state.shadow.fetched(job, res.run.as_ref(), waiting);
                finish_relay(state, out_tx, &job.replay, job).await;
                return Ok(());
            }
            other => {
                return Err(err_msg(format!(
                    "unexpected worker message: {}",
                    msg_name(&other)
                )));
            }
        }
    }
}

/// Count, log and record the usage a build's result reports, if any.
fn observe_usage(state: &HubState, job: &Job, res: &BuildResult) {
    if let Some(u) = &res.usage {
        state.metrics.observe_usage(&job.req.system, u);
        tracing::info!(
            id = job.id,
            key = job.key,
            exit_code = res.exit_code,
            wall_ms = u.wall_ms,
            cpu_usec = u.cpu_usec,
            peak_memory_bytes = u.peak_memory_bytes,
            oom_killed = u.oom_killed,
            frozen_ms = u.frozen_ms,
            "build usage"
        );
        let of = &Of::new(job);
        state
            .record
            .result(&state.used, &job.req, res.exit_code, u, of);
    }
}

/// Log/error-safe name of a worker message variant. The messages embed
/// peer-controlled bytes (NAR chunks, log data); Debug-formatting them
/// into error strings would balloon logs and replay buffers.
pub(super) fn msg_name(msg: &worker_message::Msg) -> &'static str {
    match msg {
        worker_message::Msg::Register(_) => "Register",
        worker_message::Msg::Heartbeat(_) => "Heartbeat",
        worker_message::Msg::Log(_) => "Log",
        worker_message::Msg::Need(_) => "Need",
        worker_message::Msg::Result(_) => "Result",
        worker_message::Msg::Chunk(_) => "ChunkFrame",
        worker_message::Msg::RequestJob(_) => "RequestJob",
        worker_message::Msg::Resumed(_) => "Resumed",
        worker_message::Msg::Started(_) => "Started",
    }
}

/// One build's messages from its worker (Router::route): its output
/// chunks apart, so that none of its control waits behind them.
pub(in crate::hub) struct Inbox {
    pub(in crate::hub) ctl: mpsc::UnboundedReceiver<worker_message::Msg>,
    pub(in crate::hub) bulk: mpsc::Receiver<worker_message::Msg>,
}

/// The build's next message, control first; an error once the worker
/// disconnects or goes silent.
pub(super) async fn recv(in_rx: &mut Inbox) -> Result<worker_message::Msg> {
    tokio::select! {
        biased;
        Some(m) = in_rx.ctl.recv() => Ok(m),
        Some(m) = in_rx.bulk.recv() => Ok(m),
        else => Err(err_msg("worker disconnected or went silent")),
    }
}

async fn finish_relay(
    state: &HubState,
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    replay: &Replay,
    job: &Job,
) {
    Metrics::inc(&state.metrics.succeeded);
    replay.publish(attach_event::Event::ExitCode(0)).await;
    ack_result(out_tx, job).await;
}

/// A Need `m` for a relayed producer's build: a fresh run of it stops
/// before it stages (`Error::Relayed`, settled by supervise_job).
fn refuse_relayed_need(job: &Job, m: &worker_message::Msg) -> Result<(), Box<Error>> {
    if matches!(m, worker_message::Msg::Need(_)) && job.replay.relayed() {
        return Err(Box::new(Error::Relayed));
    }
    Ok(())
}

/// A result `res` whose producer's handoff expired: the dispatch records
/// it, the shadow aborts the run, the worker gets its ack, and the run is
/// lost (`Error::HandoffExpired`). Any other result passes.
async fn refuse_expired(
    state: &HubState,
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    job: &Job,
    dispatch: &mut Dispatch,
    res: &BuildResult,
) -> Result<(), Box<Error>> {
    if res.handoff_expired {
        dispatch.expired = true;
        state.shadow.abort("handoff expired", res.run.as_ref());
        ack_result(out_tx, job).await;
        return Err(Box::new(Error::HandoffExpired));
    }
    Ok(())
}

/// Report a worker-side build failure to attached clients: forward
/// the error text and exit code, count the failure, and ack so the
/// worker can drop the build.
async fn publish_worker_failure(
    state: &HubState,
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    job: &Job,
    res: &BuildResult,
) -> Result<()> {
    // Unix exposes only the low 8 bits to the parent; a nonzero
    // multiple of 256 would look like success.
    if !(1..=255).contains(&res.exit_code) {
        return Err(err_msg(format!(
            "worker sent invalid exit code {}",
            res.exit_code
        )));
    }
    if !res.error.is_empty() {
        job.replay
            .publish(attach_event::Event::Log(
                format!("tribuchet worker error: {}\n", res.error).into_bytes(),
            ))
            .await;
    }
    Metrics::inc(&state.metrics.failed);
    job.replay
        .publish(attach_event::Event::ExitCode(res.exit_code))
        .await;
    ack_result(out_tx, job).await;
    Ok(())
}

/// Tell the worker its result (and all output NARs) arrived intact,
/// so it can stop keeping the build for redelivery. Best effort: a
/// lost ack only means the worker holds the build dir until its TTL.
async fn ack_result(out_tx: &mpsc::Sender<Result<HubMessage, Status>>, job: &Job) {
    let _ = send(
        out_tx,
        hub_message::Msg::ResultAck(ResultAck {
            build_id: job.id.clone(),
            dedupe_key: job.key.clone(),
        }),
    )
    .await;
}
