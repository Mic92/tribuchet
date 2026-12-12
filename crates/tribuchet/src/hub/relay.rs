//! Per-job protocol with a worker: input staging, output relay and verification.

mod extras;
mod outputs;
mod serve;
mod staging;
use outputs::{deliver_outputs, parse_extras, verify_set};
pub(super) use staging::WorkerSession;
use staging::{Staging, stream_tmp_dir};

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tonic::Status;

use super::metrics::Metrics;
use super::naming::{drv_name, named_output};
use super::state::{HubState, Job, Replay};
use crate::errors::{Result, err_msg};
use crate::proto::{
    BuildAssignment, BuildRequest, BuildResult, BuildUsage, CancelBuild, HubMessage, ResultAck,
    attach_event, hub_message, worker_message,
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

/// Drive one dispatched build to its verdict. A failed build is not an `Err`.
pub(super) async fn run_job(
    state: &HubState,
    job: &Job,
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    mut in_rx: mpsc::Receiver<worker_message::Msg>,
    sess: Arc<WorkerSession>,
    dispatched: &mut bool,
) -> Result<()> {
    let req = &job.req;
    let mut staging = Staging::new(state, job, &sess);
    let inputs = staging.assignment_inputs().await?;
    *dispatched = true;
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
        }),
    )
    .await?;

    stream_tmp_dir(&job.id, &job.tmp_dir_pack, out_tx).await?;

    let mut abandoned_since: Option<Instant> = None;
    let mut cancel_sent = false;
    // An interval, not a per-iteration sleep: a build that logs
    // continuously must not starve the abandonment check.
    let mut abandon_check = tokio::time::interval(Duration::from_secs(2));
    abandon_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let m = tokio::select! {
            r = staging.progress(out_tx), if staging.busy() => {
                r?;
                continue;
            }
            _ = abandon_check.tick(), if !cancel_sent => {
                if job.replay.has_subscribers().await {
                    abandoned_since = None;
                } else if abandoned_since.get_or_insert_with(Instant::now).elapsed()
                    > CANCEL_GRACE
                {
                    tracing::info!(id = job.id, "no attach client left; cancelling build");
                    job.unlist();
                    send(
                        out_tx,
                        hub_message::Msg::Cancel(CancelBuild {
                            build_id: job.id.clone(),
                            dedupe_key: job.key.clone(),
                        }),
                    )
                    .await?;
                    cancel_sent = true;
                }
                continue;
            }
            m = recv(&mut in_rx) => m?,
        };
        match m {
            // The worker already holds this build (it survived a hub
            // restart). Its result arrives like any other.
            worker_message::Msg::Resumed(_) => {
                tracing::info!(id = job.id, "worker resumed an in-flight build");
            }
            worker_message::Msg::Log(l) => {
                job.replay.publish(attach_event::Event::Log(l.data)).await;
            }
            worker_message::Msg::Need(n) => staging.handle_need(n, out_tx).await?,
            worker_message::Msg::Result(res) => {
                if let Some(u) = &res.usage {
                    state.metrics.observe_usage(&job.req.system, u);
                    log_usage(job, &sess.worker, res.exit_code, u);
                }
                if res.exit_code != 0 {
                    return publish_worker_failure(state, out_tx, job, &res).await;
                }
                let outputs = verify_set(res.outputs, &job.req.outputs)?;
                let extras = parse_extras(res.extras)?;
                deliver_outputs(state, job, out_tx, &mut in_rx, outputs, extras).await?;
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
    }
}

/// The channel carries only this build's messages (route_loop filters);
/// it closes when the worker disconnects or goes silent.
pub(super) async fn recv(
    in_rx: &mut mpsc::Receiver<worker_message::Msg>,
) -> Result<worker_message::Msg> {
    in_rx
        .recv()
        .await
        .ok_or_else(|| err_msg("worker disconnected or went silent"))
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

/// The scratch path of the output a build is known by: `out`, else the
/// first by name. Neither `id` nor `key` joins a usage line to a
/// derivation; this path does.
fn out_path(req: &BuildRequest) -> &str {
    named_output(req).map_or("", |(_, path)| path.as_str())
}

fn log_usage(job: &Job, worker: &str, exit_code: i32, u: &BuildUsage) {
    tracing::info!(
        id = job.id,
        key = job.key,
        drv = drv_name(&job.req).unwrap_or_default(),
        out_path = out_path(&job.req),
        worker,
        exit_code,
        wall_ms = u.wall_ms,
        cpu_usec = u.cpu_usec,
        peak_memory_bytes = u.peak_memory_bytes,
        oom_killed = u.oom_killed,
        "build usage"
    );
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

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Mutex;

    use tracing::subscriber::DefaultGuard;

    use super::*;
    use crate::hub::worker_loop;
    use crate::proto::{Register, WorkerMessage};

    /// What a subscriber wrote.
    #[derive(Clone, Default)]
    struct Written(Arc<Mutex<Vec<u8>>>);

    impl Written {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl io::Write for Written {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A build with these outputs.
    fn job(outputs: &[(&str, &str)]) -> Job {
        Job {
            id: "j".into(),
            key: "k".into(),
            req: BuildRequest {
                outputs: outputs
                    .iter()
                    .map(|(o, p)| ((*o).to_owned(), (*p).to_owned()))
                    .collect(),
                ..Default::default()
            },
            tmp_dir_pack: Arc::new(Vec::new()),
            features: vec![],
            replay: Arc::new(Replay::default()),
            listing: Mutex::default(),
            attempts: 0,
            queued_at: Instant::now(),
        }
    }

    /// What this thread logs while the guard lives.
    fn capture() -> (Written, DefaultGuard) {
        let written = Written::default();
        let sink = written.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || sink.clone())
            .finish();
        (written, tracing::subscriber::set_default(subscriber))
    }

    /// The usage line of a build with these outputs.
    fn usage_line(outputs: &[(&str, &str)]) -> String {
        let (written, _guard) = capture();
        log_usage(&job(outputs), "", 0, &BuildUsage::default());
        written.text()
    }

    /// The name is the session's, as in the `dispatching build` line. The
    /// worker holds the build's key, so the hub assigns it unasked.
    #[tokio::test]
    async fn the_usage_line_names_the_worker_that_ran_the_build() {
        let (written, _guard) = capture();
        let state = Arc::new(HubState::for_test(Duration::ZERO));
        let job = job(&[]);
        let mut client = job.replay.subscribe().await;
        let register = Register {
            worker_name: "w1".into(),
            resumable_keys: vec![job.key.clone()],
            ..Default::default()
        };
        state.queue.lock().await.push_back(job);
        let (out_tx, mut from_hub) = mpsc::channel(64);
        let (to_hub, in_rx) = mpsc::channel(64);
        tokio::spawn(worker_loop(state, register, out_tx, in_rx));
        let assigned = from_hub.recv().await.expect("the session ended");
        let Some(hub_message::Msg::Assignment(a)) = assigned.unwrap().msg else {
            panic!("the hub's first message is not the assignment");
        };
        let result = BuildResult {
            build_id: a.build_id,
            exit_code: 1,
            usage: Some(BuildUsage::default()),
            ..Default::default()
        };
        let msg = Some(worker_message::Msg::Result(result));
        to_hub.send(WorkerMessage { msg }).await.unwrap();
        // The hub closes the client's stream when the build has ended.
        while client.recv().await.is_some() {}
        let log = written.text();
        let usage = log.lines().find(|l| l.contains("build usage"));
        assert!(
            usage.is_some_and(|l| l.contains(r#"worker="w1" "#)),
            "{log}"
        );
    }

    #[test]
    fn the_usage_line_names_the_output_path() {
        let line = usage_line(&[("dev", "/nix/store/h-x-dev"), ("out", "/nix/store/h-x")]);
        assert!(line.contains(r#"out_path="/nix/store/h-x" "#), "{line}");
        let line = usage_line(&[("lib", "/nix/store/h-x-lib"), ("dev", "/nix/store/h-x-dev")]);
        assert!(line.contains(r#"out_path="/nix/store/h-x-dev" "#), "{line}");
        let line = usage_line(&[]);
        assert!(line.contains(r#"out_path="" "#), "{line}");
    }

    #[test]
    fn the_usage_line_names_the_derivation() {
        let out = "/nix/store/00000000000000000000000000000000-hello-2.12";
        let dev = "/nix/store/00000000000000000000000000000000-hello-2.12-dev";
        let line = usage_line(&[("dev", dev), ("out", out)]);
        assert!(line.contains(r#"drv="hello-2.12" "#), "{line}");
        let line = usage_line(&[("dev", dev)]);
        assert!(line.contains(r#"drv="hello-2.12" "#), "{line}");
        let line = usage_line(&[]);
        assert!(line.contains(r#"drv="" "#), "{line}");
    }
}
