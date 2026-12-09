//! Build submission: request validation, dedupe keys, the AttachHub service.

use std::collections::HashSet;
use std::path::{Component, Path};
use std::sync::{Arc, Mutex};
#[cfg(test)]
use std::time::Duration;
use std::time::Instant;

use prost::Message;
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::{Request, Response, Status, Streaming};

use super::metrics::Metrics;
use super::placement::enqueue;
#[cfg(test)]
use super::relay::DAEMON_ANSWER;
use super::sources;
use super::state::{HubState, Inflight, Job, Replay, Servability, WorkerCaps};
use crate::proto::{
    AttachEvent, BuildMessage, BuildRequest, CLIENT_LIMITS, DECLINE_EXIT_CODE, attach_event,
    attach_hub_server, build_message,
};
use crate::store::{STORE_DIR, valid_store_path};

fn validate_request(req: &BuildRequest) -> Result<(), Status> {
    let bad = |what: &str, p: &str| {
        Status::invalid_argument(format!("{what} is not a valid store path: {p}"))
    };
    // A client-chosen store_dir would turn the root hub into an
    // arbitrary-file-read (and the worker sandbox into worse).
    if req.store_dir != STORE_DIR {
        return Err(Status::invalid_argument("invalid store dir"));
    }
    let mut seen_inputs = HashSet::new();
    for p in &req.input_paths {
        if !valid_store_path(&req.store_dir, p) {
            return Err(bad("input path", p));
        }
        if !seen_inputs.insert(p) {
            return Err(Status::invalid_argument(format!(
                "duplicate input path {p}"
            )));
        }
    }
    let mut seen_outputs = HashSet::new();
    for p in req.outputs.values() {
        if !valid_store_path(&req.store_dir, p) {
            return Err(bad("output path", p));
        }
        if !seen_outputs.insert(p) {
            return Err(Status::invalid_argument(format!(
                "duplicate output path {p}"
            )));
        }
        if seen_inputs.contains(p) {
            return Err(Status::invalid_argument(format!(
                "output path {p} is also an input"
            )));
        }
    }
    // Nix builders are absolute store paths; anything else would also be
    // option-injectable into sandbox-exec on Darwin workers.
    if !req.builder.starts_with('/') {
        return Err(Status::invalid_argument("builder must be an absolute path"));
    }
    // Where the worker mounts/symlinks the shipped build dir: "/build"
    // from Linux clients, the real per-build topTmpDir from Darwin.
    let tmp_in_sandbox = Path::new(&req.tmp_dir_in_sandbox);
    if !tmp_in_sandbox.is_absolute()
        || tmp_in_sandbox
            .components()
            .any(|c| !matches!(c, Component::RootDir | Component::Normal(_)))
        || req.tmp_dir_in_sandbox.starts_with(STORE_DIR)
    {
        return Err(Status::invalid_argument("invalid tmpDirInSandbox"));
    }
    Ok(())
}

/// Cap on the client-shipped tmp dir archive: it is buffered in hub
/// memory for the lifetime of the job (redispatch resends it).
const MAX_TMP_DIR_BYTES: usize = 64 * 1024 * 1024;

/// Read the client submission stream: the request first, then the
/// zstd-packed build tmp dir up to its eof chunk.
async fn read_submission(
    stream: &mut Streaming<BuildMessage>,
) -> Result<(BuildRequest, Vec<u8>), Status> {
    let bad = |what: &str| Status::invalid_argument(format!("malformed submission stream: {what}"));
    let Some(build_message::Msg::Request(req)) = stream.message().await?.and_then(|m| m.msg) else {
        return Err(bad("expected the build request first"));
    };
    let mut pack = Vec::new();
    loop {
        let Some(build_message::Msg::TmpDir(chunk)) = stream.message().await?.and_then(|m| m.msg)
        else {
            return Err(bad("expected tmp dir archive chunks"));
        };
        if pack.len() + chunk.zstd_chunk.len() > MAX_TMP_DIR_BYTES {
            return Err(Status::resource_exhausted("tmp dir archive too large"));
        }
        pack.extend(chunk.zstd_chunk);
        if chunk.eof {
            return Ok((req, pack));
        }
    }
}

/// Hash of the whole request but its client's limits, plus the tmp dir
/// pack. prost maps are BTreeMaps, so the encoding is deterministic.
pub(super) fn dedupe_key(req: &BuildRequest, tmp_dir_pack: &[u8]) -> String {
    // The build, not its client's limits: a client asking other limits joins
    // the build in flight, which keeps those of the request that dispatched
    // it, as Nix's own path locks do. Zero fields are not encoded, so keys
    // are those from before the limits were sent.
    let req = BuildRequest {
        timeout_secs: 0,
        max_silent_secs: 0,
        ..req.clone()
    };
    let mut h = Sha256::new();
    let buf = req.encode_to_vec();
    h.update((buf.len() as u64).to_le_bytes());
    h.update(&buf);
    h.update(tmp_dir_pack);
    hex::encode(h.finalize())
}

/// The features a worker must advertise to be handed `req`: the
/// derivation's own, and CLIENT_LIMITS for a client's limit. A worker
/// predating the limits would ignore them, and the Nix that sent them no
/// longer counts them.
fn job_features(req: &BuildRequest) -> Vec<String> {
    let mut features = req.required_features.clone();
    if req.timeout_secs > 0 || req.max_silent_secs > 0 {
        features.push(CLIENT_LIMITS.to_owned());
    }
    features
}

/// Whether a worker with `caps` is handed `job` by a key it holds: always,
/// as before the limits, but a build that carries a client's limit only
/// where the worker applies limits.
pub(super) fn resumes(caps: &WorkerCaps, job: &Job) -> bool {
    let limited = job.features.iter().any(|f| f == CLIENT_LIMITS);
    !limited || caps.serves(&job.req.system, &[CLIENT_LIMITS.to_owned()])
}

/// A response to a submission, marked: the mark tells attach that this hub
/// passes a client's limits on. A hub predating them drops them, its
/// responses carry no mark, and attach then declines.
fn marked(events: BuildStream) -> Response<BuildStream> {
    let mut response = Response::new(events);
    response
        .metadata_mut()
        .insert(CLIENT_LIMITS, MetadataValue::from_static("1"));
    response
}

fn new_id() -> String {
    let mut buf = [0u8; 16];
    getrandom::fill(&mut buf).expect("read system randomness");
    hex::encode(buf)
}

pub(super) struct AttachSvc {
    pub(super) state: Arc<HubState>,
}

type BuildStream = ReceiverStream<Result<AttachEvent, Status>>;

impl AttachSvc {
    /// Block until a worker can serve `system`+`features`, or return a
    /// decline stream (single exit-code event, so a patched Nix falls
    /// back to a local build). `None` means a worker is now available.
    /// Platforms we never expect to see decline without any wait.
    async fn await_capable_worker(
        &self,
        system: &str,
        features: &[String],
    ) -> Option<Response<BuildStream>> {
        let decline = || {
            tracing::info!(system, "no capable worker; declining");
            Metrics::inc(&self.state.metrics.declined);
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let _ = tx.try_send(Ok(AttachEvent {
                event: Some(attach_event::Event::ExitCode(DECLINE_EXIT_CODE)),
            }));
            marked(ReceiverStream::new(rx))
        };
        loop {
            // Arm the wakeup before checking, else a worker registering
            // in the gap would be missed.
            let notified = self.state.caps_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let deadline = match self.state.servability(system, features) {
                Servability::Now => return None,
                Servability::Never => return Some(decline()),
                Servability::ExpectedBy(at) => at,
            };
            tracing::info!(system, "no capable worker yet; waiting");
            tokio::select! {
                () = &mut notified => {}
                () = tokio::time::sleep_until(deadline.into()) => {}
            }
        }
    }
}

#[tonic::async_trait]
impl attach_hub_server::AttachHub for AttachSvc {
    type BuildStream = ReceiverStream<Result<AttachEvent, Status>>;

    async fn build(
        &self,
        request: Request<Streaming<BuildMessage>>,
    ) -> Result<Response<Self::BuildStream>, Status> {
        let (req, tmp_dir_pack) = read_submission(&mut request.into_inner()).await?;
        self.admit(req, tmp_dir_pack).await
    }
}

impl AttachSvc {
    /// Admit a submission read off its stream: decline it, join the build
    /// in flight with its key, or queue it.
    pub(super) async fn admit(
        &self,
        req: BuildRequest,
        tmp_dir_pack: Vec<u8>,
    ) -> Result<Response<BuildStream>, Status> {
        if req.outputs.is_empty() {
            return Err(Status::invalid_argument("build request without outputs"));
        }
        validate_request(&req)?;
        let tmp_dir_pack = Arc::new(tmp_dir_pack);
        let key = dedupe_key(&req, &tmp_dir_pack);

        let features = job_features(&req);
        if let Some(declined) = self.await_capable_worker(&req.system, &features).await {
            return Ok(declined);
        }

        let paths: Vec<String> = req.outputs.values().cloned().collect();
        let rx = loop {
            // Registered before the checks so a release in between
            // is not missed.
            let released = self.state.inflight.lock().unwrap().released.clone();
            let notified = released.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let existing = self
                .state
                .inflight
                .lock()
                .unwrap()
                .by_key
                .get(&key)
                .cloned();
            if let Some(replay) = existing {
                tracing::info!(key, "deduplicating build submission");
                break replay.subscribe().await;
            }
            let replay = Arc::new(Replay::default());
            // A different request claiming an in-flight scratch path
            // would race the other client's unpack at the same dest, so
            // wait for it to finish (e.g. an abandoned earlier attempt).
            let Some(listing) = Inflight::list(&self.state.inflight, &key, paths.clone(), &replay)
            else {
                tracing::info!(
                    key,
                    "output path held by a different in-flight build; waiting"
                );
                notified.await;
                continue;
            };
            // Listed, the build is queued whatever becomes of this handler,
            // as a client may join it from now on: the lookup and the push
            // are a task, begun before this handler next yields, that no
            // cancelled submission drops. It waits for this handler's
            // subscription (or its end), so its push's sweep cannot end the
            // build first. A joining submission looks nothing up.
            let (subscribed, on_subscribed) = oneshot::channel::<()>();
            let state = self.state.clone();
            let joined = replay.clone();
            tokio::spawn(async move {
                let id = new_id();
                let unqueued = Unqueued(Some((id.clone(), replay.clone())));
                let _ = on_subscribed.await;
                let sources = sources::of(&state.daemon_pool, &req).await;
                let path = state.used.path(&req);
                let job = Job {
                    id,
                    key,
                    req,
                    tmp_dir_pack,
                    features,
                    path,
                    sources,
                    replay,
                    listing: Mutex::new(Some(listing)),
                    attempts: 0,
                    queued_at: Instant::now(),
                };
                tracing::info!(id = job.id, system = job.req.system, "queueing build");
                Metrics::inc(&state.metrics.submitted);
                enqueue(&mut *state.queue.lock().await, job);
                unqueued.queued();
                state.notify.notify_waiters();
                // Close the check-then-queue race: the last capable worker
                // may have disconnected (and swept the queue) between the
                // capability check above and this push.
                state.fail_unservable().await;
            });
            let rx = joined.subscribe().await;
            let _ = subscribed.send(());
            break rx;
        };
        Ok(marked(ReceiverStream::new(rx)))
    }
}

/// Once `state`'s queue holds more than `before` builds: an answered
/// submission's push is a task of its own (`admit_from`) that may not
/// have run yet. Polled by the clock, so that a paused one advances,
/// and bounded by DAEMON_ANSWER, the latest its lookup ends.
#[cfg(test)]
pub(super) async fn pushed_past(state: &HubState, before: usize) {
    let pushed = async {
        while state.queue.lock().await.len() <= before {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let bound = tokio::time::timeout(DAEMON_ANSWER, pushed);
    assert!(bound.await.is_ok(), "not queued");
}

/// A listed build's replay, until its build is queued: should the task
/// that queues it end first (a panic), the build ends, unlisted as its
/// listing drops, so that no client waits on it forever.
struct Unqueued(Option<(String, Arc<Replay>)>);

impl Unqueued {
    fn queued(mut self) {
        self.0 = None;
    }
}

impl Drop for Unqueued {
    fn drop(&mut self) {
        let Some((id, replay)) = self.0.take() else {
            return;
        };
        tracing::error!(id, "a listed build was never queued; ending it");
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move { replay.finish().await });
        }
    }
}

#[cfg(test)]
#[path = "submit/tests.rs"]
mod tests;
