//! Build submission: request validation, dedupe keys, the AttachHub service.

use std::collections::HashSet;
use std::path::{Component, Path};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use prost::Message;
use sha2::{Digest, Sha256};
use tonic::metadata::MetadataValue;
use tonic::{Request, Response, Status, Streaming};

use super::metrics::Metrics;
use super::producer;
use super::shadow::{Attached, Client};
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

/// Hash of the whole request but its client's limits, canLocal and a
/// producer's relay_started, plus the tmp dir pack. prost maps are
/// BTreeMaps, so the encoding is deterministic.
pub(super) fn dedupe_key(req: &BuildRequest, tmp_dir_pack: &[u8]) -> String {
    // The build, not its client's limits: a client asking other limits joins
    // the build in flight, which keeps those of the request that dispatched
    // it, as Nix's own path locks do. Zero fields are not encoded, so keys
    // are those from before the limits were sent. canLocal is each client's
    // (Replay::subscribe_as); unset, it is not encoded either.
    let req = BuildRequest {
        timeout_secs: 0,
        max_silent_secs: 0,
        can_local: None,
        relay_started: false,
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

type BuildStream = Attached;

impl AttachSvc {
    /// Block until a worker can serve `system`+`features`, or return a
    /// decline stream (single exit-code event, so a patched Nix falls
    /// back to a local build). `None` means a worker is now available.
    /// Platforms we never expect to see decline without any wait.
    async fn await_capable_worker(
        &self,
        (key, system): (&str, &str),
        features: &[String],
        can_local: bool,
    ) -> Option<Response<BuildStream>> {
        let decline = || {
            tracing::info!(system, can_local, "no capable worker; declining");
            self.state
                .shadow
                .declined(key, (system, features), can_local);
            Metrics::inc(&self.state.metrics.declined);
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let _ = tx.try_send(Ok(AttachEvent {
                event: Some(attach_event::Event::ExitCode(DECLINE_EXIT_CODE)),
            }));
            marked(Attached::new(rx, Client::untracked()))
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
    type BuildStream = Attached;

    async fn build(
        &self,
        request: Request<Streaming<BuildMessage>>,
    ) -> Result<Response<Self::BuildStream>, Status> {
        let mut inbound = request.into_inner();
        let (req, tmp_dir_pack) = read_submission(&mut inbound).await?;
        self.admit_from(req, tmp_dir_pack, Some(inbound)).await
    }
}

impl AttachSvc {
    /// `admit_from` a submission with nothing sent after it.
    #[cfg(test)]
    pub(super) async fn admit(
        &self,
        req: BuildRequest,
        tmp_dir_pack: Vec<u8>,
    ) -> Result<Response<BuildStream>, Status> {
        self.admit_from(req, tmp_dir_pack, None).await
    }

    /// Admit a submission read off its stream: decline it, join the build
    /// in flight with its key, or queue it. What a producer's attach sends
    /// after it (`inbound`) goes to `producer::relay_reader`.
    async fn admit_from(
        &self,
        req: BuildRequest,
        tmp_dir_pack: Vec<u8>,
        inbound: Option<Streaming<BuildMessage>>,
    ) -> Result<Response<BuildStream>, Status> {
        if req.outputs.is_empty() {
            return Err(Status::invalid_argument("build request without outputs"));
        }
        validate_request(&req)?;
        if producer::is_request(&req) && req.attach_id.is_empty() {
            return Err(Status::failed_precondition(producer::NO_ATTACH_ID));
        }
        if req.relay_started && !producer::is_request(&req) {
            return Err(Status::invalid_argument(producer::NOT_RELAYED));
        }
        let tmp_dir_pack = Arc::new(tmp_dir_pack);
        let key = dedupe_key(&req, &tmp_dir_pack);
        let relayed = inbound.filter(|_| producer::is_request(&req));
        let key_for_reader = key.clone();
        // Unsaid (a Nix or attach predating canLocal): the rule before it,
        // any build without network; a producer's only until its run
        // reached the client, as a resubmission says.
        let can_local = producer::can_local(&req, req.relay_started);
        // What it is once a run reached it (Replay::reached_when).
        let once_relayed = producer::can_local(&req, true);
        let reached = req.relay_started;

        let features = job_features(&req);
        let declined = self.await_capable_worker((&key, &req.system), &features, can_local);
        if let Some(declined) = declined.await {
            return Ok(declined);
        }

        let paths = producer::claims(&req);
        let (rx, client, replay) = loop {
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
                // Its relay_started is this build's already: only the
                // attach that listed it joins it, and says so only after
                // this hub acknowledged its RelayStarted.
                let sys = (req.system.as_str(), features.as_slice());
                let client = || self.state.shadow.submit(&key, sys, can_local);
                let client = || client().relayed(once_relayed);
                if let Some((rx, client)) = replay.join(can_local, client).await {
                    tracing::info!(key, client = client.id, "deduplicating build submission");
                    break (rx, client, replay);
                }
                // Its answer was decided before this client came: once it
                // is unlisted, this client starts a build of its own.
                notified.await;
                continue;
            }
            let replay = Arc::new(Replay::default());
            // A resubmission after a hub restart carries what the hub
            // before acknowledged, before any take can see it.
            if reached {
                replay.relay_started();
            }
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
            let sys = (req.system.as_str(), features.as_slice());
            let client = || self.state.shadow.submit(&key, sys, can_local);
            let client = || client().relayed(once_relayed);
            let joined = replay.join(can_local, client).await;
            let (rx, client) = joined.expect("a build answered before it was listed");
            let joined = replay.clone();
            let job = Job {
                id: new_id(),
                key,
                req,
                tmp_dir_pack,
                features,
                replay,
                listing: Mutex::new(Some(listing)),
                attempts: 0,
                transport_losses: 0,
                queued_at: Instant::now(),
                loss: None,
            };
            tracing::info!(
                id = job.id,
                key = job.key,
                client = client.id,
                system = job.req.system,
                "queueing build"
            );
            Metrics::inc(&self.state.metrics.submitted);
            self.state.queue.lock().await.push_back(job);
            self.state.notify.notify_waiters();
            break (rx, client, joined);
        };
        if let Some(inbound) = relayed {
            tokio::spawn(producer::relay_reader(inbound, replay, key_for_reader));
        }
        // Close the check-then-queue race: the last capable worker may
        // have disconnected (and swept the queue) between the capability
        // check above and the push.
        self.state.fail_unservable().await;
        Ok(marked(Attached::new(rx, client)))
    }
}

#[cfg(test)]
mod tests;
