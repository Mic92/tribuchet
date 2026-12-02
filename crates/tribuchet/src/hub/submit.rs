//! Build submission: request validation, dedupe keys, the AttachHub service.

use std::collections::HashSet;
use std::path::{Component, Path};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use prost::Message;
use sha2::{Digest, Sha256};
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::{Request, Response, Status, Streaming};

use super::metrics::Metrics;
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

/// Hash of the whole request but its client's limits and canLocal, plus
/// the tmp dir pack. prost maps are BTreeMaps, so the encoding is
/// deterministic.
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
        can_local: bool,
    ) -> Option<Response<BuildStream>> {
        let decline = || {
            tracing::info!(system, can_local, "no capable worker; declining");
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
        // Unsaid (a Nix or attach predating canLocal): the rule before it,
        // any build without network.
        let can_local = req.can_local.unwrap_or(!req.fixed_output);

        let features = job_features(&req);
        let declined = self.await_capable_worker(&req.system, &features, can_local);
        if let Some(declined) = declined.await {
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
                if let Some(rx) = replay.join(can_local).await {
                    break rx;
                }
                // Its answer was decided before this client came: once it
                // is unlisted, this client starts a build of its own.
                notified.await;
                continue;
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
            let rx = replay.subscribe_as(can_local).await;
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
            tracing::info!(id = job.id, system = job.req.system, "queueing build");
            Metrics::inc(&self.state.metrics.submitted);
            self.state.queue.lock().await.push_back(job);
            self.state.notify.notify_waiters();
            break rx;
        };
        // Close the check-then-queue race: the last capable worker may
        // have disconnected (and swept the queue) between the capability
        // check above and the push.
        self.state.fail_unservable().await;
        Ok(marked(ReceiverStream::new(rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::time::Duration;

    /// 32-char base32 hash part for synthetic store paths.
    const H: &str = "00000000000000000000000000000000";

    fn base_request() -> BuildRequest {
        BuildRequest {
            system: "x86_64-linux".into(),
            builder: format!("/nix/store/{H}-bash/bin/bash"),
            args: vec!["-c".into(), "true".into()],
            env: BTreeMap::default(),
            outputs: [("out".to_string(), format!("/nix/store/{H}-out"))].into(),
            input_paths: vec![format!("/nix/store/{H}-dep")],
            tmp_dir_in_sandbox: "/build".into(),
            store_dir: "/nix/store".into(),
            ..Default::default()
        }
    }

    #[test]
    fn request_validation() {
        assert!(validate_request(&base_request()).is_ok());

        let mut req = base_request();
        req.store_dir = "/etc".into();
        req.input_paths = vec!["/etc/shadow".into()];
        req.outputs = [("out".to_string(), "/etc/out".to_string())].into();
        assert!(validate_request(&req).is_err());

        let mut req = base_request();
        req.builder = "-p".into();
        assert!(validate_request(&req).is_err());

        let mut req = base_request();
        req.tmp_dir_in_sandbox = "relative".into();
        assert!(validate_request(&req).is_err());

        // Darwin clients send the real per-build tmp dir path.
        let mut req = base_request();
        req.tmp_dir_in_sandbox = "/private/tmp/nix-build-foo.drv-0".into();
        assert!(validate_request(&req).is_ok());

        let mut req = base_request();
        req.tmp_dir_in_sandbox = "/build/../etc".into();
        assert!(validate_request(&req).is_err());

        let mut req = base_request();
        req.tmp_dir_in_sandbox = format!("/nix/store/{H}-x");
        assert!(validate_request(&req).is_err());

        let mut req = base_request();
        req.input_paths = vec![format!("/nix/store/{H}-dep"), format!("/nix/store/{H}-dep")];
        assert!(validate_request(&req).is_err());

        let mut req = base_request();
        req.outputs
            .insert("doc".into(), format!("/nix/store/{H}-out"));
        assert!(validate_request(&req).is_err());

        let mut req = base_request();
        req.outputs = [("out".to_string(), format!("/nix/store/{H}-dep"))].into();
        assert!(validate_request(&req).is_err());
    }

    #[test]
    fn dedupe_key_binds_full_request() {
        let a = dedupe_key(&base_request(), b"");
        assert_eq!(a, dedupe_key(&base_request(), b""));
        let mut req = base_request();
        req.args = vec!["-c".into(), "false".into()];
        assert_ne!(a, dedupe_key(&req, b""));
        let mut req = base_request();
        req.env.insert("X".into(), "1".into());
        assert_ne!(a, dedupe_key(&req, b""));
        assert_ne!(a, dedupe_key(&base_request(), b"other .attrs.sh"));
        let req = BuildRequest {
            timeout_secs: 600,
            max_silent_secs: 60,
            ..base_request()
        };
        assert_eq!(a, dedupe_key(&req, b""));
        for can_local in [Some(true), Some(false)] {
            let req = BuildRequest {
                can_local,
                ..base_request()
            };
            assert_eq!(a, dedupe_key(&req, b""), "can_local {can_local:?}");
        }
    }

    /// A client's limit makes the build one for workers that apply
    /// limits; a build without one is for any worker of its system.
    #[test]
    fn a_limit_requires_a_worker_that_applies_it() {
        assert!(job_features(&base_request()).is_empty());
        let mut req = base_request();
        req.timeout_secs = 600;
        assert_eq!(job_features(&req), [CLIENT_LIMITS]);
        let mut req = base_request();
        req.max_silent_secs = 60;
        assert_eq!(job_features(&req), [CLIENT_LIMITS]);
    }

    /// A worker for `base_request`'s system advertising `features`.
    fn worker(features: &[&str]) -> WorkerCaps {
        let features = features.iter().map(|f| (*f).to_owned()).collect();
        WorkerCaps {
            name: "w".into(),
            connected_at: Instant::now(),
            systems: [("x86_64-linux".to_owned(), features)].into(),
            max_jobs: 1,
        }
    }

    /// A hub past its startup window with `workers` connected, ids from 1.
    fn hub(workers: &[&WorkerCaps]) -> AttachSvc {
        let state = Arc::new(HubState::for_test(Duration::ZERO));
        let ids = (1..).zip(workers.iter().map(|w| (*w).clone()));
        state.worker_caps.lock().unwrap().extend(ids);
        AttachSvc { state }
    }

    fn limited() -> BuildRequest {
        BuildRequest {
            timeout_secs: 600,
            ..base_request()
        }
    }

    /// With only a worker predating the limits, a submission that carries
    /// one is declined, so that Nix counts it in its own build; one without
    /// is queued as before. The decline is this hub's, and says so.
    #[tokio::test]
    async fn a_limit_is_declined_where_no_worker_applies_it() {
        let svc = hub(&[&worker(&[])]);
        let declined = svc.admit(limited(), Vec::new()).await.unwrap();
        assert!(
            svc.state.queue.lock().await.is_empty(),
            "queued for a worker that ignores its limit"
        );
        assert!(declined.metadata().contains_key(CLIENT_LIMITS));
        let mut events = declined.into_inner().into_inner();
        let code = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
        assert_eq!(events.try_recv().unwrap().unwrap().event, Some(code));
        let _client = svc.admit(base_request(), Vec::new()).await.unwrap();
        assert!(svc.state.queue.lock().await[0].features.is_empty());
    }

    /// canLocal is each client's: clients whose Nix can and cannot build a
    /// request share its build, each declined or not as it said, or by the
    /// rule before canLocal (a build without network) if unsaid.
    #[tokio::test(start_paused = true)]
    async fn each_client_of_a_build_says_whether_its_nix_builds_it() {
        let svc = hub(&[&worker(&[])]);
        let mut clients = Vec::new();
        for can_local in [Some(true), Some(false), None] {
            let req = BuildRequest {
                can_local,
                ..base_request()
            };
            // A client kept from the build in flight waits for it to end.
            let admitted =
                tokio::time::timeout(Duration::from_secs(10), svc.admit(req, Vec::new()));
            clients.push(admitted.await.expect("joined no build").unwrap());
        }
        assert_eq!(svc.state.queue.lock().await.len(), 1, "not one build");
        let replay = svc.state.queue.lock().await[0].replay.clone();
        let decline = vec![attach_event::Event::ExitCode(DECLINE_EXIT_CODE)];
        assert_eq!(
            replay.decide(decline, true, true).await,
            (2, 1),
            "declined, waiting"
        );
    }

    /// With a worker that applies limits, the submission is queued for such
    /// a worker and the response says that this hub passes the limits on.
    #[tokio::test]
    async fn a_limit_is_admitted_for_a_worker_that_applies_it() {
        let svc = hub(&[&worker(&[CLIENT_LIMITS])]);
        let admitted = svc.admit(limited(), Vec::new()).await.unwrap();
        assert_eq!(svc.state.queue.lock().await[0].features, [CLIENT_LIMITS]);
        assert!(admitted.metadata().contains_key(CLIENT_LIMITS));
    }

    /// A worker predating the limits whose key the hub still lists is not
    /// handed a resubmission that carries one, and does not keep it from a
    /// worker that applies limits.
    #[tokio::test]
    async fn a_held_key_hands_no_limit_to_a_worker_predating_limits() {
        let (old, new) = (worker(&["kvm"]), worker(&[CLIENT_LIMITS, "kvm"]));
        let svc = hub(&[&old, &new]);
        let state = &svc.state;
        let req = BuildRequest {
            required_features: vec!["kvm".into()],
            ..limited()
        };
        let _client = svc.admit(req.clone(), Vec::new()).await.unwrap();
        let key = dedupe_key(&req, b"");
        state.held.lock().unwrap().insert(1, [key].into());
        assert!(
            state.take_job_by_key(&old, 1).await.is_none(),
            "handed by key to a worker that ignores its limit"
        );
        assert!(
            state.take_job(&new, 2).await.is_some(),
            "kept for a worker that is not handed it"
        );
    }

    /// A build without a limit is its holder's by key whatever the holder
    /// advertises now, as before the limits: a worker that registered again
    /// without a feature the build requires resumes it, and no other takes it.
    #[tokio::test]
    async fn a_held_key_without_a_limit_stays_with_its_holder() {
        let (holder, other) = (worker(&[]), worker(&["kvm"]));
        let svc = hub(&[&holder, &other]);
        let state = &svc.state;
        let req = BuildRequest {
            required_features: vec!["kvm".into()],
            ..base_request()
        };
        let _client = svc.admit(req.clone(), Vec::new()).await.unwrap();
        let key = dedupe_key(&req, b"");
        state.held.lock().unwrap().insert(1, [key].into());
        assert!(
            state.take_job(&other, 2).await.is_none(),
            "taken from the worker that holds its key"
        );
        assert!(
            state.take_job_by_key(&holder, 1).await.is_some(),
            "not resumed by the worker that holds its key"
        );
    }

    /// A build that carries a limit stays its holder's by key too where the
    /// holder applies limits: no other such worker takes it, and its holder
    /// resumes it.
    #[tokio::test]
    async fn a_held_key_with_a_limit_stays_with_a_holder_that_applies_it() {
        let (holder, other) = (worker(&[CLIENT_LIMITS]), worker(&[CLIENT_LIMITS, "kvm"]));
        let svc = hub(&[&holder, &other]);
        let state = &svc.state;
        let req = BuildRequest {
            required_features: vec!["kvm".into()],
            ..limited()
        };
        let _client = svc.admit(req.clone(), Vec::new()).await.unwrap();
        let key = dedupe_key(&req, b"");
        state.held.lock().unwrap().insert(1, [key].into());
        assert!(
            state.take_job(&other, 2).await.is_none(),
            "taken from the worker that holds its key"
        );
        assert!(
            state.take_job_by_key(&holder, 1).await.is_some(),
            "not resumed by the worker that holds its key"
        );
    }

    /// Strings shifted between adjacent sections must not collide:
    /// args `["-c", "K", "V"]` with no env and args `["-c"]` with
    /// env `{K: V}` would feed identical bytes without section counts.
    #[test]
    fn dedupe_key_separates_sections() {
        let mut a = base_request();
        a.args = vec!["-c".into(), "K".into(), "V".into()];
        a.env.clear();
        let mut b = base_request();
        b.args = vec!["-c".into()];
        b.env = [("K".to_string(), "V".to_string())].into();
        assert_ne!(dedupe_key(&a, b""), dedupe_key(&b, b""));
    }
}
