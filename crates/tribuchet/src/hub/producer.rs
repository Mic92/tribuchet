//! Producers (builder-rpc-v0, proto::producer) at the hub.
//!
//! - A producer's request carries its attach's `attach_id`, which is in
//!   the dedupe key, so another client's goal never joins its run. A
//!   request without one is refused: its attach relays nothing.
//! - A producer returns no scratch outputs and claims no scratch path.
//! - RelayStarted counts, and is acknowledged, only with a token of the
//!   run current now (`RelayRun::tokens`). A run whose build is requeued
//!   is current no more (`Replay::run_lost`).

use std::collections::BTreeMap;
use std::sync::Arc;

use tonic::Streaming;

use super::state::{Job, Replay};
use crate::proto::{BuildMessage, BuildRequest, RelayReady, attach_event, build_message, producer};

/// What a producer's request without an attach_id is told: its attach
/// predates producers, and relays none of its run.
pub(super) const NO_ATTACH_ID: &str = "a dynamic-derivation producer (builder-rpc-v0) needs an \
    attach that relays its run: this request carries no attach_id";

/// Whether `job` is a producer.
pub(super) fn is(job: &Job) -> bool {
    is_request(&job.req)
}

/// Whether `req` is a producer's.
pub(super) fn is_request(req: &BuildRequest) -> bool {
    producer(&req.required_features)
}

/// The scratch outputs `job` returns: a producer none, its outputs
/// being what it submits to the client's Nix itself.
pub(super) fn outputs(job: &Job) -> BTreeMap<String, String> {
    if is(job) {
        BTreeMap::new()
    } else {
        job.req.outputs.clone()
    }
}

/// The scratch paths a submission claims while in flight: a producer's
/// none, as it writes none, so no other goal ever waits on it.
pub(super) fn claims(req: &BuildRequest) -> Vec<String> {
    if is_request(req) {
        Vec::new()
    } else {
        req.outputs.values().cloned().collect()
    }
}

impl Replay {
    /// A RelayStarted naming `token`: whether that is a token of the run
    /// current now.
    fn relay_started_by(&self, token: &[u8]) -> bool {
        let relay = self.relay.lock().unwrap();
        relay.tokens.iter().any(|t| t == token)
    }

    /// The run current now was lost (its build requeued): it is current
    /// no more, so a RelayStarted of it, a splice of a run gone, is not
    /// acknowledged after.
    pub(super) fn run_lost(&self) {
        self.relay.lock().unwrap().tokens.clear();
    }
}

/// Read what a producer's attach sends after its submission: each
/// RelayStarted naming the run current now is acknowledged to the attach
/// (relay_started_ack), until the attach's stream ends. One naming
/// another run (a splice of a run gone) is not.
pub(super) async fn relay_reader(
    mut inbound: Streaming<BuildMessage>,
    replay: Arc<Replay>,
    key: String,
) {
    while let Ok(Some(m)) = inbound.message().await {
        let Some(build_message::Msg::RelayStarted(started)) = m.msg else {
            continue;
        };
        let token = started.handoff_token;
        if !replay.relay_started_by(&token) {
            tracing::info!(key, "RelayStarted of no current run; not acknowledged");
            continue;
        }
        tracing::info!(key, "producer's run reached its client");
        replay
            .publish(attach_event::Event::RelayStartedAck(token))
            .await;
    }
}

/// A fresh handoff token for one dispatch of a producer: 16 random bytes,
/// never logged. Empty for every other build.
pub(super) fn token(job: &Job) -> Vec<u8> {
    if !is(job) {
        return Vec::new();
    }
    let mut buf = vec![0u8; 16];
    getrandom::fill(&mut buf).expect("read system randomness");
    buf
}

/// Tell `job`'s attach where its run's listener is, once the worker
/// started the run (`fresh`: the run current now is this one) or resumed
/// it (one more token of the run current now).
pub(super) async fn relay_ready(job: &Job, token: &[u8], fresh: bool) {
    if token.is_empty() {
        return;
    }
    {
        let mut relay = job.replay.relay.lock().unwrap();
        if fresh {
            relay.tokens.clear();
        }
        relay.tokens.push(token.to_vec());
    }
    let ready = RelayReady {
        handoff_token: token.to_vec(),
        fresh,
    };
    job.replay
        .publish(attach_event::Event::RelayReady(ready))
        .await;
}

#[cfg(test)]
#[path = "producer/tests.rs"]
mod tests;
