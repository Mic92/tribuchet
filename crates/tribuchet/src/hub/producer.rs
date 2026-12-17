//! Producers (builder-rpc-v0, proto::producer) at the hub.
//!
//! - A producer's request carries its attach's `attach_id`, which is in
//!   the dedupe key, so another client's goal never joins its run. A
//!   request without one is refused: its attach relays nothing.
//! - A producer returns no scratch outputs and claims no scratch path.

use std::collections::BTreeMap;

use super::state::Job;
use crate::proto::{BuildRequest, producer};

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

#[cfg(test)]
#[path = "producer/tests.rs"]
mod tests;
