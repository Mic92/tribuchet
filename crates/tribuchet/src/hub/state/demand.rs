//! Which queued build a worker session may be handed.

use std::collections::{HashMap, HashSet};

use super::{Job, WorkerCaps};

/// Whether session `worker`, serving `caps`, may be handed the queued
/// `job`: it serves the job's system and features, and no other session
/// holds its key.
pub(super) fn may_take(
    caps: &WorkerCaps,
    held: &HashMap<u64, HashSet<String>>,
    worker: u64,
    job: &Job,
) -> bool {
    let elsewhere = |key: &str| {
        held.iter()
            .any(|(id, keys)| *id != worker && keys.contains(key))
    };
    caps.serves(&job.req.system, &job.features) && !elsewhere(&job.key)
}
