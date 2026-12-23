//! Which queued build a worker session may be handed.

use std::collections::{HashMap, HashSet};

use super::{Job, WorkerCaps, resumes};

/// Whether session `worker`, serving `caps`, may be handed the queued
/// `job`: it serves the job's system and features, and no other session
/// holds its key that may be handed the job (`all`, every session's caps).
pub(super) fn may_take(
    caps: &WorkerCaps,
    held: &HashMap<u64, HashSet<String>>,
    all: &HashMap<u64, WorkerCaps>,
    worker: u64,
    job: &Job,
) -> bool {
    let serves = |id| all.get(id).is_none_or(|c| resumes(c, job));
    let elsewhere = |key: &str| {
        held.iter()
            .any(|(id, keys)| *id != worker && keys.contains(key) && serves(id))
    };
    caps.serves(&job.req.system, &job.features) && !elsewhere(&job.key)
}
