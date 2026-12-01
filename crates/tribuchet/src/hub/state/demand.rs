//! Which queued build a worker session may be handed.

use std::collections::{HashMap, HashSet};

use super::super::submit::resumes;
use super::{Job, WorkerCaps};

/// Whether session `worker`, serving `caps`, may be handed the queued
/// `job`: it serves the job's system and features, and no other session
/// that may be handed it (`all`, by `resumes`) holds its key.
pub(super) fn may_take(
    caps: &WorkerCaps,
    held: &HashMap<u64, HashSet<String>>,
    all: &HashMap<u64, WorkerCaps>,
    worker: u64,
    job: &Job,
) -> bool {
    // A key is left to a holder that may be handed the job.
    let serves = |id, j: &Job| all.get(id).is_none_or(|c| resumes(c, j));
    let elsewhere = |j: &Job| {
        held.iter()
            .any(|(id, keys)| *id != worker && keys.contains(&j.key) && serves(id, j))
    };
    caps.serves(&job.req.system, &job.features) && !elsewhere(job)
}
