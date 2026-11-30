//! Whether a client's queued build waits for a slot of a worker session.

use std::collections::{HashMap, HashSet};

use super::{HubState, Job, WorkerCaps};

/// Whether session `worker`, serving `caps`, may be handed the queued
/// `job`: it serves the job's system and features, and no other session
/// holds its key. `take_job` and `waits` both ask this.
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

impl HubState {
    /// Whether a queued build that still has a client waits, one that
    /// `take_job` would hand `worker` (the same `may_take`).
    pub(in crate::hub) async fn waits(&self, caps: &WorkerCaps, worker: u64) -> bool {
        let replays: Vec<_> = {
            let queue = self.queue.lock().await;
            let held = self.held.lock().unwrap();
            queue
                .iter()
                .filter(|j| may_take(caps, &held, worker, j))
                .map(|j| j.replay.clone())
                .collect()
        };
        // Asked with the queue unlocked, as `take_job` asks.
        for replay in replays {
            if replay.has_subscribers().await {
                return true;
            }
        }
        false
    }
}
