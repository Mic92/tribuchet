//! Runs of builds the hub ended that their worker still lists as held.

use std::collections::HashSet;

use tokio::time::Instant;

use super::relay::CANCEL_GRACE;
use super::state::{HubState, Job};
use crate::proto::CancelBuild;

/// The build last dispatched to a worker under a key.
pub(super) struct Run {
    id: String,
    /// The listing of the worker's present session at which the run
    /// was first seen with no build listed under its key, while no
    /// listing since has seen one.
    unwanted_since: Option<Instant>,
}

impl HubState {
    /// Build `job` goes to worker `name`: `strays` may stop that run.
    pub(super) fn ran(&self, name: &str, job: &Job) {
        let run = Run {
            id: job.id.clone(),
            unwanted_since: None,
        };
        let mut ran = self.ran.lock().unwrap();
        let on = ran.entry(name.to_owned()).or_default();
        on.insert(job.key.clone(), run);
    }

    /// The keys of the queued builds, which `strays` counts as wanted.
    pub(super) async fn queued_keys(&self) -> HashSet<String> {
        let queue = self.queue.lock().await;
        queue.iter().map(|j| j.key.clone()).collect()
    }

    /// Hands `send` a Cancel for each run session `worker` of worker
    /// `name` lists as held, of a build this hub dispatched there,
    /// under whose key no build was wanted (`queued`, or listed for
    /// dedupe) at this session's listings for over `CANCEL_GRACE`
    /// (`first`, the registration's, starts the count anew): nothing
    /// else the hub sends ends such a run. A build held from before a
    /// hub restart has no note. `send` says whether it took the Cancel.
    pub(super) fn strays(
        &self,
        worker: u64,
        name: &str,
        (first, queued): (bool, HashSet<String>),
        mut send: impl FnMut(CancelBuild) -> bool,
    ) {
        let inflight = self.inflight.lock().unwrap();
        let held = self.held.lock().unwrap();
        let mut ran = self.ran.lock().unwrap();
        let (Some(held), Some(on)) = (held.get(&worker), ran.get_mut(name)) else {
            return;
        };
        let now = Instant::now();
        on.retain(|k, run| {
            let wanted = queued.contains(k) || inflight.by_key.contains_key(k);
            if wanted || first {
                run.unwanted_since = None;
            }
            // A note ends with its run: the key is neither held nor wanted.
            if wanted || !held.contains(k) {
                return wanted;
            }
            let since = *run.unwanted_since.get_or_insert(now);
            let cancel = CancelBuild {
                build_id: run.id.clone(),
                dedupe_key: k.clone(),
            };
            // The note goes with its Cancel; one not taken is tried again.
            now.duration_since(since) <= CANCEL_GRACE || !send(cancel)
        });
    }
}
