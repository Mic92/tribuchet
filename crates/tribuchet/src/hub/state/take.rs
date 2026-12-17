//! Which queued build a worker session takes.

use super::{HubState, Job, WorkerCaps};

impl HubState {
    pub(in crate::hub) async fn take_job(&self, caps: &WorkerCaps, worker: u64) -> Option<Job> {
        // On a worker that declared a build timeout a lost key's run never
        // shares it: it goes only to one holding nothing, one holding it
        // takes nothing else, and while it waits the first busy one that
        // asks takes nothing new until it is empty.
        let limited = self.limited(worker);
        loop {
            let (busy, alone, draining) = self.residence.lock().unwrap().of(worker);
            if limited && alone {
                return None;
            }
            let mut wants_room = false;
            let job = {
                let mut queue = self.queue.lock().await;
                let held = self.held.lock().unwrap();
                let elsewhere = |key: &str| {
                    held.iter()
                        .any(|(id, keys)| *id != worker && keys.contains(key))
                };
                let pos = queue.iter().position(|j| {
                    if !caps.serves(&j.req.system, &j.features) || elsewhere(&j.key) {
                        return false;
                    }
                    if limited && self.lost.has(&j.key) {
                        wants_room |= busy;
                        return !busy;
                    }
                    !(limited && draining)
                });
                if limited {
                    self.residence.lock().unwrap().drain_for(worker, wants_room);
                }
                match pos {
                    Some(pos) => queue.remove(pos)?,
                    // Drained for a lost key no longer waiting.
                    None if limited && draining && !wants_room => continue,
                    None => return None,
                }
            };
            // Abandoned while queued (every attach client gone): drop it
            // here, at the moment it would have occupied a build slot.
            if job.replay.has_subscribers().await {
                return Some(job);
            }
            tracing::info!(id = job.id, "dropping queued build: no client attached");
            self.finish(&job).await;
        }
    }
}
