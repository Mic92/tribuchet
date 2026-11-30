//! Which queued build a worker session takes, and how many.

use super::{HubState, Job};
use crate::proto::RequestJob;

/// What a worker session may still be sent, as totals of the session.
#[derive(Clone, Default)]
pub(in crate::hub) struct Admission {
    /// Builds taken for it, each sent as one assignment.
    taken: u64,
    /// Builds its worker accepts.
    limit: u64,
    /// Builds its worker has slots for.
    slots: u64,
}

impl Admission {
    pub(in crate::hub) fn declare(&mut self, r: &RequestJob) {
        // A worker that sends no count is taken to have seen everything.
        let seen = r.assignments.unwrap_or(self.taken).min(self.taken);
        self.limit = seen + u64::from(r.capacity);
        self.slots = seen + u64::from(r.free_slots.min(r.capacity));
    }

    fn take(&mut self) {
        self.taken += 1;
    }

    /// A build taken was never sent, so the worker will not count it.
    pub(in crate::hub) fn untake(&mut self) {
        self.taken -= 1;
    }

    fn has_room(&self) -> bool {
        self.taken < self.limit
    }

    /// Slots with no build in them or on its way to them.
    fn idle(&self) -> u64 {
        self.slots.saturating_sub(self.taken)
    }
}

impl HubState {
    /// Change a session's admission, unless it has ended. What one
    /// session takes depends on the others, so all look again.
    pub(in crate::hub) fn admission(&self, worker: u64, f: impl FnOnce(&mut Admission)) {
        if let Some(w) = self.worker_caps.lock().unwrap().get_mut(&worker) {
            f(&mut w.admission);
        }
        self.notify.notify_waiters();
    }

    /// Take the next job `worker` serves. With no idle slot it leaves a
    /// job to a session that has one. That session keeps what it finds,
    /// so no two leave a job to each other.
    pub(in crate::hub) async fn take_job(&self, worker: u64) -> Option<Job> {
        loop {
            let job = {
                let mut queue = self.queue.lock().await;
                let held = self.held.lock().unwrap();
                let elsewhere = |key: &str| {
                    held.iter()
                        .any(|(id, keys)| *id != worker && keys.contains(key))
                };
                let workers = self.worker_caps.lock().unwrap();
                let me = workers.get(&worker).filter(|w| w.admission.has_room())?;
                let mut idle: Vec<_> = workers.values().map(|w| (w, w.admission.idle())).collect();
                let mut leave = |j: &Job| {
                    me.admission.idle() == 0
                        && idle
                            .iter_mut()
                            .find(|(w, n)| *n > 0 && w.serves(&j.req.system, &j.features))
                            .map(|(_, n)| *n -= 1)
                            .is_some()
                };
                let pos = queue.iter().position(|j| {
                    me.serves(&j.req.system, &j.features) && !elsewhere(&j.key) && !leave(j)
                })?;
                queue.remove(pos)?
            };
            // Abandoned while queued (every attach client gone): drop it
            // here, at the moment it would have occupied a build slot.
            if job.replay.has_subscribers().await {
                self.admission(worker, Admission::take);
                return Some(job);
            }
            tracing::info!(id = job.id, "dropping queued build: no client attached");
            self.finish(&job).await;
        }
    }

    /// Take a queued job `worker` can resume, regardless of its
    /// capacity. Each held key is honoured once.
    pub(in crate::hub) async fn take_job_by_key(&self, worker: u64) -> Option<Job> {
        let mut queue = self.queue.lock().await;
        let mut held = self.held.lock().unwrap();
        let keys = held.get_mut(&worker)?;
        let pos = queue.iter().position(|j| keys.contains(&j.key))?;
        let job = queue.remove(pos)?;
        keys.remove(&job.key);
        self.admission(worker, Admission::take);
        Some(job)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::hub::state::Replay;
    use crate::hub::state::tests::{caps, queued};

    fn connect(state: &HubState, id: u64) {
        let caps = caps("x86_64-linux", &[]);
        state.worker_caps.lock().unwrap().insert(id, caps);
    }

    fn declare(
        state: &HubState,
        id: u64,
        capacity: u32,
        assignments: Option<u64>,
        free_slots: u32,
    ) {
        let r = RequestJob {
            capacity,
            assignments,
            free_slots,
        };
        state.admission(id, |a| a.declare(&r));
    }

    /// Jobs `worker` takes until it has no room.
    async fn takes(state: &HubState, worker: u64) -> usize {
        let mut n = 0;
        while state.take_job(worker).await.is_some() {
            n += 1;
        }
        n
    }

    #[tokio::test]
    async fn take_job_leaves_held_keys_to_their_holder() {
        let state = HubState::for_test(Duration::ZERO);
        let replay = Arc::new(Replay::default());
        let _rx = replay.subscribe().await;
        state
            .queue
            .lock()
            .await
            .push_back(queued("x86_64-linux", replay));
        state
            .held
            .lock()
            .unwrap()
            .insert(7, ["k1".to_string()].into());
        for id in [7, 8] {
            connect(&state, id);
            declare(&state, id, 1, None, 0);
        }
        assert!(state.take_job(8).await.is_none());
        assert!(state.take_job(7).await.is_some());
    }

    /// Sending a worker too much fails nothing and logs nothing: the
    /// surplus waits on it while other workers are idle.
    #[tokio::test]
    async fn declaration_does_not_grant_assignments_in_flight_again() {
        let state = HubState::for_test(Duration::ZERO);
        let replay = Arc::new(Replay::default());
        let _rx = replay.subscribe().await;
        for _ in 0..9 {
            let job = queued("x86_64-linux", replay.clone());
            state.queue.lock().await.push_back(job);
        }
        connect(&state, 1);
        // (capacity, assignments counted in it, jobs taken)
        for (capacity, counted, taken) in [
            (3, Some(0), 3),
            (2, Some(1), 0),
            (1, Some(2), 0),
            (0, Some(3), 0),
            (1, Some(3), 1),
            // a worker predating the count
            (2, None, 2),
        ] {
            declare(&state, 1, capacity, counted, 0);
            assert_eq!(takes(&state, 1).await, taken, "{capacity} {counted:?}");
        }
    }

    /// A wrong choice shows only as a build that waits for no reason.
    #[tokio::test]
    async fn full_worker_leaves_a_job_per_idle_slot() {
        let state = HubState::for_test(Duration::ZERO);
        let replay = Arc::new(Replay::default());
        let _rx = replay.subscribe().await;
        for id in ["a", "b", "c"] {
            let mut job = queued("x86_64-linux", replay.clone());
            job.id = id.into();
            state.queue.lock().await.push_back(job);
        }
        let (full, free) = (1, 2);
        connect(&state, full);
        connect(&state, free);
        declare(&state, full, 1, Some(0), 0);
        declare(&state, free, 2, Some(0), 1);
        assert_eq!(state.take_job(full).await.unwrap().id, "b");
        assert_eq!(state.take_job(free).await.unwrap().id, "a");
        // the slot is taken now, so nothing is left to it
        declare(&state, full, 1, Some(1), 0);
        assert_eq!(state.take_job(full).await.unwrap().id, "c");
    }
}
