//! Lost keys: those a run of which ended with no known cause and that
//! have had no outcome since. Such a key may be the build that took its
//! machine down, so on a worker that declared a build timeout it runs
//! alone (HubState::take_job): every build there ends, so every wait
//! this adds ends too.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use super::state::{HubState, Job};

#[derive(Default)]
pub(super) struct Lost {
    /// Full dedupe keys.
    keys: Mutex<BTreeSet<String>>,
}

impl Lost {
    /// A started run of `key` ended with no known cause.
    pub(super) fn mark(&self, key: &str) {
        if self.keys.lock().unwrap().insert(key.to_owned()) {
            tracing::info!(key, "lost: runs alone until it has an outcome");
        }
    }

    /// `key` has an outcome.
    pub(super) fn clear(&self, key: &str) {
        self.keys.lock().unwrap().remove(key);
    }

    pub(super) fn has(&self, key: &str) -> bool {
        self.keys.lock().unwrap().contains(key)
    }
}

/// What each session holds, and the one draining for a lost key.
#[derive(Default)]
pub(super) struct Residence {
    /// By session: its builds in flight (a count per build id), and the
    /// one of a lost key it runs alone.
    sessions: HashMap<u64, (HashMap<String, u32>, Option<String>)>,
    /// The session taking no new build until it is empty, for a lost key
    /// waiting to run alone.
    pub(super) drain: Option<u64>,
}

impl Residence {
    /// Of session `id`: whether it holds a build, one alone, and whether
    /// it drains.
    pub(super) fn of(&self, id: u64) -> (bool, bool, bool) {
        let s = self.sessions.get(&id);
        let busy = s.is_some_and(|(builds, _)| !builds.is_empty());
        let alone = s.is_some_and(|(_, alone)| alone.is_some());
        (busy, alone, self.drain == Some(id))
    }

    /// Session `id` asked for work: a lost key it serves waits for room
    /// (`wants`), or none does. With no session draining, it drains; it
    /// drains no longer once no lost key it serves waits.
    pub(super) fn drain_for(&mut self, id: u64, wants: bool) {
        match self.drain {
            None if wants => self.drain = Some(id),
            Some(d) if d == id && !wants => self.drain = None,
            _ => {}
        }
    }

    /// Session `id` ended.
    pub(super) fn close(&mut self, id: u64) {
        self.sessions.remove(&id);
        if self.drain == Some(id) {
            self.drain = None;
        }
    }

    fn settled(&mut self, id: u64, build: &str) {
        let Some((builds, alone)) = self.sessions.get_mut(&id) else {
            return;
        };
        if let Some(n) = builds.get_mut(build) {
            *n -= 1;
            if *n == 0 {
                builds.remove(build);
                if alone.as_deref() == Some(build) {
                    *alone = None;
                }
            }
        }
    }
}

/// A build in flight on a session, until this drops.
pub(super) struct Resident {
    state: Arc<HubState>,
    session: u64,
    build: String,
}

impl Drop for Resident {
    fn drop(&mut self) {
        let mut residence = self.state.residence.lock().unwrap();
        residence.settled(self.session, &self.build);
    }
}

impl HubState {
    /// Whether session `id`'s worker declared a build timeout: then a
    /// lost key runs alone there.
    pub(super) fn limited(&self, id: u64) -> bool {
        self.build_timeouts
            .lock()
            .unwrap()
            .get(&id)
            .is_some_and(Option::is_some)
    }

    /// `job` went to session `id`; alone there if its key is lost and
    /// the session limited.
    pub(super) fn dispatched(self: &Arc<Self>, id: u64, job: &Job) -> Resident {
        let alone = self.limited(id) && self.lost.has(&job.key);
        let mut residence = self.residence.lock().unwrap();
        let (builds, lone) = residence.sessions.entry(id).or_default();
        *builds.entry(job.id.clone()).or_default() += 1;
        if alone {
            *lone = Some(job.id.clone());
        }
        Resident {
            state: self.clone(),
            session: id,
            build: job.id.clone(),
        }
    }
}
