//! Lost keys: those a run of which ended with no known cause and that
//! have had no outcome since. Such a key may be the build that took its
//! machine down, so on a worker that declared a build timeout it runs
//! alone (HubState::take_job): every build there ends, so every wait
//! this adds ends too. Kept across hub restarts beside the known
//! workers, so a restart does not run such a key beside others again.

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::state::{HubState, Job, write_atomic};

#[derive(Default)]
pub(super) struct Lost {
    /// Where they are stored; none in tests.
    path: Option<PathBuf>,
    /// Full dedupe keys.
    keys: Mutex<BTreeSet<String>>,
}

impl Lost {
    /// The keys stored at `path`: none if it is absent, or unreadable,
    /// which is said.
    pub(super) fn open(path: &Path) -> Self {
        let read = fs::read_to_string(path).map_err(|e| (e.kind(), e.to_string()));
        let read = read.and_then(|s| {
            serde_json::from_str(&s).map_err(|e| (ErrorKind::InvalidData, e.to_string()))
        });
        let keys: BTreeSet<String> = read.unwrap_or_else(|(kind, e)| {
            if kind != ErrorKind::NotFound {
                tracing::error!(path = %path.display(), "reading the lost keys: {e}");
            }
            BTreeSet::new()
        });
        tracing::info!(keys = keys.len(), "lost keys");
        Self {
            path: Some(path.to_owned()),
            keys: Mutex::new(keys),
        }
    }

    /// A started run of `key` ended with no known cause.
    pub(super) fn mark(&self, key: &str) {
        let mut keys = self.keys.lock().unwrap();
        if keys.insert(key.to_owned()) {
            tracing::info!(key, "lost: runs alone until it has an outcome");
            self.store(&keys);
        }
    }

    /// `key` has an outcome.
    pub(super) fn clear(&self, key: &str) {
        let mut keys = self.keys.lock().unwrap();
        if keys.remove(key) {
            self.store(&keys);
        }
    }

    fn store(&self, keys: &BTreeSet<String>) {
        let (Some(path), Ok(json)) = (&self.path, serde_json::to_string_pretty(keys)) else {
            return;
        };
        if let Err(e) = write_atomic(path, &json) {
            tracing::error!(path = %path.display(), "storing the lost keys: {e}");
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A mark outlives a restart until its key's outcome lifts it.
    #[test]
    fn a_lost_key_stays_lost_across_a_restart_until_its_outcome() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lost-keys");
        Lost::open(&path).mark("k");
        let lost = Lost::open(&path);
        assert!(lost.has("k") && !lost.has("j"), "not kept across a restart");
        lost.clear("k");
        assert!(
            !Lost::open(&path).has("k"),
            "an outcome not kept across a restart"
        );
    }
}
