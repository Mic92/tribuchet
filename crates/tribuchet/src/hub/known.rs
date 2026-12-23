//! Known workers: those that registered and were not decommissioned
//! since (`tribuchet decommission`). Kept across hub restarts in a file
//! of the hub's state, so a restarted hub still knows them.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use super::state::{WorkerCaps, write_atomic};

/// System -> the features a worker honors for it.
pub(super) type Systems = BTreeMap<String, BTreeSet<String>>;

/// Why a worker was not decommissioned.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Forget {
    Unknown,
    Connected,
}

#[derive(Default)]
pub(super) struct Known {
    /// Where they are stored; none in tests.
    path: Option<PathBuf>,
    /// Worker name -> what it served when it last registered.
    workers: Mutex<BTreeMap<String, Systems>>,
}

impl Known {
    /// The workers stored at `path`: none if it is absent, or unreadable,
    /// which is said.
    pub(super) fn open(path: &Path) -> Self {
        let read = fs::read_to_string(path).map_err(|e| (e.kind(), e.to_string()));
        let read = read.and_then(|s| {
            serde_json::from_str(&s).map_err(|e| (ErrorKind::InvalidData, e.to_string()))
        });
        let workers = read.unwrap_or_else(|(kind, e)| {
            if kind != ErrorKind::NotFound {
                tracing::error!(path = %path.display(), "reading the known workers: {e}");
            }
            BTreeMap::new()
        });
        tracing::info!(workers = workers.len(), "known workers");
        Self {
            path: Some(path.to_owned()),
            workers: Mutex::new(workers),
        }
    }

    /// `caps`'s worker registers: it is known, serving what it said, before
    /// `connect` makes it connected, both under this set's lock, so that a
    /// connected worker is always known.
    pub(super) fn join(&self, caps: &WorkerCaps, connect: impl FnOnce()) {
        let systems: Systems = (caps.systems.iter())
            .map(|(s, f)| (s.clone(), f.iter().cloned().collect()))
            .collect();
        let mut workers = self.workers.lock().unwrap();
        if workers.get(&caps.name) != Some(&systems) {
            workers.insert(caps.name.clone(), systems);
            self.store(&workers);
        }
        connect();
    }

    /// Decommission the worker `name`, unless it is unknown, or `connected`
    /// says it is connected, which is asked under this set's lock.
    pub(super) fn forget(
        &self,
        name: &str,
        connected: impl FnOnce() -> bool,
    ) -> Result<(), Forget> {
        let mut workers = self.workers.lock().unwrap();
        if !workers.contains_key(name) {
            return Err(Forget::Unknown);
        }
        if connected() {
            return Err(Forget::Connected);
        }
        workers.remove(name);
        self.store(&workers);
        Ok(())
    }

    fn store(&self, workers: &BTreeMap<String, Systems>) {
        let (Some(path), Ok(json)) = (&self.path, serde_json::to_string_pretty(workers)) else {
            return;
        };
        let dir = path.parent().unwrap_or(Path::new("."));
        if let Err(e) = fs::create_dir_all(dir).and_then(|()| write_atomic(path, &json)) {
            tracing::error!(path = %path.display(), "storing the known workers: {e}");
        }
    }

    /// `f` of the known workers, by name, under this set's lock.
    pub(super) fn with_workers<T>(&self, f: impl FnOnce(&BTreeMap<String, Systems>) -> T) -> T {
        f(&self.workers.lock().unwrap())
    }

    /// `f` of the systems the known workers serve, under this set's lock,
    /// which a registration takes before the connected set's.
    pub(super) fn with_systems<T>(&self, f: impl FnOnce(&BTreeSet<&str>) -> T) -> T {
        let workers = self.workers.lock().unwrap();
        f(&workers
            .values()
            .flat_map(BTreeMap::keys)
            .map(String::as_str)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    /// A worker that registered is known to a hub started after, with
    /// what it served then and its features, stored as JSON; a registration
    /// connects it, and a decommission asks whether it is connected, under the
    /// known set's lock.
    #[test]
    fn a_registered_worker_is_known_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state/known-workers");
        let caps = WorkerCaps {
            name: "w".into(),
            connected_at: Instant::now(),
            systems: [("x86_64-linux".to_owned(), ["kvm".to_owned()].into())].into(),
            max_jobs: 1,
        };
        let mut connected = false;
        Known::open(&path).join(&caps, || connected = true);
        assert!(connected, "join did not connect");
        let known = Known::open(&path);
        assert!(known.with_systems(|s| *s == BTreeSet::from(["x86_64-linux"])));
        let stored: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(stored, serde_json::json!({"w": {"x86_64-linux": ["kvm"]}}));
        let mut locked = false;
        known.join(&caps, || locked = known.workers.try_lock().is_err());
        assert!(locked, "connected outside the known set's lock");
        let asked = known.forget("w", || known.workers.try_lock().is_err());
        assert_eq!(asked, Err(Forget::Connected), "asked outside the lock");
    }
}
