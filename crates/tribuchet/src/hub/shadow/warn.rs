//! The shadow's warnings: found under its lock, logged after it, and as
//! long as the build they are about, whatever its worker holds. And what
//! the tests read of the core.

use super::Mirror;
use super::sem::{self, Answer, Command, Event};
#[cfg(test)]
use super::{Shadow, key};

#[cfg(test)]
impl Shadow {
    /// Whether the core runs `k` alone, its run lost, if a build of it waits.
    pub(in crate::hub) fn isolated(&self, k: &str) -> Option<bool> {
        let mut lost = None;
        let of = |m: &Mirror, k| {
            m.hub
                .builds
                .contains_key(&k)
                .then(|| m.hub.lost.contains(&k))
        };
        self.with(|m| lost = key(k).and_then(|k| of(m, k)));
        lost
    }

    /// Whether a run of `k` answers its build, if a build of it waits.
    pub(in crate::hub) fn live(&self, k: &str) -> Option<bool> {
        let mut live = None;
        let of = |m: &Mirror, k| m.hub.builds.get(&k).map(|b| b.live.is_some());
        self.with(|m| live = key(k).and_then(|k| of(m, k)));
        live
    }

    /// Whether the core counts `worker` among the known workers.
    pub(in crate::hub) fn knows(&self, worker: &str) -> bool {
        let mut known = false;
        self.with(|m| {
            let w = m.names.get(worker);
            known = w.is_some_and(|w| m.hub.workers.contains_key(w));
        });
        known
    }

    /// Whether its lock is held.
    pub(in crate::hub) fn busy(&self) -> bool {
        self.0.try_lock().is_err()
    }

    /// Assignments it holds unanswered.
    pub(in crate::hub) fn pending(&self) -> usize {
        let mut n = 0;
        self.with(|m| n = m.pending.len() + m.pending_of.len());
        n
    }
}

/// A divergence, to log once the lock is let go.
pub(super) type Warning = Box<dyn FnOnce() + Send>;

/// `ev` for a build's events: a Register's lists by their length only,
/// for they are as long as its worker's runs and each of its keys has it.
pub(super) fn brief(ev: &Event) -> String {
    match ev {
        Event::Register {
            worker,
            serves,
            held,
        } => {
            let (serves, held) = (serves.len(), held.len());
            format!("Register {{ worker: {worker}, serves: {serves}, held: {held} }}")
        }
        ev => format!("{ev:?}"),
    }
}

impl Mirror {
    /// Warn of what diverged at `point` about each of `keys`.
    pub(super) fn diverged(
        &mut self,
        point: &str,
        keys: &[sem::Key],
        what: &'static str,
        live: &[(u32, Answer)],
        core: &[Command],
    ) {
        let mut keys = keys.to_vec();
        keys.dedup();
        for k in keys {
            let build = self.hub.builds.get(&k).cloned();
            let lost = self.hub.lost.contains(&k);
            let run = build.as_ref().and_then(|b| b.live);
            let hub_run = run.and_then(|r| self.hub_runs.get(&r).cloned());
            let seen = self.seen.get(&k).cloned();
            let (point, live, core) = (point.to_owned(), live.to_vec(), core.to_vec());
            self.warnings.push(Box::new(move || {
                let key = format!("{k:08x}");
                tracing::warn!(target: "tribuchet::shadow", point, key, what, ?live, ?core,
                    ?build, lost, ?hub_run, ?seen, "shadow divergence");
            }));
        }
    }
}
