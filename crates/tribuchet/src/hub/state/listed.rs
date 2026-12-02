//! What each worker session's heartbeats list as held, apart from the
//! keys a dispatch has taken since (`held`).

use std::collections::HashSet;

use super::HubState;

impl HubState {
    /// Worker session `worker` sent a heartbeat listing `keys` as held.
    pub(in crate::hub) fn beat(&self, worker: u64, keys: HashSet<String>) {
        let mut listed = self.listed.lock().unwrap();
        let l = listed.entry(worker).or_default();
        *l = (l.0 + 1, keys);
    }

    /// The heartbeats worker session `worker` has sent so far.
    pub(in crate::hub) fn heartbeats(&self, worker: u64) -> u64 {
        let listed = self.listed.lock().unwrap();
        listed.get(&worker).map_or(0, |l| l.0)
    }

    /// Whether a heartbeat of worker session `worker` after its first
    /// `after` left `key` out: the worker no longer holds that build. A
    /// listed key a dispatch took since (`held`) is listed still.
    pub(in crate::hub) fn unlisted(&self, worker: u64, key: &str, after: u64) -> bool {
        let listed = self.listed.lock().unwrap();
        let last = listed.get(&worker);
        last.is_some_and(|(beats, keys)| *beats > after && !keys.contains(key))
    }
}
