//! The machines file beside the nix.conf fragment: the connected
//! workers as the machines the hub's nix-daemon hands builds on to,
//! for a scheduler that places builds here by their free slots.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::json;

use super::{WorkerCaps, write_atomic};
use crate::config::NixConfig;

#[cfg(test)]
#[path = "machines_tests.rs"]
mod tests;

/// The fragment's path with `.machines.json` appended.
pub(super) fn path(fragment: &Path) -> PathBuf {
    let mut name = fragment.as_os_str().to_owned();
    name.push(".machines.json");
    name.into()
}

/// One machine per connected session, ordered by worker name: the
/// features it honors for each system, and its job slots scaled and
/// capped as the fragment's max-jobs is. At least 1: a reader takes
/// `"jobs": 0` as a machine that takes no build.
pub(super) fn render(caps: &HashMap<u64, WorkerCaps>, cfg: &NixConfig) -> String {
    let sessions: BTreeMap<_, _> = caps.iter().map(|(id, c)| ((&c.name, id), c)).collect();
    let machines: Vec<_> = sessions
        .values()
        .map(|c| {
            let systems: BTreeMap<_, BTreeSet<_>> = c
                .systems
                .iter()
                .map(|(s, f)| (s, f.iter().collect()))
                .collect();
            let scaled = u64::from(c.max_jobs) * u64::from(cfg.oversubscribe_percent) / 100;
            json!({"jobs": scaled.min(u64::from(cfg.max_jobs_cap)).max(1), "systems": systems})
        })
        .collect();
    format!("{}\n", json!({ "machines": machines }))
}

/// Write the fragment or the machines file unless it holds `content`.
pub(super) fn write_changed(path: &Path, content: &str) {
    // Skip the write when nothing changed (e.g. a worker reconnects
    // with the same capabilities); for the fragment that also skips
    // the daemon restart the watching path unit would trigger.
    if fs::read_to_string(path).is_ok_and(|cur| cur == content) {
        return;
    }
    if let Err(e) = write_atomic(path, content) {
        tracing::warn!(
            error = %e,
            path = %path.display(),
            "failed to write"
        );
    }
}
