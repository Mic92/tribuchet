//! The cores and the memory builds of a name used, as their workers
//! measured them: what a queued or running build of that name is taken
//! to weigh.

use std::collections::{HashMap, VecDeque};
use std::iter;
use std::sync::Mutex;
use std::time::Duration;

use super::follows::Follows;
use crate::proto::{BuildRequest, BuildUsage};

/// Runs kept per name.
pub(super) const WINDOW: usize = 8;
/// What a build weighs whose name has no run: one core.
const UNSEEN: u64 = 1000;
/// The bytes of a build whose name has no measured peak: 1 GiB.
const UNSEEN_BYTES: u64 = 1 << 30;

/// The last runs of a name, by system and stem.
type Runs<T> = Mutex<HashMap<String, VecDeque<T>>>;

/// The milli-cores, and the peaks of memory in bytes, of the last
/// runs that succeeded. An entry is never dropped.
#[derive(Default)]
pub(in crate::hub) struct Used {
    cores: Runs<u32>,
    peaks: Runs<u64>,
    /// What the runs that succeeded taught of what follows a build.
    follows: Mutex<Follows>,
}

/// `run` is the last of `key`, and the ninth before it is forgotten.
fn keep<T>(runs: &Runs<T>, key: String, run: T) {
    let mut runs = runs.lock().unwrap();
    let runs = runs.entry(key).or_default();
    if runs.len() == WINDOW {
        runs.pop_front();
    }
    runs.push_back(run);
}

/// The derivation's name, read from an output path: Nix names it
/// `name` for the output `out` and `name-output` for any other.
fn name_of(req: &BuildRequest) -> Option<&str> {
    let out = req.outputs.get_key_value("out");
    let (output, path) = out.or_else(|| req.outputs.iter().next())?;
    let (_hash, name) = path.rsplit('/').next()?.split_once('-')?;
    if output == "out" {
        Some(name)
    } else {
        name.strip_suffix(output.as_str())?.strip_suffix('-')
    }
}

/// The name less every dash-part, but the first, that does not start
/// with a letter (a version) or is a hash: eight or more hex digits,
/// a digit among them, so not a word such as `chacha20`.
fn stem(name: &str) -> String {
    let hex = |c: u8| matches!(c, b'0'..=b'9' | b'a'..=b'f');
    let hash = |part: &str| {
        part.len() >= 8 && part.bytes().any(|c| c.is_ascii_digit()) && part.bytes().all(hex)
    };
    let mut parts = name.split('-');
    let first = parts.next().unwrap_or_default();
    let kept = parts.filter(|p| p.starts_with(|c: char| c.is_ascii_alphabetic()) && !hash(p));
    iter::once(first).chain(kept).collect::<Vec<_>>().join("-")
}

fn key(req: &BuildRequest) -> Option<String> {
    Some(format!("{}/{}", req.system, stem(name_of(req)?)))
}

impl Used {
    /// A run that succeeded: its CPU time over its wall time, in
    /// milli-cores, and its peak of memory. One without wall time
    /// measured no cores, and one without a peak no memory.
    pub(in crate::hub) fn learn(&self, req: &BuildRequest, usage: &BuildUsage) {
        let Some(key) = key(req) else {
            return;
        };
        if usage.peak_memory_bytes > 0 {
            keep(&self.peaks, key.clone(), usage.peak_memory_bytes);
        }
        if let Some(milli) = usage.cpu_usec.checked_div(usage.wall_ms) {
            let outputs = req.outputs.values().cloned().collect();
            let mut follows = self.follows.lock().unwrap();
            follows.learn(&key, usage.wall_ms, outputs, &req.input_paths);
            drop(follows);
            keep(&self.cores, key, u32::try_from(milli).unwrap_or(u32::MAX));
        }
    }

    /// The bytes a build is taken to use: the largest peak of its
    /// name's runs.
    pub(in crate::hub) fn peak(&self, req: &BuildRequest) -> u64 {
        let peaks = self.peaks.lock().unwrap();
        let runs = key(req).and_then(|k| peaks.get(&k));
        let largest = runs.and_then(|r| r.iter().copied().max());
        largest.unwrap_or(UNSEEN_BYTES)
    }

    /// The milli-cores a build is taken to use: the median of its
    /// name's runs.
    pub(in crate::hub) fn expect(&self, req: &BuildRequest) -> u64 {
        let cores = self.cores.lock().unwrap();
        let Some(runs) = key(req).and_then(|k| cores.get(&k)) else {
            return UNSEEN;
        };
        let mut runs: Vec<u32> = runs.iter().copied().collect();
        runs.sort_unstable();
        let middle = (runs[(runs.len() - 1) / 2], runs[runs.len() / 2]);
        u64::from(u32::midpoint(middle.0, middle.1))
    }

    /// The running time learned to follow a build of `req`'s name.
    pub(in crate::hub) fn path(&self, req: &BuildRequest) -> Duration {
        let follows = self.follows.lock().unwrap();
        Duration::from_millis(key(req).map_or(0, |k| follows.below(&k)))
    }

    /// For the metrics: by system, the seconds learned to follow each
    /// name something followed; and the runs learned from with and
    /// without an input a run here made.
    pub(in crate::hub) fn dependants(&self) -> (Vec<(String, f64)>, u64, u64) {
        let follows = self.follows.lock().unwrap();
        let system = |key: &str| key.split_once('/').map_or(key, |k| k.0).to_owned();
        let secs = |ms| Duration::from_millis(ms).as_secs_f64();
        let followed = follows.belows().filter(|(_, ms)| *ms > 0);
        let followed = followed.map(|(k, ms)| (system(k), secs(ms))).collect();
        (followed, follows.matched, follows.unmatched)
    }
}
