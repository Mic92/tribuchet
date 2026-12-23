//! The cores builds of a name used, as their workers measured them:
//! what a queued or running build of that name is taken to weigh.

use std::collections::{HashMap, VecDeque};
use std::iter;
use std::sync::Mutex;
use std::time::Duration;

use super::speed::Speed;
use crate::proto::{BuildRequest, BuildUsage};

/// Runs kept per name.
const WINDOW: usize = 8;
/// What a build weighs whose name has no run: one core.
const UNSEEN: u64 = 1000;

/// The milli-cores of the last runs that succeeded, by system and
/// stem. An entry is never dropped.
#[derive(Default)]
pub(in crate::hub) struct Used {
    cores: Mutex<HashMap<String, VecDeque<u32>>>,
    speed: Mutex<Speed>,
}

/// The derivation's name, read from an output path: Nix names it
/// `name` for the output `out` and `name-output` for any other.
pub(in crate::hub) fn name_of(req: &BuildRequest) -> Option<&str> {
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

pub(in crate::hub) fn key(req: &BuildRequest) -> Option<String> {
    Some(format!("{}/{}", req.system, stem(name_of(req)?)))
}

impl Used {
    /// Start from what `folded` holds: the build record's fold.
    pub(in crate::hub) fn set(&self, folded: Self) {
        *self.cores.lock().unwrap() = folded.cores.into_inner().unwrap();
        *self.speed.lock().unwrap() = folded.speed.into_inner().unwrap();
    }

    /// A run that succeeded: its CPU time over its wall time, in
    /// milli-cores. One without wall time measured nothing.
    pub(in crate::hub) fn learn(&self, req: &BuildRequest, usage: &BuildUsage) {
        let milli = usage.cpu_usec.checked_div(usage.wall_ms);
        let (Some(key), Some(milli)) = (key(req), milli) else {
            return;
        };
        let mut cores = self.cores.lock().unwrap();
        let runs = cores.entry(key).or_default();
        if runs.len() == WINDOW {
            runs.pop_front();
        }
        runs.push_back(u32::try_from(milli).unwrap_or(u32::MAX));
    }

    /// A run that succeeded on the worker named `on`, where the worker
    /// told what it used: its cores are learned and its running
    /// seconds kept, and one whose dispatch was quiet is compared with
    /// the name's runs on other workers.
    pub(in crate::hub) fn ran(
        &self,
        req: &BuildRequest,
        usage: Option<&BuildUsage>,
        on: &str,
        quiet: bool,
    ) {
        let Some(usage) = usage else {
            return;
        };
        self.learn(req, usage);
        let (Some(key), true) = (key(req), usage.wall_ms > 0) else {
            return;
        };
        let secs = Duration::from_millis(usage.wall_ms).as_secs_f64();
        let mut speed = self.speed.lock().unwrap();
        let worker = speed.worker(on);
        speed.ran(&key, worker, secs, WINDOW);
        if quiet {
            speed.learn(&key, worker, secs);
        }
    }

    /// The seconds a build runs on a worker of factor 1, where builds
    /// of its name ran.
    pub(in crate::hub) fn secs(&self, req: &BuildRequest) -> Option<f64> {
        self.speed.lock().unwrap().unit(&key(req)?)
    }

    /// The speed factor of the worker named `worker`, where its runs
    /// were compared with another's.
    pub(in crate::hub) fn speed(&self, worker: &str) -> Option<f64> {
        self.speed.lock().unwrap().measured(worker)
    }

    /// Each worker's factor and its comparisons' weight, by name, as
    /// `name=factor/weight`, for the log.
    pub(in crate::hub) fn speeds(&self) -> String {
        let all = self.speed.lock().unwrap().factors();
        let all: Vec<String> = (all.iter())
            .map(|(w, f, n)| format!("{w}={f:.3}/{n:.0}"))
            .collect();
        all.join(",")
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
}
