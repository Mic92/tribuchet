//! The cores and the memory builds of a name used, as their workers
//! measured them: what a queued or running build of that name is taken
//! to weigh. A build whose sources (sources.rs) have a run that
//! succeeded takes their runs, those of its stem's builds that consumed
//! the same content-addressed inputs. A name with no run takes the
//! longest dash-prefix of its stem with runs (of every stem that is or
//! starts with it), then its class (its system, and whether it declares
//! big-parallel), then a prior; a name whose runs all failed, the first
//! of those with a success. A failed run bounds memory from below, and
//! has no timing.

use std::collections::{HashMap, VecDeque};
use std::iter;
#[cfg(test)]
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;
use std::time::Duration;

use super::follows::Follows;
use crate::proto::{BuildRequest, BuildUsage};

/// Runs kept per name and per prefix.
pub(super) const WINDOW: usize = 8;
/// Runs kept per class: a wider sample, whose memory is its 90th
/// percentile peak by Kaplan-Meier (not measured against another size).
const CLASS_WINDOW: usize = 512;
/// What a build weighs whose name, prefixes and class have no run:
/// one core and 1 GiB.
const UNSEEN: (u64, u64) = (1000, 1 << 30);
/// The same of one that declares big-parallel: the median of the 33
/// such builds one hub ran on 2026-10-15..25, 17.8 cores and 38.5 GiB.
const DECLARED: (u64, u64) = (17_800, 77 << 29);

/// Where an expectation came from, most specific first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::hub) enum Level {
    Source,
    Key,
    Prefix,
    Class,
    Prior,
}

impl Level {
    pub(in crate::hub) fn name(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Key => "key",
            Self::Prefix => "prefix",
            Self::Class => "class",
            Self::Prior => "prior",
        }
    }
}

/// What a build is taken to use: milli-cores and bytes, its running
/// seconds where a run its guess came from succeeded, the level, and
/// the OOM kills among that level's runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::hub) struct Expected {
    pub(in crate::hub) milli: u64,
    pub(in crate::hub) bytes: u64,
    pub(in crate::hub) secs: Option<f64>,
    pub(in crate::hub) level: Level,
    pub(in crate::hub) oom: u32,
}

/// What a run teaches: its milli-cores and running milliseconds where
/// it succeeded with running time, its peak, whether it succeeded (the
/// peak of one that did not is censored), and whether it was OOM-killed.
#[derive(Clone, Copy)]
struct Run {
    timed: Option<(u32, u64)>,
    peak: u64,
    ok: bool,
    oom: bool,
}

/// The last runs of a name, prefix or class, one window for memory and
/// timing; and the OOM kills of all it learned.
#[derive(Default)]
struct Runs {
    runs: VecDeque<Run>,
    oom: u32,
}

/// The middle of `xs`, or the midpoint of the middle two.
fn median<T: Copy + Ord>(xs: impl Iterator<Item = T>, mid: fn(T, T) -> T) -> Option<T> {
    let mut xs: Vec<T> = xs.collect();
    xs.sort_unstable();
    let n = xs.len();
    (n > 0).then(|| mid(xs[(n - 1) / 2], xs[n / 2]))
}

/// The 90th percentile of `runs`' peaks by Kaplan-Meier (JASA 53,
/// 1958), a peak that did not succeed right-censored, a success first at
/// a tie. Where censoring leaves it short of the 90th percentile, that
/// of all peaks, a lower bound, and no lower than the largest success.
/// Uncensored, the k-th smallest peak for the least k with k/n above 0.9.
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn p90(runs: &VecDeque<Run>) -> Option<u64> {
    const Q: f64 = 0.9;
    let mut obs: Vec<(u64, bool)> = runs.iter().map(|r| (r.peak, r.ok)).collect();
    obs.sort_by_key(|&(peak, ok)| (peak, !ok));
    let (n, mut survives) = (obs.len(), 1.0);
    for (i, &(peak, ok)) in obs.iter().enumerate() {
        if ok {
            survives *= 1.0 - 1.0 / (n - i) as f64;
            if survives <= 0.0 || 1.0 - survives > Q + 1e-9 {
                return Some(peak);
            }
        }
    }
    let k = ((Q + 1e-9) * n as f64).floor() as usize;
    let last = obs.iter().filter(|o| o.1).map(|o| o.0).max();
    obs.get(k.min(n.saturating_sub(1)))
        .map(|o| o.0.max(last.unwrap_or(0)))
}

impl Runs {
    /// `run` is the last of the `n` runs kept. Where `cover`, as at a
    /// name or a prefix, a censored peak no higher than a success's is
    /// not kept, which would push measured runs out; the smallest such
    /// success moves to the newest place instead, so a peak no lower
    /// than the censored one stays as long as that run would have.
    fn learn(&mut self, run: Run, n: usize, cover: bool) {
        let covers = |(_, r): &(usize, &Run)| r.ok && r.peak >= run.peak;
        let covered = (self.runs.iter().enumerate())
            .filter(|_| cover && !run.ok)
            .filter(covers)
            .min_by_key(|(_, r)| r.peak)
            .map(|(i, _)| i);
        let success = covered.and_then(|i| self.runs.remove(i));
        if self.runs.len() == n {
            self.runs.pop_front();
        }
        self.runs.push_back(success.unwrap_or(run));
        self.oom = self.oom.saturating_add(u32::from(run.oom));
    }

    /// Whether a run it keeps succeeded.
    fn succeeded(&self) -> bool {
        self.runs.iter().any(|r| r.ok)
    }

    /// The largest peak, of the runs that succeeded only where `ok`.
    fn largest(&self, ok: bool) -> Option<u64> {
        let runs = self.runs.iter().filter(|r| r.ok || !ok);
        runs.map(|r| r.peak).max()
    }

    /// The medians of the milli-cores and of the running seconds.
    #[allow(clippy::cast_precision_loss)]
    fn timing(&self) -> Option<(u64, f64)> {
        let timed = || self.runs.iter().filter_map(|r| r.timed);
        let milli = median(timed().map(|t| t.0), u32::midpoint)?;
        let ms = median(timed().map(|t| t.1), u64::midpoint)?;
        Some((u64::from(milli), ms as f64 / 1000.0))
    }
}

#[derive(Default)]
struct Tables {
    /// "system/stem/sources" to the runs of the builds of that stem
    /// that consumed those sources.
    sources: HashMap<String, Runs>,
    /// "system/stem" to its runs.
    keys: HashMap<String, Runs>,
    /// "system/prefix" to the runs of every stem that is or starts
    /// with it, at a dash.
    prefixes: HashMap<String, Runs>,
    /// "system/declared" to the class's runs.
    classes: HashMap<String, Runs>,
}

/// The runs learned by name, prefix and class. An entry is never
/// dropped.
#[derive(Default)]
pub(in crate::hub) struct Used {
    tables: Mutex<Tables>,
    /// What the runs that succeeded and were delivered taught of what
    /// follows a build; not in the record's fold.
    follows: Mutex<Follows>,
}

/// The derivation's name, read from an output path: Nix names it
/// `name` for the output `out` and `name-output` for any other. Never
/// empty: the record writes a result without a name as ''.
pub(in crate::hub) fn name_of(req: &BuildRequest) -> Option<&str> {
    let out = req.outputs.get_key_value("out");
    let (output, path) = out.or_else(|| req.outputs.iter().next())?;
    let (_hash, name) = path.rsplit('/').next()?.split_once('-')?;
    let name = if output == "out" {
        Some(name)
    } else {
        name.strip_suffix(output.as_str())?.strip_suffix('-')
    };
    name.filter(|n| !n.is_empty())
}

/// Whether `req` declares big-parallel: its class and its prior.
pub(in crate::hub) fn declared(req: &BuildRequest) -> bool {
    req.required_features.iter().any(|f| f == "big-parallel")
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

/// The dash-prefixes of a stem, longest first, the stem excluded.
fn prefixes(stem: &str) -> impl Iterator<Item = &str> {
    stem.rmatch_indices('-').map(move |(i, _)| &stem[..i])
}

fn key(req: &BuildRequest) -> Option<String> {
    Some(format!("{}/{}", req.system, stem(name_of(req)?)))
}

impl Used {
    /// Start from what `folded` holds: the build record's fold.
    pub(in crate::hub) fn set(&self, folded: Self) {
        *self.tables.lock().unwrap() = folded.tables.into_inner().unwrap();
    }

    /// A run that succeeded and was delivered, which `result` already
    /// took: what follows a build, learned from its wall time, its
    /// outputs and inputs, and `sources`, the digest of the
    /// content-addressed inputs it consumed. One without wall time
    /// measured nothing.
    pub(in crate::hub) fn follow(
        &self,
        req: &BuildRequest,
        usage: &BuildUsage,
        sources: Option<&str>,
    ) {
        let Some(key) = key(req).filter(|_| usage.wall_ms > 0) else {
            return;
        };
        let outputs = req.outputs.values().cloned().collect();
        let mut follows = self.follows.lock().unwrap();
        follows.learn(&key, sources, usage.wall_ms, outputs, &req.input_paths);
    }

    /// How many names, by system and stem, it holds runs of.
    pub(in crate::hub) fn keys(&self) -> usize {
        self.tables.lock().unwrap().keys.len()
    }

    /// A run that succeeded, as `result` takes it.
    #[cfg(test)]
    pub(in crate::hub) fn learn(&self, req: &BuildRequest, usage: &BuildUsage) {
        self.result(req, 0, usage);
    }

    /// Poisons the lock `path` takes, as a panic while holding it would.
    #[cfg(test)]
    pub(in crate::hub) fn poison(&self) {
        let held = AssertUnwindSafe(|| {
            let _held = self.follows.lock().unwrap();
            panic!("poisoning the follows lock");
        });
        assert!(catch_unwind(held).is_err());
    }

    /// A run that succeeded and was delivered, as the hub takes it:
    /// `result`, then `follow` with its `sources`.
    #[cfg(test)]
    pub(in crate::hub) fn learned(
        &self,
        req: &BuildRequest,
        usage: &BuildUsage,
        sources: Option<&str>,
    ) {
        self.result(req, 0, usage);
        self.follow(req, usage, sources);
    }

    /// A result of `req` with usage. A run that measured no peak teaches
    /// nothing. One that succeeded teaches its peak of memory and, where
    /// it measured one, its CPU time over its running time (wall time
    /// less frozen time), in milli-cores, and that time. One that failed
    /// or was OOM-killed teaches its peak alone, right-censored: a bound
    /// below what its build needed; a kill counts. A build without a
    /// name teaches its class.
    #[cfg(test)]
    pub(in crate::hub) fn result(&self, req: &BuildRequest, exit_code: i32, usage: &BuildUsage) {
        self.result_of(req, exit_code, usage, None);
    }

    /// `result`, of a build whose sources' digest is `sources`: its
    /// sources' runs learn it too, as its name's do.
    pub(in crate::hub) fn result_of(
        &self,
        req: &BuildRequest,
        exit_code: i32,
        usage: &BuildUsage,
        sources: Option<&str>,
    ) {
        let (oom, peak) = (usage.oom_killed, usage.peak_memory_bytes);
        if peak == 0 {
            return;
        }
        let ok = exit_code == 0 && !oom;
        let running = usage.wall_ms.saturating_sub(usage.frozen_ms);
        let milli = usage.cpu_usec.checked_div(running).filter(|_| ok);
        let timed = milli.map(|m| (u32::try_from(m).unwrap_or(u32::MAX), running));
        let run = Run {
            timed,
            peak,
            ok,
            oom,
        };
        let system = &req.system;
        let mut t = self.tables.lock().unwrap();
        let class = format!("{system}/{}", declared(req));
        (t.classes.entry(class).or_default()).learn(run, CLASS_WINDOW, false);
        let Some(stem) = name_of(req).map(stem) else {
            return;
        };
        if let Some(s) = sources {
            let at = format!("{system}/{stem}/{s}");
            (t.sources.entry(at).or_default()).learn(run, WINDOW, true);
        }
        (t.keys.entry(format!("{system}/{stem}")).or_default()).learn(run, WINDOW, true);
        for pre in iter::once(stem.as_str()).chain(prefixes(&stem)) {
            (t.prefixes.entry(format!("{system}/{pre}")).or_default()).learn(run, WINDOW, true);
        }
    }

    /// What a build is taken to use: by its name's runs, else its
    /// longest prefix's, else its class's, else the prior. Memory: a
    /// name's largest peak, censored or not; a prefix's largest success,
    /// else its largest; a class's p90. Cores: the median of successes,
    /// else the class's, else the prior's. A name with no success takes
    /// the first kin with one, no lower than its own largest peak.
    #[cfg(test)]
    pub(in crate::hub) fn expected(&self, req: &BuildRequest) -> Expected {
        self.expected_of(req, None)
    }

    /// `expected`, of a build whose sources' digest is `sources`: where
    /// a run of them succeeded with running time, their runs, as a
    /// name's (level Source). Else as `expected`, no lower than their
    /// largest peak: a run killed for memory bounds its build's need
    /// from below, though the stem's runs since were smaller.
    pub(in crate::hub) fn expected_of(
        &self,
        req: &BuildRequest,
        sources: Option<&str>,
    ) -> Expected {
        let t = self.tables.lock().unwrap();
        let system = &req.system;
        let class = t.classes.get(&format!("{system}/{}", declared(req)));
        let prior = if declared(req) { DECLARED } else { UNSEEN };
        let fallback = class.and_then(Runs::timing).map_or(prior.0, |c| c.0);
        let stem = name_of(req).map(stem);
        let at = |(s, d)| t.sources.get(&format!("{system}/{s}/{d}"));
        let sources = stem.as_deref().zip(sources).and_then(at);
        if let Some((r, (milli, secs))) = sources.and_then(|r| Some((r, r.timing()?))) {
            return Expected {
                milli,
                bytes: r.largest(false).unwrap_or(prior.1),
                secs: Some(secs),
                level: Level::Source,
                oom: r.oom,
            };
        }
        let key = (stem.as_deref()).and_then(|s| t.keys.get(&format!("{system}/{s}")));
        let failed = key.filter(|r| !r.succeeded());
        let measured = |r: &&Runs| failed.is_none() || r.succeeded();
        let prefix = || {
            let mut ps = prefixes(stem.as_deref()?);
            ps.find_map(|p| t.prefixes.get(&format!("{system}/{p}")).filter(measured))
        };
        let own = key.filter(|r| r.succeeded()).map(|r| (r, Level::Key));
        let found = own
            .or_else(|| Some((prefix()?, Level::Prefix)))
            .or_else(|| Some((class.filter(measured)?, Level::Class)));
        let timing = found.and_then(|(r, _)| r.timing());
        let peak = found.and_then(|(r, level)| match level {
            Level::Class => p90(&r.runs),
            Level::Prefix => r.largest(true).or_else(|| r.largest(false)),
            _ => r.largest(false),
        });
        let bytes = peak.unwrap_or(prior.1);
        let floors = [failed, sources].into_iter().flatten();
        let floor = floors.filter_map(|r| r.largest(false)).max();
        Expected {
            milli: timing.map_or(fallback, |t| t.0),
            bytes: floor.map_or(bytes, |p| p.max(bytes)),
            secs: timing.map(|t| t.1),
            level: failed.map_or(found.map_or(Level::Prior, |f| f.1), |_| Level::Key),
            oom: failed.or(found.map(|f| f.0)).map_or(0, |r| r.oom),
        }
    }

    /// The bytes a build is taken to use (expected).
    #[cfg(test)]
    pub(in crate::hub) fn peak(&self, req: &BuildRequest) -> u64 {
        self.expected(req).bytes
    }

    /// The milli-cores a build is taken to use (expected).
    #[cfg(test)]
    pub(in crate::hub) fn expect(&self, req: &BuildRequest) -> u64 {
        self.expected(req).milli
    }

    /// The running time learned to follow a build of `req`'s name.
    pub(in crate::hub) fn path(&self, req: &BuildRequest) -> Duration {
        let follows = self.follows.lock().unwrap();
        Duration::from_millis(key(req).map_or(0, |k| follows.below(&k)))
    }
}
