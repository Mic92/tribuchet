//! The cores and the memory builds of a name used, as their workers
//! measured them: what a queued or running build of that name is taken
//! to weigh. A name with no run takes the longest dash-prefix of its
//! stem that has runs (those of every stem that is or starts with it),
//! then its class (its system, and whether it declares big-parallel),
//! then a prior.

use std::collections::{HashMap, VecDeque};
use std::iter;
use std::sync::Mutex;

use crate::proto::{BuildRequest, BuildUsage};

/// Runs kept per name and per prefix.
const WINDOW: usize = 8;
/// Runs kept per class: a wider sample, whose memory is its 90th
/// percentile peak (not measured against another size).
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
    Key,
    Prefix,
    Class,
    Prior,
}

impl Level {
    pub(in crate::hub) fn name(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::Prefix => "prefix",
            Self::Class => "class",
            Self::Prior => "prior",
        }
    }
}

/// What a build is taken to use: milli-cores and bytes, its running
/// seconds where a run of its level succeeded, the level, and the OOM
/// kills among that level's runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::hub) struct Expected {
    pub(in crate::hub) milli: u64,
    pub(in crate::hub) bytes: u64,
    pub(in crate::hub) secs: Option<f64>,
    pub(in crate::hub) level: Level,
    pub(in crate::hub) oom: u32,
}

/// What a run teaches: its milli-cores and running milliseconds where
/// it succeeded with running time, its peak, and whether it was
/// OOM-killed.
#[derive(Clone, Copy)]
struct Run {
    timed: Option<(u32, u64)>,
    peak: u64,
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

/// The 90th percentile of `peaks`; of 10 or fewer, the largest.
fn p90(peaks: impl Iterator<Item = u64>) -> Option<u64> {
    let mut s: Vec<u64> = peaks.collect();
    s.sort_unstable();
    let at = (s.len() * 9 / 10).min(s.len().saturating_sub(1));
    s.get(at).copied()
}

impl Runs {
    /// `run` is the last of the `n` runs kept.
    fn learn(&mut self, run: Run, n: usize) {
        if self.runs.len() == n {
            self.runs.pop_front();
        }
        self.runs.push_back(run);
        self.oom = self.oom.saturating_add(u32::from(run.oom));
    }

    /// The medians of the milli-cores and of the running seconds.
    #[allow(clippy::cast_precision_loss)]
    fn timing(&self) -> Option<(u64, f64)> {
        let timed = || self.runs.iter().filter_map(|r| r.timed);
        let milli = median(timed().map(|t| t.0), u32::midpoint)?;
        let ms = median(timed().map(|t| t.1), u64::midpoint)?;
        Some((u64::from(milli), ms as f64 / 1000.0))
    }

    fn peaks(&self) -> impl Iterator<Item = u64> {
        self.runs.iter().map(|r| r.peak)
    }
}

#[derive(Default)]
struct Tables {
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
pub(in crate::hub) struct Used(Mutex<Tables>);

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

impl Used {
    /// Start from what `folded` holds: the build record's fold.
    pub(in crate::hub) fn set(&self, folded: Self) {
        *self.0.lock().unwrap() = folded.0.into_inner().unwrap();
    }

    /// How many names, by system and stem, it holds runs of.
    pub(in crate::hub) fn keys(&self) -> usize {
        self.0.lock().unwrap().keys.len()
    }

    /// A run that succeeded, as `result` takes it.
    #[cfg(test)]
    pub(in crate::hub) fn learn(&self, req: &BuildRequest, usage: &BuildUsage) {
        self.result(req, 0, usage);
    }

    /// A result of `req` with usage. A run that measured no peak teaches
    /// nothing. A run that succeeded teaches its peak of memory and,
    /// where it measured one, its CPU time over its running time (wall
    /// time less frozen time), in milli-cores, and that time. One
    /// OOM-killed teaches its peak alone, a bound below what it needed,
    /// and counts. Any other failed run teaches nothing. A build without
    /// a name teaches its class.
    pub(in crate::hub) fn result(&self, req: &BuildRequest, exit_code: i32, usage: &BuildUsage) {
        let (oom, peak) = (usage.oom_killed, usage.peak_memory_bytes);
        if (exit_code != 0 && !oom) || peak == 0 {
            return;
        }
        let running = usage.wall_ms.saturating_sub(usage.frozen_ms);
        let milli = usage.cpu_usec.checked_div(running).filter(|_| !oom);
        let timed = milli.map(|m| (u32::try_from(m).unwrap_or(u32::MAX), running));
        let run = Run { timed, peak, oom };
        let system = &req.system;
        let mut t = self.0.lock().unwrap();
        let class = format!("{system}/{}", declared(req));
        (t.classes.entry(class).or_default()).learn(run, CLASS_WINDOW);
        let Some(stem) = name_of(req).map(stem) else {
            return;
        };
        (t.keys.entry(format!("{system}/{stem}")).or_default()).learn(run, WINDOW);
        for pre in iter::once(stem.as_str()).chain(prefixes(&stem)) {
            (t.prefixes.entry(format!("{system}/{pre}")).or_default()).learn(run, WINDOW);
        }
    }

    /// What a build is taken to use: by its name's runs, else its
    /// longest prefix's, else its class's, else the prior. A name's or
    /// a prefix's memory is the largest of its peaks, a class's their
    /// 90th percentile; the cores are the median of the runs that
    /// succeeded, else the class's, else the prior's.
    pub(in crate::hub) fn expected(&self, req: &BuildRequest) -> Expected {
        let t = self.0.lock().unwrap();
        let system = &req.system;
        let class = t.classes.get(&format!("{system}/{}", declared(req)));
        let prior = if declared(req) { DECLARED } else { UNSEEN };
        let fallback = class.and_then(Runs::timing).map_or(prior.0, |c| c.0);
        let stem = name_of(req).map(stem);
        let named = stem.as_deref().and_then(|s| {
            let key = t.keys.get(&format!("{system}/{s}"));
            let prefix = || prefixes(s).find_map(|p| t.prefixes.get(&format!("{system}/{p}")));
            (key.map(|r| (r, Level::Key))).or_else(|| Some((prefix()?, Level::Prefix)))
        });
        let found = named.or(class.map(|r| (r, Level::Class)));
        let timing = found.and_then(|(r, _)| r.timing());
        let peak = found.and_then(|(r, level)| match level {
            Level::Class => p90(r.peaks()),
            _ => r.peaks().max(),
        });
        Expected {
            milli: timing.map_or(fallback, |t| t.0),
            bytes: peak.unwrap_or(prior.1),
            secs: timing.map(|t| t.1),
            level: found.map_or(Level::Prior, |f| f.1),
            oom: found.map_or(0, |f| f.0.oom),
        }
    }

    /// The bytes a build is taken to use (expected).
    pub(in crate::hub) fn peak(&self, req: &BuildRequest) -> u64 {
        self.expected(req).bytes
    }

    /// The milli-cores a build is taken to use (expected).
    pub(in crate::hub) fn expect(&self, req: &BuildRequest) -> u64 {
        self.expected(req).milli
    }
}
