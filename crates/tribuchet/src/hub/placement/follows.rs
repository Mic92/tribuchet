//! What follows a build: the running time of the longest chain of
//! builds learned to wait for one of its key.
//!
//! Nix hands the hub a build only once its inputs exist, so the builds
//! that wait for a queued build are never queued with it: the hub
//! learns them. A run that succeeded lists its inputs, the closure its
//! builder sees. An input that one of the last WINDOW runs of a key
//! made was made by that key, and that key is then followed by the
//! running time of this run's key and by what follows this run's key:
//!
//!   below(k) = max over the runs d, ended since k's own last run,
//!              with an input made by k, of ms(key(d)) + below(key(d))
//!
//! where ms is the median running time of a key's last WINDOW runs.
//! Where no such run has ended since k last ran, below(k) is what the
//! runs before left. Keys are names without versions and a closure
//! lists every input beneath it, so keys can name each other: a chain
//! that would come back to k counts d alone. Every below is thus the
//! running time of a chain of distinct keys, and nothing is below a
//! key no run has followed.
//!
//! Never learned: a producer whose output path is not the one the
//! builds after it list, one this hub did not run, and one whose run
//! is older than its key's last WINDOW. A restarted hub has learned
//! nothing. `matched` and `unmatched` count the runs learned from with
//! and without an input a run here made.

use std::collections::{HashMap, VecDeque};
use std::iter;
use std::sync::Arc;

use super::used::WINDOW;

/// One run of a key: how long it ran and the paths it made.
struct Run {
    ms: u64,
    outputs: Vec<String>,
}

#[derive(Default)]
struct Below {
    ms: u64,
    /// The keys of the chain `ms` is the running time of, first first.
    chain: Vec<Arc<str>>,
    /// The key ran since a build with an input of its making last
    /// ended: the next such build starts the maximum afresh.
    ran: bool,
}

/// What follows each key, and which key's run made which path. Only
/// the paths of a run past its key's WINDOW are ever dropped.
#[derive(Default)]
pub(super) struct Follows {
    below: HashMap<Arc<str>, Below>,
    /// Output path -> the key one of whose last WINDOW runs made it.
    made: HashMap<String, Arc<str>>,
    /// Each key's last WINDOW runs, oldest first.
    runs: HashMap<Arc<str>, VecDeque<Run>>,
    pub(super) matched: u64,
    pub(super) unmatched: u64,
}

impl Follows {
    /// The running time learned to follow a build of `key`, in
    /// milliseconds.
    pub(super) fn below(&self, key: &str) -> u64 {
        self.below.get(key).map_or(0, |b| b.ms)
    }

    /// Every key's learned running time, in milliseconds.
    pub(super) fn belows(&self) -> impl Iterator<Item = (&str, u64)> {
        self.below.iter().map(|(k, b)| (&**k, b.ms))
    }

    /// A build of `key` succeeded after `ms`, making `outputs` from
    /// `inputs`.
    pub(super) fn learn(&mut self, key: &str, ms: u64, outputs: Vec<String>, inputs: &[String]) {
        let key: Arc<str> = key.into();
        let ms = self.ran(&key, ms, outputs);
        let mine = self.below.entry(key.clone()).or_default();
        mine.ran = true;
        let (after, tail) = (mine.ms, mine.chain.clone());
        let rest = tail.iter().cloned();
        let chain: Vec<_> = iter::once(key.clone()).chain(rest).collect();
        let made = |p: &String| self.made.get(p).filter(|k| **k != key).cloned();
        let makers: Vec<Arc<str>> = inputs.iter().filter_map(made).collect();
        if makers.is_empty() {
            self.unmatched += 1;
        } else {
            self.matched += 1;
        }
        for maker in makers {
            // A chain that comes back to the maker counts this build alone.
            let (time, keys) = if tail.contains(&maker) {
                (ms, vec![key.clone()])
            } else {
                (ms.saturating_add(after), chain.clone())
            };
            let below = self.below.entry(maker).or_default();
            if below.ran || time > below.ms {
                (below.ms, below.chain) = (time, keys);
            }
            below.ran = false;
        }
    }

    /// `key`'s run made `outputs`: the median running time of its
    /// last WINDOW runs. The paths of a run past them are forgotten,
    /// but for those a later run made again.
    fn ran(&mut self, key: &Arc<str>, ms: u64, outputs: Vec<String>) -> u64 {
        for p in &outputs {
            self.made.insert(p.clone(), key.clone());
        }
        let runs = self.runs.entry(key.clone()).or_default();
        runs.push_back(Run { ms, outputs });
        if runs.len() > WINDOW
            && let Some(old) = runs.pop_front()
        {
            for p in old.outputs {
                if !runs.iter().any(|r| r.outputs.contains(&p)) {
                    self.made.remove(&p);
                }
            }
        }
        let mut all: Vec<u64> = runs.iter().map(|r| r.ms).collect();
        all.sort_unstable();
        u64::midpoint(all[(all.len() - 1) / 2], all[all.len() / 2])
    }
}
