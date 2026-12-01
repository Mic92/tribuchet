//! How fast each worker runs a build against the others: a factor a
//! worker, 1 for one never compared. A build is taken to run its own
//! time over its worker's factor, so two runs of one name on workers
//! a and b differ, in ln, by x_b - x_a. The factors are the ridge
//! least-squares fit of those differences toward factor 1.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::OnceLock;

/// A dispatch is quiet where the session's other builds weigh at most
/// one part in this many of the worker's cores.
const QUIET: u64 = 4;
/// The seconds the geometric mean of two runs must reach for them to
/// be compared: a shorter build takes a worker's fixed cost per build.
const SHORTEST: f64 = 1.0;
/// The weight of the prior, factor 1, in comparisons.
const PRIOR: f64 = 1.17;
/// How far from the fit a comparison counts, in ln: one beyond is
/// clamped to this far.
pub(in crate::hub) const BOUND: f64 = 0.5;
/// The comparisons a pair of workers is fitted to: each comparison of
/// either worker weighs the pair's earlier ones (1 - 1/WINDOW)^(1/2).
const WINDOW: f64 = 1000.0;

/// Whether a build runs quiet that is dispatched to a worker of
/// `cores` cores whose session routes `load` milli-cores of builds.
pub(in crate::hub) fn quiet(load: u64, cores: Option<u32>) -> bool {
    cores.is_some_and(|c| load.saturating_mul(QUIET) <= 1000 * u64::from(c))
}

/// A worker's latest quiet run of a name: the worker, ln seconds, and
/// which of the name's quiet runs it was.
type Latest = (u16, f64, u64);

/// A pair of workers' summed comparisons and their weight as of
/// `clock`, the comparisons its two workers had taken part in then.
struct Pair {
    sum: f64,
    weight: f64,
    clock: u64,
}

/// The speed factors. No worker and no name is ever dropped.
#[derive(Default)]
pub(super) struct Speed {
    index: HashMap<String, u16>,
    /// Per name, its quiet runs counted, and each worker's latest.
    latest: HashMap<String, (u64, Vec<Latest>)>,
    /// Per pair of workers (a, b), a < b: the sum of ln t_a - ln t_b
    /// over their comparisons. Ordered, so that the fit sums alike.
    pairs: BTreeMap<(u16, u16), Pair>,
    /// The comparisons each worker took part in, by index.
    compared: Vec<u64>,
    /// ln of each factor, by index, once fitted since the last renewal.
    fitted: OnceLock<Vec<f64>>,
    /// Runs learned since the fit was last renewed.
    unfitted: usize,
    /// Per name, its last runs that succeeded: the worker, the seconds.
    runs: HashMap<String, VecDeque<(u16, f64)>>,
}

impl Speed {
    /// A run of `name` on `worker` of `secs` seconds, of the last `keep`.
    pub(super) fn ran(&mut self, name: &str, worker: u16, secs: f64, keep: usize) {
        let runs = self.runs.entry(name.to_owned()).or_default();
        if runs.len() == keep {
            runs.pop_front();
        }
        runs.push_back((worker, secs));
    }

    /// The seconds a build of `name` runs on a worker of factor 1: the
    /// median over its runs of the seconds times the worker's factor.
    pub(super) fn unit(&self, name: &str) -> Option<f64> {
        let factor = |worker: u16| self.fit().get(usize::from(worker)).map_or(1.0, |x| x.exp());
        let runs = self.runs.get(name)?;
        let mut secs: Vec<f64> = runs.iter().map(|(on, secs)| secs * factor(*on)).collect();
        secs.sort_by(f64::total_cmp);
        let middle = (secs[(secs.len() - 1) / 2], secs[secs.len() / 2]);
        Some(f64::midpoint(middle.0, middle.1))
    }

    /// The index of worker `name`, added if new.
    pub(super) fn worker(&mut self, name: &str) -> u16 {
        if let Some(&known) = self.index.get(name) {
            return known;
        }
        let new = u16::try_from(self.compared.len()).unwrap_or(u16::MAX);
        self.compared.push(0);
        self.index.insert(name.to_owned(), new);
        new
    }

    /// A quiet run of `name` on `worker` of `secs` seconds is compared
    /// with each other worker's latest run of the name that came since
    /// this worker's previous one: each pair of runs once. The fit is
    /// renewed once per as many runs as there are workers, so that a
    /// run costs the square of the workers and not their cube.
    pub(super) fn learn(&mut self, name: &str, worker: u16, secs: f64) {
        let ln = secs.ln();
        // The fit as of before this run.
        let fit = self.fit().to_vec();
        let fit = |of: u16| fit.get(usize::from(of)).copied().unwrap_or(0.0);
        let (count, latest) = self.latest.entry(name.to_owned()).or_default();
        let since = latest.iter().find(|run| run.0 == worker).map(|run| run.2);
        // Its own latest is its previous run: not since it.
        let newer = |run: &&Latest| since.is_none_or(|s| run.2 > s);
        let others: Vec<(u16, f64)> = latest.iter().filter(newer).map(|r| (r.0, r.1)).collect();
        *count += 1;
        let mine = (worker, ln, *count);
        match latest.iter_mut().find(|run| run.0 == worker) {
            Some(run) => *run = mine,
            None => latest.push(mine),
        }
        let long = |other: &(u16, f64)| f64::midpoint(ln, other.1) >= SHORTEST.ln();
        for (other, other_ln) in others.into_iter().filter(long) {
            let (pair, diff) = if worker < other {
                ((worker, other), ln - other_ln)
            } else {
                ((other, worker), other_ln - ln)
            };
            let at = fit(pair.1) - fit(pair.0);
            let diff = at + (diff - at).clamp(-BOUND, BOUND);
            let (sum, weight) = self.aged(pair);
            let now = Pair {
                sum: sum + diff,
                weight: weight + 1.0,
                clock: self.clock(pair),
            };
            self.pairs.insert(pair, now);
            for index in [worker, other] {
                self.compared[usize::from(index)] += 1;
            }
        }
        self.unfitted += 1;
        if self.unfitted >= self.compared.len() {
            (self.unfitted, self.fitted) = (0, OnceLock::new());
        }
    }

    /// The comparisons `pair`'s two workers took part in: its clock.
    fn clock(&self, (a, b): (u16, u16)) -> u64 {
        self.compared[usize::from(a)] + self.compared[usize::from(b)]
    }

    /// `pair`'s summed comparisons and weight now, decayed by WINDOW
    /// for each comparison either worker took part in since its clock.
    fn aged(&self, pair: (u16, u16)) -> (f64, f64) {
        let Some(known) = self.pairs.get(&pair) else {
            return (0.0, 0.0);
        };
        let since = self.clock(pair).saturating_sub(known.clock);
        let since = i32::try_from(since).unwrap_or(i32::MAX);
        let keep = (1.0 - 1.0 / WINDOW).sqrt().powi(since);
        (keep * known.sum, keep * known.weight)
    }

    /// Worker `name`'s factor where it took part in a comparison.
    pub(super) fn measured(&self, name: &str) -> Option<f64> {
        let index = usize::from(*self.index.get(name)?);
        // A worker added since the fit was renewed is not in it yet.
        let factor = || self.fit().get(index).map_or(1.0, |x| x.exp());
        (self.compared[index] > 0).then(factor)
    }

    /// Each worker's name, factor and its comparisons' decayed weight,
    /// by name.
    pub(super) fn factors(&self) -> Vec<(String, f64, f64)> {
        let mut weight = vec![0.0; self.compared.len()];
        for &pair in self.pairs.keys() {
            let (_, aged) = self.aged(pair);
            weight[usize::from(pair.0)] += aged;
            weight[usize::from(pair.1)] += aged;
        }
        let factor = |i: usize| self.fit().get(i).map_or(1.0, |x| x.exp());
        let mut all: Vec<_> = (self.index.iter())
            .map(|(name, &i)| (name.clone(), factor(i.into()), weight[usize::from(i)]))
            .collect();
        all.sort_by(|a, b| a.0.cmp(&b.0));
        all
    }

    /// ln of each factor: the solution of (PRIOR I + L) x = r, L the
    /// comparisons' weighted Laplacian, r each worker's summed
    /// differences. The matrix is symmetric positive definite, so
    /// elimination needs no pivoting.
    fn fit(&self) -> &[f64] {
        self.fitted.get_or_init(|| {
            let size = self.compared.len();
            let mut matrix = vec![vec![0.0; size]; size];
            let mut rhs = vec![0.0; size];
            for (index, row) in matrix.iter_mut().enumerate() {
                row[index] = PRIOR;
            }
            for &pair in self.pairs.keys() {
                let (sum, weight) = self.aged(pair);
                let (low, high) = (usize::from(pair.0), usize::from(pair.1));
                matrix[low][low] += weight;
                matrix[high][high] += weight;
                matrix[low][high] -= weight;
                matrix[high][low] -= weight;
                // sum is of x_high - x_low.
                rhs[low] -= sum;
                rhs[high] += sum;
            }
            for k in 0..size {
                let pivot = matrix[k].clone();
                for i in k + 1..size {
                    let times = matrix[i][k] / pivot[k];
                    for (cell, above) in matrix[i][k..].iter_mut().zip(&pivot[k..]) {
                        *cell -= times * above;
                    }
                    rhs[i] -= times * rhs[k];
                }
            }
            let mut ln_speed = vec![0.0; size];
            for k in (0..size).rev() {
                let known: f64 = (k + 1..size).map(|j| matrix[k][j] * ln_speed[j]).sum();
                ln_speed[k] = (rhs[k] - known) / matrix[k][k];
            }
            ln_speed
        })
    }
}
