//! A tool, not a check (ignored, it asserts nothing): a replay of a build
//! record by the fold's reader (each_run). Each scored run is predicted
//! before it is learned, with worker speed (Used::secs over the worker's
//! factor) and without (every run taught not quiet, so every factor 1),
//! and the log errors are summed, overall, for quiet runs and per worker;
//! then one comparison's deviation from the fit, by the runs' length.
//!
//! The record it replays is RECORD, `replay.sqlite` in the crate's
//! directory, where cargo runs a test: a hub's record copied there. Every
//! run must name its worker: one written before the record had the
//! workers' columns folds without one, and speed learns nothing of it. It
//! refuses a record without those columns, or with such a run.
//!
//! `cargo test --release -p tribuchet --bin tribuchet -- --ignored --exact
//! hub::record::replay::replay --nocapture`

use std::collections::HashMap;

use super::super::placement::{BOUND, key};
use super::*;

/// The record the tool replays, relative to the crate's directory.
const RECORD: &str = "replay.sqlite";

/// Per worker, its latest quiet run's ln seconds and which of the
/// key's quiet runs it was.
type Latest = HashMap<String, (f64, u64)>;

/// Sums of log errors, with speed (0) and without (1).
#[derive(Default)]
struct Tally {
    n: f64,
    hours: f64,
    abs: [f64; 2],
    within2: [f64; 2],
    abs_hw: [f64; 2],
}

impl Tally {
    fn add(&mut self, secs: f64, predicted: [f64; 2]) {
        self.n += 1.0;
        self.hours += secs / 3600.0;
        for (i, p) in predicted.into_iter().enumerate() {
            let e = (p / secs).ln().abs();
            self.abs[i] += e;
            self.within2[i] += f64::from(u8::from(e <= 2f64.ln()));
            self.abs_hw[i] += e * secs / 3600.0;
        }
    }

    fn show(&self, name: &str) {
        let cut = |a: [f64; 2]| 100.0 * (a[1] - a[0]) / a[1];
        println!(
            "{name}: n={} hours={:.1} mean|ln err| {:.4} vs {:.4} (cut {:.2}%), \
             within 2x {:.2}% vs {:.2}%, hour-weighted {:.4} vs {:.4} (cut {:.2}%)",
            self.n,
            self.hours,
            self.abs[0] / self.n,
            self.abs[1] / self.n,
            cut(self.abs),
            100.0 * self.within2[0] / self.n,
            100.0 * self.within2[1] / self.n,
            self.abs_hw[0] / self.hours,
            self.abs_hw[1] / self.hours,
            cut(self.abs_hw),
        );
    }
}

/// The seconds `used` expects a build of `req` to run on `worker`.
fn secs_on(used: &Used, req: &BuildRequest, worker: &str) -> Option<f64> {
    Some(used.secs(req)? / used.speed(worker).unwrap_or(1.0))
}

#[test]
#[ignore = "replays the build record RECORD names"]
#[allow(clippy::cast_precision_loss)]
fn replay() {
    let (with, without) = (Used::default(), Used::default());
    // Taught from every run: against `with`, scored on the same runs.
    let every = Used::default();
    let (mut q_vs_every_all, mut q_vs_every_quiet) = (Tally::default(), Tally::default());
    let (mut all, mut quiet) = (Tally::default(), Tally::default());
    let mut workers: HashMap<String, Tally> = HashMap::new();
    // Per key, its quiet runs counted and each worker's latest quiet ln t
    // and its count: one comparison's spread, each pair of runs once.
    let mut latest: HashMap<String, (u64, Latest)> = HashMap::new();
    let mut diffs: Vec<(String, String, f64, f64)> = Vec::new();
    let conn = Connection::open_with_flags(RECORD, OpenFlags::SQLITE_OPEN_READ_ONLY);
    let conn = conn.unwrap();
    each_run(&conn, "worker, quiet", |_, run| {
        let (worker, taught) =
            (run.on).expect("a run without its worker, written before the workers' columns");
        let (req, u) = (&run.req, &run.usage);
        let secs = u.wall_ms as f64 / 1000.0;
        let scored = !u.oom_killed && secs > 0.0 && u.peak_memory_bytes > 0;
        if let (Some(key), true) = (key(req), scored) {
            let ew = secs_on(&with, req, &worker);
            let ea = secs_on(&every, req, &worker);
            if let (Some(pw), Some(pa)) = (ew, ea) {
                q_vs_every_all.add(secs, [pw, pa]);
                if taught {
                    q_vs_every_quiet.add(secs, [pw, pa]);
                }
            }
            if let (Some(pw), Some(po)) = (ew, secs_on(&without, req, &worker)) {
                all.add(secs, [pw, po]);
                workers
                    .entry(worker.clone())
                    .or_default()
                    .add(secs, [pw, po]);
                if taught {
                    quiet.add(secs, [pw, po]);
                }
            }
            if taught {
                let (count, l) = latest.entry(key).or_default();
                let since = l.get(&worker).map(|e| e.1);
                for (v, (tv, _)) in l.iter().filter(|(_, e)| since.is_none_or(|s| e.1 > s)) {
                    diffs.push((
                        worker.clone(),
                        v.clone(),
                        secs.ln() - tv,
                        secs.ln().min(*tv),
                    ));
                }
                *count += 1;
                l.insert(worker.clone(), (secs.ln(), *count));
            }
        }
        with.ran(req, Some(u), &worker, taught);
        without.ran(req, Some(u), &worker, false);
        every.ran(req, Some(u), &worker, true);
    })
    .unwrap();
    all.show("all runs");
    quiet.show("quiet runs");
    q_vs_every_all.show("quiet-taught vs every-taught, all runs");
    q_vs_every_quiet.show("quiet-taught vs every-taught, quiet runs");
    println!("every-taught speeds {}", every.speeds());
    let mut by: Vec<_> = workers.iter().collect();
    by.sort_by(|a, b| a.0.cmp(b.0));
    for (w, t) in by {
        t.show(&format!("worker {w}"));
    }
    println!("speeds {}", with.speeds());
    let x = |w: &str| with.speed(w).unwrap_or(1.0).ln();
    // One comparison's deviation from the fit, by the shorter run's
    // seconds: from 0, 0.1, 1, 10 and 100 up.
    for floor in [0.0, 0.1, 1.0, 10.0, 100.0] {
        let mut res: Vec<f64> = (diffs.iter())
            .filter(|c| c.3 >= f64::ln(floor))
            .map(|(w, v, d, _)| d - (x(v) - x(w)))
            .collect();
        let sd = (res.iter().map(|e| e * e).sum::<f64>() / res.len() as f64).sqrt();
        let bound = |e: &f64| e.clamp(-BOUND, BOUND).powi(2);
        let huber = (res.iter().map(bound).sum::<f64>() / res.len() as f64).sqrt();
        res.sort_by(|a, b| a.abs().total_cmp(&b.abs()));
        let median = res.get(res.len() / 2).map_or(0.0, |e| e.abs());
        println!(
            "comparisons of runs >= {floor} s: {} sd of one {sd:.3}, clamped at BOUND \
             {huber:.3}, median |deviation| {median:.3}",
            res.len()
        );
    }
}

/// A record replayed as the tool's `with` arm recovers speeds it was
/// made with and follows a worker that changes. Chosen, not measured:
/// lib-1 runs 20 s on a, 10 s on b and 20 s on c for ROUNDS rounds, then
/// 10 s on c for CHANGED rounds. A factor never compared reads 1.
#[test]
fn a_replay_recovers_known_speeds_and_follows_a_change() {
    const ROUNDS: i64 = 200;
    const CHANGED: i64 = 3000;
    let conn = Connection::open_in_memory().unwrap();
    let schema = format!("{WIDE}; PRAGMA user_version = {VERSION};");
    conn.execute_batch(&schema).unwrap();
    let sql = "INSERT INTO result VALUES \
               (NULL, ?1, 'x86_64-linux', 'lib-1', 0, ?2, 0, 1, 0, ?3, 1)";
    let mut insert = conn.prepare(sql).unwrap();
    let times = [
        ("a", 20_000, 20_000),
        ("b", 10_000, 10_000),
        ("c", 20_000, 10_000),
    ];
    for round in 0..ROUNDS + CHANGED {
        for (worker, before, after) in times {
            let wall = if round < ROUNDS { before } else { after };
            insert.execute((round, wall, worker)).unwrap();
        }
    }
    let used = Used::default();
    let ratio = |a: &str, b: &str| used.speed(a).unwrap_or(1.0) / used.speed(b).unwrap_or(1.0);
    let mut recovered = (1.0, 1.0);
    each_run(&conn, "worker, quiet", |at, run| {
        let (worker, quiet) = run.on.unwrap_or_default();
        used.ran(&run.req, Some(&run.usage), &worker, quiet);
        if at == ROUNDS - 1 && worker == "c" {
            recovered = (ratio("b", "a"), ratio("c", "a"));
        }
    })
    .unwrap();
    let (b, c) = recovered;
    assert!(
        (1.8..2.2).contains(&b) && (0.9..1.1).contains(&c),
        "recovered {b} {c}"
    );
    let now = ratio("c", "a");
    assert!(now > 1.5, "followed {now}");
}
