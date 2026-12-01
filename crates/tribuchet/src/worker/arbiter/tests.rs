use std::fs;
use std::panic;
use std::path::Path;
use std::sync::mpsc;

use super::*;
use crate::errors::err_msg;

/// An arbiter for 4 CPUs.
fn arbiter() -> Arc<Arbiter> {
    Arbiter::with_cpus(true, 4)
}

/// A build cgroup listing the calling thread `threads` times: running
/// while it samples, so each counts as runnable. It counts no frozen time
/// yet (Linux 6.18's cgroup.stat.local), which a test may change, holds
/// no memory, and reaches frozen once asked (cgroup.events).
#[cfg(target_os = "linux")]
fn busy_cgroup(dir: &Path, name: &str, threads: usize) -> PathBuf {
    let cg = dir.join(name);
    fs::create_dir(&cg).unwrap();
    let me = format!("{}\n", rustix::thread::gettid().as_raw_nonzero());
    fs::write(cg.join("cgroup.threads"), me.repeat(threads)).unwrap();
    fs::write(cg.join("cgroup.stat.local"), "frozen_usec 0\n").unwrap();
    fs::write(cg.join("memory.current"), "0\n").unwrap();
    fs::write(cg.join("cgroup.events"), "populated 1\nfrozen 1\n").unwrap();
    cg
}

/// A tree for an arbiter's memory test: a host with 100 GiB available
/// and an uncapped slice, the builds' cgroups to be made under it.
#[cfg(target_os = "linux")]
fn roomy_slice(dir: &Path) -> PathBuf {
    let slice = dir.join("slice");
    fs::create_dir(&slice).unwrap();
    fs::write(slice.join("memory.max"), "max\n").unwrap();
    fs::write(dir.join("meminfo"), "MemAvailable: 104857600 kB\n").unwrap();
    slice
}

/// Should the sampling end (here by a panic once the follower is asked
/// to freeze), every build is thawed, and no later sample freezes one:
/// nothing else thaws a build while the worker lives.
#[cfg(target_os = "linux")]
#[test]
fn a_sampling_that_ends_thaws_every_build_and_freezes_no_more() {
    let dir = tempfile::tempdir().unwrap();
    let slice = roomy_slice(dir.path());
    let mut a = arbiter();
    Arc::get_mut(&mut a).unwrap().memory = memory::Roots::under(dir.path());
    for &(key, started) in LF {
        let cg = busy_cgroup(&slice, key, 4);
        let freeze = File::create(cg.join("cgroup.freeze")).unwrap();
        a.insert(key, key, started, Some(cg), Some(freeze));
    }
    let written = |key: &str| fs::read_to_string(slice.join(key).join("cgroup.freeze")).unwrap();
    let follower = slice.join("f/cgroup.freeze");
    let (mut now, mut samples) = (Instant::now(), 0);
    // On this thread: the one the cgroups list, running while it samples.
    let sampling = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        run(&a, || {
            let frozen = fs::read_to_string(&follower).unwrap();
            samples += 1;
            assert!(frozen.is_empty() && samples <= 100, "the sampling ends");
            now += SAMPLE_EVERY;
            now
        });
    }));
    assert!(sampling.is_err(), "the sampling went on");
    let thawed = ("0".to_owned(), "10".to_owned());
    assert_eq!((written("lead"), written("f")), thawed, "left frozen");
    let mut now = Instant::now() + 200 * SAMPLE_EVERY;
    for _ in 0..100 {
        now += SAMPLE_EVERY;
        a.tick(now);
    }
    assert_eq!((written("lead"), written("f")), thawed, "frozen again");
}

/// A host that counts frozen time gets a sampling thread (it asks for its
/// first time; ended here at its second); one that does not gets none,
/// and an arbiter that is off.
#[test]
fn the_sampling_starts_only_where_frozen_time_is_counted() {
    for counted in [true, false] {
        let (tx, rx) = mpsc::channel();
        let mut asked = 0;
        let wait = move || {
            asked += 1;
            assert_eq!(asked, 1, "the sampling ends");
            tx.send(()).unwrap();
            Instant::now()
        };
        let frozen_time = counted.then_some(()).ok_or_else(|| err_msg("none"));
        let a = Arbiter::start(frozen_time, 4, wait);
        // The second receive ends once `wait` is dropped: unused, or with
        // the thread it ran on, which has stopped the arbiter by then.
        assert_eq!(rx.recv().is_ok(), counted, "sampling, counted {counted}");
        assert!(rx.recv().is_err());
        assert!(!a.enabled.load(Ordering::Relaxed));
    }
}

/// A change to the cgroup files: a build's memory.current, frozen_usec,
/// runnable threads, whether cgroup.events says frozen, or (before it is
/// adopted) whether its cgroup.freeze asks for frozen or its agent sent no
/// handle; the slice's memory.max and memory.current; or a build's end
/// (its `Untrack` is dropped, as when its supervision ends).
#[derive(Clone, Copy)]
enum Set {
    Holds(&'static str, u64),
    Count(&'static str, u64),
    Threads(&'static str, usize),
    Reached(&'static str, bool),
    Stuck(&'static str),
    Bare(&'static str),
    Cap(u64, u64),
    Ends(&'static str),
}
use Set::{Bare, Cap, Count, Ends, Holds, Reached, Stuck, Threads};

/// Changes (a first step's before the builds are tracked), then this many
/// samples, then what each build's cgroup.freeze was written ("key=writes",
/// 1 freezes, 0 thaws).
type Step = (&'static [Set], u32, &'static str);

const LF: Builds = &[("lead", 0), ("f", 1)];
const S: u64 = 1_000_000;
const MORE_THAN_THE_HOST: u64 = 1 << 40;

/// Builds (key, start), each running 4 threads on 4 CPUs.
type Builds = &'static [(&'static str, u64)];

/// Builds and steps.
const SCENARIOS: &[(Builds, &[Step])] = &[
    // The oldest leads, ties by key, whatever order a restarted worker
    // adopts builds in (tracked in the order adopted, "late" once led).
    (
        &[("late", 200), ("tie-b", 100), ("tie-a", 100)],
        &[(&[], 40, "late=1 tie-b=1 tie-a=")],
    ),
    // A build whose agent sent no handle is never frozen: the worker
    // opens no cgroup.freeze itself.
    (LF, &[(&[Bare("f")], 60, "lead= f=")]),
    // One that memory has no room for is not frozen, and is thawed once
    // it has none.
    (
        LF,
        &[
            (&[Holds("f", MORE_THAN_THE_HOST)], 60, "lead= f="),
            (&[Holds("f", 0)], 60, "lead= f=1"),
            (&[Holds("f", MORE_THAN_THE_HOST)], 1, "lead= f=10"),
        ],
    ),
    // Freezes one sample asks for are summed: of two followers under one
    // cap with headroom for one, only the older.
    (
        &[("lead", 0), ("f1", 1), ("f2", 2)],
        &[(
            &[
                Cap(2 << 30, 1434 << 20),
                Holds("f1", 400 << 20),
                Holds("f2", 400 << 20),
            ],
            60,
            "lead= f1=1 f2=",
        )],
    ),
    // Frozen time is not bounded: a follower stays frozen, its cgroup
    // counting 10 s frozen and then 40 s, for as long as the leader fills
    // every CPU, and is thawed at the first sample the leader leaves one
    // spare ...
    (
        LF,
        &[
            (&[], 26, "lead= f=1"),
            (&[Count("f", 10 * S)], 50, "lead= f=1"),
            (&[Count("f", 40 * S)], 150, "lead= f=1"),
            (&[Threads("lead", 3)], 1, "lead= f=10"),
        ],
    ),
    // ... or ends.
    (
        LF,
        &[
            (&[], 26, "lead= f=1"),
            (&[Count("f", 40 * S)], 200, "lead= f=1"),
            (&[Ends("lead")], 1, "lead= f=10"),
        ],
    ),
    // A freeze not reached within FREEZE_TIMEOUT (25 samples) is undone,
    // and not asked again however long the leader keeps every CPU busy.
    (
        LF,
        &[
            (&[Reached("f", false)], 26, "lead= f=1"),
            (&[], 24, "lead= f=1"),
            (&[], 1, "lead= f=10"),
            (&[], 100, "lead= f=10"),
        ],
    ),
    // A build without a handle takes no room from one with: under a cap
    // with headroom for one, the younger is frozen at the first chance.
    (
        &[("lead", 0), ("f1", 1), ("f2", 2)],
        &[(
            &[
                Bare("f1"),
                Cap(2 << 30, 1434 << 20),
                Holds("f1", 400 << 20),
                Holds("f2", 400 << 20),
            ],
            26,
            "lead= f1= f2=1",
        )],
    ),
    // Demand is the mean of five samples: one sample without a runnable
    // thread sets a build's five seconds back by five samples.
    (
        LF,
        &[
            (&[], 10, "lead= f="),
            (&[Threads("f", 0)], 1, "lead= f="),
            (&[Threads("f", 4)], 29, "lead= f="),
            (&[], 1, "lead= f=1"),
        ],
    ),
    // An adopted build found frozen (as root may leave it) is thawed
    // through its handle; without a handle it is left be.
    (
        LF,
        &[(&[Stuck("lead"), Stuck("f"), Bare("f")], 0, "lead=10 f=1")],
    ),
];

/// The arbiter as the worker runs it, a sample at a time: what it writes
/// to each build's cgroup.freeze.
#[cfg(target_os = "linux")]
#[test]
fn every_scenario_freezes_and_thaws_as_the_table_says() {
    for (row, &(builds, steps)) in SCENARIOS.iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let slice = roomy_slice(dir.path());
        let mut a = arbiter();
        Arc::get_mut(&mut a).unwrap().memory = memory::Roots::under(dir.path());
        let (mut bare, mut tracking) = (Vec::new(), HashMap::new());
        for &(key, _) in builds {
            fs::write(busy_cgroup(&slice, key, 4).join("cgroup.freeze"), "").unwrap();
        }
        let mut now = Instant::now();
        for (step, &(sets, samples, want)) in steps.iter().enumerate() {
            for set in sets {
                let (dir, file, text) = match *set {
                    Holds(k, bytes) => (slice.join(k), "memory.current", format!("{bytes}")),
                    Count(k, us) => (
                        slice.join(k),
                        "cgroup.stat.local",
                        format!("frozen_usec {us}"),
                    ),
                    Threads(k, n) => (
                        slice.join(k),
                        "cgroup.threads",
                        format!("{}\n", rustix::thread::gettid().as_raw_nonzero()).repeat(n),
                    ),
                    Reached(k, r) => (
                        slice.join(k),
                        "cgroup.events",
                        format!("frozen {}", u8::from(r)),
                    ),
                    Stuck(k) => (slice.join(k), "cgroup.freeze", "1".into()),
                    Bare(k) => {
                        bare.push(k);
                        continue;
                    }
                    Ends(k) => {
                        tracking.remove(k);
                        continue;
                    }
                    Cap(max, current) => {
                        fs::write(slice.join("memory.max"), format!("{max}")).unwrap();
                        (slice.clone(), "memory.current", format!("{current}"))
                    }
                };
                fs::write(dir.join(file), text).unwrap();
            }
            for &(key, started) in builds.iter().filter(|_| step == 0) {
                let cg = slice.join(key);
                let open = || {
                    fs::OpenOptions::new()
                        .append(true)
                        .open(cg.join("cgroup.freeze"))
                };
                let freeze = (!bare.contains(&key)).then(|| open().unwrap());
                a.insert(key, key, started, Some(cg.clone()), freeze);
                let untracks = Untrack {
                    arbiter: a.clone(),
                    key: key.into(),
                };
                tracking.insert(key, untracks);
            }
            for _ in 0..samples {
                now += SAMPLE_EVERY;
                a.tick(now);
            }
            let written = |key| fs::read_to_string(slice.join(key).join("cgroup.freeze")).unwrap();
            let got: Vec<_> = builds
                .iter()
                .map(|b| format!("{}={}", b.0, written(b.0)))
                .collect();
            assert_eq!(got.join(" "), want, "scenario {row}, step {step}");
        }
    }
}

/// Each sample of a tracked build goes into its profile: the running
/// time since the last, measured (a late sample covers its whole
/// interval; the cgroup's frozen time over it is not running time), the
/// CPU time its cgroup used over it, and, unless it was frozen, its
/// runnable threads; a build whose cgroup reads no CPU time is not
/// sampled. The report takes a last sample, so the CPU times sum to the
/// cgroup's count, the result's cpu_usec.
#[cfg(target_os = "linux")]
#[test]
fn a_tracked_build_is_profiled_while_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let mut a = arbiter();
    Arc::get_mut(&mut a).unwrap().memory = memory::Roots::under(dir.path());
    let cg = busy_cgroup(dir.path(), "b", 3);
    let set = |cpu: u64, frozen: u64, memory: u64| {
        fs::write(
            cg.join("cpu.stat"),
            format!("usage_usec {cpu}\nuser_usec 0\n"),
        )
        .unwrap();
        fs::write(
            cg.join("cgroup.stat.local"),
            format!("frozen_usec {frozen}\n"),
        )
        .unwrap();
        fs::write(cg.join("memory.current"), format!("{memory}\n")).unwrap();
    };
    a.insert("b", "b", 0, Some(cg.clone()), None);
    let t = Untrack {
        arbiter: a.clone(),
        key: "b".into(),
    };
    let t0 = a.lock().builds["b"].last.0;
    let ms = |n| t0 + Duration::from_millis(n);
    let frozen = |f| a.lock().builds.get_mut("b").unwrap().frozen = f;
    set(300_000, 0, 4096);
    a.tick(ms(200));
    frozen(true);
    set(300_000, 150_000, 4096);
    a.tick(ms(400));
    frozen(false);
    set(900_000, 150_000, 8192);
    a.tick(ms(700));
    fs::remove_file(cg.join("cpu.stat")).unwrap();
    a.tick(ms(900));
    set(950_000, 150_000, 8192);
    let p = t.profile().expect("sampled");
    assert_eq!(p.runnable_milli, vec![3000, 0, 3000, 0]);
    assert_eq!(p.cpu_usec, vec![300_000, 0, 600_000, 50_000]);
    let sum: u64 = p.cpu_usec.iter().sum();
    assert_eq!(sum, 950_000, "not the cgroup's count");
    assert_eq!(&p.running_usec[..3], &[200_000, 50_000, 300_000]);
    assert_eq!(p.memory_bytes, vec![4096, 4096, 8192, 0]);
}

/// A build that exits before the arbiter's first sample still has a
/// profile: the report's last sample is its whole run, one point holding
/// its cgroup's CPU time.
#[cfg(target_os = "linux")]
#[test]
fn a_build_ending_before_its_first_sample_has_one_point() {
    let dir = tempfile::tempdir().unwrap();
    let a = arbiter();
    let cg = busy_cgroup(dir.path(), "c", 2);
    fs::write(cg.join("cpu.stat"), "usage_usec 70000\nuser_usec 0\n").unwrap();
    a.insert("c", "c", 0, Some(cg), None);
    let t = Untrack {
        arbiter: a,
        key: "c".into(),
    };
    let p = t.profile().expect("a build never sampled has one point");
    assert_eq!(p.cpu_usec, vec![70_000], "not the cgroup's count");
    assert_eq!((p.runnable_milli, p.memory_bytes), (vec![0], vec![0]));
    assert_eq!(p.running_usec.len(), 1);
}
