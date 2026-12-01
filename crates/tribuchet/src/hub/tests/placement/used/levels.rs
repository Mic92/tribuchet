use super::*;

const GIB: u64 = 1 << 30;

/// A run at `milli` milli-cores for `secs` seconds that peaked at
/// `gib` GiB.
fn run(milli: u64, secs: u64, gib: u64) -> BuildUsage {
    BuildUsage {
        wall_ms: secs * 1000,
        cpu_usec: milli * secs * 1000,
        peak_memory_bytes: gib * GIB,
        ..Default::default()
    }
}

/// A request for a build named `name` that declares big-parallel.
fn declaring(name: &str) -> BuildRequest {
    BuildRequest {
        required_features: vec!["big-parallel".into()],
        ..named(name)
    }
}

/// A name with no run takes the runs of its stem's longest dash-prefix
/// that has some: those of every stem that is or starts with it.
#[test]
fn a_name_with_no_run_takes_its_longest_prefix_with_runs() {
    let used = Used::default();
    used.learn(&named("foo-bar-1.0"), &run(2000, 1, 2));
    used.learn(&named("foo-baz-1.0"), &run(6000, 1, 6));
    let foo = used.expected(&named("foo-qux-1.0"));
    assert_eq!(foo.level.name(), "prefix");
    assert_eq!((foo.milli, foo.bytes), (4000, 6 * GIB));
    let bar = used.expected(&named("foo-bar-qux-1.0"));
    assert_eq!((bar.milli, bar.bytes), (2000, 2 * GIB), "not the longest");
}

/// A name with no run and no prefix with runs takes its class's: the
/// 90th percentile peak of the last 512 runs of its system that, as
/// it does, declare big-parallel or do not.
#[test]
fn a_class_takes_the_ninetieth_percentile_peak_of_its_last_512_runs() {
    let used = Used::default();
    for n in 0..512 {
        let gib = if n < 52 { 100 } else { 1 };
        used.learn(&named(&format!("n{n}-1.0")), &run(1000, 1, gib));
    }
    let other = used.expected(&named("other-1.0"));
    assert_eq!((other.level.name(), other.bytes), ("class", 100 * GIB));
    used.learn(&named("n512-1.0"), &run(1000, 1, 1));
    assert_eq!(used.peak(&named("other-1.0")), GIB, "more than 512 kept");
    let declares = used.expected(&declaring("other-1.0"));
    assert_eq!(declares.level.name(), "prior");
}

/// With nothing to go by, a build that declares big-parallel takes 17.8
/// cores and 38.5 GiB, and one that does not one core and 1 GiB. The
/// builds that declare are a class of their own.
#[test]
fn a_build_declaring_big_parallel_takes_its_prior() {
    let used = Used::default();
    used.learn(&named("small-1.0"), &run(2000, 1, 1));
    let big = used.expected(&declaring("big-1.0"));
    assert_eq!((big.milli, big.bytes), (17_800, 77 << 29));
    used.learn(&declaring("big-1.0"), &run(30_000, 1, 50));
    assert_eq!(used.expect(&declaring("other-1.0")), 30_000, "its class");
    assert_eq!(used.expect(&named("other-1.0")), 2000, "the other class");
}

/// A name whose runs were all killed for memory has no cores of its
/// own: it takes its class's, else the prior's; its memory is its own.
#[test]
fn a_name_without_a_succeeded_run_takes_its_class_cores() {
    let used = Used::default();
    let killed = BuildUsage {
        oom_killed: true,
        ..run(4000, 9, 20)
    };
    used.result(&named("big-1.0"), 137, &killed);
    let big = used.expected(&named("big-1.0"));
    assert_eq!(big.level.name(), "key");
    assert_eq!((big.milli, big.bytes), (1000, 20 * GIB));
    used.learn(&named("small-1.0"), &run(3000, 1, 1));
    assert_eq!(used.expect(&named("big-1.0")), 3000);
}

/// A run killed for memory teaches its peak, a bound below what its
/// build needed, and no timing; it is counted. A run that failed
/// otherwise teaches its peak too, uncounted. The seconds are the
/// median of those of the runs that succeeded.
#[test]
fn a_run_killed_for_memory_teaches_its_peak_and_counts() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    assert_eq!(used.expected(&hello).secs, None);
    used.learn(&hello, &run(2000, 10, 4));
    used.learn(&hello, &run(2000, 40, 4));
    used.result(&hello, 1, &run(8000, 10, 30));
    let killed = BuildUsage {
        oom_killed: true,
        ..run(4000, 50, 9)
    };
    used.result(&hello, 137, &killed);
    let e = used.expected(&hello);
    assert_eq!((e.milli, e.bytes, e.oom), (2000, 30 * GIB, 1));
    assert_eq!(e.secs, Some(25.0));
}

/// A run's cores are its CPU time over its running time, its wall time
/// less the time it was frozen, and its seconds are those it ran.
#[test]
fn a_frozen_run_teaches_cores_over_its_running_time() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    let frozen = BuildUsage {
        frozen_ms: 3000,
        ..run(1000, 4, 1)
    };
    used.learn(&hello, &frozen);
    let e = used.expected(&hello);
    assert_eq!((e.milli, e.secs), (4000, Some(1.0)));
}

/// A build whose name cannot be read teaches its class, and no name.
#[test]
fn a_build_without_a_name_teaches_its_class() {
    let used = Used::default();
    let nameless = BuildRequest {
        system: "x86_64-linux".into(),
        ..Default::default()
    };
    used.learn(&nameless, &run(3000, 1, 5));
    let other = used.expected(&named("other-1.0"));
    let class = (other.level.name(), other.milli, other.bytes);
    assert_eq!(class, ("class", 3000, 5 * GIB));
    assert_eq!(used.keys(), 0);
}

/// A name keeps one window of its last eight runs for its memory and
/// its cores alike: eight runs killed for memory push its one success
/// out; with no success it takes its class's cores and seconds.
#[test]
fn eight_runs_killed_for_memory_push_a_success_out() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    used.learn(&named("other-1.0"), &run(2000, 1, 1));
    used.learn(&hello, &run(4000, 10, 1));
    let killed = BuildUsage {
        oom_killed: true,
        ..run(8000, 5, 3)
    };
    for _ in 0..7 {
        used.result(&hello, 137, &killed);
    }
    assert_eq!(used.expected(&hello).milli, 4000, "seven kept it");
    used.result(&hello, 137, &killed);
    let e = used.expected(&hello);
    assert_eq!((e.milli, e.bytes, e.oom), (3000, 3 * GIB, 8));
    assert_eq!(e.secs, Some(5.5), "its class's seconds");
}
