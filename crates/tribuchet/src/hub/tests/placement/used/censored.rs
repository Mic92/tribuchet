use super::*;

const GIB: u64 = 1 << 30;

/// A run at `milli` milli-cores for `secs` seconds that peaked at
/// `bytes`.
fn run(milli: u64, secs: u64, bytes: u64) -> BuildUsage {
    BuildUsage {
        wall_ms: secs * 1000,
        cpu_usec: milli * secs * 1000,
        peak_memory_bytes: bytes,
        ..Default::default()
    }
}

/// The same, killed for memory.
fn killed(bytes: u64) -> BuildUsage {
    BuildUsage {
        oom_killed: true,
        ..run(4000, 1, bytes)
    }
}

/// A run that failed teaches its peak, a bound below what its build
/// needed, and no timing.
#[test]
fn a_failed_run_teaches_its_peak_as_a_bound() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    used.learn(&hello, &run(2000, 10, 4 * GIB));
    used.result(&hello, 1, &run(8000, 50, 30 * GIB));
    let e = used.expected(&hello);
    assert_eq!((e.bytes, e.oom), (30 * GIB, 0), "its peak");
    assert_eq!((e.milli, e.secs), (2000, Some(10.0)), "no timing");
}

/// A censored peak no higher than a success's in a name's last eight
/// is not kept: the success moves to the newest place, so eight kills
/// below it do not push it out, and the name keeps its own cores. Each
/// kill counts.
#[test]
fn a_censored_peak_under_a_success_keeps_the_success() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    used.learn(&named("other-1.0"), &run(8000, 10, GIB));
    used.learn(&hello, &run(2000, 10, 20 * GIB));
    for _ in 0..8 {
        used.result(&hello, 137, &killed(2 * GIB));
    }
    let e = used.expected(&hello);
    assert_eq!(e.milli, 2000, "the success kept");
    assert_eq!(e.oom, 8, "each kill counted");
    assert_eq!((e.bytes, e.secs), (20 * GIB, Some(10.0)));
}

/// A class's memory is its 90th percentile peak by Kaplan-Meier: a
/// censored peak moves its weight to the peaks above it. Where the
/// censored peaks leave it short of the 90th percentile, it is that of
/// all peaks, no lower than the largest success.
#[test]
fn a_class_takes_its_ninetieth_percentile_by_kaplan_meier() {
    let used = Used::default();
    for n in 0..5 {
        used.learn(&named(&format!("ok{n}-1.0")), &run(1000, 1, GIB));
        used.result(&named(&format!("oom{n}-1.0")), 137, &killed(2 * GIB));
    }
    used.learn(&named("big-1.0"), &run(1000, 1, 10 * GIB));
    assert_eq!(used.peak(&named("other-1.0")), 10 * GIB, "weight moved up");
    let used = Used::default();
    used.learn(&named("ok-1.0"), &run(1000, 1, GIB));
    for n in 0..9 {
        used.result(&named(&format!("oom{n}-1.0")), 137, &killed(5 * GIB));
    }
    assert_eq!(used.peak(&named("other-1.0")), 5 * GIB, "short of it");
}

/// A prefix's memory is its largest peak that succeeded; with none,
/// its largest: a runaway's peak bounds its own stem only.
#[test]
fn a_prefix_takes_its_largest_succeeded_peak() {
    let used = Used::default();
    used.learn(&named("foo-bar-1.0"), &run(1000, 1, 2 * GIB));
    used.result(&named("foo-baz-1.0"), 137, &killed(40 * GIB));
    let foo = used.expected(&named("foo-qux-1.0"));
    assert_eq!(foo.level.name(), "prefix");
    assert_eq!(foo.bytes, 2 * GIB, "its success");
    used.result(&named("bar-baz-1.0"), 137, &killed(40 * GIB));
    assert_eq!(used.peak(&named("bar-qux-1.0")), 40 * GIB, "none succeeded");
}

/// A name none of whose runs succeeded takes the guess of the first of
/// its prefixes and class with a run that succeeded, else the prior, no
/// lower than its own largest peak, at its own level.
#[test]
fn a_name_without_a_success_guesses_from_kin_no_lower_than_its_peak() {
    let used = Used::default();
    let big = BuildRequest {
        required_features: vec!["big-parallel".into()],
        ..named("big-1.0")
    };
    used.result(&big, 1, &run(1000, 1, 200 << 20));
    let e = used.expected(&big);
    assert_eq!((e.level.name(), e.bytes), ("key", 77 << 29), "the prior");
    used.learn(&named("tool-a-1.0"), &run(3000, 7, 2 * GIB));
    used.result(&named("tool-b-1.0"), 137, &killed(5 * GIB));
    used.result(&named("tool-c-1.0"), 1, &run(1000, 1, GIB));
    let c = used.expected(&named("tool-c-1.0"));
    assert_eq!((c.level.name(), c.bytes), ("key", 2 * GIB), "its prefix's");
    assert_eq!((c.milli, c.secs), (3000, Some(7.0)));
    let b = used.expected(&named("tool-b-1.0"));
    assert_eq!((b.bytes, b.oom), (5 * GIB, 1), "its own peak");
}

/// A name whose runs all failed passes over a prefix none of whose runs
/// succeeded, to its class.
#[test]
fn a_name_without_a_success_passes_over_a_prefix_without_one() {
    let used = Used::default();
    used.result(&named("tool-x-1.0"), 1, &run(1000, 1, GIB));
    used.result(&named("tool-y-1.0"), 137, &killed(GIB));
    used.learn(&named("other-1.0"), &run(3000, 7, GIB));
    let x = used.expected(&named("tool-x-1.0"));
    assert_eq!(x.secs, Some(7.0), "its class's");
}

/// A name whose runs all failed counts its own kills, not its kin's.
#[test]
fn a_name_without_a_success_counts_its_own_kills() {
    let used = Used::default();
    used.result(&named("hello-1.0"), 137, &killed(2 * GIB));
    for n in 0..3 {
        used.result(&named(&format!("z{n}-1.0")), 137, &killed(GIB));
    }
    used.learn(&named("other-1.0"), &run(1000, 1, GIB));
    assert_eq!(used.expected(&named("hello-1.0")).oom, 1, "its own");
}

/// A class keeps every run, a kill under a success too: eight kills at
/// 512 MiB put the 90th percentile at the kill of 5 GiB, not 6.
#[test]
fn a_class_keeps_a_kill_under_a_success() {
    let used = Used::default();
    used.learn(&named("ok-1.0"), &run(1000, 1, GIB));
    for n in 0..8 {
        used.result(&named(&format!("k{n}-1.0")), 137, &killed(GIB / 2));
    }
    used.result(&named("a-1.0"), 137, &killed(5 * GIB));
    used.result(&named("b-1.0"), 137, &killed(6 * GIB));
    assert_eq!(used.peak(&named("other-1.0")), 5 * GIB, "every run");
}

/// Of two successes above a kill, the smaller moves to the newest
/// place: seven more runs push the larger out.
#[test]
fn the_smallest_success_above_a_kill_moves() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    used.learn(&hello, &run(1000, 10, 4 * GIB));
    used.learn(&hello, &run(1000, 20, 8 * GIB));
    used.result(&hello, 137, &killed(2 * GIB));
    for _ in 0..7 {
        used.learn(&hello, &run(1000, 1, GIB));
    }
    assert_eq!(used.peak(&hello), 4 * GIB, "the smaller moved");
}

/// A run killed for memory is no success, whatever its exit code.
#[test]
fn a_kill_that_exits_zero_is_no_success() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    let killed = BuildUsage {
        oom_killed: true,
        ..run(4000, 9, 2 * GIB)
    };
    used.result(&hello, 0, &killed);
    let e = used.expected(&hello);
    assert_eq!((e.milli, e.secs), (1000, None), "no timing");
}

/// Where censored peaks leave the 90th percentile short, a class takes
/// that of all its peaks, no lower than its largest success.
#[test]
fn a_class_is_no_lower_than_its_largest_success() {
    let used = Used::default();
    for n in 0..28 {
        used.result(&named(&format!("k{n}-1.0")), 137, &killed(GIB));
    }
    used.learn(&named("ok-1.0"), &run(1000, 1, 2 * GIB));
    used.result(&named("big-1.0"), 137, &killed(3 * GIB));
    assert_eq!(used.peak(&named("other-1.0")), 2 * GIB, "its success");
}
