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

/// The same, killed for memory.
fn killed(gib: u64) -> BuildUsage {
    BuildUsage {
        oom_killed: true,
        ..run(1000, 1, gib)
    }
}

/// What a build named `name` of `sources` is taken to use: its level,
/// running seconds and GiB.
fn of(used: &Used, name: &str, sources: Option<&str>) -> (&'static str, Option<f64>, u64) {
    let e = used.expected_of(&named(name), sources);
    (e.level.name(), e.secs, e.bytes / GIB)
}

/// A build of a stem that consumed the same content-addressed inputs
/// before expects those runs; one of other inputs, or of none known,
/// its stem's, all of them pooled; and its runs teach the stem too.
#[test]
fn the_runs_of_its_sources_come_first() {
    let used = Used::default();
    let name = "program-observation.json";
    used.result_of(&named(name), 0, &run(2000, 1000, 9), Some("big"));
    for _ in 0..4 {
        used.result_of(&named(name), 0, &run(1000, 1, 1), Some("small"));
    }
    assert_eq!(of(&used, name, Some("big")), ("source", Some(1000.0), 9));
    assert_eq!(of(&used, name, Some("small")), ("source", Some(1.0), 1));
    for unseen in [Some("other"), None] {
        assert_eq!(of(&used, name, unseen), ("key", Some(1.0), 9), "{unseen:?}");
    }
    // Sources are a stem's: another stem's runs of the same inputs are
    // not this one's.
    let other = of(&used, "program-listing.json", Some("big"));
    assert_eq!(other.0, "prefix", "another stem's sources");
}

/// Sources without runs, or with no run that succeeded, never read as
/// nothing ran: the build takes its key's runs, else a prefix's, else
/// its class's, as one without sources does, with at least the memory
/// its sources' OOM-killed runs peaked at.
#[test]
fn sources_without_a_succeeded_run_fall_through_every_level() {
    let used = Used::default();
    used.learn(&named("other-1"), &run(1000, 7, 1));
    assert_eq!(of(&used, "tool-run-1", Some("d")).0, "class");
    assert_eq!(of(&used, "tool-run-1", Some("d")).1, Some(7.0));
    used.learn(&named("tool-check-1"), &run(1000, 5, 1));
    let prefix = of(&used, "tool-run-1", Some("d"));
    assert_eq!((prefix.0, prefix.1), ("prefix", Some(5.0)));
    used.learn(&named("tool-run-1"), &run(1000, 3, 1));
    used.result_of(&named("tool-run-2"), 0, &killed(9), Some("d"));
    assert_eq!(of(&used, "tool-run-3", Some("d")), ("key", Some(3.0), 9));
    used.result_of(&named("tool-run-4"), 0, &run(1000, 40, 2), Some("d"));
    assert_eq!(
        of(&used, "tool-run-5", Some("d")),
        ("source", Some(40.0), 9)
    );
}

/// A source whose only run was OOM-killed at 9 GiB is expected at least
/// that, though its stem's window has since filled with 1 GiB runs of
/// other sources: an OOM-killed run's peak is a lower bound on what it
/// needs, and the only one.
#[test]
fn an_oom_killed_source_keeps_its_lower_bound() {
    let used = Used::default();
    let name = "program-observation.json";
    used.result_of(&named(name), 0, &killed(9), Some("big"));
    for n in 0..8 {
        let small = format!("small{n}");
        used.result_of(&named(name), 0, &run(1000, 1, 1), Some(&small));
    }
    assert_eq!(of(&used, name, Some("big")), ("key", Some(1.0), 9));
}
