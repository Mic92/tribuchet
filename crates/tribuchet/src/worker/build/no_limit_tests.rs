//! A build's deadline where the worker sets a limit and where it sets
//! none.

use std::time::Duration;

use super::{deadline_at, packing_time, ran_out};

/// With no limit a build has no deadline: it never runs out its time,
/// and the packing of its outputs has no limit either.
#[test]
fn a_build_with_no_limit_never_runs_out_its_time() {
    let none = deadline_at(1000, None, 0);
    assert_eq!(none, None, "a deadline without a limit");
    assert!(
        !ran_out(none, u64::MAX, Duration::ZERO),
        "ran out without a deadline"
    );
    assert_eq!(packing_time(none, u64::MAX), None, "packing");
}

/// A worker limit of zero seconds sets no deadline, as no limit does.
#[test]
fn a_zero_limit_sets_no_deadline() {
    let zero = deadline_at(1000, Some(Duration::ZERO), 0);
    assert_eq!(zero, None, "a deadline from a zero limit");
}

/// With a limit of an hour a build started at 1000 runs out its time
/// past 4600; packing its outputs may take what is left of the hour, ten
/// minutes at least.
#[test]
fn a_build_with_a_limit_runs_out_its_time_at_its_deadline() {
    let secs = Duration::from_secs;
    let set = deadline_at(1000, Some(secs(3600)), 0);
    assert_eq!(set, Some(4600));
    assert!(!ran_out(set, 4600, Duration::ZERO), "at its deadline");
    assert!(ran_out(set, 4601, Duration::ZERO), "past its deadline");
    assert_eq!(packing_time(set, 1000), Some(secs(3600)), "what is left");
    assert_eq!(packing_time(set, 4300), Some(secs(600)), "ten minutes");
    assert_eq!(packing_time(set, 9000), Some(secs(600)), "past it");
}

/// The client's limit counts where it is the lesser, also where the
/// worker sets none, and time the build spent frozen moves its deadline.
#[test]
fn a_clients_limit_and_frozen_time_set_the_deadline() {
    let secs = Duration::from_secs;
    assert_eq!(deadline_at(1000, None, 60), Some(1060), "no own limit");
    assert_eq!(deadline_at(1000, Some(secs(3600)), 60), Some(1060));
    assert_eq!(deadline_at(1000, Some(secs(30)), 60), Some(1030));
    assert!(!ran_out(Some(1060), 1090, secs(30)), "frozen 30 s");
    assert!(ran_out(Some(1060), 1091, secs(30)), "past it");
}
