//! A build's deadline where the worker sets a limit and where it sets
//! none.

use std::time::Duration;

use super::{deadline_at, orphan_cleanup_time, packing_time, ran_out};

/// With no limit a build has no deadline: it never runs out its time,
/// and the packing of its outputs has no limit either.
#[test]
fn a_build_with_no_limit_never_runs_out_its_time() {
    let none = deadline_at(1000, None);
    assert_eq!(none, None, "a deadline without a limit");
    assert!(!ran_out(none, u64::MAX), "ran out without a deadline");
    assert_eq!(packing_time(none, u64::MAX), None, "packing");
}

/// With a limit of an hour a build started at 1000 runs out its time
/// at 4600; packing its outputs may take what is left of the hour, ten
/// minutes at least.
#[test]
fn a_build_with_a_limit_runs_out_its_time_at_its_deadline() {
    let secs = Duration::from_secs;
    let set = deadline_at(1000, Some(secs(3600)));
    assert_eq!(set, Some(4600));
    assert!(!ran_out(set, 4599), "before its deadline");
    assert!(ran_out(set, 4600), "at its deadline");
    assert_eq!(packing_time(set, 1000), Some(secs(3600)), "what is left");
    assert_eq!(packing_time(set, 4300), Some(secs(600)), "ten minutes");
    assert_eq!(packing_time(set, 9000), Some(secs(600)), "past it");
}

/// An orphaned build's Cleanup is bounded only where the worker sets a
/// limit, a limit of 0 included: by the packing time of a build started
/// now, the limit or ten minutes, whichever is longer.
#[test]
fn an_orphans_cleanup_is_bounded_only_where_the_worker_sets_a_limit() {
    let secs = Duration::from_secs;
    assert_eq!(orphan_cleanup_time(None), None, "no limit");
    let hour = orphan_cleanup_time(Some(secs(3600)));
    assert_eq!(hour, Some(secs(3600)), "an hour");
    let short = orphan_cleanup_time(Some(secs(300)));
    assert_eq!(short, Some(secs(600)), "ten minutes at least");
    let zero = orphan_cleanup_time(Some(secs(0)));
    assert_eq!(zero, Some(secs(600)), "a limit of 0");
}
