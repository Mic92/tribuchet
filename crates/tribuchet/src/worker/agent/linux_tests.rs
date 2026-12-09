//! What the agent reports of a build's frozen time.

use std::fs;

use super::{Confinement, usage};

/// A build's frozen time is its cgroup's own count, and zero for a
/// build without a cgroup, beside what its rusage says.
#[test]
fn usage_reports_the_frozen_time_of_the_builds_cgroup() {
    let base = tempfile::tempdir().unwrap();
    fs::create_dir(base.path().join("build-b")).unwrap();
    let count = base.path().join("build-b/cgroup.stat.local");
    fs::write(count, "frozen_usec 7250000\n").unwrap();
    let confined = |cgroup_base| Confinement {
        userns: None,
        cgroup_base,
    };
    let with = confined(Some(base.path().to_owned()));
    assert_eq!(usage(&with, "b", (1, 2)), (1, 2, 7_250_000));
    assert_eq!(usage(&confined(None), "b", (1, 2)), (1, 2, 0));
}
