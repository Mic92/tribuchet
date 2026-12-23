//! How long a build was frozen, by its cgroup's own count (`frozen_usec`
//! in cgroup.stat.local, which Linux 6.18 added). A build's timeout and
//! max-silent-time count its running time, so its frozen time is left
//! out of both. The count is of the worker's own freezes (the arbiter's)
//! and of a freeze from outside, such as an operator's of the agent's
//! unit. Where there is no count (an older kernel, a build without a
//! cgroup of its own, macOS) a build's frozen time is zero.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::worker::resume::ResumeState;

/// A running build's frozen time, read from its cgroup.
pub(super) struct Tracking {
    /// The build's cgroup; none where it has none of its own.
    cgroup: Option<PathBuf>,
    /// The most frozen time read so far, in µs.
    most_usec: u64,
}

/// Track the frozen time of the build `st` names.
pub(super) fn track(st: &ResumeState) -> Tracking {
    Tracking {
        cgroup: build_cgroup(st.pid, &st.build_id),
        most_usec: 0,
    }
}

impl Tracking {
    /// The build's frozen time so far, by its cgroup's own count (zero
    /// where none is kept): not running time, which alone counts toward
    /// its build timeout and max-silent-time. The count never falls: one
    /// that cannot be read now is what it was.
    pub(super) fn frozen(&mut self) -> Duration {
        let us = self.cgroup.as_deref().and_then(frozen_usec).unwrap_or(0);
        self.most_usec = self.most_usec.max(us);
        Duration::from_micros(self.most_usec)
    }
}

/// The build cgroup holding `pid`, from `/proc/<pid>/cgroup` cut at
/// `build-<build_id>` (the payload may have moved the pid into a
/// subgroup of its own). None when builds run without a cgroup.
pub(super) fn build_cgroup(pid: i32, build_id: &str) -> Option<PathBuf> {
    cgroup_dir(
        &fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?,
        build_id,
    )
}

/// The first from the root: the payload may name a subgroup alike.
fn cgroup_dir(proc_cgroup: &str, build_id: &str) -> Option<PathBuf> {
    let leaf = format!("build-{build_id}");
    let path = proc_cgroup.lines().find_map(|l| l.strip_prefix("0::"))?;
    let dirs = PathBuf::from(format!("/sys/fs/cgroup{path}"));
    let first = dirs.ancestors().filter(|d| d.ends_with(&leaf)).last();
    first.map(Path::to_path_buf)
}

/// `frozen_usec` of a cgroup's cgroup.stat.local: the time it spent
/// between a freeze and the thaw. None when it cannot be read (the
/// cgroup is gone, or the kernel keeps no such count).
pub(super) fn frozen_usec(dir: &Path) -> Option<u64> {
    let stat = fs::read_to_string(dir.join("cgroup.stat.local")).ok()?;
    let n = stat.lines().find_map(|l| l.strip_prefix("frozen_usec "))?;
    n.trim().parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_build_cgroup_is_cut_at_its_build_component() {
        let id = "0123456789abcdef0123456789abcdef";
        let line = format!("0::/system.slice/tribuchet-agent@1.service/build-{id}/payload/x\n");
        assert_eq!(
            cgroup_dir(&line, id),
            Some(PathBuf::from(format!(
                "/sys/fs/cgroup/system.slice/tribuchet-agent@1.service/build-{id}"
            )))
        );
        assert_eq!(
            cgroup_dir("0::/system.slice/tribuchet-worker.service\n", id),
            None
        );
        // A payload subgroup named like the build's own is not it.
        let nested = format!("0::/a.service/build-{id}/payload/build-{id}\n");
        let own = format!("/sys/fs/cgroup/a.service/build-{id}");
        assert_eq!(cgroup_dir(&nested, id), Some(PathBuf::from(own)));
    }

    /// A build's frozen time, which its build timeout leaves out, is its
    /// cgroup's own count: zero without one, and what it was once read when
    /// it can no longer be.
    #[test]
    fn a_tracked_build_reports_its_cgroups_frozen_time() {
        let dir = tempfile::tempdir().unwrap();
        let count = dir.path().join("cgroup.stat.local");
        let mut t = Tracking {
            cgroup: Some(dir.path().to_path_buf()),
            most_usec: 0,
        };
        assert_eq!(t.frozen(), Duration::ZERO);
        fs::write(&count, "frozen_usec 7250000\n").unwrap();
        assert_eq!(t.frozen(), Duration::from_millis(7250));
        assert_eq!(t.frozen(), Duration::from_millis(7250), "the same twice");
        fs::remove_file(&count).unwrap();
        assert_eq!(t.frozen(), Duration::from_millis(7250));
        assert_eq!(t.frozen(), Duration::from_millis(7250), "read again");
    }
}
