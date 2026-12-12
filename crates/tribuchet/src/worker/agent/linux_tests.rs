//! What the agent reports of a build's frozen time, and the handle an
//! adopting worker freezes it with.

use std::fs;
use std::io::Write;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Condvar, Mutex};

use sandbox_proto::agent::{AdoptRequest, ExitNotice, reply};
use sandbox_proto::framing;

use super::super::{Agent, handle_adopt};
use super::{Build, Confinement, usage};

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

/// A worker that adopts a build with a cgroup gets, with the reply, a
/// handle that writes that build's cgroup.freeze.
#[test]
fn an_adopting_worker_gets_the_builds_freeze_handle() {
    let base = tempfile::tempdir().unwrap();
    let freeze = base.path().join("build-b/cgroup.freeze");
    fs::create_dir(base.path().join("build-b")).unwrap();
    fs::write(&freeze, "").unwrap();
    let agent = Arc::new(Agent {
        state_dir: base.path().to_owned(),
        worker_uid: 0,
        confinement: Confinement {
            userns: None,
            cgroup_base: Some(base.path().to_owned()),
        },
        current: Mutex::new(Some(Build {
            id: "b".into(),
            pid: 1,
            dir: base.path().to_owned(),
            scratch_root: base.path().to_owned(),
            sandbox_root: None,
            outputs: Vec::new(),
            exit: Arc::new((Mutex::new(Some(ExitNotice::default())), Condvar::new())),
        })),
        work: Mutex::new(()),
        dedicated_uid: false,
    });
    let (worker, lease) = UnixStream::pair().unwrap();
    let build_id = "b".into();
    handle_adopt(&agent, &lease, &AdoptRequest { build_id }).unwrap();
    let (adopted, mut fds) = framing::recv_reply(&worker).unwrap();
    assert!(matches!(adopted, reply::Reply::Adopt(_)), "{adopted:?}");
    assert_eq!(fds.len(), 1, "no handle with the reply");
    fs::File::from(fds.remove(0)).write_all(b"1").unwrap();
    assert_eq!(fs::read_to_string(freeze).unwrap(), "1");
}
