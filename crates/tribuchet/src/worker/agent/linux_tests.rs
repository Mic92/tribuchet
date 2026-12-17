//! What the agent reports of a build's frozen time, and the handle a
//! worker freezes it with.

use std::fs;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use rustix::io::Errno;
use rustix::net::{RecvFlags, recv};
use sandbox_proto::agent::{AdoptRequest, ExitNotice, StartReply, StartRequest, reply};
use sandbox_proto::framing;

use super::super::{Agent, handle_adopt};
use super::{Build, Confinement, cgroup, usage};
use crate::worker::agents::{AGENT_ANSWER, AgentBuild};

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

/// A producer's build is thawed when its lease ends, and not before:
/// once the StartReply brought the listener, the worker neither writes
/// on the lease nor shuts any of it down, either of which the agent's
/// thaw would take for the lease's end.
#[test]
fn a_producers_build_is_thawed_when_its_lease_ends_and_not_before() {
    let base = tempfile::tempdir().unwrap();
    fs::create_dir(base.path().join("build-b")).unwrap();
    let state = base.path().join("build-b/cgroup.freeze");
    fs::write(&state, "").unwrap();
    let socket = base.path().join("agent.sock");
    let agent = UnixListener::bind(&socket).unwrap();
    let rpc = UnixListener::bind(base.path().join("rpc.sock")).unwrap();
    let cgroups = base.path().to_owned();
    let stand_in = thread::spawn(move || {
        let (lease, _) = agent.accept().unwrap();
        framing::recv_call(&lease).unwrap();
        let (freeze, thaw) = cgroup::freeze_handle(&cgroups, "b", &lease).unwrap();
        let start = reply::Reply::Start(StartReply {
            rpc_listener: true,
            ..Default::default()
        });
        let fds = [freeze.as_raw_fd(), rpc.as_raw_fd()];
        framing::send_reply(&lease, start, &fds).unwrap();
        (lease, thaw)
    });
    let req = StartRequest {
        build_id: "b".into(),
        rpc_socket: Some(".nix-socket".into()),
        ..Default::default()
    };
    let (pack, log) = (tempfile::tempfile().unwrap(), tempfile::tempfile().unwrap());
    let build = AgentBuild::start(&socket, &req, &pack, &log).unwrap();
    let (lease, thaw) = stand_in.join().unwrap();
    let mut byte = [0u8];
    let read = recv(&lease, &mut byte, RecvFlags::PEEK | RecvFlags::DONTWAIT);
    assert_eq!(
        read.map(|(n, _)| n),
        Err(Errno::AGAIN),
        "the lease read as ended"
    );
    let mut freeze = build.freeze.as_ref().expect("no freeze handle");
    freeze.write_all(b"1").unwrap();
    drop(build);
    // A failure bound only: the close ends the lease at once, unless a
    // parallel test's fork holds a copy until its exec.
    lease.set_read_timeout(Some(AGENT_ANSWER)).unwrap();
    let ended = recv(&lease, &mut byte, RecvFlags::PEEK).map(|(n, _)| n);
    assert_eq!(ended, Ok(0), "the lease outlived the build");
    thaw.join().unwrap();
    let thawed = fs::read_to_string(&state).unwrap();
    assert_eq!(thawed, "10", "not thawed as the lease ended");
}
