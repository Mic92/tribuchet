//! An adopted build and its agent's Kill, against a real agent.

use std::fs;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use crate::worker::agents::tests::{spawn_test_agent, start_request};
use crate::worker::agents::{AgentBuild, cleanup, kill};

/// A build adopted while it runs, as a restarted worker adopts it, gets
/// its exit on the adoption's connection, and its agent's Kill ends it:
/// 137.
#[test]
fn an_adopted_running_build_ends_at_its_agents_kill() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (socket, pack_path) = spawn_test_agent(dir.path()).expect("a test agent");
    let build_id = "0123456789abcdef0123456789abcdee";
    let log = fs::File::create(dir.path().join("build.log")).expect("a build log");
    let req = start_request(build_id, "sleep 600".into(), vec![]);
    let pack = fs::File::open(&pack_path).expect("the tmp dir pack");
    drop(AgentBuild::start(&socket, &req, &pack, &log).expect("a started build"));
    let (adopted, exit) = AgentBuild::adopt(&socket, build_id).expect("an adopted build");
    assert_eq!(exit, None);
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || tx.send(adopted.wait_exit().map(|e| e.exit_code).ok()));
    kill(&socket, build_id).expect("a kill");
    assert_eq!(rx.recv_timeout(Duration::from_secs(10)), Ok(Some(137)));
    cleanup(&socket, build_id).expect("a cleanup");
}
