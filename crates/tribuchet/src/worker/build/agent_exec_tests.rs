//! What a build's agent leaves the worker with when it is told to
//! clean up.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::thread;
use std::time::Instant;

use sandbox_proto::agent::{AdoptReply, Empty, ExitNotice, call, reply};
use sandbox_proto::framing;

use super::supervise_agent;
use crate::sockpath;
use crate::worker::resume::{BuildState, FinishedBuild, ResumeState};
use crate::worker::{WorkerCtx, agents, sandbox};

/// A stand-in agent at `socket` whose build has ended with `exit_code`.
/// It answers every call, and when told Cleanup it first sends what
/// `state` holds at that moment, and the moment.
fn agent(socket: &Path, exit_code: i32, state: PathBuf) -> mpsc::Receiver<(String, Instant)> {
    let listener = sockpath::bind(socket).unwrap();
    let (told, rx) = mpsc::channel();
    thread::spawn(move || {
        // A lease stays open for as long as the agent has the build.
        let mut leases = Vec::new();
        for conn in listener.incoming() {
            let conn = conn.unwrap();
            let (call, _) = framing::recv_call(&conn).unwrap();
            match call {
                call::Call::Adopt(_) => {
                    let adopt = AdoptReply {
                        pid: 1,
                        scratch_dir: String::new(),
                        exit_code: Some(exit_code),
                    };
                    framing::send_reply(&conn, reply::Reply::Adopt(adopt), &[]).unwrap();
                    let exit = ExitNotice {
                        exit_code,
                        ..ExitNotice::default()
                    };
                    framing::send_reply(&conn, reply::Reply::Exit(exit), &[]).unwrap();
                    leases.push(conn);
                    continue;
                }
                call::Call::Cleanup(_) => {
                    let state = fs::read_to_string(&state).unwrap();
                    told.send((state, Instant::now())).unwrap();
                }
                _ => {}
            }
            framing::send_reply(&conn, reply::Reply::Empty(Empty {}), &[]).unwrap();
        }
    });
    rx
}

/// Runs `supervise_agent` under `tmp` over a build with `spec` that a
/// stand-in agent says ended with `exit_code`. Returns its result, and
/// what the agent sent when it was told Cleanup.
fn supervise(
    tmp: &Path,
    exit_code: i32,
    spec: sandbox::SandboxSpec,
) -> (FinishedBuild, String, Instant) {
    let dir = tmp.join("builds/b");
    fs::create_dir_all(&dir).unwrap();
    let socket = tmp.join("agent.sock");
    let told = agent(&socket, exit_code, dir.join("state.json"));
    let ctx = WorkerCtx::for_test(tmp, 1, vec![socket.clone()]);
    let st = ResumeState {
        dedupe_key: "k".into(),
        build_id: "b".into(),
        pid: 1,
        spec,
        // Far off, and small enough to add to an `Instant`.
        deadline_unix: u64::from(u32::MAX),
        agent_socket: socket.clone(),
    };
    st.persist(&dir).unwrap();
    let (build, _) = agents::AgentBuild::adopt(&socket, "b").unwrap();
    let fin = supervise_agent(&ctx, &st, dir, &socket, build);
    let (state, told_at) = told.try_recv().expect("the agent was not told Cleanup");
    (fin, state, told_at)
}

/// Once told Cleanup the agent no longer has the build, and a worker
/// that starts later removes a running build that no agent has. So a
/// worker stopped during Cleanup must already have left the result.
#[test]
fn the_result_is_on_disk_when_the_agent_is_told_to_clean_up() {
    let tmp = tempfile::tempdir().unwrap();
    let spec = sandbox::SandboxSpec {
        root: tmp.path().join("root"),
        ..sandbox::SandboxSpec::default()
    };

    let (fin, state, told_at) = supervise(tmp.path(), 7, spec);

    assert_eq!(fin.exit_code, 7);
    let Ok(BuildState::Finished {
        dedupe_key,
        build_id,
        exit_code,
        ..
    }) = serde_json::from_str(&state)
    else {
        panic!("the agent was told Cleanup over {state}");
    };
    assert_eq!(
        (dedupe_key.as_str(), build_id.as_str(), exit_code),
        ("k", "b", 7)
    );
    // How long an undelivered result is kept counts from the end of
    // Cleanup, not from the write before it.
    assert!(fin.finished_at >= told_at, "dated before Cleanup");
}

/// The same for a build that succeeded: the result on disk has the
/// output, which is packed after the agent's Finish.
#[test]
fn a_built_output_is_on_disk_when_the_agent_is_told_to_clean_up() {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out").to_string_lossy().into_owned();
    let spec = sandbox::SandboxSpec {
        root: tmp.path().join("root"),
        outputs: vec![out.clone()],
        ..sandbox::SandboxSpec::default()
    };
    let built = sandbox::output_host_path(&spec, &out);
    fs::create_dir_all(built.parent().unwrap()).unwrap();
    fs::write(&built, "data").unwrap();
    // Packing asks for the runtime the thread is in.
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let _entered = rt.enter();

    let (fin, state, _) = supervise(tmp.path(), 0, spec);

    assert_eq!((fin.exit_code, fin.error.as_str()), (0, ""));
    let Ok(BuildState::Finished {
        exit_code: 0,
        outputs,
        ..
    }) = serde_json::from_str(&state)
    else {
        panic!("the agent was told Cleanup over {state}");
    };
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].scratch, out);
}
