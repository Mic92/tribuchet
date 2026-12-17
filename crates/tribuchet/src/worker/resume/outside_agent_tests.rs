//! An adopted build whose agent is outside the configured ones is left
//! alone by the rescan that finds its socket in agent-sockets-dir.

use std::fs;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use sandbox_proto::agent::{AdoptReply, call, reply};
use sandbox_proto::framing;
use tokio::runtime::Runtime;

use super::{ResumeState, adopt_builds, rescan_agents};
use crate::sockpath;
use crate::worker::{WorkerCtx, sandbox};

/// Ends a form that would wait for ever. No passing test waits it out.
const BOUND: Duration = Duration::from_secs(30);

/// A previous worker left build "b" running on the agent at
/// agents/x.sock, which this worker was not configured with. The worker
/// adopts it; then a rescan finds that socket in agent-sockets-dir. Were
/// it taken in as an agent down, the rescan would ask it for its build
/// (Status) and clean that build up as an orphan: the agent is asked
/// nothing more.
#[test]
fn a_rescan_leaves_an_adopted_builds_outside_agent_alone() {
    let tmp = tempfile::tempdir().unwrap();
    let agents = tmp.path().join("agents");
    fs::create_dir(&agents).unwrap();
    let socket = agents.join("x.sock");
    let listener = sockpath::bind(&socket).unwrap();
    let (taken, calls) = mpsc::channel();
    thread::spawn(move || {
        for conn in listener.incoming().flatten() {
            let Ok((call, _)) = framing::recv_call(&conn) else {
                continue;
            };
            if taken.send((call, conn)).is_err() {
                break;
            }
        }
    });
    let dir = tmp.path().join("builds/b");
    fs::create_dir_all(&dir).unwrap();
    let st = ResumeState {
        dedupe_key: "k".into(),
        build_id: "b".into(),
        pid: 1,
        spec: sandbox::SandboxSpec::default(),
        deadline_unix: None,
        max_silent_secs: 0,
        agent_socket: socket.clone(),
    };
    st.persist(&dir).unwrap();
    let other = tmp.path().join("other.sock");
    let ctx = WorkerCtx::for_test(tmp.path(), 1, vec![other]).unwrap();
    // Leaked: the adopted build's supervision never ends here.
    let rt: &Runtime = Box::leak(Box::new(Runtime::new().unwrap()));
    let (done, returned) = mpsc::channel();
    let start = ctx.clone();
    thread::spawn(move || {
        rt.block_on(adopt_builds(&start));
        let _ = done.send(());
    });
    let (adopt, lease) = calls.recv_timeout(BOUND).expect("no Adopt within 30 s");
    assert!(matches!(adopt, call::Call::Adopt(_)), "asked {adopt:?}");
    let running = AdoptReply {
        pid: 1,
        scratch_dir: String::new(),
        exit_code: None,
    };
    framing::send_reply(&lease, reply::Reply::Adopt(running), &[]).unwrap();
    let started = returned.recv_timeout(BOUND);
    started.expect("the start did not return within 30 s");
    {
        let _rt = rt.enter();
        rescan_agents(&ctx, Some(&agents));
    }
    let asked: Vec<_> = calls.try_iter().map(|(c, _)| c).collect();
    assert!(asked.is_empty(), "the outside agent was asked {asked:?}");
    drop(lease);
}
