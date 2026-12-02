//! A worker's start does not wait on an agent that never answers Adopt.

use std::fs;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use tokio::runtime::Runtime;

use super::{ResumeState, adopt_builds};
use crate::sockpath;
use crate::worker::{WorkerCtx, sandbox};

/// A build found running whose agent takes the Adopt call and never
/// answers holds up no start: adoption gives up on it and returns, and
/// the build's dir is dropped like that of any build its agent no
/// longer answers for.
#[test]
fn a_silent_agent_does_not_stop_adoption() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("1.sock");
    // Bound and never accepted: the call is taken, no reply comes.
    let _silent = sockpath::bind(&socket).unwrap();
    let build = dir.path().join("builds").join("b1");
    fs::create_dir_all(&build).unwrap();
    let st = ResumeState {
        dedupe_key: "key-b1".into(),
        build_id: "b1".into(),
        run: None,
        pid: 1,
        spec: sandbox::SandboxSpec::default(),
        started_unix: 0,
        deadline_unix: None,
        max_silent_secs: 0,
        agent_socket: socket.clone(),
        producer: false,
    };
    st.persist(&build).unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![socket]).unwrap();
    let (done, finished) = mpsc::channel();
    let task_ctx = ctx.clone();
    thread::spawn(move || {
        // Leaked: dropping a runtime waits for its blocking threads.
        let rt: &Runtime = Box::leak(Box::new(Runtime::new().unwrap()));
        rt.block_on(adopt_builds(&task_ctx));
        let _ = done.send(());
    });
    assert!(
        finished.recv_timeout(Duration::from_secs(30)).is_ok(),
        "adoption still waits on the silent agent after 30 s"
    );
    let adopted = ctx.resumable.lock().unwrap().len();
    assert_eq!((adopted, build.exists()), (0, false), "adopted, dir kept");
}
