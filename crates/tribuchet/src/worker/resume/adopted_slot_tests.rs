//! Builds a worker finds running when it starts each hold a slot.

use std::fs;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::mpsc;
use std::thread;

use sandbox_proto::agent::{AdoptReply, call, reply};
use sandbox_proto::framing;
use tokio::runtime::Runtime;

use super::{ResumeState, adopt_builds};
use crate::errors::Result;
use crate::sockpath;
use crate::worker::{WorkerCtx, sandbox};

/// Build `id` as a previous worker left it: its state under `root`, and
/// at `socket` a stand-in agent that answers Adopt. The build runs for
/// as long as the returned end is kept: the lease connections sit in it,
/// and close with it.
fn running_build(root: &Path, socket: &Path, id: &str) -> Result<mpsc::Receiver<UnixStream>> {
    let dir = root.join("builds").join(id);
    fs::create_dir_all(&dir)?;
    let st = ResumeState {
        dedupe_key: format!("key-{id}"),
        build_id: id.into(),
        run: None,
        pid: 1,
        spec: sandbox::SandboxSpec::default(),
        started_unix: 0,
        deadline_unix: Some(u64::MAX),
        max_silent_secs: 0,
        agent_socket: socket.to_path_buf(),
        producer: false,
    };
    st.persist(&dir)?;
    let listener = sockpath::bind(socket)?;
    let (leases, kept) = mpsc::channel();
    thread::spawn(move || {
        for conn in listener.incoming().flatten() {
            let Ok((call::Call::Adopt(_), _)) = framing::recv_call(&conn) else {
                continue;
            };
            let adopted = reply::Reply::Adopt(AdoptReply {
                pid: 1,
                scratch_dir: String::new(),
                exit_code: None,
            });
            if let Ok(lease) = conn.try_clone()
                && leases.send(lease).is_ok()
            {
                let _ = framing::send_reply(&conn, adopted, &[]);
            }
        }
    });
    Ok(kept)
}

/// A worker that starts with max-jobs 1 and finds two builds running
/// adopts both, and both run on. Each holds a slot: were one adopted
/// without, the end of the other would leave the worker's one slot free
/// for a second build beside it.
#[test]
fn builds_adopted_beyond_max_jobs_each_hold_a_slot() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sockets = vec![dir.path().join("1.sock"), dir.path().join("2.sock")];
    let ctx = WorkerCtx::for_test(dir.path(), 1, sockets.clone())?;
    // Dropped after `_running`: the builds end first, so their
    // supervisors, which the runtime waits for, return.
    let rt = Runtime::new()?;
    let _running = [
        running_build(dir.path(), &sockets[0], "b1")?,
        running_build(dir.path(), &sockets[1], "b2")?,
    ];
    rt.block_on(adopt_builds(&ctx));
    let adopted = ctx.resumable.lock().unwrap().len();
    let held = *ctx.held.lock().unwrap();
    assert_eq!((adopted, held), (2, 2), "builds adopted, slots they hold");
    Ok(())
}
