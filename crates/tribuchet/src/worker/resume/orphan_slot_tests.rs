//! The cleanup of an orphaned agent build holds a slot while it runs.

use std::sync::mpsc;
use std::thread;

use sandbox_proto::agent::{StatusReply, call, reply};
use sandbox_proto::framing;
use tokio::runtime::Runtime;

use super::sweep_orphaned_agent_builds;
use crate::errors::Result;
use crate::sockpath;
use crate::worker::WorkerCtx;

/// A worker with max-jobs 1 and two agents runs one build; the sweep
/// finds an orphaned build on the other agent and starts its cleanup,
/// which takes that agent. The cleanup holds a slot of its own, free
/// or not: here none is free, so two slots are held while the cleanup
/// runs, one past max-jobs.
#[test]
fn an_orphans_cleanup_holds_a_slot_when_none_is_free() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sockets = vec![dir.path().join("1.sock"), dir.path().join("2.sock")];
    let listener = sockpath::bind(&sockets[1])?;
    // The stand-in agent owns a build nobody recorded. It answers
    // Status and keeps the cleanup's first call unanswered until `end`
    // is dropped; then it is gone, so the cleanup's calls fail and its
    // task, which the runtime waits for, returns.
    let (end, ended) = mpsc::channel::<()>();
    thread::spawn(move || {
        for conn in listener.incoming().flatten() {
            if let Ok((call::Call::Status(_), _)) = framing::recv_call(&conn) {
                let current = Some("orphan".to_string());
                let status = reply::Reply::Status(StatusReply { current });
                let _ = framing::send_reply(&conn, status, &[]);
                continue;
            }
            let _ = ended.recv();
            break;
        }
    });
    let ctx = WorkerCtx::for_test(dir.path(), 1, sockets.clone())?;
    let _lease = ctx.agents.lease().expect("a free slot");
    let rt = Runtime::new()?;
    {
        let _rt = rt.enter();
        sweep_orphaned_agent_builds(&ctx, vec![sockets[1].clone()]);
    }
    let held = ctx.agents.room().leases;
    drop(end);
    assert_eq!(held, 2, "slots held by a build and an orphan's cleanup");
    Ok(())
}
