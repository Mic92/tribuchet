//! A launched build that waits for a build agent, as the session runs it:
//! what its client is told, and when.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use super::launch_build;
use crate::errors::Result;
use crate::proto::{BuildAssignment, WorkerMessage, worker_message};
use crate::worker::WorkerCtx;
use crate::worker::build::ActiveBuild;
use crate::worker::resume::ResumableBuild;

const KEY: &str = "test-key";

/// A launched build. Dropping it cancels the build, also when a test
/// fails: the runtime's end waits for the build's thread.
struct Launched(Arc<WorkerCtx>);

impl Launched {
    /// As the hub's cancel comes (handle_cancel): flagged, then a wake.
    fn cancel(&self) {
        self.0.cancelled.lock().unwrap().insert(KEY.into());
        self.0.agents.wake();
    }
}

impl Drop for Launched {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// A build of a worker whose one build agent does not answer, from a hub
/// that knows the worker as "w-from-hub", launched for the session behind
/// `out_tx`.
fn launch(dir: &Path, out_tx: &mpsc::Sender<WorkerMessage>) -> Result<Launched> {
    let ctx = WorkerCtx::for_test(dir, 1, vec![dir.join("down.sock")])?;
    let a = BuildAssignment {
        build_id: "0123456789abcdef0123456789abcdef".into(),
        dedupe_key: KEY.into(),
        worker_name: "w-from-hub".into(),
        system: "x86_64-linux".into(),
        builder: "/nix/store/00000000000000000000000000000000-bash/bin/bash".into(),
        outputs: [(
            "out".to_string(),
            "/nix/store/00000000000000000000000000000000-out".to_string(),
        )]
        .into(),
        tmp_dir_in_sandbox: "/build".into(),
        store_dir: "/nix/store".into(),
        ..BuildAssignment::default()
    };
    let (wake, _) = mpsc::unbounded_channel();
    let build = ActiveBuild::new(a, ctx.clone(), wake)?;
    let lease = ctx.agents.lease().expect("a free slot");
    launch_build(&ctx, build, lease, out_tx, Some(Duration::from_secs(3600)));
    Ok(Launched(ctx))
}

/// `what` within a minute: a cancel wakes the build's start at once, so
/// only a broken form reaches the bound.
async fn bounded<T>(what: &str, f: impl Future<Output = T>) -> T {
    let bound = Duration::from_secs(60);
    tokio::time::timeout(bound, f)
        .await
        .unwrap_or_else(|_| panic!("{what}: not within {bound:?}"))
}

/// Lets the session's tasks run until the build's registry entry is as
/// `now` says: the build runs on a blocking thread.
async fn until(ctx: &WorkerCtx, now: impl Fn(&ResumableBuild) -> bool) {
    while !ctx.resumable.lock().unwrap().get(KEY).is_some_and(&now) {
        tokio::task::yield_now().await;
    }
}

/// The note names the worker as the hub named it in the assignment the
/// session launched. It comes right after the run's Started: nothing
/// else is sent before the build starts, and the build waits until it is
/// cancelled.
#[tokio::test]
async fn a_launched_build_names_the_worker_from_its_assignment() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (tx, mut rx) = mpsc::channel(4);
    let _build = launch(dir.path(), &tx)?;
    let started = bounded("the Started", rx.recv()).await.and_then(|m| m.msg);
    let is_started = matches!(started, Some(worker_message::Msg::Started(_)));
    assert!(is_started, "expected Started first, got {started:?}");
    let first = bounded("the first message", rx.recv()).await;
    let first = first.and_then(|m| m.msg);
    let Some(worker_message::Msg::Log(l)) = &first else {
        panic!("expected the note after Started, got {first:?}");
    };
    let named = String::from_utf8_lossy(&l.data);
    assert!(named.contains("on worker w-from-hub "), "{named}");
    Ok(())
}

/// A wait that ended tells nobody: a session full while the build waits,
/// which then is cancelled, gets its result once it has room, and no
/// note before it. The result waits for room after the note does. The
/// run's Started takes the session's last place.
#[tokio::test]
async fn a_wait_that_ended_tells_nobody() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (tx, mut rx) = mpsc::channel(2);
    tx.try_send(WorkerMessage::default()).expect("one place");
    let build = launch(dir.path(), &tx)?;
    bounded("the wait", until(&build.0, |e| e.waiting_for_agent)).await;
    // The note's task, spawned with the wait, waits for room first.
    tokio::task::yield_now().await;
    build.cancel();
    bounded("the end", until(&build.0, |e| e.finished.is_some())).await;
    let queued = bounded("the queued message", rx.recv()).await;
    assert_eq!(queued, Some(WorkerMessage::default()));
    let started = bounded("the Started", rx.recv()).await.and_then(|m| m.msg);
    let is_started = matches!(started, Some(worker_message::Msg::Started(_)));
    assert!(is_started, "expected Started, got {started:?}");
    let next = bounded("the result", rx.recv()).await.and_then(|m| m.msg);
    assert!(
        matches!(next, Some(worker_message::Msg::Result(_))),
        "the wait ended, yet came: {next:?}"
    );
    Ok(())
}
