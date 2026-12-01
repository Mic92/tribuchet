//! A build that waits for a build agent says so in its client's log.

use std::iter;
use std::path::Path;
use std::sync::{self, Arc};
use std::thread;
use std::time::Duration;

use tokio::sync::mpsc;

use super::{ActiveBuild, WorkerCtx};
use crate::errors::Result;
use crate::proto::{BuildAssignment, WorkerMessage, worker_message};
use crate::worker::resume::ResumableBuild;

const KEY: &str = "test-key";
const ID: &str = "0123456789abcdef0123456789abcde1";
const LATER_ID: &str = "0123456789abcdef0123456789abcde2";
const WAIT_NOTE: &str =
    "tribuchet: no build agent on the worker is free or reachable; waiting for one\n";

/// A staged build in its worker's registry for the session behind
/// `out_tx`, as it is when its start begins.
fn launched(
    dir: &Path,
    out_tx: &mpsc::Sender<WorkerMessage>,
) -> Result<(Arc<WorkerCtx>, ActiveBuild)> {
    let ctx = WorkerCtx::for_test(dir, 1, vec![])?;
    let (wake, _) = mpsc::unbounded_channel();
    let a = BuildAssignment {
        build_id: ID.into(),
        dedupe_key: KEY.into(),
        ..BuildAssignment::default()
    };
    let build = ActiveBuild::new(a, ctx.clone(), wake)?;
    ResumableBuild::insert(&ctx, KEY.into(), ID.into(), build.dir.clone(), None);
    let mut map = ctx.resumable.lock().unwrap();
    map.get_mut(KEY).expect("just inserted").out_tx = Some(out_tx.clone());
    drop(map);
    Ok((ctx, build))
}

/// Every message queued for a session so far: log chunks, each as
/// (build id, text).
fn logged(rx: &mut mpsc::Receiver<WorkerMessage>) -> Vec<(String, String)> {
    iter::from_fn(|| rx.try_recv().ok())
        .map(|m| match m.msg {
            Some(worker_message::Msg::Log(l)) => {
                (l.build_id, String::from_utf8_lossy(&l.data).into_owned())
            }
            other => panic!("not a log chunk: {other:?}"),
        })
        .collect()
}

/// The session the registry holds the build for is told, under the
/// build id it knows: an assignment that took the build over before
/// its wait began replaced both.
#[test]
fn the_session_holding_the_build_is_told_under_its_build_id() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (tx, _rx) = mpsc::channel(4);
    let (ctx, build) = launched(dir.path(), &tx)?;
    let (later_tx, mut later_rx) = mpsc::channel(4);
    let mut map = ctx.resumable.lock().unwrap();
    let e = map.get_mut(KEY).expect("launched");
    e.build_id = LATER_ID.into();
    e.out_tx = Some(later_tx);
    drop(map);
    build.tell_waiting();
    let told = [(LATER_ID.to_owned(), WAIT_NOTE.to_owned())];
    assert_eq!(logged(&mut later_rx), told);
    Ok(())
}

/// A session whose queue is full is not waited for: the note is
/// dropped and the call returns. A form that waits for room stands
/// here with the registry locked; the 30 s end that form alone.
#[test]
fn a_full_session_is_not_waited_for() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (tx, _rx) = mpsc::channel(1);
    let (_ctx, build) = launched(dir.path(), &tx)?;
    tx.try_send(WorkerMessage::default()).expect("one place");
    let (done, finished) = sync::mpsc::channel();
    thread::spawn(move || {
        build.tell_waiting();
        let _ = done.send(());
    });
    assert!(
        finished.recv_timeout(Duration::from_secs(30)).is_ok(),
        "tell_waiting still waits for room in a full session after 30 s"
    );
    Ok(())
}
