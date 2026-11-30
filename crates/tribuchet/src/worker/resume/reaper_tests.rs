//! The reaper of undelivered results.

use std::io;
use std::mem;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use tokio::runtime;
use tracing::dispatcher::{self, Dispatch};

use super::*;

/// The reaper removes an expired result's files on a blocking thread,
/// not on a runtime worker. The dir here never existed, so the removal
/// fails and warns, from the thread that tried it.
#[test]
fn the_reaper_removes_files_off_the_runtime() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
    let dir = state.path().join("gone");
    let six_minutes_ago = Instant::now().checked_sub(Duration::from_mins(6));
    let fin = FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir: dir.clone(),
        finished_at: six_minutes_ago.unwrap(),
    };
    ResumableBuild::insert(&ctx, "k".into(), String::new(), dir, Some(fin));
    let (tx, rx) = mpsc::channel();
    // Each log line reports the thread that wrote it.
    let log = tracing_subscriber::fmt().with_writer(move || {
        tx.send(thread::current().id()).unwrap();
        io::sink()
    });
    let log = Dispatch::new(log.finish());
    let on_blocking = log.clone();
    let rt = runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .on_thread_start(move || mem::forget(dispatcher::set_default(&on_blocking)))
        .build()
        .unwrap();
    let _here = dispatcher::set_default(&log);
    rt.block_on(async {
        spawn_resumable_reaper(ctx);
        // The paused clock runs to the reaper's first pass and past it.
        tokio::time::sleep(Duration::from_mins(2)).await;
    });
    // The bound ends a reaper that logs nothing; none is expected.
    let by = rx.recv_timeout(Duration::from_mins(1));
    let by = by.expect("the reaper removed nothing");
    assert_ne!(by, thread::current().id(), "on the runtime's thread");
}
