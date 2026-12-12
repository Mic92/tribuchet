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

/// A result whose state.json the reaper cannot remove keeps its key and
/// dir: the hub, told the key is gone, may run the build again under the
/// same id, which a restarted worker would take for this result. Here
/// that state.json is a dir with a file in it, which no unlink removes;
/// a result beside it with a plain state.json is dropped.
#[test]
fn a_reaped_result_whose_state_stays_keeps_its_key() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
    let six_minutes_ago = Instant::now().checked_sub(Duration::from_mins(6));
    for (key, file) in [("stays", "state.json/x"), ("goes", "state.json")] {
        let dir = state.path().join(key);
        let file = dir.join(file);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(&file, "{}").unwrap();
        let fin = FinishedBuild {
            exit_code: 0,
            usage: Usage::default(),
            error: String::new(),
            outputs: vec![],
            extras: vec![],
            dir: dir.clone(),
            finished_at: six_minutes_ago.unwrap(),
        };
        ResumableBuild::insert(&ctx, key.into(), String::new(), dir, Some(fin));
    }
    let rt = runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .max_blocking_threads(1)
        .build()
        .unwrap();
    rt.block_on(async {
        spawn_resumable_reaper(ctx.clone());
        // The paused clock runs to the reaper's first pass, not its second.
        tokio::time::sleep(Duration::from_secs(90)).await;
        // One blocking thread runs its tasks in spawn order: the pass's
        // removals have ended once this has.
        tokio::task::spawn_blocking(|| ()).await.unwrap();
    });
    let held = |key: &str| ctx.resumable.lock().unwrap().contains_key(key);
    assert!(!held("goes"), "the reaper dropped nothing");
    assert!(held("stays"), "its key went");
    let kept = state.path().join("stays/state.json/x");
    assert!(kept.exists(), "its dir went");
}
