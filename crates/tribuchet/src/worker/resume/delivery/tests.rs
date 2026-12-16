use std::io::Read;
use std::sync::mpsc;
use std::thread;

use super::*;

/// A successful result of a run in `dir`.
fn finished(dir: PathBuf) -> FinishedBuild {
    FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir,
        finished_at: Instant::now(),
    }
}

/// Recording a result holds the registry across no file write, so no
/// assignment, cancel or heartbeat waits on a disk. Here the result's
/// state.json.tmp is a fifo nobody drains, so the write blocks; the
/// registry is free meanwhile and has the result only afterwards.
#[test]
fn recording_a_result_holds_the_registry_across_no_write() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]);
    let build = dir.path().join("builds/k");
    fs::create_dir_all(&build).unwrap();
    let tmp = build.join("state.json.tmp");
    nix::unistd::mkfifo(&tmp, nix::sys::stat::Mode::S_IRWXU).unwrap();
    ResumableBuild::insert(&ctx, "k".into(), "b".into(), build.clone(), None);
    // More than a pipe holds: the write cannot end before the drain.
    let mut fin = finished(build);
    fin.error = "x".repeat(4 << 20);
    let (opened, events) = mpsc::channel();
    let (recorder_ctx, done) = (ctx.clone(), opened.clone());
    let recorder = thread::spawn(move || {
        record_finished(&recorder_ctx, "k", fin);
        let _ = done.send(None);
    });
    // Opens once the recorder has opened the fifo to write.
    thread::spawn(move || opened.send(Some(fs::File::open(tmp))));
    let Some(fifo) = events.recv_timeout(Duration::from_secs(10)).unwrap() else {
        panic!("the result was recorded without being written");
    };
    let free = ctx.resumable.try_lock().is_ok();
    let unset = matches!(ctx.resumable.try_lock(), Ok(m) if m["k"].finished.is_none());
    let mut json = Vec::new();
    fifo.unwrap().read_to_end(&mut json).unwrap();
    assert!(free, "the registry was held across the result's write");
    assert!(unset, "the result was set before it was written");
    // The recorder's event: it returned. Bounded as the wait above.
    let _ = events.recv_timeout(Duration::from_secs(10)).unwrap();
    recorder.join().unwrap();
    let state: BuildState = serde_json::from_slice(&json).unwrap();
    assert!(
        matches!(state, BuildState::Finished { build_id, .. } if build_id == "b"),
        "the written state names another build"
    );
    let map = ctx.resumable.lock().unwrap();
    assert!(map["k"].finished.is_some(), "the result is not recorded");
}

/// A result of a build the registry does not hold is not written.
#[test]
fn a_result_of_no_held_build_is_not_written() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]);
    let (fin, recorder_ctx) = (finished(dir.path().to_path_buf()), ctx.clone());
    let (done, returned) = mpsc::channel();
    // On a thread of its own: a recorder that blocks fails the test.
    thread::spawn(move || {
        record_finished(&recorder_ctx, "k", fin);
        let _ = done.send(());
    });
    returned.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(!dir.path().join("state.json").exists(), "written");
    assert!(ctx.resumable.lock().unwrap().is_empty(), "recorded");
}
