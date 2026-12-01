//! What the hub's acknowledgement of a delivered result leaves on
//! disk, and when.

use std::sync::mpsc::{Sender, channel};

use tokio::runtime::{Builder, Runtime};
use tokio::task::spawn_blocking;

use super::*;

/// A runtime with one blocking thread, for `hold`.
fn one_blocking_thread() -> Runtime {
    Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap()
}

/// Keeps the runtime's one blocking thread busy: whatever is queued
/// for it from now on, a removal too, waits until `let_go`.
fn hold() -> Sender<()> {
    let (held, busy) = channel();
    spawn_blocking(move || busy.recv());
    held
}

/// Returns once everything queued for the blocking thread has run.
async fn let_go(held: Sender<()>) {
    drop(held);
    spawn_blocking(|| ()).await.unwrap();
}

/// A finished build of key "k" whose files sit under a dir named
/// `id_len` digits long, as a build id names it.
fn finished(ctx: &Arc<WorkerCtx>, id_len: usize) -> PathBuf {
    let dir = ctx.state_dir.join("builds").join("0".repeat(id_len));
    fs::create_dir_all(dir.join("out")).unwrap();
    let fin = FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir: dir.clone(),
        finished_at: Instant::now(),
    };
    ResumableBuild::insert(ctx, "k".into(), String::new(), dir.clone(), Some(fin));
    dir
}

/// How many dirs the builds directory of `ctx` holds.
fn trees(ctx: &WorkerCtx) -> usize {
    fs::read_dir(ctx.state_dir.join("builds")).unwrap().count()
}

/// When an ack returns, its key and the id's path are free; the files
/// are removed afterwards, off the thread that handled the ack.
#[test]
fn an_ack_frees_the_ids_path_and_removes_the_files_later() {
    one_blocking_thread().block_on(async {
        let state = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
        let dir = finished(&ctx, 32);

        let held = hold();
        ack_delivery(&ctx, "k", "");
        assert!(!dir.exists(), "the id's path is still taken");
        assert!(!ctx.resumable.lock().unwrap().contains_key("k"));
        assert_eq!(trees(&ctx), 1, "the ack removed the files itself");
        let_go(held).await;
        assert_eq!(trees(&ctx), 0, "the acked files were not removed");
    });
}

/// A dir that cannot be moved is removed before the ack returns, as
/// every dir was before: here the name it would move to is longer than
/// a file name may be.
#[test]
fn a_dir_that_cannot_be_moved_is_removed_at_once() {
    one_blocking_thread().block_on(async {
        let state = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
        finished(&ctx, 250);

        let _held = hold();
        ack_delivery(&ctx, "k", "");
        assert_eq!(trees(&ctx), 0, "a dir that could not be moved was left");
    });
}

/// An ack while a delivery or a chunk request reads the result keeps its
/// key and files; the reaper ends them once nothing reads them.
#[test]
fn an_ack_while_the_result_is_read_keeps_it() {
    one_blocking_thread().block_on(async {
        let state = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
        let dir = finished(&ctx, 32);
        let held = |ctx: &WorkerCtx| ctx.resumable.lock().unwrap().contains_key("k");
        let delivering = |on| {
            let mut map = ctx.resumable.lock().unwrap();
            map.get_mut("k").unwrap().delivering = on;
        };

        delivering(true);
        ack_delivery(&ctx, "k", "");
        assert!(held(&ctx), "a delivery's result went");
        delivering(false);
        // What a chunk request holds while it reads (serve_chunks).
        let read = ctx.resumable.lock().unwrap()["k"].finished.clone();
        ack_delivery(&ctx, "k", "");
        assert!(held(&ctx), "a chunk request's result went");
        assert!(dir.exists(), "its files went");
        drop(read);
        ack_delivery(&ctx, "k", "");
        assert!(!held(&ctx), "a result nothing reads was kept");
    });
}
