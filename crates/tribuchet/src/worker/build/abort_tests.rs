//! Where a build aborted while staging leaves its tree, and when the
//! tree is removed.

use std::fs;
use std::sync::Arc;
use std::sync::mpsc::{Sender, channel};

use futures_util::FutureExt as _;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::mpsc;
use tokio::task::{spawn_blocking, yield_now};

use super::ActiveBuild;
use crate::proto::BuildAssignment;
use crate::worker::WorkerCtx;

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

/// A build staging under `ctx`, its id `id_len` digits long.
fn staging(ctx: &Arc<WorkerCtx>, id_len: usize) -> ActiveBuild {
    let a = BuildAssignment {
        build_id: "0".repeat(id_len),
        ..Default::default()
    };
    let (wake, _) = mpsc::unbounded_channel();
    ActiveBuild::new(a, ctx.clone(), wake).unwrap()
}

/// How many trees the builds directory of `ctx` holds.
fn trees(ctx: &WorkerCtx) -> usize {
    let builds = ctx.state_dir.join("builds");
    fs::read_dir(builds).unwrap().count()
}

/// A blocking thread removes an aborted build's tree after `abort` has
/// returned, and under a name of its own: the id's path is free at
/// once, and a build given the id meanwhile keeps its tree.
#[test]
fn an_aborted_tree_is_removed_later_under_its_own_name() {
    one_blocking_thread().block_on(async {
        let state = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);

        let held = hold();
        let aborted = staging(&ctx, 32).abort().now_or_never();
        assert!(aborted.is_some(), "abort waited for the removal");
        // A removal spawned as a task of the runtime would run here.
        yield_now().await;
        assert_eq!(trees(&ctx), 1, "abort removed the tree itself");
        let second = staging(&ctx, 32);
        let staged = second.dir.join("top/build");
        let_go(held).await;
        assert!(staged.exists(), "the removal took the next build's tree");
        assert_eq!(trees(&ctx), 1, "the aborted tree was not removed");

        // Two aborts of the id while neither tree is removed yet.
        let held = hold();
        second.abort().await;
        staging(&ctx, 32).abort().await;
        assert_eq!(trees(&ctx), 2, "two aborted trees got one name");
        let_go(held).await;
        assert_eq!(trees(&ctx), 0, "an aborted tree was not removed");
    });
}

/// A tree that cannot be moved aside is removed before `abort`
/// returns, as every tree was before: here the name it would move to
/// is longer than a file name may be.
#[test]
fn a_tree_that_cannot_be_moved_is_removed_at_once() {
    one_blocking_thread().block_on(async {
        let state = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);

        let _held = hold();
        let aborted = staging(&ctx, 250).abort().now_or_never();
        assert!(aborted.is_some(), "abort waited for the removal");
        assert_eq!(trees(&ctx), 0, "a tree that could not be moved was left");
    });
}
