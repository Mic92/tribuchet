//! Which assignment a cancelled build's kept result and a cancel not
//! yet acted on belong to.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::mpsc;

use super::{ResumableBuild, WorkerCtx};
use crate::proto::BuildAssignment;
use crate::worker::resume::{FinishedBuild, Usage};

/// The dedupe key of the one build the worker holds.
const KEY: &str = "k";

/// An assignment of the held build under the build id `id`.
fn assignment(id: &str) -> BuildAssignment {
    BuildAssignment {
        build_id: id.into(),
        dedupe_key: KEY.into(),
        ..Default::default()
    }
}

/// A worker holding the build assigned as "first", with its build dir.
/// With `cancelled` the run has ended, with the error the supervising
/// loop gives a run the hub cancelled.
fn holding(state: &Path, cancelled: bool) -> (Arc<WorkerCtx>, PathBuf) {
    let ctx = WorkerCtx::for_test(state, 1, vec![]);
    let dir = state.join("builds/first");
    fs::create_dir_all(&dir).unwrap();
    let finished = cancelled.then(|| {
        ctx.cancelled.lock().unwrap().insert(KEY.into());
        FinishedBuild {
            exit_code: 1,
            usage: Usage::default(),
            error: ctx.abort_reason(KEY, &dir.join("build.log"), None).unwrap(),
            outputs: vec![],
            extras: vec![],
            dir: dir.clone(),
            finished_at: Instant::now(),
        }
    });
    ResumableBuild::insert(&ctx, KEY.into(), "first".into(), dir.clone(), finished);
    (ctx, dir)
}

/// A kept result that says the hub cancelled the build is not handed
/// to another job: the build and its dir go, and that job's assignment
/// starts the build anew.
#[test]
fn another_job_does_not_adopt_a_cancelled_result() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, dir) = holding(state.path(), true);
    let (tx, _rx) = mpsc::channel(1);
    assert!(
        !ctx.adopt_assignment(&assignment("second"), &tx),
        "another job was handed the cancelled result"
    );
    assert!(
        ctx.resumable.lock().unwrap().is_empty(),
        "the build is kept"
    );
    assert!(!dir.exists(), "the build dir is kept");
}

/// The job the cancel was for is still answered with it: sent again
/// after its session ended, it has no client left to build for.
#[test]
fn the_cancelled_job_adopts_its_own_result() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, dir) = holding(state.path(), true);
    let (tx, _rx) = mpsc::channel(1);
    assert!(
        ctx.adopt_assignment(&assignment("first"), &tx),
        "the cancelled job was not handed its result"
    );
    assert!(dir.exists(), "the build dir is gone");
}

/// A kept result that is not a cancel's is every job's, as before:
/// another job's assignment adopts it and its build dir stays.
#[test]
fn another_job_adopts_a_result_that_is_not_a_cancel() {
    for (exit_code, error) in [(0, ""), (1, "build timed out")] {
        let state = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
        let dir = state.path().join("builds/first");
        fs::create_dir_all(&dir).unwrap();
        let finished = FinishedBuild {
            exit_code,
            usage: Usage::default(),
            error: error.into(),
            outputs: vec![],
            extras: vec![],
            dir: dir.clone(),
            finished_at: Instant::now(),
        };
        ResumableBuild::insert(
            &ctx,
            KEY.into(),
            "first".into(),
            dir.clone(),
            Some(finished),
        );
        let (tx, _rx) = mpsc::channel(1);
        assert!(
            ctx.adopt_assignment(&assignment("second"), &tx),
            "another job was not handed a result that is no cancel: exit code {exit_code}"
        );
        assert!(dir.exists(), "the build dir is gone");
    }
}

/// A cancel the supervising loop has not acted on ends when another
/// assignment adopts the running build: the run is no longer killed.
#[test]
fn adopting_a_running_build_ends_a_cancel_not_yet_acted_on() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, dir) = holding(state.path(), false);
    ctx.cancelled.lock().unwrap().insert(KEY.into());
    let (tx, _rx) = mpsc::channel(1);
    assert!(ctx.adopt_assignment(&assignment("second"), &tx));
    assert!(
        ctx.abort_reason(KEY, &dir.join("build.log"), None)
            .is_none(),
        "the adopted run is still to be killed for the earlier cancel"
    );
}
