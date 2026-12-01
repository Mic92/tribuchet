//! Whose build dir a run of a build id works in.

use tokio::sync::mpsc;

use super::ActiveBuild;
use crate::proto::BuildAssignment;
use crate::worker::{WorkerCtx, remove_build_dir};

/// The hub requeues a job under its build id, so the id can be
/// assigned again while the reaper still removes the dir of its
/// earlier, undelivered run. The new run keeps its tree.
#[test]
fn removing_an_earlier_run_leaves_the_next_run_of_the_id_its_tree() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
    let assignment = BuildAssignment {
        build_id: "0123456789abcdef0123456789abcdef".into(),
        ..Default::default()
    };
    let (wake, _woken) = mpsc::unbounded_channel();

    let earlier = ActiveBuild::new(assignment.clone(), ctx.clone(), wake.clone());
    let earlier = earlier.unwrap().dir;
    let run = ActiveBuild::new(assignment, ctx, wake).unwrap();
    remove_build_dir(&earlier);

    let tree = run.dir.join("top/build");
    assert!(
        tree.is_dir(),
        "the earlier run's removal took the next run's tree"
    );
}
