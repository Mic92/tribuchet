//! The hub's ack of a delivered result.

use super::*;

/// A finished result under "k" was adopted last for build "second".
/// The ack of "first", an earlier build of the key, leaves it for
/// "second"; the ack of "second" drops it.
#[test]
fn an_ack_acts_only_for_the_latest_adoption_of_its_key() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
    let dir = state.path().join("k");
    let fin = FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir: dir.clone(),
        finished_at: Instant::now(),
    };
    ResumableBuild::insert(&ctx, "k".into(), "second".into(), dir, Some(fin));
    ack_delivery(&ctx, "k", "first");
    assert!(ctx.resumable.lock().unwrap().contains_key("k"), "dropped");
    ack_delivery(&ctx, "k", "second");
    assert!(ctx.resumable.lock().unwrap().is_empty(), "still held");
}
