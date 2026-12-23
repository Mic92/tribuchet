use std::path::Path;

use super::*;

const HASH: Hash = [7; 32];

/// Hold a finished result of build "b" under the key "k". Its one
/// output names one chunk, the first byte of the file `frames` in its
/// build dir, which is returned. That file does not exist yet.
fn hold_result(ctx: &Arc<WorkerCtx>, state: &Path) -> PathBuf {
    let dir = state.join("builds/k");
    fs::create_dir_all(&dir).unwrap();
    let chunk = OutChunk {
        hash: HASH,
        size: 1,
        off: 0,
        len: 1,
    };
    let output = PackedOutput {
        scratch: "/nix/store/out".into(),
        frames_file: dir.join("frames"),
        chunks: vec![chunk],
        references: vec![],
    };
    let fin = FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![output],
        extras: vec![],
        dir: dir.clone(),
        finished_at: Instant::now(),
    };
    ResumableBuild::insert(ctx, "k".into(), "b".into(), dir.clone(), Some(fin));
    dir
}

/// The worker's first answer to a Need of build "b" for `hashes`, or
/// None if it sends none.
async fn answer(ctx: &Arc<WorkerCtx>, hashes: &[u8]) -> Option<worker_message::Msg> {
    let (tx, mut rx) = mpsc::channel(8);
    // Control and bulk on one channel: the test reads both in order.
    serve_chunks(ctx, "b".into(), hashes, (tx.clone(), tx));
    rx.recv().await?.msg
}

fn gone() -> worker_message::Msg {
    let build_id = "b".to_owned();
    worker_message::Msg::ResultGone(ResultGone {
        build_id,
        run: None,
    })
}

/// A Need for a build the worker has no result of is answered: the
/// hub would otherwise wait for chunks that never come.
#[tokio::test]
async fn a_need_for_a_result_the_worker_lacks_is_answered_result_gone() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]).unwrap();
    assert_eq!(answer(&ctx, &HASH).await, Some(gone()));
}

/// A result whose frames file does not open cannot be served. The
/// answer is ResultGone, not a failed build, and by then the result
/// and its build dir are gone, so no later assignment adopts it.
#[tokio::test]
async fn a_result_that_cannot_be_served_is_dropped_and_answered_result_gone() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]).unwrap();
    let dir = hold_result(&ctx, state.path());
    assert_eq!(answer(&ctx, &HASH).await, Some(gone()));
    assert!(ctx.resumable.lock().unwrap().is_empty(), "still held");
    assert!(!dir.exists(), "its build dir is left");
}

/// ResultGone names the run of the result it drops: the hub tells by
/// it which run ended.
#[tokio::test]
async fn result_gone_names_the_run_it_held() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]).unwrap();
    hold_result(&ctx, state.path());
    let run = Some(RunId { epoch: 1, seq: 2 });
    ctx.resumable.lock().unwrap().get_mut("k").unwrap().run = run;
    let build_id = "b".to_owned();
    let gone = worker_message::Msg::ResultGone(ResultGone { build_id, run });
    assert_eq!(answer(&ctx, &HASH).await, Some(gone));
}

/// A result whose chunks could not be sent because the session closed
/// can still be served: it stays for the next session.
#[test]
fn a_result_stays_when_its_session_closed() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]).unwrap();
    let dir = hold_result(&ctx, state.path());
    fs::write(dir.join("frames"), [0]).unwrap();
    let fin = ctx.resumable.lock().unwrap()["k"].finished.clone().unwrap();
    let (tx, rx) = mpsc::channel(8);
    drop(rx);
    let held = Some(("k".into(), fin, None));
    answer_need(&ctx, held, "b".into(), &HASH, (&tx, &tx));
    assert!(ctx.resumable.lock().unwrap().contains_key("k"), "dropped");
    assert!(dir.exists(), "its build dir is gone");
}

/// Forgetting a result leaves another one recorded under its key
/// since.
#[test]
fn forgetting_a_result_leaves_a_later_one_of_its_key() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]).unwrap();
    let dir = hold_result(&ctx, state.path());
    let earlier = ctx.resumable.lock().unwrap().remove("k").unwrap();
    hold_result(&ctx, state.path());
    forget(&ctx, "k", &earlier.finished.unwrap());
    assert!(ctx.resumable.lock().unwrap().contains_key("k"), "dropped");
    assert!(dir.exists(), "its build dir is gone");
}

/// A request for a hash outside the result's recipes says nothing
/// against the result: it stays, and the answer is the failed build it
/// was before.
#[tokio::test]
async fn a_request_at_fault_leaves_the_result() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]).unwrap();
    let dir = hold_result(&ctx, state.path());
    fs::write(dir.join("frames"), [0]).unwrap();
    let sent = answer(&ctx, &[8; 32]).await;
    assert!(ctx.resumable.lock().unwrap().contains_key("k"), "dropped");
    let failed = matches!(&sent, Some(worker_message::Msg::Result(r)) if r.exit_code == 1);
    assert!(failed, "{sent:?}");
}

/// So is a result whose frames file opens and is too short: there the
/// read of the chunk fails, not the open.
#[tokio::test]
async fn a_result_whose_frames_are_short_is_dropped_and_answered_result_gone() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]).unwrap();
    let dir = hold_result(&ctx, state.path());
    fs::write(dir.join("frames"), []).unwrap();
    assert_eq!(answer(&ctx, &HASH).await, Some(gone()));
    assert!(ctx.resumable.lock().unwrap().is_empty(), "still held");
    assert!(!dir.exists(), "its build dir is left");
}

/// A Need the worker can serve is answered with the chunk and the end
/// of the chunks, and nothing after. Under a build id that a later
/// assignment of the key replaced it is answered ResultGone, and the
/// result stays for that assignment.
#[tokio::test]
async fn a_result_is_served_under_its_latest_build_id_alone() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]).unwrap();
    let dir = hold_result(&ctx, state.path());
    fs::write(dir.join("frames"), [0]).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    serve_chunks(&ctx, "b".into(), &HASH, (tx.clone(), tx));
    let mut eofs = Vec::new();
    while let Some(m) = rx.recv().await {
        eofs.push(match m.msg {
            Some(worker_message::Msg::Chunk(c)) => Some(c.eof),
            _ => None,
        });
    }
    assert_eq!(eofs, [Some(false), Some(true)]);
    ctx.resumable.lock().unwrap().get_mut("k").unwrap().build_id = "later".into();
    assert_eq!(answer(&ctx, &HASH).await, Some(gone()));
    assert!(ctx.resumable.lock().unwrap().contains_key("k"), "dropped");
}
