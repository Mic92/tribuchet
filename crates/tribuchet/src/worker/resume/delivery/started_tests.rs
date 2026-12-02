//! The worker tells the hub that a run starts.

use super::*;

use crate::proto::BuildAssignment;

fn is_started(m: Option<&WorkerMessage>) -> bool {
    matches!(
        m.and_then(|m| m.msg.as_ref()),
        Some(worker_message::Msg::Started(s)) if s.build_id == "b1"
    )
}

/// A build that is run says `Started`. There is no agent to lease and
/// the build is cancelled, so the run fails at once, and nothing else
/// is sent here.
#[test]
fn a_run_says_started() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    ctx.cancelled.lock().unwrap().insert(String::new());
    let assignment = BuildAssignment {
        build_id: "b1".into(),
        ..Default::default()
    };
    let (wake, _woken) = mpsc::unbounded_channel();
    let build = ActiveBuild::new(assignment, ctx, wake).unwrap();
    let (out_tx, mut out_rx) = mpsc::channel(1);
    execute_to_finished(&build, &out_tx, None);
    let first = out_rx.try_recv().ok();
    assert!(is_started(first.as_ref()), "{first:?}");
}

/// The message is out when the run begins.
#[test]
fn started_is_sent_before_the_run() {
    let (out_tx, mut out_rx) = mpsc::channel(1);
    let seen = start_run(("b1", None), &out_tx, || out_rx.try_recv().ok());
    assert!(is_started(seen.as_ref()), "{seen:?}");
}

/// A session that is gone misses the message, and the run happens.
#[test]
fn the_run_happens_when_the_session_is_gone() {
    let (out_tx, out_rx) = mpsc::channel(1);
    drop(out_rx);
    assert!(start_run(("b1", None), &out_tx, || true));
}

/// A run's Started and its result name the run the hub numbered.
#[test]
fn a_run_and_its_result_name_their_run() {
    let run = Some(RunId { epoch: 5, seq: 6 });
    let (out_tx, mut out_rx) = mpsc::channel(2);
    start_run(("b1", run), &out_tx, || ());
    let fin = FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir: PathBuf::new(),
        finished_at: Instant::now(),
        handoff_expired: false,
    };
    deliver(&fin, ("b1", run), &out_tx).unwrap();
    let named = |m: Option<WorkerMessage>| match m.and_then(|m| m.msg) {
        Some(worker_message::Msg::Started(s)) => s.run,
        Some(worker_message::Msg::Result(r)) => r.run,
        _ => None,
    };
    assert_eq!(named(out_rx.try_recv().ok()), run, "the run Started names");
    assert_eq!(
        named(out_rx.try_recv().ok()),
        run,
        "the run the result names"
    );
}

/// A build assigned again by key is adopted, saying whether its run has
/// finished; one not held is not.
#[test]
fn an_adoption_says_whether_the_run_finished() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    let (out_tx, _out_rx) = mpsc::channel(8);
    let a = BuildAssignment {
        build_id: "b2".into(),
        dedupe_key: "k".into(),
        ..Default::default()
    };
    assert_eq!(ctx.adopt_assignment(&a, &out_tx), None);
    let fin = FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir: dir.path().into(),
        finished_at: Instant::now(),
        handoff_expired: false,
    };
    for finished in [None, Some(fin)] {
        let done = finished.is_some();
        ResumableBuild::insert(&ctx, "k".into(), "b1".into(), dir.path().into(), finished);
        assert_eq!(ctx.adopt_assignment(&a, &out_tx), Some(done));
    }
    // Gone from the registry, the log tailer stops.
    ctx.resumable.lock().unwrap().clear();
}
