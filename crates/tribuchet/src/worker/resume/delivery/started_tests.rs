//! The worker tells the hub that a run starts.

use super::*;

use crate::proto::BuildAssignment;

fn is_started(m: Option<&WorkerMessage>) -> bool {
    matches!(
        m.and_then(|m| m.msg.as_ref()),
        Some(worker_message::Msg::Started(s)) if s.build_id == "b1"
    )
}

/// A build that is run says `Started`. Its one agent does not answer and
/// it is cancelled, so the run fails at once, and nothing else is sent
/// here.
#[test]
fn a_run_says_started() {
    let dir = tempfile::tempdir().unwrap();
    let down = dir.path().join("down.sock");
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![down]).unwrap();
    let assignment = BuildAssignment {
        build_id: "b1".into(),
        dedupe_key: "k".into(),
        ..Default::default()
    };
    ctx.cancelled.lock().unwrap().insert("k".into());
    let mut lease = ctx.agents.lease().expect("a free slot");
    let (wake, _woken) = mpsc::unbounded_channel();
    let build = ActiveBuild::new(assignment, ctx, wake).unwrap();
    let (out_tx, mut out_rx) = mpsc::channel(1);
    execute_to_finished(&build, &mut lease, &out_tx, None);
    let first = out_rx.try_recv().ok();
    assert!(is_started(first.as_ref()), "{first:?}");
}

/// The message is out when the run begins.
#[test]
fn started_is_sent_before_the_run() {
    let (out_tx, mut out_rx) = mpsc::channel(1);
    let seen = start_run("b1", &out_tx, || out_rx.try_recv().ok());
    assert!(is_started(seen.as_ref()), "{seen:?}");
}

/// A session that is gone misses the message, and the run happens.
#[test]
fn the_run_happens_when_the_session_is_gone() {
    let (out_tx, out_rx) = mpsc::channel(1);
    drop(out_rx);
    assert!(start_run("b1", &out_tx, || true));
}
