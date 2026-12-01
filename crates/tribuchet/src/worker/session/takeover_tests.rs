//! A finished build's result when another assignment adopts the build
//! while the result is being delivered.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use tokio::runtime::Builder;
use tokio::sync::mpsc;
use tokio::task::spawn_blocking;

use super::{
    ResumableBuild, WorkerCtx, ack_delivery, handle_assignment, record_finished, try_deliver,
};
use crate::proto::{BuildAssignment, WorkerMessage, worker_message};
use crate::worker::resume::{FinishedBuild, Usage};

/// The dedupe key of the one build the worker holds.
const KEY: &str = "k";
const NONE: [&str; 0] = [];

/// An assignment of the held build under the build id `id`.
fn assignment(id: &str) -> BuildAssignment {
    BuildAssignment {
        build_id: id.into(),
        dedupe_key: KEY.into(),
        ..Default::default()
    }
}

/// A session's channel with no room left; `sent` makes room.
fn full_channel() -> (mpsc::Sender<WorkerMessage>, mpsc::Receiver<WorkerMessage>) {
    let (tx, rx) = mpsc::channel(2);
    for _ in 0..2 {
        tx.try_send(WorkerMessage::default()).unwrap();
    }
    (tx, rx)
}

/// A build's result in `dir`, ended with `exit_code`.
fn ended(dir: &Path, exit_code: i32) -> FinishedBuild {
    FinishedBuild {
        exit_code,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir: dir.into(),
        finished_at: Instant::now(),
    }
}

/// The worker holds a run of the key, finished in `dir` with
/// `exit_code`, in place of any before.
fn finished_run(ctx: &Arc<WorkerCtx>, dir: &Path, exit_code: i32) {
    let fin = Some(ended(dir, exit_code));
    ResumableBuild::insert(ctx, KEY.into(), String::new(), dir.into(), fin);
}

/// The held build adopted by the assignment `id` of the session `tx`:
/// that adoption's number.
fn adopt(ctx: &Arc<WorkerCtx>, id: &str, tx: &mpsc::Sender<WorkerMessage>) -> u64 {
    ctx.adopt_assignment(&assignment(id), tx).expect("not held")
}

/// As handle_assignment after Resumed: adoption `n`'s assignment asks
/// for the result.
fn ask(ctx: &Arc<WorkerCtx>, n: u64) {
    try_deliver(ctx, KEY, Some(n));
}

/// The number of the held build's latest adoption.
fn latest(ctx: &Arc<WorkerCtx>) -> u64 {
    ctx.resumable.lock().unwrap()[KEY].adoption
}

/// A worker that holds the finished build, adopted by the assignment
/// "first" of the session `first_tx`.
fn holding(dir: &Path, first_tx: &mpsc::Sender<WorkerMessage>) -> Arc<WorkerCtx> {
    let ctx = WorkerCtx::for_test(dir, 1, vec![]);
    finished_run(&ctx, dir, 0);
    adopt(&ctx, "first", first_tx);
    ctx
}

/// Begin a delivery of the held result on a thread, the latest
/// adoption's assignment asking. When this returns the delivery has
/// read which assignment it delivers to; it ends once that session's
/// channel has room.
fn begin_delivery(ctx: &Arc<WorkerCtx>) -> thread::JoinHandle<()> {
    let (deliverer, n) = (ctx.clone(), latest(ctx));
    let delivery = thread::spawn(move || ask(&deliverer, n));
    let begun = Instant::now();
    while !ctx.resumable.lock().unwrap()[KEY].delivering {
        assert!(
            begun.elapsed() < Duration::from_mins(1),
            "no delivery began"
        );
        thread::yield_now();
    }
    delivery
}

/// What a session was sent since the last call, each message as its
/// kind and build id; taking them makes room in the channel.
fn sent(rx: &mut mpsc::Receiver<WorkerMessage>) -> Vec<String> {
    let mut all = Vec::new();
    while let Ok(m) = rx.try_recv() {
        all.push(match m.msg {
            Some(worker_message::Msg::Resumed(r)) => format!("resumed {}", r.build_id),
            Some(worker_message::Msg::Result(r)) => format!("result {}", r.build_id),
            _ => "filler".into(),
        });
    }
    all
}

/// Make room in the first session's channel and wait for the delivery
/// that it held to end; what that session was sent.
fn release(
    rx: &mut mpsc::Receiver<WorkerMessage>,
    delivery: thread::JoinHandle<()>,
) -> Vec<String> {
    let mut all = sent(rx);
    delivery.join().unwrap();
    all.extend(sent(rx));
    all
}

/// A second assignment adopts the build while its result is on the way
/// to the first one's session: it is sent Resumed, then the result
/// under its own build id.
#[test]
fn an_assignment_that_adopts_during_a_delivery_is_sent_the_result() {
    let dir = tempfile::tempdir().unwrap();
    let (first_tx, mut first_rx) = full_channel();
    let ctx = holding(dir.path(), &first_tx);
    let delivery = begin_delivery(&ctx);
    let (second_tx, mut second_rx) = mpsc::channel(8);
    // With one blocking thread the pool runs its tasks in spawn order.
    let rt = Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    rt.block_on(async {
        let (wake, _wake_rx) = mpsc::unbounded_channel();
        let mut active = HashMap::new();
        let second = assignment("second");
        let staged = handle_assignment(second, &mut active, &wake, &second_tx, &ctx).await;
        assert!(matches!(staged, Ok(None)), "the held build was staged");
        // The assignment's own attempt to deliver has ended before this.
        spawn_blocking(|| ()).await.unwrap();
    });
    // The second assignment's log tailer; the held delivery has not taken it.
    let stopped = {
        let map = ctx.resumable.lock().unwrap();
        map[KEY].log_tail.as_ref().unwrap().done.clone()
    };
    let first = release(&mut first_rx, delivery);
    assert_eq!(first, ["filler", "filler", "result first"]);
    assert_eq!(sent(&mut second_rx), ["resumed second", "result second"]);
    assert!(stopped.load(Ordering::Relaxed));
}

/// The result is already on the way to the assignment that asks for
/// it (the build finished after that assignment adopted it): it is
/// sent once.
#[test]
fn a_delivery_to_the_asking_assignment_is_not_repeated() {
    let dir = tempfile::tempdir().unwrap();
    let (first_tx, mut first_rx) = full_channel();
    let ctx = holding(dir.path(), &first_tx);
    let delivery = begin_delivery(&ctx);
    ask(&ctx, latest(&ctx));
    let first = release(&mut first_rx, delivery);
    assert_eq!(first, ["filler", "filler", "result first"]);
}

/// The hub requeues the job and assigns it again under the same build
/// id, on a new session, while the result is on the way to the session
/// before: the new session is sent the result as that delivery ends.
#[test]
fn a_same_id_takeover_during_a_delivery_is_sent_the_result() {
    let dir = tempfile::tempdir().unwrap();
    let (first_tx, mut first_rx) = full_channel();
    let ctx = holding(dir.path(), &first_tx);
    let delivery = begin_delivery(&ctx);
    let (again_tx, mut again_rx) = mpsc::channel(8);
    ask(&ctx, adopt(&ctx, "first", &again_tx));
    let first = release(&mut first_rx, delivery);
    assert_eq!(first, ["filler", "filler", "result first"]);
    assert_eq!(sent(&mut again_rx), ["result first"], "not sent again");
}

/// Two assignments adopt the build during one delivery and only the
/// earlier has asked for the result when that delivery ends: the later
/// one is sent nothing before it asks, and then the result once.
#[test]
fn an_assignment_is_not_sent_the_result_before_it_asks() {
    let dir = tempfile::tempdir().unwrap();
    let (first_tx, mut first_rx) = full_channel();
    let ctx = holding(dir.path(), &first_tx);
    let delivery = begin_delivery(&ctx);
    let (second_tx, mut second_rx) = mpsc::channel(8);
    ask(&ctx, adopt(&ctx, "second", &second_tx));
    let (third_tx, mut third_rx) = mpsc::channel(8);
    let third = adopt(&ctx, "third", &third_tx);
    let first = release(&mut first_rx, delivery);
    assert_eq!(first, ["filler", "filler", "result first"]);
    assert_eq!(sent(&mut second_rx), NONE);
    assert_eq!(sent(&mut third_rx), NONE);
    ask(&ctx, third);
    assert_eq!(sent(&mut third_rx), ["result third"]);
}

/// What a session was sent since the last call, the results alone, each
/// with its exit code.
fn results(rx: &mut mpsc::Receiver<WorkerMessage>) -> Vec<String> {
    let mut all = Vec::new();
    while let Ok(m) = rx.try_recv() {
        if let Some(worker_message::Msg::Result(r)) = m.msg {
            all.push(format!("result {} exit {}", r.build_id, r.exit_code));
        }
    }
    all
}

/// The hub acknowledges the build while a delivery of its result is
/// held; a new run of the key ends with another result, and an
/// assignment adopts it during that run's own delivery and asks. The
/// earlier delivery ends first: it sends that assignment nothing, and
/// the new run's delivery sends it the new run's result.
#[test]
fn a_delivery_serves_no_request_of_a_new_run_of_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let (first_tx, mut first_rx) = full_channel();
    let ctx = holding(dir.path(), &first_tx);
    let earlier = begin_delivery(&ctx);
    ack_delivery(&ctx, KEY, "first");
    let run = tempfile::tempdir().unwrap();
    let new = run.path();
    finished_run(&ctx, new, 7);
    let (second_tx, mut second_rx) = full_channel();
    adopt(&ctx, "second", &second_tx);
    let later = begin_delivery(&ctx);
    let (third_tx, mut third_rx) = mpsc::channel(8);
    ask(&ctx, adopt(&ctx, "third", &third_tx));
    let first = release(&mut first_rx, earlier);
    let from_earlier = results(&mut third_rx);
    let second = release(&mut second_rx, later);
    let from_later = results(&mut third_rx);
    assert_eq!(first, ["filler", "filler", "result first"]);
    assert_eq!(second, ["filler", "filler", "result second"]);
    assert_eq!(from_earlier, NONE);
    assert_eq!(from_later, ["result third exit 7"]);
}

/// The round for the assignment that asked keeps the delivery's claim
/// on the build.
#[test]
fn the_round_for_the_asking_assignment_keeps_the_claim() {
    let dir = tempfile::tempdir().unwrap();
    let (first_tx, mut first_rx) = full_channel();
    let ctx = holding(dir.path(), &first_tx);
    let delivery = begin_delivery(&ctx);
    let (second_tx, mut second_rx) = full_channel();
    ask(&ctx, adopt(&ctx, "second", &second_tx));
    let mut first = sent(&mut first_rx);
    // The round has begun once it has taken the asker's log tailer; it
    // then waits for room in the second session's channel.
    let freed = Instant::now();
    while ctx.resumable.lock().unwrap()[KEY].log_tail.is_some() {
        assert!(freed.elapsed() < Duration::from_mins(1), "no round began");
        thread::yield_now();
    }
    let claimed = ctx.resumable.lock().unwrap()[KEY].delivering;
    let second = release(&mut second_rx, delivery);
    first.extend(sent(&mut first_rx));
    assert!(claimed, "the round gave up the delivery's claim");
    assert_eq!(first, ["filler", "filler", "result first"]);
    assert_eq!(second, ["filler", "filler", "result second"]);
}

/// The hub acknowledges the build while a delivery of its result is
/// held, and a new run of the key ends, its own delivery held too. The
/// earlier delivery ends: the new run's stays marked as running, so no
/// second one starts beside it.
#[test]
fn a_delivery_leaves_a_new_runs_entry_alone() {
    let dir = tempfile::tempdir().unwrap();
    let (first_tx, mut first_rx) = full_channel();
    let ctx = holding(dir.path(), &first_tx);
    let earlier = begin_delivery(&ctx);
    ack_delivery(&ctx, KEY, "first");
    let run = tempfile::tempdir().unwrap();
    let new = run.path();
    finished_run(&ctx, new, 0);
    let (second_tx, mut second_rx) = full_channel();
    adopt(&ctx, "second", &second_tx);
    let later = begin_delivery(&ctx);
    release(&mut first_rx, earlier);
    let marked = ctx.resumable.lock().unwrap()[KEY].delivering;
    release(&mut second_rx, later);
    assert!(marked, "the delivery before unmarked the new run's");
}

/// A running build is adopted and ends before the assignment asks (as
/// handle_assignment does once Resumed is sent): the result waits for
/// the ask, and is sent once then.
#[test]
fn a_run_that_ends_before_its_assignment_asks_waits_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]);
    ResumableBuild::insert(&ctx, KEY.into(), String::new(), dir.path().into(), None);
    let (tx, mut rx) = mpsc::channel(8);
    let n = adopt(&ctx, "new", &tx);
    record_finished(&ctx, KEY, ended(dir.path(), 0));
    assert_eq!(sent(&mut rx), NONE, "sent before it asked");
    ask(&ctx, n);
    assert_eq!(sent(&mut rx), ["result new"], "sent after it asked");
}

/// An assignment that asks twice is sent the result once.
#[test]
fn an_assignment_that_asks_twice_is_sent_the_result_once() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    let ctx = holding(dir.path(), &tx);
    ask(&ctx, latest(&ctx));
    ask(&ctx, latest(&ctx));
    assert_eq!(sent(&mut rx), ["result first"], "sent twice");
}

/// An assignment asks late, after the hub acknowledged the build and a
/// new run of its key was adopted by another: that one is sent nothing
/// before it asks itself. Adoption numbers are unique in the worker.
#[test]
fn a_late_ask_for_a_replaced_entry_sends_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (first_tx, _first_rx) = mpsc::channel(8);
    let ctx = holding(dir.path(), &first_tx);
    let first = latest(&ctx);
    ack_delivery(&ctx, KEY, "first");
    let run = tempfile::tempdir().unwrap();
    let new = run.path();
    finished_run(&ctx, new, 0);
    let (second_tx, mut second_rx) = mpsc::channel(8);
    let second = adopt(&ctx, "second", &second_tx);
    ask(&ctx, first);
    assert_eq!(sent(&mut second_rx), NONE, "sent before it asked");
    ask(&ctx, second);
    assert_eq!(sent(&mut second_rx), ["result second"]);
}

/// The run ends and its result goes to the session that launched it;
/// the hub then assigns it again on another session, which is sent the
/// result once it asks, whatever number its adoption got.
#[test]
fn a_result_sent_at_its_end_goes_to_a_later_adoption_too() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]);
    ResumableBuild::insert(&ctx, KEY.into(), "launch".into(), dir.path().into(), None);
    let (tx, mut rx) = mpsc::channel(8);
    ctx.resumable.lock().unwrap().get_mut(KEY).unwrap().out_tx = Some(tx);
    record_finished(&ctx, KEY, ended(dir.path(), 0));
    assert_eq!(sent(&mut rx), ["result launch"]);
    let (again_tx, mut again_rx) = mpsc::channel(8);
    ask(&ctx, adopt(&ctx, "again", &again_tx));
    assert_eq!(sent(&mut again_rx), ["result again"], "not sent");
}
