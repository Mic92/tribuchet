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

use super::{ResumableBuild, WorkerCtx, ack_delivery, handle_assignment, try_deliver};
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

/// A worker that holds the finished build, adopted by the assignment
/// "first" of the session `first_tx`.
fn holding(dir: &Path, first_tx: &mpsc::Sender<WorkerMessage>) -> Arc<WorkerCtx> {
    let ctx = WorkerCtx::for_test(dir, 1, vec![]);
    let finished = FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir: dir.into(),
        finished_at: Instant::now(),
    };
    ResumableBuild::insert(&ctx, KEY.into(), String::new(), dir.into(), Some(finished));
    assert!(ctx.adopt_assignment(&assignment("first"), first_tx));
    ctx
}

/// Begin a delivery of the held result on a thread. When this returns
/// the delivery has read which assignment it delivers to; it ends once
/// that session's channel has room.
fn begin_delivery(ctx: &Arc<WorkerCtx>) -> thread::JoinHandle<()> {
    let deliverer = ctx.clone();
    let delivery = thread::spawn(move || try_deliver(&deliverer, KEY));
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
    try_deliver(&ctx, KEY);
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
    assert!(ctx.adopt_assignment(&assignment("first"), &again_tx));
    try_deliver(&ctx, KEY);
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
    assert!(ctx.adopt_assignment(&assignment("second"), &second_tx));
    try_deliver(&ctx, KEY);
    let (third_tx, mut third_rx) = mpsc::channel(8);
    assert!(ctx.adopt_assignment(&assignment("third"), &third_tx));
    let first = release(&mut first_rx, delivery);
    assert_eq!(first, ["filler", "filler", "result first"]);
    assert_eq!(sent(&mut second_rx), NONE);
    assert_eq!(sent(&mut third_rx), NONE);
    try_deliver(&ctx, KEY);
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
    let finished = FinishedBuild {
        exit_code: 7,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir: new.into(),
        finished_at: Instant::now(),
    };
    ResumableBuild::insert(&ctx, KEY.into(), String::new(), new.into(), Some(finished));
    let (second_tx, mut second_rx) = full_channel();
    assert!(ctx.adopt_assignment(&assignment("second"), &second_tx));
    let later = begin_delivery(&ctx);
    let (third_tx, mut third_rx) = mpsc::channel(8);
    assert!(ctx.adopt_assignment(&assignment("third"), &third_tx));
    try_deliver(&ctx, KEY);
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
    assert!(ctx.adopt_assignment(&assignment("second"), &second_tx));
    try_deliver(&ctx, KEY);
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
