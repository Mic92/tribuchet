//! A build not started says where its staging stands once per REPORT, on
//! run_job's tick, and no more once its worker says it started.

use std::panic::catch_unwind;
use std::time::Duration;

use tokio::time::{advance, timeout};

use super::report::{REPORT, Ticker};
use super::tests::test_job;
use super::*;
use crate::hub::relay::run_job;
use crate::hub::testlog;
use crate::proto::{Started, worker_message};

const LINE: &str = "build not started";

/// run_job a second past a REPORT, its worker saying the build started
/// first if `started`, then nothing; run_job is still running then.
async fn a_second_past_a_report(started: bool) {
    let state = HubState::for_test(Duration::from_secs(1));
    let job = test_job();
    // An attach client listens: the build is not abandoned.
    let _client = job.replay.subscribe().await;
    let (in_tx, in_rx) = mpsc::channel(1);
    if started {
        let s = Started {
            build_id: job.id.clone(),
        };
        in_tx.send(worker_message::Msg::Started(s)).await.unwrap();
    }
    let (out_tx, _out_rx) = mpsc::channel(8);
    let sess = Arc::new(WorkerSession::new());
    let mut dispatched = false;
    let run = run_job(&state, &job, &out_tx, in_rx, sess, &mut dispatched);
    let ended = timeout(REPORT + Duration::from_secs(1), run).await;
    assert!(ended.is_err(), "run_job ended");
}

/// A build its worker never says it started is reported at REPORT, with
/// the seconds since its staging began and where the staging stands.
#[tokio::test(start_paused = true)]
async fn a_build_not_started_is_reported_after_report() {
    testlog::capture();
    a_second_past_a_report(false).await;
    let line = testlog::line(LINE);
    let id = test_job().id;
    for field in [
        id.as_str(),
        "staging_s=600",
        "computing=0",
        "queued=0",
        "serving=false",
        "needs_received=0",
        "needs=0",
        "chunks=0",
    ] {
        assert!(line.contains(field), "{field} in {line}");
    }
}

/// A build its worker said it started is not reported.
#[tokio::test(start_paused = true)]
async fn a_started_build_is_not_reported() {
    testlog::capture();
    a_second_past_a_report(true).await;
    testlog::line("needs served");
    let reported = catch_unwind(|| testlog::line(LINE));
    assert!(reported.is_err(), "a started build was reported");
}

/// The line carries the staging's own counts: two recipes computing,
/// three Needs queued, one being served, four served, five chunks.
#[tokio::test(start_paused = true)]
async fn a_report_says_where_the_staging_stands() {
    testlog::capture();
    let state = HubState::for_test(Duration::from_secs(1));
    let job = test_job();
    let sess = WorkerSession::new();
    let mut s = Staging::new(&state, &job, &sess);
    for _ in 0..2 {
        s.tasks.push(Box::pin(pending::<Result<(Info, Recipe)>>()));
    }
    for _ in 0..3 {
        s.queued.push_back(HashSet::new());
    }
    s.serving = Some(Box::pin(pending::<Result<usize>>()));
    s.needs = 4;
    s.chunks = 5;
    advance(REPORT).await;
    s.report_if_due();
    let line = testlog::line(LINE);
    for field in [
        "computing=2",
        "queued=3",
        "serving=true",
        "needs=4",
        "chunks=5",
    ] {
        assert!(line.contains(field), "{field} in {line}");
    }
}

/// The line counts the Needs the worker sent, apart from those served:
/// one received, none served.
#[tokio::test(start_paused = true)]
async fn a_report_counts_the_needs_received() {
    testlog::capture();
    let state = HubState::for_test(Duration::from_secs(1));
    let job = test_job();
    let sess = WorkerSession::new();
    let mut s = Staging::new(&state, &job, &sess);
    let (out_tx, _out_rx) = mpsc::channel(8);
    let need = Need {
        build_id: job.id.clone(),
        paths: vec![],
        hashes: vec![],
    };
    s.handle_need(need, &out_tx).await.unwrap();
    advance(REPORT).await;
    s.report_if_due();
    let line = testlog::line(LINE);
    assert!(line.contains(" needs_received=1 needs=0 "), "{line}");
}

/// Nothing a second short of a REPORT, the seconds since it began once it
/// is up, and nothing again a second short of the next.
#[tokio::test(start_paused = true)]
async fn a_ticker_is_due_once_per_report() {
    let mut t = Ticker::new();
    let second = Duration::from_secs(1);
    for k in 1..=2 {
        advance(REPORT.saturating_sub(second)).await;
        assert_eq!(t.due(), None, "report {k}");
        advance(second).await;
        assert_eq!((t.due(), t.due()), (Some(k * REPORT.as_secs()), None));
    }
}
