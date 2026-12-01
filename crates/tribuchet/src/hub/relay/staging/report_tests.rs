//! A staging whose worker has not said the build started says where it
//! stands once per REPORT, on run_job's tick, and no more once it has.

use std::panic::catch_unwind;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use tokio::time::{advance, timeout};

use super::report::{REPORT, Ticker, worker_agents};
use super::tests::test_job;
use super::*;
use crate::hub::relay::run_job;
use crate::hub::testlog;
use crate::proto::{Started, worker_message};

const LINE: &str = "worker has not said the build started";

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
/// three Needs queued, one being served, four served, five chunks; its
/// worker, and what was served so far: six chunks cached, seven
/// repacked, eight and nine bytes plain and on the wire, ten µs.
#[tokio::test(start_paused = true)]
async fn a_report_says_where_the_staging_stands() {
    testlog::capture();
    let state = HubState::for_test(Duration::from_secs(1));
    let job = test_job();
    let mut sess = WorkerSession::new();
    sess.worker = "w1".into();
    let mut s = Staging::new(&state, &job, &sess);
    let sums = [
        &s.served.cached,
        &s.served.repacked,
        &s.served.plain_bytes,
        &s.served.wire_bytes,
        &s.served.serve_us,
    ];
    for (sum, n) in sums.into_iter().zip(6..) {
        sum.store(n, Relaxed);
    }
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
        r#"worker="w1""#,
        "computing=2",
        "queued=3",
        "serving=true",
        "needs=4",
        "chunks=5",
        "cached=6",
        "repacked=7",
        "plain_bytes=8",
        "wire_bytes=9",
        "serve_us=10",
    ] {
        assert!(line.contains(field), "{field} in {line}");
    }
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

/// A worker of no slot reaches no agent, whatever it declared free; one
/// of four slots none of which is free has none free; while its slots or
/// its free ones are not known, nor is what it has.
#[test]
fn a_report_says_what_the_worker_has_in_build_agents() {
    for (slots, idle, agents) in [
        (Some(0), Some(3), "none_reachable"),
        (Some(0), None, "none_reachable"),
        (Some(4), Some(0), "none_free"),
        (Some(4), Some(1), "some_free"),
        (None, Some(1), "unknown"),
        (Some(4), None, "unknown"),
    ] {
        assert_eq!(worker_agents(slots, idle), agents, "{slots:?} {idle:?}");
    }
}

/// A staging whose session the hub no longer has names no slot.
#[tokio::test(start_paused = true)]
async fn a_report_of_a_session_gone_knows_no_slot() {
    testlog::capture();
    let state = HubState::for_test(Duration::from_secs(1));
    let job = test_job();
    let sess = WorkerSession::new();
    let mut s = Staging::new(&state, &job, &sess);
    advance(REPORT).await;
    s.report_if_due();
    let line = testlog::line(LINE);
    for field in ["slots=None", r#"worker_agents="unknown""#] {
        assert!(line.contains(field), "{field} in {line}");
    }
}
