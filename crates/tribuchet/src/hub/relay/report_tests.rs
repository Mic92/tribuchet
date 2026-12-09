//! run_job sums a build's Needs once it starts, naming its run.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use super::{Inbox, WorkerSession, run_job};
use crate::chunkio;
use crate::hub::losses::Dispatch;
use crate::hub::state::{HubState, Job, Replay};
use crate::hub::testlog;
use crate::proto::worker_message::Msg;
use crate::proto::{BuildRequest, Resumed, RunId, Started};

/// A build its worker started, or resumed, sums its Needs once, then,
/// naming its run; the staging's end adds no line. The resumed line names
/// the run the worker holds.
#[tokio::test(start_paused = true)]
async fn run_job_sums_a_started_builds_needs_once() {
    let (build_id, run) = (String::from("j"), Some(RunId { epoch: 0, seq: 7 }));
    let started = Started {
        build_id: build_id.clone(),
        run,
    };
    let resumed = Resumed {
        build_id,
        run,
        finished: false,
    };
    for (word, then) in [
        ("started", Msg::Started(started)),
        ("resumed", Msg::Resumed(resumed)),
    ] {
        testlog::capture();
        let state = HubState::for_test(Duration::ZERO);
        let job = Job {
            id: "j".into(),
            key: "k".into(),
            req: BuildRequest::default(),
            tmp_dir_pack: Arc::new(Vec::new()),
            features: vec![],
            replay: Arc::new(Replay::default()),
            listing: Mutex::default(),
            attempts: 0,
            transport_losses: 0,
            queued_at: Instant::now(),
            loss: None,
        };
        let (out_tx, _out_rx) = mpsc::channel(8);
        let (in_tx, ctl) = mpsc::unbounded_channel();
        in_tx.send(then).unwrap();
        drop(in_tx);
        let in_rx = Inbox {
            ctl,
            bulk: mpsc::channel(1).1,
        };
        let sess = Arc::new(WorkerSession::new(chunkio::Bulk(mpsc::channel(1).0)));
        let mut dispatch = Dispatch::default();
        let ran = run_job(&state, &job, (&out_tx, "w", 1), in_rx, sess, &mut dispatch);
        let ended = tokio::time::timeout(Duration::from_secs(60), ran).await;
        assert!(
            ended.is_ok(),
            "{word}: run_job did not end as its worker hung up"
        );
        assert_eq!(testlog::count("needs served"), 1, "{word}");
        let line = testlog::line("needs served");
        assert!(line.contains(r#"run="0.7""#), "{word}: {line}");
        if word == "resumed" {
            let resumed = testlog::line("worker resumed an in-flight build");
            assert!(resumed.contains(r#"held="0.7""#), "held: {resumed}");
        }
    }
}
