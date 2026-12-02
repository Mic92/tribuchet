//! What a build's run tells the shadow (hub/shadow/hooks.rs), driven
//! through run_job: the core holds and answers the build as the hub does.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tonic::Status;

use super::{CANCEL_GRACE, Inbox, WorkerSession, run_job};
use crate::chunkio;
use crate::hub::losses::Dispatch;
use crate::hub::shadow::{Client, Sys};
use crate::hub::state::{HubState, Job, Replay};
use crate::hub::testlog;
use crate::proto::worker_message::Msg;
use crate::proto::{
    BuildRequest, BuildResult, ChunkFrame, HeldRun, HubMessage, Need, Register, Resumed, RunId,
    Started, SystemCaps, hub_message,
};

const SYS: Sys = ("x86_64-linux", &[]);

/// A dedupe key the core maps to 0.
fn key() -> String {
    "0".repeat(64)
}

/// The hub's state, whose shadow knows worker "w" holding `held`, a job
/// of `key()`, and a client of its build in the core.
fn hub(held: Vec<HeldRun>) -> (HubState, Job, Client) {
    let state = HubState::for_test(Duration::ZERO);
    let caps = vec![SystemCaps {
        system: SYS.0.into(),
        features: vec![],
    }];
    let client = state.shadow.submit(&key(), SYS, false);
    state.shadow.register(&Register {
        worker_name: "w".into(),
        caps,
        held,
        ..Register::default()
    });
    let job = Job {
        id: "j".into(),
        key: key(),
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
    (state, job, client)
}

/// Run `job` on worker "w" in session 1: once its assignment names its
/// run, the worker says `said(run)`, waits for `then`, and hangs up, which
/// ends run_job, whatever it returns.
async fn run(
    state: &HubState,
    job: &Job,
    said: impl FnOnce(RunId) -> Vec<Msg>,
    then: impl Future<Output = ()>,
) {
    let (out_tx, mut out_rx) = mpsc::channel::<Result<HubMessage, Status>>(8);
    let (in_tx, ctl) = mpsc::unbounded_channel();
    let in_rx = Inbox {
        ctl,
        bulk: mpsc::channel(1).1,
    };
    let sess = Arc::new(WorkerSession::new(chunkio::Bulk(mpsc::channel(1).0)));
    let mut dispatch = Dispatch::default();
    let worker = async move {
        let run = loop {
            let next = tokio::time::timeout(Duration::from_secs(10), out_rx.recv());
            let m = next.await.expect("no assignment in 10 s").expect("hung up");
            let m = m.unwrap();
            if let Some(hub_message::Msg::Assignment(a)) = m.msg {
                break a.run.expect("an assignment names its run");
            }
        };
        for m in said(run) {
            in_tx.send(m).unwrap();
        }
        then.await;
        out_rx
    };
    let to = (&out_tx, "w", 1);
    _ = tokio::join!(run_job(state, job, to, in_rx, sess, &mut dispatch), worker);
}

fn started(run: &RunId) -> Msg {
    let (build_id, run) = ("j".into(), Some(*run));
    Msg::Started(Started { build_id, run })
}

/// A run's result answers its build in the core as in the hub: a failure
/// at once, a success once its outputs are in.
#[tokio::test]
async fn a_runs_outcome_answers_its_build_in_the_core_as_in_the_hub() {
    for exit_code in [0, 1] {
        testlog::capture();
        let (state, job, _client) = hub(vec![]);
        let _reads = job.replay.subscribe_as(false).await;
        let said = |run: RunId| {
            let result = BuildResult {
                build_id: "j".into(),
                exit_code,
                run: Some(run),
                ..BuildResult::default()
            };
            let eof = ChunkFrame {
                eof: true,
                ..ChunkFrame::default()
            };
            vec![started(&run), Msg::Result(result), Msg::Chunk(eof)]
        };
        run(&state, &job, said, async {}).await;
        let end = (
            testlog::count("shadow divergence"),
            state.shadow.isolated(&key()),
        );
        assert_eq!(end, (0, None), "exit code {exit_code}");
    }
}

/// The worker's first word of its run, its start or its first Need, is
/// where the core places the run: from then on it answers the build.
#[tokio::test]
async fn a_runs_first_word_places_it_in_the_core() {
    let need: fn(&RunId) -> Msg = |_| {
        let build_id = "j".into();
        Msg::Need(Need {
            build_id,
            ..Need::default()
        })
    };
    let start: fn(&RunId) -> Msg = started;
    for (word, first) in [("started", start), ("need", need)] {
        let (state, job, _client) = hub(vec![]);
        run(&state, &job, |run| vec![first(&run)], async {}).await;
        assert_eq!(state.shadow.live(&key()), Some(true), "{word}");
    }
}

/// A run the hub cancels, its build's last attach client gone, is the
/// core's Abort: the build waits with no run.
#[tokio::test(start_paused = true)]
async fn a_run_cancelled_clientless_is_aborted_in_the_core() {
    let (state, job, _client) = hub(vec![]);
    let grace = tokio::time::sleep(CANCEL_GRACE + Duration::from_secs(5));
    run(&state, &job, |run| vec![started(&run)], grace).await;
    assert_eq!(state.shadow.live(&key()), Some(false));
}

/// A run the worker resumed and then no longer lists ended with no known
/// cause after it started: the core runs its key alone.
#[tokio::test(start_paused = true)]
async fn a_resumed_run_the_worker_no_longer_lists_isolates_its_key() {
    let held = RunId { epoch: 9, seq: 9 };
    let h = HeldRun {
        run: Some(held),
        dedupe_key: key(),
        started: true,
        ..HeldRun::default()
    };
    let (state, job, _client) = hub(vec![h]);
    let _reads = job.replay.subscribe_as(false).await;
    let resumed = Msg::Resumed(Resumed {
        build_id: "j".into(),
        finished: false,
        run: Some(held),
    });
    let unlisted = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        state.beat(1, HashSet::new());
        tokio::time::sleep(Duration::from_secs(5)).await;
    };
    run(&state, &job, |_| vec![resumed], unlisted).await;
    assert_eq!(state.shadow.isolated(&key()), Some(true));
}

/// A producer's run whose listener reached no attach (its handoff
/// expired) is the core's Abort: the build waits with no run.
#[tokio::test]
async fn a_run_whose_handoff_expired_is_aborted_in_the_core() {
    let (state, job, _client) = hub(vec![]);
    let _reads = job.replay.subscribe_as(false).await;
    let said = |run: RunId| {
        let result = BuildResult {
            build_id: "j".into(),
            run: Some(run),
            handoff_expired: true,
            ..BuildResult::default()
        };
        vec![started(&run), Msg::Result(result)]
    };
    run(&state, &job, said, async {}).await;
    assert_eq!(state.shadow.live(&key()), Some(false));
}
