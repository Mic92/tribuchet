//! A dispatched build whose attach clients are all gone.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::timeout;
use tonic::Status;

use super::relay::{WorkerSession, run_job};
use super::state::{HubState, Job, Replay, WorkerCaps};
use super::worker_loop;
use crate::proto::{
    BuildRequest, CancelBuild, Heartbeat, HubMessage, Register, RequestJob, SystemCaps,
    WorkerMessage, hub_message, worker_message,
};

fn job(replay: Arc<Replay>) -> Job {
    Job {
        id: "j1".into(),
        key: "k1".into(),
        req: BuildRequest::default(),
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        replay,
        listing: Mutex::default(),
        attempts: 0,
        queued_at: Instant::now(),
    }
}

/// Run `job` on worker session 0, of one slot, listed as its
/// supervision lists it; what the hub sends the worker.
fn run_listed(job: Job) -> Sent {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: Instant::now(),
        systems: HashMap::from([(String::new(), HashSet::new())]),
        max_jobs: 1,
    };
    state.worker_caps.lock().unwrap().insert(0, caps);
    let (out_tx, out_rx) = mpsc::channel(64);
    let (in_tx, in_rx) = mpsc::channel(1);
    tokio::spawn(async move {
        // Held open: the worker's session lives for the whole test.
        let _in_tx = in_tx;
        let _listed = state.list_dispatch(&job, 0, false);
        let sess = Arc::new(WorkerSession::new());
        let _ = run_job(&state, &job, &out_tx, in_rx, sess, &mut false).await;
    });
    out_rx
}

/// One build is dispatched to a worker that says nothing, and its only
/// client has gone, on a hub where no other build waits for a slot: it
/// is kept for a client that may come back, however late. The minute of
/// the paused clock ends the wait, and no real time passes.
#[tokio::test(start_paused = true)]
async fn a_build_whose_clients_left_is_kept_while_no_build_waits() {
    let replay = Arc::new(Replay::default());
    drop(replay.subscribe().await);
    let mut out_rx = run_listed(job(replay));
    let first_cancel = async {
        loop {
            match out_rx.recv().await {
                Some(Ok(HubMessage {
                    msg: Some(hub_message::Msg::Cancel(c)),
                })) => return Some(c),
                Some(_) => {}
                None => return None,
            }
        }
    };
    let cancel = timeout(Duration::from_mins(1), first_cancel).await;
    assert!(
        cancel.is_err(),
        "no build waits for a slot, yet the hub cancelled the build its client left: {cancel:?}"
    );
}

type Sent = mpsc::Receiver<Result<HubMessage, Status>>;

/// The first Cancel sent to the worker, or `None` once its session ended.
async fn first_cancel(out_rx: &mut Sent) -> Option<CancelBuild> {
    loop {
        match out_rx.recv().await {
            Some(Ok(HubMessage {
                msg: Some(hub_message::Msg::Cancel(c)),
            })) => return Some(c),
            Some(_) => {}
            None => return None,
        }
    }
}

/// A session with one slot takes a build and its client leaves; a
/// second build with a client is queued and finds no slot: the hub
/// cancels the first well inside the keep. Through `worker_loop`, on
/// channels and the paused clock; the bound ends a hub that keeps it.
#[tokio::test(start_paused = true)]
async fn a_build_whose_clients_left_is_cancelled_for_a_clients_build_that_waits() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let left = Arc::new(Replay::default());
    let client = left.subscribe().await;
    state.queue.lock().await.push_back(job(left));
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (in_tx, in_rx) = mpsc::channel(64);
    let register = Register {
        caps: vec![SystemCaps::default()],
        ..Default::default()
    };
    tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));
    let slot = worker_message::Msg::RequestJob(RequestJob { capacity: 1 });
    let slot = WorkerMessage { msg: Some(slot) };
    in_tx.send(slot).await.unwrap();
    // The first message to the worker is the build's assignment: the
    // build is dispatched before its client leaves.
    let first = out_rx.recv().await;
    assert!(first.is_some(), "the session did not take the build");
    drop(client);
    let waiting = Arc::new(Replay::default());
    let _client = waiting.subscribe().await;
    let second = Job {
        id: "j2".into(),
        key: "k2".into(),
        ..job(waiting)
    };
    state.queue.lock().await.push_back(second);
    let cancel = timeout(Duration::from_mins(1), first_cancel(&mut out_rx)).await;
    assert!(
        matches!(&cancel, Ok(Some(c)) if c.build_id == "j1" && c.dedupe_key == "k1"),
        "a build waits for the slot, yet the hub keeps the build its client left: {cancel:?}"
    );
}

/// What a worker's heartbeat said of its CPU arbiter is kept for its
/// session and forgotten with it.
#[tokio::test(start_paused = true)]
async fn what_a_session_holds_frozen_is_forgotten_with_it() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let (out_tx, _out_rx) = mpsc::channel(64);
    let (in_tx, in_rx) = mpsc::channel(64);
    let register = Register {
        caps: vec![SystemCaps::default()],
        ..Default::default()
    };
    let session = tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));
    let beat = Heartbeat {
        frozen_keys: vec!["k2".into()],
        leader_key: Some("k1".into()),
        ..Default::default()
    };
    let beat = worker_message::Msg::Heartbeat(beat);
    let beat = WorkerMessage { msg: Some(beat) };
    in_tx.send(beat).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let kept = state.frozen_by.lock().unwrap().len();
    assert_eq!(kept, 1, "the heartbeat's leader was not kept");
    drop(in_tx);
    session.await.unwrap();
    let left = state.frozen_by.lock().unwrap().len();
    assert_eq!(left, 0, "kept after its session ended");
}
