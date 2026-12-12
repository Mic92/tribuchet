//! A dispatched build whose attach clients are all gone.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::timeout;
use tonic::Status;

use super::relay::{CANCEL_GRACE, KEEP, WorkerSession, given_up, run_job};
use super::state::{HubState, Inflight, Job, Replay, WorkerCaps};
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

/// One build is dispatched to a worker that says nothing, and its only
/// client has gone: with no build waiting for its slot the hub cancels
/// it once the keep has run. On tokio's paused clock; the bound only
/// ends a hub that never cancels.
#[tokio::test(start_paused = true)]
async fn a_build_whose_clients_left_is_cancelled_once_the_grace_has_run() {
    let state = HubState::for_test(Duration::ZERO);
    let replay = Arc::new(Replay::default());
    drop(replay.subscribe().await);
    let job = job(replay);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    // Held open: the worker's session lives for the whole test.
    let (_in_tx, in_rx) = mpsc::channel(1);
    let sess = Arc::new(WorkerSession::new());
    tokio::spawn(async move {
        let _ = run_job(&state, &job, &out_tx, in_rx, sess, &mut false).await;
    });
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
    let cancel = timeout(KEEP + CANCEL_GRACE, first_cancel).await;
    assert!(
        matches!(&cancel, Ok(Some(c)) if c.build_id == "j1" && c.dedupe_key == "k1"),
        "the keep after its client left the hub has not cancelled the build: {cancel:?}"
    );
}

/// The same build on a hub where no other build waits for a slot: it
/// is kept for a client that may come back. A minute of the paused
/// clock is well inside the time such a build is kept; the bound ends
/// the wait, and no real time passes.
#[tokio::test(start_paused = true)]
async fn a_build_whose_clients_left_is_kept_while_no_build_waits() {
    let state = HubState::for_test(Duration::ZERO);
    let replay = Arc::new(Replay::default());
    drop(replay.subscribe().await);
    let job = job(replay);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    // Held open: the worker's session lives for the whole test.
    let (_in_tx, in_rx) = mpsc::channel(1);
    let sess = Arc::new(WorkerSession::new());
    tokio::spawn(async move {
        let _ = run_job(&state, &job, &out_tx, in_rx, sess, &mut false).await;
    });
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

/// When a build with no client is given up, at the edges: past the
/// grace only for a build that waits, past the keep for none.
#[test]
fn a_build_is_given_up_past_the_grace_for_a_build_that_waits_or_past_the_keep() {
    let more = Duration::from_nanos(1);
    for (gone, wanted, expect) in [
        (CANCEL_GRACE, true, false),
        (CANCEL_GRACE + more, true, true),
        (CANCEL_GRACE + more, false, false),
        (KEEP, false, false),
        (KEEP + more, false, true),
    ] {
        assert_eq!(
            given_up(gone, wanted),
            expect,
            "gone for {gone:?}, wanted: {wanted}"
        );
    }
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

/// Asks `waits` and `take_job` for `worker`: both must answer `expect`.
/// A build `take_job` took goes back to the queue.
async fn check(state: &HubState, caps: &WorkerCaps, worker: u64, expect: bool, case: &str) {
    assert_eq!(state.waits(caps, worker).await, expect, "waits: {case}");
    let taken = state.take_job(caps, worker).await;
    assert_eq!(taken.is_some(), expect, "take_job: {case}");
    if let Some(job) = taken {
        state.queue.lock().await.push_back(job);
    }
}

/// Which queued build waits for a session, term by term, and that it is
/// the build `take_job` would hand the session: the session serves its
/// system, no other session holds its key, it has a client.
#[tokio::test]
async fn waits_for_a_session_exactly_what_take_job_would_hand_it() {
    let state = HubState::for_test(Duration::ZERO);
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: Instant::now(),
        systems: HashMap::from([(String::new(), HashSet::new())]),
        max_jobs: 1,
    };
    let other = WorkerCaps {
        systems: HashMap::from([("other".into(), HashSet::new())]),
        ..caps.clone()
    };
    let replay = Arc::new(Replay::default());
    let client = replay.subscribe().await;
    state.queue.lock().await.push_back(job(replay));
    check(&state, &caps, 1, true, "a client's build it serves").await;
    check(&state, &other, 1, false, "a system it does not serve").await;
    state
        .held
        .lock()
        .unwrap()
        .insert(2, HashSet::from(["k1".to_string()]));
    check(&state, &caps, 1, false, "a key another session holds").await;
    check(&state, &caps, 2, true, "a key the session itself holds").await;
    drop(client);
    check(&state, &caps, 2, false, "a build with no client").await;
}

/// Builds j1 and j2 go to one session, j1's client leaves, and the
/// worker's heartbeat says its CPU arbiter holds `frozen` frozen behind
/// `leader`, or, unless `own`, another worker's heartbeat does; j2's
/// client stays if `stays`. Whether the hub cancels j1 within a minute
/// of the paused clock, well inside the keep.
async fn cancelled_as_leader(leader: &str, frozen: &str, stays: bool, own: bool) -> bool {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut clients = Vec::new();
    for (id, key) in [("j1", "k1"), ("j2", "k2")] {
        let replay = Arc::new(Replay::default());
        clients.push(replay.subscribe().await);
        let listing = Inflight::list(&state.inflight, key, Vec::new(), &replay);
        let j = Job {
            id: id.into(),
            key: key.into(),
            listing: Mutex::new(listing),
            ..job(replay)
        };
        state.queue.lock().await.push_back(j);
    }
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (in_tx, in_rx) = mpsc::channel(64);
    let register = Register {
        caps: vec![SystemCaps::default()],
        ..Default::default()
    };
    tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));
    let send = |msg| WorkerMessage { msg: Some(msg) };
    let slots = worker_message::Msg::RequestJob(RequestJob { capacity: 2 });
    in_tx.send(send(slots)).await.unwrap();
    let mut assigned = 0;
    while assigned < 2 {
        let m = out_rx.recv().await.expect("the session ended").unwrap();
        if let Some(hub_message::Msg::Assignment(_)) = m.msg {
            assigned += 1;
        }
    }
    let j2 = clients.pop().unwrap();
    if !stays {
        drop(j2);
    }
    drop(clients);
    if own {
        let beat = Heartbeat {
            frozen_keys: vec![frozen.into()],
            leader_key: Some(leader.into()),
            ..Default::default()
        };
        let beat = send(worker_message::Msg::Heartbeat(beat));
        in_tx.send(beat).await.unwrap();
    } else {
        let said = (leader.to_owned(), vec![frozen.to_owned()]);
        state.frozen_by.lock().unwrap().insert(u64::MAX, said);
    }
    let cancel = timeout(Duration::from_mins(1), first_cancel(&mut out_rx)).await;
    matches!(&cancel, Ok(Some(c)) if c.build_id == "j1")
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

/// A build whose clients left is given up past the grace when it leads
/// its worker's CPU arbiter while a build with a client is held frozen;
/// not as a follower, behind another leader, when what it holds frozen
/// has no client, nor by another worker's heartbeat.
#[tokio::test(start_paused = true)]
async fn a_leader_whose_clients_left_is_cancelled_while_it_holds_a_client_frozen() {
    for (leader, frozen, stays, own, expect) in [
        ("k1", "k2", true, true, true),
        ("k2", "k1", true, true, false),
        ("k0", "k2", true, true, false),
        ("k1", "k2", false, true, false),
        ("k1", "k2", true, false, false),
    ] {
        let got = cancelled_as_leader(leader, frozen, stays, own).await;
        assert_eq!(
            got, expect,
            "leader {leader}, frozen {frozen}, client stays: {stays}, own: {own}"
        );
    }
}
