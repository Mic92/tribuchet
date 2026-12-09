//! Runs of builds the hub ended, on a worker that still lists them.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tonic::Status;

use super::relay::CANCEL_GRACE;
use super::state::{HubState, Inflight, Job, Replay};
use super::worker_loop;
use crate::proto::{
    BuildRequest, Heartbeat, HubMessage, Register, RequestJob, SystemCaps, WorkerMessage,
    attach_event, hub_message, worker_message,
};

const SYSTEM: &str = "x86_64-linux";

/// Longer than worker_loop sleeps between two looks at the queue, and
/// shorter than half the grace. On tokio's paused clock, as every wait
/// here; it only ends a wait for what never comes.
const QUIET: Duration = Duration::from_secs(2);

/// One step of tokio's clock: its timers count in milliseconds.
const STEP: Duration = Duration::from_millis(1);

const NONE: [&str; 0] = [];

type FromHub = mpsc::Receiver<Result<HubMessage, Status>>;

/// Build j1 under the key k1.
fn job(replay: Arc<Replay>) -> Job {
    Job {
        id: "j1".into(),
        key: "k1".into(),
        req: BuildRequest {
            system: SYSTEM.into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        replay,
        listing: Mutex::default(),
        attempts: 0,
        queued_at: Instant::now(),
    }
}

/// Worker "w" registers, holding the builds `held`.
fn register(held: &[&str]) -> Register {
    Register {
        worker_name: "w".into(),
        caps: vec![SystemCaps {
            system: SYSTEM.into(),
            features: vec![],
        }],
        resumable_keys: held.iter().map(|k| (*k).to_owned()).collect(),
        max_jobs: 1,
    }
}

/// A session of worker "w", on channels as the Session handler makes
/// them.
fn connect(state: &Arc<HubState>, held: &[&str]) -> (mpsc::Sender<WorkerMessage>, FromHub) {
    let (out_tx, from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    tokio::spawn(worker_loop(state.clone(), register(held), out_tx, in_rx));
    (to_hub, from_hub)
}

/// The worker's heartbeat, listing the builds `held`.
async fn beat(to_hub: &mpsc::Sender<WorkerMessage>, held: &[&str]) {
    let msg = worker_message::Msg::Heartbeat(Heartbeat {
        resumable_keys: held.iter().map(|k| (*k).to_owned()).collect(),
        ..Default::default()
    });
    to_hub.send(WorkerMessage { msg: Some(msg) }).await.unwrap();
}

/// What the hub sends until the session is over or it is quiet.
async fn said(from_hub: &mut FromHub) -> Vec<hub_message::Msg> {
    let mut msgs = Vec::new();
    while let Ok(Some(m)) = timeout(QUIET, from_hub.recv()).await {
        msgs.extend(m.ok().and_then(|m| m.msg));
    }
    msgs
}

/// The Cancels in `sent`, each as "build id, space, dedupe key".
fn cancels(sent: &[hub_message::Msg]) -> Vec<String> {
    let cancel = |m: &hub_message::Msg| match m {
        hub_message::Msg::Cancel(c) => Some(format!("{} {}", c.build_id, c.dedupe_key)),
        _ => None,
    };
    sent.iter().filter_map(cancel).collect()
}

/// Half the grace.
fn half() -> Duration {
    CANCEL_GRACE / 2
}

/// The hub ends a build whose worker is away (here that worker was the
/// last one building for the system) and tells the client so. The
/// worker goes on running the build. Once it is back and has listed
/// the build's key for over the grace with no build asking for it, it is
/// told to stop that run: nothing else the hub sends ends it. The
/// grace counts from the worker's return.
#[tokio::test(start_paused = true)]
async fn a_run_of_a_build_the_hub_ended_is_cancelled_once_its_worker_is_back() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let replay = Arc::new(Replay::default());
    let mut client = replay.subscribe().await;
    state.queue.lock().await.push_back(job(replay));

    let (to_hub, mut from_hub) = connect(&state, &[]);
    let one = worker_message::Msg::RequestJob(RequestJob { capacity: 1 });
    to_hub.send(WorkerMessage { msg: Some(one) }).await.unwrap();
    let sent = said(&mut from_hub).await;
    assert!(
        matches!(sent.first(), Some(hub_message::Msg::Assignment(a)) if a.dedupe_key == "k1"),
        "the build was not assigned to the worker"
    );

    // The worker's session ends. The worker goes on running the build.
    drop(to_hub);
    said(&mut from_hub).await;
    let mut told = Vec::new();
    while let Ok(Some(Ok(ev))) = timeout(QUIET, client.recv()).await {
        told.extend(ev.event);
    }
    assert!(
        matches!(told.last(), Some(attach_event::Event::Error(_))),
        "the hub did not end the build: {told:?}"
    );

    // The worker is back and lists the build it still runs.
    let (to_hub, mut from_hub) = connect(&state, &["k1"]);
    sleep(half()).await;
    beat(&to_hub, &["k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        NONE,
        "the worker is back for less than the grace and its run is told to stop"
    );
    sleep(half()).await;
    beat(&to_hub, &["k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        ["j1 k1"],
        "the worker is back with a run of a build the hub ended and is not told to stop it"
    );
}

/// A build goes to the worker and ends at the hub with no verdict from
/// this worker. The grace counts from the first heartbeat that lists
/// the run with no build asking for it, not from the dispatch.
#[tokio::test(start_paused = true)]
async fn the_grace_of_a_run_counts_from_its_first_unwanted_listing() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let (to_hub, mut from_hub) = connect(&state, &[]);
    said(&mut from_hub).await;
    state.ran("w", &job(Arc::default()));
    sleep(CANCEL_GRACE + STEP).await;
    beat(&to_hub, &["k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        NONE,
        "a run is told to stop at its first listing with no build asking for it"
    );
    sleep(CANCEL_GRACE).await;
    beat(&to_hub, &["k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        ["j1 k1"],
        "the worker lists a run of a build the hub ended and is not told to stop it"
    );
}

/// The grace must be exceeded, as for a dispatched build with no
/// attach client: a listing exactly the grace after the first
/// unwanted one sends no Cancel, a listing one step later sends it.
#[tokio::test(start_paused = true)]
async fn a_run_unwanted_for_exactly_the_grace_is_not_cancelled_yet() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    state.ran("w", &job(Arc::default()));
    let (to_hub, mut from_hub) = connect(&state, &["k1"]);
    sleep(CANCEL_GRACE).await;
    beat(&to_hub, &["k1"]).await;
    // The paused clock moves only once the hub has read the heartbeat.
    sleep(STEP).await;
    let mut sent = Vec::new();
    while let Ok(m) = from_hub.try_recv() {
        sent.extend(m.ok().and_then(|m| m.msg));
    }
    assert_eq!(
        cancels(&sent),
        NONE,
        "a run with no build asking for it for exactly the grace is told to stop"
    );
    beat(&to_hub, &["k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        ["j1 k1"],
        "a run with no build asking for it for over the grace is not told to stop"
    );
}

/// A build is submitted again within the grace under the key of a run
/// the worker holds: the worker is handed that build, to go on with
/// the run under it, and is not told to stop while the build is listed.
#[tokio::test(start_paused = true)]
async fn a_run_wanted_again_within_the_grace_is_handed_over_and_not_cancelled() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    state.ran("w", &job(Arc::default()));
    let (to_hub, mut from_hub) = connect(&state, &["k1"]);
    sleep(half()).await;

    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    let listing = Inflight::list(&state.inflight, "k1", vec![], &replay);
    let again = Job {
        id: "j2".into(),
        listing: Mutex::new(listing),
        ..job(replay)
    };
    state.queue.lock().await.push_back(again);
    let mut sent = said(&mut from_hub).await;
    for _ in 0..2 {
        sleep(CANCEL_GRACE).await;
        beat(&to_hub, &["k1"]).await;
    }
    sent.extend(said(&mut from_hub).await);
    assert_eq!(
        cancels(&sent),
        NONE,
        "a build is listed under the key and its run is told to stop"
    );
    assert!(
        matches!(sent.first(), Some(hub_message::Msg::Assignment(a)) if a.build_id == "j2"),
        "the worker was not handed the build listed under the key it holds"
    );
}

/// A listing that sees a build listed under the key ends the count:
/// once that build is gone the grace runs again from the next listing.
#[tokio::test(start_paused = true)]
async fn a_build_listed_under_the_key_ends_the_count() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    state.ran("w", &job(Arc::default()));
    let (to_hub, mut from_hub) = connect(&state, &["k1"]);
    sleep(half()).await;
    let listed = Inflight::list(&state.inflight, "k1", vec![], &Arc::default());
    beat(&to_hub, &["k1"]).await;
    sleep(half()).await;
    drop(listed);
    beat(&to_hub, &["k1"]).await;
    sleep(half() + STEP).await;
    beat(&to_hub, &["k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        NONE,
        "the count of a run went on over a listing that saw a build under its key"
    );
    sleep(CANCEL_GRACE).await;
    beat(&to_hub, &["k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        ["j1 k1"],
        "a run unwanted again for the grace is not told to stop"
    );
}

/// The count is a session's: a worker that listed the run, went away
/// and is back starts the grace anew, so that a client that could not
/// be served meanwhile has the grace to come for the run.
#[tokio::test(start_paused = true)]
async fn a_new_session_starts_the_count_anew() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    state.ran("w", &job(Arc::default()));
    let (to_hub, _gone) = connect(&state, &["k1"]);
    drop(to_hub);
    sleep(CANCEL_GRACE).await;
    let (to_hub, mut from_hub) = connect(&state, &["k1"]);
    sleep(half()).await;
    beat(&to_hub, &["k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        NONE,
        "the count of a run went on while its worker was away"
    );
    sleep(CANCEL_GRACE).await;
    beat(&to_hub, &["k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        ["j1 k1"],
        "a run listed for the grace by its worker's new session is not told to stop"
    );
}

/// Only a run this hub dispatched to the worker is stopped: not one it
/// dispatched to a worker of another name (k1), nor a build the worker
/// holds from before a hub restart (k0).
#[tokio::test(start_paused = true)]
async fn a_run_this_hub_did_not_dispatch_to_the_worker_is_not_cancelled() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    state.ran("v", &job(Arc::default()));
    let (to_hub, mut from_hub) = connect(&state, &["k0", "k1"]);
    sleep(CANCEL_GRACE + STEP).await;
    beat(&to_hub, &["k0", "k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        NONE,
        "a run this hub did not dispatch to the worker is told to stop"
    );
}

/// The note of a run ends with the run: once the worker lists the key
/// no more and no build is listed under it, a run the worker lists
/// under that key later is not one this hub dispatched.
#[tokio::test(start_paused = true)]
async fn a_run_listed_again_after_its_note_ended_is_not_cancelled() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    state.ran("w", &job(Arc::default()));
    let (to_hub, mut from_hub) = connect(&state, &["k1"]);
    beat(&to_hub, &[]).await;
    sleep(CANCEL_GRACE + STEP).await;
    beat(&to_hub, &["k1"]).await;
    assert_eq!(
        cancels(&said(&mut from_hub).await),
        NONE,
        "a run listed after the dispatched one ended is told to stop"
    );
}

/// A Cancel never waits for room in the session's channel: with that
/// channel full and never read, the session still ends when the
/// worker's side closes.
#[tokio::test(start_paused = true)]
async fn a_cancel_that_finds_no_room_is_not_waited_for() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    state.ran("w", &job(Arc::default()));
    let (out_tx, _from_hub) = mpsc::channel(1);
    out_tx.try_send(Ok(HubMessage::default())).unwrap();
    let (to_hub, in_rx) = mpsc::channel(64);
    let session = tokio::spawn(worker_loop(state.clone(), register(&["k1"]), out_tx, in_rx));
    sleep(CANCEL_GRACE + STEP).await;
    beat(&to_hub, &["k1"]).await;
    drop(to_hub);
    assert!(
        timeout(QUIET, session).await.is_ok(),
        "the session's reading waits for room for a Cancel"
    );
}

/// A run is told to stop once: its note goes with the Cancel, so later
/// listings of the key (the worker keeps a cancelled run's result for
/// a while) send nothing. A Cancel that found no room in the session's
/// channel is tried again at the next listing.
#[tokio::test(start_paused = true)]
async fn a_run_is_told_to_stop_once_and_a_cancel_with_no_room_is_tried_again() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    state.ran("w", &job(Arc::default()));
    let (out_tx, mut from_hub) = mpsc::channel(1);
    out_tx.try_send(Ok(HubMessage::default())).unwrap();
    let (to_hub, in_rx) = mpsc::channel(64);
    tokio::spawn(worker_loop(state.clone(), register(&["k1"]), out_tx, in_rx));
    sleep(CANCEL_GRACE + STEP).await;
    beat(&to_hub, &["k1"]).await;
    sleep(CANCEL_GRACE).await;
    from_hub.recv().await;
    beat(&to_hub, &["k1"]).await;
    let mut sent = said(&mut from_hub).await;
    beat(&to_hub, &["k1"]).await;
    sent.extend(said(&mut from_hub).await);
    assert_eq!(
        cancels(&sent),
        ["j1 k1"],
        "one Cancel was to come: at the first listing with room, and no other"
    );
}

/// A build queued under the key wants the run, as one listed for dedupe
/// does: past the grace the run is still not told to stop.
#[tokio::test(start_paused = true)]
async fn a_run_whose_key_a_queued_build_wants_is_not_cancelled() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    state.ran("w", &job(Arc::default()));
    let held = ["k1".to_owned()].into();
    state.held.lock().unwrap().insert(0, held);
    state.queue.lock().await.push_back(job(Arc::default()));
    let mut sent = Vec::new();
    state.strays(0, "w", (true, state.queued_keys().await), |c| {
        sent.push(c.build_id);
        true
    });
    sleep(CANCEL_GRACE + STEP).await;
    state.strays(0, "w", (false, state.queued_keys().await), |c| {
        sent.push(c.build_id);
        true
    });
    assert_eq!(sent, NONE, "a run a queued build wants was told to stop");
}
