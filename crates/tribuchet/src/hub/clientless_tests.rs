//! Builds whose attach clients all left, given up hub-wide
//! (state/clientless.rs), through `worker_loop` on channels and tokio's
//! paused clock. Each test's bound ends a hub that never acts.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tonic::Status;

use super::state::clientless::FLOOR;
use super::state::{HubState, Inflight, Job, Replay};
use super::worker_loop;
use crate::proto::{
    AttachEvent, BuildRequest, BuildResult, ChunkFrame, Heartbeat, HubMessage, Manifest, OutputNar,
    Register, RequestJob, SystemCaps, WorkerMessage, attach_event, hub_message, worker_message,
};

type Client = mpsc::Receiver<Result<AttachEvent, Status>>;

/// A worker session: what it sends the hub, what the hub sent it.
struct Worker {
    to_hub: mpsc::Sender<WorkerMessage>,
    from_hub: mpsc::Receiver<Result<HubMessage, Status>>,
}

/// A worker with `slots` that holds the builds of `held` registers.
fn connect(state: &Arc<HubState>, slots: u32, held: &[&str]) -> Worker {
    let (out_tx, from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    let register = Register {
        caps: vec![SystemCaps::default()],
        resumable_keys: held.iter().map(|k| (*k).to_owned()).collect(),
        max_jobs: slots,
        ..Default::default()
    };
    tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));
    Worker { to_hub, from_hub }
}

async fn send(w: &Worker, msg: worker_message::Msg) {
    let msg = WorkerMessage { msg: Some(msg) };
    w.to_hub.send(msg).await.unwrap();
}

/// `w` asks for `capacity` builds.
async fn ask(w: &Worker, capacity: u32) {
    send(w, worker_message::Msg::RequestJob(RequestJob { capacity })).await;
}

/// Queue build `id` with key `key` and a client; the client.
async fn queue(state: &HubState, id: &str, key: &str) -> (Client, Arc<Replay>) {
    let replay = Arc::new(Replay::default());
    let client = replay.subscribe().await;
    state.queue.lock().await.push_back(Job {
        id: id.into(),
        key: key.into(),
        req: BuildRequest::default(),
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        replay: replay.clone(),
        listing: Mutex::default(),
        attempts: 0,
        queued_at: Instant::now(),
    });
    state.notify.notify_waiters();
    (client, replay)
}

/// The next build the hub assigns `w`.
async fn assigned(w: &mut Worker) -> String {
    loop {
        match w.from_hub.recv().await.map(|m| m.map(|m| m.msg)) {
            Some(Ok(Some(hub_message::Msg::Assignment(a)))) => return a.build_id,
            Some(_) => {}
            None => panic!("the session ended"),
        }
    }
}

/// The next build the hub tells `w` to cancel.
async fn cancelled(w: &mut Worker) -> String {
    loop {
        match w.from_hub.recv().await.map(|m| m.map(|m| m.msg)) {
            Some(Ok(Some(hub_message::Msg::Cancel(c)))) => return c.build_id,
            Some(_) => {}
            None => panic!("the session ended"),
        }
    }
}

/// The builds the hub told `w` to cancel so far.
fn cancels(w: &mut Worker) -> Vec<String> {
    let mut ids = Vec::new();
    while let Ok(m) = w.from_hub.try_recv() {
        if let Ok(Some(hub_message::Msg::Cancel(c))) = m.map(|m| m.msg) {
            ids.push(c.build_id);
        }
    }
    ids
}

/// One slot, its build's client gone, a client's build waits: the
/// build is not given up before its clients have been gone FLOOR (14 s).
/// The client leaves 1 s after the dispatch, between two checks of the
/// build (every 2 s from its dispatch): the first check that finds it
/// gone is 1 s later, and FLOOR runs from there.
#[tokio::test(start_paused = true)]
async fn a_build_is_not_given_up_before_its_clients_have_been_gone_the_floor() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 1, &[]);
    let (client, _) = queue(&state, "j1", "k1").await;
    ask(&w, 1).await;
    assert_eq!(assigned(&mut w).await, "j1");
    sleep(Duration::from_secs(1)).await;
    let _waiting = queue(&state, "j2", "k2").await;
    drop(client);
    let early = timeout(Duration::from_secs(14), cancelled(&mut w)).await;
    assert!(early.is_err(), "given up within 14 s: {early:?}");
    let later = timeout(Duration::from_mins(1), cancelled(&mut w)).await;
    assert_eq!(later.ok().as_deref(), Some("j1"), "never given up");
}

/// Two workers of one slot each run a build, one 40 s, one 10 s; both
/// clients leave and ONE client's build waits: the hub gives up one
/// build, the one that ran least, counting hub-wide.
#[tokio::test(start_paused = true)]
async fn one_waiting_build_gives_up_one_build_the_one_that_ran_least() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut a = connect(&state, 1, &[]);
    let (left_a, _) = queue(&state, "ja", "ka").await;
    ask(&a, 1).await;
    assert_eq!(assigned(&mut a).await, "ja");
    sleep(Duration::from_secs(30)).await;
    let mut b = connect(&state, 1, &[]);
    let (left_b, _) = queue(&state, "jb", "kb").await;
    ask(&b, 1).await;
    assert_eq!(assigned(&mut b).await, "jb");
    sleep(Duration::from_secs(10)).await;
    let _waiting = queue(&state, "jw", "kw").await;
    drop((left_a, left_b));
    sleep(Duration::from_mins(1)).await;
    let (on_a, on_b) = (cancels(&mut a), cancels(&mut b));
    assert!(on_a.is_empty(), "the longer run was given up: {on_a:?}");
    assert_eq!(on_b, ["jb"], "the build that ran least was not given up");
}

/// A worker of one slot runs a build and stages a second, which has a
/// client; the first build's client leaves. No build is queued, but
/// the staged one waits for that slot: the first is given up.
#[tokio::test(start_paused = true)]
async fn a_build_staged_beyond_its_workers_slots_waits_for_one() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 1, &[]);
    let (client, _) = queue(&state, "j1", "k1").await;
    let _staged = queue(&state, "j2", "k2").await;
    ask(&w, 2).await;
    assert_eq!(assigned(&mut w).await, "j1");
    assert_eq!(assigned(&mut w).await, "j2");
    drop(client);
    let given_up = timeout(Duration::from_mins(1), cancelled(&mut w)).await;
    let given_up = given_up.ok();
    assert_eq!(given_up.as_deref(), Some("j1"), "the staged build waits");
}

/// A build whose client left is requeued when its worker's session
/// dies 8 s later and taken back by key by the worker's new session,
/// while a client's build waits: it is given up FLOOR after its client
/// left (within 17 s), not FLOOR after the second dispatch.
#[tokio::test(start_paused = true)]
async fn the_absence_runs_from_the_client_leaving_across_dispatches() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut first = connect(&state, 1, &[]);
    let (client, _) = queue(&state, "j1", "k1").await;
    ask(&first, 1).await;
    assert_eq!(assigned(&mut first).await, "j1");
    let _waiting = queue(&state, "j2", "k2").await;
    drop(client);
    let left = tokio::time::Instant::now();
    sleep(Duration::from_secs(8)).await;
    // The worker restarted: its new session registers, holding the
    // build, before the old one is seen to die.
    let mut again = connect(&state, 1, &["k1"]);
    sleep(Duration::from_secs(1)).await;
    drop(first);
    assert_eq!(assigned(&mut again).await, "j1");
    let deadline = left + Duration::from_secs(17);
    let given_up = tokio::time::timeout_at(deadline, cancelled(&mut again)).await;
    assert_eq!(
        given_up.ok().as_deref(),
        Some("j1"),
        "not given up within 17 s of its client leaving"
    );
}

/// A build given up for a waiting build is asked for again by a new
/// client while its worker still holds its key: the hub dispatches it
/// by key to that worker, which delivers to the new dispatch. The old
/// dispatch ends (its replay finishes) rather than wait, for as long as
/// the session lives, for a result its worker sends the new one.
#[tokio::test(start_paused = true)]
async fn a_given_up_build_asked_for_again_ends_its_old_dispatch() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 1, &[]);
    let (client, old) = queue(&state, "j1", "k1").await;
    ask(&w, 1).await;
    assert_eq!(assigned(&mut w).await, "j1");
    let _waiting = queue(&state, "j2", "k2").await;
    drop(client);
    let given_up = timeout(Duration::from_mins(1), cancelled(&mut w)).await;
    assert_eq!(given_up.ok().as_deref(), Some("j1"));
    let beat = Heartbeat {
        resumable_keys: vec!["k1".into()],
        ..Default::default()
    };
    send(&w, worker_message::Msg::Heartbeat(beat)).await;
    let _again = queue(&state, "j3", "k1").await;
    assert_eq!(assigned(&mut w).await, "j3");
    let mut late = old.subscribe().await;
    let end = async {
        loop {
            // Past the backlog: the end of the stream, or its error.
            match late.recv().await {
                Some(Ok(_)) => {}
                end => return end,
            }
        }
    };
    let ended = timeout(Duration::from_secs(10), end).await;
    assert!(
        matches!(ended, Ok(None | Some(Err(_)))),
        "the given-up dispatch still waits for its result: {ended:?}"
    );
}

/// `w`'s heartbeats, every 30 s from now, listing `held` as the keys it
/// holds: its session never goes silent.
fn beating(w: &Worker, held: &[&str]) {
    let to_hub = w.to_hub.clone();
    let keys: Vec<String> = held.iter().map(|k| (*k).to_owned()).collect();
    tokio::spawn(async move {
        loop {
            let beat = Heartbeat {
                resumable_keys: keys.clone(),
                ..Default::default()
            };
            let msg = WorkerMessage {
                msg: Some(worker_message::Msg::Heartbeat(beat)),
            };
            if to_hub.send(msg).await.is_err() {
                break;
            }
            sleep(Duration::from_secs(30)).await;
        }
    });
}

/// The builds the hub assigned `w`, and those it told `w` to cancel, so
/// far.
fn sent(w: &mut Worker) -> (Vec<String>, Vec<String>) {
    let (mut assigned, mut cancelled) = (Vec::new(), Vec::new());
    while let Ok(m) = w.from_hub.try_recv() {
        match m.map(|m| m.msg) {
            Ok(Some(hub_message::Msg::Assignment(a))) => assigned.push(a.build_id),
            Ok(Some(hub_message::Msg::Cancel(c))) => cancelled.push(c.build_id),
            _ => {}
        }
    }
    (assigned, cancelled)
}

/// A build its worker holds from before the hub's restart, which no
/// client asks for again, runs to completion though a client's build
/// waits for its slot: its key is never cancelled. Such a build has no
/// dispatch to weigh, and no code path cancels an undispatched key.
#[tokio::test(start_paused = true)]
async fn a_build_held_from_before_a_restart_is_never_given_up() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 1, &["korphan"]);
    beating(&w, &["korphan"]);
    ask(&w, 0).await;
    let _waiting = queue(&state, "j1", "k1").await;
    sleep(Duration::from_mins(10)).await;
    let (_, cancelled) = sent(&mut w);
    assert_eq!(cancelled, Vec::<String>::new());
}

/// A chain's link ends at its 590 s bound while another build waits for
/// the slot; the next asks for the same derivation 3 s, or 2 s inside
/// FLOOR, later, and joins it by key as a submission does. The build is
/// neither cancelled nor dispatched again, and the new client receives
/// its output and exit.
#[tokio::test(start_paused = true)]
async fn a_chained_client_back_within_the_floor_receives_the_output() {
    const H: &str = "00000000000000000000000000000000";
    let out = format!("/nix/store/{H}-chained-1.0");
    let data = b"the build's output";
    let hash = *blake3::hash(data).as_bytes();
    let frame = zstd::bulk::compress(data, 3).unwrap();
    for gap in [
        Duration::from_secs(3),
        FLOOR.saturating_sub(Duration::from_secs(2)),
    ] {
        let state = Arc::new(HubState::for_test(Duration::ZERO));
        let mut w = connect(&state, 1, &[]);
        beating(&w, &[]);
        let (first, replay) = queue(&state, "j1", "k1").await;
        {
            let mut queued = state.queue.lock().await;
            let job = queued.back_mut().unwrap();
            job.req.outputs = [("out".to_owned(), out.clone())].into();
            let listing = Inflight::list(&state.inflight, "k1", vec![out.clone()], &replay);
            *job.listing.lock().unwrap() = listing;
        }
        ask(&w, 1).await;
        assert_eq!(assigned(&mut w).await, "j1", "gap {gap:?}");
        let _waiting = queue(&state, "j2", "k2").await;
        sleep(Duration::from_secs(590)).await;
        drop(first);
        sleep(gap).await;
        let joined = state.inflight.lock().unwrap().by_key.get("k1").cloned();
        let mut next = joined.expect("the build is not listed").subscribe().await;
        let queued = state.queue.lock().await.len();
        sleep(Duration::from_mins(1)).await;
        let (again, cancelled) = sent(&mut w);
        let result = BuildResult {
            build_id: "j1".into(),
            outputs: vec![Manifest {
                store_path: out.clone(),
                hashes: hash.to_vec(),
                sizes: vec![data.len() as u64],
                ..Default::default()
            }],
            ..Default::default()
        };
        let chunk = |zstd: &[u8], eof| ChunkFrame {
            build_id: "j1".into(),
            hash: if eof { Vec::new() } else { hash.to_vec() },
            zstd: zstd.to_vec(),
            eof,
        };
        for msg in [
            worker_message::Msg::Result(result),
            worker_message::Msg::Chunk(chunk(&frame, false)),
            worker_message::Msg::Chunk(chunk(&[], true)),
        ] {
            send(&w, msg).await;
        }
        let mut received = Vec::new();
        while let Ok(Some(Ok(ev))) = timeout(Duration::from_mins(1), next.recv()).await {
            match ev.event {
                Some(e @ attach_event::Event::ExitCode(_)) => {
                    received.push(e);
                    break;
                }
                Some(e @ attach_event::Event::Output(_)) => received.push(e),
                _ => {}
            }
        }
        assert_eq!(queued, 1, "gap {gap:?}: the request queued a build anew");
        let none = (Vec::<String>::new(), Vec::<String>::new());
        assert_eq!((again, cancelled), none, "gap {gap:?}");
        let output = |zstd_nar_chunk: &[u8], eof| {
            attach_event::Event::Output(OutputNar {
                store_path: out.clone(),
                zstd_nar_chunk: zstd_nar_chunk.to_vec(),
                eof,
            })
        };
        let expected = [
            output(&frame, false),
            output(&[], true),
            attach_event::Event::ExitCode(0),
        ];
        assert_eq!(received, expected, "gap {gap:?}");
    }
}
