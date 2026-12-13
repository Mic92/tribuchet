//! Which worker-session losses fail or decline a build.

use super::*;

use state::Replay;

use crate::proto::{
    BuildRequest, BuildResult, DECLINE_EXIT_CODE, Heartbeat, Manifest, Need, Resumed, Started,
};
use Said::{Delivered, Done, Holds, Nothing, Runs, Staged};
use Take::{Back, Fresh};

fn job(replay: Arc<Replay>) -> Job {
    Job {
        id: "j1".into(),
        key: "k1".into(),
        req: BuildRequest {
            system: "x86_64-linux".into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        replay,
        listing: Mutex::default(),
        attempts: 0,
        transport_losses: 0,
        queued_at: Instant::now(),
        loss: None,
    }
}

/// Supervise `job` on a session of worker w1 whose worker said `said` of
/// the build and nothing else before it was gone.
async fn lose(
    state: &Arc<HubState>,
    job: Job,
    said: impl IntoIterator<Item = worker_message::Msg>,
) {
    lose_as(state, job, said, (u64::MAX, "w1".to_owned())).await;
}

/// `lose` on `worker`'s session (its id and name).
async fn lose_as(
    state: &Arc<HubState>,
    job: Job,
    said: impl IntoIterator<Item = worker_message::Msg>,
    worker: (u64, String),
) {
    let router = Router::default();
    let in_rx = router.register(&job.id);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (worker_tx, worker_rx) = mpsc::channel(8);
    for msg in said {
        worker_tx
            .try_send(WorkerMessage { msg: Some(msg) })
            .unwrap();
    }
    drop(worker_tx);
    route_loop(worker_rx, router.clone(), Arc::default(), state.clone(), 0).await;
    let sess = Arc::new(WorkerSession::new());
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker).await;
    let first = out_rx.try_recv().ok().and_then(Result::ok);
    assert!(
        matches!(
            first.and_then(|m| m.msg),
            Some(hub_message::Msg::Assignment(_))
        ),
        "the assignment was not sent"
    );
}

/// A session of worker `name`, registered holding `keys`.
fn register(state: &Arc<HubState>, name: &str, keys: &[&str]) -> CapsGuard {
    let caps = WorkerCaps {
        name: name.into(),
        connected_at: Instant::now(),
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 1,
    };
    let worker = CapsGuard::new(state.clone(), caps);
    let keys = keys.iter().map(|&k| k.to_owned()).collect();
    state.held.lock().unwrap().insert(worker.id, keys);
    worker
}

/// The queued build taken for `worker`, by key if `by_key`, with the
/// loss pending on it settled.
async fn take(state: &Arc<HubState>, worker: &CapsGuard, by_key: bool) -> Option<Job> {
    let job = if by_key {
        state.take_job_by_key(worker.id).await
    } else {
        state.take_job(&worker.caps, worker.id).await
    };
    losses::settle(state, job?, &worker.caps.name, by_key).await
}

/// Lose a build to one session after another of w1, the n-th of which
/// said `said(n)`, w1 back each time, holding the build if `by_key`: the
/// number of losses it was requeued after. The next one ended it with
/// what its client is told last.
async fn requeues(
    said: impl Fn(u32) -> Option<worker_message::Msg>,
    by_key: bool,
) -> (u32, Option<attach_event::Event>) {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let worker = register(&state, "w1", &[]);
    let replay = Arc::new(Replay::default());
    let mut client = replay.subscribe().await;
    let mut job = job(replay);
    for n in 0..=MAX_TRANSPORT_LOSSES + MAX_JOB_ATTEMPTS {
        lose(&state, job, said(n)).await;
        let keys = if by_key {
            HashSet::from(["k1".to_owned()])
        } else {
            HashSet::new()
        };
        state.held.lock().unwrap().insert(worker.id, keys);
        let Some(requeued) = take(&state, &worker, by_key).await else {
            let mut told = None;
            while let Ok(Ok(e)) = client.try_recv() {
                told = e.event;
            }
            return (n, told);
        };
        job = requeued;
    }
    panic!("the build outlived both caps");
}

fn started() -> worker_message::Msg {
    worker_message::Msg::Started(Started {
        build_id: "j1".into(),
    })
}

fn resumed() -> worker_message::Msg {
    worker_message::Msg::Resumed(Resumed {
        build_id: "j1".into(),
        finished: false,
    })
}

fn failed(told: Option<&attach_event::Event>) -> bool {
    matches!(told, Some(attach_event::Event::Error(_)))
}

/// A session that ends before its worker said the build started says
/// nothing about the build: such losses have a cap of their own, past
/// which the build goes back to its clients' Nix.
#[tokio::test]
async fn losses_before_a_start_decline_a_build_at_the_transport_cap() {
    let declined = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    assert_eq!(
        requeues(|_| None, false).await,
        (MAX_TRANSPORT_LOSSES, Some(declined))
    );
}

/// A session that ends after its worker said the build started counts
/// against the attempt cap, and the losses before a start use up none of
/// those. A lost run is no outcome of the build: past the cap it goes
/// back to its clients' Nix too.
#[tokio::test]
async fn losses_after_started_decline_a_build_at_the_attempt_cap() {
    let said = |n: u32| (n >= MAX_JOB_ATTEMPTS).then(started);
    let declined = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    assert_eq!(
        requeues(said, false).await,
        (2 * MAX_JOB_ATTEMPTS, Some(declined))
    );
}

/// A worker that resumed the build may run it still, whatever happens
/// to the session: such losses count in transport.
#[tokio::test]
async fn losses_after_resumed_count_in_transport() {
    let declined = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    assert_eq!(
        requeues(|_| Some(resumed()), true).await,
        (MAX_TRANSPORT_LOSSES, Some(declined))
    );
}

/// Lose `job` once more at the transport cap: what its client is told.
async fn lose_at_the_cap(state: &Arc<HubState>, mut job: Job) -> Vec<attach_event::Event> {
    let mut client = job.replay.subscribe().await;
    job.transport_losses = MAX_TRANSPORT_LOSSES;
    lose(state, job, None).await;
    let mut told = Vec::new();
    while let Ok(Ok(e)) = client.try_recv() {
        told.extend(e.event);
    }
    told
}

/// A decline says why, hands the build back and ends its clients'
/// streams; it is counted as declined.
#[tokio::test]
async fn a_decline_says_why_and_ends_the_build() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let replay = Arc::new(Replay::default());
    let mut client = replay.subscribe().await;
    let told = lose_at_the_cap(&state, job(replay.clone())).await;

    let why = format!(
        "tribuchet: build lost {} times in transport; declining it\n",
        MAX_TRANSPORT_LOSSES + 1
    );
    let declined = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    assert_eq!(told, [attach_event::Event::Log(why.into_bytes()), declined]);
    while let Ok(Ok(_)) = client.try_recv() {}
    let ended = client.try_recv();
    let closed = matches!(ended, Err(mpsc::error::TryRecvError::Disconnected));
    assert!(closed, "the stream stayed open");
    let m = &state.metrics;
    let counts = [&m.declined, &m.failed].map(|c| c.load(Ordering::Relaxed));
    assert_eq!(counts, [1, 0], "declined, failed");
}

/// A build with network lost too often is not declined, which would
/// build it in the client host's network: it fails, also at the
/// transport cap, where it was declined before.
#[tokio::test]
async fn a_build_with_network_lost_too_often_fails() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let mut job = job(Arc::default());
    job.req.fixed_output = true;
    let told = lose_at_the_cap(&state, job).await;
    assert!(failed(told.last()), "{told:?}");
    let m = &state.metrics;
    let counts = [&m.declined, &m.failed].map(|c| c.load(Ordering::Relaxed));
    assert_eq!(counts, [0, 1], "declined, failed");
}

/// An error on a live session (here a result naming an output nobody
/// asked for) is the hub's, not the build's outcome: its client's Nix
/// builds it, after dropping what it got of the outputs, and the worker
/// is told to cancel the build.
#[tokio::test]
async fn an_error_on_a_live_session_declines_the_build() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let out = "/nix/store/00000000000000000000000000000000-o".to_owned();
    let mut job = job(Arc::default());
    job.req.outputs = [("out".to_owned(), out.clone())].into();
    let mut client = job.replay.subscribe().await;
    let router = Router::default();
    let in_rx = router.register(&job.id);
    let unasked = Manifest {
        store_path: "/nix/store/11111111111111111111111111111111-x".into(),
        ..Default::default()
    };
    let result = worker_message::Msg::Result(BuildResult {
        build_id: "j1".into(),
        outputs: vec![unasked],
        ..Default::default()
    });
    router.builds.lock().unwrap()["j1"]
        .try_send(result)
        .unwrap();
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let sess = Arc::new(WorkerSession::new());
    let worker = (0, "w1".to_owned());
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker).await;
    let mut told = Vec::new();
    while let Ok(Ok(e)) = client.try_recv() {
        told.extend(e.event);
    }
    let restart = attach_event::Event::OutputRestart(out);
    let declined = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    let ends = [told.first(), told.last()];
    assert_eq!(ends, [Some(&restart), Some(&declined)], "{told:?}");
    let mut sent = Vec::new();
    while let Ok(Ok(m)) = out_rx.try_recv() {
        sent.extend(m.msg);
    }
    let cancelled = matches!(sent.last(), Some(hub_message::Msg::Cancel(_)));
    assert!(cancelled, "the worker was not told to cancel");
    assert_eq!(state.metrics.declined.load(Ordering::Relaxed), 1);
}

/// A dispatch that fails on a live session, before the assignment is
/// out, counts as before.
#[test]
fn a_loss_on_a_live_session_counts_as_an_attempt() {
    let mut job = job(Arc::default());
    assert_eq!(count(&mut job, false), Ok(()));
    assert_eq!((job.attempts, job.transport_losses), (1, 0));
}

/// A session that ends while the result of a run that started there is
/// delivered (the hub still asks for a chunk of `out`) says nothing
/// about the build: the loss counts in transport.
#[tokio::test]
async fn a_loss_while_a_result_is_delivered_counts_in_transport() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let caps = WorkerCaps {
        name: "w1".into(),
        connected_at: Instant::now(),
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 1,
    };
    let _worker = CapsGuard::new(state.clone(), caps);
    let out = "/nix/store/00000000000000000000000000000000-o";
    let mut job = job(Arc::default());
    job.req.outputs = [("out".to_owned(), out.to_owned())].into();
    let output = Manifest {
        store_path: out.into(),
        hashes: vec![7; 32],
        sizes: vec![1],
        ..Default::default()
    };
    let result = worker_message::Msg::Result(BuildResult {
        build_id: "j1".into(),
        outputs: vec![output],
        ..Default::default()
    });
    lose(&state, job, [started(), result]).await;
    let queue = state.queue.lock().await;
    let lost = queue.front().expect("not requeued");
    assert_eq!((lost.attempts, lost.transport_losses), (0, 1));
}

/// How a dispatch of the build is taken: fresh by a new session of the
/// worker named, or by key by one that holds the build.
#[derive(Clone, Copy)]
enum Take {
    Fresh(&'static str),
    Back(&'static str),
}

/// What the worker says of the build before its session dies.
#[derive(Clone, Copy)]
enum Said {
    Nothing,
    /// It asks for its inputs: it starts the build over.
    Staged,
    /// Its run starts (Started).
    Runs,
    /// It holds a run of the build, unfinished (Resumed).
    Holds,
    /// It holds a run of the build, finished (Resumed).
    Done,
    /// Its run starts and succeeds; the delivery is under way.
    Delivered,
}

const OUT: &str = "/nix/store/00000000000000000000000000000000-o";

fn said(said: Said) -> Vec<worker_message::Msg> {
    let resumed = |finished| {
        let build_id = "j1".into();
        worker_message::Msg::Resumed(Resumed { build_id, finished })
    };
    let need = Need {
        build_id: "j1".into(),
        ..Default::default()
    };
    let output = Manifest {
        store_path: OUT.into(),
        hashes: vec![7; 32],
        sizes: vec![1],
        ..Default::default()
    };
    let result = BuildResult {
        build_id: "j1".into(),
        outputs: vec![output],
        ..Default::default()
    };
    match said {
        Nothing => vec![],
        Staged => vec![worker_message::Msg::Need(need)],
        Runs => vec![started()],
        Holds => vec![resumed(false)],
        Done => vec![resumed(true)],
        Delivered => vec![started(), worker_message::Msg::Result(result)],
    }
}

/// The queued build taken as `how`, and the new session it went to.
async fn taken(state: &Arc<HubState>, how: Take) -> Option<(Job, CapsGuard)> {
    let (name, keys): (_, &[&str]) = match how {
        Fresh(name) => (name, &[]),
        Back(name) => (name, &["k1"]),
    };
    let worker = register(state, name, keys);
    let job = take(state, &worker, !keys.is_empty()).await?;
    Some((job, worker))
}

/// The queued build, taken as `last` after dispatches taken and lost as
/// `lost`: its genuine losses, losses in transport and whether a loss is
/// pending; or, once it is no longer handed out, what its client was
/// told last.
async fn after_losses(lost: &[(Take, Said)], last: Take) -> Result<(u32, u32, bool), String> {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let mut job = job(Arc::default());
    job.req.outputs = [("out".to_owned(), OUT.to_owned())].into();
    let mut client = job.replay.subscribe().await;
    state.queue.lock().await.push_back(job);
    for &(how, s) in lost {
        let Some((job, worker)) = taken(&state, how).await else {
            break;
        };
        let session = (worker.id, worker.caps.name.clone());
        lose_as(&state, job, said(s), session).await;
    }
    if let Some((job, _)) = taken(&state, last).await {
        return Ok((job.attempts, job.transport_losses, job.loss.is_some()));
    }
    let mut told = None;
    while let Ok(Ok(e)) = client.try_recv() {
        told = e.event;
    }
    Err(format!("{told:?}"))
}

/// Which loss counts how, settled by the dispatch after it. A run that
/// started, its worker back without it, is genuine; its worker not back,
/// or another holding the build, may run it still: in transport, as a
/// loss before a start, while a run was resumed, or while a result was
/// delivered. Its worker resuming it costs nothing. Each session's end
/// counts once.
#[tokio::test]
async fn each_sequence_of_losses_counts_as_decided() {
    let exit = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    let told = format!("{:?}", Some(exit));
    let declined = || Err(told.clone());
    let rows = [
        (
            vec![(Fresh("w"), Staged); 12],
            Fresh("w"),
            Ok((0, 12, false)),
        ),
        (vec![(Fresh("w"), Staged); 13], Fresh("w"), declined()),
        (vec![(Fresh("w"), Nothing); 13], Fresh("w"), declined()),
        (vec![(Fresh("w"), Runs)], Fresh("w"), Ok((1, 0, false))),
        (vec![(Fresh("w"), Runs); 4], Fresh("w"), declined()),
        (vec![(Fresh("w1"), Runs)], Fresh("w2"), Ok((0, 1, false))),
        (vec![(Fresh("w1"), Runs)], Back("w2"), Ok((0, 1, false))),
        (vec![(Fresh("w1"), Runs)], Back("w1"), Ok((0, 0, true))),
        (vec![(Back("w1"), Holds)], Back("w2"), Ok((0, 1, false))),
        (vec![(Back("w1"), Holds)], Fresh("w2"), Ok((0, 1, false))),
        (
            vec![(Fresh("w1"), Runs), (Back("w1"), Nothing)],
            Back("w2"),
            Ok((0, 1, false)),
        ),
        (
            vec![(Back("w1"), Holds), (Back("w1"), Staged)],
            Back("w1"),
            Ok((1, 2, true)),
        ),
        (
            vec![(Fresh("w1"), Delivered), (Back("w1"), Staged)],
            Back("w1"),
            Ok((0, 2, true)),
        ),
        (
            vec![(Back("w1"), Done), (Back("w1"), Staged)],
            Back("w1"),
            Ok((0, 2, true)),
        ),
        (
            [vec![(Fresh("w1"), Delivered)], vec![(Back("w1"), Done); 12]].concat(),
            Back("w1"),
            declined(),
        ),
        (vec![(Back("w1"), Holds); 12], Back("w1"), Ok((0, 12, true))),
        (vec![(Back("w1"), Holds); 13], Back("w1"), declined()),
        (
            [
                vec![(Back("w1"), Holds); 7],
                vec![(Fresh("w2"), Staged)],
                vec![(Back("w2"), Holds); 5],
            ]
            .concat(),
            Back("w2"),
            declined(),
        ),
    ];
    let mut wrong = Vec::new();
    for (n, (lost, last, counted)) in rows.into_iter().enumerate() {
        let after = after_losses(&lost, last).await;
        if after != counted {
            wrong.push(format!("row {n}: {after:?}, not {counted:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A heartbeat listing `keys` as held.
fn heartbeat(keys: &[&str]) -> WorkerMessage {
    let resumable_keys = keys.iter().map(|&k| k.to_owned()).collect();
    let beat = Heartbeat {
        resumable_keys,
        ..Default::default()
    };
    let msg = Some(worker_message::Msg::Heartbeat(beat));
    WorkerMessage { msg }
}

/// The build w1 took back by key and resumed, its run `finished` or not,
/// on a session that lives on, until a heartbeat leaves its key out, its
/// client gone and the build `cancelled` before that or not: its genuine
/// losses and losses in transport once requeued, and once taken fresh by
/// w1 back on a new session.
async fn unlisted(finished: bool, cancelled: bool) -> [(u32, u32); 2] {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let w1 = register(&state, "w1", &["k1"]);
    let replay = Arc::new(Replay::default());
    let client = replay.subscribe().await;
    state.queue.lock().await.push_back(job(replay.clone()));
    let j1 = state.take_job_by_key(w1.id).await.expect("not held");
    let router = Router::default();
    let in_rx = router.register(&j1.id);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (to_hub, rx) = mpsc::channel(8);
    let routes = route_loop(rx, router.clone(), Arc::default(), state.clone(), w1.id);
    tokio::spawn(routes);
    let sess = Arc::new(WorkerSession::new());
    let session = (w1.id, "w1".to_owned());
    let supervised = supervise_job(state.clone(), j1, router, out_tx, in_rx, sess, session);
    tokio::spawn(supervised);
    // A heartbeat from before the Resumed tells nothing of the build.
    to_hub.send(heartbeat(&[])).await.unwrap();
    let build_id = "j1".into();
    let msg = Some(worker_message::Msg::Resumed(Resumed { build_id, finished }));
    to_hub.send(WorkerMessage { msg }).await.unwrap();
    let requeued = || state.metrics.requeued.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(requeued(), 0, "requeued before a heartbeat after it");
    to_hub.send(heartbeat(&["k1"])).await.unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;
    // Another build of the key, handed to w1 as held: still listed.
    state.queue.lock().await.push_back(job(Arc::default()));
    let again = state.take_job_by_key(w1.id).await;
    assert!(again.is_some(), "the key not held again");
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(requeued(), 0, "requeued while listed");
    if cancelled {
        drop(client);
        tokio::time::sleep(Duration::from_secs(15)).await;
        let mut sent = Vec::new();
        while let Ok(Ok(m)) = out_rx.try_recv() {
            sent.extend(m.msg);
        }
        let cancel = matches!(sent.last(), Some(hub_message::Msg::Cancel(_)));
        assert!(cancel, "the build was not cancelled");
    }
    to_hub.send(heartbeat(&[])).await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(requeued(), 1, "not requeued (cancelled: {cancelled})");
    let queue = state.queue.lock().await;
    let lost = queue.front().map(|j| (j.attempts, j.transport_losses));
    drop(queue);
    let _client = replay.subscribe().await;
    let back = register(&state, "w1", &[]);
    let taken = take(&state, &back, false).await.expect("not taken");
    let after = (taken.attempts, taken.transport_losses);
    [lost.expect("not queued"), after]
}

/// A worker that resumed a build and later leaves its key out of a
/// heartbeat no longer has it: the build is requeued at once, though the
/// session lives on, and the next dispatch starts it over. A started run
/// so ended is a genuine loss, a finished one's result lost in transport,
/// each counted once. Before a heartbeat after the Resumed, and while
/// heartbeats list it, taken by key again or not, nothing changes. A
/// build cancelled when its client left is requeued too.
#[tokio::test(start_paused = true)]
async fn a_resumed_build_its_worker_stops_listing_is_requeued() {
    assert_eq!(unlisted(false, false).await, [(1, 0); 2], "unfinished run");
    assert_eq!(unlisted(true, false).await, [(0, 1); 2], "finished run");
    assert_eq!(unlisted(false, true).await, [(1, 0); 2], "cancelled");
}

/// A key a worker session lists as held is honoured once: no second
/// build of it goes to the session until a heartbeat lists the key
/// again. A listed key is never read as unlisted, taken or not.
#[tokio::test]
async fn a_held_key_is_honoured_once_per_listing() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let w1 = register(&state, "w1", &["k1"]);
    for _ in 0..3 {
        state.queue.lock().await.push_back(job(Arc::default()));
    }
    assert!(state.take_job_by_key(w1.id).await.is_some());
    let twice = state.take_job_by_key(w1.id).await;
    assert!(twice.is_none(), "one held build handed out twice");
    let (to_hub, rx) = mpsc::channel(1);
    to_hub.try_send(heartbeat(&["k1"])).unwrap();
    drop(to_hub);
    route_loop(rx, Router::default(), Arc::default(), state.clone(), w1.id).await;
    let again = state.take_job_by_key(w1.id).await;
    assert!(again.is_some(), "listed again by a heartbeat, not honoured");
    assert!(
        !state.unlisted(w1.id, "k1", 0),
        "a listed key read as unlisted"
    );
}
