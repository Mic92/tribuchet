//! A worker session's bulk on its Session, apart from its Control.

use futures_util::FutureExt as _;

use super::state::Replay;
use super::*;
use crate::chunkio::CHUNK_SIZE;
use crate::proto::{BuildRequest, ChunkFrame, Heartbeat, LogChunk, Need, SystemCaps};

/// A build's control passes its output chunks: it is routed while the
/// build's queue of chunks is full, and read before them.
#[tokio::test]
async fn control_passes_a_full_queue_of_chunks() {
    let router = Router::default();
    let mut inbox = router.register("b");
    for _ in 0..64 {
        let c = ChunkFrame {
            build_id: "b".into(),
            ..Default::default()
        };
        router.route(worker_message::Msg::Chunk(c)).await;
    }
    let log = LogChunk {
        build_id: "b".into(),
        ..Default::default()
    };
    let handed = router.route(worker_message::Msg::Log(log)).now_or_never();
    assert!(handed.is_some(), "the log waits behind the chunks");
    let first = relay::recv(&mut inbox).await.unwrap();
    assert_eq!(relay::msg_name(&first), "Log");
}

/// A queued build whose tmp dir is `chunks` chunks, held by the worker
/// under the key `k<n>`.
fn job(n: usize, chunks: usize) -> Job {
    Job {
        id: format!("b{n}"),
        key: format!("k{n}"),
        req: BuildRequest {
            system: "x86_64-linux".into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::new(vec![0; chunks * CHUNK_SIZE]),
        features: vec![],
        replay: Arc::new(Replay::default()),
        listing: Mutex::default(),
        attempts: 0,
        queued_at: Instant::now(),
    }
}

/// On the paused clock this returns once every task waits.
async fn settled() {
    tokio::time::sleep(Duration::from_secs(5)).await;
}

/// A build's tmp dir goes on the worker's Session once the worker has
/// answered the assignment with a Need, and not before: on the other
/// connection it could overtake the assignment. The Session, unread and
/// full, holds no assignment back: the Control carries them, and no tmp
/// dir. The bound on each read ends a form that sends no second
/// assignment.
#[tokio::test(start_paused = true)]
async fn a_tmp_dir_follows_the_first_need_on_the_session() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let mut clients = Vec::new();
    for j in [job(1, 3), job(2, 0)] {
        clients.push(j.replay.subscribe().await);
        state.queue.lock().await.push_back(j);
    }
    let register = Register {
        worker_name: "w".into(),
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        resumable_keys: vec!["k1".into()],
        ..Default::default()
    };
    let (out_tx, mut from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    let (bulk_tx, mut from_bulk) = mpsc::channel(1);
    let (_to_bulk, bulk_rx) = mpsc::channel(64);
    let (ctl, bulk) = ((out_tx, in_rx), (bulk_tx, bulk_rx));
    tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    settled().await;
    // Before the Need the Session carries the hub's beats alone: reading
    // them frees its one place for anything waiting behind them.
    let wait = Duration::from_secs(5);
    while let Ok(Some(m)) = tokio::time::timeout(wait, from_bulk.recv()).await {
        assert!(m.unwrap().msg.is_none(), "a tmp dir before the Need");
    }
    let need = Need {
        build_id: "b1".into(),
        ..Default::default()
    };
    let need = WorkerMessage {
        msg: Some(worker_message::Msg::Need(need)),
    };
    to_hub.send(need).await.unwrap();
    settled().await;
    let first = from_bulk.try_recv().map(|m| m.unwrap().msg);
    let Ok(Some(hub_message::Msg::TmpDir(t))) = first else {
        panic!("no tmp dir after the Need");
    };
    assert_eq!(t.build_id, "b1");
    // The worker now holds the second build too: the hub assigns it.
    let holds = Heartbeat {
        resumable_keys: vec!["k2".into()],
        ..Default::default()
    };
    let holds = WorkerMessage {
        msg: Some(worker_message::Msg::Heartbeat(holds)),
    };
    to_hub.send(holds).await.unwrap();
    settled().await;

    loop {
        let m = tokio::time::timeout(Duration::from_mins(1), from_hub.recv()).await;
        match m.expect("no second assignment").unwrap().unwrap().msg {
            Some(hub_message::Msg::Assignment(a)) if a.build_id == "b2" => break,
            Some(hub_message::Msg::Assignment(_)) | None => {}
            other => panic!("the hub sent on the Control {other:?}"),
        }
    }
}

/// The hub says something on a worker's Control every HEARTBEAT, so that
/// the worker can take its silence to mean the hub is gone. The bound on
/// each read ends a form that says nothing.
#[tokio::test(start_paused = true)]
async fn the_hub_beats_on_the_control() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let register = Register {
        worker_name: "w".into(),
        ..Default::default()
    };
    let (out_tx, mut from_hub) = mpsc::channel(64);
    let (_to_hub, in_rx) = mpsc::channel(64);
    let (bulk_tx, _from_bulk) = mpsc::channel(1);
    let (_to_bulk, bulk_rx) = mpsc::channel(1);
    let (ctl, bulk) = ((out_tx, in_rx), (bulk_tx, bulk_rx));
    tokio::spawn(worker_loop(state, register, ctl, bulk));
    for _ in 0..2 {
        let m = tokio::time::timeout(2 * chunkio::HEARTBEAT, from_hub.recv()).await;
        let beat = matches!(m, Ok(Some(Ok(HubMessage { msg: None }))));
        assert!(beat, "no beat: {m:?}");
    }
}

/// A worker session ends with its Session: the hub closes the Control and
/// forgets the worker, though the Control is still open. The bound on the
/// wait ends a form that keeps the session until its Control goes silent.
#[tokio::test(start_paused = true)]
async fn a_session_ends_with_its_session_stream() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let register = Register {
        worker_name: "w".into(),
        ..Default::default()
    };
    let (out_tx, mut from_hub) = mpsc::channel(64);
    let (_to_hub, in_rx) = mpsc::channel(64);
    let (bulk_tx, _from_bulk) = mpsc::channel(1);
    let (to_bulk, bulk_rx) = mpsc::channel(1);
    let (ctl, bulk) = ((out_tx, in_rx), (bulk_tx, bulk_rx));
    tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    settled().await;
    drop(to_bulk);
    let closed = async { while from_hub.recv().await.is_some() {} };
    let ended = tokio::time::timeout(Duration::from_mins(1), closed).await;
    assert!(ended.is_ok(), "the Control outlived its Session");
    let known = state.worker_caps.lock().unwrap().len();
    assert_eq!(known, 0, "the hub still knows the worker");
}

type FromHub = mpsc::Receiver<Result<HubMessage, Status>>;

/// A session of a worker that beats on its Control every HEARTBEAT, and
/// on its Session too if `both`: what the hub sends on each.
fn beating_session(state: Arc<HubState>, both: bool) -> (FromHub, FromHub) {
    let register = Register {
        worker_name: "w".into(),
        ..Default::default()
    };
    let (out_tx, from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    let (bulk_tx, from_bulk) = mpsc::channel(64);
    let (to_bulk, bulk_rx) = mpsc::channel(64);
    let (ctl, bulk) = ((out_tx, in_rx), (bulk_tx, bulk_rx));
    tokio::spawn(worker_loop(state, register, ctl, bulk));
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(chunkio::HEARTBEAT);
        loop {
            tick.tick().await;
            let mut sent = to_hub.send(WorkerMessage::default()).await;
            if both {
                sent = sent.and(to_bulk.send(WorkerMessage::default()).await);
            }
            if sent.is_err() {
                break;
            }
        }
    });
    (from_hub, from_bulk)
}

/// The hub beats on a worker's Session as on its Control, and ends a
/// session whose Session says nothing for WORKER_SILENCE_TIMEOUT though
/// its Control beats; one beating on both lives on. The bound on each
/// read ends a form that keeps the session.
#[tokio::test(start_paused = true)]
async fn the_hub_beats_and_ends_a_session_silent_on_its_session() {
    let start = tokio::time::Instant::now();
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let (mut from_hub, mut from_bulk) = beating_session(state.clone(), false);
    let m = tokio::time::timeout(2 * chunkio::HEARTBEAT, from_bulk.recv()).await;
    let beat = matches!(m, Ok(Some(Ok(HubMessage { msg: None }))));
    assert!(beat, "no beat on the Session: {m:?}");
    let closed = async { while from_hub.recv().await.is_some() {} };
    let ended = tokio::time::timeout(2 * WORKER_SILENCE_TIMEOUT, closed).await;
    assert!(ended.is_ok(), "the session outlived its silent Session");
    let lived = start.elapsed();
    let silence = WORKER_SILENCE_TIMEOUT..WORKER_SILENCE_TIMEOUT + chunkio::HEARTBEAT;
    assert!(silence.contains(&lived), "lived {lived:?}");
    let (mut from_hub, _from_bulk) = beating_session(state, true);
    let closed = async { while from_hub.recv().await.is_some() {} };
    let ended = tokio::time::timeout(2 * WORKER_SILENCE_TIMEOUT, closed).await;
    assert!(ended.is_err(), "the session ended though its Session beat");
}

/// A worker serving x86_64-linux, so that a requeued build stays queued.
fn capable_worker(state: &Arc<HubState>) -> CapsGuard {
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: Instant::now(),
        systems: HashMap::from([("x86_64-linux".into(), HashSet::new())]),
        max_jobs: 1,
    };
    CapsGuard::new(state.clone(), caps)
}

/// A dispatch whose Session cannot take its bulk (the tmp dir, at the
/// first Need), its Control alive, lost its session: the build is
/// requeued, and its client is never failed. So does one whose Session
/// takes nothing for WORKER_SILENCE_TIMEOUT.
#[tokio::test(start_paused = true)]
async fn a_bulk_send_that_fails_loses_the_session_not_the_build() {
    for closed in [true, false] {
        let (bulk, unread) = mpsc::channel(1);
        bulk.try_send(Ok(HubMessage::default())).unwrap();
        // The Session's hub-to-worker half is gone, or stuck; nothing else is.
        let unread = (!closed).then_some(unread);
        lose_bulk(bulk).await;
        drop(unread);
    }
}

async fn lose_bulk(bulk: mpsc::Sender<Result<HubMessage, Status>>) {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let _worker = capable_worker(&state);
    let j = job(1, 1);
    let _client = j.replay.subscribe().await;
    let router = Router::default();
    let in_rx = router.register(&j.id);
    let (out_tx, mut from_hub) = mpsc::channel(64);
    let sess = Arc::new(WorkerSession::new(chunkio::Bulk(bulk)));
    let settled = tokio::spawn(supervise_job(
        state.clone(),
        j,
        router.clone(),
        out_tx,
        in_rx,
        sess,
    ));
    let m = tokio::time::timeout(Duration::from_mins(1), from_hub.recv()).await;
    let m = m.ok().flatten().and_then(|m| m.ok()?.msg);
    assert!(
        matches!(m, Some(hub_message::Msg::Assignment(_))),
        "no assignment"
    );
    let need = Need {
        build_id: "b1".into(),
        ..Default::default()
    };
    router.route(worker_message::Msg::Need(need)).await;
    let ended = tokio::time::timeout(2 * WORKER_SILENCE_TIMEOUT, settled).await;
    assert!(ended.is_ok(), "the dispatch outlived its Session");
    let m = &state.metrics;
    let counts = [&m.failed, &m.requeued].map(|c| c.load(Ordering::Relaxed));
    assert_eq!(counts, [0, 1], "failed, requeued");
    assert_eq!(state.queue.lock().await.len(), 1, "not queued");
}

/// A session whose Session's hub-to-worker half closes, its Control and
/// the worker-to-hub half alive, ends at once; its build is requeued, not
/// failed. The bound ends a form that waits for the Session's silence.
#[tokio::test(start_paused = true)]
async fn a_session_whose_bulk_closes_ends() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let j = job(1, 0);
    let _client = j.replay.subscribe().await;
    state.queue.lock().await.push_back(j);
    let register = Register {
        worker_name: "w".into(),
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        resumable_keys: vec!["k1".into()],
        ..Default::default()
    };
    let (out_tx, mut from_hub) = mpsc::channel(64);
    let (_to_hub, in_rx) = mpsc::channel(64);
    let (bulk_tx, from_bulk) = mpsc::channel(64);
    let (_to_bulk, bulk_rx) = mpsc::channel(64);
    let (ctl, bulk) = ((out_tx, in_rx), (bulk_tx, bulk_rx));
    let hub = tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    let assigned = async {
        while let Some(m) = from_hub.recv().await {
            if let Some(hub_message::Msg::Assignment(_)) = m.unwrap().msg {
                return true;
            }
        }
        false
    };
    let assigned = tokio::time::timeout(Duration::from_mins(1), assigned).await;
    assert!(matches!(assigned, Ok(true)), "no assignment");
    drop(from_bulk);
    let ended = tokio::time::timeout(Duration::from_secs(5), hub).await;
    assert!(ended.is_ok(), "the session lives on");
    settled().await;
    let m = &state.metrics;
    let counts = [&m.failed, &m.requeued].map(|c| c.load(Ordering::Relaxed));
    assert_eq!(counts, [0, 1], "failed, requeued");
}
