//! A lost key's run alone on a worker that declared a build timeout.

use super::*;

use state::Replay;

use crate::proto::{BuildRequest, BuildResult, ChunkFrame, Need, RequestJob, Started, SystemCaps};

/// A declared build timeout; a zero one counts too.
const LIMIT: Option<Duration> = Some(Duration::ZERO);

fn job(n: u32) -> Job {
    Job {
        id: format!("j{n}"),
        key: format!("k{n}"),
        req: BuildRequest {
            system: "x86_64-linux".into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        replay: Arc::new(Replay::default()),
        listing: Mutex::default(),
        attempts: 0,
        transport_losses: 0,
        queued_at: Instant::now(),
        loss: None,
    }
}

/// A session of worker `name` declaring `limit`, holding `keys`.
fn session(state: &Arc<HubState>, name: &str, limit: Option<Duration>, keys: &[&str]) -> CapsGuard {
    let caps = WorkerCaps {
        name: name.into(),
        connected_at: Instant::now(),
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 1,
    };
    let s = CapsGuard::new(state.clone(), caps);
    state.build_timeouts.lock().unwrap().insert(s.id, limit);
    let keys = keys.iter().map(|&k| k.to_owned()).collect();
    state.held.lock().unwrap().insert(s.id, keys);
    s
}

/// Queue builds `ns`, each with a client; the clients.
async fn queue(state: &HubState, ns: &[u32]) -> Vec<impl Sized> {
    let mut clients = vec![];
    for &n in ns {
        let j = job(n);
        clients.push(j.replay.subscribe().await);
        state.queue.lock().await.push_back(j);
    }
    clients
}

async fn take(state: &HubState, s: &CapsGuard) -> Option<Job> {
    state.take_job(&s.caps, s.id).await
}

fn drain(state: &HubState) -> Option<u64> {
    state.residence.lock().unwrap().drain
}

/// A lost key goes only to a limited worker holding nothing; the first
/// busy one that asks while it waits takes nothing new until no lost key
/// waits; one holding a lost key's run takes nothing else until it ends.
#[tokio::test]
async fn a_lost_key_runs_alone_on_a_limited_worker() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let (a, b) = (
        session(&state, "a", LIMIT, &[]),
        session(&state, "b", LIMIT, &[]),
    );
    state.lost.mark("k1");
    let busy = state.dispatched(a.id, &job(9));
    let _c1 = queue(&state, &[1]).await;
    assert!(
        take(&state, &a).await.is_none(),
        "a lost key went to a busy worker"
    );
    assert_eq!(drain(&state), Some(a.id), "no drain");
    let _c23 = queue(&state, &[2, 3]).await;
    assert!(
        take(&state, &a).await.is_none(),
        "a draining worker took a build"
    );
    let alone = (take(&state, &b).await).expect("the lost key not given to an empty worker");
    assert_eq!(alone.key, "k1");
    let running = state.dispatched(b.id, &alone);
    assert!(
        take(&state, &b).await.is_none(),
        "a build went beside the lost key's"
    );
    let next = take(&state, &a).await.map(|j| j.key);
    assert_eq!(next.as_deref(), Some("k2"), "still draining");
    drop(running);
    let next = take(&state, &b).await.map(|j| j.key);
    assert_eq!(
        next.as_deref(),
        Some("k3"),
        "still alone after the run ended"
    );
    drop(busy);
}

/// One session drains at a time, and its end ends the drain.
#[tokio::test]
async fn one_worker_drains_at_a_time_until_its_session_ends() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let (a, c) = (
        session(&state, "a", LIMIT, &[]),
        session(&state, "c", LIMIT, &[]),
    );
    let _busy = (
        state.dispatched(a.id, &job(8)),
        state.dispatched(c.id, &job(9)),
    );
    state.lost.mark("k1");
    let _c1 = queue(&state, &[1]).await;
    assert!(
        take(&state, &a).await.is_none(),
        "a lost key went to a busy worker"
    );
    let _c2 = queue(&state, &[2]).await;
    let next = take(&state, &c).await.map(|j| j.key);
    assert_eq!(
        next.as_deref(),
        Some("k2"),
        "a worker not draining held back"
    );
    assert_eq!(drain(&state), Some(a.id), "a second worker drained");
    drop(a);
    assert_eq!(drain(&state), None, "the drain outlived its session");
}

/// A worker that declared no build timeout takes a lost key as any other,
/// beside its builds: a build there may never end.
#[tokio::test]
async fn an_unlimited_worker_takes_a_lost_key_as_any_other() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let u = session(&state, "u", None, &[]);
    let _busy = state.dispatched(u.id, &job(9));
    state.lost.mark("k1");
    let _c = queue(&state, &[1, 2]).await;
    let lost = take(&state, &u).await.expect("a lost key held back");
    assert_eq!((lost.key.as_str(), drain(&state)), ("k1", None));
    let _running = state.dispatched(u.id, &lost);
    let next = take(&state, &u).await.map(|j| j.key);
    assert_eq!(
        next.as_deref(),
        Some("k2"),
        "an unlimited worker ran it alone"
    );
}

/// Supervise build 1 on a session of worker w1 whose worker said `said`
/// of it and nothing else before it was gone.
async fn run(state: &Arc<HubState>, job: Job, said: Vec<worker_message::Msg>) {
    let router = Router::default();
    let in_rx = router.register(&job.id);
    let (out_tx, _out_rx) = mpsc::channel(64);
    let (worker_tx, worker_rx) = mpsc::channel(8);
    for msg in said {
        worker_tx
            .try_send(WorkerMessage { msg: Some(msg) })
            .unwrap();
    }
    drop(worker_tx);
    route_loop(worker_rx, router.clone(), Arc::default(), state.clone(), 0).await;
    let sess = Arc::new(WorkerSession::new());
    let worker = (u64::MAX, "w1".to_owned());
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker).await;
}

fn started() -> worker_message::Msg {
    let build_id = "j1".into();
    worker_message::Msg::Started(Started { build_id })
}

fn staged() -> worker_message::Msg {
    let build_id = "j1".into();
    worker_message::Msg::Need(Need {
        build_id,
        ..Default::default()
    })
}

fn result(exit_code: i32) -> worker_message::Msg {
    let build_id = "j1".into();
    worker_message::Msg::Result(BuildResult {
        build_id,
        exit_code,
        ..Default::default()
    })
}

/// A started run is lost with no known cause when its worker, holding
/// the build, stages it afresh, or is back without it.
#[tokio::test]
async fn a_started_run_ended_without_a_cause_marks_its_key() {
    for by_key in [true, false] {
        let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
        let j = job(1);
        let _client = j.replay.subscribe().await;
        run(&state, j, vec![started()]).await;
        assert!(!state.lost.has("k1"), "marked while its run may go on");
        let keys: &[&str] = if by_key { &["k1"] } else { &[] };
        let w1 = session(&state, "w1", None, keys);
        let j = if by_key {
            state.take_job_by_key(w1.id).await
        } else {
            take(&state, &w1).await
        };
        let j = losses::settle(&state, j.expect("not requeued"), "w1", by_key).await;
        let j = j.expect("given up");
        if by_key {
            assert!(!state.lost.has("k1"), "marked while held by key");
            run(&state, j, vec![staged()]).await;
        }
        assert!(state.lost.has("k1"), "by key {by_key}: not marked");
    }
}

/// An outcome lifts the mark, failed or built.
#[tokio::test]
async fn an_outcome_lifts_the_mark() {
    for code in [1, 0] {
        let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
        let j = job(1);
        let _client = j.replay.subscribe().await;
        state.lost.mark("k1");
        let mut said = vec![started(), result(code)];
        if code == 0 {
            let build_id = "j1".into();
            let end = ChunkFrame {
                build_id,
                eof: true,
                ..Default::default()
            };
            said.push(worker_message::Msg::Chunk(end));
        }
        run(&state, j, said).await;
        assert!(!state.lost.has("k1"), "exit {code}: still lost");
    }
}

/// A build a session's worker loop dispatches is held there, alone if its
/// key is lost, until it settles. Each wait is bounded by a minute of the
/// paused clock.
#[tokio::test(start_paused = true)]
async fn a_dispatched_build_is_held_on_its_session_until_it_settles() {
    const BOUND: Duration = Duration::from_secs(60);
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    state.lost.mark("k1");
    let _client = queue(&state, &[1]).await;
    let register = Register {
        worker_name: "w".into(),
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        build_timeout_secs: Some(60),
        ..Default::default()
    };
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (in_tx, in_rx) = mpsc::channel(8);
    let run = tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));
    let ask = worker_message::Msg::RequestJob(RequestJob { capacity: 1 });
    in_tx.send(WorkerMessage { msg: Some(ask) }).await.unwrap();
    let assigned = tokio::time::timeout(BOUND, async {
        while let Some(Ok(m)) = out_rx.recv().await {
            if let Some(hub_message::Msg::Assignment(_)) = m.msg {
                return;
            }
        }
    });
    assert!(assigned.await.is_ok(), "not dispatched");
    let id = *state.worker_caps.lock().unwrap().keys().next().unwrap();
    let held = || state.residence.lock().unwrap().of(id);
    assert_eq!(
        held(),
        (true, true, false),
        "a dispatch not held on its session"
    );
    in_tx
        .send(WorkerMessage {
            msg: Some(result(1)),
        })
        .await
        .unwrap();
    let settled = tokio::time::timeout(BOUND, async {
        while held().0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    assert!(settled.await.is_ok(), "a settled build still held");
    drop(in_tx);
    run.await.unwrap();
}
