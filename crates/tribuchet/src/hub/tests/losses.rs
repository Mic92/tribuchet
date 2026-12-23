//! Which requeues count against MAX_JOB_ATTEMPTS.

use super::*;

/// Supervise `job` on a session of w1 that is gone when the assignment
/// is sent: the send fails, so the worker never got the build.
async fn never_sent(state: &Arc<HubState>, job: Job) {
    let w1 = register(state, "w1", &[]);
    let session = (w1.id, w1.caps.name.clone());
    drop(w1);
    let router = Router::default();
    let in_rx = router.register(&job.id);
    let (out_tx, out_rx) = mpsc::channel(64);
    drop(out_rx);
    router.close_all();
    let sess = Arc::new(WorkerSession::new());
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess, session).await;
}

/// A session that dies before the assignment is sent costs the build
/// nothing, however often that happens.
#[tokio::test]
async fn an_assignment_never_sent_is_not_counted() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let other = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    let mut job = job(1, replay);
    for _ in 0..=MAX_JOB_ATTEMPTS {
        never_sent(&state, job).await;
        let requeued = state.take_job(&caps("w2"), other.id).await;
        job = requeued.expect("failed by an assignment never sent");
    }
    assert_eq!(job.attempts, 0, "unsent assignments were counted");
}

/// Nor does it fail a build that has used up its counted requeues.
#[tokio::test]
async fn an_assignment_never_sent_fails_no_build_at_the_cap() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let other = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    let mut job = job(1, replay);
    let mut w1 = register(&state, "w1", &[]);
    for _ in 0..MAX_JOB_ATTEMPTS {
        lose_session(&state, job, w1).await;
        w1 = register(&state, "w1", &["k1"]);
        let resumed = state.take_job_by_key(w1.id).await;
        job = resumed.expect("not handed back to its worker");
    }
    assert_eq!(job.attempts, MAX_JOB_ATTEMPTS);
    never_sent(&state, job).await;
    assert!(
        state.take_job(&caps("w2"), other.id).await.is_some(),
        "failed by an unsent assignment"
    );
}

/// A build the hub cannot prepare for a live session (its daemon does
/// not answer) is the hub's own failure, no loss of the worker's: it
/// fails at once, neither counted nor requeued.
#[tokio::test]
async fn an_assignment_the_hub_cannot_prepare_fails_the_build_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = HubState::for_test(Duration::from_secs(30));
    state.daemon_pool = harmonia_store_remote::ConnectionPool::new(
        dir.path().join("no-daemon.sock"),
        harmonia_store_remote::PoolConfig::default(),
    );
    let state = Arc::new(state);
    let input = "/nix/store/00000000000000000000000000000000-input".to_owned();
    state
        .chunks
        .store_recipe(input.clone(), vec![], Arc::default());
    let live = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let mut client = replay.subscribe().await;
    let mut job = job(1, replay);
    job.req.input_paths = vec![input];
    let router = Router::default();
    let in_rx = router.register(&job.id);
    let (out_tx, _out_rx) = mpsc::channel(64);
    let sess = Arc::new(WorkerSession::new());
    let session = (live.id, live.caps.name.clone());
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess, session).await;
    let requeued = state.take_job(&caps("w2"), live.id).await;
    assert!(requeued.is_none(), "requeued after the hub's own failure");
    let ev = client.recv().await.unwrap().unwrap().event;
    assert!(matches!(ev, Some(attach_event::Event::Error(_))), "{ev:?}");
}
