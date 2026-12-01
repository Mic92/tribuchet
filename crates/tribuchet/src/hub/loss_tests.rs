//! Which worker-session losses fail or decline a build.

use super::*;

use state::Replay;

use crate::proto::{BuildRequest, BuildResult, DECLINE_EXIT_CODE, Manifest, Resumed, Started};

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
    }
}

/// Supervise `job` on a session whose worker said `said` of the build
/// and nothing else before it was gone.
async fn lose(
    state: &Arc<HubState>,
    job: Job,
    said: impl IntoIterator<Item = worker_message::Msg>,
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
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess).await;
    let first = out_rx.try_recv().ok().and_then(Result::ok);
    assert!(
        matches!(
            first.and_then(|m| m.msg),
            Some(hub_message::Msg::Assignment(_))
        ),
        "the assignment was not sent"
    );
}

/// Lose a build to one session after another, the n-th of which said
/// `said(n)`: the number of losses it was requeued after. The next one
/// ended it with what its client is told last.
async fn requeues(
    said: impl Fn(u32) -> Option<worker_message::Msg>,
) -> (u32, Option<attach_event::Event>) {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let caps = WorkerCaps {
        name: "w1".into(),
        connected_at: Instant::now(),
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 1,
    };
    let worker = CapsGuard::new(state.clone(), caps);
    let replay = Arc::new(Replay::default());
    let mut client = replay.subscribe().await;
    let mut job = job(replay);
    for n in 0..=MAX_TRANSPORT_LOSSES + MAX_JOB_ATTEMPTS {
        lose(&state, job, said(n)).await;
        let Some(requeued) = state.take_job(&worker.caps, worker.id).await else {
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
        requeues(|_| None).await,
        (MAX_TRANSPORT_LOSSES, Some(declined))
    );
}

/// A session that ends after its worker said the build started counts
/// as before, and the losses before a start use up none of those.
#[tokio::test]
async fn losses_after_started_fail_a_build_at_the_attempt_cap() {
    let said = |n: u32| (n >= MAX_JOB_ATTEMPTS).then(started);
    let (n, told) = requeues(said).await;
    assert_eq!(n, 2 * MAX_JOB_ATTEMPTS);
    assert!(failed(told.as_ref()), "not failed by an error");
}

/// A worker that resumed the build may run it still, whatever happens
/// to the session: such losses count in transport.
#[tokio::test]
async fn losses_after_resumed_count_in_transport() {
    let declined = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    assert_eq!(
        requeues(|_| Some(resumed())).await,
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
        "tribuchet: {} worker sessions ended before the build started; declining it\n",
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

/// A dispatch that fails on a live session, before the assignment is
/// out, counts as before.
#[test]
fn a_loss_on_a_live_session_counts_as_an_attempt() {
    let mut job = job(Arc::default());
    let (count, cap) = loss_count(&mut job, false, false);
    *count += 1;
    assert_eq!((job.attempts, cap), (1, MAX_JOB_ATTEMPTS));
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
