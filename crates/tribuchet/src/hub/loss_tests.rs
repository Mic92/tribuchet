//! Which worker-session losses fail a build.

use super::*;

use state::Replay;

use crate::proto::{BuildRequest, Resumed, Started};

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
async fn lose(state: &Arc<HubState>, job: Job, said: Option<worker_message::Msg>) {
    let router = Router::default();
    let in_rx = router.register(&job.id);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (worker_tx, worker_rx) = mpsc::channel(1);
    if let Some(msg) = said {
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
/// failed it.
async fn requeues(said: impl Fn(u32) -> Option<worker_message::Msg>) -> u32 {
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
            let told = client.recv().await.and_then(Result::ok);
            let told = told.and_then(|e| e.event);
            assert!(
                matches!(told, Some(attach_event::Event::Error(_))),
                "not failed by an error: {told:?}"
            );
            return n;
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

/// A session that ends before its worker said the build started says
/// nothing about the build: such losses have a cap of their own.
#[tokio::test]
async fn losses_before_a_start_fail_a_build_at_the_transport_cap() {
    assert_eq!(requeues(|_| None).await, MAX_TRANSPORT_LOSSES);
}

/// A session that ends after its worker said the build started counts
/// as before, and the losses before a start use up none of those.
#[tokio::test]
async fn losses_after_started_fail_a_build_at_the_attempt_cap() {
    let said = |n: u32| (n >= MAX_JOB_ATTEMPTS).then(started);
    assert_eq!(requeues(said).await, 2 * MAX_JOB_ATTEMPTS);
}

/// A worker that resumed the build holds a run of it.
#[tokio::test]
async fn losses_after_resumed_fail_a_build_at_the_attempt_cap() {
    assert_eq!(requeues(|_| Some(resumed())).await, MAX_JOB_ATTEMPTS);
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
