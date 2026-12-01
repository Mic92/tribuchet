//! A build waiting for room in its session's channel when the session ends.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::timeout;

use super::relay::{WorkerSession, run_job, send};
use super::state::{HubState, Job, Replay};
use super::{WORKER_SILENCE_TIMEOUT, worker_loop};
use crate::proto::{
    AttachEvent, BuildRequest, CancelBuild, Register, RequestJob, SystemCaps, WorkerMessage,
    attach_event, hub_message, worker_message,
};

const SYSTEM: &str = "x86_64-linux";
const OUT: &str = "/nix/store/00000000000000000000000000000000-x";

fn job(replay: Arc<Replay>) -> Job {
    Job {
        id: "j1".into(),
        key: "k1".into(),
        req: BuildRequest {
            system: SYSTEM.into(),
            outputs: [("out".to_string(), OUT.to_string())].into(),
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

/// The silence rule ends a session so that its builds are not pinned.
/// A build whose assignment still waits for room in the session's
/// channel is one of them: its client must hear of it.
#[tokio::test(start_paused = true)]
async fn a_build_waiting_for_room_is_settled_when_its_silent_session_ends() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let replay = Arc::new(Replay::default());
    let mut client = replay.subscribe().await;
    state.queue.lock().await.push_back(job(replay));

    // The worker's connection is up but its loop takes nothing: the
    // channel to it is full and stays full.
    let (out_tx, _out_rx) = mpsc::channel(1);
    let filler = hub_message::Msg::Cancel(CancelBuild::default());
    send(&out_tx, filler).await.unwrap();
    // Its last word asks for one build.
    let (in_tx, in_rx) = mpsc::channel(64);
    in_tx
        .send(WorkerMessage {
            msg: Some(worker_message::Msg::RequestJob(RequestJob { capacity: 1 })),
        })
        .await
        .unwrap();
    let register = Register {
        worker_name: "w".into(),
        caps: vec![SystemCaps {
            system: SYSTEM.into(),
            features: vec![],
        }],
        resumable_keys: vec![],
        max_jobs: 1,
    };
    let session = tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));

    // Each bound only fails a form that would hang.
    let bound = WORKER_SILENCE_TIMEOUT;
    match timeout(bound, client.recv()).await {
        Ok(Some(Ok(AttachEvent {
            event: Some(attach_event::Event::Dispatched(_)),
        }))) => {}
        other => panic!("expected the dispatch, got {other:?}"),
    }
    timeout(bound * 2, session)
        .await
        .expect("the hub ends a silent worker's session")
        .unwrap();
    let told = timeout(bound, client.recv()).await;
    assert!(
        matches!(told, Ok(Some(Ok(_)))),
        "the session ended on the worker's silence, but its build still waits for room: {told:?}"
    );
}

/// An assignment that has room goes out before the build looks at its
/// channel, also when the session has already ended, as it always did.
#[tokio::test]
async fn an_assignment_that_has_room_is_sent_though_its_session_ended() {
    let state = HubState::for_test(Duration::ZERO);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    let job = job(replay);
    // A choice between two ready arms would be random: every round
    // must take the room.
    for round in 0..64 {
        let (out_tx, mut out_rx) = mpsc::channel(64);
        let (in_tx, in_rx) = mpsc::channel(1);
        drop(in_tx);
        let sess = Arc::new(WorkerSession::new());
        let res = run_job(&state, &job, &out_tx, in_rx, sess, &mut false).await;
        assert!(res.is_err(), "round {round}: the session had ended");
        let sent = out_rx.try_recv().ok().and_then(Result::ok);
        assert!(
            matches!(
                sent.and_then(|m| m.msg),
                Some(hub_message::Msg::Assignment(_))
            ),
            "round {round}: the assignment had room and was not sent"
        );
    }
}
