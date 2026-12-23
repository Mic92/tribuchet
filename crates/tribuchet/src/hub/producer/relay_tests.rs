//! Producers at the hub once their run reached the client: no fresh run
//! after a loss, and relay_started on a resubmission.

use std::sync::Mutex;

use super::super::super::Admission;
use super::super::super::losses::{self, Dispatch, Run};
use super::super::super::submit::dedupe_key;
use super::*;
use crate::proto::{DECLINE_EXIT_CODE, Need, RequestJob};

/// A producer's request whose client's Nix says `can_local`.
fn request(can_local: Option<bool>) -> BuildRequest {
    BuildRequest {
        can_local,
        ..producer_request()
    }
}

/// The run of `job` reaches its client: its start told the attach a
/// token, with which the attach's RelayStarted is acknowledged.
async fn reach(job: &Job, tx: &mpsc::Sender<BuildMessage>, events: &mut Streaming<AttachEvent>) {
    relay_ready(job, &[5; 16], true).await;
    send_relay_started(tx, &[5; 16]).await;
    let acks = picked(events, 1, ack).await;
    assert_eq!(acks, [[5; 16]], "RelayStarted not acknowledged");
}

/// What a client of a build no longer handed out is told.
#[derive(Clone, Debug, PartialEq)]
enum Verdict {
    Declined,
    Failed(String),
}

/// The client's verdict, once its stream ended; None if none came.
async fn verdict(events: &mut Streaming<AttachEvent>) -> Option<Verdict> {
    let mut verdict = None;
    let read = async {
        while let Ok(Some(ev)) = events.message().await {
            match ev.event {
                Some(Event::ExitCode(DECLINE_EXIT_CODE)) => verdict = Some(Verdict::Declined),
                Some(Event::Error(e)) => verdict = Some(Verdict::Failed(e)),
                _ => {}
            }
        }
    };
    let ended = tokio::time::timeout(Duration::from_secs(5), read).await;
    assert!(ended.is_ok(), "the client's stream did not end");
    verdict
}

fn started(job: &Job) -> worker_message::Msg {
    worker_message::Msg::Started(Started {
        build_id: job.id.clone(),
        run: None,
    })
}

/// How the run of a dispatched producer is lost.
#[derive(Clone, Copy, Debug)]
enum Shape {
    /// Its worker says it no longer has the started run (`losses::lost`).
    Gone,
    /// The session dies with the run started; a fresh take has it.
    TakenAfresh,
    /// The session dies with the run started; its worker, back holding
    /// the key, is handed it and stages it afresh.
    StagedAfresh,
}

const SHAPES: [Shape; 3] = [Shape::Gone, Shape::TakenAfresh, Shape::StagedAfresh];

/// A producer whose client's Nix says `can_local`, its run relayed to the
/// client (RelayStarted acknowledged) or not, lost as `shape`: whether a
/// take after had it, and else the client's verdict.
async fn lose(shape: Shape, can_local: Option<bool>, relay: bool) -> (bool, Option<Verdict>) {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    // Keeps the build servable while the others come and go.
    let _keep = worker(&state);
    let w1 = worker(&state);
    let (tx, mut events) = submit_open(&state, request(can_local)).await;
    let job = state.take_job(&serving_caps(), w1.id).await;
    let job = job.expect("not queued");
    if relay {
        reach(&job, &tx, &mut events).await;
    }
    let again = match shape {
        Shape::Gone => {
            let dispatch = Dispatch {
                sent: true,
                reached: Run::Started,
                ..Dispatch::default()
            };
            let session = (w1.id, w1.caps.name.clone());
            // Settled at the loss, or requeued for a later take.
            let requeued = losses::lost(&state, job, &dispatch, true, session).await;
            let again = requeued.is_some();
            if let Some(job) = requeued {
                state.requeue(job).await;
            }
            again
        }
        Shape::TakenAfresh => {
            let w2 = worker(&state);
            let said = vec![started(&job)];
            dispatch(&state, job, w1, said).await;
            state.take_job(&serving_caps(), w2.id).await.is_some()
        }
        Shape::StagedAfresh => {
            let (back, key) = (worker(&state), job.key.clone());
            let said = vec![started(&job)];
            dispatch(&state, job, w1, said).await;
            let keys = HashSet::from([key]);
            state.held.lock().unwrap().insert(back.id, keys);
            let j = state.take_job_by_key(&serving_caps(), back.id).await;
            let j = j.expect("not handed back by key");
            let need = worker_message::Msg::Need(Need {
                build_id: j.id.clone(),
                ..Need::default()
            });
            let sent = dispatch(&state, j, back, vec![need]).await;
            let again = !state.queue.lock().await.is_empty();
            if relay && !again {
                let cancelled = sent
                    .iter()
                    .any(|m| matches!(m, hub_message::Msg::Cancel(_)));
                assert!(cancelled, "{can_local:?}: no cancel sent");
            }
            again
        }
    };
    drop(tx);
    if again {
        return (true, None);
    }
    (false, verdict(&mut events).await)
}

/// After the hub acknowledged RelayStarted, a loss of the producer's run
/// in any shape leads to no fresh run: a client whose Nix builds it is
/// declined (222), one whose Nix cannot or did not say is failed, told
/// why, and nothing is requeued. Positive control: the same losses
/// without RelayStarted are run again under the loss policy.
#[tokio::test(start_paused = true)]
async fn a_relayed_producer_lost_is_never_dispatched_again() {
    let failed = Some(Verdict::Failed(RELAYED_LOST.to_owned()));
    for shape in SHAPES {
        for (can_local, want) in [
            (Some(true), Some(Verdict::Declined)),
            (Some(false), failed.clone()),
            (None, failed.clone()),
        ] {
            let got = lose(shape, can_local, true).await;
            assert_eq!(got, (false, want), "{shape:?} {can_local:?}");
        }
        let control = lose(shape, Some(false), false).await;
        assert!(control.0, "{shape:?} without RelayStarted: not run again");
    }
}

/// A hub restart: the attach resubmits carrying relay_started, which the
/// new hub never saw acknowledged. No fresh take has the build; the worker
/// holding its key (that of the submission before RelayStarted) resumes
/// it. Positive control: without relay_started a fresh take has it.
#[tokio::test(start_paused = true)]
async fn a_relayed_producer_after_a_hub_restart_is_only_resumed() {
    let failed = Verdict::Failed(RELAYED_LOST.to_owned());
    for (can_local, want) in [(Some(true), Verdict::Declined), (Some(false), failed)] {
        let resubmitted = BuildRequest {
            relay_started: true,
            ..request(can_local)
        };
        let state = Arc::new(HubState::for_test(Duration::ZERO));
        let w = worker(&state);
        let (tx, mut events) = submit_open(&state, resubmitted.clone()).await;
        let taken = state.take_job(&serving_caps(), w.id).await;
        assert!(taken.is_none(), "{can_local:?}: taken afresh");
        drop(tx);
        assert_eq!(verdict(&mut events).await, Some(want), "{can_local:?}");

        let state = Arc::new(HubState::for_test(Duration::ZERO));
        let back = worker(&state);
        let keys = HashSet::from([dedupe_key(&request(can_local), b"")]);
        state.held.lock().unwrap().insert(back.id, keys);
        let _client = submit_open(&state, resubmitted).await;
        let resumed = state.take_job_by_key(&serving_caps(), back.id).await;
        assert!(resumed.is_some(), "{can_local:?}: not resumed by key");
    }
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let w = worker(&state);
    let _client = submit_open(&state, request(Some(false))).await;
    let taken = state.take_job(&serving_caps(), w.id).await;
    assert!(taken.is_some(), "without relay_started: not taken afresh");
}

/// Only a producer's run is relayed: a request of another build saying
/// its run reached the client is refused, not taken as relayed.
#[tokio::test(start_paused = true)]
async fn a_request_not_a_producers_saying_its_run_reached_the_client_is_refused() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let _w = worker(&state);
    let req = BuildRequest {
        required_features: Vec::new(),
        relay_started: true,
        ..producer_request()
    };
    let refused = try_submit_open(&state, req).await.err();
    let refused = refused.map(|s| (s.code(), s.message().to_owned()));
    let want = (tonic::Code::InvalidArgument, NOT_RELAYED.to_owned());
    assert_eq!(refused, Some(want), "the refusal");
    assert!(state.queue.lock().await.is_empty(), "queued");
}

/// A relayed resubmission's client whose Nix did not say is one that
/// cannot build it: where the hub cannot carry the build, it fails, told
/// why, as one whose Nix said it can is declined. Positive control: the
/// same client before its run reached it is declined.
#[tokio::test(start_paused = true)]
async fn a_relayed_resubmission_unsaid_fails_where_the_hub_cannot_carry_it() {
    let failed = Verdict::Failed("the hub's error".into());
    for (can_local, relayed, want) in [
        (None, true, failed),
        (Some(true), true, Verdict::Declined),
        (None, false, Verdict::Declined),
    ] {
        let state = Arc::new(HubState::for_test(Duration::ZERO));
        let back = worker(&state);
        let keys = HashSet::from([dedupe_key(&request(can_local), b"")]);
        state.held.lock().unwrap().insert(back.id, keys);
        let req = BuildRequest {
            relay_started: relayed,
            ..request(can_local)
        };
        let (tx, mut events) = submit_open(&state, req).await;
        let job = state.take_job_by_key(&serving_caps(), back.id).await;
        let job = job.expect("not handed back by key");
        let kept = losses::give_up(&state, job, "the hub's error".into(), false).await;
        assert!(kept.is_none(), "kept");
        drop(tx);
        let got = verdict(&mut events).await;
        assert_eq!(got, Some(want), "{can_local:?} relayed {relayed}");
    }
}

/// lost_relayed, finding a run that did not reach the client, ends it at
/// once, not only at a later requeue: a RelayStarted naming it is not
/// counted in between.
#[tokio::test(start_paused = true)]
async fn a_loss_not_relayed_ends_the_run_at_once() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let w = worker(&state);
    let (_tx, _events) = submit_open(&state, producer_request()).await;
    let job = state.take_job(&serving_caps(), w.id).await.unwrap();
    relay_ready(&job, &[5; 16], true).await;
    let job = lost_relayed(&state, job, "gone").await.expect("settled");
    assert!(
        !job.replay.relay_started_by(&[5; 16]),
        "the lost run's RelayStarted counted before its requeue"
    );
}

/// A session serving producers with an idle slot, whose worker declared
/// a build timeout.
fn limited(state: &Arc<HubState>) -> CapsGuard {
    let caps = serving_caps();
    let mut admission = Admission::default();
    admission.declare(&RequestJob {
        capacity: 2,
        assignments: Some(0),
        free_slots: Some(1),
    });
    let admission = Arc::new(Mutex::new(admission));
    let room = Room::new(admission, caps.clone(), &Router::default(), None, None);
    let seat = CapsGuard::new(state.clone(), caps, room);
    let limit = Some(Duration::from_secs(600));
    state.build_timeouts.lock().unwrap().insert(seat.id, limit);
    seat
}

/// A relayed producer whose run was lost, taken afresh by a session with
/// a build timeout: the take begins its key's hold there, and settling it
/// with no fresh run ends that hold, so another goal's build of the key
/// is not held for it.
#[tokio::test(start_paused = true)]
async fn a_relayed_producer_lost_at_a_fresh_take_leaves_no_hold() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    // Keeps the build servable while the others come and go.
    let _keep = worker(&state);
    let w1 = worker(&state);
    let (tx, mut events) = submit_open(&state, request(Some(false))).await;
    let job = state.take_job(&serving_caps(), w1.id).await;
    let job = job.expect("not queued");
    reach(&job, &tx, &mut events).await;
    let said = vec![started(&job)];
    dispatch(&state, job, w1, said).await;
    let (back, other) = (limited(&state), limited(&state));
    let taken = state.take_job(&serving_caps(), back.id).await;
    assert!(taken.is_none(), "a relayed producer was run afresh");
    assert!(state.queue.lock().await.is_empty(), "not taken");
    let next = BuildRequest {
        attach_id: vec![8; 16],
        ..request(Some(false))
    };
    let _client = submit_open(&state, next).await;
    let taken = state.take_job(&serving_caps(), other.id).await;
    assert!(taken.is_some(), "its key still held");
    drop(tx);
}
