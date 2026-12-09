//! Producers at the hub, driving the real HubState through the attach
//! service.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hyper_util::rt::TokioIo;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Streaming;
use tonic::transport::{Channel, Endpoint, Server, Uri};
use tower::service_fn;

use super::super::relay::WorkerSession;
use super::super::relay::verify_set_for_test as verify;
use super::super::state::{HubState, WorkerCaps};
use super::super::submit::AttachSvc;
use super::super::{CapsGuard, Room, Router, route_loop, supervise_job};
use super::*;
use crate::chunkio;
use crate::proto::attach_event::Event;
use crate::proto::attach_hub_client::AttachHubClient;
use crate::proto::{
    AttachEvent, BUILDER_RPC, BuildMessage, RelayStarted, Resumed, Started, TmpDirChunk,
    WorkerMessage, attach_hub_server, build_message, hub_message, worker_message,
};

/// 32-char base32 hash part for synthetic store paths.
const H: &str = "00000000000000000000000000000000";

/// A producer's request from an attach of its own.
fn producer_request() -> BuildRequest {
    BuildRequest {
        system: "x86_64-linux".into(),
        builder: format!("/nix/store/{H}-bash/bin/bash"),
        outputs: [("out".to_owned(), format!("/nix/store/{H}-producer"))].into(),
        tmp_dir_in_sandbox: "/build".into(),
        store_dir: "/nix/store".into(),
        required_features: vec![BUILDER_RPC.into()],
        attach_id: vec![7; 16],
        ..Default::default()
    }
}

/// A worker serving producers' system and feature.
fn serving_caps() -> WorkerCaps {
    WorkerCaps {
        name: "w1".into(),
        connected_at: Instant::now(),
        systems: [(
            "x86_64-linux".to_owned(),
            HashSet::from([BUILDER_RPC.to_owned()]),
        )]
        .into(),
        max_jobs: 1,
    }
}

/// A session of a worker serving producers.
fn worker(state: &Arc<HubState>) -> CapsGuard {
    let caps = serving_caps();
    let room = Room::new(Arc::default(), caps.clone(), &Router::default(), None);
    CapsGuard::new(state.clone(), caps, room)
}

/// A client of the attach service of `state` on a connection of its own.
async fn connect_attach(state: &Arc<HubState>) -> AttachHubClient<Channel> {
    let svc = attach_hub_server::AttachHubServer::new(AttachSvc {
        state: state.clone(),
    });
    let (client, server) = tokio::io::duplex(1 << 16);
    tokio::spawn(
        Server::builder()
            .add_service(svc)
            .serve_with_incoming(tokio_stream::once(Ok::<_, io::Error>(server))),
    );
    let mut client = Some(client);
    let channel = Endpoint::from_static("http://hub.invalid")
        .connect_with_connector(service_fn(move |_: Uri| {
            let io = client.take().map(TokioIo::new);
            async move { io.ok_or_else(|| io::Error::other("connected once")) }
        }))
        .await
        .unwrap();
    AttachHubClient::new(channel)
}

/// Submit `req` on a stream kept open, as an attach does: the sender
/// for what it sends later, and the events it reads.
async fn submit_open(
    state: &Arc<HubState>,
    req: BuildRequest,
) -> (mpsc::Sender<BuildMessage>, Streaming<AttachEvent>) {
    try_submit_open(state, req).await.unwrap()
}

/// `submit_open`, or the hub's refusal.
async fn try_submit_open(
    state: &Arc<HubState>,
    req: BuildRequest,
) -> Result<(mpsc::Sender<BuildMessage>, Streaming<AttachEvent>), tonic::Status> {
    let (tx, rx) = mpsc::channel(8);
    tx.send(BuildMessage {
        msg: Some(build_message::Msg::Request(req)),
    })
    .await
    .unwrap();
    let eof = TmpDirChunk {
        zstd_chunk: Vec::new(),
        eof: true,
    };
    tx.send(BuildMessage {
        msg: Some(build_message::Msg::TmpDir(eof)),
    })
    .await
    .unwrap();
    let mut client = connect_attach(state).await;
    let events = client.build(ReceiverStream::new(rx)).await?;
    Ok((tx, events.into_inner()))
}

/// Another goal's attach submitting the same producer (the same request
/// but its attach_id) never joins its run and never waits on it: each is
/// queued as a build of its own. The same attach again joins its own.
#[tokio::test(start_paused = true)]
async fn another_goal_never_joins_and_never_waits() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let _w = worker(&state);
    let first = producer_request();
    let other = BuildRequest {
        attach_id: vec![8; 16],
        ..first.clone()
    };
    let submitted = |req| tokio::time::timeout(Duration::from_secs(5), submit_open(&state, req));
    let _a = submitted(first.clone()).await.expect("the first waits");
    let _b = submitted(other).await.expect("another goal's waits");
    assert_eq!(state.queue.lock().await.len(), 2, "another goal joined");
    let _again = submitted(first).await.expect("the same attach waits");
    assert_eq!(
        state.queue.lock().await.len(),
        2,
        "the same attach did not join"
    );
}

/// A producer's result carries no output; one that does is refused, one
/// without is delivered. Every other build's result is checked against
/// its requested outputs.
#[tokio::test]
async fn a_producer_result_with_an_output_is_refused() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let w = worker(&state);
    let _c = submit_open(&state, producer_request()).await;
    let job = state.take_job(&serving_caps(), w.id).await.unwrap();
    let out = job.req.outputs["out"].clone();
    assert!(
        verify(vec![out.clone()], &outputs(&job)).is_err(),
        "an output"
    );
    assert!(verify(vec![], &outputs(&job)).is_ok(), "none");
    let mut plain = job;
    plain.req.required_features.clear();
    assert!(verify(vec![out], &outputs(&plain)).is_ok());
    assert!(verify(vec![], &outputs(&plain)).is_err());
}

/// A producer's request without an attach_id (from an attach that
/// relays nothing) is refused before it is queued, naming the cause.
#[tokio::test]
async fn a_producer_without_an_attach_id_is_refused() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let _w = worker(&state);
    let req = BuildRequest {
        attach_id: Vec::new(),
        ..producer_request()
    };
    let refused = try_submit_open(&state, req).await.map(drop).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert_eq!(refused.message(), NO_ATTACH_ID);
    assert!(state.queue.lock().await.is_empty(), "queued");
}

/// Dispatch `job` on a session of worker `w`, whose worker says `said`
/// before the session ends: what the hub sent that worker.
async fn dispatch(
    state: &Arc<HubState>,
    job: Job,
    w: CapsGuard,
    said: Vec<worker_message::Msg>,
) -> Vec<hub_message::Msg> {
    let router = Router::default();
    let in_rx = router.register(&job.id, 0);
    let (worker_tx, worker_rx) = mpsc::channel(8);
    for msg in said {
        worker_tx
            .try_send(WorkerMessage { msg: Some(msg) })
            .unwrap();
    }
    drop(worker_tx);
    route_loop(worker_rx, router.clone(), Arc::default(), state.clone(), 0).await;
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let sess = Arc::new(WorkerSession::new(chunkio::Bulk(mpsc::channel(1).0)));
    let worker = (w.id, w.caps.name.clone());
    drop(w);
    let sess = (sess, Arc::default());
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker).await;
    let mut sent = Vec::new();
    while let Ok(Ok(m)) = out_rx.try_recv() {
        sent.extend(m.msg);
    }
    sent
}

/// The handoff token of the assignment among `sent`.
fn assigned_token(sent: &[hub_message::Msg]) -> Vec<u8> {
    let token = sent.iter().find_map(|m| match m {
        hub_message::Msg::Assignment(a) => Some(a.handoff_token.clone()),
        _ => None,
    });
    token.expect("no assignment")
}

/// Send the attach's RelayStarted naming `token` on its stream `tx`.
async fn send_relay_started(tx: &mpsc::Sender<BuildMessage>, token: &[u8]) {
    let started = RelayStarted {
        handoff_token: token.to_vec(),
    };
    let m = build_message::Msg::RelayStarted(started);
    tx.send(BuildMessage { msg: Some(m) }).await.unwrap();
}

/// The first `n` events `events` brings that `pick` keeps, or fewer if
/// the stream ends or 10 s pass first.
async fn picked<T>(
    events: &mut Streaming<AttachEvent>,
    n: usize,
    pick: impl Fn(Event) -> Option<T>,
) -> Vec<T> {
    let mut got = Vec::new();
    let read = async {
        while let Ok(Some(ev)) = events.message().await {
            got.extend(ev.event.and_then(&pick));
            if got.len() == n {
                return;
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(10), read).await;
    got
}

fn ack(ev: Event) -> Option<Vec<u8>> {
    match ev {
        Event::RelayStartedAck(t) => Some(t),
        _ => None,
    }
}

fn ready(ev: Event) -> Option<RelayReady> {
    match ev {
        Event::RelayReady(r) => Some(r),
        _ => None,
    }
}

/// Every other build's assignment carries no handoff token, and its
/// start tells its clients none.
#[tokio::test(start_paused = true)]
async fn only_a_producers_run_has_a_token() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let w = worker(&state);
    let (_tx, mut events) = submit_open(&state, producer_request()).await;
    let mut job = state.take_job(&serving_caps(), w.id).await.unwrap();
    job.req.required_features.clear();
    let started = worker_message::Msg::Started(Started {
        build_id: job.id.clone(),
        run: None,
    });
    let sent = dispatch(&state, job, w, vec![started]).await;
    assert!(assigned_token(&sent).is_empty(), "a token");
    assert!(picked(&mut events, 1, ready).await.is_empty(), "RelayReady");
}

/// Each dispatch of a producer carries a fresh 16-byte handoff token,
/// which the hub tells its attach (RelayReady) once the worker started
/// the run (fresh) or resumed it (not fresh).
#[tokio::test(start_paused = true)]
async fn relay_ready_is_fresh_for_a_started_run_and_not_for_a_resumed_one() {
    for resumed in [false, true] {
        let state = Arc::new(HubState::for_test(Duration::ZERO));
        let w = worker(&state);
        let (_tx, mut events) = submit_open(&state, producer_request()).await;
        let job = state.take_job(&serving_caps(), w.id).await.unwrap();
        let said = if resumed {
            worker_message::Msg::Resumed(Resumed {
                build_id: job.id.clone(),
                finished: false,
                run: None,
            })
        } else {
            worker_message::Msg::Started(Started {
                build_id: job.id.clone(),
                run: None,
            })
        };
        let token = assigned_token(&dispatch(&state, job, w, vec![said]).await);
        assert_eq!(token.len(), 16, "resumed {resumed}: the token");
        let want = RelayReady {
            handoff_token: token,
            fresh: !resumed,
        };
        let told = picked(&mut events, 1, ready).await;
        assert_eq!(told, [want], "resumed {resumed}: RelayReady");
    }
}

/// RelayStarted counts only with a token of the run current now. One
/// before any was told, or of a run a fresh start replaced (a stale
/// splice's), is not acknowledged; one of the current run, its fresh
/// start's or a resume's, is, and its acknowledgement names it.
#[tokio::test(start_paused = true)]
async fn relay_started_counts_only_for_the_run_current_now() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let w = worker(&state);
    let (tx, mut events) = submit_open(&state, producer_request()).await;
    let job = state.take_job(&serving_caps(), w.id).await.unwrap();
    send_relay_started(&tx, &[1; 16]).await;
    relay_ready(&job, &[2; 16], true).await;
    relay_ready(&job, &[3; 16], true).await;
    send_relay_started(&tx, &[2; 16]).await;
    relay_ready(&job, &[4; 16], false).await;
    send_relay_started(&tx, &[3; 16]).await;
    send_relay_started(&tx, &[4; 16]).await;
    let acks = picked(&mut events, 2, ack).await;
    assert_eq!(acks, [[3; 16], [4; 16]], "the RelayStarted acknowledged");
}

/// A run lost before its RelayStarted was acknowledged (its session died,
/// the build requeued) is current no more: its splice's RelayStarted is
/// not acknowledged, before or after a fresh take, and the fresh run's
/// is.
#[tokio::test(start_paused = true)]
async fn a_lost_runs_relay_started_is_not_acknowledged_after_a_fresh_take() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let (w1, w2) = (worker(&state), worker(&state));
    let (tx, mut events) = submit_open(&state, producer_request()).await;
    let job = state.take_job(&serving_caps(), w1.id).await.unwrap();
    let replay = job.replay.clone();
    let started = worker_message::Msg::Started(Started {
        build_id: job.id.clone(),
        run: None,
    });
    let lost = assigned_token(&dispatch(&state, job, w1, vec![started]).await);
    assert!(
        !replay.relay_started_by(&lost).await,
        "the lost run is current"
    );
    send_relay_started(&tx, &lost).await;
    let fresh = state.take_job(&serving_caps(), w2.id).await;
    let fresh = fresh.expect("not requeued");
    relay_ready(&fresh, &[9; 16], true).await;
    send_relay_started(&tx, &lost).await;
    send_relay_started(&tx, &[9; 16]).await;
    let acks = picked(&mut events, 1, ack).await;
    assert_eq!(acks, [[9; 16]], "the RelayStarted acknowledged");
}

#[path = "relay_tests.rs"]
mod relay_tests;
