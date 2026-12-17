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

use super::super::relay::verify_set_for_test as verify;
use super::super::state::{HubState, WorkerCaps};
use super::super::submit::AttachSvc;
use super::super::{CapsGuard, Room, Router};
use super::*;
use crate::proto::attach_hub_client::AttachHubClient;
use crate::proto::{
    AttachEvent, BUILDER_RPC, BuildMessage, TmpDirChunk, attach_hub_server, build_message,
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
