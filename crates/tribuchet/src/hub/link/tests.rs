//! A worker session's Control and Session, paired by its session.

use std::io;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint, Server, Uri};
use tower::service_fn;

use super::*;
use crate::hub::{HubState, PeerAuth, WorkerSvc};
use crate::proto::worker_hub_client::WorkerHubClient;
use crate::proto::worker_hub_server::WorkerHubServer;

/// A hub on `state` and a client of it, over a connection in memory.
async fn hub(state: &Arc<HubState>) -> WorkerHubClient<Channel> {
    let svc = WorkerSvc {
        state: state.clone(),
        auth: Arc::new(PeerAuth::Mtls),
        pending: Pending::default(),
    };
    let (client, server) = tokio::io::duplex(1 << 16);
    tokio::spawn(
        Server::builder()
            .add_service(WorkerHubServer::new(svc))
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
    WorkerHubClient::new(channel)
}

fn register(worker_name: &str, session: &[u8]) -> WorkerMessage {
    let r = Register {
        worker_name: worker_name.into(),
        session: session.to_vec(),
        ..Register::default()
    };
    WorkerMessage {
        msg: Some(worker_message::Msg::Register(r)),
    }
}

/// A worker predating Control opens its Session alone, its Register naming
/// no session: the hub refuses it, FAILED_PRECONDITION, and serves the
/// next worker, which opens both.
#[tokio::test(start_paused = true)]
async fn a_worker_predating_control_is_refused_and_the_hub_serves_on() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let mut client = hub(&state).await;
    let old = client
        .session(tokio_stream::iter([register("old", &[])]))
        .await;
    let code = old.map(|_| ()).map_err(|s| s.code());
    assert_eq!(code, Err(tonic::Code::FailedPrecondition));
    let (ctl, ctl_rx) = mpsc::channel(1);
    let (bulk, bulk_rx) = mpsc::channel(1);
    ctl.send(register("new", &[1])).await.unwrap();
    bulk.send(register("", &[1])).await.unwrap();
    let _ctl = client.control(ReceiverStream::new(ctl_rx)).await.unwrap();
    let _bulk = client.session(ReceiverStream::new(bulk_rx)).await.unwrap();
    let served = || (state.worker_caps.lock().unwrap().values()).any(|c| c.name == "new");
    for _ in (0..100).take_while(|_| !served()) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(served(), "the next worker was not served");
}

/// A Control naming no session is refused. One whose Session never
/// comes ends once the hub has waited as long as for a silent worker;
/// the bound on the read ends a form that waits on.
#[tokio::test(start_paused = true)]
async fn a_control_without_its_session_ends() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let mut client = hub(&state).await;
    let unnamed = client
        .control(tokio_stream::iter([register("w", &[])]))
        .await;
    let code = unnamed.map(|_| ()).map_err(|s| s.code());
    assert_eq!(code, Err(tonic::Code::InvalidArgument));
    let (ctl, ctl_rx) = mpsc::channel(1);
    ctl.send(register("w", &[1])).await.unwrap();
    let from_hub = client.control(ReceiverStream::new(ctl_rx)).await;
    let mut from_hub = from_hub.unwrap().into_inner();
    let end = tokio::time::timeout(2 * WORKER_SILENCE_TIMEOUT, from_hub.message()).await;
    assert!(
        matches!(end, Ok(Ok(None))),
        "the Control did not end: {end:?}"
    );
}
