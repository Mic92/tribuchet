//! A worker session's connection as deployed: session_server and
//! session_endpoint.

use std::sync::Mutex;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::watch;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Uri;
use tonic::{Request, Response, Status, Streaming};
use tower::service_fn;

use super::*;
use crate::proto::worker_hub_client::WorkerHubClient;
use crate::proto::worker_hub_server::{WorkerHub, WorkerHubServer};
use crate::proto::{HubMessage, WorkerMessage};

type ToWorker = mpsc::Receiver<Result<HubMessage, Status>>;

/// A hub that sends its one worker what the test puts on a channel.
struct Hub(Mutex<Option<ToWorker>>);

#[tonic::async_trait]
impl WorkerHub for Hub {
    type ControlStream = ReceiverStream<Result<HubMessage, Status>>;
    type SessionStream = ReceiverStream<Result<HubMessage, Status>>;

    async fn control(
        &self,
        _: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        let to_worker = self.0.lock().unwrap().take();
        let to_worker = to_worker.ok_or_else(|| Status::unavailable("one session"))?;
        Ok(Response::new(ReceiverStream::new(to_worker)))
    }

    async fn session(
        &self,
        _: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        Err(Status::unimplemented("control only"))
    }
}

/// One direction of the link: what `from` reads leaves on `to` in
/// order, while `open`; held meanwhile.
async fn pump(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    mut open: watch::Receiver<bool>,
) {
    let mut buf = vec![0; 1 << 14];
    while let Ok(n @ 1..) = from.read(&mut buf).await {
        if open.wait_for(|open| *open).await.is_err() {
            break;
        }
        if to.write_all(&buf[..n]).await.is_err() {
            break;
        }
    }
}

/// A session whose link stalls for longer than an HTTP/2 keepalive
/// waits for its PONG lives on: neither end PINGs, as a PING would wait
/// behind all its end had sent on a busy link too. The bound on the
/// read ends a form whose session died.
#[tokio::test(start_paused = true)]
async fn a_stalled_link_keeps_its_session() {
    let (to_worker, from_hub) = mpsc::channel(1);
    let (worker_end, a) = tokio::io::duplex(1 << 16);
    let (b, hub_end) = tokio::io::duplex(1 << 16);
    let (open_tx, open) = watch::channel(true);
    let ((a_in, a_out), (b_in, b_out)) = (tokio::io::split(a), tokio::io::split(b));
    tokio::spawn(pump(a_in, b_out, open.clone()));
    tokio::spawn(pump(b_in, a_out, open));
    let hub = WorkerHubServer::new(Hub(Mutex::new(Some(from_hub))));
    tokio::spawn(
        session_server()
            .add_service(hub)
            .serve_with_incoming(tokio_stream::once(Ok::<_, io::Error>(hub_end))),
    );
    let mut end = Some(worker_end);
    let channel = session_endpoint(Endpoint::from_static("http://hub.invalid"))
        .connect_with_connector(service_fn(move |_: Uri| {
            let io = end.take().map(TokioIo::new);
            async move { io.ok_or_else(|| io::Error::other("connected once")) }
        }))
        .await
        .unwrap();
    let control = WorkerHubClient::new(channel)
        .control(tokio_stream::pending())
        .await;
    let mut from_hub = control.unwrap().into_inner();

    open_tx.send(false).unwrap();
    tokio::time::sleep(Duration::from_mins(2)).await;
    open_tx.send(true).unwrap();
    let _ = to_worker.send(Ok(HubMessage::default())).await;
    let read = tokio::time::timeout(Duration::from_mins(1), from_hub.message()).await;
    assert!(
        matches!(read, Ok(Ok(Some(_)))),
        "the session died: {read:?}"
    );
}
