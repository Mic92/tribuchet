//! A worker's session() as deployed: its Control and its Session, each a
//! connection of its own to a hub on the loopback.

use std::net::SocketAddr;
use std::os::fd::BorrowedFd;
use std::sync::Mutex;

use rustix::net::sockopt::{socket_keepalive, tcp_keepidle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use super::*;
use crate::proto::worker_hub_server::{WorkerHub, WorkerHubServer};

type Out = mpsc::Sender<Result<HubMessage, Status>>;

/// What the hub saw of a Session: the session its worker's Control named
/// (None: no Control yet), the Session's, and the TCP keepalive of the
/// worker's end of the Session's connection (Linux only).
type Seen = (Option<Vec<u8>>, Vec<u8>, Option<(bool, Duration)>);

/// A hub that tells the test what it saw once the worker's Session has
/// registered.
struct Pair {
    control: Mutex<Option<Vec<u8>>>,
    seen: mpsc::UnboundedSender<Seen>,
    /// The streams' senders, so that the hub ends neither.
    held: Mutex<Vec<Out>>,
}

impl Pair {
    /// The Register `request` opens with, and a stream the hub holds open.
    async fn open(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<(Register, ReceiverStream<Result<HubMessage, Status>>), Status> {
        let first = request.into_inner().message().await?;
        let Some(WorkerMessage {
            msg: Some(worker_message::Msg::Register(r)),
        }) = first
        else {
            return Err(Status::invalid_argument("first message must be Register"));
        };
        let (tx, rx) = mpsc::channel(64);
        self.held.lock().unwrap().push(tx);
        Ok((r, ReceiverStream::new(rx)))
    }
}

#[tonic::async_trait]
impl WorkerHub for Pair {
    type ControlStream = ReceiverStream<Result<HubMessage, Status>>;
    type SessionStream = ReceiverStream<Result<HubMessage, Status>>;

    async fn control(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        let (r, stream) = self.open(request).await?;
        *self.control.lock().unwrap() = Some(r.session);
        Ok(Response::new(stream))
    }

    async fn session(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        let worker_end = request.remote_addr();
        let (r, stream) = self.open(request).await?;
        let control = self.control.lock().unwrap().clone();
        let kept = worker_end.and_then(keepalive);
        let _ = self.seen.send((control, r.session, kept));
        Ok(Response::new(stream))
    }
}

/// SO_KEEPALIVE and TCP_KEEPIDLE of this process's socket bound to `addr`:
/// on the loopback the worker's end of a connection is one of ours.
fn keepalive(addr: SocketAddr) -> Option<(bool, Duration)> {
    for entry in fs::read_dir("/proc/self/fd").ok()?.flatten() {
        let Ok(n) = entry.file_name().to_string_lossy().parse() else {
            continue;
        };
        // SAFETY: open when listed; one closed since fails the calls below.
        let fd = unsafe { BorrowedFd::borrow_raw(n) };
        let local = rustix::net::getsockname(fd).ok();
        if local.and_then(|a| SocketAddr::try_from(a).ok()) == Some(addr) {
            return Some((socket_keepalive(fd).ok()?, tcp_keepidle(fd).ok()?));
        }
    }
    None
}

/// session() opens its Control, then its Session, and names both by the
/// same session, which is not empty. The test ends when the Session has
/// registered, when session() returns, or after a HEARTBEAT: a worker
/// talks to the hub within one. On Linux the worker's end of the Session
/// keeps its idle path open by TCP keepalive after a HEARTBEAT.
#[tokio::test]
async fn a_session_opens_its_control_then_its_session_named_alike() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (seen_tx, mut seen) = mpsc::unbounded_channel();
    let pair = Pair {
        control: Mutex::default(),
        seen: seen_tx,
        held: Mutex::default(),
    };
    tokio::spawn(
        Server::builder()
            .add_service(WorkerHubServer::new(pair))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let opts = format!("hub = \"http://{addr}\"\nauth = \"tailscale\"");
    let opts: WorkerConfig = toml::from_str(&opts).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    let opened = async {
        tokio::select! {
            r = session(&opts, &ctx) => panic!("the session ended: {r:?}"),
            p = seen.recv() => p.unwrap(),
        }
    };
    let opened = tokio::time::timeout(chunkio::HEARTBEAT, opened).await;
    let Ok((control, session_id, kept)) = opened else {
        panic!("no Session within a heartbeat");
    };
    if cfg!(target_os = "linux") {
        assert_eq!(
            kept,
            Some((true, chunkio::HEARTBEAT)),
            "(SO_KEEPALIVE, idle)"
        );
    }
    assert!(!session_id.is_empty(), "the Session names no session");
    assert_eq!(
        control,
        Some(session_id),
        "(the Control's session, the Session's)"
    );
}
