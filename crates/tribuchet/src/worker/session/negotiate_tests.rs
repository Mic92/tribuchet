//! The session loop while a build negotiates with the nix-daemon.

use std::io;
use std::sync::Mutex;

use hyper_util::rt::TokioIo;
use tokio::time::Instant;
use tonic::transport::{Server, Uri};
use tonic::{Request, Response, Status, Streaming};
use tower::service_fn;

use super::*;
use crate::proto::TmpDirArchive;
use crate::proto::worker_hub_server::{WorkerHub, WorkerHubServer};
use crate::worker::build::tests::{Held, STAND_IN, STOOD_DOWN};

type ToWorker = mpsc::Receiver<Result<HubMessage, Status>>;

/// A hub that sends its one worker what the test puts on a channel.
struct Hub(Mutex<Option<ToWorker>>);

#[tonic::async_trait]
impl WorkerHub for Hub {
    type SessionStream = ReceiverStream<Result<HubMessage, Status>>;

    async fn session(
        &self,
        _: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        let to_worker = self.0.lock().unwrap().take();
        let to_worker = to_worker.ok_or_else(|| Status::unavailable("one session"))?;
        Ok(Response::new(ReceiverStream::new(to_worker)))
    }
}

/// A session's stream from such a hub, over a connection in memory.
async fn hub_stream(to_worker: ToWorker) -> Streaming<HubMessage> {
    let (client, server) = tokio::io::duplex(1 << 16);
    tokio::spawn(
        Server::builder()
            .add_service(WorkerHubServer::new(Hub(Mutex::new(Some(to_worker)))))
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
    let mut hub = WorkerHubClient::new(channel);
    let session = hub.session(tokio_stream::pending()).await;
    session.unwrap().into_inner()
}

/// The id of the one build the hub assigns.
const ID: &str = "00000000000000000000000000000000";
/// Two of the loop's heartbeat intervals. On the paused clock a wait
/// this long ends only after the loop has acted on all it was sent.
const WINDOW: Duration = Duration::from_mins(1);
const NONE: [&str; 0] = [];
const CANCELLED: [&str; 1] = ["build cancelled"];

/// The hub and the nix-daemon of one worker session, played by a test.
struct Peers {
    to_worker: mpsc::Sender<Result<HubMessage, Status>>,
    from_worker: mpsc::Receiver<WorkerMessage>,
    /// Each negotiation comes here and is left unanswered.
    daemon: mpsc::UnboundedReceiver<Held>,
}

impl Peers {
    async fn send(&self, m: hub_message::Msg) {
        let m = HubMessage { msg: Some(m) };
        self.to_worker.send(Ok(m)).await.unwrap();
    }

    /// The hub assigns the build.
    async fn assign(&self) {
        let assignment = BuildAssignment {
            build_id: ID.into(),
            builder: "/bin/sh".into(),
            tmp_dir_in_sandbox: "/build".into(),
            ..Default::default()
        };
        self.send(hub_message::Msg::Assignment(assignment)).await;
    }

    async fn cancel(&self) {
        let cancel = CancelBuild {
            build_id: ID.into(),
            ..Default::default()
        };
        self.send(hub_message::Msg::Cancel(cancel)).await;
    }

    /// The next negotiation to reach the daemon. Dropping it is the
    /// daemon failing that negotiation.
    async fn negotiation(&mut self) -> Held {
        let reached = tokio::time::timeout(WINDOW, self.daemon.recv()).await;
        reached.expect("the daemon was not reached").unwrap()
    }

    /// The errors of the builds the worker fails within the window,
    /// during which it must send a heartbeat and nothing else but its
    /// capacity.
    async fn failures(&mut self) -> Vec<String> {
        let start = Instant::now();
        let (mut beat, mut failures) = (false, Vec::new());
        while let Ok(m) = tokio::time::timeout_at(start + WINDOW, self.from_worker.recv()).await {
            match m.unwrap().msg {
                // One sent before the wait began shows nothing.
                Some(worker_message::Msg::Heartbeat(_)) => beat |= Instant::now() > start,
                Some(worker_message::Msg::RequestJob(_)) => {}
                Some(worker_message::Msg::Result(r)) => failures.push(r.error),
                m => panic!("the worker sent {m:?}"),
            }
        }
        assert!(beat, "the loop sent no heartbeat; failures: {failures:?}");
        failures
    }
}

/// Runs a worker's session loop beside `script`, which plays its hub
/// and its nix-daemon.
async fn session_with<S: Future<Output = ()>>(script: impl FnOnce(Peers) -> S) {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]);
    let (stand_in, daemon) = mpsc::unbounded_channel();
    let real = STAND_IN.replace(Some(stand_in));
    let (to_worker, from_hub) = mpsc::channel(64);
    let mut inbound = hub_stream(from_hub).await;
    let (out_tx, from_worker) = mpsc::channel(64);
    let mut active = HashMap::new();
    let session = session_loop(&mut inbound, &mut active, &out_tx, &ctx, Duration::ZERO, 1);
    let peers = Peers {
        to_worker,
        from_worker,
        daemon,
    };
    tokio::select! {
        r = session => panic!("the session ended: {r:?}"),
        () = script(peers) => {}
    }
    STAND_IN.set(real);
}

/// While the daemon leaves a build's negotiation unanswered the loop
/// sends its heartbeats and reads the hub: the build's tmp dir, which
/// does not start a build that has not negotiated, and its cancel.
#[tokio::test(start_paused = true)]
async fn a_stalled_negotiation_leaves_the_loop_reading_the_hub() {
    session_with(|mut peers| async move {
        peers.assign().await;
        let _unanswered = peers.negotiation().await;
        let tmp_dir = hub_message::Msg::TmpDir(TmpDirArchive::eof(ID));
        peers.send(tmp_dir).await;
        assert_eq!(peers.failures().await, NONE, "the build started");
        peers.cancel().await;
        assert_eq!(peers.failures().await, CANCELLED);
    })
    .await;
}

/// The daemon's answer for a build cancelled meanwhile is dropped: the
/// worker reports nothing more of that build.
#[tokio::test(start_paused = true)]
async fn a_negotiation_answered_after_the_cancel_is_dropped() {
    session_with(|mut peers| async move {
        peers.assign().await;
        let negotiation = peers.negotiation().await;
        peers.cancel().await;
        assert_eq!(peers.failures().await, CANCELLED);
        drop(negotiation);
        assert_eq!(peers.failures().await, NONE, "the answer was not dropped");
    })
    .await;
}

/// A build id assigned again is another build, with a negotiation of
/// its own: the first one's answer is dropped, the second one's is the
/// build's.
#[tokio::test(start_paused = true)]
async fn a_negotiation_answers_the_build_it_was_started_for() {
    session_with(|mut peers| async move {
        peers.assign().await;
        let first = peers.negotiation().await;
        peers.assign().await;
        let second = peers.negotiation().await;
        drop(first);
        assert_eq!(peers.failures().await, NONE, "the first answer was taken");
        drop(second);
        assert_eq!(peers.failures().await, [STOOD_DOWN]);
    })
    .await;
}
