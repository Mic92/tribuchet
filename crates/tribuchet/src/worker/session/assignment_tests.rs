//! The assignments a session declares with its capacity (#269), on the
//! session's two streams.

use std::io;
use std::sync::Mutex;
use std::time::Instant;

use hyper_util::rt::TokioIo;
use tonic::transport::{Server, Uri};
use tonic::{Request, Response, Status, Streaming};
use tower::service_fn;

use super::*;
use crate::proto::worker_hub_server::{WorkerHub, WorkerHubServer};
use crate::worker::resume::{FinishedBuild, Usage};

type ToWorker = mpsc::Receiver<Result<HubMessage, Status>>;

/// A hub that sends its one worker what the test puts on a channel.
struct Hub(Mutex<Option<ToWorker>>);

#[tonic::async_trait]
impl WorkerHub for Hub {
    type ControlStream = ReceiverStream<Result<HubMessage, Status>>;
    type SessionStream = ReceiverStream<Result<HubMessage, Status>>;

    async fn control(
        &self,
        r: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        self.session(r).await
    }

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

/// The session's next message that `pick` takes, within 10 s.
async fn next<T>(
    rx: &mut mpsc::Receiver<WorkerMessage>,
    pick: impl Fn(worker_message::Msg) -> Option<T>,
) -> T {
    loop {
        let m = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        if let Some(t) = m.expect("no such message").unwrap().msg.and_then(&pick) {
            return t;
        }
    }
}

/// Each capacity declaration carries the number of assignments the
/// session has received, those the worker refuses among them: the
/// hub counts each one it sent.
#[tokio::test]
async fn a_declaration_counts_the_assignments_received() {
    let dir = tempfile::tempdir().unwrap();
    // Two agents, two slots (#318): none runs a build here.
    let agents = vec![dir.path().join("1.sock"), dir.path().join("2.sock")];
    let ctx = WorkerCtx::for_test(dir.path(), 2, agents).unwrap();
    let (to_worker, from_hub) = mpsc::channel(64);
    let mut inbound = hub_stream(from_hub).await;
    let (_to_bulk, from_bulk) = mpsc::channel(1);
    let mut bulk_in = hub_stream(from_bulk).await;
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (bulk, _bulk_rx) = mpsc::channel(64);
    let bulk = chunkio::Bulk(bulk);
    let mut active = HashMap::new();
    let build_timeout = Some(Duration::from_mins(1));
    let streams = (&mut inbound, &mut bulk_in);
    let session = session_loop(streams, &mut active, &out_tx, &bulk, &ctx, build_timeout);
    let declared = |m| match m {
        worker_message::Msg::RequestJob(r) => Some(r),
        _ => None,
    };
    let answered = |m| match m {
        worker_message::Msg::Need(_) | worker_message::Msg::Result(_) => Some(()),
        _ => None,
    };
    let send = |m| to_worker.send(Ok(HubMessage { msg: Some(m) }));
    let counts = async {
        // Two free slots and one lookahead, nothing received yet.
        let at_start = next(&mut out_rx, declared).await;
        assert_eq!((at_start.capacity, at_start.assignments), (3, Some(0)));
        assert_eq!(at_start.free_slots, Some(2), "the lookahead told as a slot");
        // A cancel is no assignment: the counts below stay as they are.
        let cancel = hub_message::Msg::Cancel(CancelBuild::default());
        send(cancel).await.unwrap();
        for n in 1..=3 {
            // Without a build id it is refused before any staging,
            // so the test needs no nix-daemon.
            let a = hub_message::Msg::Assignment(BuildAssignment::default());
            send(a).await.unwrap();
            next(&mut out_rx, answered).await;
            let after = next(&mut out_rx, declared).await;
            assert_eq!(after.assignments, Some(n), "after {n} assignments");
        }
        // This one the worker accepts for staging. It answers with
        // a Need, or without a nix-daemon with a failed Result.
        let a = hub_message::Msg::Assignment(BuildAssignment {
            build_id: "0".repeat(32),
            builder: "/bin/sh".into(),
            tmp_dir_in_sandbox: "/build".into(),
            ..Default::default()
        });
        send(a).await.unwrap();
        next(&mut out_rx, answered).await;
        let after = next(&mut out_rx, declared).await;
        assert_eq!(after.assignments, Some(4), "the staged one was not counted");
    };
    tokio::select! {
        r = session => panic!("the session ended: {r:?}"),
        () = counts => {}
    }
}

/// An assignment for a build the worker holds under its key is
/// resumed, not staged, its Resumed naming the run held. It is counted
/// like any other: the hub counts it as sent.
async fn resumed_is_counted(finished: bool) {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]).unwrap();
    let finished = finished.then(|| FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir: dir.path().into(),
        finished_at: Instant::now(),
        handoff_expired: false,
    });
    let held = Some(RunId { epoch: 1, seq: 1 });
    let ids = (String::new(), held);
    ResumableBuild::insert_run(&ctx, "k".into(), ids, dir.path().into(), finished);
    let (to_worker, from_hub) = mpsc::channel(64);
    let mut inbound = hub_stream(from_hub).await;
    let (_to_bulk, from_bulk) = mpsc::channel(1);
    let mut bulk_in = hub_stream(from_bulk).await;
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (bulk, _bulk_rx) = mpsc::channel(64);
    let bulk = chunkio::Bulk(bulk);
    let mut active = HashMap::new();
    let streams = (&mut inbound, &mut bulk_in);
    let session = session_loop(streams, &mut active, &out_tx, &bulk, &ctx, None);
    let by_key = hub_message::Msg::Assignment(BuildAssignment {
        dedupe_key: "k".into(),
        ..Default::default()
    });
    let by_key = HubMessage { msg: Some(by_key) };
    let counted = async {
        to_worker.send(Ok(by_key)).await.unwrap();
        let resumed = |m| match m {
            worker_message::Msg::Resumed(r) => Some(r.run),
            _ => None,
        };
        let run = next(&mut out_rx, resumed).await;
        assert_eq!(run, held, "the run Resumed names");
        let declared = next(&mut out_rx, |m| match m {
            worker_message::Msg::RequestJob(r) => Some(r.assignments),
            _ => None,
        });
        assert_eq!(declared.await, Some(1), "the resumed one was not counted");
    };
    tokio::select! {
        r = session => panic!("the session ended: {r:?}"),
        () = counted => {}
    }
}

/// The held build is still running.
#[tokio::test]
async fn a_resumed_assignment_is_counted() {
    resumed_is_counted(false).await;
}

/// The held build has finished and awaits delivery.
#[tokio::test]
async fn a_resumed_assignment_of_a_finished_build_is_counted() {
    resumed_is_counted(true).await;
}
