//! What a worker's Register reports of its runs, and what it keeps of
//! them once the hub has taken it.

use std::sync::Mutex;
use std::time::Instant;

use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use super::*;
use crate::proto::worker_hub_server::{WorkerHub, WorkerHubServer};
use crate::worker::resume::{FinishedBuild, Usage};

type Out = mpsc::Sender<Result<HubMessage, Status>>;

/// A hub that tells the test each Control's Register once the Session
/// that follows it has opened, and each heartbeat after it, and keeps
/// every stream open.
struct Hub {
    control: Mutex<Option<Register>>,
    seen: mpsc::UnboundedSender<Register>,
    beats: mpsc::UnboundedSender<Heartbeat>,
    held: Mutex<Vec<Out>>,
}

/// A stream's Register, the rest of it, and the hub's end.
type Opened = (
    Register,
    Streaming<WorkerMessage>,
    ReceiverStream<Result<HubMessage, Status>>,
);

impl Hub {
    async fn open(&self, request: Request<Streaming<WorkerMessage>>) -> Result<Opened, Status> {
        let mut rest = request.into_inner();
        let first = rest.message().await?;
        let Some(WorkerMessage {
            msg: Some(worker_message::Msg::Register(r)),
        }) = first
        else {
            return Err(Status::invalid_argument("first message must be Register"));
        };
        let (tx, rx) = mpsc::channel(64);
        self.held.lock().unwrap().push(tx);
        Ok((r, rest, ReceiverStream::new(rx)))
    }
}

#[tonic::async_trait]
impl WorkerHub for Hub {
    type ControlStream = ReceiverStream<Result<HubMessage, Status>>;
    type SessionStream = ReceiverStream<Result<HubMessage, Status>>;

    async fn control(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        let (r, mut rest, stream) = self.open(request).await?;
        *self.control.lock().unwrap() = Some(r);
        let beats = self.beats.clone();
        tokio::spawn(async move {
            while let Ok(Some(m)) = rest.message().await {
                if let Some(worker_message::Msg::Heartbeat(h)) = m.msg {
                    let _ = beats.send(h);
                }
            }
        });
        Ok(Response::new(stream))
    }

    async fn session(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        let (_, _, stream) = self.open(request).await?;
        if let Some(r) = self.control.lock().unwrap().take() {
            let _ = self.seen.send(r);
        }
        Ok(Response::new(stream))
    }
}

/// The Register lists the run held and the run lost; once the hub has
/// taken it, both streams open, the worker keeps no lost run it told:
/// its first heartbeat, sent once the session runs, lists none.
#[tokio::test]
async fn a_register_reports_held_and_lost_runs_and_forgets_those_told() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (seen, mut registered) = mpsc::unbounded_channel();
    let (beats, mut beaten) = mpsc::unbounded_channel();
    let hub = Hub {
        control: Mutex::default(),
        seen,
        beats,
        held: Mutex::default(),
    };
    tokio::spawn(
        Server::builder()
            .add_service(WorkerHubServer::new(hub))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let opts = format!("hub = \"http://{addr}\"\nauth = \"tailscale\"");
    let opts: WorkerConfig = toml::from_str(&opts).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    let (held, lost) = (RunId { epoch: 1, seq: 1 }, RunId { epoch: 1, seq: 2 });
    let fin = FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir: dir.path().into(),
        finished_at: Instant::now(),
        handoff_expired: false,
    };
    let ids = ("b".to_owned(), Some(held));
    ResumableBuild::insert_run(&ctx, "k".into(), ids, dir.path().into(), Some(fin));
    ctx.lost.lock().unwrap().push(lost);
    let reported = async {
        let r = registered.recv().await.unwrap();
        (r, beaten.recv().await.unwrap())
    };
    let reported = async {
        tokio::select! {
            r = session(&opts, &ctx) => panic!("the session ended: {r:?}"),
            r = reported => r,
        }
    };
    let Ok((r, first)) = tokio::time::timeout(chunkio::HEARTBEAT, reported).await else {
        panic!("no Register and heartbeat within a heartbeat");
    };
    let held_keys: Vec<_> = r.held.iter().map(|h| (h.run, h.exit_code)).collect();
    assert_eq!(held_keys, [(Some(held), Some(0))], "the runs held");
    assert_eq!(r.lost, [lost], "the runs lost");
    assert!(first.lost.is_empty(), "a lost run told the hub is kept");
}

/// The run of the result `out` holds next.
fn failed_run(out: &mut mpsc::Receiver<WorkerMessage>) -> Option<RunId> {
    match out.try_recv().ok().and_then(|m| m.msg) {
        Some(worker_message::Msg::Result(r)) => r.run,
        _ => None,
    }
}

/// A heartbeat lists the runs held, started or staging, and those lost.
/// A staging build the hub cancels, and an assignment the worker refuses,
/// fail naming their run.
#[tokio::test]
async fn a_heartbeat_and_a_failure_name_their_runs() {
    let run = |seq| Some(RunId { epoch: 1, seq });
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    let ids = ("b".to_owned(), run(1));
    ResumableBuild::insert_run(&ctx, "k".into(), ids, dir.path().into(), None);
    ctx.lost.lock().unwrap().extend(run(2));
    let (wake, _woken) = mpsc::unbounded_channel();
    let (out_tx, mut out) = mpsc::channel(8);
    let mut active = HashMap::new();
    let staging = BuildAssignment {
        build_id: "0123456789abcdef0123456789abcdef".into(),
        dedupe_key: "s".into(),
        builder: "/bin/sh".into(),
        tmp_dir_in_sandbox: "/build".into(),
        run: run(3),
        ..BuildAssignment::default()
    };
    let (id, key) = (staging.build_id.clone(), staging.dedupe_key.clone());
    handle_assignment(staging, &mut active, &wake, &out_tx, &ctx)
        .await
        .unwrap();
    let Some(worker_message::Msg::Heartbeat(h)) = beat(&active, &ctx).msg else {
        panic!("no heartbeat");
    };
    let mut held: Vec<_> = h.held.iter().map(|h| (h.run, h.started)).collect();
    held.sort_by_key(|h| h.0.map(|r| r.seq));
    assert_eq!(held, [(run(1), true), (run(3), false)], "the runs held");
    assert_eq!(h.lost, [run(2).unwrap()], "the runs lost");
    let cancel = CancelBuild {
        build_id: id,
        dedupe_key: key,
    };
    handle_cancel(cancel, &mut active, &out_tx, &ctx)
        .await
        .unwrap();
    assert_eq!(failed_run(&mut out), run(3), "the run a cancel fails");
    let refused = BuildAssignment {
        run: run(4),
        ..BuildAssignment::default()
    };
    handle_assignment(refused, &mut active, &wake, &out_tx, &ctx)
        .await
        .unwrap();
    assert_eq!(failed_run(&mut out), run(4), "the run a refusal fails");
}
