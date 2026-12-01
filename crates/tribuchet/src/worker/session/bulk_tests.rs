//! What a build's own threads send the hub (logs, result, output
//! chunks) beside what the session loop sends it.

use std::io;
use std::path::Path;
use std::sync::{Mutex, mpsc as std_mpsc};
use std::thread;
use std::time::Instant;

use futures_util::FutureExt as _;
use hyper_util::rt::TokioIo;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Server, Uri};
use tonic::{Request, Response, Status, Streaming};
use tower::service_fn;

use super::*;
use crate::proto::worker_hub_server::{WorkerHub, WorkerHubServer};
use crate::worker::resume::{FinishedBuild, OutChunk, PackedOutput, Usage};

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

/// The chunks of the finished build's one output. With their eof they
/// are three messages: the one the test takes and two more.
const CHUNKS: u8 = 2;

/// A finished build of `CHUNKS` chunks of a byte each, held under the
/// build id "held"; and the hashes of its chunks.
fn finished(ctx: &Arc<WorkerCtx>, dir: &Path) -> Vec<u8> {
    let frames_file = dir.join("frames");
    fs::write(&frames_file, vec![0u8; usize::from(CHUNKS)]).unwrap();
    let chunks: Vec<OutChunk> = (0..CHUNKS)
        .map(|i| OutChunk {
            hash: [i; 32],
            size: 1,
            off: u64::from(i),
            len: 1,
        })
        .collect();
    let hashes = chunks.iter().flat_map(|c| c.hash).collect();
    let finished = FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![PackedOutput {
            scratch: String::new(),
            frames_file,
            chunks,
            references: vec![],
        }],
        extras: vec![],
        dir: dir.into(),
        finished_at: Instant::now(),
    };
    ResumableBuild::insert(ctx, "k".into(), "held".into(), dir.into(), Some(finished));
    hashes
}

/// The hub sends the worker `m`.
async fn tell(to_worker: &mpsc::Sender<Result<HubMessage, Status>>, m: hub_message::Msg) {
    let m = HubMessage { msg: Some(m) };
    to_worker.send(Ok(m)).await.unwrap();
}

fn is_chunk(m: &WorkerMessage) -> bool {
    matches!(m.msg, Some(worker_message::Msg::Chunk(_)))
}

/// A finished build's output chunks take the session's bulk channel:
/// once the thread that reads them from disk has sent them all, none
/// of them is on the channel of everything else. The test waits for
/// the first chunk on either channel and for the thread.
#[tokio::test]
async fn output_chunks_take_the_bulk_channel() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]);
    let hashes = finished(&ctx, dir.path());
    let held = ctx.resumable.lock().unwrap()["k"].finished.clone().unwrap();
    let (to_worker, from_hub) = mpsc::channel(64);
    let mut inbound = hub_stream(from_hub).await;
    let (_to_bulk, from_bulk) = mpsc::channel(1);
    let mut bulk_in = hub_stream(from_bulk).await;
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (bulk, mut bulk_rx) = mpsc::channel(64);
    let bulk = chunkio::Bulk(bulk);
    let mut active = HashMap::new();
    let (streams, wait) = ((&mut inbound, &mut bulk_in), Duration::ZERO);
    let session = session_loop(streams, &mut active, &out_tx, &bulk, &ctx, wait, 2);
    let hub = async {
        let need = Need {
            build_id: "held".into(),
            hashes,
            ..Default::default()
        };
        tell(&to_worker, hub_message::Msg::Need(need)).await;
        let mut on_channel = 0;
        loop {
            let m = tokio::select! {
                m = out_rx.recv() => m.unwrap(),
                // The worker's beat on its Session is no chunk.
                m = bulk_rx.recv() => {
                    if is_chunk(&m.unwrap()) {
                        break;
                    }
                    continue;
                }
            };
            if is_chunk(&m) {
                on_channel += 1;
                break;
            }
        }
        // The thread that reads the chunks holds the build until it
        // has sent the last of them.
        while Arc::strong_count(&held) > 2 {
            tokio::task::yield_now().await;
        }
        while let Ok(m) = out_rx.try_recv() {
            on_channel += usize::from(is_chunk(&m));
        }
        assert_eq!(on_channel, 0, "chunks on the channel");
    };
    tokio::select! {
        r = session => panic!("the session ended: {r:?}"),
        () = hub => {}
    }
}

/// The logs and results that came on the channel and on the bulk
/// channel until `results` results had come on either.
async fn sent_by_builds(
    out_rx: &mut mpsc::Receiver<WorkerMessage>,
    bulk_rx: &mut mpsc::Receiver<WorkerMessage>,
    results: usize,
) -> (Vec<String>, Vec<String>) {
    let (mut on_channel, mut on_bulk) = (vec![], vec![]);
    let mut seen = 0;
    while seen < results {
        let (m, on) = tokio::select! {
            m = out_rx.recv() => (m, &mut on_channel),
            m = bulk_rx.recv() => (m, &mut on_bulk),
        };
        match m.unwrap().msg {
            Some(worker_message::Msg::Log(l)) => on.push(format!("log of {}", l.build_id)),
            Some(worker_message::Msg::Result(r)) => {
                seen += 1;
                on.push(format!("result of {}", r.build_id));
            }
            _ => {}
        }
    }
    (on_channel, on_bulk)
}

/// A resumed build's log and its result take the session's Control,
/// as Resumed does, the log first: the hub's reader of output chunks
/// fails on a log or a Resumed that comes after the result, and only
/// one stream orders them. The test reads both channels until the
/// result has come.
#[tokio::test]
async fn a_resumed_builds_log_and_result_take_the_control() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]);
    finished(&ctx, dir.path());
    fs::write(dir.path().join("build.log"), "log").unwrap();
    let (to_worker, from_hub) = mpsc::channel(64);
    let mut inbound = hub_stream(from_hub).await;
    let (_to_bulk, from_bulk) = mpsc::channel(1);
    let mut bulk_in = hub_stream(from_bulk).await;
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (bulk, mut bulk_rx) = mpsc::channel(64);
    let bulk = chunkio::Bulk(bulk);
    let mut active = HashMap::new();
    let (streams, wait) = ((&mut inbound, &mut bulk_in), Duration::ZERO);
    let session = session_loop(streams, &mut active, &out_tx, &bulk, &ctx, wait, 2);
    let hub = async {
        let again = BuildAssignment {
            build_id: "again".into(),
            dedupe_key: "k".into(),
            ..Default::default()
        };
        tell(&to_worker, hub_message::Msg::Assignment(again)).await;
        let sent = sent_by_builds(&mut out_rx, &mut bulk_rx, 1).await;
        let on_control = vec!["log of again".to_string(), "result of again".to_string()];
        assert_eq!(sent, (on_control, vec![]), "(the Control, the Session)");
    };
    tokio::select! {
        r = session => panic!("the session ended: {r:?}"),
        () = hub => {}
    }
}

/// A build staged for its launch; with no agent to run it, its thread
/// reports a failure at once.
fn staged(ctx: &Arc<WorkerCtx>, id: &str) -> ActiveBuild {
    let a = BuildAssignment {
        build_id: id.into(),
        dedupe_key: id.into(),
        ..Default::default()
    };
    ActiveBuild::new(a, ctx.clone(), mpsc::unbounded_channel().0).unwrap()
}

/// The result of a build the loop launched takes the session's Control,
/// as its logs do, from both places that launch one. The test reads both
/// channels until both results have come.
#[tokio::test]
async fn a_launched_builds_result_takes_the_control() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (_bulk, mut bulk_rx) = mpsc::channel(64);
    let env = LaunchEnv {
        ctx: &ctx,
        out_tx: &out_tx,
        build_timeout: Duration::ZERO,
    };
    let mut active = HashMap::new();
    let mut ready = VecDeque::new();
    active.insert("staged".to_string(), staged(&ctx, "staged"));
    let done = Ok((None, StagingStatus::Ready));
    let launched = advance_staging(&mut active, &mut ready, "staged", done, &env).await;
    launched.unwrap();
    active.insert("granted".to_string(), staged(&ctx, "granted"));
    ready.push_back("granted".to_string());
    grant_slots(&mut active, &mut ready, &env);

    let (mut on_control, on_bulk) = sent_by_builds(&mut out_rx, &mut bulk_rx, 2).await;
    on_control.sort_unstable();
    let both = vec![
        "result of granted".to_string(),
        "result of staged".to_string(),
    ];
    assert_eq!(
        (on_control, on_bulk),
        (both, vec![]),
        "(the Control, the Session)"
    );
}

/// A chunk request the worker cannot serve is answered with a failed
/// result on the session's Control, not among the chunks on its
/// Session. The test drops its senders: the channels end with the
/// thread.
#[tokio::test]
async fn a_chunk_request_it_cannot_serve_fails_on_the_control() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]);
    finished(&ctx, dir.path());
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (bulk, mut bulk_rx) = mpsc::channel(64);
    serve_chunks(&ctx, "held".into(), &[9; 32], (out_tx, bulk));
    let failed = out_rx.recv().await.and_then(|m| m.msg);
    let Some(worker_message::Msg::Result(r)) = failed else {
        panic!("no failure on the Control");
    };
    assert_eq!((r.build_id.as_str(), r.exit_code), ("held", 1));
    assert!(bulk_rx.recv().await.is_none(), "sent on the Session");
}

/// An assignment for a build the worker does not hold gives the room
/// back before anything else is sent: on a channel of one message the
/// refusal of an invalid assignment goes out without a wait.
#[tokio::test]
async fn an_assignment_for_a_build_not_held_keeps_no_room() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]);
    let (out_tx, mut out_rx) = mpsc::channel(1);
    let mut active = HashMap::new();
    let wake = mpsc::unbounded_channel().0;
    let invalid = BuildAssignment::default();
    let refused = handle_assignment(invalid, &mut active, &wake, &out_tx, &ctx);
    let refused = refused.now_or_never().expect("the call waits for room");
    assert!(refused.unwrap().is_none());
    let sent = out_rx.try_recv().unwrap().msg;
    assert!(matches!(sent, Some(worker_message::Msg::Result(_))));
}

/// A session whose hub says nothing on its Control for as long as the
/// hub waits for a silent worker ends. The bound ends a form that waits
/// on.
#[tokio::test(start_paused = true)]
async fn a_silent_hub_ends_the_session() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]);
    let (_to_worker, from_hub) = mpsc::channel(1);
    let mut inbound = hub_stream(from_hub).await;
    let (_to_bulk, from_bulk) = mpsc::channel(1);
    let mut bulk_in = hub_stream(from_bulk).await;
    let (out_tx, _out_rx) = mpsc::channel(64);
    let (bulk, _bulk_rx) = mpsc::channel(64);
    let bulk = chunkio::Bulk(bulk);
    let mut active = HashMap::new();
    let (streams, wait) = ((&mut inbound, &mut bulk_in), Duration::ZERO);
    let session = session_loop(streams, &mut active, &out_tx, &bulk, &ctx, wait, 2);
    let ended = tokio::time::timeout(2 * chunkio::SILENCE_TIMEOUT, session).await;
    let silent = matches!(&ended, Ok(Err(e)) if e.to_string().contains("sent nothing"));
    assert!(silent, "the session lived on: {ended:?}");
}

/// An empty message on `to_worker` every HEARTBEAT, never waiting, as the
/// hub beats, while the test holds it.
fn hub_beats(to_worker: &mpsc::Sender<Result<HubMessage, Status>>) {
    let tx = to_worker.downgrade();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(chunkio::HEARTBEAT);
        loop {
            tick.tick().await;
            let Some(tx) = tx.upgrade() else { break };
            drop(tx.try_send(Ok(HubMessage::default())));
        }
    });
}

/// How long a session lives, up to 3 x SILENCE_TIMEOUT, whose hub beats
/// on its Control if `on[0]`, on its Session if `on[1]`, and says nothing
/// else (its host gone: no FIN, no RST).
async fn lives(on: [bool; 2]) -> Duration {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]);
    let (to_worker, from_hub) = mpsc::channel(1);
    let mut inbound = hub_stream(from_hub).await;
    let (to_bulk, from_bulk) = mpsc::channel(1);
    let mut bulk_in = hub_stream(from_bulk).await;
    for (beats, tx) in on.into_iter().zip([&to_worker, &to_bulk]) {
        if beats {
            hub_beats(tx);
        }
    }
    let (out_tx, _out_rx) = mpsc::channel(64);
    let (bulk, _bulk_rx) = mpsc::channel(64);
    let bulk = chunkio::Bulk(bulk);
    let mut active = HashMap::new();
    let (streams, wait) = ((&mut inbound, &mut bulk_in), Duration::ZERO);
    let start = tokio::time::Instant::now();
    let session = session_loop(streams, &mut active, &out_tx, &bulk, &ctx, wait, 2);
    drop(tokio::time::timeout(3 * chunkio::SILENCE_TIMEOUT, session).await);
    start.elapsed()
}

/// A session whose hub says nothing on its Control, or on its Session,
/// for SILENCE_TIMEOUT ends, as the hub ends a silent worker's; a hub
/// beating on both keeps it. The bound ends a form that waits on.
#[tokio::test(start_paused = true)]
async fn a_hub_silent_on_either_stream_ends_the_session_after_its_silence() {
    let silence = chunkio::SILENCE_TIMEOUT..chunkio::SILENCE_TIMEOUT + chunkio::HEARTBEAT;
    for on in [[false, false], [true, false], [false, true]] {
        let lived = lives(on).await;
        assert!(
            silence.contains(&lived),
            "beating on {on:?}: lived {lived:?}"
        );
    }
    let lived = lives([true, true]).await;
    assert_eq!(
        lived,
        3 * chunkio::SILENCE_TIMEOUT,
        "a beating hub's session ended"
    );
}

/// The worker says something on its Session every HEARTBEAT, an empty
/// message beside its heartbeat on its Control, so that the hub can take
/// the Session's silence to mean the worker is gone. The bound on each
/// read ends a form that says nothing.
#[tokio::test(start_paused = true)]
async fn the_worker_beats_on_its_session() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]);
    let (_to_worker, from_hub) = mpsc::channel(1);
    let mut inbound = hub_stream(from_hub).await;
    let (_to_bulk, from_bulk) = mpsc::channel(1);
    let mut bulk_in = hub_stream(from_bulk).await;
    let (out_tx, _out_rx) = mpsc::channel(64);
    let (bulk, mut bulk_rx) = mpsc::channel(64);
    let bulk = chunkio::Bulk(bulk);
    let mut active = HashMap::new();
    let (streams, wait) = ((&mut inbound, &mut bulk_in), Duration::ZERO);
    let session = session_loop(streams, &mut active, &out_tx, &bulk, &ctx, wait, 2);
    let beats = async {
        for _ in 0..2 {
            let m = tokio::time::timeout(2 * chunkio::HEARTBEAT, bulk_rx.recv()).await;
            let beat = matches!(m, Ok(Some(WorkerMessage { msg: None })));
            assert!(beat, "no beat on the Session: {m:?}");
        }
    };
    tokio::select! {
        r = session => panic!("the session ended: {r:?}"),
        () = beats => {}
    }
}

/// Chunks sent on a Session the hub takes nothing from, its Control
/// alive, wait no longer than the hub's silence may last: then the
/// serving thread gives up, says so on the Control, and the result is
/// kept. A blocking task holds the paused clock, so the test advances it
/// past the silence until the thread's word arrives, within 30 s.
#[tokio::test(start_paused = true)]
async fn a_chunk_request_waits_on_a_silent_session_no_longer_than_its_silence() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![]);
    let hashes = finished(&ctx, dir.path());
    let (out_tx, mut out_rx) = mpsc::channel(64);
    // Room for the first chunk; the second waits.
    let (bulk, _bulk_rx) = mpsc::channel(1);
    serve_chunks(&ctx, "held".into(), &hashes, (out_tx, bulk));
    // The thread's word on the Control, handed on by a thread of the test.
    let (said, heard) = std_mpsc::channel();
    thread::spawn(move || drop(said.send(out_rx.blocking_recv())));
    let until = Instant::now() + Duration::from_secs(30);
    let mut told = None;
    while told.is_none() && Instant::now() < until {
        tokio::time::advance(chunkio::SILENCE_TIMEOUT + Duration::from_secs(1)).await;
        if let Ok(m) = heard.recv_timeout(Duration::from_millis(100)) {
            told = Some(m);
        }
    }
    let failed = told.flatten().and_then(|m| m.msg);
    assert!(
        matches!(failed, Some(worker_message::Msg::Result(_))),
        "still waiting"
    );
    let kept = ctx.resumable.lock().unwrap().contains_key("k");
    assert!(kept, "the result went");
}
