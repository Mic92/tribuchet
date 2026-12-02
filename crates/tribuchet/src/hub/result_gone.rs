use super::*;

use state::Replay;

use crate::proto::{
    AttachEvent, BuildRequest, BuildResult, Manifest, ResultGone, Started, SystemCaps,
};

fn job(n: usize, replay: Arc<Replay>) -> Job {
    Job {
        id: format!("{n:032x}"),
        key: format!("k{n}"),
        req: BuildRequest {
            system: "x86_64-linux".into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        replay,
        listing: Mutex::default(),
        attempts: 0,
        transport_losses: 0,
        loss: None,
        queued_at: Instant::now(),
    }
}

/// The worker's ends of a Session, held: the hub ends a worker whose
/// Session ends.
type Bulk = (
    mpsc::Receiver<Result<HubMessage, Status>>,
    mpsc::Sender<WorkerMessage>,
);

/// A hub session for a two-slot worker with `jobs` queued builds,
/// each with a client attached.
struct Session {
    state: Arc<HubState>,
    to_hub: mpsc::Sender<WorkerMessage>,
    from_hub: mpsc::Receiver<Result<HubMessage, Status>>,
    _clients: Vec<mpsc::Receiver<Result<AttachEvent, Status>>>,
    _bulk: Bulk,
}

/// The worker registers holding the builds `held`. The channels are as
/// the Session handler makes them. No nix-daemon answers this hub.
async fn session(jobs: Vec<Job>, held: &[&str]) -> Session {
    let dir = tempfile::tempdir().unwrap();
    let mut state = HubState::for_test(Duration::from_secs(30));
    state.daemon_pool = harmonia_store_remote::ConnectionPool::new(
        dir.path().join("no-daemon.sock"),
        harmonia_store_remote::PoolConfig::default(),
    );
    let state = Arc::new(state);
    let mut clients = Vec::new();
    for j in jobs {
        clients.push(j.replay.subscribe().await);
        state.queue.lock().await.push_back(j);
    }
    let register = Register {
        worker_name: "w".into(),
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        resumable_keys: held.iter().map(|k| (*k).to_owned()).collect(),
        max_jobs: 2,
        ..Default::default()
    };
    let (out_tx, from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    let ((bulk_tx, from_bulk), (to_bulk, bulk_rx)) = (mpsc::channel(64), mpsc::channel(64));
    let (ctl, bulk) = ((out_tx, in_rx), (bulk_tx, bulk_rx));
    tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    Session {
        state,
        to_hub,
        from_hub,
        _clients: clients,
        _bulk: (from_bulk, to_bulk),
    }
}

/// The id of the build the hub assigns the session first.
async fn assigned(s: &mut Session) -> String {
    loop {
        let m = s.from_hub.recv().await.expect("the hub hung up").unwrap();
        if let Some(hub_message::Msg::Assignment(a)) = m.msg {
            return a.build_id;
        }
    }
}

/// How a build ends whose worker answers the hub's chunk request
/// ResultGone, with the hub's counts of requeued and failed builds:
/// "requeued" once it is back in the queue, else the error its client
/// is sent. The result the worker reported names `chunks` output
/// chunks. The build was requeued `attempts` times already.
async fn outcome(attempts: u32, chunks: usize) -> (String, u64, u64) {
    let gone = |build_id| {
        let run = None;
        worker_message::Msg::ResultGone(ResultGone { build_id, run })
    };
    outcome_of(attempts, chunks, gone).await
}

/// `outcome` for a worker whose answer to the chunk request is
/// `answer` of the build's id.
async fn outcome_of(
    attempts: u32,
    chunks: usize,
    answer: fn(String) -> worker_message::Msg,
) -> (String, u64, u64) {
    let replay = Arc::new(Replay::default());
    // A client whose own Nix cannot build it: a hub-side error fails it
    // rather than declines it (losses.rs, hub_cannot).
    let mut client = replay.subscribe_as(false).await;
    let mut j = job(0, replay);
    let out = format!("/nix/store/{}-out", "0".repeat(32));
    j.req.outputs = [("out".to_owned(), out.clone())].into();
    j.attempts = attempts;
    let mut s = session(vec![j], &["k0"]).await;
    let build_id = assigned(&mut s).await;
    let manifest = Manifest {
        store_path: out,
        hashes: vec![7; 32 * chunks],
        sizes: vec![1; chunks],
        ..Default::default()
    };
    let result = worker_message::Msg::Result(BuildResult {
        build_id: build_id.clone(),
        outputs: vec![manifest],
        ..Default::default()
    });
    let started = worker_message::Msg::Started(Started {
        build_id: build_id.clone(),
        run: None,
    });
    let answer = answer(build_id);
    for msg in [started, result, answer] {
        let msg = WorkerMessage { msg: Some(msg) };
        s.to_hub.send(msg).await.unwrap();
    }
    let settled = async {
        loop {
            let Some(Ok(event)) = client.recv().await else {
                break "the client's stream ended".to_owned();
            };
            match event.event {
                Some(attach_event::Event::OutputRestart(_)) => break "requeued".to_owned(),
                Some(attach_event::Event::Error(e)) => break e,
                _ => {}
            }
        }
    };
    // Less than WORKER_SILENCE_TIMEOUT: the session is alive throughout.
    let end = tokio::time::timeout(Duration::from_secs(60), settled).await;
    let metrics = &s.state.metrics;
    (
        end.unwrap_or_else(|_| "no answer".to_owned()),
        metrics.requeued.load(Ordering::Relaxed),
        metrics.failed.load(Ordering::Relaxed),
    )
}

/// A worker that answers ResultGone has no finished result under the
/// build's id. The run is lost though the session is alive: like a
/// build whose session died, it goes back to the queue and its client
/// is sent no error. That holds where an output chunk is due and where
/// only the end of the chunks is.
#[tokio::test(start_paused = true)]
async fn a_build_whose_result_is_gone_is_requeued() {
    for chunks in [1, 0] {
        let ended = outcome(0, chunks).await;
        assert_eq!(ended, ("requeued".to_owned(), 1, 0), "{chunks} chunks");
    }
}

/// Its run had an outcome, which the farm lost: a loss in transport,
/// which says nothing about the build: no attempt of it is spent. It
/// is requeued past MAX_JOB_ATTEMPTS.
#[tokio::test(start_paused = true)]
async fn a_build_whose_result_is_gone_is_a_loss_in_transport() {
    let ended = outcome(MAX_JOB_ATTEMPTS, 1).await;
    assert_eq!(ended, ("requeued".to_owned(), 1, 0));
}

/// Only ResultGone is the loss of a run. A failed build where a chunk
/// is due (the answer of a worker that predates ResultGone, and this
/// one's to a request at fault) fails the build, as before.
#[tokio::test(start_paused = true)]
async fn a_failed_build_where_a_chunk_is_due_still_fails_the_build() {
    let failed = |build_id| {
        worker_message::Msg::Result(BuildResult {
            build_id,
            exit_code: 1,
            ..Default::default()
        })
    };
    let ended = outcome_of(0, 1, failed).await;
    let error = "expected output chunk, got Result".to_owned();
    assert_eq!(ended, (error, 0, 1));
}

/// A worker may say its run's result is gone before any result of the
/// run: the run is lost there too, and the build is requeued, not
/// failed as by an unexpected message.
#[tokio::test(start_paused = true)]
async fn a_build_whose_result_is_gone_before_its_result_is_requeued() {
    let replay = Arc::new(Replay::default());
    let mut client = replay.subscribe_as(false).await;
    let mut j = job(0, replay);
    let out = format!("/nix/store/{}-out", "0".repeat(32));
    j.req.outputs = [("out".to_owned(), out)].into();
    let mut s = session(vec![j], &["k0"]).await;
    let build_id = assigned(&mut s).await;
    let started = worker_message::Msg::Started(Started {
        build_id: build_id.clone(),
        run: None,
    });
    let run = None;
    let gone = worker_message::Msg::ResultGone(ResultGone { build_id, run });
    for msg in [started, gone] {
        let msg = WorkerMessage { msg: Some(msg) };
        s.to_hub.send(msg).await.unwrap();
    }
    let settled = async {
        loop {
            let Some(Ok(event)) = client.recv().await else {
                break "the client's stream ended".to_owned();
            };
            match event.event {
                Some(attach_event::Event::OutputRestart(_)) => break "requeued".to_owned(),
                Some(attach_event::Event::Error(e)) => break e,
                _ => {}
            }
        }
    };
    // Less than WORKER_SILENCE_TIMEOUT: the session is alive throughout.
    let end = tokio::time::timeout(Duration::from_secs(60), settled).await;
    let metrics = &s.state.metrics;
    let ended = (
        end.unwrap_or_else(|_| "no answer".to_owned()),
        metrics.requeued.load(Ordering::Relaxed),
        metrics.failed.load(Ordering::Relaxed),
    );
    assert_eq!(ended, ("requeued".to_owned(), 1, 0));
}

/// ResultGone belongs to the build it names.
#[test]
fn a_result_gone_is_routed_to_its_build() {
    let (build_id, run) = ("b".to_owned(), None);
    let gone = worker_message::Msg::ResultGone(ResultGone { build_id, run });
    assert_eq!(msg_build_id(&gone), Some("b"));
}
