//! Worker sessions through the real loops, on paused time.

use super::*;
use state::{Inflight, Replay};

use crate::proto::{BuildRequest, RequestJob, Started, SystemCaps};

const SYSTEM: &str = "x86_64-linux";

/// The worker end of a session. Dropping it ends the session.
struct Worker {
    tx: mpsc::Sender<WorkerMessage>,
    rx: mpsc::Receiver<Result<HubMessage, Status>>,
}

impl Worker {
    /// A worker registers with `capacity`, still holding `held`.
    async fn connect(state: &Arc<HubState>, name: &str, capacity: u32, held: &[&str]) -> Self {
        let (out_tx, rx) = mpsc::channel(64);
        let (tx, in_rx) = mpsc::channel(64);
        let register = Register {
            worker_name: name.into(),
            caps: vec![SystemCaps {
                system: SYSTEM.into(),
                features: vec![],
            }],
            resumable_keys: held.iter().map(|k| (*k).into()).collect(),
            max_jobs: 1,
        };
        tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));
        let worker = Self { tx, rx };
        let request = RequestJob { capacity };
        worker.says(worker_message::Msg::RequestJob(request)).await;
        worker
    }

    async fn says(&self, msg: worker_message::Msg) {
        self.tx
            .send(WorkerMessage { msg: Some(msg) })
            .await
            .unwrap();
    }

    /// The build it is assigned starts, and the worker goes away.
    async fn dies_running(mut self) {
        let build_id = self.assigned().await.unwrap();
        self.says(worker_message::Msg::Started(Started { build_id }))
            .await;
    }

    /// The id of the build it gets within some seconds.
    async fn assigned(&mut self) -> Option<String> {
        let next = async {
            while let Some(Ok(m)) = self.rx.recv().await {
                if let Some(hub_message::Msg::Assignment(a)) = m.msg {
                    return Some(a.build_id);
                }
            }
            None
        };
        let wait = Duration::from_secs(5);
        tokio::time::timeout(wait, next).await.ok().flatten()
    }
}

/// Queue the build `key` as a submission does.
async fn submit(state: &Arc<HubState>, key: &str) -> Arc<Replay> {
    let replay = Arc::new(Replay::default());
    let job = Job {
        id: format!("id-{key}"),
        key: key.into(),
        req: BuildRequest {
            system: SYSTEM.into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::default(),
        features: vec![],
        replay: replay.clone(),
        listing: Mutex::new(Inflight::list(&state.inflight, key, vec![], &replay)),
        attempts: 0,
        lost: false,
        queued_at: Instant::now(),
    };
    state.queue.lock().await.push_back(job);
    replay
}

/// The build moves between two sessions and a third worker, so no single
/// function shows that it cannot run twice.
#[tokio::test(start_paused = true)]
async fn a_build_waits_for_its_worker_to_return() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let _client = submit(&state, "k").await.subscribe().await;
    let worker = Worker::connect(&state, "w", 1, &[]).await;
    worker.dies_running().await;
    let mut other = Worker::connect(&state, "other", 1, &[]).await;
    assert_eq!(other.assigned().await, None, "its worker may still run it");
    let mut worker = Worker::connect(&state, "w", 0, &["k"]).await;
    assert!(worker.assigned().await.is_some(), "it still runs there");

    drop(worker);
    assert_eq!(other.assigned().await, None);
    let _worker = Worker::connect(&state, "w", 0, &[]).await;
    assert!(other.assigned().await.is_some(), "its worker lost it");
}

/// The rule spans sessions: a run counts once another must replace it.
#[tokio::test(start_paused = true)]
async fn only_lost_runs_fail_a_build() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let mut client = submit(&state, "k").await.subscribe().await;
    let mut worker = Worker::connect(&state, "w", 1, &[]).await;
    for _ in 0..=MAX_JOB_ATTEMPTS {
        assert!(worker.assigned().await.is_some(), "it never started");
        drop(worker);
        worker = Worker::connect(&state, "w", 1, &[]).await;
    }
    for _ in 0..=MAX_JOB_ATTEMPTS {
        worker.dies_running().await;
        worker = Worker::connect(&state, "w", 0, &["k"]).await;
    }
    for _ in 0..=MAX_JOB_ATTEMPTS {
        worker.dies_running().await;
        worker = Worker::connect(&state, "w", 1, &[]).await;
    }
    assert_eq!(worker.assigned().await, None);
    let mut last = None;
    while let Some(Ok(event)) = client.recv().await {
        last = event.event;
    }
    assert!(matches!(last, Some(attach_event::Event::Error(_))));
}
