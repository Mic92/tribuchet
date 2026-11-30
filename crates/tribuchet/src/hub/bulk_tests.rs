//! A worker session's bulk beside the rest of what the hub sends it.

use tokio_stream::StreamExt as _;

use super::state::Replay;
use super::*;
use crate::chunkio::CHUNK_SIZE;
use crate::proto::{BuildRequest, Heartbeat, SystemCaps};

/// A queued build whose tmp dir is `chunks` chunks, held by the worker
/// under the key `k<n>`.
fn job(n: usize, chunks: usize) -> Job {
    Job {
        id: format!("b{n}"),
        key: format!("k{n}"),
        req: BuildRequest {
            system: "x86_64-linux".into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::new(vec![0; chunks * CHUNK_SIZE]),
        features: vec![],
        replay: Arc::new(Replay::default()),
        listing: Mutex::default(),
        attempts: 0,
        queued_at: Instant::now(),
    }
}

/// On the paused clock this returns once every task waits.
async fn settled() {
    tokio::time::sleep(Duration::from_secs(5)).await;
}

/// An assignment sent while another build's tmp dir waits has one of
/// its messages ahead and no more. The bound on each read ends a form
/// that sends no second assignment.
#[tokio::test(start_paused = true)]
async fn an_assignment_passes_another_builds_tmp_dir() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let mut clients = Vec::new();
    for j in [job(1, 3), job(2, 0)] {
        clients.push(j.replay.subscribe().await);
        state.queue.lock().await.push_back(j);
    }
    let register = Register {
        worker_name: "w".into(),
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        resumable_keys: vec!["k1".into()],
        ..Default::default()
    };
    let (out_tx, out_rx) = mpsc::channel(64);
    let (bulk, mut from_hub) = chunkio::with_bulk(out_rx);
    let (to_hub, in_rx) = mpsc::channel(64);
    tokio::spawn(worker_loop(state.clone(), register, out_tx, bulk, in_rx));
    settled().await;
    // The worker now holds the second build too: the hub assigns it.
    let holds = Heartbeat {
        resumable_keys: vec!["k2".into()],
        ..Default::default()
    };
    let holds = WorkerMessage {
        msg: Some(worker_message::Msg::Heartbeat(holds)),
    };
    to_hub.send(holds).await.unwrap();
    settled().await;

    let mut ahead = 0;
    loop {
        let m = tokio::time::timeout(Duration::from_mins(1), from_hub.next()).await;
        match m.expect("no second assignment").unwrap().unwrap().msg {
            Some(hub_message::Msg::Assignment(a)) if a.build_id == "b2" => break,
            Some(hub_message::Msg::Assignment(_)) => {}
            Some(hub_message::Msg::TmpDir(_)) => ahead += 1,
            other => panic!("the hub sent {other:?}"),
        }
    }
    assert!(ahead <= 1, "{ahead} tmp dir messages ahead");
}
