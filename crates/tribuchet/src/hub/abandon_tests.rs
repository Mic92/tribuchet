//! A dispatched build whose attach clients are all gone.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::timeout;

use super::relay::{WorkerSession, run_job};
use super::state::{HubState, Job, Replay};
use crate::proto::{BuildRequest, HubMessage, hub_message};

fn job(replay: Arc<Replay>) -> Job {
    Job {
        id: "j1".into(),
        key: "k1".into(),
        req: BuildRequest::default(),
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        replay,
        listing: Mutex::default(),
        attempts: 0,
        queued_at: Instant::now(),
    }
}

/// One build is dispatched to a worker that says nothing, and its only
/// client has gone: the hub cancels it once the grace has run. On
/// tokio's paused clock; the bound of a minute only ends a hub that
/// never cancels.
#[tokio::test(start_paused = true)]
async fn a_build_whose_clients_left_is_cancelled_once_the_grace_has_run() {
    let state = HubState::for_test(Duration::ZERO);
    let replay = Arc::new(Replay::default());
    drop(replay.subscribe().await);
    let job = job(replay);
    let (out_tx, mut out_rx) = mpsc::channel(64);
    // Held open: the worker's session lives for the whole test.
    let (_in_tx, in_rx) = mpsc::channel(1);
    let sess = Arc::new(WorkerSession::new());
    tokio::spawn(async move {
        let _ = run_job(&state, &job, &out_tx, in_rx, sess, &mut false).await;
    });
    let first_cancel = async {
        loop {
            match out_rx.recv().await {
                Some(Ok(HubMessage {
                    msg: Some(hub_message::Msg::Cancel(c)),
                })) => return Some(c),
                Some(_) => {}
                None => return None,
            }
        }
    };
    let cancel = timeout(Duration::from_mins(1), first_cancel).await;
    assert!(
        matches!(&cancel, Ok(Some(c)) if c.build_id == "j1" && c.dedupe_key == "k1"),
        "a minute after its client left the hub has not cancelled the build: {cancel:?}"
    );
}
