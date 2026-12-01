//! A worker's session assigns builds under the worker's registered name.

use std::time::Duration;

use super::tests::test_job;
use super::*;
use crate::hub::worker_loop;
use crate::proto::{Register, RequestJob, SystemCaps, WorkerMessage, worker_message};

/// A worker's session gets its builds under the name the worker
/// registered with (in tailscale mode the node name put in its place),
/// which the worker names in its notes to the client.
/// The paused clock's timeout ends the wait once no task can run.
#[tokio::test(start_paused = true)]
async fn a_session_assigns_under_the_registered_name() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut job = test_job();
    job.req.system = "x86_64-linux".into();
    let _client = job.replay.subscribe().await;
    state.queue.lock().await.push_back(job);
    let register = Register {
        worker_name: "w-registered".into(),
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        ..Register::default()
    };
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let (in_tx, in_rx) = mpsc::channel(8);
    let request = worker_message::Msg::RequestJob(RequestJob { capacity: 1 });
    let request = WorkerMessage { msg: Some(request) };
    in_tx.send(request).await.unwrap();
    let hub = tokio::spawn(worker_loop(state, register, out_tx, in_rx));
    let named = tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(m) = out_rx.recv().await {
            if let Ok(HubMessage {
                msg: Some(hub_message::Msg::Assignment(a)),
            }) = m
            {
                return a.worker_name;
            }
        }
        String::new()
    })
    .await;
    hub.abort();
    assert_eq!(named.as_deref(), Ok("w-registered"));
}
