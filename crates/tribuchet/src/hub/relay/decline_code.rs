//! A builder's own exit with the decline code is a failure, not a decline.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use super::publish_worker_failure;
use crate::hub::state::{HubState, Job, Replay};
use crate::proto::{BuildRequest, BuildResult, DECLINE_EXIT_CODE, attach_event};

/// What an attached client reads when a worker reports that the builder
/// exited with `exit_code`: the log up to the exit code event, and that
/// event's code. Like `attach`, it reads nothing after the exit code.
async fn client_sees(exit_code: i32) -> (String, i32) {
    let state = HubState::for_test(Duration::from_secs(1));
    let job = Job {
        id: "j".into(),
        key: "k".into(),
        req: BuildRequest::default(),
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        replay: Arc::new(Replay::default()),
        listing: Mutex::default(),
        attempts: 0,
        queued_at: Instant::now(),
    };
    let mut client = job.replay.subscribe().await;
    let (out_tx, _out_rx) = mpsc::channel(1);
    let res = BuildResult {
        exit_code,
        ..Default::default()
    };
    publish_worker_failure(&state, &out_tx, &job, &res)
        .await
        .unwrap();
    let mut log = Vec::new();
    loop {
        // The bound ends the test if no exit code is ever sent.
        let ev = tokio::time::timeout(Duration::from_secs(60), client.recv())
            .await
            .expect("no exit code was sent");
        match ev.unwrap().unwrap().event {
            Some(attach_event::Event::Log(data)) => log.extend(data),
            Some(attach_event::Event::ExitCode(code)) => {
                return (String::from_utf8(log).unwrap(), code);
            }
            _ => {}
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_builder_exiting_with_the_decline_code_is_a_failure() {
    let (log, code) = client_sees(DECLINE_EXIT_CODE).await;
    assert_eq!(code, 1);
    assert!(log.contains("builder exit code 222"), "{log}");
    // Every other failure is passed on as it is, with no note.
    assert_eq!(client_sees(221).await, (String::new(), 221));
    assert_eq!(client_sees(223).await, (String::new(), 223));
}
