use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use super::state::HubState;
use super::worker_loop;
use crate::proto::Register;

/// Each session's declared build timeout is held from its Register
/// until the session ends; a Register without one declares none.
#[tokio::test(start_paused = true)]
async fn the_hub_holds_each_sessions_declared_build_timeout() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut sessions = Vec::new();
    for limit in [Some(600), None] {
        let register = Register {
            worker_name: "w".into(),
            build_timeout_secs: limit,
            ..Default::default()
        };
        let (out_tx, out_rx) = mpsc::channel(1);
        let (in_tx, in_rx) = mpsc::channel(1);
        // The worker's ends of its Session, held as long as its Control.
        let ((bulk_tx, from_bulk), (to_bulk, bulk_rx)) = (mpsc::channel(1), mpsc::channel(1));
        let (ctl, bulk) = ((out_tx, in_rx), (bulk_tx, bulk_rx));
        let run = tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
        sessions.push((run, in_tx, out_rx, (from_bulk, to_bulk)));
    }
    // Runs once both sessions wait for work.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let held = state.build_timeouts.lock().unwrap().clone();
    let mut held: Vec<_> = held.into_values().collect();
    held.sort();
    assert_eq!(held, [None, Some(Duration::from_secs(600))]);

    for (run, in_tx, out_rx, bulk) in sessions {
        drop(in_tx);
        run.await.unwrap();
        drop((out_rx, bulk));
    }
    assert!(
        state.build_timeouts.lock().unwrap().is_empty(),
        "an ended session's build timeout is still held"
    );
}
