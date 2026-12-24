//! The gauge of connected workers without a build slot.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use super::render;
use crate::hub::state::{HubState, WorkerCaps};
use crate::hub::{CapsGuard, Router, route_loop};
use crate::proto::{Heartbeat, WorkerMessage, worker_message};

const GAUGE: &str = "tribuchet_workers_without_agents";

/// The gauge's value in a scrape.
async fn without_slots(state: &HubState) -> Option<String> {
    let out = render(state).await;
    let value = |l: &str| l.strip_prefix(GAUGE)?.strip_prefix(' ').map(str::to_owned);
    out.lines().find_map(value)
}

/// A worker whose heartbeat declares no slot, as one does that reaches
/// none of its build agents, counts until a heartbeat declares a slot
/// again, one slot being enough. Each worker without slots counts.
#[tokio::test]
async fn a_worker_whose_heartbeat_declares_no_slot_counts_as_without_slots() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let caps = |name: &str, max_jobs| WorkerCaps {
        name: name.into(),
        connected_at: Instant::now(),
        systems: HashMap::new(),
        max_jobs,
    };
    let _other = CapsGuard::new(state.clone(), caps("other", 0));
    let guard = CapsGuard::new(state.clone(), caps("w", 1));
    let id = guard.id;
    assert_eq!(without_slots(&state).await.as_deref(), Some("1"));
    for (slots, want) in [(0, "2"), (1, "1")] {
        let beat = Heartbeat {
            max_jobs: Some(slots),
            ..Default::default()
        };
        let (tx, rx) = mpsc::channel(1);
        let msg = Some(worker_message::Msg::Heartbeat(beat));
        tx.send(WorkerMessage { msg }).await.unwrap();
        drop(tx);
        route_loop(rx, Router::default(), Arc::default(), state.clone(), id).await;
        assert_eq!(without_slots(&state).await.as_deref(), Some(want));
    }
    let kind = format!("# TYPE {GAUGE} gauge\n");
    assert!(render(&state).await.contains(&kind));
}
