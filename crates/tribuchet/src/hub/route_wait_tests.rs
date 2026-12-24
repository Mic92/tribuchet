//! A worker's messages for a build that does not read its channel.

use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};

use super::state::HubState;
use super::{Router, WORKER_SILENCE_TIMEOUT, route_loop};
use crate::proto::{LogChunk, WorkerMessage, worker_message};

fn log(build_id: &str) -> WorkerMessage {
    WorkerMessage {
        msg: Some(worker_message::Msg::Log(LogChunk {
            build_id: build_id.into(),
            ..Default::default()
        })),
    }
}

/// `route_loop` on a worker stream that holds `n` messages for build
/// "b" and stays open for as long as the sender is kept.
fn routed(n: usize, router: &Router) -> (mpsc::Sender<WorkerMessage>, JoinHandle<()>) {
    let (in_tx, in_rx) = mpsc::channel(128);
    for _ in 0..n {
        in_tx.try_send(log("b")).unwrap();
    }
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let capacity = Arc::new(AtomicU32::new(0));
    let route = tokio::spawn(route_loop(in_rx, router.clone(), capacity, state, 0));
    (in_tx, route)
}

/// While one build takes nothing from its full channel, no message of
/// its worker is routed. That is a session nothing can be read from,
/// like a silent one: it ends after the same time.
#[tokio::test(start_paused = true)]
async fn a_session_whose_build_takes_nothing_ends() {
    let router = Router::default();
    // A build that never reads its channel of 64.
    let _unread = router.register("b");
    // 64 messages fill that channel, the next one waits for room.
    let (_in_tx, route) = routed(65, &router);
    let start = Instant::now();

    // The bound only fails a form that would hang.
    let ended = timeout(WORKER_SILENCE_TIMEOUT * 3, route).await;
    assert!(ended.is_ok(), "the session did not end");
    let after = start.elapsed().as_secs();
    assert_eq!(after, WORKER_SILENCE_TIMEOUT.as_secs(), "ended late");
    assert!(router.is_closed(), "the session's builds were not told");
}

/// The limit is on one message's wait, not on the build: a build that
/// takes a message shortly before the limit, again and again, keeps
/// its session.
#[tokio::test(start_paused = true)]
async fn a_slow_build_keeps_its_session() {
    let router = Router::default();
    let mut slow = router.register("b");
    // 64 messages fill the channel, four more wait for room in turn.
    let (_in_tx, route) = routed(68, &router);
    let start = Instant::now();

    for _ in 0..3 {
        sleep(WORKER_SILENCE_TIMEOUT / 10 * 9).await;
        assert!(slow.recv().await.is_some());
    }
    assert!(start.elapsed() > WORKER_SILENCE_TIMEOUT * 2);
    assert!(!route.is_finished(), "a slow build lost its session");
    assert!(!router.is_closed(), "a slow build lost its session");
}
