//! A pass that fails queued builds no worker serves (state.rs
//! fail_unservable), against builds whose log is busy: what it took out
//! of the queue ends even if it is dropped.

use std::sync::Arc;
use std::time::Duration;

use super::Replay;
use crate::hub::state::HubState;
use crate::hub::state::tests::queued;
use crate::proto::{AttachEvent, attach_event};

/// A pass dropped midway, as hyper drops a Build handler whose client
/// went, loses no build: each it took out of the queue is still failed.
#[tokio::test(start_paused = true)]
async fn a_dropped_fail_pass_loses_no_build() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let (r1, r2) = (Arc::new(Replay::default()), Arc::new(Replay::default()));
    let _first = r1.subscribe().await;
    let mut second = r2.subscribe().await;
    let mut j2 = queued("x86_64-linux", r2);
    (j2.id, j2.key) = ("j2".into(), "k2".into());
    let j1 = queued("x86_64-linux", r1.clone());
    state.queue.lock().await.extend([j1, j2]);
    // The pass stops at the first build's log, busy, and is dropped.
    let busy = r1.inner.lock().await;
    let mut pass = Box::pin(state.fail_unservable());
    let wait = tokio::time::timeout(Duration::from_millis(100), &mut pass).await;
    assert!(wait.is_err(), "the pass did not stop");
    drop((pass, busy));
    assert!(state.queue.lock().await.is_empty());
    let answer = tokio::time::timeout(Duration::from_secs(1), second.recv()).await;
    match answer {
        Ok(Some(Ok(AttachEvent {
            event: Some(attach_event::Event::Error(e)),
        }))) => assert!(e.contains("no connected worker"), "{e}"),
        other => panic!("the second build was not answered: {other:?}"),
    }
}
