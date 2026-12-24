//! One subscriber's reader: what it sends the subscriber, at its pace.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::mpsc;
use tokio::task::spawn_blocking;
use tonic::Status;

use super::{Delivery, EventTx, Next, SUB_STALL, Shared, TRUNCATED};
use crate::proto::{AttachEvent, attach_event};

/// The delivery's event `i` from the chunk cache, read off the runtime's
/// threads. When the cache no longer gives it (its pin ended
/// CATCH_UP_PIN after the build), the subscriber is told to resubmit.
/// `id` is the build's.
async fn cached(id: &str, delivery: Arc<Delivery>, i: usize) -> Result<AttachEvent, Status> {
    let reading = delivery.clone();
    if let Ok(Some(ev)) = spawn_blocking(move || reading.event(i)).await {
        return Ok(AttachEvent { event: Some(ev) });
    }
    let path = delivery.path(i).unwrap_or_default();
    tracing::warn!(
        id,
        path,
        "output chunk left the hub's cache; client resubmits"
    );
    Err(Status::unavailable(
        "build output left the hub's cache; resubmit",
    ))
}

/// Send `ev` to the subscriber on `tx` as it takes it. False once it
/// left, or, the Replay gone, it has taken nothing for SUB_STALL.
async fn send(shared: &Shared, tx: &EventTx, mut ev: Result<AttachEvent, Status>) -> bool {
    while let Err(e) = tx.send_timeout(ev, SUB_STALL).await {
        let mpsc::error::SendTimeoutError::Timeout(unsent) = e else {
            return false;
        };
        if shared.dropped.load(Ordering::Relaxed) {
            return false;
        }
        ev = unsent;
    }
    true
}

/// One subscriber's reader: copies the log into the subscriber's channel
/// at the client's pace and closes the stream after the log's end. Once
/// the Replay is gone it closes the stream of a client that has taken
/// nothing for SUB_STALL, so that the buffer goes with the build. Behind
/// the buffer, the subscriber is told so once per gap.
pub(super) async fn read(shared: Arc<Shared>, tx: EventTx, late: bool) {
    // Told of its gap since it was last sent anything; a late
    // subscriber was told as it joined.
    let mut told = late;
    'log: loop {
        let grew = shared.grew.notified();
        let dropped = shared.dropped.load(Ordering::Relaxed);
        let next = shared.inner.lock().await.next(&tx, dropped);
        let ev = match next {
            Next::Send(ev) => Ok(ev),
            Next::Cached(delivery, i) => cached(&shared.id, delivery, i).await,
            Next::Missed(restarts) => {
                let note = (!told).then(|| attach_event::Event::Log(TRUNCATED.into()));
                told = true;
                let restarts = restarts.into_iter().map(attach_event::Event::OutputRestart);
                for ev in note.into_iter().chain(restarts) {
                    if !send(&shared, &tx, Ok(AttachEvent { event: Some(ev) })).await {
                        break 'log;
                    }
                }
                continue;
            }
            Next::Wait => {
                grew.await;
                continue;
            }
            Next::End => break,
        };
        told = false;
        let refused = ev.is_err();
        if !send(&shared, &tx, ev).await || refused {
            break;
        }
    }
    let mut inner = shared.inner.lock().await;
    inner.subs.retain(|s| !s.tx.same_channel(&tx));
    drop(inner);
}
