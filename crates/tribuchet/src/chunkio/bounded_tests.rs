//! A session's channel to the hub when its writer takes nothing.

use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};
use tokio_stream::StreamExt as _;

use super::outbound;
use crate::hub::WORKER_SILENCE_TIMEOUT;

/// Sends `i`; false when the session's channel was closed instead.
/// On the paused clock the bound only ends a form that would hang.
async fn send(tx: &mpsc::Sender<u32>, i: u32) -> bool {
    let sent = timeout(WORKER_SILENCE_TIMEOUT * 3, tx.send(i)).await;
    sent.expect("the session did not end").is_ok()
}

/// A writer that takes nothing: 64 messages fill the channel, one is
/// offered to the writer and one waits for room behind it. The next
/// send fails once that one has waited the hub's limit for a silent
/// worker.
#[tokio::test(start_paused = true)]
async fn a_session_whose_writer_takes_nothing_ends() {
    let (tx, _unread) = outbound();
    let start = Instant::now();

    for i in 0..66 {
        assert!(send(&tx, i).await, "the session ended at message {i}");
    }
    assert!(!send(&tx, 66).await, "a 67th message had room");
    let after = start.elapsed().as_secs();
    assert_eq!(after, WORKER_SILENCE_TIMEOUT.as_secs(), "ended late");
}

/// The limit is on one message's wait for room, not on the session:
/// a writer that takes a message shortly before the limit, again and
/// again, keeps its session and gets the messages in their order.
#[tokio::test(start_paused = true)]
async fn a_slow_writer_keeps_its_session() {
    let (tx, mut slow) = outbound();
    for i in 0..4 {
        assert!(send(&tx, i).await);
    }
    let start = Instant::now();

    for i in 0..3 {
        sleep(WORKER_SILENCE_TIMEOUT / 10 * 9).await;
        let next = timeout(WORKER_SILENCE_TIMEOUT, slow.next()).await;
        assert_eq!(next, Ok(Some(i)), "a slow writer lost its session");
    }
    assert!(start.elapsed() > WORKER_SILENCE_TIMEOUT * 2);
    assert!(!tx.is_closed(), "a slow writer lost its session");
}

/// A writer that is gone ends the session at once, as on a plain
/// channel: no message has to wait for room first.
#[tokio::test(start_paused = true)]
async fn a_writer_that_is_gone_ends_the_session() {
    let (tx, writer) = outbound::<u32>();
    drop(writer);

    let closed = timeout(WORKER_SILENCE_TIMEOUT / 2, tx.closed()).await;
    assert!(closed.is_ok(), "the writer is gone, the channel is open");
}
