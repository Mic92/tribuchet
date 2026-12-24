//! The order of a session's messages with a bulk channel beside its channel.

use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::StreamExt as _;

use super::{Bulk, WithBulk, with_bulk};

#[derive(Debug, PartialEq)]
enum Sent {
    Bulk(u32),
    Other(u32),
}

/// The stream's next message. On the paused clock the bound ends a
/// form whose stream waits though a message is due.
async fn next(stream: &mut WithBulk<Sent>) -> Option<Sent> {
    let next = tokio::time::timeout(Duration::from_mins(1), stream.next()).await;
    next.expect("the stream waits")
}

/// A message of the channel goes before all the bulk that waits, and
/// the bulk arrives whole and in its order. The bulk channel holds
/// what the channel holds.
#[tokio::test(start_paused = true)]
async fn a_message_goes_before_waiting_bulk() {
    let (out, out_rx) = mpsc::channel(64);
    let (Bulk(bulk), mut stream) = with_bulk(out_rx);
    assert_eq!(bulk.max_capacity(), out.max_capacity());
    for i in 0..8 {
        bulk.send(Sent::Bulk(i)).await.unwrap();
    }
    out.send(Sent::Other(0)).await.unwrap();

    assert_eq!(next(&mut stream).await, Some(Sent::Other(0)));
    for i in 0..8 {
        assert_eq!(next(&mut stream).await, Some(Sent::Bulk(i)));
    }
}

/// A bulk message waits for the messages the channel held when it
/// came up, so it passes none sent before it, and for none sent
/// later, so a run of messages does not hold it back.
#[tokio::test(start_paused = true)]
async fn bulk_waits_for_what_the_channel_held_and_no_more() {
    let (out, out_rx) = mpsc::channel(64);
    let (Bulk(bulk), mut stream) = with_bulk(out_rx);
    for i in 0..4 {
        out.send(Sent::Other(i)).await.unwrap();
    }
    bulk.send(Sent::Bulk(0)).await.unwrap();

    assert_eq!(next(&mut stream).await, Some(Sent::Other(0)));
    for i in 4..6 {
        out.send(Sent::Other(i)).await.unwrap();
    }
    let order = [
        Sent::Other(1),
        Sent::Other(2),
        Sent::Other(3),
        Sent::Bulk(0),
        Sent::Other(4),
        Sent::Other(5),
    ];
    for m in order {
        assert_eq!(next(&mut stream).await, Some(m));
    }
}

/// A stream whose channel has ended waits for bulk, and ends when
/// the bulk channel has ended too.
#[tokio::test(start_paused = true)]
async fn the_stream_ends_with_the_later_of_its_channels() {
    let (out, out_rx) = mpsc::channel::<Sent>(64);
    let (Bulk(bulk), mut stream) = with_bulk(out_rx);
    drop(out);
    let read = tokio::spawn(async move { (stream.next().await, stream) });
    tokio::task::yield_now().await;
    bulk.send(Sent::Bulk(0)).await.unwrap();

    let read = tokio::time::timeout(Duration::from_mins(1), read).await;
    let (first, mut stream) = read.expect("the stream waits").unwrap();
    assert_eq!(first, Some(Sent::Bulk(0)));
    drop(bulk);
    assert_eq!(next(&mut stream).await, None);
}
