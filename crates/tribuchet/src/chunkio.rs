//! Bridges between blocking std::io streams (NAR/tar/zstd codecs) and
//! async tokio channels carrying byte chunks.

#[cfg(test)]
mod bounded_tests;

use std::io::{self, Read};

use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt as _};

use crate::hub::WORKER_SILENCE_TIMEOUT;

pub const CHUNK_SIZE: usize = 1024 * 1024;

/// HTTP/2 flow-control windows. The 64 KiB h2 default caps a stream at
/// ~window/RTT, throttling NAR transfer (worst on the two-hop output
/// relay). Sized to keep several CHUNK_SIZE messages in flight.
pub const H2_STREAM_WINDOW: u32 = 16 * 1024 * 1024;
pub const H2_CONNECTION_WINDOW: u32 = 32 * 1024 * 1024;

/// `src` as the stream a session's writer reads, behind one task. The
/// task ends, and drops `src`, when the writer is gone or takes no
/// message for as long as the hub lets a worker be silent: a sender
/// into `src` then fails where it would wait for room.
pub fn bounded<S>(mut src: S) -> ReceiverStream<S::Item>
where
    S: Stream + Send + Unpin + 'static,
    S::Item: Send + 'static,
{
    let (tx, rx) = mpsc::channel(1);
    tokio::spawn(async move {
        loop {
            let m = tokio::select! {
                m = src.next() => m,
                () = tx.closed() => None,
            };
            let Some(m) = m else { return };
            if timeout(WORKER_SILENCE_TIMEOUT, tx.send(m)).await.is_err() {
                tracing::warn!(
                    "hub took no message for {}s; ending the session",
                    WORKER_SILENCE_TIMEOUT.as_secs()
                );
                return;
            }
        }
    });
    ReceiverStream::new(rx)
}

/// A session's channel to the hub, and what its writer reads of it.
pub fn outbound<T: Send + 'static>() -> (mpsc::Sender<T>, ReceiverStream<T>) {
    let (tx, rx) = mpsc::channel(64);
    (tx, bounded(ReceiverStream::new(rx)))
}

/// `Read` implementation over a tokio channel of byte chunks. Used from
/// blocking threads (`blocking_recv`); EOF when the sender is dropped.
pub struct ChannelReader {
    rx: mpsc::Receiver<Vec<u8>>,
    current: Vec<u8>,
    pos: usize,
}

impl ChannelReader {
    pub fn new(rx: mpsc::Receiver<Vec<u8>>) -> Self {
        Self {
            rx,
            current: Vec::new(),
            pos: 0,
        }
    }
}

impl Read for ChannelReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.pos == self.current.len() {
            match self.rx.blocking_recv() {
                Some(chunk) => {
                    self.current = chunk;
                    self.pos = 0;
                }
                None => return Ok(0),
            }
        }
        let n = (self.current.len() - self.pos).min(buf.len());
        buf[..n].copy_from_slice(&self.current[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}
