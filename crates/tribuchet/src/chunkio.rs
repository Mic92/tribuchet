//! Bridges between blocking std::io streams (NAR/tar/zstd codecs) and
//! async tokio channels carrying byte chunks.

#[cfg(test)]
mod bulk_tests;

use std::io::{self, Read};
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::sync::mpsc;
use tokio_stream::Stream;

pub const CHUNK_SIZE: usize = 1024 * 1024;

/// HTTP/2 flow-control windows. The 64 KiB h2 default caps a stream at
/// ~window/RTT, throttling NAR transfer (worst on the two-hop output
/// relay). Sized to keep several CHUNK_SIZE messages in flight.
pub const H2_STREAM_WINDOW: u32 = 16 * 1024 * 1024;
pub const H2_CONNECTION_WINDOW: u32 = 32 * 1024 * 1024;

/// A session's bulk sender: chunk frames, a tmp dir, a build's logs and result.
pub struct Bulk<T>(pub mpsc::Sender<T>);

/// A session's channel and a bulk channel beside it, as the one stream
/// the session's writer reads. The bulk message next in line waits for
/// the messages the channel held when it came up and for no later one:
/// bulk passes nothing sent before it, a run of messages cannot hold it
/// back, and a message has at most one bulk message ahead. The stream
/// ends when both channels have ended.
pub struct WithBulk<T> {
    out: mpsc::Receiver<T>,
    bulk: mpsc::Receiver<T>,
    /// The bulk message next in line, and the messages of `out` ahead of it.
    next: Option<T>,
    ahead: usize,
}

/// A bulk channel as long as the channel `out`, and the two as one stream.
pub fn with_bulk<T>(out: mpsc::Receiver<T>) -> (Bulk<T>, WithBulk<T>) {
    let (bulk_tx, bulk) = mpsc::channel(out.max_capacity());
    let stream = WithBulk {
        out,
        bulk,
        next: None,
        ahead: 0,
    };
    (Bulk(bulk_tx), stream)
}

impl<T: Unpin> Stream for WithBulk<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = self.get_mut();
        if this.next.is_none()
            && let Poll::Ready(Some(m)) = this.bulk.poll_recv(cx)
        {
            this.ahead = this.out.len();
            this.next = Some(m);
        }
        if this.ahead == 0
            && let Some(m) = this.next.take()
        {
            return Poll::Ready(Some(m));
        }
        match this.out.poll_recv(cx) {
            Poll::Ready(Some(m)) => {
                this.ahead = this.ahead.saturating_sub(1);
                Poll::Ready(Some(m))
            }
            Poll::Ready(None) => this.bulk.poll_recv(cx),
            Poll::Pending => Poll::Pending,
        }
    }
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
