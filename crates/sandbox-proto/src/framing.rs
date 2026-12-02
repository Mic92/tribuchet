//! Length-prefixed protobuf messages (u32 little-endian, then the
//! encoded [`agent::Call`]/[`agent::Reply`]) over a unix stream
//! socket, with file descriptors attached via SCM_RIGHTS. gRPC cannot
//! carry fds, hence the separate protocol.

use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::os::fd::{BorrowedFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::result;
use std::time::{Duration, Instant};

use prost::Message;
use rustix::io::{Errno, read, write};
use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};

use crate::agent::{self, call, reply};

/// Peers are worker and agent on the same host; anything bigger than
/// this is a corrupted length prefix, not a real message.
const MAX_MESSAGE: usize = 64 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{step}")]
    Io {
        step: &'static str,
        #[source]
        source: io::Error,
    },
    #[error("message length {0} out of range")]
    LengthOutOfRange(usize),
    #[error("too many fds for one message")]
    TooManyFds,
    #[error("connection closed")]
    ConnectionClosed,
    #[error("decoding message")]
    Decode(#[from] prost::DecodeError),
    #[error("{0} without a payload")]
    MissingPayload(&'static str),
    #[error("peer error: {0}")]
    Peer(String),
}

type Result<T> = result::Result<T, Error>;

fn ioerr(step: &'static str) -> impl Fn(io::Error) -> Error {
    move |source| Error::Io { step, source }
}

/// Run the socket call `op` again when a signal handler, or a stop and
/// resume, interrupts it: Linux ends a call on a socket with a timeout
/// with EINTR, even under SA_RESTART. A retry gets only what is left of
/// the socket's timeout (`get`, `set`), counted from the first try, and
/// the timeout is put back after. No timeout, no deadline.
fn uninterrupted<T>(
    sock: &UnixStream,
    get: fn(&UnixStream) -> io::Result<Option<Duration>>,
    set: fn(&UnixStream, Option<Duration>) -> io::Result<()>,
    mut op: impl FnMut() -> rustix::io::Result<T>,
) -> io::Result<T> {
    let start = Instant::now();
    let mut result = op();
    if result.as_ref().err() != Some(&Errno::INTR) {
        return Ok(result?);
    }
    let timeout = get(sock)?;
    while result.as_ref().err() == Some(&Errno::INTR) {
        let left = timeout.map(|t| t.saturating_sub(start.elapsed()));
        if left == Some(Duration::ZERO) {
            // What the socket's own timeout returns.
            result = Err(Errno::AGAIN);
        } else {
            set(sock, left)?;
            result = op();
        }
    }
    set(sock, timeout)?;
    Ok(result?)
}

fn send_message(sock: &UnixStream, body: &impl Message, fds: &[RawFd]) -> Result<()> {
    let body = body.encode_to_vec();
    let len = u32::try_from(body.len()).map_err(|_| Error::LengthOutOfRange(body.len()))?;
    let mut buf = len.to_le_bytes().to_vec();
    buf.extend_from_slice(&body);
    let iov = [IoSlice::new(&buf)];
    // SAFETY: the caller keeps the fds open for the duration of the call.
    let borrowed: Vec<BorrowedFd> = fds
        .iter()
        .map(|fd| unsafe { BorrowedFd::borrow_raw(*fd) })
        .collect();
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(8))];
    let mut cmsg = SendAncillaryBuffer::new(&mut space);
    if !borrowed.is_empty() && !cmsg.push(SendAncillaryMessage::ScmRights(&borrowed)) {
        return Err(Error::TooManyFds);
    }
    let mut sent = uninterrupted(
        sock,
        UnixStream::write_timeout,
        UnixStream::set_write_timeout,
        || sendmsg(sock, &iov, &mut cmsg, SendFlags::empty()),
    )
    .map_err(ioerr("sending message"))?;
    while sent < buf.len() {
        let n = uninterrupted(
            sock,
            UnixStream::write_timeout,
            UnixStream::set_write_timeout,
            || write(sock, &buf[sent..]),
        )
        .map_err(ioerr("sending message"))?;
        if n == 0 {
            return Err(ioerr("sending message")(io::ErrorKind::WriteZero.into()));
        }
        sent += n;
    }
    Ok(())
}

/// Fill `buf`, each read within the socket's timeout.
fn read_full(sock: &UnixStream, buf: &mut [u8]) -> Result<()> {
    let mut got = 0;
    while got < buf.len() {
        let n = uninterrupted(
            sock,
            UnixStream::read_timeout,
            UnixStream::set_read_timeout,
            || read(sock, &mut buf[got..]),
        )
        .map_err(ioerr("receiving message"))?;
        if n == 0 {
            return Err(ioerr("receiving message")(
                io::ErrorKind::UnexpectedEof.into(),
            ));
        }
        got += n;
    }
    Ok(())
}

/// Receive one message and any attached fds. Only the length prefix
/// and the message body are read, so the peer's next message stays
/// queued.
fn recv_message<M: Message + Default>(sock: &UnixStream) -> Result<(M, Vec<OwnedFd>)> {
    let mut len_buf = [0u8; 4];
    let mut cmsg_buf = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(8))];
    // The first read also collects the attached fds.
    let (n, fds) = {
        let mut iov = [IoSliceMut::new(&mut len_buf)];
        let mut cmsg = RecvAncillaryBuffer::new(&mut cmsg_buf);
        let msg = uninterrupted(
            sock,
            UnixStream::read_timeout,
            UnixStream::set_read_timeout,
            || recvmsg(sock, &mut iov, &mut cmsg, RecvFlags::empty()),
        )
        .map_err(ioerr("receiving message"))?;
        let mut fds = Vec::new();
        for c in cmsg.drain() {
            if let RecvAncillaryMessage::ScmRights(received) = c {
                fds.extend(received);
            }
        }
        (msg.bytes, fds)
    };
    if n == 0 {
        return Err(Error::ConnectionClosed);
    }
    read_full(sock, &mut len_buf[n..])?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > MAX_MESSAGE {
        return Err(Error::LengthOutOfRange(len));
    }
    let mut data = vec![0u8; len];
    read_full(sock, &mut data)?;
    let value = M::decode(data.as_slice())?;
    Ok((value, fds))
}

/// Send a method call.
///
/// # Errors
/// Socket errors.
pub fn send_call(sock: &UnixStream, call: call::Call, fds: &[RawFd]) -> Result<()> {
    send_message(sock, &agent::Call { call: Some(call) }, fds)
}

/// Send a successful reply.
///
/// # Errors
/// Socket errors.
pub fn send_reply(sock: &UnixStream, reply: reply::Reply, fds: &[RawFd]) -> Result<()> {
    send_message(sock, &agent::Reply { reply: Some(reply) }, fds)
}

/// Send an error reply.
///
/// # Errors
/// Socket errors.
pub fn send_error(sock: &UnixStream, error: &str) -> Result<()> {
    send_reply(sock, reply::Reply::Error(error.to_owned()), &[])
}

/// Receive a method call.
///
/// # Errors
/// Socket errors, a closed connection, or a malformed call.
pub fn recv_call(sock: &UnixStream) -> Result<(call::Call, Vec<OwnedFd>)> {
    let (msg, fds): (agent::Call, _) = recv_message(sock)?;
    Ok((msg.call.ok_or(Error::MissingPayload("call"))?, fds))
}

/// Receive a reply; an error reply becomes an `Err`.
///
/// # Errors
/// Socket errors, a closed connection, a malformed reply, or an error
/// reply from the peer.
pub fn recv_reply(sock: &UnixStream) -> Result<(reply::Reply, Vec<OwnedFd>)> {
    let (msg, fds): (agent::Reply, _) = recv_message(sock)?;
    match msg.reply.ok_or(Error::MissingPayload("reply"))? {
        reply::Reply::Error(e) => Err(Error::Peer(e)),
        r => Ok((r, fds)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{AdoptRequest, ERROR_BUSY, StartReply};
    use std::fs;
    use std::os::fd::AsRawFd;
    use std::thread;

    #[cfg(target_os = "linux")]
    use rustix::net::sockopt::set_socket_send_buffer_size;
    #[cfg(target_os = "linux")]
    use std::{mem, ptr, sync::mpsc};

    #[test]
    fn call_roundtrip_with_fds() {
        let (a, b) = UnixStream::pair().unwrap();
        let devnull = fs::File::open("/dev/null").unwrap();
        let request = AdoptRequest {
            build_id: "b1".into(),
        };
        send_call(
            &a,
            call::Call::Adopt(request.clone()),
            &[devnull.as_raw_fd()],
        )
        .unwrap();

        let (received, fds) = recv_call(&b).unwrap();
        assert_eq!(received, call::Call::Adopt(request));
        assert_eq!(fds.len(), 1);
    }

    /// A message larger than one read buffer must be reassembled, and
    /// reading it must not consume the already-queued next message.
    /// Sent from a thread: it exceeds macOS's socket buffer.
    #[test]
    fn large_message_leaves_the_next_one_intact() {
        let (a, b) = UnixStream::pair().unwrap();
        let build_id = "x".repeat(64 * 1024);
        let request = AdoptRequest {
            build_id: build_id.clone(),
        };
        let sender = {
            thread::spawn(move || {
                send_call(&a, call::Call::Adopt(request), &[]).unwrap();
                send_reply(
                    &a,
                    reply::Reply::Start(StartReply {
                        pid: 7,
                        scratch_dir: "/scratch/next".into(),
                    }),
                    &[],
                )
                .unwrap();
            })
        };

        let (received, _) = recv_call(&b).unwrap();
        let call::Call::Adopt(received) = received else {
            panic!("unexpected call {received:?}");
        };
        assert_eq!(received.build_id, build_id);
        let (reply, _) = recv_reply(&b).unwrap();
        let reply::Reply::Start(reply) = reply else {
            panic!("unexpected reply {reply:?}");
        };
        assert_eq!(reply.scratch_dir, "/scratch/next");
        sender.join().unwrap();
    }

    #[test]
    fn reply_roundtrip() {
        let (a, b) = UnixStream::pair().unwrap();
        send_reply(
            &a,
            reply::Reply::Start(StartReply {
                pid: 42,
                scratch_dir: "/scratch/b1".into(),
            }),
            &[],
        )
        .unwrap();
        let (reply, fds) = recv_reply(&b).unwrap();
        let reply::Reply::Start(reply) = reply else {
            panic!("unexpected reply {reply:?}");
        };
        assert_eq!(reply.pid, 42);
        assert!(fds.is_empty());
    }

    #[test]
    fn error_reply_is_err() {
        let (a, b) = UnixStream::pair().unwrap();
        send_error(&a, ERROR_BUSY).unwrap();
        let err = recv_reply(&b).unwrap_err();
        assert!(err.to_string().contains("Busy"), "{err}");
    }

    #[test]
    fn closed_connection_is_err() {
        let (a, b) = UnixStream::pair().unwrap();
        drop(a);
        assert!(recv_reply(&b).is_err());
    }

    /// Runs `op` on a thread of its own and sends that thread a signal
    /// with a no-op handler every 10 ms until `op` returns: what a stop,
    /// or a freeze and resume, does to a call on a socket with a timeout.
    /// `on_signal(n)` runs after the n-th signal; past `limit` the test
    /// fails.
    #[cfg(target_os = "linux")]
    fn signalled<T: Send + 'static>(
        limit: Duration,
        op: impl FnOnce() -> T + Send + 'static,
        mut on_signal: impl FnMut(u32),
    ) -> T {
        extern "C" fn ignore(_: libc::c_int) {}
        // SAFETY: an all-zero sigaction is valid; the handler does nothing.
        let mut sa: libc::sigaction = unsafe { mem::zeroed() };
        sa.sa_sigaction = ignore as extern "C" fn(libc::c_int) as libc::sighandler_t;
        sa.sa_flags = libc::SA_RESTART;
        assert_eq!(
            unsafe { libc::sigaction(libc::SIGUSR1, &raw const sa, ptr::null_mut()) },
            0
        );
        let (tid, tid_rx) = mpsc::channel();
        let (done, done_rx) = mpsc::channel();
        thread::spawn(move || {
            tid.send(unsafe { libc::syscall(libc::SYS_gettid) })
                .unwrap();
            let _ = done.send(op());
        });
        let tid = tid_rx.recv().unwrap();
        let start = Instant::now();
        let mut n = 0;
        loop {
            if let Ok(out) = done_rx.recv_timeout(Duration::from_millis(10)) {
                return out;
            }
            assert!(start.elapsed() < limit, "the call outlasted {limit:?}");
            unsafe { libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1) };
            n += 1;
            on_signal(n);
        }
    }

    /// A signal does not end a call early: the call waiting for room
    /// goes out, and the reply that follows is read.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_signalled_call_still_goes_out_and_gets_its_reply() {
        let (a, b) = UnixStream::pair().unwrap();
        let timeout = Duration::from_secs(10);
        a.set_read_timeout(Some(timeout)).unwrap();
        a.set_write_timeout(Some(timeout)).unwrap();
        // Fill a's send buffer, so that the call waits for b to read.
        a.set_nonblocking(true).unwrap();
        while write(&a, &[0; 4096]).is_ok() {}
        a.set_nonblocking(false).unwrap();
        let request = AdoptRequest {
            build_id: "b1".into(),
        };
        let op = move || {
            let sent = send_call(&a, call::Call::Adopt(request), &[]);
            (sent, recv_reply(&a), a)
        };
        let reply = reply::Reply::Start(StartReply {
            pid: 42,
            scratch_dir: "/scratch/b1".into(),
        });
        let (sent, got, a) = signalled(timeout, op, |n| match n {
            20 => {
                b.set_nonblocking(true).unwrap();
                while read(&b, &mut [0; 4096][..]).is_ok_and(|n| n > 0) {}
            }
            40 => send_reply(&b, reply.clone(), &[]).unwrap(),
            _ => {}
        });
        sent.expect("the call goes out");
        assert_eq!(got.expect("the reply is read").0, reply);
        let put_back = (a.read_timeout().unwrap(), a.write_timeout().unwrap());
        assert_eq!(put_back, (Some(timeout), Some(timeout)));
    }

    /// The rest of a call too long for the send buffer goes out too,
    /// while the peer reads it in steps (every other signal).
    #[cfg(target_os = "linux")]
    #[test]
    fn a_signalled_long_call_still_goes_out_whole() {
        let (a, b) = UnixStream::pair().unwrap();
        let timeout = Duration::from_secs(10);
        a.set_write_timeout(Some(timeout)).unwrap();
        set_socket_send_buffer_size(&a, 4096).unwrap();
        b.set_nonblocking(true).unwrap();
        let call = call::Call::Adopt(AdoptRequest {
            build_id: "x".repeat(64 * 1024),
        });
        let op = {
            let call = call.clone();
            move || (send_call(&a, call, &[]), a)
        };
        let (mut got, mut step) = (Vec::new(), [0; 4096]);
        let (sent, a) = signalled(timeout, op, |signals| {
            if signals % 2 == 1 {
                return;
            }
            if let Ok(n) = read(&b, &mut step[..]) {
                got.extend_from_slice(&step[..n]);
            }
        });
        sent.expect("the whole call goes out");
        while let Ok(n @ 1..) = read(&b, &mut step[..]) {
            got.extend_from_slice(&step[..n]);
        }
        assert_eq!(agent::Call::decode(&got[4..]).unwrap().call, Some(call));
        drop(a);
    }

    /// Nor does a retry outlast the socket's timeout.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_signalled_read_still_ends_by_its_timeout() {
        ends_by_its_timeout(&[]);
    }

    /// Also when the message stops coming after its length.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_signalled_read_of_a_cut_message_still_ends_by_its_timeout() {
        ends_by_its_timeout(&1u32.to_le_bytes());
    }

    /// And when it stops inside the length.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_signalled_read_of_a_cut_length_still_ends_by_its_timeout() {
        ends_by_its_timeout(&[1, 0]);
    }

    /// A long call the peer stops reading ends by the send timeout.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_signalled_long_call_still_ends_by_its_timeout() {
        let (a, b) = UnixStream::pair().unwrap();
        let timeout = Duration::from_millis(200);
        a.set_write_timeout(Some(timeout)).unwrap();
        set_socket_send_buffer_size(&a, 4096).unwrap();
        let call = call::Call::Adopt(AdoptRequest {
            build_id: "x".repeat(64 * 1024),
        });
        let op = move || (send_call(&a, call, &[]), a);
        let (sent, a) = signalled(timeout * 10, op, |_| {});
        match sent {
            Err(Error::Io { source, .. }) => assert_eq!(source.kind(), io::ErrorKind::WouldBlock),
            other => panic!("not a timeout: {other:?}"),
        }
        assert_eq!(a.write_timeout().unwrap(), Some(timeout), "put back");
        drop(b);
    }

    /// A peer that closes inside a message ends the read.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_read_of_a_message_cut_by_a_close_ends() {
        let (a, b) = UnixStream::pair().unwrap();
        let timeout = Duration::from_millis(200);
        b.set_read_timeout(Some(timeout)).unwrap();
        assert_eq!(write(&a, &1u32.to_le_bytes()).unwrap(), 4);
        drop(a);
        let (got, _b) = signalled(timeout * 10, move || (recv_reply(&b), b), |_| {});
        match got {
            Err(Error::Io { source, .. }) => {
                assert_eq!(source.kind(), io::ErrorKind::UnexpectedEof);
            }
            other => panic!("not a cut message: {other:?}"),
        }
    }

    /// The peer sends `sent` and then nothing, under signals.
    #[cfg(target_os = "linux")]
    fn ends_by_its_timeout(sent: &[u8]) {
        let (a, b) = UnixStream::pair().unwrap();
        let timeout = Duration::from_millis(200);
        b.set_read_timeout(Some(timeout)).unwrap();
        assert_eq!(write(&a, sent).unwrap(), sent.len());
        let (got, b) = signalled(timeout * 10, move || (recv_reply(&b), b), |_| {});
        match got {
            Err(Error::Io { source, .. }) => assert_eq!(source.kind(), io::ErrorKind::WouldBlock),
            other => panic!("not a timeout: {other:?}"),
        }
        assert_eq!(b.read_timeout().unwrap(), Some(timeout), "put back");
        drop(a);
    }
}
