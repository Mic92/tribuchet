//! Unix socket bind/connect that tolerate paths beyond the sun_path
//! limit by chdir'ing into the parent, like Nix does.

use std::env;
use std::io;
use std::os::unix::net::{UnixListener, UnixStream};

use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::time::Instant;

use rustix::io::Errno;
#[cfg(target_os = "linux")]
use rustix::net::sockopt::{Timeout, set_socket_timeout};
#[cfg(target_os = "linux")]
use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, socket_with};

static CWD_LOCK: Mutex<()> = Mutex::new(());

pub fn bind(path: &Path) -> io::Result<UnixListener> {
    match UnixListener::bind(path) {
        Err(e) if too_long(&e) => in_parent_dir(path, |p| UnixListener::bind(p)),
        res => res,
    }
}

/// An unbounded connect, for tests that queue a connection.
#[cfg(test)]
pub fn connect(path: &Path) -> io::Result<UnixStream> {
    match UnixStream::connect(path) {
        Err(e) if too_long(&e) => in_parent_dir(path, |p| UnixStream::connect(p)),
        res => res,
    }
}

/// Connect, failing with WouldBlock once the listener's queue has
/// stayed full for `within`: on Linux connect(2) waits for room in it
/// until SO_SNDTIMEO, without one for ever; a signal does not end it
/// early. Elsewhere a full queue refuses at once.
pub fn connect_within(path: &Path, within: Duration) -> io::Result<UnixStream> {
    match connect_bounded(path, within) {
        Err(e) if too_long(&e) => in_parent_dir(path, |p| connect_bounded(p, within)),
        res => res,
    }
}

#[cfg(target_os = "linux")]
fn connect_bounded(path: &Path, within: Duration) -> io::Result<UnixStream> {
    let fd = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC,
        None,
    )?;
    let addr = SocketAddrUnix::new(path)?;
    let deadline = Instant::now() + within;
    loop {
        // A signal ends the wait with EINTR before the socket connects,
        // not restarted under SO_SNDTIMEO: wait out what is left.
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        set_socket_timeout(&fd, Timeout::Send, Some(left))?;
        match rustix::net::connect(&fd, &addr) {
            Err(Errno::INTR) => {}
            res => return res.map(|()| UnixStream::from(fd)).map_err(io::Error::from),
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn connect_bounded(path: &Path, _within: Duration) -> io::Result<UnixStream> {
    UnixStream::connect(path)
}

fn too_long(e: &io::Error) -> bool {
    // Rust reports an over-long path as InvalidInput before the syscall.
    e.kind() == io::ErrorKind::InvalidInput
        || e.raw_os_error() == Some(Errno::NAMETOOLONG.raw_os_error())
}

fn in_parent_dir<T>(path: &Path, f: impl FnOnce(&Path) -> io::Result<T>) -> io::Result<T> {
    let err = || io::Error::new(io::ErrorKind::InvalidInput, "socket path unusable");
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    let (Some(parent), Some(name)) = (parent, path.file_name()) else {
        return Err(err());
    };
    let _guard = CWD_LOCK.lock().unwrap();
    let old = env::current_dir()?;
    env::set_current_dir(parent)?;
    let res = f(Path::new(name));
    let _ = env::set_current_dir(old);
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, thread};

    #[test]
    fn long_socket_paths_bind_and_connect() {
        let dir = tempfile::tempdir().unwrap();
        let deep = dir.path().join("a".repeat(60)).join("b".repeat(60));
        fs::create_dir_all(&deep).unwrap();
        let sock = deep.join("agent.sock");
        assert!(sock.as_os_str().len() > 104);
        let listener = bind(&sock).unwrap();
        let path = sock.clone();
        let client = thread::spawn(move || connect(&path).unwrap());
        listener.accept().unwrap();
        client.join().unwrap();
        connect_within(&sock, Duration::from_secs(1)).unwrap();
        listener.accept().unwrap();
    }
}
