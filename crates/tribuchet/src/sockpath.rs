//! Unix socket bind/connect that tolerate paths beyond the sun_path
//! limit by chdir'ing into the parent, like Nix does.

use std::env;
use std::io;
use std::os::unix::net::{UnixListener, UnixStream};

use std::path::Path;
use std::sync::Mutex;

use rustix::io::{Errno, ioctl_fionbio};
use rustix::net::{self, AddressFamily, SocketAddrUnix, SocketType};

static CWD_LOCK: Mutex<()> = Mutex::new(());

pub fn bind(path: &Path) -> io::Result<UnixListener> {
    match UnixListener::bind(path) {
        Err(e) if too_long(&e) => in_parent_dir(path, |p| UnixListener::bind(p)),
        res => res,
    }
}

pub fn connect(path: &Path) -> io::Result<UnixStream> {
    match UnixStream::connect(path) {
        Err(e) if too_long(&e) => in_parent_dir(path, |p| UnixStream::connect(p)),
        res => res,
    }
}

/// Like `connect`, but never waits for the listener to accept: a full
/// backlog fails at once, with WouldBlock on Linux (unix_stream_connect
/// in net/unix/af_unix.c) and ConnectionRefused on macOS (unp_connect).
/// Neither returns EINPROGRESS for a Unix stream socket. The stream
/// comes back blocking.
pub fn connect_now(path: &Path) -> io::Result<UnixStream> {
    match try_connect_now(path) {
        Err(e) if too_long(&e) => in_parent_dir(path, try_connect_now),
        res => res,
    }
}

fn try_connect_now(path: &Path) -> io::Result<UnixStream> {
    #[cfg(target_os = "linux")]
    let fd = net::socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        net::SocketFlags::CLOEXEC,
        None,
    )?;
    // As std's Socket::new_raw: no SOCK_CLOEXEC on macOS, so the flag
    // is set afterwards, and SO_NOSIGPIPE keeps writes from raising SIGPIPE.
    #[cfg(not(target_os = "linux"))]
    let fd = {
        let fd = net::socket(AddressFamily::UNIX, SocketType::STREAM, None)?;
        rustix::io::fcntl_setfd(&fd, rustix::io::FdFlags::CLOEXEC)?;
        #[cfg(target_vendor = "apple")]
        net::sockopt::set_socket_nosigpipe(&fd, true)?;
        fd
    };
    ioctl_fionbio(&fd, true)?;
    net::connect(&fd, &SocketAddrUnix::new(path)?)?;
    ioctl_fionbio(&fd, false)?;
    Ok(UnixStream::from(fd))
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
        let client = thread::spawn(move || {
            connect(&sock).unwrap();
            connect_now(&sock).unwrap()
        });
        listener.accept().unwrap();
        listener.accept().unwrap();
        client.join().unwrap();
    }
}
