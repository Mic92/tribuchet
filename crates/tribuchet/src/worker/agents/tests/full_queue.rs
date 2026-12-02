//! Calls to an agent whose listen queue is full: Linux waits in
//! connect(2) for room there, so each connect carries its own bound.

use super::*;
use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, bind, listen};

/// `call` on a socket whose listen queue is full (an agent stopped, or
/// accepting none), and whether the call was still waiting after
/// three times `within`: a guard then closes the listener, failing a
/// connect that waits instead of hanging the test.
pub(super) fn on_a_full_queue<T>(within: Duration, call: impl FnOnce(&Path) -> T) -> (T, bool) {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("full.sock");
    let listener = rustix::net::socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC,
        None,
    )
    .unwrap();
    bind(&listener, &SocketAddrUnix::new(&socket).unwrap()).unwrap();
    // Full once it holds more than 0 connections.
    listen(&listener, 0).unwrap();
    let _queued = sockpath::connect(&socket).unwrap();
    let (returned, wait) = mpsc::channel::<()>();
    let guard = thread::spawn(move || {
        let fired = wait.recv_timeout(3 * within).is_err();
        drop(listener);
        fired
    });
    let out = call(&socket);
    let _ = returned.send(());
    (out, guard.join().unwrap())
}

/// A call to an agent with a full listen queue fails before three
/// AGENT_ANSWER bounds, as unreachable and silent: Linux otherwise
/// waits in connect(2) until the queue has room.
#[test]
fn a_full_listen_queue_bounds_the_connect() {
    let (e, waited) = on_a_full_queue(AGENT_ANSWER, |s| current_build(s).unwrap_err());
    assert!(!waited, "connect waited: {}", chain(&e));
    assert!(silent(&e), "not silent: {}", chain(&e));
    assert!(unreachable(&e), "not unreachable: {}", chain(&e));
}

/// A held adoption's connect waits its own bound, not AGENT_ANSWER.
#[test]
fn a_held_adoption_connects_within_its_own_bound() {
    let within = Duration::from_secs(1);
    let adopt = |s: &Path| AgentBuild::adopt_within(s, "b1", within).err();
    let (failed, waited) = on_a_full_queue(within, adopt);
    let Some(e) = failed else {
        panic!("adopted from a full queue");
    };
    assert!(!waited, "adopt waited past its bound: {}", chain(&e));
    assert!(silent(&e), "adopt not silent: {}", chain(&e));
}

/// A handler that does nothing: SIGUSR1 then interrupts a blocked call.
extern "C" fn take_signal(_: libc::c_int) {}

/// `call`, its thread sent SIGUSR1 whenever it is found in connect(2),
/// and how many signals were sent.
fn signalling_connect<T>(call: impl FnOnce() -> T) -> (T, u32) {
    // SAFETY: the handler does nothing; the target thread outlives the
    // signaller, which is joined before this returns.
    let handler = take_signal as extern "C" fn(libc::c_int);
    let _ = unsafe { libc::signal(libc::SIGUSR1, handler as libc::sighandler_t) };
    let target = unsafe { libc::pthread_self() };
    let tid = rustix::thread::gettid().as_raw_nonzero();
    let state = format!("/proc/self/task/{tid}/syscall");
    let connect = libc::SYS_connect.to_string();
    let (stop, stopped) = mpsc::channel::<()>();
    let signaller = thread::spawn(move || {
        let mut sent = 0;
        while let Err(mpsc::TryRecvError::Empty) = stopped.try_recv() {
            let now = fs::read_to_string(&state).unwrap_or_default();
            if now.split_whitespace().next() == Some(connect.as_str()) {
                let _ = unsafe { libc::pthread_kill(target, libc::SIGUSR1) };
                sent += 1;
            }
            thread::sleep(Duration::from_millis(1));
        }
        sent
    });
    let out = call();
    drop(stop);
    (out, signaller.join().unwrap())
}

/// Signals taken while a connect waits on a full queue neither fail it
/// early nor stretch it past its bound.
#[test]
fn a_signal_does_not_cut_or_stretch_the_connect() {
    let within = Duration::from_secs(1);
    let adopt = |s: &Path| AgentBuild::adopt_within(s, "b1", within).err();
    let call = |s: &Path| signalling_connect(|| adopt(s));
    let ((failed, sent), waited) = on_a_full_queue(within, call);
    let Some(e) = failed else {
        panic!("adopted from a full queue");
    };
    assert!(sent > 0, "no signal reached the connect");
    assert!(!waited, "signal stretched the connect: {}", chain(&e));
    assert!(silent(&e), "signalled connect not silent: {}", chain(&e));
}
