use super::*;
use std::collections::HashMap;
use std::os::fd::IntoRawFd;
use std::{env, thread};

use crate::tmpdir::pack_zstd_dir;
use crate::worker::agent;

#[cfg(target_os = "linux")]
use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, bind, listen};
#[cfg(target_os = "linux")]
use std::sync::mpsc;

/// A dev-mode agent: self-bound socket, same uid.
pub(in crate::worker) fn spawn_agent(socket: &Path, state_dir: PathBuf) -> Result<()> {
    let listener = sockpath::bind(socket)?;
    thread::spawn(move || {
        let _ = agent::run(&agent::Options {
            socket: None,
            listen_fd: Some(listener.into_raw_fd()),
            state_dir,
            worker_uid: None,
            uid_base: None,
            dedicated_uid: false,
        });
    });
    Ok(())
}

/// A dev-mode agent plus a staged tmp dir pack for it, shared by
/// the tests below.
pub(in crate::worker) fn spawn_test_agent(dir: &Path) -> Result<(PathBuf, PathBuf)> {
    let socket = dir.join("agent.sock");
    spawn_agent(&socket, dir.join("state"))?;
    // build dir carrying .attrs.json, like the client pack
    let build = dir.join("top/build");
    fs::create_dir_all(&build)?;
    fs::write(build.join(".attrs.json"), "{}")?;
    let pack_path = dir.join("top.tmpdir.zst");
    fs::write(&pack_path, pack_zstd_dir(&build)?)?;
    Ok((socket, pack_path))
}

pub(in crate::worker) fn start_request(
    build_id: &str,
    script: String,
    outputs: Vec<String>,
) -> StartRequest {
    StartRequest {
        build_id: build_id.into(),
        builder: "/bin/sh".into(),
        args: vec!["-c".into(), script],
        // A real assignment's env carries PATH; the scripts here
        // need it for mkdir.
        env: HashMap::from([
            ("NIX_BUILD_TOP".into(), "/build".into()),
            ("PATH".into(), env::var("PATH").unwrap_or_default()),
        ]),
        tmp_dir_in_sandbox: "/build".into(),
        profile: String::new(),
        sandbox_json: None,
        outputs,
        memory_max_bytes: None,
    }
}

/// Full lifecycle against a real agent on the same uid, without a
/// seatbelt profile (not permitted inside the Nix build sandbox):
/// Start with a tmp dir tar, exit notice, Adopt of the finished
/// build, Finish, Cleanup.
#[test]
fn agent_runs_a_build_end_to_end() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (socket, pack_path) = spawn_test_agent(dir.path())?;
    let build_id = "0123456789abcdef0123456789abcdef";
    let output = dir.path().join("fake-output");
    let req = start_request(
        build_id,
        format!(
            "test -f .attrs.json || exit 2; \
             test \"$NIX_BUILD_TOP\" = \"$PWD\" || exit 3; \
             echo built; mkdir {out}; echo data > {out}/file",
            out = output.display()
        ),
        vec![output.to_string_lossy().into_owned()],
    );
    let log_path = dir.path().join("build.log");
    let log_w = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let build = AgentBuild::start(&socket, &req, &fs::File::open(&pack_path)?, &log_w)?;
    assert!(build.pid > 0);
    let exit = build.wait_exit()?;
    assert_eq!(exit.exit_code, 0);
    assert!(exit.peak_memory_bytes > 0, "no memory reported");

    let log = fs::read_to_string(&log_path)?;
    assert!(log.contains("built"), "log: {log}");

    let (_, exit) = AgentBuild::adopt(&socket, build_id)?;
    assert_eq!(exit, Some(0));

    finish(&socket, build_id)?;
    assert_eq!(fs::read_to_string(output.join("file"))?, "data\n");

    cleanup(&socket, build_id)?;
    assert!(!output.exists());
    assert!(!build.scratch_dir.exists());
    Ok(())
}

/// Darwin refuses to set a timeout on a connection the agent already
/// closed (EINVAL); nothing on it can block, so that is no error.
/// Every other failure to bound a call still is.
#[test]
fn a_closed_connection_has_nothing_to_bound() {
    let shut_down = io::Error::from_raw_os_error(libc::EINVAL);
    assert!(unless_shut_down(Err(shut_down)).is_ok());
    let bad_fd = io::Error::from_raw_os_error(libc::EBADF);
    assert!(unless_shut_down(Err(bad_fd)).is_err());
    let (conn, _peer) = UnixStream::pair().unwrap();
    let zero = conn.set_read_timeout(Some(Duration::ZERO));
    assert!(unless_shut_down(zero).is_err());
}

/// `bound` on a connection its peer left: macOS shuts it down both ways
/// (unp_disconnect) and refuses the timeouts there with EINVAL; Linux
/// sets them, so on Linux this passes with or without `unless_shut_down`.
#[test]
fn bounding_a_connection_whose_peer_left_succeeds() {
    let (conn, peer) = UnixStream::pair().unwrap();
    drop(peer);
    bound(&conn, Some(AGENT_ANSWER)).unwrap();
    bound(&conn, None).unwrap();
}

/// Kills the build when dropped, so a test that fails early leaves no
/// builder running; within AGENT_ANSWER, so a wedged agent fails the
/// test rather than hanging it.
struct KillOnDrop<'a>(&'a Path, &'a str);

impl Drop for KillOnDrop<'_> {
    fn drop(&mut self) {
        let build_id = self.1.into();
        let call = call::Call::Kill(KillRequest { build_id });
        let _ = connect_bounded(self.0).and_then(|conn| control_on(&conn, call));
    }
}

/// Only the agent's reply to Adopt is waited for a bounded time. The
/// lease it returns for a running build waits for the build's exit,
/// however late. The Start lease keeps no bound either, the connect's
/// included.
#[test]
fn an_adopted_lease_has_no_bound() {
    let dir = tempfile::tempdir().unwrap();
    let (socket, pack_path) = spawn_test_agent(dir.path()).unwrap();
    let build_id = "00000000000000000000000000000004";
    let req = start_request(build_id, "exec sleep 600".into(), vec![]);
    let pack = fs::File::open(&pack_path).unwrap();
    let log = fs::File::create(dir.path().join("build.log")).unwrap();
    let started = AgentBuild::start(&socket, &req, &pack, &log).unwrap();
    let _killed = KillOnDrop(&socket, build_id);
    let sends = started.conn.write_timeout().unwrap();
    assert_eq!(
        sends, None,
        "the Start lease keeps the connect's send bound"
    );
    let (adopted, exit) = AgentBuild::adopt(&socket, build_id).unwrap();
    assert_eq!(exit, None);
    assert_eq!(adopted.conn.read_timeout().unwrap(), None);
    assert_eq!(adopted.conn.write_timeout().unwrap(), None);
    kill(&socket, build_id).unwrap();
    adopted.wait_exit().unwrap();
    cleanup(&socket, build_id).unwrap();
}

/// A stopped socket unit's file, a missing socket and one that
/// drops the call unanswered (a failing agent service) sit on top
/// of the free list. The build skips them and lands on the live
/// agent. An error the agent replies with leaves it in the pool.
#[test]
fn start_skips_unreachable_agents() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (live, pack_path) = spawn_test_agent(dir.path())?;
    let stale = dir.path().join("stale.sock");
    drop(sockpath::bind(&stale)?);
    let missing = dir.path().join("missing.sock");
    let dead = dir.path().join("dead.sock");
    let listener = sockpath::bind(&dead)?;
    thread::spawn(move || drop(listener.accept()));
    let mut sockets = vec![live.clone(), missing.clone(), stale.clone()];
    sockets.push(dead.clone());
    let pool = AgentPool::new(sockets);
    let build_id = "00000000000000000000000000000002";
    let req = start_request(build_id, "true".into(), vec![]);
    let pack = fs::File::open(&pack_path)?;
    let log = fs::File::create(dir.path().join("build.log"))?;
    let (socket, build) = pool.start(&req, &pack, &log, || false, || {})?;
    assert_eq!(socket, live);
    assert_eq!(build.wait_exit()?.exit_code, 0);
    assert_eq!(pool.down_sockets(), vec![dead, stale, missing]);
    assert_eq!(pool.usable(), 1);
    pool.release(live.clone());
    let busy = pool.start(&req, &pack, &log, || false, || {});
    assert!(busy.is_err());
    assert_eq!(pool.usable(), 1);
    cleanup(&live, build_id)
}

/// With no agent reachable a build waits instead of failing, until
/// it is cancelled or an agent is back.
#[test]
fn start_waits_for_an_agent() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (_, pack_path) = spawn_test_agent(dir.path())?;
    let socket = dir.path().join("down.sock");
    let pool = AgentPool::new(vec![socket.clone()]);
    let build_id = "00000000000000000000000000000003";
    let req = start_request(build_id, "true".into(), vec![]);
    let pack = fs::File::open(&pack_path)?;
    let log = fs::File::create(dir.path().join("build.log"))?;
    let Err(e) = pool.start(&req, &pack, &log, || true, || {}) else {
        panic!("started on an unreachable agent");
    };
    assert_eq!(chain(&e), "build cancelled");
    thread::scope(|s| {
        let started = s.spawn(|| pool.start(&req, &pack, &log, || false, || {}));
        thread::sleep(Duration::from_millis(1500));
        assert!(!started.is_finished(), "the build did not wait");
        spawn_agent(&socket, dir.path().join("down"))?;
        pool.release(socket.clone());
        let (leased, build) = started.join().unwrap()?;
        assert_eq!(leased, socket);
        assert_eq!(build.wait_exit()?.exit_code, 0);
        cleanup(&socket, build_id)
    })
}

/// `call` on a socket whose listen queue is full (an agent stopped, or
/// accepting none), and whether the call was still waiting after
/// three times `within`: a guard then closes the listener, failing a
/// connect that waits instead of hanging the test.
#[cfg(target_os = "linux")]
fn on_a_full_queue<T>(within: Duration, call: impl FnOnce(&Path) -> T) -> (T, bool) {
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
#[cfg(target_os = "linux")]
#[test]
fn a_full_listen_queue_bounds_the_connect() {
    let (e, waited) = on_a_full_queue(AGENT_ANSWER, |s| current_build(s).unwrap_err());
    assert!(!waited, "connect waited: {}", chain(&e));
    assert!(silent(&e), "not silent: {}", chain(&e));
    assert!(unreachable(&e), "not unreachable: {}", chain(&e));
}

/// A held adoption's connect waits its own bound, not AGENT_ANSWER.
#[cfg(target_os = "linux")]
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
#[cfg(target_os = "linux")]
extern "C" fn take_signal(_: libc::c_int) {}

/// `call`, its thread sent SIGUSR1 whenever it is found in connect(2),
/// and how many signals were sent.
#[cfg(target_os = "linux")]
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
#[cfg(target_os = "linux")]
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

/// The generated seatbelt profile, applied by a real agent: the
/// derivation env arrives, worker secrets are unreadable, writes
/// stay confined to the scratch dir and the declared output.
/// Skipped inside the Nix build sandbox (sandbox_init is not
/// permitted there); `nix develop -c cargo test` runs it.
#[cfg(target_os = "macos")]
#[test]
fn seatbelt_profile_confines_the_builder() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (socket, pack_path) = spawn_test_agent(dir.path())?;
    let build_id = "00000000000000000000000000000001";
    // Canonical paths: the profile's path filters only match
    // canonical paths and macOS temp dirs live under the /var
    // symlink. Real outputs are /nix/store paths, already canonical.
    let dir_path = dir.path().canonicalize()?;
    let output = dir_path.join("fake-output");
    let secret = dir_path.join("secret");
    fs::write(&secret, "key-material")?;
    let outside = dir_path.join("outside");
    let outputs = vec![output.to_string_lossy().into_owned()];
    let mut req = start_request(
        build_id,
        // Each escape attempt exits with its own code so a failure
        // names the broken rule.
        format!(
            "test \"$NIX_BUILD_TOP\" = \"$PWD\" || exit 3; \
             cat {secret} 2>/dev/null && exit 4; \
             echo escaped > {outside} 2>/dev/null && exit 5; \
             echo scratch > scratch-file || exit 6; \
             mkdir {out} && echo data > {out}/file",
            secret = secret.display(),
            outside = outside.display(),
            out = output.display()
        ),
        outputs.clone(),
    );
    req.profile = seatbelt_profile(&outputs, &[secret], false, false)?;
    let log_w = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir_path.join("build.log"))?;
    let build = AgentBuild::start(&socket, &req, &fs::File::open(&pack_path)?, &log_w)?;
    assert_eq!(build.wait_exit()?.exit_code, 0);
    assert!(!outside.exists());
    finish(&socket, build_id)?;
    assert_eq!(fs::read_to_string(output.join("file"))?, "data\n");
    cleanup(&socket, build_id)?;
    Ok(())
}
