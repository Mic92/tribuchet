use super::*;
use std::collections::HashMap;
use std::os::fd::IntoRawFd;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, mpsc};
use std::time::Instant;
use std::{env, thread};

use crate::errors::chain;
use crate::tmpdir::pack_zstd_dir;
use crate::worker::lease::{Lease, Pool};
use crate::worker::resume::ResumeState;
use crate::worker::{WorkerCtx, agent, build, sandbox, unix_now};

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
/// however late.
#[test]
fn an_adopted_lease_has_no_bound() {
    let dir = tempfile::tempdir().unwrap();
    let (socket, pack_path) = spawn_test_agent(dir.path()).unwrap();
    let build_id = "00000000000000000000000000000004";
    let req = start_request(build_id, "exec sleep 600".into(), vec![]);
    let pack = fs::File::open(&pack_path).unwrap();
    let log = fs::File::create(dir.path().join("build.log")).unwrap();
    let _started = AgentBuild::start(&socket, &req, &pack, &log).unwrap();
    let _killed = KillOnDrop(&socket, build_id);
    let (adopted, exit) = AgentBuild::adopt(&socket, build_id).unwrap();
    assert_eq!(exit, None);
    assert_eq!(adopted.conn.read_timeout().unwrap(), None);
    assert_eq!(adopted.conn.write_timeout().unwrap(), None);
    kill(&socket, build_id).unwrap();
    adopted.wait_exit().unwrap();
    cleanup(&socket, build_id).unwrap();
}

/// A start's lease and its outcome, from the thread it runs on.
pub(in crate::worker) type Started = mpsc::Receiver<(Lease, Result<(PathBuf, AgentBuild)>)>;

/// `lease` started on a thread of its own with the pack and log in `dir`.
/// `cancelled` is looked at under the pool's lock; the counter returned
/// counts the looks.
pub(in crate::worker) fn start_on_thread(
    mut lease: Lease,
    dir: &Path,
    build_id: &str,
    cancelled: impl Fn() -> bool + Send + 'static,
) -> (Started, Arc<AtomicUsize>) {
    let looks = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = mpsc::channel();
    let req = start_request(build_id, "true".into(), vec![]);
    let (dir, counter) = (dir.to_path_buf(), looks.clone());
    thread::spawn(move || {
        let pack = fs::File::open(dir.join("top.tmpdir.zst")).unwrap();
        let log = fs::File::create(dir.join("build.log")).unwrap();
        let look = || {
            counter.fetch_add(1, SeqCst);
            cancelled()
        };
        let started = lease.start(&req, &pack, &log, look, || {});
        let _ = tx.send((lease, started.map_err(|e| *e)));
    });
    (rx, looks)
}

/// Until the start waits for an agent: its second look at its cancel is
/// the last step before the wait, under the pool's lock, which a wake
/// takes first; so a wake from now on reaches the wait. 30 s at most.
pub(in crate::worker) fn until_waiting(looks: &AtomicUsize) {
    let since = Instant::now();
    while looks.load(SeqCst) < 2 {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "no wait after 30 s"
        );
        thread::yield_now();
    }
}

/// What a start gives within 30 s: one no wake reaches fails the test
/// instead of hanging it.
pub(in crate::worker) fn within(started: &Started) -> (Lease, Result<(PathBuf, AgentBuild)>) {
    let started = started.recv_timeout(Duration::from_secs(30));
    started.expect("a start still waits after 30 s: no wake reached it")
}

/// A stopped socket unit's file, a missing socket and one that drops the
/// call unanswered (a failing agent service) are leased first. The build
/// skips them, setting each down, and starts on the live agent. A lease
/// whose start the agent refuses (Busy) keeps its agent.
#[test]
fn a_lease_skips_unreachable_agents() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (live, _) = spawn_test_agent(dir.path()).expect("agent");
    let stale = dir.path().join("stale.sock");
    drop(sockpath::bind(&stale).expect("bind"));
    let missing = dir.path().join("missing.sock");
    let dead = dir.path().join("dead.sock");
    let listener = sockpath::bind(&dead).expect("bind");
    thread::spawn(move || drop(listener.accept()));
    let sockets = vec![live.clone(), missing.clone(), stale.clone(), dead.clone()];
    let pool = Pool::new(sockets, 4);
    let build_id = "00000000000000000000000000000002";
    let first = start_on_thread(pool.lease().unwrap(), dir.path(), build_id, || false);
    let (first, started) = within(&first.0);
    let (socket, build) = started.expect("start");
    assert_eq!(
        (socket, build.wait_exit().expect("exit").exit_code),
        (live.clone(), 0)
    );
    assert_eq!(pool.down_sockets(), vec![dead, stale, missing]);
    drop(first);
    let busy = start_on_thread(pool.lease().unwrap(), dir.path(), build_id, || false);
    let (_busy, refused) = within(&busy.0);
    assert!(refused.is_err());
    let room = pool.room();
    assert_eq!((pool.idle_sockets().len(), room.capacity), (0, 1));
    cleanup(&live, build_id).expect("cleanup");
}

/// With no agent free a start looks at its cancel first: cancelled, it
/// fails, still counted.
#[test]
fn a_cancelled_start_with_no_agent_fails() {
    let dir = tempfile::tempdir().unwrap();
    spawn_test_agent(dir.path()).unwrap();
    let pool = Pool::new(vec![dir.path().join("down.sock")], 1);
    let id = "00000000000000000000000000000003";
    let (lease, started) =
        within(&start_on_thread(pool.lease().unwrap(), dir.path(), id, || true).0);
    assert_eq!(
        started.err().map(|e| chain(&e)).as_deref(),
        Some("build cancelled")
    );
    assert_eq!((pool.room().capacity, pool.room().leases), (0, 1));
    drop(lease);
}

/// A start waiting for an agent is woken by a probe that reaches its own
/// agent again (the rescan's), and starts there.
#[test]
fn a_waiting_start_wakes_for_an_agent_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    spawn_test_agent(dir.path()).expect("agent");
    let socket = dir.path().join("down.sock");
    let pool = Pool::new(vec![socket.clone()], 1);
    let id = "00000000000000000000000000000005";
    let (started, looks) = start_on_thread(pool.lease().unwrap(), dir.path(), id, || false);
    until_waiting(&looks);
    spawn_agent(&socket, dir.path().join("back")).expect("agent back");
    pool.probe_up(&socket);
    let (_lease, started) = within(&started);
    let (leased, build) = started.expect("start");
    assert_eq!(
        (leased, build.wait_exit().expect("exit").exit_code),
        (socket.clone(), 0)
    );
    cleanup(&socket, id).expect("cleanup");
}

/// A start waiting for an agent is woken by another build's lease given
/// back, and starts on its agent.
#[test]
fn a_waiting_start_wakes_for_a_lease_given_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (live, _) = spawn_test_agent(dir.path()).expect("agent");
    let missing = dir.path().join("missing.sock");
    let pool = Pool::new(vec![missing, live.clone()], 2);
    let other = pool.lease().unwrap();
    let id = "00000000000000000000000000000006";
    let (started, looks) = start_on_thread(pool.lease().unwrap(), dir.path(), id, || false);
    until_waiting(&looks);
    drop(other);
    let (_lease, started) = within(&started);
    let (leased, build) = started.expect("start");
    assert_eq!(
        (leased, build.wait_exit().expect("exit").exit_code),
        (live.clone(), 0)
    );
    cleanup(&live, id).expect("cleanup");
}

/// A build under supervision is ended for its timeout only once the
/// clock is past the deadline's second, never within it. The builder
/// ends by itself, failing, should nothing end it.
#[test]
fn a_supervised_build_outlasts_its_deadlines_second() {
    let dir = tempfile::tempdir().unwrap();
    let (socket, pack_path) = spawn_test_agent(dir.path()).unwrap();
    let build_id = "00000000000000000000000000000002";
    let req = start_request(build_id, "sleep 600; exit 3".into(), vec![]);
    let log_w = fs::File::create(dir.path().join("build.log")).unwrap();
    let pack = fs::File::open(&pack_path).unwrap();
    let build = AgentBuild::start(&socket, &req, &pack, &log_w).unwrap();
    let st = ResumeState {
        dedupe_key: String::new(),
        build_id: build_id.into(),
        pid: build.pid,
        spec: sandbox::SandboxSpec::default(),
        deadline_unix: Some(unix_now() + 1),
        max_silent_secs: 0,
        agent_socket: socket.clone(),
    };
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    let fin = build::supervise_agent(&ctx, &st, dir.path().into(), &socket, build);
    assert_eq!(fin.error, "build timed out");
    assert!(
        st.deadline_unix.is_some_and(|d| unix_now() > d),
        "ended within its deadline's second"
    );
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
