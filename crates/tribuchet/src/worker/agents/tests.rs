use super::*;
use std::collections::HashMap;
use std::os::{fd::IntoRawFd, unix::net::UnixListener};
use std::sync::mpsc;
use std::{env, thread};

use sandbox_proto::agent::{Empty, StartReply};

use crate::tmpdir::pack_zstd_dir;
use crate::worker::build::supervise_agent;
use crate::worker::resume::ResumeState;
use crate::worker::{WorkerCtx, agent, sandbox, unix_now};

#[cfg(target_os = "linux")]
mod full_queue;
mod start;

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
    let pack = fs::File::open(&pack_path)?;
    let build = AgentBuild::start(&socket, &req, &pack, &log_w, None)?;
    assert!(build.pid > 0);
    let exit = build.wait_exit()?;
    assert_eq!(exit.exit_code, 0);
    assert!(exit.peak_memory_bytes > 0, "no memory reported");

    let log = fs::read_to_string(&log_path)?;
    assert!(log.contains("built"), "log: {log}");

    let (_, exit) = AgentBuild::adopt(&socket, build_id)?;
    assert_eq!(exit, Some(0));

    finish(&socket, build_id, None)?;
    assert_eq!(fs::read_to_string(output.join("file"))?, "data\n");

    cleanup(&socket, build_id, None)?;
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
    let started = AgentBuild::start(&socket, &req, &pack, &log, None).unwrap();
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
    cleanup(&socket, build_id, None).unwrap();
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
    let (socket, build) = pool.start(&req, &pack, &log, None, || false, || {})?;
    assert_eq!(socket, live);
    assert_eq!(build.wait_exit()?.exit_code, 0);
    assert_eq!(pool.down_sockets(), vec![dead, stale, missing]);
    assert_eq!(pool.usable(), 1);
    pool.release(live.clone());
    let busy = pool.start(&req, &pack, &log, None, || false, || {});
    assert!(busy.is_err());
    assert_eq!(pool.usable(), 1);
    cleanup(&live, build_id, None)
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
    let Err(e) = pool.start(&req, &pack, &log, None, || true, || {}) else {
        panic!("started on an unreachable agent");
    };
    assert_eq!(chain(&e), "build cancelled");
    thread::scope(|s| {
        let started = s.spawn(|| pool.start(&req, &pack, &log, None, || false, || {}));
        thread::sleep(Duration::from_millis(1500));
        assert!(!started.is_finished(), "the build did not wait");
        spawn_agent(&socket, dir.path().join("down"))?;
        pool.release(socket.clone());
        let (leased, build) = started.join().unwrap()?;
        assert_eq!(leased, socket);
        assert_eq!(build.wait_exit()?.exit_code, 0);
        cleanup(&socket, build_id, None)
    })
}

/// A Kill the agent takes and never answers fails within AGENT_ANSWER
/// instead of holding the build's supervision for ever.
#[test]
fn a_silent_agent_does_not_hold_a_kill() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("silent.sock");
    // Bound and never accepted: the call is taken, no reply comes.
    let _silent = sockpath::bind(&socket).unwrap();
    let (done, killed) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(kill(&socket, "b1"));
    });
    let killed = killed
        .recv_timeout(Duration::from_secs(30))
        .expect("kill still waits on the silent agent after 30 s");
    let Err(e) = killed else {
        panic!("a silent agent answered the kill");
    };
    assert!(unreachable(&e), "{}", chain(&e));
}

/// Finish or Cleanup on its own thread, to an agent bound at `name`
/// that takes the call and never answers. Dropping the listener closes
/// the connection.
fn call_silent_agent(
    dir: &Path,
    name: &str,
    call: fn(&Path, &str, Option<Duration>) -> Result<()>,
    within: Option<Duration>,
) -> (UnixListener, mpsc::Receiver<Result<()>>) {
    let socket = dir.join(name);
    let silent = sockpath::bind(&socket).unwrap();
    let (done, answered) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(call(&socket, "b1", within));
    });
    (silent, answered)
}

/// Where the build has a time limit, Finish and Cleanup to an agent
/// that never answers fail within the bound they are given.
#[test]
fn finish_and_cleanup_end_within_a_declared_bound() {
    let dir = tempfile::tempdir().unwrap();
    let within = Some(Duration::from_secs(1));
    let (_f, finished) = call_silent_agent(dir.path(), "finish.sock", finish, within);
    let (_c, cleaned) = call_silent_agent(dir.path(), "cleanup.sock", cleanup, within);
    let observe = Duration::from_secs(30);
    let finished = finished
        .recv_timeout(observe)
        .expect("finish still waits on the silent agent after 30 s");
    let cleaned = cleaned
        .recv_timeout(observe)
        .expect("cleanup still waits on the silent agent after 30 s");
    for (call, res) in [("finish", finished), ("cleanup", cleaned)] {
        let Err(e) = res else {
            panic!("a silent agent answered {call}");
        };
        assert!(unreachable(&e), "{call}: {}", chain(&e));
    }
}

/// Without a time limit Finish and Cleanup are not bounded: they wait
/// on an agent that never answers until its connection closes.
#[test]
fn finish_and_cleanup_set_no_bound_without_a_limit() {
    let dir = tempfile::tempdir().unwrap();
    let (f, finished) = call_silent_agent(dir.path(), "finish.sock", finish, None);
    let (c, cleaned) = call_silent_agent(dir.path(), "cleanup.sock", cleanup, None);
    // Well past AGENT_ANSWER: a bound of that order has ended the
    // calls by now.
    thread::sleep(Duration::from_secs(30));
    let waiting = |rx: &mpsc::Receiver<_>| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty));
    assert!(waiting(&finished), "finish gave up with no limit");
    assert!(waiting(&cleaned), "cleanup gave up with no limit");
    drop((f, c));
    let observe = Duration::from_secs(30);
    let finished = finished
        .recv_timeout(observe)
        .expect("finish still waits after its agent closed");
    let cleaned = cleaned
        .recv_timeout(observe)
        .expect("cleanup still waits after its agent closed");
    assert!(
        finished.is_err() && cleaned.is_err(),
        "a closed agent answered"
    );
}

/// An agent that starts a build and never reports its exit, as for a
/// builder in uninterruptible sleep. Kill gets an error when
/// `kill_fails`, every other call an empty reply.
fn spawn_stuck_agent(socket: &Path, kill_fails: bool) {
    let listener = sockpath::bind(socket).unwrap();
    thread::spawn(move || {
        let mut held = Vec::new();
        for conn in listener.incoming().flatten() {
            let Ok((call, _)) = framing::recv_call(&conn) else {
                continue;
            };
            let _ = match call {
                call::Call::Start(_) => {
                    framing::send_reply(&conn, reply::Reply::Start(StartReply::default()), &[])
                }
                call::Call::Kill(_) if kill_fails => framing::send_error(&conn, "kill failed"),
                _ => framing::send_reply(&conn, reply::Reply::Empty(Empty {}), &[]),
            };
            held.push(conn);
        }
    });
}

/// A killed build whose builder never exits fails AGENT_ANSWER after
/// the kill, whether the kill failed or was answered.
#[test]
fn a_killed_build_that_never_exits_fails() {
    for kill_fails in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("stuck.sock");
        spawn_stuck_agent(&socket, kill_fails);
        let pack = fs::File::create(dir.path().join("pack")).unwrap();
        let log = fs::File::create(dir.path().join("build.log")).unwrap();
        let req = start_request("b1", "true".into(), vec![]);
        let build = AgentBuild::start(&socket, &req, &pack, &log, None).unwrap();
        // Read as an adopted build's state is; its deadline has passed.
        let st: ResumeState = serde_json::from_value(serde_json::json!({
            "dedupe_key": "key-b1",
            "build_id": "b1",
            "pid": build.pid,
            "spec": sandbox::SandboxSpec::default(),
            "deadline_unix": 0,
            "agent_socket": &socket,
        }))
        .unwrap();
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
        let build_dir = dir.path().to_path_buf();
        let (done, finished) = mpsc::channel();
        thread::spawn(move || {
            let _ = done.send(supervise_agent(&ctx, &st, build_dir, &socket, build));
        });
        let fin = finished
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|_| {
                panic!("still waits on a killed builder after 30 s ({kill_fails})")
            });
        assert_eq!((fin.exit_code, fin.error.as_str()), (1, "build timed out"));
    }
}

/// An agent whose builds exit with `exit_code` at once, and which drops
/// every Finish and Cleanup unanswered. A failed build gets no Finish,
/// so only its Cleanup is lost.
fn spawn_agent_dropping_finish(socket: &Path, exit_code: i32) {
    let listener = sockpath::bind(socket).unwrap();
    thread::spawn(move || {
        let mut held = Vec::new();
        for conn in listener.incoming().flatten() {
            let Ok((call, _)) = framing::recv_call(&conn) else {
                continue;
            };
            let replies = match call {
                call::Call::Start(_) => vec![
                    reply::Reply::Start(StartReply::default()),
                    reply::Reply::Exit(ExitNotice {
                        exit_code,
                        ..ExitNotice::default()
                    }),
                ],
                call::Call::Finish(_) | call::Call::Cleanup(_) => continue,
                _ => vec![reply::Reply::Empty(Empty {})],
            };
            for r in replies {
                let _ = framing::send_reply(&conn, r, &[]);
            }
            held.push(conn);
        }
    });
}

/// Supervise a build exiting with `exit_code` on an agent that drops
/// Finish and Cleanup, with `deadline`; then whether the next build
/// gets that agent.
fn next_build_gets_a_lost_agent(exit_code: i32, deadline: Option<u64>) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("lost.sock");
    spawn_agent_dropping_finish(&socket, exit_code);
    let pack = fs::File::create(dir.path().join("pack")).unwrap();
    let log = fs::File::create(dir.path().join("build.log")).unwrap();
    let req = start_request("b1", "true".into(), vec![]);
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![socket]).unwrap();
    let (leased, build) = ctx
        .agents
        .start(&req, &pack, &log, None, || false, || {})
        .unwrap();
    let st: ResumeState = serde_json::from_value(serde_json::json!({
        "dedupe_key": "key-b1",
        "build_id": "b1",
        "pid": build.pid,
        "spec": sandbox::SandboxSpec::default(),
        "deadline_unix": deadline,
        "agent_socket": &leased,
    }))
    .unwrap();
    let (task_ctx, build_dir) = (ctx.clone(), dir.path().to_path_buf());
    let (done, finished) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(supervise_agent(&task_ctx, &st, build_dir, &leased, build));
    });
    let fin = finished
        .recv_timeout(Duration::from_secs(30))
        .expect("the build is still supervised after 30 s");
    assert_eq!(fin.exit_code, 1, "{}", fin.error);
    let next = ctx.agents.start(&req, &pack, &log, None, || true, || {});
    next.is_ok()
}

/// Where the build has a time limit, an agent that Finish found
/// unreachable may still be in that call: it is marked down for the
/// rescan, not handed to the next build. Without a limit it is
/// released, as before.
#[test]
fn an_agent_lost_in_finish_does_not_take_the_next_build() {
    let taken = next_build_gets_a_lost_agent(0, Some(unix_now() + 3600));
    assert!(!taken, "the lost agent took the next build");
    let taken = next_build_gets_a_lost_agent(0, None);
    assert!(taken, "with no limit the agent was not released");
}

/// A failed build gets no Finish: an agent lost in its Cleanup alone
/// is marked down too, where the build has a time limit.
#[test]
fn an_agent_lost_in_cleanup_does_not_take_the_next_build() {
    let taken = next_build_gets_a_lost_agent(1, Some(unix_now() + 3600));
    assert!(!taken, "the agent lost in Cleanup took the next build");
}

/// Marking down a socket the pool does not hold changes nothing: it is
/// not counted down, so the usable count cannot underflow.
#[test]
fn marking_down_a_socket_not_in_the_pool_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let pool = AgentPool::new(vec![dir.path().join("1.sock")]);
    let marked = pool.mark_down(&dir.path().join("other.sock"));
    assert!(!marked, "a socket not in the pool was marked down");
    assert_eq!((pool.usable(), pool.down_sockets().len()), (1, 0));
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
    let pack = fs::File::open(&pack_path)?;
    let build = AgentBuild::start(&socket, &req, &pack, &log_w, None)?;
    assert_eq!(build.wait_exit()?.exit_code, 0);
    assert!(!outside.exists());
    finish(&socket, build_id, None)?;
    assert_eq!(fs::read_to_string(output.join("file"))?, "data\n");
    cleanup(&socket, build_id, None)?;
    Ok(())
}
