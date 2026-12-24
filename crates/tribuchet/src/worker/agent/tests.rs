use std::io::ErrorKind;
use std::os::unix::fs::{PermissionsExt, symlink};

use super::*;
use crate::tmpdir::pack_zstd_dir;
use crate::worker::agents::tests::start_request;
use crate::worker::agents::{AGENT_ANSWER, AgentBuild, current_build};

#[test]
fn env_rewrite_replaces_tmp_dir_references() {
    let mut env = HashMap::from([
        ("NIX_BUILD_TOP".to_string(), "/build".to_string()),
        ("ATTRS".to_string(), "/build/.attrs.json".to_string()),
        ("OTHER".to_string(), "/buildings".to_string()),
    ]);
    rewrite_tmp_dir_env(&mut env, "/build", "/scratch/b1/build");
    assert_eq!(env["NIX_BUILD_TOP"], "/scratch/b1/build");
    assert_eq!(env["ATTRS"], "/scratch/b1/build/.attrs.json");
    assert_eq!(env["OTHER"], "/buildings");
}

#[test]
fn make_readable_skips_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    fs::create_dir(&out).unwrap();
    fs::write(out.join("file"), "x").unwrap();
    symlink("/etc/passwd", out.join("link")).unwrap();
    make_readable(&out);
    assert_ne!(
        fs::metadata(out.join("file")).unwrap().permissions().mode() & 0o444,
        0
    );
}

/// Status, Adopt and the call's own reply, each an error as text.
type Answers = (
    Result<Option<String>, String>,
    Result<Option<i32>, String>,
    Result<reply::Reply, String>,
);

/// A Kill or Finish at work (here waiting on `work`, as behind an earlier
/// Finish's long make-readable) keeps no Status or Adopt unanswered: both
/// are accepted after it and answered before it ends. Kill, Finish and
/// Cleanup each wait for `work`, so no sweep runs into another's helper.
#[test]
fn status_and_adopt_are_answered_while_a_kill_or_finish_works() {
    const ID: &str = "0123456789abcdef0123456789abcdea";
    let dir = tempfile::tempdir().expect("tempdir");
    let socket = dir.path().join("agent.sock");
    let listener = sockpath::bind(&socket).expect("bind");
    let state_dir = dir.path().join("state");
    fs::create_dir(&state_dir).expect("state dir");
    let opts = Options {
        socket: None,
        listen_fd: None,
        state_dir: state_dir.canonicalize().expect("canonical state dir"),
        worker_uid: None,
        uid_base: None,
        dedicated_uid: false,
    };
    let agent = Arc::new(Agent {
        state_dir: opts.state_dir.clone(),
        worker_uid: getuid().as_raw(),
        confinement: platform::Confinement::init(&opts).expect("confinement"),
        current: Mutex::new(None),
        work: Mutex::new(()),
        dedicated_uid: false,
    });
    let served = agent.clone();
    thread::spawn(move || {
        let _ = serve(&served, &listener, false);
    });
    let top = dir.path().join("top");
    fs::create_dir(&top).expect("top");
    let pack = dir.path().join("top.zst");
    fs::write(&pack, pack_zstd_dir(&top).expect("pack")).expect("write pack");
    let log = fs::File::create(dir.path().join("build.log")).expect("log");
    let req = start_request(ID, "true".into(), vec![]);
    let pack = fs::File::open(&pack).expect("open pack");
    let build = AgentBuild::start(&socket, &req, &pack, &log).expect("start");
    assert_eq!(build.wait_exit().expect("exit").exit_code, 0);

    let answers = |c: call::Call| -> Answers {
        let work = agent.work.lock().unwrap();
        let conn = sockpath::connect(&socket).expect("connect");
        framing::send_call(&conn, c, &[]).expect("send");
        let status = current_build(&socket).map_err(|e| chain(&e));
        let adopt = AgentBuild::adopt(&socket, ID)
            .map(|(_, exit)| exit)
            .map_err(|e| chain(&e));
        drop(work);
        let done = framing::recv_reply(&conn)
            .map(|(r, _)| r)
            .map_err(|e| e.to_string());
        (status, adopt, done)
    };
    let kill = answers(call::Call::Kill(KillRequest {
        build_id: ID.into(),
    }));
    let finish = answers(call::Call::Finish(FinishRequest {
        build_id: ID.into(),
    }));
    let answered = || -> Answers {
        (
            Ok(Some(ID.to_string())),
            Ok(Some(0)),
            Ok(reply::Reply::Empty(Empty {})),
        )
    };
    assert_eq!(
        (kill, finish),
        (answered(), answered()),
        "(Status, Adopt, the call) with a Kill, then a Finish, at work"
    );

    // With `work` held, Kill, Finish and Cleanup each wait for it: none
    // replies within AGENT_ANSWER.
    let work = agent.work.lock().unwrap();
    let waits = |c: call::Call| -> bool {
        let conn = sockpath::connect(&socket).expect("connect");
        conn.set_read_timeout(Some(AGENT_ANSWER))
            .expect("read timeout");
        framing::send_call(&conn, c, &[]).expect("send");
        matches!(
            framing::recv_reply(&conn),
            Err(framing::Error::Io { source, .. })
                if matches!(source.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
        )
    };
    let id = || ID.to_string();
    let kill = waits(call::Call::Kill(KillRequest { build_id: id() }));
    assert!(kill, "a Kill replied with `work` held");
    let finish = waits(call::Call::Finish(FinishRequest { build_id: id() }));
    assert!(finish, "a Finish replied with `work` held");
    let cleaned = waits(call::Call::Cleanup(CleanupRequest { build_id: id() }));
    assert!(cleaned, "a Cleanup replied with `work` held");
    drop(work);
    // Status is read on the accept thread once its Cleanup is done.
    assert_eq!(
        current_build(&socket).expect("Status"),
        None,
        "the build after Cleanup"
    );
}
