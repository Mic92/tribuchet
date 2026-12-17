//! The runs a worker reports: those it holds and was not told to drop,
//! and those whose agent answered without them as it started.

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::thread;
use std::time::Instant;

use sandbox_proto::agent::{ExitNotice, StartReply, reply};
use sandbox_proto::framing;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;

use super::{BuildState, FinishedBuild, ResumableBuild, ResumeState, Usage};
use super::{adopt_builds, record_finished};
use crate::proto::{BuildAssignment, CancelBuild, HeldRun, RunId};
use crate::sockpath;
use crate::worker::build::ActiveBuild;
use crate::worker::session::handle_cancel;
use crate::worker::{CANCELLED, WorkerCtx, sandbox};

fn run(seq: u64) -> RunId {
    RunId { epoch: 1, seq }
}

fn finished(dir: &Path, exit_code: i32, error: &str) -> FinishedBuild {
    FinishedBuild {
        exit_code,
        usage: Usage::default(),
        error: error.into(),
        outputs: vec![],
        extras: vec![],
        dir: dir.into(),
        finished_at: Instant::now(),
        handoff_expired: false,
    }
}

/// A report lists each run held past staging, running or finished with
/// its exit code; not one the hub cancelled, running (its kill under way
/// or not) or ended for it, nor one no hub numbered.
#[test]
fn a_report_lists_the_runs_held_but_not_those_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, d) = (
        WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap(),
        dir.path(),
    );
    let held = |key: &str, seq, fin| {
        let ids = (key.to_owned(), Some(run(seq)));
        ResumableBuild::insert_run(&ctx, key.into(), ids, d.into(), fin);
    };
    held("running", 1, None);
    held("done", 2, Some(finished(d, 3, "")));
    held("cancelled", 3, None);
    let cancel = CancelBuild {
        build_id: "cancelled".into(),
        dedupe_key: "cancelled".into(),
    };
    let (out_tx, mut active) = (mpsc::channel(1).0, HashMap::new());
    let cancelled = handle_cancel(cancel, &mut active, &out_tx, &ctx);
    Runtime::new().unwrap().block_on(cancelled).unwrap();
    // Its kill takes the flag the supervising loop reads.
    ctx.cancelled.lock().unwrap().clear();
    held("ended-for-a-cancel", 4, Some(finished(d, 1, CANCELLED)));
    let unnumbered = ("unnumbered".to_owned(), None);
    ResumableBuild::insert_run(&ctx, "unnumbered".into(), unnumbered, d.into(), None);
    let mut got = ctx.held_runs();
    got.sort_by_key(|h| h.dedupe_key.clone());
    let want = [
        HeldRun {
            run: Some(run(2)),
            dedupe_key: "done".into(),
            started: true,
            exit_code: Some(3),
        },
        HeldRun {
            run: Some(run(1)),
            dedupe_key: "running".into(),
            started: true,
            exit_code: None,
        },
    ];
    assert_eq!(got, want, "the runs reported held");
}

/// A running build a previous worker left whose agent answers that it
/// no longer has it is a lost run; one whose agent does not answer is
/// not, nor one no hub numbered. A finished one is held with the run
/// its state.json kept.
#[test]
fn a_run_its_agent_no_longer_has_is_reported_lost() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("agent.sock");
    let away = tmp.path().join("away.sock");
    let listener = sockpath::bind(&socket).unwrap();
    // A stand-in agent that has no build: it answers each call so.
    thread::spawn(move || {
        for conn in listener.incoming().flatten() {
            if framing::recv_call(&conn).is_ok() {
                let _ = framing::send_error(&conn, "no such build");
            }
        }
    });
    let builds = [
        ("b", Some(run(7)), &socket),
        ("old", None, &socket),
        ("unreached", Some(run(8)), &away),
    ];
    for (name, run_id, agent) in builds {
        let dir = tmp.path().join("builds").join(name);
        fs::create_dir_all(&dir).unwrap();
        let st = ResumeState {
            dedupe_key: format!("k-{name}"),
            build_id: name.into(),
            run: run_id,
            pid: 1,
            spec: sandbox::SandboxSpec::default(),
            started_unix: 0,
            deadline_unix: None,
            max_silent_secs: 0,
            agent_socket: agent.clone(),
            producer: false,
        };
        st.persist(&dir).unwrap();
    }
    let done = tmp.path().join("builds/done");
    fs::create_dir_all(&done).unwrap();
    let ctx = WorkerCtx::for_test(tmp.path(), 1, vec![socket, away]).unwrap();
    let ids = ("done".to_owned(), Some(run(9)));
    ResumableBuild::insert_run(&ctx, "k-done".into(), ids, done.clone(), None);
    record_finished(&ctx, "k-done", finished(&done, 0, ""));
    // The worker restarts with these on disk.
    ctx.resumable.lock().unwrap().clear();
    let rt = Runtime::new().unwrap();
    rt.block_on(adopt_builds(&ctx));
    assert_eq!(*ctx.lost.lock().unwrap(), [run(7)], "the runs lost");
    let held: Vec<_> = ctx.held_runs().iter().map(|h| h.run).collect();
    assert_eq!(held, [Some(run(9))], "the finished run held");
}

/// A build its agent started keeps its run in its state.json. The
/// stand-in agent takes one call, answers it started, and ends the build
/// at once; with the agent gone the build, flagged cancelled, waits for
/// none.
#[test]
fn a_started_build_keeps_its_run_in_its_state() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("agent.sock");
    let listener = sockpath::bind(&socket).unwrap();
    thread::spawn(move || {
        let (conn, _) = listener.accept().unwrap();
        drop(listener);
        framing::recv_call(&conn).unwrap();
        let started = reply::Reply::Start(StartReply {
            pid: 1,
            scratch_dir: String::new(),
            rpc_listener: false,
        });
        framing::send_reply(&conn, started, &[]).unwrap();
        let exit = reply::Reply::Exit(ExitNotice {
            exit_code: 1,
            ..ExitNotice::default()
        });
        framing::send_reply(&conn, exit, &[]).unwrap();
    });
    let ctx = WorkerCtx::for_test(tmp.path(), 1, vec![socket]).unwrap();
    ctx.cancelled.lock().unwrap().insert("k".into());
    let a = BuildAssignment {
        build_id: "b".into(),
        dedupe_key: "k".into(),
        run: Some(run(5)),
        ..Default::default()
    };
    let wake = mpsc::unbounded_channel().0;
    let build = ActiveBuild::new(a, ctx, wake).unwrap();
    build.execute(&mpsc::channel(64).0, None).unwrap();
    let path = tmp.path().join("builds/b/state.json");
    let state = fs::read_to_string(path).unwrap();
    let Ok(BuildState::Running(st)) = serde_json::from_str(&state) else {
        panic!("not running: {state}");
    };
    assert_eq!(st.run, Some(run(5)), "the run its state.json keeps");
}
