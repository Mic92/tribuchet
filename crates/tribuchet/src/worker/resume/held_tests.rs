//! A running build with a deadline whose agent takes the Adopt call and
//! does not answer it within AGENT_ANSWER is held, and the worker's
//! start goes on.

use std::collections::HashMap;
use std::fs;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use sandbox_proto::agent::{AdoptReply, Empty, ExitNotice, call, reply};
use sandbox_proto::framing;
use tokio::runtime::Runtime;
use tokio::sync::mpsc as tokio_mpsc;

use super::{FinishedBuild, ResumableBuild, ResumeState, adopt_builds};
use crate::proto::{BuildAssignment, BuildResult, CancelBuild, WorkerMessage, worker_message};
use crate::sockpath;
use crate::worker::session::handle_cancel;
use crate::worker::{WorkerCtx, sandbox, unix_now};

/// Ends a form that would wait for ever. No passing test waits it out.
const BOUND: Duration = Duration::from_secs(30);

/// The calls a stand-in agent took, each with its connection.
type Calls = mpsc::Receiver<(call::Call, UnixStream)>;

/// A stand-in agent at `socket` that answers nothing by itself: every
/// call it takes goes to the test.
fn agent(socket: &Path) -> Calls {
    let listener = sockpath::bind(socket).unwrap();
    let (taken, calls) = mpsc::channel();
    thread::spawn(move || {
        for conn in listener.incoming().flatten() {
            let Ok((call, _)) = framing::recv_call(&conn) else {
                continue;
            };
            if taken.send((call, conn)).is_err() {
                break;
            }
        }
    });
    calls
}

/// A worker under `tmp` whose one agent is the stand-in. A previous
/// worker left the running build "b" (key "k") on it.
fn worker(tmp: &Path, deadline_unix: u64) -> (Arc<WorkerCtx>, PathBuf, Calls) {
    let socket = tmp.join("agent.sock");
    let calls = agent(&socket);
    let dir = tmp.join("builds/b");
    fs::create_dir_all(&dir).unwrap();
    let st = ResumeState {
        dedupe_key: "k".into(),
        build_id: "b".into(),
        pid: 1,
        spec: sandbox::SandboxSpec {
            root: tmp.join("root"),
            ..sandbox::SandboxSpec::default()
        },
        deadline_unix: Some(deadline_unix),
        max_silent_secs: 0,
        agent_socket: socket.clone(),
    };
    st.persist(&dir).unwrap();
    let ctx = WorkerCtx::for_test(tmp, 1, vec![socket.clone()]).unwrap();
    (ctx, socket, calls)
}

/// Runs the adoption a worker does at its start, to its return. A
/// start that waits on the silent agent fails here.
fn start(ctx: &Arc<WorkerCtx>) {
    // Leaked: dropping a runtime waits for its blocking threads, and
    // those of a wrong form may never end.
    let rt: &Runtime = Box::leak(Box::new(Runtime::new().unwrap()));
    let (done, returned) = mpsc::channel();
    let ctx = ctx.clone();
    thread::spawn(move || {
        rt.block_on(adopt_builds(&ctx));
        let _ = done.send(());
    });
    returned
        .recv_timeout(BOUND)
        .expect("the worker's start still waits on the silent agent after 30 s");
}

/// The connection of the next Adopt the stand-in agent took.
fn asked(calls: &Calls) -> UnixStream {
    let (got, conn) = calls
        .recv_timeout(BOUND)
        .expect("the agent was not asked within 30 s");
    assert!(
        matches!(got, call::Call::Adopt(_)),
        "the agent was asked {got:?}"
    );
    conn
}

/// Answers every later call (Cleanup, Shutdown) with success.
fn answer_the_rest(calls: Calls) {
    thread::spawn(move || {
        for (_, conn) in calls {
            let _ = framing::send_reply(&conn, reply::Reply::Empty(Empty {}), &[]);
        }
    });
}

/// Waits until `done` holds of the worker; fails after BOUND.
fn until(ctx: &WorkerCtx, what: &str, done: impl Fn(&WorkerCtx) -> bool) {
    let since = Instant::now();
    while !done(ctx) {
        assert!(since.elapsed() < BOUND, "{what} not after 30 s");
        thread::sleep(Duration::from_millis(20));
    }
}

/// The result of the build keyed "k", once it has one.
fn result(ctx: &WorkerCtx) -> Arc<FinishedBuild> {
    let fin = |ctx: &WorkerCtx| {
        let map = ctx.resumable.lock().unwrap();
        map.get("k").and_then(|e| e.finished.clone())
    };
    until(ctx, "a result of the held build", |ctx| fin(ctx).is_some());
    fin(ctx).unwrap()
}

/// The held build is gone: no entry, no dir.
fn dropped(ctx: &WorkerCtx, tmp: &Path) {
    until(ctx, "the held build dropped", |ctx| {
        ctx.resumable_keys().is_empty() && !tmp.join("builds/b").exists()
    });
}

/// A worker starts while the agent of a running build takes its calls
/// and answers none. The start returns, and the build keeps its key,
/// its dir, its agent and a slot. Once the agent answers the call the
/// build waits on, the build is supervised to its end like any other.
#[test]
fn a_build_is_held_until_its_agent_answers() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, socket, calls) = worker(tmp.path(), unix_now() + 3600);

    start(&ctx);

    assert_eq!(ctx.resumable_keys(), ["k"]);
    assert!(tmp.path().join("builds/b/state.json").exists());
    assert!(ctx.agents.idle_sockets().is_empty(), "the agent is free");
    assert!(ctx.agents.down_sockets().is_empty(), "the agent is down");
    assert_eq!(ctx.free_slots(), 0);

    let _given_up = asked(&calls);
    let lease = asked(&calls);
    answer_the_rest(calls);
    let adopt = AdoptReply {
        pid: 1,
        scratch_dir: String::new(),
        exit_code: Some(7),
    };
    framing::send_reply(&lease, reply::Reply::Adopt(adopt), &[]).unwrap();
    let exit = ExitNotice {
        exit_code: 7,
        ..ExitNotice::default()
    };
    framing::send_reply(&lease, reply::Reply::Exit(exit), &[]).unwrap();

    let fin = result(&ctx);
    assert_eq!((fin.exit_code, fin.error.as_str()), (7, ""));
    assert_eq!(ctx.agents.idle_sockets(), [socket]);
    assert_eq!(ctx.free_slots(), 1);
    let waiting = ctx.resumable.lock().unwrap()["k"].waiting_for_agent;
    assert!(!waiting, "the build still waits for an agent");
}

/// A build whose agent answers Adopt that it has no such build is
/// dropped at once, deadline or not: only silence holds a build.
#[test]
fn a_build_its_agent_does_not_have_is_dropped_at_once() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, socket, calls) = worker(tmp.path(), unix_now() + 3600);
    // The first Adopt is answered; any later call is taken and kept.
    thread::spawn(move || {
        let mut kept = vec![];
        for (n, (_, conn)) in calls.into_iter().enumerate() {
            if n == 0 {
                let _ = framing::send_error(&conn, "no such build");
            }
            kept.push(conn);
        }
    });

    start(&ctx);

    assert!(ctx.resumable_keys().is_empty(), "the build is held");
    assert!(!tmp.path().join("builds/b").exists(), "its dir is kept");
    assert_eq!(ctx.agents.idle_sockets(), [socket]);
}

/// A held build no session has assigned whose deadline passes with its
/// agent still silent is dropped like one its agent does not have. The
/// agent still has it, so it takes no build until a rescan reaches it.
#[test]
fn an_unassigned_held_build_is_dropped_at_its_deadline() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, socket, _calls) = worker(tmp.path(), 0);

    start(&ctx);

    dropped(&ctx, tmp.path());
    assert!(ctx.agents.idle_sockets().is_empty(), "the agent is free");
    assert_eq!(ctx.agents.down_sockets(), [socket]);
    assert_eq!(ctx.free_slots(), 0);
}

/// A held build no session has assigned whose agent answers at last
/// that it has no such build is dropped, with any cancel of its key,
/// and the agent takes builds again.
#[test]
fn an_unassigned_held_build_is_dropped_once_its_agent_answers_without_it() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, socket, calls) = worker(tmp.path(), unix_now() + 3600);

    start(&ctx);
    ctx.cancelled.lock().unwrap().insert("k".into());
    let _given_up = asked(&calls);
    framing::send_error(&asked(&calls), "no such build").unwrap();

    dropped(&ctx, tmp.path());
    assert!(ctx.cancelled.lock().unwrap().is_empty(), "the cancel stays");
    assert_eq!(ctx.agents.idle_sockets(), [socket]);
    assert_eq!(ctx.free_slots(), 1);
}

/// A held build a session has assigned meanwhile fails once its agent
/// answers without it: that session's job gets a result.
#[test]
fn an_assigned_held_build_fails_once_its_agent_answers_without_it() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, socket, calls) = worker(tmp.path(), unix_now() + 3600);

    start(&ctx);
    let (out_tx, _out_rx) = tokio_mpsc::channel(16);
    ctx.resumable.lock().unwrap().get_mut("k").unwrap().out_tx = Some(out_tx);
    let _given_up = asked(&calls);
    framing::send_error(&asked(&calls), "no such build").unwrap();

    let fin = result(&ctx);
    let gone = "the build's agent no longer has it";
    assert!(fin.error.starts_with(gone), "failed with {}", fin.error);
    assert_eq!(fin.exit_code, 1);
    assert_eq!(ctx.agents.idle_sockets(), [socket]);
    assert_eq!(ctx.free_slots(), 1);
}

/// A worker restarted with two running builds asks both agents at once:
/// each agent here answers its Adopt only once the other was asked too,
/// and both builds are adopted at that first call. Asked one at a time,
/// the first call gives up before the second agent is asked.
#[test]
fn every_agent_is_asked_at_once() {
    let tmp = tempfile::tempdir().unwrap();
    let mut sockets = vec![];
    let mut calls = vec![];
    for id in ["a", "b"] {
        let socket = tmp.path().join(format!("{id}.sock"));
        let dir = tmp.path().join("builds").join(id);
        fs::create_dir_all(&dir).unwrap();
        let st = ResumeState {
            dedupe_key: id.into(),
            build_id: id.into(),
            pid: 1,
            spec: sandbox::SandboxSpec {
                root: tmp.path().join("root"),
                ..sandbox::SandboxSpec::default()
            },
            deadline_unix: Some(unix_now() + 3600),
            max_silent_secs: 0,
            agent_socket: socket.clone(),
        };
        st.persist(&dir).unwrap();
        calls.push(agent(&socket));
        sockets.push(socket);
    }
    let ((to_b, from_a), (to_a, from_b)) = (mpsc::channel(), mpsc::channel());
    let (calls_b, calls_a) = (calls.pop().unwrap(), calls.pop().unwrap());
    for (calls, told, other) in [(calls_a, to_b, from_b), (calls_b, to_a, from_a)] {
        thread::spawn(move || {
            let lease = asked(&calls);
            told.send(()).unwrap();
            other.recv_timeout(BOUND).unwrap();
            let adopt = AdoptReply {
                pid: 1,
                scratch_dir: String::new(),
                exit_code: Some(0),
            };
            let _ = framing::send_reply(&lease, reply::Reply::Adopt(adopt), &[]);
            let _ = framing::send_reply(&lease, reply::Reply::Exit(ExitNotice::default()), &[]);
            answer_the_rest(calls);
        });
    }
    let ctx = WorkerCtx::for_test(tmp.path(), 2, sockets).unwrap();

    start(&ctx);

    let fin = |ctx: &WorkerCtx| {
        let map = ctx.resumable.lock().unwrap();
        let fin = |k: &str| map.get(k).and_then(|e| e.finished.clone());
        fin("a").zip(fin("b"))
    };
    until(&ctx, "both builds adopted and ended", |ctx| {
        fin(ctx).is_some()
    });
    let (a, b) = fin(&ctx).unwrap();
    assert_eq!((a.exit_code, a.error.as_str()), (0, ""));
    assert_eq!((b.exit_code, b.error.as_str()), (0, ""));
}

/// The session of a held build and the two Adopt calls it was asked,
/// kept open: the one given up at the start, and the hold's own.
type Held = (tokio_mpsc::Receiver<WorkerMessage>, [UnixStream; 2]);

/// A held build its session waits on, the hold's call kept for a cancel.
fn held_for(ctx: &Arc<WorkerCtx>, calls: &Calls) -> Held {
    start(ctx);
    let (out_tx, out_rx) = tokio_mpsc::channel(16);
    ctx.resumable.lock().unwrap().get_mut("k").unwrap().out_tx = Some(out_tx);
    let asked_twice = [asked(calls), asked(calls)];
    until(ctx, "the held build's call kept", |ctx| {
        ctx.resumable.lock().unwrap()["k"].adopt_call.is_some()
    });
    (out_rx, asked_twice)
}

/// The hub's Cancel of the build "b", as its session hands it on.
fn cancel(ctx: &Arc<WorkerCtx>) {
    let c = CancelBuild {
        build_id: "b".into(),
        dedupe_key: "k".into(),
    };
    let (tx, _rx) = tokio_mpsc::channel(1);
    let rt = Runtime::new().unwrap();
    rt.block_on(handle_cancel(c, &mut HashMap::new(), &tx, ctx))
        .unwrap();
}

/// The verdict the session got; fails after BOUND.
fn verdict(rx: &mut tokio_mpsc::Receiver<WorkerMessage>) -> BuildResult {
    let since = Instant::now();
    loop {
        let got = rx.try_recv().ok().and_then(|m| m.msg);
        if let Some(worker_message::Msg::Result(r)) = got {
            return r;
        }
        assert!(since.elapsed() < BOUND, "no verdict 30 s after the cancel");
        thread::sleep(Duration::from_millis(20));
    }
}

/// A hub cancel of a held build fails it to its session at once, its
/// agent silent; once the agent answers, the build is killed and goes,
/// with no second verdict.
#[test]
fn a_cancelled_held_build_fails_at_once_and_is_killed_once_its_agent_answers() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, socket, calls) = worker(tmp.path(), unix_now() + 3600);
    let (mut out_rx, _asked) = held_for(&ctx, &calls);

    cancel(&ctx);

    let failed = verdict(&mut out_rx);
    let failed = (failed.build_id.as_str(), failed.error.as_str());
    assert_eq!(failed, ("b", "build cancelled"));
    let again = asked(&calls);
    let adopt = AdoptReply {
        pid: 1,
        scratch_dir: String::new(),
        exit_code: None,
    };
    framing::send_reply(&again, reply::Reply::Adopt(adopt), &[]).unwrap();
    for want in ["Kill", "Cleanup"] {
        let got = calls.recv_timeout(BOUND);
        assert!(got.is_ok(), "no {want} within 30 s");
        let (got, conn) = got.unwrap();
        assert!(
            format!("{got:?}").starts_with(want),
            "asked {got:?}, not {want}"
        );
        framing::send_reply(&conn, reply::Reply::Empty(Empty {}), &[]).unwrap();
    }
    dropped(&ctx, tmp.path());
    assert_eq!(ctx.agents.idle_sockets(), [socket]);
    assert!(out_rx.try_recv().is_err(), "a second verdict");
}

/// The hub assigns a cancelled held build's key again while the build is
/// killed: the assignment starts a run of its own, which the killed
/// build's end leaves alone (entry, dir, no result).
#[test]
fn a_key_assigned_again_while_its_cancelled_held_build_is_killed_keeps_the_new_run() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, _socket, calls) = worker(tmp.path(), unix_now() + 3600);
    let (mut out_rx, _asked) = held_for(&ctx, &calls);
    cancel(&ctx);
    verdict(&mut out_rx);
    let again = asked(&calls);
    let adopt = AdoptReply {
        pid: 1,
        scratch_dir: String::new(),
        exit_code: None,
    };
    framing::send_reply(&again, reply::Reply::Adopt(adopt), &[]).unwrap();
    let kill = calls.recv_timeout(BOUND);
    assert!(kill.is_ok(), "no Kill within 30 s");

    let a = BuildAssignment {
        build_id: "b2".into(),
        dedupe_key: "k".into(),
        ..BuildAssignment::default()
    };
    let (tx, _rx) = tokio_mpsc::channel(16);
    assert!(!ctx.adopt_assignment(&a, &tx), "the dying run was adopted");
    let new = tmp.path().join("builds/b2");
    ResumableBuild::insert(&ctx, "k".into(), "b2".into(), new.clone(), None);
    answer_the_rest(calls);
    framing::send_reply(&kill.unwrap().1, reply::Reply::Empty(Empty {}), &[]).unwrap();

    until(&ctx, "the killed build's dir gone", |_| {
        !tmp.path().join("builds/b").exists()
    });
    let map = ctx.resumable.lock().unwrap();
    let kept = map
        .get("k")
        .is_some_and(|e| e.dir == new && e.finished.is_none());
    assert!(
        kept,
        "the new run's entry is gone or holds the killed build's end"
    );
}

/// An assignment of a held build's key after the hub cancelled it takes
/// the build over: once its agent answers, it runs on for it.
#[test]
fn a_held_build_assigned_again_after_a_cancel_runs_on() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, _socket, calls) = worker(tmp.path(), unix_now() + 3600);
    let (mut out_rx, _asked) = held_for(&ctx, &calls);
    cancel(&ctx);
    verdict(&mut out_rx);

    let a = BuildAssignment {
        build_id: "b2".into(),
        dedupe_key: "k".into(),
        ..BuildAssignment::default()
    };
    let (tx, _rx) = tokio_mpsc::channel(16);
    let _in_rt = runtime().enter();
    assert!(
        ctx.adopt_assignment(&a, &tx),
        "the assignment took no build"
    );

    let again = asked(&calls);
    answer_the_rest(calls);
    let adopt = AdoptReply {
        pid: 1,
        scratch_dir: String::new(),
        exit_code: Some(7),
    };
    framing::send_reply(&again, reply::Reply::Adopt(adopt), &[]).unwrap();
    let exit = ExitNotice {
        exit_code: 7,
        ..ExitNotice::default()
    };
    framing::send_reply(&again, reply::Reply::Exit(exit), &[]).unwrap();
    let fin = result(&ctx);
    assert_eq!((fin.exit_code, fin.error.as_str()), (7, ""));
}

/// A runtime for a call that tells a session of a wait (a task), leaked:
/// dropping it would wait for blocking threads a wrong form never ends.
fn runtime() -> &'static Runtime {
    Box::leak(Box::new(Runtime::new().unwrap()))
}

/// The session a held build is assigned to is told that the build's
/// agent does not answer, under the worker's name as the hub knows it.
#[test]
fn a_held_build_tells_its_session_its_agent_does_not_answer() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, _socket, _calls) = worker(tmp.path(), unix_now() + 3600);
    start(&ctx);
    let a = BuildAssignment {
        build_id: "b2".into(),
        dedupe_key: "k".into(),
        worker_name: "w-hub".into(),
        ..BuildAssignment::default()
    };
    let (tx, mut rx) = tokio_mpsc::channel(16);
    let _in_rt = runtime().enter();
    assert!(ctx.adopt_assignment(&a, &tx), "no build taken");

    let since = Instant::now();
    let note = loop {
        if let Some(worker_message::Msg::Log(l)) = rx.try_recv().ok().and_then(|m| m.msg) {
            break String::from_utf8_lossy(&l.data).into_owned();
        }
        assert!(since.elapsed() < BOUND, "no note 30 s after the assignment");
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        note,
        "tribuchet: the build agent running this build on worker w-hub does not answer; waiting for it\n"
    );
}
