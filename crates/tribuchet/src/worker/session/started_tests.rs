//! A producer's run as the session launches it: expected before it says
//! Started, and an expiry where no handoff socket serves its listener.

use std::collections::BTreeMap;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::thread;

use sandbox_proto::agent::{ExitNotice, StartReply, call, reply};
use sandbox_proto::framing;

use super::*;
use crate::proto::BUILDER_RPC;
use crate::sockpath;
use crate::worker::handoff::Handoffs;
use crate::worker::resume::{BuildState, adopt_builds};

/// A producer's assignment as the hub sends it: builder-rpc-v0, its
/// NIX_REMOTE in its tmp dir, and a handoff token.
fn producer() -> BuildAssignment {
    BuildAssignment {
        build_id: "b1".into(),
        dedupe_key: "k".into(),
        required_features: vec![BUILDER_RPC.into()],
        env: BTreeMap::from([("NIX_REMOTE".into(), "unix:///build/.nix-socket".into())]),
        tmp_dir_in_sandbox: "/build".into(),
        handoff_token: vec![9; 16],
        ..Default::default()
    }
}

/// Launch a producer on `ctx`, which has no agent: the run's dir. Its key
/// is cancelled first, so that the run ends at once instead of waiting
/// for an agent.
fn launch(ctx: &Arc<WorkerCtx>, out_tx: &mpsc::Sender<WorkerMessage>) -> PathBuf {
    ctx.cancelled.lock().unwrap().insert("k".into());
    let wake = mpsc::unbounded_channel().0;
    let build = ActiveBuild::new(producer(), ctx.clone(), wake).unwrap();
    let dir = build.dir.clone();
    launch_build(ctx, build, out_tx, None);
    dir
}

/// The next message of `rx` that `pick` takes, within 10 s.
async fn next<T>(
    rx: &mut mpsc::Receiver<WorkerMessage>,
    pick: impl Fn(worker_message::Msg) -> Option<T>,
) -> T {
    loop {
        let m = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        if let Some(t) = m.expect("no such message").unwrap().msg.and_then(&pick) {
            return t;
        }
    }
}

/// The worker expects a producer's run before it says Started, from which
/// the hub tells attach: attach's request then waits for the listener.
/// The channel is full, so the run cannot send Started until the test
/// takes the message ahead of it.
#[tokio::test]
async fn a_producer_is_expected_before_it_is_said_started() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    let handoffs = Arc::new(Handoffs::default());
    Arc::get_mut(&mut ctx).unwrap().handoffs = Some(handoffs.clone());
    let (out_tx, mut rx) = mpsc::channel(1);
    out_tx.send(WorkerMessage::default()).await.unwrap();
    let run_dir = launch(&ctx, &out_tx);
    let expected = !handoffs.lapsed("k", &run_dir);
    next(&mut rx, |m| {
        matches!(m, worker_message::Msg::Started(_)).then_some(())
    })
    .await;
    next(&mut rx, |m| {
        matches!(m, worker_message::Msg::Result(_)).then_some(())
    })
    .await;
    assert!(expected, "not expected before it was said started");
    // Its result is recorded once the run is forgotten: a request now is
    // refused, and its run, never handed off, counts as lapsed.
    assert!(handoffs.lapsed("k", &run_dir), "expected after it ended");
}

/// A producer handed a worker that serves no handoff socket runs nowhere:
/// its result is a handoff expiry, a loss for the hub, not a build
/// failure. The expiry is persisted, and a restarted worker delivers it.
#[tokio::test]
async fn a_producer_on_a_worker_without_a_handoff_socket_is_an_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    let (out_tx, mut rx) = mpsc::channel(8);
    let run_dir = launch(&ctx, &out_tx);
    let result = next(&mut rx, |m| match m {
        worker_message::Msg::Result(r) => Some(r),
        _ => None,
    })
    .await;
    assert!(result.handoff_expired, "not an expiry: {:?}", result.error);
    let state = fs::read_to_string(run_dir.join("state.json")).unwrap();
    let Ok(BuildState::Finished {
        handoff_expired, ..
    }) = serde_json::from_str(&state)
    else {
        panic!("not finished: {state}");
    };
    assert!(handoff_expired, "persisted without its expiry");
    let restarted = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    adopt_builds(&restarted).await;
    let held = restarted.resumable.lock().unwrap();
    let finished = held.get("k").and_then(|e| e.finished.clone());
    let adopted = finished.map(|f| f.handoff_expired);
    assert_eq!(adopted, Some(true), "a restarted worker's adoption");
}

/// A stand-in agent at `socket` for one Start: it answers it started,
/// with `listener` attached as a producer's, ends the build at once and
/// goes. Joined, the call it took.
fn stand_in(socket: &Path, listener: Option<UnixListener>) -> thread::JoinHandle<call::Call> {
    let agent = sockpath::bind(socket).unwrap();
    thread::spawn(move || {
        let (conn, _) = agent.accept().unwrap();
        drop(agent);
        let (call, _) = framing::recv_call(&conn).unwrap();
        let started = reply::Reply::Start(StartReply {
            pid: 1,
            scratch_dir: String::new(),
            rpc_listener: listener.is_some(),
        });
        let fds: Vec<_> = listener.iter().map(AsRawFd::as_raw_fd).collect();
        framing::send_reply(&conn, started, &fds).unwrap();
        drop(listener);
        let exit = reply::Reply::Exit(ExitNotice {
            exit_code: 1,
            ..ExitNotice::default()
        });
        // A worker that failed the run at the Start has hung up.
        let _ = framing::send_reply(&conn, exit, &[]);
        call
    })
}

/// A producer's run asks its agent for its socket and for no outputs,
/// and holds the listener the agent sends for its attach, so that it does
/// not lapse; its state says it is a producer's. With the agent gone the
/// build, flagged cancelled, waits for none.
#[test]
fn a_producers_run_holds_its_listener_for_its_attach() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("agent.sock");
    let rpc = UnixListener::bind(tmp.path().join("rpc.sock")).unwrap();
    let asked = stand_in(&socket, Some(rpc));
    let mut ctx = WorkerCtx::for_test(tmp.path(), 1, vec![socket]).unwrap();
    let handoffs = Arc::new(Handoffs::default());
    Arc::get_mut(&mut ctx).unwrap().handoffs = Some(handoffs.clone());
    // A seatbelt profile is made only for a sandboxed worker.
    #[cfg(target_os = "macos")]
    {
        Arc::get_mut(&mut ctx).unwrap().sandbox = true;
    }
    ctx.cancelled.lock().unwrap().insert("k".into());
    let mut a = producer();
    let out = "/nix/store/00000000000000000000000000000000-out";
    a.outputs = BTreeMap::from([("out".into(), out.into())]);
    let wake = mpsc::unbounded_channel().0;
    let build = ActiveBuild::new(a, ctx, wake).unwrap();
    let dir = build.dir.clone();
    build.execute(&mpsc::channel(64).0, None).unwrap();
    let call::Call::Start(req) = asked.join().unwrap() else {
        panic!("not a Start");
    };
    assert_eq!(req.rpc_socket.as_deref(), Some(".nix-socket"), "its socket");
    assert!(req.outputs.is_empty(), "outputs asked: {:?}", req.outputs);
    // Nor does its confinement let it write one: Linux's sandbox spec
    // lists no outputs; macOS sends a seatbelt profile and no spec.
    #[cfg(target_os = "linux")]
    {
        let spec = req.sandbox_json.as_deref().unwrap();
        let spec: serde_json::Value = serde_json::from_str(spec).unwrap();
        assert_eq!(spec["outputs"], serde_json::json!([]), "the spec's outputs");
    }
    #[cfg(target_os = "macos")]
    assert!(!req.profile.contains(out), "the profile allows an output");
    assert!(!handoffs.lapsed("k", &dir), "its listener is not held");
    let state = fs::read_to_string(dir.join("state.json")).unwrap();
    let Ok(BuildState::Running(st)) = serde_json::from_str(&state) else {
        panic!("not running: {state}");
    };
    assert!(st.producer, "its state does not say it is a producer's");
}

/// An agent that answers a producer's Start without its listener fails
/// the run: no attach could reach the producer.
#[test]
fn a_producer_started_without_its_listener_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("agent.sock");
    let _agent = stand_in(&socket, None);
    let mut ctx = WorkerCtx::for_test(tmp.path(), 1, vec![socket]).unwrap();
    Arc::get_mut(&mut ctx).unwrap().handoffs = Some(Arc::default());
    let wake = mpsc::unbounded_channel().0;
    let build = ActiveBuild::new(producer(), ctx, wake).unwrap();
    let got = build.execute(&mpsc::channel(64).0, None).map(drop);
    let got = got.map_err(|e| chain(&e));
    let failed = got.as_ref().is_err_and(|e| e.contains("sent no listener"));
    assert!(failed, "{got:?}");
}
