//! Which finished results the reaper keeps for the hub.

use std::future;
use std::path::Path;
use std::sync::mpsc as plain;
use std::thread;
use std::time::Instant;

use tokio::net::UnixListener;
use tokio::runtime;
use tokio::sync::Notify;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

use super::*;
use crate::proto::ChunkFrame;
use crate::proto::worker_hub_server::{WorkerHub, WorkerHubServer};
use crate::worker::resume::{FinishedBuild, Usage, spawn_resumable_reaper};

type Session = (mpsc::Sender<WorkerMessage>, mpsc::Receiver<WorkerMessage>);

/// A successful result without outputs that finished six minutes ago,
/// past the reaper's TTL, in a build dir under `state`.
fn finished(state: &Path) -> FinishedBuild {
    let dir = state.join("builds/k");
    fs::create_dir_all(&dir).unwrap();
    let six_minutes_ago = Instant::now().checked_sub(Duration::from_mins(6));
    FinishedBuild {
        exit_code: 0,
        usage: Usage::default(),
        error: String::new(),
        outputs: vec![],
        extras: vec![],
        dir,
        finished_at: six_minutes_ago.unwrap(),
    }
}

/// An assignment of the key "k" as build `id`.
fn assignment(id: &str) -> BuildAssignment {
    BuildAssignment {
        build_id: id.into(),
        dedupe_key: "k".into(),
        ..Default::default()
    }
}

/// Assign the build held under the key "k" as build `id` on a new
/// session.
fn assign(ctx: &Arc<WorkerCtx>, id: &str) -> Session {
    let session = mpsc::channel(8);
    assert!(ctx.adopt_assignment(&assignment(id), &session.0));
    session
}

/// A worker holding that result under the key "k", which no session
/// has assigned.
fn holding(state: &Path) -> Arc<WorkerCtx> {
    let ctx = WorkerCtx::for_test(state, 1, vec![]);
    let fin = finished(state);
    ResumableBuild::insert(&ctx, "k".into(), String::new(), fin.dir.clone(), Some(fin));
    ctx
}

/// The hub's Cancel of build "b", read by the session of `tx`.
fn cancel(ctx: &Arc<WorkerCtx>, tx: &mpsc::Sender<WorkerMessage>) {
    let c = CancelBuild {
        build_id: "b".into(),
        dedupe_key: "k".into(),
    };
    let rt = runtime::Builder::new_current_thread().build().unwrap();
    let mut active = HashMap::new();
    let cancelled = handle_cancel(c, &mut active, tx, ctx);
    rt.block_on(cancelled).unwrap();
}

/// One pass of the reaper; true if the worker still holds the result.
fn held_after_a_pass(ctx: &Arc<WorkerCtx>) -> bool {
    let rt = runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    rt.block_on(async {
        spawn_resumable_reaper(ctx.clone());
        // The paused clock runs past the reaper's first pass, at one
        // minute, and stops short of its second.
        tokio::time::sleep(Duration::from_secs(90)).await;
    });
    ctx.resumable.lock().unwrap().contains_key("k")
}

/// The worker's first answer to the hub's Need of build "b" for no
/// chunks, or None if it sends none.
fn answer(ctx: &Arc<WorkerCtx>) -> Option<worker_message::Msg> {
    let (tx, mut rx) = mpsc::channel(8);
    let rt = runtime::Builder::new_current_thread().build().unwrap();
    rt.block_on(async {
        serve_chunks(ctx, "b".into(), &[], tx);
        rx.recv().await?.msg
    })
}

/// Wait until no delivery of the result held under "k" is under way;
/// the bound ends a form in which one never returns.
fn await_delivery(ctx: &Arc<WorkerCtx>) {
    let began = Instant::now();
    let delivered = || {
        let map = ctx.resumable.lock().unwrap();
        let fin = map["k"].finished.as_ref().unwrap();
        !map["k"].delivering && Arc::strong_count(fin) == 1
    };
    while !delivered() {
        assert!(began.elapsed() < Duration::from_mins(1), "no delivery");
        thread::yield_now();
    }
}

/// A hub that assigns the key "k" as build "b" if `assigns`, says on
/// `read` when it has read `count` messages of the worker, and on
/// `end` ends its stream to the worker while it goes on holding the
/// worker's.
struct TestHub {
    assigns: bool,
    count: usize,
    read: plain::Sender<()>,
    end: Arc<Notify>,
}

#[tonic::async_trait]
impl WorkerHub for TestHub {
    type SessionStream = ReceiverStream<Result<HubMessage, Status>>;

    async fn session(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        let mut from_worker = request.into_inner();
        let (to_worker, stream) = mpsc::channel(8);
        let (assigns, mut left) = (self.assigns, self.count);
        let (read, end) = (self.read.clone(), self.end.clone());
        tokio::spawn(async move {
            if assigns {
                let first = hub_message::Msg::Assignment(assignment("b"));
                let first = HubMessage { msg: Some(first) };
                let _ = to_worker.send(Ok(first)).await;
            }
            while left > 0 && matches!(from_worker.message().await, Ok(Some(_))) {
                left -= 1;
            }
            let _ = read.send(());
            end.notified().await;
            drop(to_worker);
            future::pending::<()>().await;
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }
}

/// Run a session of `ctx` on `rt` against `hub`, on a Unix socket in
/// a directory of its own, until the hub ends it; the error it
/// returned with.
fn session_with(rt: &runtime::Runtime, ctx: &Arc<WorkerCtx>, hub: TestHub) -> String {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().join("hub");
    let ended = rt.block_on(async {
        let listener = UnixListener::bind(&at).unwrap();
        let mut server = Server::builder();
        let server = server.add_service(WorkerHubServer::new(hub));
        tokio::spawn(server.serve_with_incoming(UnixListenerStream::new(listener)));
        let opts = format!("hub = \"unix://{}\"\nauth = \"tailscale\"", at.display());
        let opts: WorkerConfig = toml::from_str(&opts).unwrap();
        // The bound ends a form whose session the hub cannot end.
        tokio::time::timeout(Duration::from_mins(1), session(&opts, ctx)).await
    });
    let ended = ended.expect("the session did not return");
    ended.unwrap_err().to_string()
}

/// One pass of the reaper after the first heartbeat of a session that
/// assigns nothing and is still open; true if the worker still holds
/// the result.
fn held_after_a_heartbeat_and_a_pass(ctx: &Arc<WorkerCtx>) -> bool {
    // Register, RequestJob, Heartbeat: the hub has read the loop's
    // first heartbeat, and holds the session open until told.
    let (read, heartbeat) = plain::channel();
    let end = Arc::new(Notify::new());
    let hub = TestHub {
        assigns: false,
        count: 3,
        read,
        end: end.clone(),
    };
    let worker = ctx.clone();
    let running = thread::spawn(move || session_with(&session_runtime(), &worker, hub));
    // The bound ends a form whose loop sends no heartbeat.
    let sent = heartbeat.recv_timeout(Duration::from_mins(1));
    let held = sent.is_ok() && held_after_a_pass(ctx);
    end.notify_one();
    assert_eq!(running.join().unwrap(), "hub closed the session");
    assert!(sent.is_ok(), "no heartbeat");
    held
}

/// A runtime for `session_with`.
fn session_runtime() -> runtime::Runtime {
    let mut rt = runtime::Builder::new_current_thread();
    rt.enable_all().build().unwrap()
}

/// The hub's Need for a result's chunks may reach the worker more than
/// the TTL after the build finished, behind the session's other
/// messages. The reaper leaves the result for it: the answer is the
/// end of the chunks, and the build is not run again.
#[test]
fn a_result_is_kept_for_its_open_session() {
    let state = tempfile::tempdir().unwrap();
    let ctx = holding(state.path());
    let _session = assign(&ctx, "b");
    let held = held_after_a_pass(&ctx);
    let end = ChunkFrame {
        build_id: "b".into(),
        eof: true,
        ..Default::default()
    };
    assert_eq!(answer(&ctx), Some(worker_message::Msg::Chunk(end)));
    assert!(held, "reaped with its session open");
}

/// A build's first assignment holds its result as a later one does.
/// The build here fails at once, for want of an agent; the result in
/// its place is then one that finished six minutes ago.
#[test]
fn a_launched_build_is_kept_for_its_open_session() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
    let (tx, mut rx) = mpsc::channel(8);
    let rt = runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let sent = rt.block_on(async {
        let (wake, _woken) = mpsc::unbounded_channel();
        let build = ActiveBuild::new(assignment("b"), ctx.clone(), wake);
        launch_build(&ctx, build.unwrap(), &tx, Duration::ZERO);
        // The bound ends a form whose build never sends its result.
        tokio::time::timeout(Duration::from_mins(1), rx.recv()).await
    });
    // No join of the build's thread: that would have no bound.
    rt.shutdown_background();
    assert!(sent.is_ok(), "the build sent no result");
    await_delivery(&ctx);
    let old = Arc::new(finished(state.path()));
    let mut map = ctx.resumable.lock().unwrap();
    map.get_mut("k").unwrap().finished = Some(old);
    drop(map);
    assert!(held_after_a_pass(&ctx), "reaped with its session open");
}

/// A result no session was assigned since the worker started goes by
/// its age, as before, whatever a session's loop does meanwhile.
#[test]
fn a_result_no_session_was_assigned_goes_by_its_age() {
    let state = tempfile::tempdir().unwrap();
    let ctx = holding(state.path());
    let held = held_after_a_heartbeat_and_a_pass(&ctx);
    assert!(!held, "kept with no session");
}

/// Move the time the result held under "k" was released, if it was,
/// past the reaper's TTL.
fn release_long_ago(ctx: &Arc<WorkerCtx>) {
    let mut map = ctx.resumable.lock().unwrap();
    let e = map.get_mut("k").unwrap();
    e.released = e
        .released
        .and_then(|r| r.checked_sub(Duration::from_mins(6)));
}

/// The end of its session ends the keeping, whatever becomes of the
/// session's sender: here the hub ends the session and the sender
/// stays open. The result is kept a TTL on from then, for a hub that
/// comes back for it, and is gone past that, also when the loop of
/// the worker's next session goes round.
#[test]
fn a_result_is_kept_a_ttl_past_its_session() {
    let state = tempfile::tempdir().unwrap();
    let ctx = holding(state.path());
    let (read, _read) = plain::channel();
    // Register, Heartbeat, Resumed, Result, and a RequestJob at the
    // start, after the heartbeat and after the assignment: all that
    // the worker sends for 30 s. The hub ends the session after them.
    let hub = TestHub {
        assigns: true,
        count: 7,
        read,
        end: Arc::new(Notify::new()),
    };
    hub.end.notify_one();
    let rt = session_runtime();
    assert_eq!(session_with(&rt, &ctx, hub), "hub closed the session");
    await_delivery(&ctx);
    // The runtime lives on, and with it the hub and the sender.
    let held = held_after_a_heartbeat_and_a_pass(&ctx);
    assert!(held, "reaped as its session returned");
    release_long_ago(&ctx);
    let held = held_after_a_heartbeat_and_a_pass(&ctx);
    assert!(!held, "kept a TTL past its session");
    drop(rt);
}

/// An awaited result is kept while its session is open, whether or
/// not the session loop goes round: a loop held up behind bulk still
/// asks for it.
#[test]
fn an_awaited_result_is_kept_while_the_loop_stands_still() {
    let state = tempfile::tempdir().unwrap();
    let ctx = holding(state.path());
    let _session = assign(&ctx, "b");
    assert!(held_after_a_pass(&ctx), "reaped with its session open");
    assert!(held_after_a_pass(&ctx), "reaped by a loop standing still");
}

/// The hub's Cancel ends the keeping too, also while the loop goes
/// round: nothing will ask for the result of a build the hub gave up,
/// and its session may stay open for days. It is kept a TTL on.
#[test]
fn a_cancelled_result_is_kept_a_ttl() {
    let state = tempfile::tempdir().unwrap();
    let ctx = holding(state.path());
    let (tx, _rx) = assign(&ctx, "b");
    cancel(&ctx, &tx);
    let held = held_after_a_heartbeat_and_a_pass(&ctx);
    assert!(held, "reaped as it was cancelled");
    release_long_ago(&ctx);
    let held = held_after_a_heartbeat_and_a_pass(&ctx);
    assert!(!held, "kept a TTL past its Cancel");
}

/// The end of its session starts the TTL anew for every result held for
/// it, one a Cancel released before included: a hub that comes back
/// within it may still adopt the result.
#[test]
fn a_session_end_restarts_the_ttl_of_a_cancelled_result() {
    let state = tempfile::tempdir().unwrap();
    let ctx = holding(state.path());
    let (tx, _rx) = assign(&ctx, "b");
    cancel(&ctx, &tx);
    release_long_ago(&ctx);
    ResumableBuild::release_held(&ctx, &tx);
    assert!(held_after_a_pass(&ctx), "reaped as its session ended");
}

/// A Cancel that reaches the worker before the build finishes counts
/// for the result too: the run it killed is no result to adopt.
#[test]
fn a_result_cancelled_while_it_ran_is_kept_a_ttl() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
    let fin = finished(state.path());
    ResumableBuild::insert(&ctx, "k".into(), String::new(), fin.dir.clone(), None);
    let (tx, _rx) = assign(&ctx, "b");
    cancel(&ctx, &tx);
    record_finished(&ctx, "k", fin);
    let held = held_after_a_heartbeat_and_a_pass(&ctx);
    assert!(held, "reaped as it was cancelled");
    release_long_ago(&ctx);
    let held = held_after_a_heartbeat_and_a_pass(&ctx);
    assert!(!held, "kept a TTL past its Cancel");
}

/// A Cancel acts only for the latest adoption of its key: the Cancel of
/// build "b" leaves the result a later assignment adopted as build
/// "later" to that assignment's session.
#[test]
fn a_cancel_for_an_earlier_adoption_leaves_the_result() {
    let state = tempfile::tempdir().unwrap();
    let ctx = holding(state.path());
    let (tx, _rx) = assign(&ctx, "later");
    cancel(&ctx, &tx);
    release_long_ago(&ctx);
    let held = held_after_a_heartbeat_and_a_pass(&ctx);
    assert!(held, "reaped by the Cancel of an earlier adoption");
}

/// The run a Cancel killed is no result. The worker does not tell the
/// hub it holds the key, and an assignment of the key does not adopt
/// the run but runs the build anew: the run and its dir go.
#[test]
fn a_run_killed_for_a_cancel_is_not_adopted() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
    let mut fin = finished(state.path());
    let dir = fin.dir.clone();
    ResumableBuild::insert(&ctx, "k".into(), String::new(), dir.clone(), None);
    let (tx, _rx) = assign(&ctx, "b");
    cancel(&ctx, &tx);
    // The error the supervising loop records for a run it killed for
    // the Cancel (abort_reason).
    (fin.exit_code, fin.error) = (1, "build cancelled".into());
    record_finished(&ctx, "k", fin);
    let keys = ctx.resumable_keys();
    assert!(keys.is_empty(), "told the hub it holds the run");
    let (later, _) = mpsc::channel(8);
    let adopted = ctx.adopt_assignment(&assignment("later"), &later);
    assert!(!adopted, "adopted the killed run");
    let kept = ctx.resumable.lock().unwrap().contains_key("k");
    assert!(!kept, "kept the killed run");
    assert!(!dir.exists(), "kept the killed run's dir");
}

/// A run that failed for another reason is a result like any other:
/// the hub is told the worker holds it, and an assignment adopts it.
#[test]
fn a_run_failed_otherwise_is_adopted() {
    let state = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(state.path(), 1, vec![]);
    let mut fin = finished(state.path());
    (fin.exit_code, fin.error) = (1, "build timed out".into());
    ResumableBuild::insert(&ctx, "k".into(), String::new(), fin.dir.clone(), Some(fin));
    assert_eq!(ctx.resumable_keys(), ["k"], "hid the run from the hub");
    let _session = assign(&ctx, "b");
}

/// A worker running "k" for build "b" on the returned session, which the
/// hub cancelled; with the result the run's kill will record.
fn cancelled_run(state: &Path) -> (Arc<WorkerCtx>, Session, FinishedBuild) {
    let ctx = WorkerCtx::for_test(state, 1, vec![]);
    let mut fin = finished(state);
    ResumableBuild::insert(&ctx, "k".into(), String::new(), fin.dir.clone(), None);
    let session = assign(&ctx, "b");
    cancel(&ctx, &session.0);
    (fin.exit_code, fin.error) = (1, "build cancelled".into());
    (ctx, session, fin)
}

/// The supervising loop takes the Cancel's flag and kills the run
/// (abort_reason).
fn take_the_flag(ctx: &WorkerCtx) {
    ctx.cancelled.lock().unwrap().remove("k");
}

/// A Cancel the run's loop has not taken is void for an assignment of
/// the key: the run goes on for it, no flag left to kill it. Until then
/// the worker does not tell the hub it holds the run; after it, the run
/// is reported, and a Cancel of it flags it again.
#[test]
fn a_cancel_not_yet_taken_is_void_for_an_assignment() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, _session, _) = cancelled_run(state.path());
    let keys = ctx.resumable_keys();
    assert!(keys.is_empty(), "told the hub it holds the cancelled run");
    let later = assign(&ctx, "later");
    let flagged = ctx.cancelled.lock().unwrap().contains("k");
    assert!(!flagged, "left the flag that kills the adopted run");
    assert_eq!(ctx.resumable_keys(), ["k"], "hid the adopted run");
    cancel(&ctx, &later.0);
    let flagged = ctx.cancelled.lock().unwrap().contains("k");
    assert!(flagged, "a Cancel of the adopted run set no flag");
}

/// A Cancel the run's loop took is a kill on its way: an assignment of
/// the key does not adopt the run but runs the build anew, and the run's
/// dir goes when the kill ends it.
#[test]
fn a_run_whose_kill_is_on_its_way_is_not_adopted() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, _session, fin) = cancelled_run(state.path());
    let dir = fin.dir.clone();
    take_the_flag(&ctx);
    let keys = ctx.resumable_keys();
    assert!(keys.is_empty(), "reported the run being killed");
    let (later, _) = mpsc::channel(8);
    let adopted = ctx.adopt_assignment(&assignment("later"), &later);
    assert!(!adopted, "adopted the run being killed");
    record_finished(&ctx, "k", fin);
    let kept = ctx.resumable.lock().unwrap().contains_key("k");
    assert!(!kept, "kept the killed run");
    assert!(!dir.exists(), "kept the killed run's dir");
}

/// A run killed after its key ran anew leaves the new run's entry as it
/// is, its Cancel flag too; only its own dir goes.
#[test]
fn a_killed_run_leaves_the_new_run_of_its_key() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, _session, fin) = cancelled_run(state.path());
    let dir = fin.dir.clone();
    take_the_flag(&ctx);
    let (later, _) = mpsc::channel(8);
    let adopted = ctx.adopt_assignment(&assignment("later"), &later);
    assert!(!adopted, "adopted the run being killed");
    // The build of "later" launches (launch_build) before the kill ends.
    let new = state.path().join("builds/later");
    fs::create_dir_all(&new).unwrap();
    ResumableBuild::insert(&ctx, "k".into(), "later".into(), new.clone(), None);
    // The hub cancels the new run, too, before the kill ends.
    cancel(&ctx, &later);
    record_finished(&ctx, "k", fin);
    let map = ctx.resumable.lock().unwrap();
    let running = map.get("k").is_some_and(|e| e.finished.is_none());
    assert!(running, "recorded the killed run as the new run's result");
    drop(map);
    assert!(new.exists(), "removed the new run's dir");
    assert!(!dir.exists(), "kept the killed run's dir");
    let flagged = ctx.cancelled.lock().unwrap().contains("k");
    assert!(flagged, "the killed run took the new run's Cancel flag");
}

/// A second Cancel of a run being killed sets no flag, which an
/// assignment would void to adopt that run.
#[test]
fn a_second_cancel_flags_no_run_being_killed() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, session, _) = cancelled_run(state.path());
    take_the_flag(&ctx);
    cancel(&ctx, &session.0);
    let flagged = ctx.cancelled.lock().unwrap().contains("k");
    assert!(!flagged, "flagged the run being killed again");
}

/// A run that ended before its loop took the Cancel holds a result like
/// any other: the hub is told, and an assignment adopts it.
#[test]
fn a_run_that_ended_before_its_cancel_is_adopted() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, _session, mut fin) = cancelled_run(state.path());
    (fin.exit_code, fin.error) = (0, String::new());
    record_finished(&ctx, "k", fin);
    assert_eq!(ctx.resumable_keys(), ["k"], "hid the result from the hub");
    let _later = assign(&ctx, "later");
}
