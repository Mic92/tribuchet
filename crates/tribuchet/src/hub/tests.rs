use std::env;
use std::io;
use std::process::Command;

use super::*;

mod placement;

use state::Replay;
use tempfile::TempDir;

use crate::hub::relay::daemon::fake::{Daemon, hub_with};
use crate::proto::{AttachEvent, BuildRequest, BuildResult, SystemCaps};

fn job(n: usize, replay: Arc<Replay>) -> Job {
    Job {
        id: format!("{n:032x}"),
        key: format!("k{n}"),
        req: BuildRequest {
            system: "x86_64-linux".into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        path: Duration::ZERO,
        sources: None,
        replay,
        listing: Mutex::default(),
        attempts: 0,
        queued_at: Instant::now(),
    }
}

fn queued(n: usize) -> Vec<Job> {
    (0..n)
        .map(|i| job(i, Arc::new(Replay::default())))
        .collect()
}

fn request_job(capacity: u32, assignments: Option<u64>) -> WorkerMessage {
    WorkerMessage {
        msg: Some(worker_message::Msg::RequestJob(RequestJob {
            capacity,
            assignments,
            free_slots: None,
        })),
    }
}

/// A hub session for a two-slot worker with `jobs` queued builds,
/// each with a client attached.
struct Session {
    state: Arc<HubState>,
    to_hub: mpsc::Sender<WorkerMessage>,
    from_hub: mpsc::Receiver<Result<HubMessage, Status>>,
    _clients: Vec<mpsc::Receiver<Result<AttachEvent, Status>>>,
    _daemon: TempDir,
}

/// The worker registers holding the builds `held`. The channels are as
/// the Session handler makes them. The hub's nix-daemon says no path is
/// valid: a hub with none waits for it (relay/daemon.rs).
async fn session(jobs: Vec<Job>, held: &[&str]) -> Session {
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(hub_with(dir.path(), Daemon::Lacks, 2));
    let mut clients = Vec::new();
    for j in jobs {
        clients.push(j.replay.subscribe().await);
        state.queue.lock().await.push_back(j);
    }
    let register = Register {
        worker_name: "w".into(),
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        resumable_keys: held.iter().map(|k| (*k).to_owned()).collect(),
        max_jobs: 2,
        cores: None,
        build_memory: None,
    };
    let (out_tx, from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));
    Session {
        state,
        to_hub,
        from_hub,
        _clients: clients,
        _daemon: dir,
    }
}

/// Assignments the hub sends until it is quiet for `quiet`.
async fn assignments(
    from_hub: &mut mpsc::Receiver<Result<HubMessage, Status>>,
    quiet: Duration,
) -> Vec<String> {
    let mut ids = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(quiet, from_hub.recv()).await {
        if let Ok(HubMessage {
            msg: Some(hub_message::Msg::Assignment(a)),
        }) = m
        {
            ids.push(a.build_id);
        }
    }
    ids
}

/// Longer than worker_loop sleeps between two looks at the queue.
const QUIET: Duration = Duration::from_secs(2);

/// A worker declares its capacity again as each assignment arrives
/// (worker/session.rs, declare_capacity). The hub may have sent more
/// before such a declaration reaches it. Those are part of what the
/// worker declared earlier, and are not granted a second time.
#[tokio::test(start_paused = true)]
async fn a_declaration_does_not_grant_again_what_is_in_flight() {
    let mut s = session(queued(8), &[]).await;
    // Two slots and one lookahead, nothing received yet.
    s.to_hub.send(request_job(3, Some(0))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 3);
    // Counted as the first, the second and the third of them arrived.
    for (capacity, received) in [(2, 1), (1, 2), (0, 3)] {
        let declared = request_job(capacity, Some(received));
        s.to_hub.send(declared).await.unwrap();
        let again = assignments(&mut s.from_hub, QUIET).await;
        assert_eq!(again.len(), 0, "{capacity} granted a second time");
    }
    // A build ended: one slot is free and all three were counted.
    s.to_hub.send(request_job(1, Some(3))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 1);
}

/// A worker that predates the count sends none. Its declaration stands
/// as it is, as before.
#[tokio::test(start_paused = true)]
async fn a_declaration_without_a_count_stands_as_it_is() {
    let mut s = session(queued(8), &[]).await;
    s.to_hub.send(request_job(3, None)).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 3);
    s.to_hub.send(request_job(2, None)).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 2);
}

/// A build the worker holds from before a hub restart is assigned to it
/// whatever it declared. The worker counts that assignment like any
/// other, so the hub counts it as sent.
#[tokio::test(start_paused = true)]
async fn an_assignment_by_key_is_counted_as_sent() {
    let mut s = session(queued(8), &["k0"]).await;
    let by_key = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(by_key, [format!("{:032x}", 0)]);
    s.to_hub.send(request_job(2, Some(1))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 2);
    // Counted when the second of the three assignments had arrived.
    s.to_hub.send(request_job(1, Some(2))).await.unwrap();
    let again = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(again.len(), 0, "the third was granted a second time");
}

/// Two builds assigned by key are in flight when the worker, both slots
/// taken by them, declares its one lookahead: more is in flight than it
/// offers, so nothing is granted. A count above what the hub has sent
/// takes nothing off.
#[tokio::test(start_paused = true)]
async fn a_declaration_grants_nothing_below_what_is_in_flight() {
    let mut s = session(queued(8), &["k0", "k1"]).await;
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 2);
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    let more = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(more.len(), 0, "granted with two in flight for one offered");
    s.to_hub.send(request_job(1, Some(5))).await.unwrap();
    let one = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(one.len(), 1, "a count above the hub's took capacity off");
}

/// An assignment the hub could not prepare is never sent (here its
/// daemon says an input whose recipe is cached is not valid). The
/// worker never counts it, so it is not taken off the worker's next
/// declaration.
#[tokio::test(start_paused = true)]
async fn an_assignment_never_sent_is_not_counted() {
    let input = "/nix/store/00000000000000000000000000000000-input".to_owned();
    let mut unsendable = job(0, Arc::new(Replay::default()));
    unsendable.req.input_paths = vec![input.clone()];
    let sendable = job(1, Arc::new(Replay::default()));
    let mut s = session(vec![unsendable, sendable], &[]).await;
    s.state.chunks.store_recipe(input, vec![], Arc::default());
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    let unsent = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(unsent.len(), 0, "the first build was sent");
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    let sent = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(
        sent,
        [format!("{:032x}", 1)],
        "the unsent one was taken off"
    );
}

/// A build that ended was sent, and the worker goes on counting its
/// assignment. Only an assignment never sent leaves the hub's count.
async fn stays_counted_as_sent(exit_code: i32) {
    let mut s = session(queued(8), &[]).await;
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    let first = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(first.len(), 1);
    // The worker reports the build's end, so its run ends on the hub.
    let ended = worker_message::Msg::Result(BuildResult {
        build_id: first[0].clone(),
        exit_code,
        ..Default::default()
    });
    let ended = WorkerMessage { msg: Some(ended) };
    s.to_hub.send(ended).await.unwrap();
    // Its slot is free again, and its assignment was counted.
    s.to_hub.send(request_job(1, Some(1))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 1);
    // Declared again before the second arrived, as a heartbeat does.
    s.to_hub.send(request_job(1, Some(1))).await.unwrap();
    let again = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(again.len(), 0, "the second was granted a second time");
}

/// The build failed on the worker: its run ends in a verdict.
#[tokio::test(start_paused = true)]
async fn an_ended_build_stays_counted_as_sent() {
    stays_counted_as_sent(1).await;
}

/// The worker reports what is no exit code: the run ends in an error.
#[tokio::test(start_paused = true)]
async fn a_build_ended_by_an_error_stays_counted_as_sent() {
    stays_counted_as_sent(256).await;
}

/// A declaration of nothing reaches the hub between worker_loop's look
/// at what is left and its take of a build. That build is sent, and the
/// take stops at nothing: no further build is.
#[tokio::test(start_paused = true)]
async fn a_take_after_a_declaration_of_nothing_stops_at_nothing() {
    let mut s = session(queued(8), &[]).await;
    let others_run = || tokio::time::sleep(Duration::from_millis(1));
    // The queue is held: worker_loop waits for it in take_job_by_key.
    let queue = s.state.queue.lock().await;
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    others_run().await;
    // The queue goes to worker_loop and comes back here (the lock is
    // fair): it found no build by key, saw one left and waits in take_job.
    drop(queue);
    let queue = s.state.queue.lock().await;
    s.to_hub.send(request_job(0, Some(0))).await.unwrap();
    others_run().await;
    drop(queue);
    let sent = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(sent.len(), 1, "the take went below nothing");
}

/// An assignment never sent leaves the hub's count by one: the build
/// sent before it stays counted.
#[tokio::test(start_paused = true)]
async fn an_assignment_never_sent_leaves_the_others_counted() {
    let input = "/nix/store/00000000000000000000000000000000-input".to_owned();
    let mut jobs = queued(4);
    jobs[1].req.input_paths = vec![input.clone()];
    let mut s = session(jobs, &[]).await;
    s.state.chunks.store_recipe(input, vec![], Arc::default());
    s.to_hub.send(request_job(2, Some(0))).await.unwrap();
    let first = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(first, [format!("{:032x}", 0)], "the second build was sent");
    // Declared again before the first arrived: one of the two is on its
    // way, the other never will be.
    s.to_hub.send(request_job(2, Some(0))).await.unwrap();
    let sent = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(sent, [format!("{:032x}", 2)], "one unsent, one in flight");
}

/// The DEBUG lines this thread emits while `capture`'s guard lives.
#[derive(Clone, Default)]
struct DebugLog(Arc<Mutex<Vec<u8>>>);

impl io::Write for DebugLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl DebugLog {
    fn capture(&self) -> tracing::dispatcher::DefaultGuard {
        let log = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(move || log.clone())
            .finish();
        tracing::dispatcher::set_default(&tracing::Dispatch::new(subscriber))
    }

    fn lines(&self, needle: &str) -> Vec<String> {
        let log = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        log.lines()
            .filter(|l| l.contains(needle))
            .map(str::to_owned)
            .collect()
    }
}

/// Each declaration is logged with what the worker sent and what the
/// hub has left of it once it took off the assignments in flight. Run
/// alone in a process (the test below): a callsite caches the interest
/// of the thread that registers it, so no other thread may reach first.
#[tokio::test(start_paused = true)]
#[ignore = "run alone, in its own process, by the test below"]
async fn declarations_alone() {
    let log = DebugLog::default();
    let _guard = log.capture();
    let mut s = session(queued(8), &[]).await;
    s.to_hub.send(request_job(3, Some(0))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 3);
    // Counted as the first of the three arrived: two are in flight.
    s.to_hub.send(request_job(2, Some(1))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 0);
    let lines = log.lines("capacity declared");
    assert_eq!(lines.len(), 2, "{lines:?}");
    let declared = [
        ["capacity=3", "assignments=0", "free=3"],
        ["capacity=2", "assignments=1", "free=0"],
    ];
    for (line, fields) in lines.iter().zip(declared) {
        assert!(
            line.contains(" DEBUG ") && line.contains("session="),
            "{line}"
        );
        for field in fields {
            assert!(line.contains(field), "{field} missing from {line}");
        }
    }
}

/// `declarations_alone` in a process of its own, its only test thread.
#[test]
fn a_declaration_is_logged_with_what_is_left_of_it() {
    let out = Command::new(env::current_exe().unwrap())
        .args(["--exact", "hub::tests::declarations_alone"])
        .args(["--ignored", "--test-threads=1"])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("1 passed"), "{text}");
}
