//! The lookup against a store of maps, shaped as a build that reads one
//! program file of many: the file a fixed output, the reader and stdenv
//! input-addressed, two input sources.

use std::collections::{HashMap, HashSet};
use std::future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;

use super::*;
use crate::hub::relay::daemon::fake::{Daemon as Fake, hub_with};
use crate::hub::state::{HubState, WorkerCaps};
use crate::hub::submit::AttachSvc;
use crate::hub::testlog;
use crate::proto::AttachEvent;

const H: &str = "00000000000000000000000000000000";

fn p(name: &str) -> String {
    format!("/nix/store/{H}-{name}")
}

/// A store's answers: derivers by output, references and whether
/// content-addressed by path (a valid path), outputs by derivation.
#[derive(Default)]
struct Maps {
    derivers: HashMap<String, Vec<String>>,
    infos: HashMap<String, (Vec<String>, bool)>,
    outputs: HashMap<String, Vec<String>>,
}

impl Store for Maps {
    fn derivers(&mut self, path: &str) -> impl Future<Output = Option<Vec<String>>> {
        future::ready(self.derivers.get(path).cloned())
    }
    fn info(&mut self, path: &str) -> impl Future<Output = Option<(Vec<String>, bool)>> {
        future::ready(self.infos.get(path).cloned())
    }
    fn outputs(&mut self, drv: &str) -> impl Future<Output = Option<Vec<String>>> {
        future::ready(self.outputs.get(drv).cloned())
    }
}

/// A build that reads program `file` with `reader`: its derivation
/// references two sources, bash (as `builtins.storePath` gives it), and
/// the derivations of the file (a fixed output), of stdenv and of the
/// reader, which also has a `doc` output the build does not consume and
/// the store does not have.
fn reading(file: &str, reader: &str) -> (Maps, BuildRequest) {
    let drv = p(&format!("{file}-{reader}-report.drv"));
    let out = p(&format!("{file}-{reader}-report"));
    let mut m = Maps::default();
    m.derivers.insert(out.clone(), vec![drv.clone()]);
    let refs = [
        p("source-stdenv.sh"),
        p("default-builder.sh"),
        p("bash"),
        p(&format!("{file}.drv")),
        p("stdenv.drv"),
        p(&format!("{reader}.drv")),
    ];
    m.infos.insert(drv, (refs.to_vec(), false));
    for (src, ca) in [
        ("source-stdenv.sh", true),
        ("default-builder.sh", true),
        ("bash", false),
    ] {
        m.infos.insert(p(src), (vec![], ca));
    }
    for (d, outs, ca) in [
        (format!("{file}.drv"), vec![p(file)], true),
        ("stdenv.drv".to_owned(), vec![p("stdenv")], false),
        (
            format!("{reader}.drv"),
            vec![p(reader), p(&format!("{reader}-doc"))],
            false,
        ),
    ] {
        m.infos.insert(outs[0].clone(), (vec![], ca));
        m.outputs.insert(p(&d), outs);
    }
    let req = BuildRequest {
        outputs: [("out".to_owned(), out)].into(),
        input_paths: [
            p("source-stdenv.sh"),
            p("default-builder.sh"),
            p("bash"),
            p(file),
            p("stdenv"),
            p(reader),
        ]
        .into(),
        ..Default::default()
    };
    (m, req)
}

fn digest(paths: &[String]) -> String {
    let mut paths = paths.to_vec();
    paths.sort_unstable();
    hex::encode(Sha256::digest(paths.join("\n")))
}

fn run<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(f)
}

/// The content-addressed sources and the fixed output it consumes, not
/// the input-addressed inputs, nor an output it does not consume.
#[test]
fn the_sources_are_the_content_addressed_direct_inputs() {
    let (mut m, req) = reading("file-a", "reader-1");
    let want = digest(&[p("source-stdenv.sh"), p("default-builder.sh"), p("file-a")]);
    assert_eq!(run(sources(&mut m, &req)), Some(want));
}

/// The same file read by another reader has the same sources; another
/// file, others.
#[test]
fn the_same_bytes_under_another_reader_are_the_same_sources() {
    let of = |file, reader| {
        let (mut m, req) = reading(file, reader);
        run(sources(&mut m, &req))
    };
    assert_eq!(of("file-a", "reader-1"), of("file-a", "reader-2"));
    assert_ne!(of("file-a", "reader-1"), of("file-b", "reader-1"));
}

/// No deriver of its output (one already valid gets a scratch path), and
/// no content-addressed input, are no sources; so is a store that does
/// not answer for an input it consumes.
#[test]
fn none_where_the_store_knows_none() {
    let (mut m, req) = reading("file-a", "reader-1");
    m.derivers.clear();
    assert_eq!(run(sources(&mut m, &req)), None, "no deriver");
    let (mut m, req) = reading("file-a", "reader-1");
    let drv = m.derivers.values().next().unwrap()[0].clone();
    m.infos.insert(drv, (vec![p("stdenv.drv")], false));
    let none = run(sources(&mut m, &req));
    assert_eq!(none, None, "nothing content-addressed");
    let (mut m, req) = reading("file-a", "reader-1");
    m.infos.remove(&p("file-a"));
    assert_eq!(run(sources(&mut m, &req)), None, "a consumed input unknown");
}

/// A daemon that takes no connection, or never answers, holds no build:
/// the lookup gives none and says why, in ANSWER at most. The guard is
/// ANSWER, begun at the lookup's own instant: at that deadline tokio's
/// Timeout polls the lookup before its own timer, so a lookup bounded
/// by ANSWER answers within it, and one with no bound does not.
#[tokio::test(start_paused = true)]
async fn a_daemon_that_does_not_answer_gives_none() {
    testlog::capture();
    let (_, req) = reading("file-a", "reader-1");
    for (daemon, why) in [
        (Fake::Silent, "the daemon did not answer"),
        (Fake::Closes, "connecting to the daemon"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let state = hub_with(dir.path(), daemon, 1);
        let got = tokio::time::timeout(ANSWER, of(&state.daemon_pool, &req)).await;
        assert_eq!(got, Ok(None), "{why}");
        assert!(testlog::line(why).contains("no content-addressed inputs read"));
    }
}

/// A hub whose nix-daemon behaves as `daemon`, with a worker that
/// serves x86_64-linux.
fn served(dir: &Path, daemon: Fake) -> Arc<HubState> {
    let state = hub_with(dir, daemon, 1);
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: Instant::now(),
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 1,
    };
    state.worker_caps.lock().unwrap().insert(1, caps);
    Arc::new(state)
}

/// A request the hub validates and queues.
fn request() -> BuildRequest {
    BuildRequest {
        system: "x86_64-linux".into(),
        builder: p("bash/bin/bash"),
        outputs: [("out".to_owned(), p("dedupe"))].into(),
        tmp_dir_in_sandbox: "/build".into(),
        store_dir: "/nix/store".into(),
        ..Default::default()
    }
}

/// `req` submitted to `state`'s attach service: its client's events.
async fn submit(
    state: &Arc<HubState>,
    req: BuildRequest,
) -> ReceiverStream<Result<AttachEvent, Status>> {
    let svc = AttachSvc {
        state: state.clone(),
    };
    svc.admit(req, Vec::new()).await.unwrap().into_inner()
}

/// A submission that joins a build in flight looks no sources up: with
/// a daemon that never answers, the second joins the first at once. The
/// first's lookup began at 0 and ends at ANSWER (`of`), and the push
/// follows it with no wait: at 1 s plus ANSWER its build is queued.
#[tokio::test(start_paused = true)]
async fn a_resubmission_looks_no_sources_up() {
    let dir = tempfile::tempdir().unwrap();
    let state = served(dir.path(), Fake::Silent);
    let _first = submit(&state, request()).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let began = tokio::time::Instant::now();
    let _second = submit(&state, request()).await;
    assert_eq!(began.elapsed(), Duration::ZERO, "the resubmission waited");
    tokio::time::sleep(ANSWER).await;
    assert_eq!(state.queue.lock().await.len(), 1, "not queued once");
}

/// A first submission whose client goes during its lookup, after a
/// second joined it, still queues the build: the second waits on it.
/// The lookup ends at ANSWER, before the check at 1 s plus ANSWER.
#[tokio::test(start_paused = true)]
async fn a_cancelled_first_submission_still_queues_for_its_joiner() {
    let dir = tempfile::tempdir().unwrap();
    let state = served(dir.path(), Fake::Silent);
    let first = tokio::spawn({
        let state = state.clone();
        async move { submit(&state, request()).await }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    let began = tokio::time::Instant::now();
    let second = submit(&state, request()).await;
    assert_eq!(began.elapsed(), Duration::ZERO, "the second waited");
    first.abort();
    let _ = first.await;
    tokio::time::sleep(ANSWER).await;
    let listed = state.inflight.lock().unwrap().by_key.len();
    let queued = state.queue.lock().await.len();
    assert_eq!((listed, queued), (1, 1), "listed, queued");
    drop(second);
}

/// A listed build whose queueing task ends before the push (here at a
/// poisoned lock) ends: its client's stream ends rather than waiting on
/// a build no queue holds, though another holds its replay, as a
/// submission joining it does. The task's one wait before that is the
/// lookup, which a daemon that closes ends at its handshake, before any
/// timer: the guard, ANSWER, is the latest the lookup could end.
#[tokio::test(start_paused = true)]
async fn a_build_never_queued_ends_its_stream() {
    let dir = tempfile::tempdir().unwrap();
    let state = served(dir.path(), Fake::Closes);
    state.used.poison();
    let mut stream = submit(&state, request()).await;
    let listed = state.inflight.lock().unwrap().by_key.clone();
    assert_eq!(listed.len(), 1, "not listed");
    let ended = tokio::time::timeout(ANSWER, async {
        while let Some(Ok(_)) = stream.next().await {}
    })
    .await;
    assert!(ended.is_ok(), "the client waits on a build never queued");
    assert!(
        state.inflight.lock().unwrap().by_key.is_empty(),
        "still listed"
    );
}
