//! The nix.conf fragment while a worker is away.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::{JoinHandle, yield_now};
use tokio::time::sleep;

use super::state::HubState;
use super::worker_loop;
use crate::config::NixConfig;
use crate::proto::{Register, SystemCaps, WorkerMessage};

const SYSTEM: &str = "aarch64-linux";
const GRACE: Duration = Duration::from_secs(30);

/// A hub that writes its fragment to `path`.
fn hub(path: &Path, max_jobs_cap: u32) -> Arc<HubState> {
    let mut state = HubState::for_test(GRACE);
    state.nix_config = Some(NixConfig {
        path: path.into(),
        attach_program: "/attach".into(),
        oversubscribe_percent: 100,
        max_jobs_cap,
    });
    Arc::new(state)
}

/// A connected worker: its stream to the hub, and its session.
type Worker = (mpsc::Sender<WorkerMessage>, JoinHandle<()>);

/// A worker `name` of `system`, with one job slot, registers.
async fn connect(state: &Arc<HubState>, name: &str, system: &str) -> Worker {
    let register = Register {
        worker_name: name.into(),
        caps: vec![SystemCaps {
            system: system.into(),
            features: vec![],
        }],
        max_jobs: 1,
        ..Default::default()
    };
    let (out_tx, out_rx) = mpsc::channel(1);
    let (in_tx, in_rx) = mpsc::channel(1);
    let ((bulk_tx, bulk_out), (bulk_in, bulk_rx)) = (mpsc::channel(1), mpsc::channel(1));
    let state = state.clone();
    let session = tokio::spawn(async move {
        worker_loop(state, register, (out_tx, in_rx), (bulk_tx, bulk_rx)).await;
        drop((out_rx, bulk_out, bulk_in));
    });
    // The session registers before its first wait.
    yield_now().await;
    (in_tx, session)
}

/// The worker's stream ends, and with it its session.
async fn leaves((in_tx, session): Worker) {
    drop(in_tx);
    session.await.unwrap();
}

/// A worker of `SYSTEM` registers, and its session ends at once.
async fn a_session_ends(state: &Arc<HubState>) {
    leaves(connect(state, "w", SYSTEM).await).await;
}

/// Whether the fragment lists `SYSTEM`, and its `max-jobs`.
fn listed(path: &Path) -> (bool, Option<u32>) {
    let fragment = fs::read_to_string(path).unwrap();
    let jobs = fragment.split("max-jobs = ").nth(1);
    let jobs = jobs.map(|n| n.trim().parse().unwrap());
    (fragment.contains(SYSTEM), jobs)
}

/// A worker whose session has ended stays known: the fragment lists its
/// system after the grace too, so Nix hands the hub its builds.
#[tokio::test(start_paused = true)]
async fn the_fragment_lists_the_system_of_a_worker_that_left() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nix.conf");
    a_session_ends(&hub(&path, 1)).await;

    let fragment = fs::read_to_string(&path).unwrap();
    assert!(
        fragment.contains(SYSTEM),
        "the worker left just now, and the fragment does not list its system: {fragment}"
    );
    assert!(
        !fragment.contains("max-jobs"),
        "no worker is connected, and the fragment sets max-jobs: {fragment}"
    );
    sleep(Duration::from_secs(29)).await;
    let fragment = fs::read_to_string(&path).unwrap();
    assert!(
        fragment.contains(SYSTEM),
        "the grace has a second left, and the fragment does not list the system: {fragment}"
    );
    sleep(Duration::from_secs(2)).await;
    let fragment = fs::read_to_string(&path).unwrap();
    assert!(
        fragment.contains(SYSTEM),
        "the grace ended a second ago, and the fragment does not list the system: {fragment}"
    );
}

/// A worker leaves and returns inside the grace while another holds
/// `max-jobs` at its cap: the fragment's text never changes, and the
/// hub rewrites the fragment only when its text does.
#[tokio::test(start_paused = true)]
async fn a_worker_back_inside_the_grace_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nix.conf");
    let state = hub(&path, 1);
    let _other = connect(&state, "v", "x86_64-linux").await;
    let worker = connect(&state, "w", SYSTEM).await;
    assert_eq!(listed(&path), (true, Some(1)), "both are connected");
    let before = fs::read_to_string(&path).unwrap();

    leaves(worker).await;
    let fragment = fs::read_to_string(&path).unwrap();
    assert_eq!(fragment, before, "the worker just left");
    sleep(Duration::from_secs(10)).await;
    let _back = connect(&state, "w", SYSTEM).await;
    let fragment = fs::read_to_string(&path).unwrap();
    assert_eq!(fragment, before, "the worker is back");
    sleep(Duration::from_secs(21)).await;
    let fragment = fs::read_to_string(&path).unwrap();
    assert_eq!(fragment, before, "the old grace has ended");
}

/// Two workers of one system. While one is connected the system is
/// listed and `max-jobs` counts that one alone; once both have left,
/// the system is still listed, with no `max-jobs`.
#[tokio::test(start_paused = true)]
async fn two_workers_of_one_system_leave_one_after_the_other() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nix.conf");
    let state = hub(&path, 8);
    let first = connect(&state, "v", SYSTEM).await;
    let last = connect(&state, "w", SYSTEM).await;
    assert_eq!(listed(&path), (true, Some(2)), "both are connected");

    leaves(first).await;
    assert_eq!(listed(&path), (true, Some(1)), "one worker just left");
    sleep(Duration::from_secs(31)).await;
    assert_eq!(listed(&path), (true, Some(1)), "its grace has ended");
    leaves(last).await;
    assert_eq!(listed(&path), (true, None), "the other just left");
    sleep(Duration::from_secs(29)).await;
    assert_eq!(listed(&path), (true, None), "a second of grace left");
    sleep(Duration::from_secs(2)).await;
    assert_eq!(listed(&path), (true, None), "the last grace has ended");
}
