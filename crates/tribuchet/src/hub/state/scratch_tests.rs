//! `HubState::for_test`, which reads nothing of the host's and leaves
//! no directory behind.

use std::env;
use std::fs;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use harmonia_store_remote::{ConnectionPool, PoolConfig};
use tokio::net::UnixListener;

use super::{ChunkCache, DaemonEvidence, HubState};

impl HubState {
    /// No nix-daemon listens on its socket, whether or not the host
    /// runs one, and its journal is not read: tests behave the same in
    /// and out of the build sandbox, and each says what is read.
    pub(in crate::hub) fn for_test(worker_grace: Duration) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let cache = ChunkCache::open(dir.path().join("chunks"), 1 << 20).unwrap();
        let mut state = Self::new(worker_grace, None, Arc::new(cache));
        let socket = dir.path().join("no-daemon.sock");
        state.daemon_pool = ConnectionPool::new(&socket, PoolConfig::default());
        state.daemon_evidence = DaemonEvidence::Unread;
        state.scratch = Some(dir);
        state
    }
}

/// A test's state reaches no nix-daemon but one at its own socket,
/// and reads no journal, whether or not the host runs a daemon.
#[tokio::test]
async fn a_test_state_reaches_neither_the_hosts_daemon_nor_its_journal() {
    let state = HubState::for_test(Duration::ZERO);
    let dir = state.scratch.as_ref().unwrap().path();
    let listener = UnixListener::bind(dir.join("no-daemon.sock")).unwrap();
    let pool = state.daemon_pool.clone();
    let connect = tokio::spawn(async move { pool.acquire().await.map(drop) });
    tokio::select! {
        accepted = listener.accept() => drop(accepted.unwrap()),
        ended = connect => panic!("the pool connected elsewhere: {ended:?}"),
    }
    assert!(matches!(state.daemon_evidence, DaemonEvidence::Unread));
}

/// Run alone by `for_test_leaves_no_directory_behind`.
#[test]
fn for_test_state_is_dropped() {
    drop(HubState::for_test(Duration::ZERO));
}

/// A test's `HubState` takes its chunk directory with it: each
/// `cargo test` once left one in the temp dir per call.
#[test]
fn for_test_leaves_no_directory_behind() {
    // libtest names a test by its path below the crate.
    let module = module_path!().split_once("::").unwrap().1;
    let tmp = tempfile::tempdir().unwrap();
    let out = Command::new(env::current_exe().unwrap())
        .args(["--exact", &format!("{module}::for_test_state_is_dropped")])
        .env("TMPDIR", tmp.path())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && stdout.contains("1 passed"),
        "{stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let left: Vec<_> = fs::read_dir(tmp.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert!(left.is_empty(), "left behind in TMPDIR: {left:?}");
}
