//! `HubState::for_test` leaves no directory behind.

use std::env;
use std::fs;
use std::process::Command;
use std::time::Duration;

use super::HubState;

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
