//! The log the program writes when its output is not a terminal.

use std::fs;
use std::process::Command;

/// A journal, a pipe or a file gets the log without colour escapes.
#[test]
fn a_log_that_is_not_to_a_terminal_has_no_colour_escapes() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("worker.toml");
    let state = dir.path().join("state");
    let toml = format!("hub = \"x\"\nstate-dir = '{}'\n", state.display());
    fs::write(&config, toml).unwrap();
    // A worker with no agent logs its configuration and exits.
    let out = Command::new(env!("CARGO_BIN_EXE_tribuchet"))
        .args(["worker", "--config"])
        .arg(&config)
        .env_remove("NO_COLOR")
        .env_remove("RUST_LOG")
        .output()
        .unwrap();
    let log = String::from_utf8(out.stdout).unwrap();
    assert!(log.contains("worker configuration"), "{log:?}");
    assert!(!log.contains('\x1b'), "{log:?}");
}
