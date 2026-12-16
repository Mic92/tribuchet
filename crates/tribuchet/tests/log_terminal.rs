//! The log the program writes when its output is a terminal.
#![cfg(target_os = "linux")]

use std::fs::{self, File};
use std::io::Read as _;
use std::os::fd::{FromRawFd as _, OwnedFd};
use std::process::{Command, Stdio};
use std::ptr;

/// A pseudo-terminal: the master end, and the terminal a child writes to.
fn terminal() -> (File, OwnedFd) {
    let (mut master, mut terminal) = (-1, -1);
    // SAFETY: openpty writes one new descriptor to each of the two integers.
    let rc = unsafe {
        libc::openpty(
            &raw mut master,
            &raw mut terminal,
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
        )
    };
    assert_eq!(rc, 0, "openpty");
    // SAFETY: both descriptors are open and owned by nothing else.
    unsafe { (File::from_raw_fd(master), OwnedFd::from_raw_fd(terminal)) }
}

/// What a worker with no agent logs to a terminal, with `no_color` as
/// its NO_COLOR.
fn log_to_a_terminal(no_color: Option<&str>) -> String {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("worker.toml");
    let state = dir.path().join("state");
    let toml = format!("hub = \"x\"\nstate-dir = '{}'\n", state.display());
    fs::write(&config, toml).unwrap();
    let (mut master, terminal) = terminal();
    // A worker with no agent logs its configuration and exits. The
    // command goes out of scope with its copy of the terminal, so the
    // master reads to the end once the worker has exited.
    let mut worker = Command::new(env!("CARGO_BIN_EXE_tribuchet"))
        .args(["worker", "--config"])
        .arg(&config)
        .env_remove("NO_COLOR")
        .env_remove("RUST_LOG")
        .envs(no_color.map(|v| ("NO_COLOR", v)))
        .stdin(Stdio::null())
        .stdout(terminal)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut log = Vec::new();
    // The read fails with EIO at the end, when the last writer is gone.
    let end = master.read_to_end(&mut log).unwrap_err();
    assert_eq!(end.raw_os_error(), Some(libc::EIO), "{end}");
    worker.wait().unwrap();
    let log = String::from_utf8_lossy(&log).into_owned();
    assert!(log.contains("worker configuration"), "{log:?}");
    log
}

/// On a terminal the log keeps its colour.
#[test]
fn a_log_to_a_terminal_is_coloured() {
    let log = log_to_a_terminal(None);
    assert!(log.contains("\x1b["), "{log:?}");
}

/// NO_COLOR turns the colour off on a terminal, as it did.
#[test]
fn no_color_turns_the_colour_off_on_a_terminal() {
    let log = log_to_a_terminal(Some("1"));
    assert!(!log.contains('\x1b'), "{log:?}");
}
