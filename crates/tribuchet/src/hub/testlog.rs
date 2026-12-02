//! Log capture for tests that check what a log line carries. One
//! global subscriber writes each event to a buffer of the emitting
//! thread (a current-thread test runtime runs its tasks there). A
//! scoped subscriber per test would lose events: as the only
//! dispatcher, it lets tracing-core cache a callsite's interest from the
//! default of the thread that hit it first (callsite.rs,
//! Rebuilder::JustOne).
//!
//! A capture needs a process that runs one test, as `cargo nextest run`
//! gives and says by `NEXTEST_EXECUTION_MODE=process-per-test`; `capture`
//! refuses any other process. Another test's thread could begin
//! a callsite's registration before the subscriber is global, find no
//! dispatcher, and store "never" after every rebuild of ours: that
//! registration takes no lock (tracing-core 0.1.36, callsite.rs:318-320,
//! :490-506, :544-546), and the event is lost. With one test, a thread
//! of its own that reached a callsite first has ended before the capture
//! (the rebuild after the set wins), and any later one asks the global.
//! So a test calls `capture` before it spawns a thread that is still
//! running at the call.

use std::cell::RefCell;
use std::env;
use std::io;
use std::sync::Once;

use tracing::Dispatch;

/// What nextest sets in each test's process (its env-vars docs).
const MODE: &str = "NEXTEST_EXECUTION_MODE";

thread_local! {
    static SINK: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

struct Writer;

impl io::Write for Writer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        SINK.with(|s| s.borrow_mut().extend_from_slice(buf));
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The subscriber that writes to each thread's SINK, registered.
fn subscriber() -> Dispatch {
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(|| Writer)
        .finish();
    Dispatch::new(subscriber)
}

/// Capture this thread's events from now on.
pub(super) fn capture() {
    capture_with(subscriber);
}

/// `capture`; `registered` gives the subscriber to make the global
/// default if none is yet.
fn capture_with(registered: impl FnOnce() -> Dispatch) {
    static GLOBAL: Once = Once::new();
    assert!(
        env::var_os(MODE).is_some_and(|m| m == "process-per-test"),
        "testlog captures only in a process that runs one test: `cargo nextest run`"
    );
    GLOBAL.call_once(|| {
        tracing::dispatcher::set_global_default(registered())
            .expect("tests install no other global subscriber");
    });
    // See the module doc: what a callsite cached before the set.
    tracing::callsite::rebuild_interest_cache();
    SINK.with(|s| s.borrow_mut().clear());
}

/// The first line this thread captured that contains `needle`.
pub(super) fn line(needle: &str) -> String {
    let log = SINK.with(|s| String::from_utf8(s.borrow().clone()).unwrap());
    log.lines()
        .find(|l| l.contains(needle))
        .unwrap_or_else(|| panic!("no {needle:?} line in {log}"))
        .to_owned()
}

#[cfg(test)]
mod tests {
    use std::env;
    use std::process::Command;
    use std::thread;

    use super::*;

    #[test]
    #[ignore = "run alone, in its own process, by a test below"]
    fn probe_alone() {
        capture();
        let probe = |n: u8| tracing::info!(probe = n, "testlog probe");
        thread::spawn(move || probe(1)).join().unwrap();
        probe(1);
        assert!(line("testlog probe").contains("probe=1"));
        // A callsite left at "never", as by the module doc's late store.
        let stale = || tracing::info!("testlog stale");
        tracing::dispatcher::with_default(&Dispatch::none(), stale);
        // A capture starts empty and repairs that callsite.
        capture();
        probe(2);
        stale();
        assert!(line("testlog probe").contains("probe=2"));
        line("testlog stale");
    }

    /// Alone in a process the capture is the only dispatcher, the case
    /// where tracing-core takes a new callsite's interest from the
    /// thread that reaches it first; in the full suite other captures
    /// may be live and hide it.
    #[test]
    fn a_callsite_another_thread_reaches_first_is_still_captured() {
        passes_alone("probe_alone");
    }

    #[test]
    #[ignore = "run alone, in its own process, by a test below"]
    fn window_alone() {
        let d = subscriber();
        let probe = || tracing::info!(window = 1, "testlog window");
        thread::spawn(probe).join().unwrap();
        capture_with(|| d);
        probe();
        assert!(line("testlog window").contains("window=1"));
    }

    /// A callsite another thread reaches first between the capture's
    /// registration and its set as the global default is captured after.
    #[test]
    fn a_callsite_reached_before_the_capture_is_global_is_still_captured() {
        passes_alone("window_alone");
    }

    const PROBE: &str = "hub::testlog::tests::probe_alone";
    const WINDOW: &str = "hub::testlog::tests::window_alone";

    /// A process that libtest runs, not nextest, refuses to capture:
    /// without `--exact`, or with two names.
    #[test]
    fn a_capture_refuses_a_process_that_may_run_other_tests() {
        refused(&[PROBE], "1 failed");
        refused(&["--exact", PROBE, WINDOW], "2 failed");
    }

    /// `--exact` with a skip runs every test not skipped.
    #[test]
    fn a_capture_refuses_exact_with_a_skip() {
        refused(&["--exact", "--skip", "foo"], "2 failed");
    }

    /// `--exact` with no name runs every test, here on four threads.
    #[test]
    fn a_capture_refuses_exact_on_four_threads() {
        refused(&["--exact", "--test-threads", "4"], "2 failed");
    }

    #[track_caller]
    fn refused(args: &[&str], failed: &str) {
        let text = ignored(args, None);
        assert!(
            text.contains(failed) && text.contains("runs one test"),
            "{text}"
        );
    }

    /// Run the ignored test `name` alone in a process of its own, as
    /// nextest would: it passes.
    fn passes_alone(name: &str) {
        let name = format!("hub::testlog::tests::{name}");
        let text = ignored(&["--exact", &name], Some("process-per-test"));
        assert!(text.contains("1 passed"), "{text}");
    }

    /// This test binary's output on `args` and its ignored tests, with
    /// nextest's execution mode `mode` or none.
    fn ignored(args: &[&str], mode: Option<&str>) -> String {
        let mut child = Command::new(env::current_exe().unwrap());
        child.args(args).arg("--ignored");
        match mode {
            Some(m) => child.env(MODE, m),
            None => child.env_remove(MODE),
        };
        String::from_utf8_lossy(&child.output().unwrap().stdout).into_owned()
    }
}
