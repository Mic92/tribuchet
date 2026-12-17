//! Log capture for tests that check what a log line carries. One
//! global subscriber writes each event to a buffer of the emitting
//! thread (a current-thread test runtime runs its tasks there). A
//! scoped subscriber per test would lose events: as the only
//! dispatcher, it lets tracing-core cache a callsite's interest from the
//! default of the thread that hit it first (callsite.rs,
//! Rebuilder::JustOne).
//!
//! The global one has a window of its own: set_global_default registers
//! the subscriber (Dispatch::new, which rebuilds every callsite's
//! interest) before it is the global default, and a callsite another
//! thread reaches first in between asks get_default, finds none, and
//! keeps "never". Every `capture` rebuilds after the set. That narrows
//! the race, not closes it: a registration that began before the set
//! (tracing-core 0.1.36, callsite.rs:318-320) can store its "never"
//! after that rebuild (:490-506). The capture that made the subscriber
//! global can so miss that callsite's events; the next `capture`
//! repairs it.

use std::cell::RefCell;
use std::io;
use std::sync::Once;

use tracing::Dispatch;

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

/// How many lines this thread captured contain `needle`.
pub(super) fn count(needle: &str) -> usize {
    let log = SINK.with(|s| String::from_utf8(s.borrow().clone()).unwrap());
    log.lines().filter(|l| l.contains(needle)).count()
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

    /// Run the ignored test `name` alone in a process of its own: it passes.
    fn passes_alone(name: &str) {
        let out = Command::new(env::current_exe().unwrap())
            .args(["--exact", &format!("hub::testlog::tests::{name}")])
            .args(["--ignored", "--test-threads=1"])
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(text.contains("1 passed"), "{text}");
    }
}
