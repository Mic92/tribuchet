//! The period at which a build's staging, not yet started, says where it
//! stands: on the hub (hub/relay/staging/report.rs) and on the worker
//! (worker/build/report.rs) alike, so that their lines pair up.

use std::time::Duration;

use tokio::time::Instant;

/// How often a staging not started reports; chosen from one deployment's
/// hub journal (lines went as one over the period).
pub(crate) const REPORT: Duration = Duration::from_mins(10);

/// When a staging began, and when it reports next.
pub(crate) struct Ticker {
    begun: Instant,
    next: Instant,
}

impl Ticker {
    pub(crate) fn new() -> Self {
        let begun = Instant::now();
        let next = begun + REPORT;
        Self { begun, next }
    }

    /// The seconds since it began, once per REPORT; None in between.
    pub(crate) fn due(&mut self) -> Option<u64> {
        let now = Instant::now();
        (now >= self.next).then(|| {
            self.next = now + REPORT;
            now.duration_since(self.begun).as_secs()
        })
    }
}
