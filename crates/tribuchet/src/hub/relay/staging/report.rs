//! Where a staging stands, once per REPORT, until the build starts.

use std::time::Duration;

use tokio::time::Instant;

use super::Staging;

/// How often a staging the worker has not said started reports; chosen
/// from one deployment's hub journal (lines went as one over the period).
pub(super) const REPORT: Duration = Duration::from_mins(10);

/// When a staging began, and when it reports next.
pub(super) struct Ticker {
    begun: Instant,
    next: Instant,
}

impl Ticker {
    pub(super) fn new() -> Self {
        let begun = Instant::now();
        let next = begun + REPORT;
        Self { begun, next }
    }

    /// The seconds since it began, once per REPORT; None in between.
    pub(super) fn due(&mut self) -> Option<u64> {
        let now = Instant::now();
        (now >= self.next).then(|| {
            self.next = now + REPORT;
            now.duration_since(self.begun).as_secs()
        })
    }
}

impl Staging<'_> {
    /// Say where the staging stands, once per REPORT, until the needs
    /// line is logged: the hub knows a build started only by its worker.
    pub(in crate::hub::relay) fn report_if_due(&mut self) {
        if self.summed {
            return;
        }
        let Some(staging_s) = self.report.due() else {
            return;
        };
        // Where the Need being served waits: a Need never answered shows
        // apart from a slow link.
        let (permit_us, send_us) = self.waits_us();
        tracing::info!(
            id = self.job.id,
            staging_s,
            computing = self.tasks.len(),
            queued = self.queued.len(),
            serving = self.serving.is_some(),
            needs_received = self.received,
            needs = self.needs,
            chunks = self.chunks,
            permit_us,
            send_us,
            "build not started"
        );
    }
}
