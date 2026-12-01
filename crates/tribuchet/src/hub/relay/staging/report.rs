//! Where a staging stands, once per REPORT, until the build starts.

use std::mem;
use std::sync::atomic::Ordering::Relaxed;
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
        let s = &*self.served;
        tracing::info!(
            id = self.job.id,
            worker = self.sess.worker.as_str(),
            staging_s,
            computing = self.tasks.len(),
            queued = self.queued.len(),
            serving = self.serving.is_some(),
            needs = self.needs,
            chunks = self.chunks,
            cached = s.cached.load(Relaxed),
            repacked = s.repacked.load(Relaxed),
            plain_bytes = s.plain_bytes.load(Relaxed),
            wire_bytes = s.wire_bytes.load(Relaxed),
            serve_us = s.serve_us.load(Relaxed),
            idle = ?self.sess.admission.lock().unwrap().idle(),
            "worker has not said the build started"
        );
    }

    /// Log what the Needs were served so far, the first time it is asked.
    pub(in crate::hub::relay) fn summarize(&mut self) {
        if !mem::replace(&mut self.summed, true) {
            let (id, needs, chunks) = (&self.job.id, self.needs, self.chunks);
            let s = &*self.served;
            tracing::info!(
                id,
                worker = self.sess.worker.as_str(),
                needs,
                chunks,
                cached = s.cached.load(Relaxed),
                repacked = s.repacked.load(Relaxed),
                plain_bytes = s.plain_bytes.load(Relaxed),
                wire_bytes = s.wire_bytes.load(Relaxed),
                serve_us = s.serve_us.load(Relaxed),
                "needs served"
            );
        }
    }
}
