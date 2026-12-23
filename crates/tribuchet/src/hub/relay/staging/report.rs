//! Where a staging stands, once per REPORT, until the build starts.

use super::Staging;
pub(super) use crate::report::Ticker;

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
        tracing::info!(
            id = self.job.id,
            staging_s,
            computing = self.tasks.len(),
            queued = self.queued.len(),
            serving = self.serving.is_some(),
            needs = self.needs,
            chunks = self.chunks,
            "worker has not said the build started"
        );
    }
}
