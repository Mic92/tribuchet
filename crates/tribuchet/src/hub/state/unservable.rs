//! Queued builds no worker serves, taken out of the queue and unlisted by
//! a pass (fail_unservable_now): each failed in a task of its own, so a
//! pass dropped midway still answers every build it took.

use std::sync::Arc;

use super::{HubState, Job};
use crate::proto::attach_event;

impl HubState {
    /// Fail each of `failed`, out of the queue: its clients get the
    /// error and its build ends.
    pub(super) async fn fail_each(self: Arc<Self>, failed: Vec<Job>) {
        for job in failed {
            tracing::warn!(
                id = job.id,
                "failing queued build: last capable worker left"
            );
            job.replay
                .publish(attach_event::Event::Error(format!(
                    "no connected worker builds for system {}",
                    job.req.system
                )))
                .await;
            self.finish(&job).await;
        }
    }
}
