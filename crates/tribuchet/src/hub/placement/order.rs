//! The order queued builds are taken in.
//!
//! A queued build is due at the instant it entered the queue less its
//! path: the running time learned to follow a build of its name
//! (follows.rs), read as it was first queued. Its own running time is
//! not in it. The build due earliest is first, and of two due at once
//! the one put in first. Both terms are fixed while a build waits, so
//! the queue is kept in this order by insertion, and a session takes
//! the first build in it that it serves and keeps. With nothing
//! learned every path is nothing: the order is the one builds entered
//! the queue in.
//!
//! A build goes before one that entered the queue earlier only if it
//! entered less than the difference of their paths after it. So a
//! build is passed by builds that come within the longest path
//! learned of its own entry, and by none that comes later.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use crate::hub::state::Job;

/// A build's terms in the order as a dispatch logs them, in seconds to
/// three decimals: its path and how long it waited since it last
/// entered the queue.
pub(in crate::hub) struct Priority {
    pub(in crate::hub) path: f64,
    pub(in crate::hub) wait: f64,
}

impl Priority {
    pub(in crate::hub) fn of(job: &Job, now: Instant) -> Self {
        let round3 = |d: Duration| (d.as_secs_f64() * 1000.0).round() / 1000.0;
        Self {
            path: round3(job.path),
            wait: round3(now.saturating_duration_since(job.queued_at)),
        }
    }
}

/// Whether `a` is due before `b`.
fn before(a: &Job, b: &Job) -> bool {
    let later = a.queued_at.saturating_duration_since(b.queued_at);
    let earlier = b.queued_at.saturating_duration_since(a.queued_at);
    later + b.path < earlier + a.path
}

/// Puts `job` in `queue`, which is in the order, behind every build
/// due no later than it.
pub(in crate::hub) fn enqueue(queue: &mut VecDeque<Job>, job: Job) {
    let at = queue.partition_point(|q| !before(&job, q));
    queue.insert(at, job);
}
