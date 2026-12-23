//! Settling a worker-session loss of a dispatched build.
//!
//! A session's end is no evidence about the build. A run of it that
//! started (Started, or Resumed) and is known to have ended without an
//! outcome is: its worker is back without the build, or stages it
//! afresh. The dispatch after the loss settles that, and the worker
//! taking the build back by key and resuming it costs nothing. All else
//! is a loss in transport: the session died before a run started, while
//! a run was resumed or its result delivered, or the run's worker is not
//! back, or another worker holds the build. Each session's end counts
//! once.

use super::metrics::Metrics;
use super::state::{HubState, Job};
use super::{MAX_JOB_ATTEMPTS, MAX_TRANSPORT_LOSSES};
use crate::proto::{DECLINE_EXIT_CODE, attach_event, worker_message};

/// How far the build's run is known to have got, across dispatches.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(super) enum Run {
    #[default]
    Unstarted,
    Started,
    Finished,
}

/// What one dispatch established about the build's run.
#[derive(Default)]
pub(super) struct Dispatch {
    /// The assignment went out to the worker.
    pub(super) sent: bool,
    /// The worker asked for the build's inputs: it staged it afresh.
    pub(super) staged: bool,
    /// How far a run the worker said it holds got: it started (Started)
    /// or the worker holds one (Resumed); it finished (as Resumed said,
    /// or its successful result arrived).
    pub(super) reached: Run,
    /// The worker said it holds a run of the build already (Resumed).
    pub(super) resumed: bool,
}

impl Dispatch {
    /// What the worker's message `m` says of the build's run.
    pub(super) fn heard(&mut self, m: &worker_message::Msg) {
        match m {
            worker_message::Msg::Resumed(r) => {
                let run = if r.finished {
                    Run::Finished
                } else {
                    Run::Started
                };
                (self.reached, self.resumed) = (self.reached.max(run), true);
            }
            worker_message::Msg::Started(_) => self.reached = self.reached.max(Run::Started),
            worker_message::Msg::Need(_) => self.staged = true,
            _ => {}
        }
    }

    /// The run after this dispatch, `before` it: one staged afresh is a
    /// new run.
    fn run(&self, before: Run) -> Run {
        if self.staged || self.reached > Run::Unstarted {
            self.reached
        } else {
            before
        }
    }
}

/// The loss of a build with the session of the worker that ran it,
/// which the next dispatch settles.
pub(super) struct Loss {
    /// Name the worker registers with, the identity a reconnect keeps.
    worker: String,
    /// Id of the session that died.
    session: u64,
    /// How far the build's run got, by what the dispatches so far said.
    run: Run,
    /// The session's end was counted in transport as it happened.
    charged: bool,
}

impl Loss {
    /// Its worker is back: registered again, with the keys it holds.
    fn back(&self, state: &HubState) -> bool {
        let held = state.held.lock().unwrap();
        let workers = state.worker_caps.lock().unwrap();
        workers
            .iter()
            .any(|(id, c)| *id != self.session && c.name == self.worker && held.contains_key(id))
    }
}

/// Count one loss of `job`; past its cap the build is given up.
async fn charge(state: &HubState, mut job: Job, transport: bool) -> Option<Job> {
    match count(&mut job, transport) {
        Ok(()) => Some(job),
        Err(why) => {
            give_up(state, &job, why).await;
            None
        }
    }
}

/// Count the loss of a sent dispatch whose session died, or whose worker
/// said it no longer has the build (`gone`), on `worker`'s session (its
/// id and name), by what the dispatch said. The job comes back with the
/// loss pending, unless this loss was one too many.
pub(super) async fn lost(
    state: &HubState,
    mut job: Job,
    dispatch: &Dispatch,
    gone: bool,
    (session, worker): (u64, String),
) -> Option<Job> {
    let before = job.loss.as_ref().map_or(Run::Unstarted, |l| l.run);
    if dispatch.staged && before == Run::Started {
        // Taken back by key and staged afresh: the run before is gone.
        job = charge(state, job, false).await?;
    }
    let run = dispatch.run(before);
    // Its worker says it no longer has the started run: it ended.
    let ended = gone && run == Run::Started;
    // A run started here may go on, or ended without an outcome: the
    // next dispatch settles which.
    let pending = run == Run::Started && dispatch.reached == Run::Started && !dispatch.resumed;
    if !pending {
        job = charge(state, job, !ended).await?;
    }
    let charged = !pending;
    // One its worker no longer has is settled here: the next dispatch
    // starts it over.
    let run = if gone { Run::Unstarted } else { run };
    job.loss = Some(Loss {
        worker,
        session,
        run,
        charged,
    });
    Some(job)
}

/// Settle the loss pending on `job`, now taken for a session of the
/// worker `name`, by key if it holds the build.
pub(super) async fn settle(
    state: &HubState,
    mut job: Job,
    name: &str,
    by_key: bool,
) -> Option<Job> {
    let Some(loss) = job.loss.take() else {
        return Some(job);
    };
    if by_key && loss.worker == name {
        // What its own worker says of it settles the loss (lost).
        job.loss = Some(loss);
        return Some(job);
    }
    if loss.run != Run::Started {
        return Some(job);
    }
    // Taken fresh with its worker back, that worker is back without it.
    // Not back, or another worker holds it: the run may go on.
    if !by_key && loss.back(state) {
        charge(state, job, false).await
    } else if loss.charged {
        Some(job)
    } else {
        charge(state, job, true).await
    }
}

/// Count a lost dispatch of `job`, in `transport` or against the attempt
/// cap; past that count's cap, why the build is given up.
pub(super) fn count(job: &mut Job, transport: bool) -> Result<(), String> {
    let (n, cap, how) = if transport {
        (
            &mut job.transport_losses,
            MAX_TRANSPORT_LOSSES,
            "in transport",
        )
    } else {
        (&mut job.attempts, MAX_JOB_ATTEMPTS, "without a resume")
    };
    *n += 1;
    if *n <= cap {
        return Ok(());
    }
    Err(format!("build lost {n} times {how}"))
}

/// Give up a build lost too often, or one the hub cannot carry: neither
/// is the build's own outcome, so its clients' Nix builds it. One with
/// network is not declined, which would build it in the client host's
/// network: it fails with `why`.
pub(super) async fn give_up(state: &HubState, job: &Job, why: String) {
    if job.req.fixed_output {
        tracing::warn!(id = job.id, "build failed: {why}");
        Metrics::inc(&state.metrics.failed);
        job.replay.publish(attach_event::Event::Error(why)).await;
    } else {
        decline(state, job, &why).await;
    }
    state.finish(job).await;
}

/// Hand a build back to its clients' Nix for `why`, as one no worker
/// serves is: a lost run, or the hub's own failure, is no outcome of the
/// build. Their output transfers are dropped first.
async fn decline(state: &HubState, job: &Job, why: &str) {
    tracing::warn!(id = job.id, "build declined: {why}");
    Metrics::inc(&state.metrics.declined);
    for path in job.req.outputs.values() {
        let restart = attach_event::Event::OutputRestart(path.clone());
        job.replay.publish(restart).await;
    }
    let why = format!("tribuchet: {why}; declining it\n");
    let log = attach_event::Event::Log(why.into_bytes());
    job.replay.publish(log).await;
    let exit = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    job.replay.publish(exit).await;
}
