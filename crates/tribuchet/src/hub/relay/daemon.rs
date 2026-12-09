//! A build's wait for the hub's own nix-daemon. run(c, r) counts the
//! failures in a row of class c on request r that end the wait's
//! attempts: a failure of another class, or at another request, starts
//! it again, and so does a failure waited on, a drop the journal does
//! not explain among them. Once run(c, r) reaches θ(c), each client
//! whose Nix builds it is declined and the others fail, naming the cause
//! (the hub's error, hub.rs `give_up`); otherwise it waits, its clients
//! told once, for every failure waiting can clear. θ is 1 for a refusal
//! of the request, a handshake the hub cannot speak, and a new connection the
//! daemon closes before the handshake as its journal says it refuses the
//! hub's user; 2 for a message it cannot read, which a connection left
//! mid-answer gives once (harmonia discards a connection whose operation
//! failed, so the next attempt is on another); 3 for a request the
//! daemon drops as its journal says a worker crashed (evidence.rs); and
//! none for anything else: a shortage, an interruption, an I/O error, a
//! refused handshake, a frame out of place, an error the hub does not
//! know, a drop or close with no such evidence, and no answer or
//! progress in ANSWER, an overloaded or silent daemon's included. Each
//! wait counts its own run and its own crash lines; a build has one per
//! chunk of its query (staging.rs, up to 8). So a request that crashes
//! the daemon's worker every time crashes it 3 times per chunk that asks
//! for it, and one crash line can count in several waits at once. θ 3
//! for crashes: the journal is read by time, so one crash of another
//! client's worker can read as the hub's; three in a row of the same
//! request make that rare. A wait ends too, failing the build, once the
//! build has had no attach client for CANCEL_GRACE, the rule run_job
//! applies to a dispatched build (relay.rs), which cannot run while the
//! build waits here.

mod evidence;

use std::collections::HashSet;
use std::io::ErrorKind;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use harmonia_store_remote::{
    ConnectionPool, DaemonError, DaemonErrorKind, DaemonResult, PooledConnectionGuard,
};
use tokio::time::{Instant, interval, sleep, timeout};

pub(in crate::hub) use evidence::Evidence;

use super::CANCEL_GRACE;
use crate::errors::{Result, err_msg};
use crate::hub::state::{HubState, Job, Wait};
use crate::worker::unix_now;

/// Backoff between attempts: the first retry comes a second after the
/// failure, about as long as a nix-daemon takes to come back from a
/// restart; the delay doubles up to 30 s, so that a daemon down for long
/// is asked twice a minute and one back is found within 30 s. Not
/// measured: the values of the fork this follows.
const RETRY_FIRST: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(30);
/// How long the daemon may take to answer an operation, or to accept a
/// connection and answer its handshake (the pool's connect timeout,
/// HubState::new): past it the attempt is given up, told, and retried.
/// The wait for a free connection has no bound: past ANSWER the clients
/// are told, and the build keeps its place in the pool's queue.
pub(in crate::hub) const ANSWER: Duration = Duration::from_mins(1);
/// How often a wait checks for its clients: as often as run_job does.
const ABANDON_CHECK: Duration = Duration::from_secs(2);
/// The handshake, the request every attempt makes on a new connection.
const CONNECT: &str = "the handshake";

/// What a failed operation on the daemon means for the build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::hub) enum Failure {
    /// The daemon refused the request: a fact about it, not an outage.
    Refused,
    /// Anything else.
    Retried,
    /// The daemon closed the connection mid-request (end of file, a
    /// reset or a broken pipe), as its worker for the connection does
    /// when it crashes. Counted as such only with its journal's word
    /// that a worker crashed.
    Dropped,
    /// The daemon closed a new connection before answering the
    /// handshake at all, as Nix's daemon does to a user it does not
    /// allow (daemon.cc:234-235), and when it cannot fork a worker or
    /// its worker cannot open the store (daemon.cc:380-401). Counted as
    /// such only with its journal's refusal of the hub's user.
    Closed,
    /// The daemon answered the handshake as no nix-daemon the hub can
    /// speak to: another magic number, or a protocol version older than
    /// the hub speaks.
    Unspoken,
    /// The daemon sent a message, or a value in one, that the hub
    /// cannot read (harmonia: InvalidData, whatever its words).
    Unknown,
}

/// Phrases of the daemon's refusals of a request, from Nix 7587788, the
/// hub's. It sends what an operation throws as STDERR_ERROR named
/// "Error" (daemon.cc:1236-1244, serialise.cc:565-568), so only the
/// message tells them apart, as for Nix's own client
/// (worker-protocol-connection.cc:259). HintFmt wraps a message's
/// arguments in colour codes; no phrase straddles one.
const REFUSALS: &[&str] = &[
    // InvalidPath, "path '%s' is not valid": local-store.cc:858, :1690,
    // store-api.cc:645, :665. BadStorePathName, "name '%s' is not
    // valid": path.cc:22-31.
    "is not valid",
    // BadStorePath: store-dir-config.cc:26-37, store-api.cc:141, :177.
    "is not in the Nix store",
];

/// What the failure `e` of an operation means for the build. Every
/// answer but a refusal is retried alike, so one condition is never
/// two classes: an I/O error on the daemon's disk is retried whether
/// SQLite reports it (SQLITE_IOERR as "disk I/O error", sqlite.cc:30-36)
/// or a system call does (EIO as "Input/output error", SystemError,
/// error.hh:354).
pub(in crate::hub) fn classify(e: &DaemonError) -> Failure {
    match e.kind() {
        DaemonErrorKind::IO(io)
            if matches!(
                io.kind(),
                ErrorKind::UnexpectedEof
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::BrokenPipe
            ) =>
        {
            // Harmonia names the step of the handshake that failed: the
            // first two are the hub's greeting and the daemon's first
            // answer (harmonia-store-remote client.rs, handshake).
            if matches!(e.fields().first(), Some(&("clientMagic" | "serverMagic"))) {
                Failure::Closed
            } else {
                Failure::Dropped
            }
        }
        DaemonErrorKind::WrongMagic(_) | DaemonErrorKind::UnsupportedVersion(_) => {
            Failure::Unspoken
        }
        // What harmonia's decoder cannot read: an enum's unknown value
        // (daemon_wire/logger.rs RawLogMessageType, num_enum), a string
        // not UTF-8, a length out of range (harmonia-protocol de/).
        DaemonErrorKind::IO(io) if io.kind() == ErrorKind::InvalidData => Failure::Unknown,
        DaemonErrorKind::Remote(r)
            if REFUSALS
                .iter()
                .any(|p| String::from_utf8_lossy(&r.msg).contains(p)) =>
        {
            Failure::Refused
        }
        _ => Failure::Retried,
    }
}

pub(in crate::hub) struct DaemonWait<'a> {
    job: &'a Job,
    state: &'a HubState,
    delay: Duration,
    failures: u32,
    /// run(c, r): the class and request of the failures in a row that
    /// end the attempts so far, and how many there are.
    run: Option<(Failure, String, u32)>,
    /// Since when the build has had no attach client, as seen by the
    /// checks of every wait so far.
    unheard: Mutex<Option<Instant>>,
    /// The journal's crash lines counted so far: an attempt reads the
    /// journal from the second it began, which can reach a crash an
    /// earlier attempt counted.
    crashes: HashSet<String>,
}

impl<'a> DaemonWait<'a> {
    pub(in crate::hub) fn new(job: &'a Job, state: &'a HubState) -> Self {
        Self {
            job,
            state,
            delay: RETRY_FIRST,
            failures: 0,
            run: None,
            unheard: Mutex::new(None),
            crashes: HashSet::new(),
        }
    }

    /// A connection, however long the wait for a free one takes, and
    /// when the attempt began: that wait is not the attempt's, so it began
    /// at most ANSWER, the connect's bound, before the connection came.
    pub(in crate::hub) async fn connect(
        &mut self,
        pool: &ConnectionPool,
    ) -> Result<(PooledConnectionGuard, Instant)> {
        loop {
            let began = Instant::now();
            let acquire = pool.acquire();
            tokio::pin!(acquire);
            let acquired = if let Ok(acquired) = self.heed(timeout(ANSWER, &mut acquire)).await? {
                acquired
            } else {
                let why = format!("no connection to it in {} s", ANSWER.as_secs());
                self.tell(&why).await;
                self.heed(acquire).await?
            };
            let began = Instant::now()
                .checked_sub(ANSWER)
                .map_or(began, |answer| began.max(answer));
            let (failure, why) = match acquired.map_err(|e| (classify(&e), e.to_string())) {
                Ok(conn) => return Ok((conn, began)),
                // No request has been made yet: what the daemon refuses
                // in the handshake is about itself.
                Err((Failure::Refused, why)) => (Failure::Retried, why),
                Err(failed) => failed,
            };
            let what = format!("connecting to the local nix-daemon: {why}");
            self.failed(failure, began, CONNECT, &what).await?;
        }
    }

    /// The outcome of `op`, an attempt bounded by ANSWER, its failure
    /// classed (or no answer: Retried), unless the build is abandoned
    /// meanwhile.
    pub(in crate::hub) async fn ask<T>(
        &self,
        op: impl Future<Output = DaemonResult<T>>,
    ) -> Result<Result<T, (Failure, String)>> {
        Ok(match self.heed(timeout(ANSWER, op)).await? {
            Ok(Ok(out)) => Ok(out),
            Ok(Err(e)) => Err((classify(&e), e.to_string())),
            Err(_) => Err((
                Failure::Retried,
                format!("no answer in {} s", ANSWER.as_secs()),
            )),
        })
    }

    /// The outcome of `op`, unless the build is abandoned first: it has
    /// had no attach client for CANCEL_GRACE, checked every ABANDON_CHECK
    /// as run_job does, the time counted across the wait's attempts and
    /// backoffs. Its error fails the build, which cancels it on a
    /// worker that has it (hub.rs supervise_job).
    async fn heed<T>(&self, op: impl Future<Output = T>) -> Result<T> {
        let abandoned = async {
            let mut check = interval(ABANDON_CHECK);
            loop {
                check.tick().await;
                let heard = self.job.replay.has_subscribers().await;
                let mut since = self.unheard.lock().unwrap_or_else(PoisonError::into_inner);
                if heard {
                    *since = None;
                } else if since.get_or_insert_with(Instant::now).elapsed() > CANCEL_GRACE {
                    return;
                }
            }
        };
        tokio::select! {
            out = op => Ok(out),
            () = abandoned => Err(err_msg("no attach client left; cancelling build")),
        }
    }

    /// The attempt that began at `began` failed at `request` with `what`,
    /// which `failure` classes: at θ the hub's error (Err), which declines
    /// each client whose Nix builds it and fails the others; else tell the
    /// clients, warn, and back off before the next attempt, unless the
    /// build is abandoned meanwhile.
    pub(in crate::hub) async fn failed(
        &mut self,
        failure: Failure,
        began: Instant,
        request: &str,
        what: &str,
    ) -> Result<()> {
        let (failure, shown) = self.shown(failure, began, request).await?;
        let run = match &mut self.run {
            Some((f, r, n)) if *f == failure && r == request => {
                *n += 1;
                *n
            }
            run => {
                *run = Some((failure, request.to_owned(), 1));
                1
            }
        };
        if let Some(why) = verdict(failure, run, request, what, &shown) {
            return Err(err_msg(why));
        }
        self.failures += 1;
        self.tell(what).await;
        tracing::warn!(
            id = self.job.id,
            failures = self.failures,
            retry_in_s = self.delay.as_secs(),
            "{what}; retrying"
        );
        self.heed(sleep(self.delay)).await?;
        self.delay = (self.delay * 2).min(RETRY_MAX);
        Ok(())
    }

    /// `failure` as its evidence classes it: a close is one only with the
    /// journal's refusal of the hub's user, a drop only with a crash it
    /// tells of that no earlier attempt counted, each with that line;
    /// without it, either is waited on. The journal is read from the
    /// second the attempt began.
    async fn shown(
        &mut self,
        failure: Failure,
        began: Instant,
        request: &str,
    ) -> Result<(Failure, String)> {
        let since = unix_now().saturating_sub(began.elapsed().as_secs());
        let evidence = &self.state.daemon_evidence;
        let shown = match failure {
            Failure::Closed => self.heed(evidence.refused(&hub_user(), since)).await?,
            Failure::Dropped => self.heed(evidence.crashed(since, &self.crashes)).await?,
            _ => return Ok((failure, String::new())),
        };
        Ok(match shown {
            Ok(line) => {
                if failure == Failure::Dropped {
                    self.crashes.insert(line.clone());
                }
                (failure, line)
            }
            Err(why) => {
                tracing::warn!(id = self.job.id, request, "{why}: waiting");
                (Failure::Retried, String::new())
            }
        })
    }

    async fn tell(&self, why: &str) {
        let note = format!("tribuchet: waiting for the hub's nix-daemon: {why}\n");
        self.job.replay.tell_waiting(Wait::Daemon, note).await;
    }
}

/// The hub's own user, as Nix's daemon names a peer: by its effective
/// uid's name, or the uid when it has none (authPeer, daemon.cc:218-221
/// at Nix 7587788).
pub(in crate::hub) fn hub_user() -> String {
    let uid = nix::unistd::geteuid();
    nix::unistd::User::from_uid(uid)
        .ok()
        .flatten()
        .map_or_else(|| uid.to_string(), |u| u.name)
}

/// What a build whose run of `n` failures of `failure` at `request`
/// reached θ fails with: `what` the last attempt saw, and `shown`, its
/// evidence. θ is the guard of each class's arm, 1 where there is none;
/// below θ, and for a class waited on however many, None.
fn verdict(failure: Failure, n: u32, request: &str, what: &str, shown: &str) -> Option<String> {
    Some(match failure {
        Failure::Refused => what.to_owned(),
        Failure::Unspoken => format!(
            "{what}: the hub cannot speak to this nix-daemon, and waiting does not change that"
        ),
        Failure::Unknown if n >= 2 => format!(
            "{what}: the hub's nix-daemon sent a message the hub does not know, again on \
             another connection, and waiting does not change that"
        ),
        Failure::Closed => format!(
            "{what}: the hub's nix-daemon closed the connection before answering the \
             handshake: it does not let the hub's user {} connect, as its journal says \
             ({shown}); allowed-users and trusted-users decide",
            hub_user()
        ),
        Failure::Dropped if n >= 3 => format!(
            "{what}: the hub's nix-daemon dropped {request} {n} times in a row, each time as its \
             journal tells of a worker that crashed (the last: {shown}): the request crashes \
             its worker every time; its journal (journalctl -u nix-daemon) says why"
        ),
        Failure::Unknown | Failure::Dropped | Failure::Retried => return None,
    })
}

#[cfg(test)]
pub(in crate::hub) mod fake;
#[cfg(test)]
mod tests;
