//! What a build's wait for the hub's own nix-daemon comes to: which class
//! each failure on the wire is, against fake daemons that speak Nix's
//! protocol 1.37 (texts as Nix 7587788 sends them, colour codes and
//! all); and what a run of failed attempts comes to.
//! staging/daemon_tests.rs shows a build's query keeps to both.

use harmonia_store_path::StoreDir;
use harmonia_store_remote::{DaemonStore as _, PoolConfig};
use tokio::time::Instant;

use super::fake::{Daemon, hub_with, job};
use super::*;
use crate::proto::{AttachEvent, attach_event};
use Failure::{Closed, Dropped, Refused, Retried, Unknown, Unspoken};

/// The class of the first failure a daemon behaving as `daemon` gives:
/// in the handshake, or at a query; None if the query is answered.
async fn first_failure(daemon: Daemon) -> Option<(&'static str, Failure)> {
    let dir = tempfile::tempdir().unwrap();
    let state = hub_with(dir.path(), daemon, 1);
    let mut conn = match state.daemon_pool.acquire().await {
        Ok(conn) => conn,
        Err(e) => return Some(("handshake", classify(&e))),
    };
    let path = StoreDir::default().parse("/nix/store/00000000000000000000000000000000-x");
    let path = path.unwrap();
    let answer = conn.execute(|c| c.query_path_info(&path)).await;
    answer.err().map(|e| ("query", classify(&e)))
}

/// Every answer but a refusal is retried alike, whatever its words; a
/// close is one only in the handshake's first two steps; a daemon down is
/// waited on.
#[tokio::test]
async fn each_failure_on_the_wire_has_its_class() {
    let refusal = |m| (Daemon::Says(m), Some(("query", Refused)));
    let retried = |m| (Daemon::Says(m), Some(("query", Retried)));
    let rows = [
        (Daemon::Lacks, None),
        refusal("path '\x1b[35;1m/nix/store/x\x1b[0m' is not valid"),
        refusal("path '\x1b[35;1m/tmp/x\x1b[0m' is not in the Nix store"),
        (Daemon::RefusesHandshake, Some(("handshake", Refused))),
        (Daemon::Foreign, Some(("handshake", Unspoken))),
        (Daemon::Old, Some(("handshake", Unspoken))),
        (Daemon::Closes, Some(("handshake", Closed))),
        (Daemon::DropsInHandshake, Some(("handshake", Dropped))),
        (Daemon::Drops, Some(("query", Dropped))),
        (Daemon::Unknown, Some(("query", Unknown))),
        (Daemon::Unreadable, Some(("handshake", Unknown))),
        (Daemon::Garbles, Some(("query", Retried))),
        retried(ENOSPC),
        retried(EMFILE),
        retried(SQLITE_FULL),
        retried(SQLITE_IOERR),
        retried(EIO),
        retried("Nix daemon out of memory"),
        retried("interrupted by the user"),
        retried("some failure of its own"),
    ];
    for (n, (daemon, class)) in rows.into_iter().enumerate() {
        assert_eq!(first_failure(daemon).await, class, "row {n}");
    }
    // No daemon listening, as while it restarts: waited on.
    let dir = tempfile::tempdir().unwrap();
    let pool = ConnectionPool::new(dir.path().join("no-daemon.sock"), PoolConfig::default());
    let down = pool.acquire().await;
    assert_eq!(down.err().map(|e| classify(&e)), Some(Retried));
}

const WHAT: &str = "what the attempt saw";

/// The request every attempt but a connect's is made for.
const P: &str = "p";

/// The attempt at which a run fails and what its error says; None if
/// it waits.
type Verdict = Option<(usize, &'static str)>;

/// A wait fails at the attempt that brings run(c, r) to θ(c), saying why:
/// θ is 1 for a refusal and an unspeakable handshake, 2 for an unknown
/// message; else it waits, its clients told once. A run is one class on
/// one request in a row.
#[tokio::test(start_paused = true)]
async fn a_run_of_failures_comes_to_its_verdict() {
    let n_of = |class, request: &'static str, k| vec![(class, request); k];
    let rows: Vec<(Vec<(Failure, &str)>, Verdict)> = vec![
        (n_of(Refused, P, 1), Some((1, WHAT))),
        (n_of(Unspoken, CONNECT, 1), Some((1, "cannot speak"))),
        (n_of(Unknown, P, 2), Some((2, "does not know"))),
        ([n_of(Unknown, P, 1), n_of(Retried, P, 1)].concat(), None),
        ([n_of(Unknown, P, 1), n_of(Unknown, "q", 1)].concat(), None),
        (n_of(Retried, P, 13), None),
        (n_of(Closed, CONNECT, 4), None),
        (n_of(Dropped, P, 4), None),
    ];
    for (n, (attempts, verdict)) in rows.into_iter().enumerate() {
        let j = job(n);
        let mut client = j.replay.subscribe().await;
        let mut wait = DaemonWait::new(&j);
        let mut failed = None;
        for (a, (failure, request)) in attempts.into_iter().enumerate() {
            if let Err(e) = wait.failed(failure, request, WHAT).await {
                failed = Some((a + 1, e.to_string()));
                break;
            }
        }
        tokio::task::yield_now().await;
        let mut told = 0;
        while let Ok(Ok(AttachEvent { event: Some(e) })) = client.try_recv() {
            if let attach_event::Event::Log(l) = e {
                told += usize::from(String::from_utf8_lossy(&l).contains("the hub's nix-daemon"));
            }
        }
        match (verdict, failed) {
            (Some((at, says)), Some((a, e))) => {
                assert!(a == at && e.contains(says), "row {n}: failed at {a}: {e}");
                assert_eq!(told, usize::from(at > 1), "row {n}");
            }
            (None, None) => assert_eq!(told, 1, "row {n}"),
            (_, failed) => panic!("row {n}: {failed:?}"),
        }
    }
}

/// The backoff doubles from 1 s up to 30 s.
#[tokio::test(start_paused = true)]
async fn the_backoff_doubles_to_30_s() {
    let j = job(0);
    let _client = j.replay.subscribe().await;
    let mut wait = DaemonWait::new(&j);
    for delay in [1, 2, 4, 8, 16, 30, 30] {
        let t = Instant::now();
        wait.failed(Retried, "p", WHAT).await.unwrap();
        assert_eq!(t.elapsed(), Duration::from_secs(delay));
    }
}

/// A wait is told once per dispatch: told again once the build is
/// dispatched anew.
#[tokio::test]
async fn a_build_is_told_of_its_wait_once_per_dispatch() {
    let j = job(0);
    let mut client = j.replay.subscribe().await;
    for _ in 0..2 {
        j.replay.tell_waiting(Wait::Daemon, "note\n".into()).await;
    }
    j.replay
        .publish(attach_event::Event::Dispatched("w".into()))
        .await;
    j.replay.tell_waiting(Wait::Daemon, "note\n".into()).await;
    tokio::task::yield_now().await;
    let mut kinds = Vec::new();
    while let Ok(Ok(AttachEvent { event: Some(e) })) = client.try_recv() {
        kinds.push(match e {
            attach_event::Event::Log(_) => "note",
            attach_event::Event::Dispatched(_) => "dispatched",
            _ => "other",
        });
    }
    assert_eq!(kinds, ["note", "dispatched", "note"]);
}

/// SystemError of ENOSPC (error.hh:354).
const ENOSPC: &str = "writing to file: \x1b[35;1mNo space left on device\x1b[0m";
/// SystemError of EMFILE.
const EMFILE: &str =
    "opening file '\x1b[35;1m/nix/store/x\x1b[0m': \x1b[35;1mToo many open files\x1b[0m";
/// SQLiteError of SQLITE_FULL (sqlite.cc:31).
const SQLITE_FULL: &str = "executing SQLite statement '\x1b[35;1minsert into ValidPaths\x1b[0m': \
     \x1b[35;1m\x1b[0m\x1b[35;1mdatabase or disk is full\x1b[0m, \x1b[35;1mdatabase or disk is \
     full\x1b[0m (in '\x1b[35;1m/nix/var/nix/db/db.sqlite\x1b[0m')";
/// SQLiteError of SQLITE_IOERR_WRITE.
const SQLITE_IOERR: &str = "committing transaction: \x1b[35;1m\x1b[0m\x1b[35;1mdisk I/O \
     error\x1b[0m, \x1b[35;1mdisk I/O error\x1b[0m (in '\x1b[35;1m/nix/var/nix/db/db.sqlite\x1b[0m')";
/// SystemError of EIO: the same condition as SQLITE_IOERR, reported by
/// a system call instead of SQLite.
const EIO: &str = "reading file '\x1b[35;1m/nix/var/nix/db/db.sqlite\x1b[0m': \x1b[35;1mInput/output error\x1b[0m";
