//! A build's path info query against a nix-daemon that closes
//! connections, fails, or keeps them all busy (relay/daemon.rs).

use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::time::timeout;

use super::{Info, query_path_infos};
use crate::errors::{Result, chain};
use crate::hub::relay::DAEMON_ANSWER;
use crate::hub::relay::daemon::fake::{Daemon, hub_scripted, hub_with, job, told};

const PATH: &str = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-x";
/// Long enough for a run of failed attempts, backoffs and all.
const TEN: Duration = Duration::from_mins(10);

/// The daemon closed the connection the pool kept from a build's
/// earlier query, and answers on a new one: the next query has that
/// answer, not the closed connection's error.
#[tokio::test(start_paused = true)]
async fn a_query_is_asked_again_when_its_kept_connection_was_closed() {
    let dir = tempfile::tempdir().unwrap();
    let (state, taken) = hub_scripted(dir.path(), |_| Daemon::LacksOnce, 1);
    let paths = [PATH.to_owned()];
    for _ in 0..2 {
        let asked = timeout(TEN, query_path_infos(&state, &job(0), &paths)).await;
        let failed = error(asked.expect("no answer"));
        assert!(failed.contains("is not a valid path"), "{failed}");
    }
    assert_eq!(taken.load(Ordering::SeqCst), 2);
}

/// Every connection the pool kept may be closed: the query goes
/// through each of them to a new one.
#[tokio::test(start_paused = true)]
async fn a_query_goes_through_every_kept_connection() {
    let dir = tempfile::tempdir().unwrap();
    let script = |n| if n < 2 { Daemon::Drops } else { Daemon::Lacks };
    let (state, taken) = hub_scripted(dir.path(), script, 2);
    let kept = (
        state.daemon_pool.acquire().await.unwrap(),
        state.daemon_pool.acquire().await.unwrap(),
    );
    drop(kept);
    let asked = timeout(TEN, query_path_infos(&state, &job(0), &[PATH.to_owned()])).await;
    let failed = error(asked.expect("no answer"));
    assert!(failed.contains("is not a valid path"), "{failed}");
    assert_eq!(taken.load(Ordering::SeqCst), 3);
}

/// What the query of a build comes to on a daemon that behaves as
/// `daemon` on every connection: its error within ten minutes, if any,
/// the connections taken, and the notes and error its client got.
async fn comes_to(daemon: Daemon) -> (Option<String>, usize, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let (state, taken) = hub_scripted(dir.path(), move |_| daemon, 2);
    let j = job(0);
    let mut client = j.replay.subscribe().await;
    let asked = timeout(TEN, query_path_infos(&state, &j, &[PATH.to_owned()])).await;
    let (notes, _) = told(&mut client).await;
    (asked.ok().map(error), taken.load(Ordering::SeqCst), notes)
}

/// The error a query that ended failed with: no fake daemon has a path.
fn error(asked: Result<Vec<Info>>) -> String {
    chain(&asked.err().expect("the query had the path's info"))
}

/// A daemon that closes new connections too, and one that fails with
/// an error of its own, are waited on, the client told once; a refusal
/// of the path fails the build at once, its client told nothing.
#[tokio::test(start_paused = true)]
async fn a_query_waits_unless_the_daemon_refuses_it() {
    let (error, taken, notes) = comes_to(Daemon::Drops).await;
    assert_eq!((error, notes.len()), (None, 1), "{notes:?}");
    assert!(taken > 3, "{taken} attempts in ten minutes");
    let (error, _, notes) = comes_to(Daemon::Says("the daemon's own failure")).await;
    assert_eq!((error, notes.len()), (None, 1), "{notes:?}");
    let refusal = Daemon::Says("path '\x1b[35;1m/nix/store/x\x1b[0m' is not valid");
    let (error, taken, notes) = comes_to(refusal).await;
    let error = error.expect("a refusal waited");
    assert!(error.contains("is not valid"), "{error}");
    assert_eq!((taken, notes.len()), (1, 0), "{notes:?}");
}

/// A build backing off holds no connection to the daemon, so the other
/// builds' operations need not wait for its next attempt.
#[tokio::test(start_paused = true)]
async fn a_build_backing_off_holds_no_daemon_connection() {
    let dir = tempfile::tempdir().unwrap();
    let state = hub_with(dir.path(), Daemon::Drops, 1);
    let j = job(0);
    let mut client = j.replay.subscribe().await;
    let paths = [PATH.to_owned()];
    let query = query_path_infos(&state, &j, &paths);
    let watch = async {
        // The client is told of the first failure as its 1 s backoff
        // begins; this looks within 10 ms of that.
        while told(&mut client).await.0.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        state.daemon_pool.stats().await.1
    };
    tokio::select! {
        r = query => panic!("the query ended: {:?}", r.map(|_| ())),
        active = watch => assert_eq!(active, 0, "the connection is held through the backoff"),
    }
}

/// Waiting for a free connection, all of them busy, has no end of its
/// own: past DAEMON_ANSWER the clients are told, once, and the attempt
/// is neither given up nor retried, which would put the build at the
/// back of the pool's queue.
#[tokio::test]
async fn a_wait_for_a_free_daemon_connection_is_told() {
    let dir = tempfile::tempdir().unwrap();
    let state = hub_with(dir.path(), Daemon::Silent, 1);
    // In real time: paused, the clock would jump to the handshake's
    // timeout, the only timer, at its first message.
    let _busy = state.daemon_pool.acquire().await.unwrap();
    tokio::time::pause();
    let j = job(0);
    let mut client = j.replay.subscribe().await;
    let paths = [PATH.to_owned()];
    let asked = timeout(
        3 * DAEMON_ANSWER + Duration::from_secs(1),
        query_path_infos(&state, &j, &paths),
    );
    assert!(asked.await.is_err(), "the wait for a connection ended");
    let (notes, error) = told(&mut client).await;
    assert_eq!((notes.len(), error), (1, None), "{notes:?}");
    assert!(
        notes[0].contains("no connection to it in 60 s"),
        "{notes:?}"
    );
}

/// A daemon that never answers a query, and one that refuses the
/// handshake, are waited on too, the client told once why.
#[tokio::test(start_paused = true)]
async fn a_silent_daemon_and_a_refused_handshake_are_waited_on() {
    let rows = [
        (Daemon::Silent, "no answer in 60 s"),
        (Daemon::RefusesHandshake, "is not in the Nix store"),
    ];
    for (daemon, why) in rows {
        let (error, _, notes) = comes_to(daemon).await;
        assert_eq!((error, notes.len()), (None, 1), "{notes:?}");
        assert!(notes[0].contains(why), "{notes:?}");
    }
}

/// A build whose clients all left while it waits on the daemon fails
/// within CANCEL_GRACE and a check, as run_job cancels a dispatched one,
/// instead of holding its worker for the outage.
#[tokio::test(start_paused = true)]
async fn a_wait_ends_once_its_clients_left() {
    let dir = tempfile::tempdir().unwrap();
    let state = hub_with(dir.path(), Daemon::Drops, 1);
    let j = job(0);
    let mut client = j.replay.subscribe().await;
    let paths = [PATH.to_owned()];
    let query = query_path_infos(&state, &j, &paths);
    tokio::pin!(query);
    tokio::select! {
        r = &mut query => panic!("the query ended: {:?}", r.map(|_| ())),
        () = async {
            while told(&mut client).await.0.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        } => {}
    }
    drop(client);
    let ended = timeout(Duration::from_secs(20), query).await;
    let failed = error(ended.expect("the wait outlived its clients"));
    assert!(failed.contains("no attach client left"), "{failed}");
}
