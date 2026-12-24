//! The path info query against a nix-daemon that closes connections.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use harmonia_store_remote::{ConnectionPool, PoolConfig};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{UnixListener, UnixStream};
use tokio::time::timeout;

use super::{query_path_info_chunk, query_path_infos};
use crate::errors::chain;

const STDERR_LAST: u64 = 0x616c_7473;
const STDERR_ERROR: u64 = 0x6378_7470;
const PATH: &str = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-x";
const REFUSAL: &str = "the daemon's own refusal";
const BOUND: Duration = Duration::from_mins(1);

/// What a fake nix-daemon does on one connection, after the handshake.
#[derive(Clone, Copy)]
enum Daemon {
    /// Closes it, as when the daemon's process for it has ended.
    Closes,
    /// Answers one query that the path is not valid, then closes it.
    Lacks,
    /// Answers one query with an error of its own.
    Refuses,
    /// Answers one query with the path's info, then closes it.
    Has,
}

async fn write_string(conn: &mut UnixStream, s: &[u8]) -> io::Result<()> {
    conn.write_all(&(s.len() as u64).to_le_bytes()).await?;
    conn.write_all(s).await?;
    let pad = s.len().next_multiple_of(8) - s.len();
    conn.write_all(&[0u8; 8][..pad]).await
}

/// One connection of a daemon speaking protocol 1.37.
async fn serve(conn: &mut UnixStream, daemon: Daemon) -> io::Result<()> {
    let mut b = [0u8; 8];
    // The handshake: magic numbers, versions, the client's two flags,
    // then the daemon's version, that it trusts the client, and the end
    // of its messages.
    conn.read_exact(&mut b).await?;
    conn.write_all(&0x6478_696f_u64.to_le_bytes()).await?;
    conn.write_all(&0x0125_u64.to_le_bytes()).await?;
    for _ in 0..3 {
        conn.read_exact(&mut b).await?;
    }
    write_string(conn, b"2.30.0").await?;
    conn.write_all(&1u64.to_le_bytes()).await?;
    conn.write_all(&STDERR_LAST.to_le_bytes()).await?;
    if matches!(daemon, Daemon::Closes) {
        return Ok(());
    }
    // The operation, then the path: a length and padded bytes.
    conn.read_exact(&mut b).await?;
    conn.read_exact(&mut b).await?;
    let padded = u64::from_le_bytes(b).div_ceil(8) * 8;
    let mut path = vec![0; usize::try_from(padded).unwrap()];
    conn.read_exact(&mut path).await?;
    if matches!(daemon, Daemon::Lacks) {
        conn.write_all(&STDERR_LAST.to_le_bytes()).await?;
        return conn.write_all(&0u64.to_le_bytes()).await;
    }
    if matches!(daemon, Daemon::Has) {
        // A valid path: no deriver, its hash, no references, a time,
        // a size, not ultimate, no signatures, no content address.
        conn.write_all(&STDERR_LAST.to_le_bytes()).await?;
        conn.write_all(&1u64.to_le_bytes()).await?;
        write_string(conn, b"").await?;
        write_string(conn, &[b'0'; 64]).await?;
        for n in [0u64, 1, 0, 0, 0] {
            conn.write_all(&n.to_le_bytes()).await?;
        }
        return write_string(conn, b"").await;
    }
    // An error as Nix's daemon sends it: type, level, name, message, no
    // position, no traces.
    conn.write_all(&STDERR_ERROR.to_le_bytes()).await?;
    write_string(conn, b"Error").await?;
    conn.write_all(&0u64.to_le_bytes()).await?;
    write_string(conn, b"Error").await?;
    write_string(conn, REFUSAL.as_bytes()).await?;
    conn.write_all(&[0u8; 16]).await
}

/// A pool of at most `max_size` connections to a fake daemon in `dir`
/// that serves its `n`th connection, from 0, as `script(n)`, and how
/// many connections that daemon has taken.
fn daemon(
    dir: &Path,
    max_size: usize,
    script: fn(usize) -> Daemon,
) -> (ConnectionPool, Arc<AtomicUsize>) {
    let socket = dir.join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let taken = Arc::new(AtomicUsize::new(0));
    let counted = taken.clone();
    tokio::spawn(async move {
        loop {
            let (mut conn, _) = listener.accept().await.unwrap();
            let n = counted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move { drop(serve(&mut conn, script(n)).await) });
        }
    });
    let config = PoolConfig {
        max_size,
        ..PoolConfig::default()
    };
    (ConnectionPool::new(socket, config), taken)
}

/// How the query for PATH fails. The bound only ends a form of the
/// query that would not end by itself.
async fn failure(pool: &ConnectionPool) -> String {
    let paths = [PATH.to_owned()];
    let asked = timeout(BOUND, query_path_infos(pool, &paths)).await;
    let asked = asked.expect("the query did not end");
    chain(&asked.err().expect("no fake daemon has the path"))
}

/// The daemon closed the connection the pool kept from a build's
/// earlier query, and answers on a new one: the next query has that
/// answer, not the closed connection's error.
#[tokio::test]
async fn a_query_is_asked_again_when_its_kept_connection_was_closed() {
    let dir = tempfile::tempdir().unwrap();
    let (pool, taken) = daemon(dir.path(), 1, |_| Daemon::Lacks);
    assert!(failure(&pool).await.contains("is not a valid path"));
    let second = failure(&pool).await;
    assert!(second.contains("is not a valid path"), "{second}");
    assert_eq!(taken.load(Ordering::SeqCst), 2);
}

/// Every connection the pool kept may be closed: the query goes
/// through each of them to a new one.
#[tokio::test]
async fn a_query_goes_through_every_kept_connection() {
    let dir = tempfile::tempdir().unwrap();
    let script = |n: usize| if n < 2 { Daemon::Closes } else { Daemon::Lacks };
    let (pool, taken) = daemon(dir.path(), 2, script);
    let kept = (pool.acquire().await.unwrap(), pool.acquire().await.unwrap());
    drop(kept);
    let failed = failure(&pool).await;
    assert!(failed.contains("is not a valid path"), "{failed}");
    assert_eq!(taken.load(Ordering::SeqCst), 3);
}

/// A daemon that closes new connections too fails the query, on the
/// first connection opened after the first failure.
#[tokio::test]
async fn a_query_fails_when_a_new_connection_is_closed_too() {
    let dir = tempfile::tempdir().unwrap();
    let (pool, taken) = daemon(dir.path(), 2, |_| Daemon::Closes);
    let failed = failure(&pool).await;
    assert!(failed.contains("querying path info for"), "{failed}");
    assert_eq!(taken.load(Ordering::SeqCst), 2);
}

/// The repeats are counted for a call, not for each of its paths. The
/// daemon answers one query a connection: the second path fails on the
/// first connection and is asked again on a second, which uses the
/// count up; the third path fails there and is not asked again.
#[tokio::test]
async fn a_calls_repeats_are_counted_once_for_all_its_paths() {
    let dir = tempfile::tempdir().unwrap();
    let (pool, taken) = daemon(dir.path(), 1, |_| Daemon::Has);
    let paths = ["a", "b", "c"].map(|c| format!("/nix/store/{}-x", c.repeat(32)));
    let asked = timeout(BOUND, query_path_info_chunk(&pool, &paths)).await;
    let asked = asked.expect("the query did not end");
    let failed = chain(&asked.err().expect("the third path fails"));
    assert!(failed.contains(&format!("for {}", paths[2])), "{failed}");
    assert_eq!(taken.load(Ordering::SeqCst), 2);
}

/// What the daemon answers is final, an error of its own too.
#[tokio::test]
async fn a_query_the_daemon_refuses_is_not_asked_again() {
    let dir = tempfile::tempdir().unwrap();
    let (pool, taken) = daemon(dir.path(), 1, |_| Daemon::Refuses);
    let failed = failure(&pool).await;
    assert!(failed.contains(REFUSAL), "{failed}");
    assert_eq!(taken.load(Ordering::SeqCst), 1);
}
