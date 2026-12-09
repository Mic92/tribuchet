//! The hub's build record: a SQLite file with a row for every build
//! result that carries usage, appended to and never changed. What the
//! hub learned of builds' cores and workers' speeds (placement::Used)
//! is its fold, taken as the hub starts. One writer thread commits
//! the rows; handing it one never waits. A batch whose commit fails
//! is dropped and counted; a crash loses the rows handed over and not
//! yet committed.

use std::fs::{self, File, TryLockError};
use std::io;
use std::iter;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OpenFlags};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::placement::{Used, name_of};
use crate::errors::{Result, err_msg};
use crate::proto::{BuildRequest, BuildUsage};

#[cfg(test)]
mod replay;
#[cfg(test)]
mod tests;

/// The record's one table, as `user_version` 2 names it. `id` gives
/// the rows their order: VACUUM keeps it, and may renumber a rowid.
const TABLE: &str = "CREATE TABLE result (id INTEGER PRIMARY KEY, at_ms INTEGER NOT NULL, \
    system TEXT NOT NULL, name TEXT NOT NULL, exit_code INTEGER NOT NULL, \
    wall_ms INTEGER NOT NULL, cpu_usec INTEGER NOT NULL, \
    peak_memory_bytes INTEGER NOT NULL, oom_killed INTEGER NOT NULL)";
/// What `user_version` 3 adds to it: the worker that ran the build and
/// whether its dispatch was quiet. A row of version 2 has neither.
const WORKERS: &str = "ALTER TABLE result ADD COLUMN worker TEXT; \
    ALTER TABLE result ADD COLUMN quiet INTEGER; PRAGMA user_version = 3;";
/// The table as `user_version` 3 names it: TABLE with WORKERS' columns.
const WIDE: &str = "CREATE TABLE result (id INTEGER PRIMARY KEY, at_ms INTEGER NOT NULL, \
    system TEXT NOT NULL, name TEXT NOT NULL, exit_code INTEGER NOT NULL, \
    wall_ms INTEGER NOT NULL, cpu_usec INTEGER NOT NULL, \
    peak_memory_bytes INTEGER NOT NULL, oom_killed INTEGER NOT NULL, worker TEXT, quiet INTEGER)";
const VERSION: i64 = 3;

/// How long the hub's stop waits for the writer's last commit.
const STOP: Duration = Duration::from_secs(5);

/// A build's result: the unix time the hub received it, in
/// milliseconds, its system and derivation name, and what it used;
/// the worker that ran it, and whether its dispatch was quiet.
struct Row {
    at_ms: i64,
    system: String,
    name: String,
    exit_code: i32,
    usage: BuildUsage,
    worker: String,
    quiet: bool,
}

impl Row {
    /// Its values, in the order of the table's columns after `id`.
    fn values(&self) -> (i64, &str, &str, i32, i64, i64, i64, bool, &str, bool) {
        let u = &self.usage;
        (
            self.at_ms,
            self.system.as_str(),
            self.name.as_str(),
            self.exit_code,
            int(u.wall_ms),
            int(u.cpu_usec),
            int(u.peak_memory_bytes),
            u.oom_killed,
            self.worker.as_str(),
            self.quiet,
        )
    }
}

/// Where rows go, and what tells that the writer ended.
type Writer = (mpsc::Sender<Row>, oneshot::Receiver<()>);

/// The record as the hub holds it. One never opened, or not this
/// hub's to write, records nothing.
#[derive(Default)]
pub(in crate::hub) struct Record {
    writer: Mutex<Option<Writer>>,
    /// Rows that were handed over and are not in the file.
    pub(in crate::hub) dropped: Arc<AtomicU64>,
    /// How far the fold has read: SQLite's steps, by the thousand. What
    /// the hub's start reads to tell a long fold from a stalled one
    /// (sd::extending_start).
    pub(in crate::hub) progress: Arc<AtomicU64>,
}

/// An unsigned count as SQLite's signed integer, saturating.
fn int(x: u64) -> i64 {
    i64::try_from(x).unwrap_or(i64::MAX)
}

/// The lock on writing the record at `path`, `path` and ".lock": None
/// while another process holds it.
fn lock(path: &Path) -> io::Result<Option<File>> {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    let file = File::create(&name)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

/// Close the record and give up its lock. By hand: a process forked
/// meanwhile holds a copy of the lock's descriptor until it execs,
/// and the lock goes only when every copy is closed or one unlocks.
fn release(conn: Connection, lock: File) {
    drop(conn);
    let _ = lock.unlock();
    drop(lock);
}

/// What the rows of the record at `path` teach, in the order they
/// were written: each run that succeeded, as `Used::ran` took it from
/// its request, usage, worker and dispatch; `Used::learn` where the
/// row has no worker. None where the file holds nothing.
/// Reads only: a file that is not this record is left as it is.
/// `progress` counts its reading, every 1,000 of SQLite's steps.
fn fold(path: &Path, progress: &Arc<AtomicU64>) -> Result<Option<Used>> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let progress = progress.clone();
    conn.progress_handler(
        1000,
        Some(move || {
            progress.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )?;
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let (table, ran) = if version == 2 {
        (TABLE, "NULL, NULL")
    } else {
        (WIDE, "worker, quiet")
    };
    let (entries, ours): (i64, i64) = conn.query_row(
        "SELECT count(*), count(CASE WHEN name = 'result' AND sql = ?1 THEN 1 END) \
         FROM sqlite_master",
        [table],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    match (version, entries, ours) {
        (2 | VERSION, _, 1) => {}
        (0, 0, _) => return Ok(None),
        _ => {
            return Err(err_msg(format!(
                "user_version {version} with {entries} schema entries is not a build record"
            )));
        }
    }
    let used = Used::default();
    each_run(&conn, ran, |_, run| match &run.on {
        Some((on, quiet)) => used.ran(&run.req, Some(&run.usage), on, *quiet),
        None => used.learn(&run.req, &run.usage),
    })?;
    Ok(Some(used))
}

/// A run that succeeded, as the record holds it: its request, what it
/// used, and the worker it ran on with whether its dispatch was quiet,
/// where the row has them.
struct Run {
    req: BuildRequest,
    usage: BuildUsage,
    on: Option<(String, bool)>,
}

/// Each run that succeeded in the record `conn`, with the unix time
/// in milliseconds the hub took it, in the order the rows were
/// written. `ran` names the worker's and quiet's columns, or NULLs.
fn each_run(conn: &Connection, ran: &str, mut f: impl FnMut(i64, Run)) -> rusqlite::Result<()> {
    let mut rows = conn.prepare(&format!(
        "SELECT at_ms, system, name, wall_ms, cpu_usec, peak_memory_bytes, oom_killed, {ran} \
         FROM result WHERE exit_code = 0 ORDER BY id"
    ))?;
    let mut rows = rows.query([])?;
    while let Some(r) = rows.next()? {
        let count = |i: usize| -> rusqlite::Result<u64> {
            let x: i64 = r.get(i)?;
            u64::try_from(x).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(i, x))
        };
        let req = BuildRequest {
            system: r.get(1)?,
            outputs: [("out".to_owned(), format!("-{}", r.get::<_, String>(2)?))].into(),
            ..Default::default()
        };
        let usage = BuildUsage {
            wall_ms: count(3)?,
            cpu_usec: count(4)?,
            peak_memory_bytes: count(5)?,
            oom_killed: r.get(6)?,
        };
        let on = match r.get::<_, Option<String>>(7)? {
            Some(on) => Some((on, r.get(8)?)),
            None => None,
        };
        f(r.get(0)?, Run { req, usage, on });
    }
    Ok(())
}

/// The record at `path` with its writer's lock held, and its fold;
/// None where another process holds the lock. A missing or empty file
/// gets the table, and one of version 2 the columns of version 3.
/// Only once it folds is the file asked for WAL (a reader does not
/// wait for the writer), with every commit synced.
fn take(path: &Path, progress: &Arc<AtomicU64>) -> Result<Option<(Connection, File, Used)>> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let Some(lock) = lock(path)? else {
        return Ok(None);
    };
    let folded = if path.exists() {
        fold(path, progress)?
    } else {
        None
    };
    let conn = Connection::open(path)?;
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if folded.is_none() {
        conn.execute_batch(&format!("BEGIN; {TABLE}; {WORKERS} COMMIT;"))?;
    } else if version == 2 {
        conn.execute_batch(&format!("BEGIN; {WORKERS} COMMIT;"))?;
    }
    conn.pragma_update_and_check(None, "journal_mode", "WAL", |_| Ok(()))?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    Ok(Some((conn, lock, folded.unwrap_or_default())))
}

/// Commit the rows `rx` brings, all those waiting in one transaction,
/// until every sender is gone: by then the last are in. A batch whose
/// commit fails is dropped and counted in `dropped`, never tried again.
fn write(conn: &Connection, rx: &mpsc::Receiver<Row>, dropped: &AtomicU64) {
    while let Ok(first) = rx.recv() {
        let batch: Vec<Row> = iter::once(first).chain(rx.try_iter()).collect();
        let done = conn.unchecked_transaction().and_then(|tx| {
            let sql = "INSERT INTO result VALUES (NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
            for row in &batch {
                tx.prepare_cached(sql)?.execute(row.values())?;
            }
            tx.commit()
        });
        if let Err(e) = done {
            let rows = batch.len() as u64;
            dropped.fetch_add(rows, Ordering::Relaxed);
            tracing::error!(rows, "build record: rows not committed, dropped: {e}");
        }
    }
}

impl Record {
    /// Fold the record at `path` into `used` and start its writer.
    /// Where the file is not readable as a record, or another process
    /// writes it, `used` is left as it is, nothing is recorded and the
    /// file is not written to. Blocking: called before the hub serves.
    pub(in crate::hub) fn open(&self, path: &Path, used: &Used) {
        let at = path.display();
        let (conn, lock, folded) = match take(path, &self.progress) {
            Ok(Some(taken)) => taken,
            Ok(None) => {
                tracing::error!(path = %at, "build record written by another process: nothing recorded");
                return;
            }
            Err(e) => {
                tracing::error!(path = %at, "build record not readable, so nothing recorded: {e}");
                return;
            }
        };
        used.set(folded);
        tracing::info!(path = %at, speeds = used.speeds(), "build record folded");
        let (tx, rx) = mpsc::channel();
        let (done, written) = oneshot::channel();
        let dropped = self.dropped.clone();
        thread::Builder::new()
            .name("build-record".into())
            .spawn(move || {
                write(&conn, &rx, &dropped);
                // The file is closed and unlocked before `done` tells of it.
                release(conn, lock);
                drop(done);
            })
            .expect("spawning the build record's writer");
        *self.writer.lock().unwrap() = Some((tx, written));
    }

    /// A result of `req` with usage, from the worker named `on`: `used`
    /// learns from a run that succeeded (its speed where its dispatch
    /// was `quiet`), as the fold does, and the writer is handed its row.
    /// Never waits: the channel is unbounded. A row the writer is not
    /// there to take is counted as dropped.
    pub(in crate::hub) fn result(
        &self,
        used: &Used,
        req: &BuildRequest,
        exit_code: i32,
        usage: &BuildUsage,
        on: &str,
        quiet: bool,
    ) {
        let writer = self.writer.lock().unwrap();
        if exit_code == 0 {
            used.ran(req, Some(usage), on, quiet);
        }
        let (Some((rows, _)), Some(name)) = (writer.as_ref(), name_of(req)) else {
            return;
        };
        let since = SystemTime::now().duration_since(UNIX_EPOCH);
        let row = Row {
            at_ms: i64::try_from(since.unwrap_or_default().as_millis()).unwrap_or(i64::MAX),
            system: req.system.clone(),
            name: name.to_owned(),
            exit_code,
            usage: *usage,
            worker: on.to_owned(),
            quiet,
        };
        if rows.send(row).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Stop recording: the writer commits what is queued and ends.
    /// What tells that it ended, where there is a writer.
    pub(in crate::hub) fn close(&self) -> Option<oneshot::Receiver<()>> {
        let (_rows, written) = self.writer.lock().unwrap().take()?;
        Some(written)
    }

    /// Close, and wait for the writer's last commit, at most STOP: a
    /// commit that the file blocks does not hold the hub's exit, and
    /// the rows it had not committed are lost.
    pub(in crate::hub) async fn stop(&self) {
        if let Some(written) = self.close()
            && timeout(STOP, written).await.is_err()
        {
            tracing::error!("build record: the last commit has not ended, its rows are lost");
        }
    }
}
