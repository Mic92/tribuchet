//! The hub's build record: a SQLite file with a row for every build
//! result that carries usage, appended to and never changed. What the
//! hub learned of builds' cores (placement::Used) is its fold, taken
//! as the hub starts. One writer thread commits the rows; handing it
//! one never waits. A batch whose commit fails is dropped and counted;
//! a crash loses the rows handed over and not yet committed.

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
use crate::proto::{BuildProfile, BuildRequest, BuildUsage};

#[cfg(test)]
mod tests;

/// The record's result table, the one the fold reads, as `user_version`
/// 2 names it; `profile` adds a table no fold reads, so 2 stays. `id`
/// gives the rows their order: VACUUM keeps it, and may renumber a rowid.
const TABLE: &str = "CREATE TABLE result (id INTEGER PRIMARY KEY, at_ms INTEGER NOT NULL, \
    system TEXT NOT NULL, name TEXT NOT NULL, exit_code INTEGER NOT NULL, \
    wall_ms INTEGER NOT NULL, cpu_usec INTEGER NOT NULL, \
    peak_memory_bytes INTEGER NOT NULL, oom_killed INTEGER NOT NULL)";
const VERSION: i64 = 2;
/// Build profiles (BuildProfile in tribuchet.proto), one row per result
/// row whose usage had one, keyed by that row's `id`; each list a JSON
/// array. A record of user_version 2 gains the table when this hub opens
/// it; a hub without profiles leaves it be. Nothing in the hub reads it.
const PROFILE: &str = "CREATE TABLE IF NOT EXISTS profile (result INTEGER NOT NULL \
    REFERENCES result(id), running_usec TEXT NOT NULL, cpu_usec TEXT NOT NULL, \
    runnable_milli TEXT NOT NULL, memory_bytes TEXT NOT NULL)";

/// How long the hub's stop waits for the writer's last commit.
const STOP: Duration = Duration::from_secs(5);

/// A build's result: the unix time the hub received it, in
/// milliseconds, its system and derivation name, and what it used.
struct Row {
    at_ms: i64,
    system: String,
    name: String,
    exit_code: i32,
    usage: BuildUsage,
}

impl Row {
    /// Its values, in the order of the table's columns after `id`.
    fn values(&self) -> (i64, &str, &str, i32, i64, i64, i64, bool) {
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
        )
    }
}

/// The values of the `profile` row of the result row `result`.
fn profile_values(result: i64, p: &BuildProfile) -> (i64, String, String, String, String) {
    fn json<T: ToString>(xs: &[T]) -> String {
        format!(
            "[{}]",
            xs.iter().map(T::to_string).collect::<Vec<_>>().join(",")
        )
    }
    let (running, cpu) = (json(&p.running_usec), json(&p.cpu_usec));
    let (runnable, memory) = (json(&p.runnable_milli), json(&p.memory_bytes));
    (result, running, cpu, runnable, memory)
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
/// were written: each run that succeeded, as `Used::learn` took it
/// from its request and usage. None where the file holds nothing.
/// Reads only: a file that is not this record is left as it is.
fn fold(path: &Path) -> Result<Option<Used>> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let (entries, ours): (i64, i64) = conn.query_row(
        "SELECT count(*), count(CASE WHEN name = 'result' AND sql = ?1 THEN 1 END) \
         FROM sqlite_master",
        [TABLE],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    match (version, entries, ours) {
        (VERSION, _, 1) => {}
        (0, 0, _) => return Ok(None),
        _ => {
            return Err(err_msg(format!(
                "user_version {version} with {entries} schema entries is not a build record"
            )));
        }
    }
    let used = Used::default();
    let mut rows = conn.prepare(
        "SELECT system, name, wall_ms, cpu_usec FROM result WHERE exit_code = 0 ORDER BY id",
    )?;
    let mut rows = rows.query([])?;
    while let Some(r) = rows.next()? {
        let count = |i: usize| -> rusqlite::Result<u64> {
            let x: i64 = r.get(i)?;
            u64::try_from(x).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(i, x))
        };
        let req = BuildRequest {
            system: r.get(0)?,
            outputs: [("out".to_owned(), format!("-{}", r.get::<_, String>(1)?))].into(),
            ..Default::default()
        };
        let usage = BuildUsage {
            wall_ms: count(2)?,
            cpu_usec: count(3)?,
            ..Default::default()
        };
        used.learn(&req, &usage);
    }
    Ok(Some(used))
}

/// The record at `path` with its writer's lock held, and its fold;
/// None where another process holds the lock. A missing or empty file
/// gets the table. Only once it folds is the file asked for WAL (a
/// reader does not wait for the writer), with every commit synced.
fn take(path: &Path) -> Result<Option<(Connection, File, Used)>> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let Some(lock) = lock(path)? else {
        return Ok(None);
    };
    let folded = if path.exists() { fold(path)? } else { None };
    let conn = Connection::open(path)?;
    if folded.is_none() {
        let schema = format!("BEGIN; {TABLE}; PRAGMA user_version = {VERSION}; COMMIT;");
        conn.execute_batch(&schema)?;
    }
    conn.execute(PROFILE, [])?;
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
            let sql = "INSERT INTO result VALUES (NULL, ?, ?, ?, ?, ?, ?, ?, ?)";
            for row in &batch {
                tx.prepare_cached(sql)?.execute(row.values())?;
                if let Some(p) = &row.usage.profile {
                    let sql = "INSERT INTO profile VALUES (?, ?, ?, ?, ?)";
                    // The result row's `id`: an INTEGER PRIMARY KEY is its rowid.
                    let id = tx.last_insert_rowid();
                    tx.prepare_cached(sql)?.execute(profile_values(id, p))?;
                }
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
        let (conn, lock, folded) = match take(path) {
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

    /// A result of `req` with usage: `used` learns from a run that
    /// succeeded, as the fold does, and the writer is handed its row.
    /// Never waits: the channel is unbounded. A row the writer is not
    /// there to take is counted as dropped.
    pub(in crate::hub) fn result(
        &self,
        used: &Used,
        req: &BuildRequest,
        exit_code: i32,
        usage: &BuildUsage,
    ) {
        let writer = self.writer.lock().unwrap();
        if exit_code == 0 {
            used.learn(req, usage);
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
            usage: usage.clone(),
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
