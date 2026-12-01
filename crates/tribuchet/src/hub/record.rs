//! The hub's build record: a SQLite file with a row for every build
//! result that carries usage and for every dispatch, appended to and
//! never changed. What the hub learned of builds' cores
//! (placement::Used) is its fold, taken as the hub starts. One writer thread commits the rows; handing it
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

use rusqlite::types::Value;
use rusqlite::{Connection, OpenFlags, params_from_iter};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::placement::{Used, name_of};
use super::state::Job;
use crate::errors::{Result, err_msg};
use crate::proto::{BuildRequest, BuildUsage};

#[cfg(test)]
mod tests;

/// The record's result table, as `user_version` 2 named it. `id` gives
/// the rows their order: VACUUM keeps it, and may renumber a rowid.
const TABLE: &str = "CREATE TABLE result (id INTEGER PRIMARY KEY, at_ms INTEGER NOT NULL, \
    system TEXT NOT NULL, name TEXT NOT NULL, exit_code INTEGER NOT NULL, \
    wall_ms INTEGER NOT NULL, cpu_usec INTEGER NOT NULL, \
    peak_memory_bytes INTEGER NOT NULL, oom_killed INTEGER NOT NULL)";
/// What `user_version` 3 adds to a record of 2, its rows kept: each
/// result's build id, dedupe key, whether it declared big-parallel, its
/// output path and frozen time (NULL where not reported), and a
/// `dispatch` row per dispatch, NULL where a value is not known.
const WIDEN: &str = "ALTER TABLE result ADD COLUMN build TEXT; \
    ALTER TABLE result ADD COLUMN key TEXT; ALTER TABLE result ADD COLUMN declared INTEGER; \
    ALTER TABLE result ADD COLUMN out_path TEXT; ALTER TABLE result ADD COLUMN frozen_ms INTEGER;";
const DISPATCH_TABLE: &str = "CREATE TABLE dispatch (id INTEGER PRIMARY KEY, \
    at_ms INTEGER NOT NULL, build TEXT NOT NULL, key TEXT, worker TEXT, name TEXT, \
    resumed INTEGER, capacity INTEGER, assignments INTEGER, free INTEGER, sent INTEGER, \
    features TEXT, idle_elsewhere INTEGER, learned TEXT, expect_mem INTEGER, \
    expect_cores REAL, expect_secs REAL, oom_runs INTEGER, load_mem INTEGER, \
    load_cores REAL, memory INTEGER, cores REAL)";
/// `result` as `user_version` 3 names it: TABLE with WIDEN's columns.
const WIDE: &str = "CREATE TABLE result (id INTEGER PRIMARY KEY, at_ms INTEGER NOT NULL, \
    system TEXT NOT NULL, name TEXT NOT NULL, exit_code INTEGER NOT NULL, \
    wall_ms INTEGER NOT NULL, cpu_usec INTEGER NOT NULL, \
    peak_memory_bytes INTEGER NOT NULL, oom_killed INTEGER NOT NULL, build TEXT, key TEXT, \
    declared INTEGER, out_path TEXT, frozen_ms INTEGER)";
const VERSION: i64 = 3;

/// How long the hub's stop waits for the writer's last commit.
const STOP: Duration = Duration::from_secs(5);

/// A row: the insert, naming its columns, and its values.
struct Row {
    sql: &'static str,
    values: Vec<Value>,
}

const INSERT_RESULT: &str = "INSERT INTO result (at_ms, system, name, exit_code, wall_ms, \
    cpu_usec, peak_memory_bytes, oom_killed, build, key, declared, out_path) \
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
const INSERT_DISPATCH: &str = "INSERT INTO dispatch (at_ms, build, key, worker, name, resumed, \
    capacity, assignments, free, sent, features, expect_cores, cores) \
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

/// Which build a row is of: its id, dedupe key and features.
#[derive(Default)]
pub(in crate::hub) struct Of<'a> {
    pub(in crate::hub) build: &'a str,
    pub(in crate::hub) key: &'a str,
    pub(in crate::hub) features: &'a [String],
}

impl<'a> Of<'a> {
    pub(in crate::hub) fn new(job: &'a Job) -> Self {
        Self {
            build: &job.id,
            key: &job.key,
            features: &job.features,
        }
    }
}

/// A dispatch as its row tells it: whether the worker resumed it, the
/// session's admission (its last declaration and what was sent since),
/// the milli-cores the build is taken to use, the worker's cores.
pub(in crate::hub) struct Dispatched {
    pub(in crate::hub) resumed: bool,
    pub(in crate::hub) capacity: u32,
    pub(in crate::hub) assignments: Option<u64>,
    pub(in crate::hub) free: u32,
    pub(in crate::hub) sent: u64,
    pub(in crate::hub) expect: u64,
    pub(in crate::hub) cores: Option<u32>,
}

/// The unix time now, in milliseconds.
fn now_ms() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    i64::try_from(since.unwrap_or_default().as_millis()).unwrap_or(i64::MAX)
}

/// The output path `name_of` reads the name from.
fn out_path(req: &BuildRequest) -> Option<String> {
    let out = req.outputs.get_key_value("out");
    out.or_else(|| req.outputs.iter().next())
        .map(|(_, p)| p.clone())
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
fn int(x: u64) -> Value {
    Value::Integer(i64::try_from(x).unwrap_or(i64::MAX))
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
/// Reads only: a file that is not this record is left as it is. With
/// whether the record is of `user_version` 3 (else 2, to be widened).
fn fold(path: &Path) -> Result<Option<(Used, bool)>> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let (entries, ours): (i64, i64) = conn.query_row(
        "SELECT count(*), count(CASE WHEN name = 'result' AND sql = ?1 \
         OR name = 'dispatch' AND sql = ?2 THEN 1 END) FROM sqlite_master",
        [if version == 2 { TABLE } else { WIDE }, DISPATCH_TABLE],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let wide = match (version, entries, ours) {
        (VERSION, _, 2) => true,
        (2, _, 1) => false,
        (0, 0, _) => return Ok(None),
        _ => {
            return Err(err_msg(format!(
                "user_version {version} with {entries} schema entries is not a build record"
            )));
        }
    };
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
    Ok(Some((used, wide)))
}

/// The record at `path` with its writer's lock held, and its fold;
/// None where another process holds the lock. A missing or empty file
/// gets the tables, and one of `user_version` 2 WIDEN's, its rows kept.
/// Only once it folds is the file asked for WAL (a reader does not wait
/// for the writer), with every commit synced.
fn take(path: &Path) -> Result<Option<(Connection, File, Used)>> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let Some(lock) = lock(path)? else {
        return Ok(None);
    };
    let folded = if path.exists() { fold(path)? } else { None };
    let conn = Connection::open(path)?;
    let tables = match folded {
        None => format!("{TABLE}; {WIDEN}"),
        Some((_, false)) => WIDEN.to_owned(),
        Some((_, true)) => String::new(),
    };
    if !tables.is_empty() {
        let schema =
            format!("BEGIN; {tables} {DISPATCH_TABLE}; PRAGMA user_version = {VERSION}; COMMIT;");
        conn.execute_batch(&schema)?;
    }
    conn.pragma_update_and_check(None, "journal_mode", "WAL", |_| Ok(()))?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    let used = folded.map(|(used, _)| used).unwrap_or_default();
    Ok(Some((conn, lock, used)))
}

/// Commit the rows `rx` brings, all those waiting in one transaction,
/// until every sender is gone: by then the last are in. A batch whose
/// commit fails is dropped and counted in `dropped`, never tried again.
fn write(conn: &Connection, rx: &mpsc::Receiver<Row>, dropped: &AtomicU64) {
    while let Ok(first) = rx.recv() {
        let batch: Vec<Row> = iter::once(first).chain(rx.try_iter()).collect();
        let done = conn.unchecked_transaction().and_then(|tx| {
            for row in &batch {
                tx.prepare_cached(row.sql)?
                    .execute(params_from_iter(&row.values))?;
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
        of: &Of<'_>,
    ) {
        let writer = self.writer.lock().unwrap();
        if exit_code == 0 {
            used.learn(req, usage);
        }
        let Some(name) = name_of(req) else {
            return;
        };
        let values = vec![
            now_ms().into(),
            req.system.clone().into(),
            name.to_owned().into(),
            exit_code.into(),
            int(usage.wall_ms),
            int(usage.cpu_usec),
            int(usage.peak_memory_bytes),
            usage.oom_killed.into(),
            of.build.to_owned().into(),
            of.key.to_owned().into(),
            of.features.iter().any(|f| f == "big-parallel").into(),
            out_path(req).into(),
        ];
        self.send(writer.as_ref(), INSERT_RESULT, values);
    }

    /// A dispatch of `req` to `worker`: its row is handed to the
    /// writer, as a result's.
    pub(in crate::hub) fn dispatch(
        &self,
        req: &BuildRequest,
        of: &Of<'_>,
        worker: &str,
        d: &Dispatched,
    ) {
        let writer = self.writer.lock().unwrap();
        #[allow(clippy::cast_precision_loss)]
        let expect_cores = d.expect as f64 / 1000.0;
        let values = vec![
            now_ms().into(),
            of.build.to_owned().into(),
            of.key.to_owned().into(),
            worker.to_owned().into(),
            name_of(req).map(str::to_owned).into(),
            d.resumed.into(),
            d.capacity.into(),
            d.assignments.map_or(Value::Null, int),
            d.free.into(),
            int(d.sent),
            of.features.join(",").into(),
            expect_cores.into(),
            d.cores.into(),
        ];
        self.send(writer.as_ref(), INSERT_DISPATCH, values);
    }

    /// Hand a row to `writer`, where the record is written.
    fn send(&self, writer: Option<&Writer>, sql: &'static str, values: Vec<Value>) {
        let Some((rows, _)) = writer else {
            return;
        };
        if rows.send(Row { sql, values }).is_err() {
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
