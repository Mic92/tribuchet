//! The hub's build record: a SQLite file with a row for every build
//! result that carries usage and for every dispatch, appended to and
//! never changed. What the hub learned of builds' cores and memory
//! (placement::Used) is its fold, taken as the hub starts. One writer
//! thread commits the rows; handing it one never waits. A batch whose
//! commit fails is kept and committed with the next; a crash loses the
//! rows handed over and not yet committed.

use std::fs::{self, File, TryLockError};
use std::io;
use std::iter;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::types::Value;
use rusqlite::{Connection, OpenFlags, params_from_iter};
use tokio::sync::oneshot;

use super::placement::{Expected, Used, declared, name_of};
use super::state::Job;
use crate::errors::{Result, err_msg};
use crate::proto::{BuildRequest, BuildUsage};

#[cfg(test)]
mod tests;

/// The record's result table, as `user_version` 2 named it. `id` gives
/// the rows their order: VACUUM keeps it, and may renumber a rowid.
/// `name` is '' where `name_of` read none.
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
/// The table of builds' sources (hub/sources.rs), which a record of
/// either version gains as it is taken: a row per result row of a build
/// whose sources the hub's daemon gave, by that row's at_ms and build
/// id, with their digest. The fold left-joins it where it is there.
const SOURCE: &str = "CREATE TABLE IF NOT EXISTS source (at_ms INTEGER NOT NULL, \
    id TEXT NOT NULL, sources TEXT NOT NULL)";
const INSERT_SOURCE: &str = "INSERT INTO source (at_ms, id, sources) VALUES (?, ?, ?)";

/// A row: the insert, naming its columns, and its values.
struct Row {
    sql: &'static str,
    values: Vec<Value>,
}

const INSERT_RESULT: &str = "INSERT INTO result (at_ms, system, name, exit_code, wall_ms, \
    cpu_usec, peak_memory_bytes, oom_killed, build, key, declared, out_path, frozen_ms) \
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
const INSERT_DISPATCH: &str = "INSERT INTO dispatch (at_ms, build, key, worker, name, resumed, \
    capacity, assignments, free, sent, features, idle_elsewhere, learned, expect_mem, expect_cores, \
    expect_secs, oom_runs, load_mem, load_cores, memory, cores) \
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

/// Which build a row is of: its id, dedupe key and features, and its
/// sources' digest where the hub's daemon gave one.
#[derive(Default)]
pub(in crate::hub) struct Of<'a> {
    pub(in crate::hub) build: &'a str,
    pub(in crate::hub) key: &'a str,
    pub(in crate::hub) features: &'a [String],
    pub(in crate::hub) sources: Option<&'a str>,
}

impl<'a> Of<'a> {
    pub(in crate::hub) fn new(job: &'a Job) -> Self {
        Self {
            build: &job.id,
            key: &job.key,
            features: &job.features,
            sources: job.sources.as_deref(),
        }
    }
}

/// A dispatch as its row and its log line tell it: whether the worker
/// resumed it, the session's admission (its last declaration and what
/// was sent since), what the build is taken to use, the other sessions
/// that serve it with an idle slot, the worker's load with it
/// (milli-cores, bytes), its memory and its cores.
pub(in crate::hub) struct Dispatched {
    pub(in crate::hub) resumed: bool,
    pub(in crate::hub) capacity: u32,
    pub(in crate::hub) assignments: Option<u64>,
    pub(in crate::hub) free: u32,
    pub(in crate::hub) sent: u64,
    pub(in crate::hub) expected: Expected,
    pub(in crate::hub) idle_elsewhere: u64,
    pub(in crate::hub) load: (u64, u64),
    pub(in crate::hub) memory: Option<u64>,
    pub(in crate::hub) cores: Option<u32>,
}

/// Milli-cores as cores.
#[allow(clippy::cast_precision_loss)]
pub(in crate::hub) fn cores(milli: u64) -> f64 {
    milli as f64 / 1000.0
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
    pub(in crate::hub) tally: Arc<Tally>,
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
    // Opened to read where it exists: one another user left locks too.
    let file = (File::open(&name))
        .or_else(|_| File::create_new(&name))
        .or_else(|_| File::open(&name))?;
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
/// were written: each result, as `Used::result` took it from its
/// request, exit code and usage. None where the file holds nothing.
/// Reads only: a file that is not this record is left as it is.
fn fold(path: &Path) -> Result<Option<Folded>> {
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
    let (used, mut read) = (Used::default(), 0);
    // Rows of version 2 do not say if they declared big-parallel or were
    // frozen, nor rows written before frozen time was: not.
    let wider = if wide {
        "r.declared, coalesce(r.frozen_ms, 0)"
    } else {
        "NULL, 0"
    };
    let with_table: i64 = conn.query_row(
        "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'source'",
        [],
        |r| r.get(0),
    )?;
    let (sources, by_source) = if with_table > 0 {
        (
            "s.sources",
            "LEFT JOIN source s ON s.at_ms = r.at_ms AND s.id = r.build",
        )
    } else {
        ("NULL", "")
    };
    let mut rows = conn.prepare(&format!(
        "SELECT r.system, r.name, r.exit_code, r.wall_ms, r.cpu_usec, r.peak_memory_bytes, \
         r.oom_killed, {wider}, {sources} FROM result r {by_source} ORDER BY r.id"
    ))?;
    let mut rows = rows.query([])?;
    while let Some(r) = rows.next()? {
        read += 1;
        let count = |i: usize| -> rusqlite::Result<u64> {
            let x: i64 = r.get(i)?;
            u64::try_from(x).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(i, x))
        };
        let declares = r.get::<_, Option<bool>>(7)?.unwrap_or_default();
        let features = declares.then(|| "big-parallel".to_owned());
        let req = BuildRequest {
            system: r.get(0)?,
            outputs: [("out".to_owned(), format!("-{}", r.get::<_, String>(1)?))].into(),
            required_features: features.into_iter().collect(),
            ..Default::default()
        };
        let usage = BuildUsage {
            wall_ms: count(3)?,
            cpu_usec: count(4)?,
            peak_memory_bytes: count(5)?,
            oom_killed: r.get(6)?,
            frozen_ms: count(8)?,
        };
        let sources: Option<String> = r.get(9)?;
        used.result_of(&req, r.get(2)?, &usage, sources.as_deref());
    }
    Ok(Some(Folded { used, wide, read }))
}

/// A record's fold, the rows it read, and whether the record is of
/// `user_version` 3 (else 2, to be widened).
#[derive(Default)]
struct Folded {
    used: Used,
    wide: bool,
    read: u64,
}

/// The record at `path` with its writer's lock held, and its fold;
/// None where another process holds the lock. A missing or empty file
/// gets the tables, and one of `user_version` 2 WIDEN's, its rows kept.
/// Only once it folds is the file asked for WAL (a reader does not wait
/// for the writer), with every commit synced.
fn take(path: &Path) -> Result<Option<(Connection, File, Folded)>> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let Some(lock) = lock(path)? else {
        return Ok(None);
    };
    let folded = if path.exists() { fold(path)? } else { None };
    let conn = Connection::open(path)?;
    let tables = match &folded {
        None => format!("{TABLE}; {WIDEN}"),
        Some(f) if !f.wide => WIDEN.to_owned(),
        Some(_) => String::new(),
    };
    if !tables.is_empty() {
        let schema =
            format!("BEGIN; {tables} {DISPATCH_TABLE}; PRAGMA user_version = {VERSION}; COMMIT;");
        conn.execute_batch(&schema)?;
    }
    conn.execute_batch(SOURCE)?;
    conn.pragma_update_and_check(None, "journal_mode", "WAL", |_| Ok(()))?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    Ok(Some((conn, lock, folded.unwrap_or_default())))
}

/// Commit the rows `rx` brings, all those waiting in one transaction,
/// until every sender is gone: by then the last are in. A batch whose
/// commit fails is kept, in order, and committed with the next rows, so
/// the record stays the fold of what the hub learned; what is still
/// not committed as the hub stops is lost, and said so.
fn write(conn: &Connection, rx: &mpsc::Receiver<Row>, tally: &Tally) {
    let mut pending = Vec::new();
    while let Ok(first) = rx.recv() {
        pending.extend(iter::once(first).chain(rx.try_iter()));
        commit(conn, &mut pending, tally, "kept for the next commit");
    }
    if !pending.is_empty() {
        commit(conn, &mut pending, tally, "lost as the hub stops");
    }
}

/// Commit `pending` in one transaction, emptying it; or count the
/// failure and say what becomes of its rows.
fn commit(conn: &Connection, pending: &mut Vec<Row>, tally: &Tally, then: &str) {
    let done = conn.unchecked_transaction().and_then(|tx| {
        for row in pending.iter() {
            tx.prepare_cached(row.sql)?
                .execute(params_from_iter(&row.values))?;
        }
        tx.commit()
    });
    match done {
        Ok(()) => {
            let rows = u64::try_from(pending.len()).unwrap_or(u64::MAX);
            tally.uncommitted.fetch_sub(rows, Ordering::Relaxed);
            pending.clear();
        }
        Err(e) => {
            tally.failed.fetch_add(1, Ordering::Relaxed);
            let rows = pending.len();
            tracing::error!(rows, "build record: rows not committed, {then}: {e}");
        }
    }
}

/// What the writer has not done: rows handed to it and not committed,
/// and commits that failed (the hub's metrics show both).
#[derive(Default)]
pub(in crate::hub) struct Tally {
    pub(in crate::hub) uncommitted: AtomicU64,
    pub(in crate::hub) failed: AtomicU64,
}

impl Record {
    /// Fold the record at `path` into `used` and start its writer.
    /// Where another process writes it, `used` is its fold as read and
    /// nothing is recorded; where the file is not readable as a record,
    /// `used` is left as it is, nothing is recorded and the file is not
    /// written to. Blocking: called before the hub serves.
    pub(in crate::hub) fn open(&self, path: &Path, used: &Used) {
        let at = path.display();
        let (conn, lock, folded) = match take(path) {
            Ok(Some(taken)) => taken,
            Ok(None) => {
                let rows = match fold(path) {
                    Ok(Some(folded)) => {
                        used.set(folded.used);
                        folded.read
                    }
                    Ok(None) | Err(_) => 0,
                };
                tracing::error!(path = %at, rows, "build record not written by this hub: folded, nothing recorded");
                return;
            }
            Err(e) => {
                tracing::error!(path = %at, "build record not readable, so nothing recorded: {e}");
                return;
            }
        };
        let (rows, keys) = (folded.read, folded.used.keys());
        tracing::info!(path = %at, rows, keys, "build record folded");
        used.set(folded.used);
        let (tx, rx) = mpsc::channel();
        let (done, written) = oneshot::channel();
        let tally = self.tally.clone();
        thread::Builder::new()
            .name("build-record".into())
            .spawn(move || {
                write(&conn, &rx, &tally);
                // The file is closed and unlocked before `done` tells of it.
                release(conn, lock);
                drop(done);
            })
            .expect("spawning the build record's writer");
        *self.writer.lock().unwrap() = Some((tx, written));
    }

    /// A result of `req` with usage: `used` learns from it as the fold
    /// does, and the writer is handed its row. Never waits: the channel
    /// is unbounded.
    pub(in crate::hub) fn result(
        &self,
        used: &Used,
        req: &BuildRequest,
        exit_code: i32,
        usage: &BuildUsage,
        of: &Of<'_>,
    ) {
        let writer = self.writer.lock().unwrap();
        used.result_of(req, exit_code, usage, of.sources);
        let at_ms = now_ms();
        let values = vec![
            at_ms.into(),
            req.system.clone().into(),
            name_of(req).unwrap_or_default().to_owned().into(),
            exit_code.into(),
            int(usage.wall_ms),
            int(usage.cpu_usec),
            int(usage.peak_memory_bytes),
            usage.oom_killed.into(),
            of.build.to_owned().into(),
            of.key.to_owned().into(),
            declared(req).into(),
            out_path(req).into(),
            int(usage.frozen_ms),
        ];
        self.send(writer.as_ref(), INSERT_RESULT, values);
        if let Some(sources) = of.sources {
            let (id, sources) = (of.build.to_owned(), sources.to_owned());
            let values = vec![at_ms.into(), id.into(), sources.into()];
            self.send(writer.as_ref(), INSERT_SOURCE, values);
        }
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
        let e = &d.expected;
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
            int(d.idle_elsewhere),
            e.level.name().to_owned().into(),
            int(e.bytes),
            cores(e.milli).into(),
            e.secs.into(),
            e.oom.into(),
            int(d.load.1),
            cores(d.load.0).into(),
            d.memory.map_or(Value::Null, int),
            d.cores.into(),
        ];
        self.send(writer.as_ref(), INSERT_DISPATCH, values);
    }

    /// Hand a row to `writer`, where the record is written: it is
    /// uncommitted until the writer commits it, which it never does
    /// where the writer is gone.
    fn send(&self, writer: Option<&Writer>, sql: &'static str, values: Vec<Value>) {
        let Some((rows, _)) = writer else {
            return;
        };
        self.tally.uncommitted.fetch_add(1, Ordering::Relaxed);
        if rows.send(Row { sql, values }).is_err() {
            tracing::error!("build record's writer is gone: a row not recorded");
        }
    }

    /// Whether this hub writes the record.
    pub(in crate::hub) fn writing(&self) -> bool {
        self.writer.lock().unwrap().is_some()
    }

    /// Stop recording: the writer commits what is queued and ends.
    /// What tells that it ended, where there is a writer.
    pub(in crate::hub) fn close(&self) -> Option<oneshot::Receiver<()>> {
        let (_rows, written) = self.writer.lock().unwrap().take()?;
        Some(written)
    }

    /// Close, and wait for the writer's last commit, however long it
    /// takes: the record stays the fold of what the hub learned. The
    /// writer may still try up to three commits (one in flight, the rows
    /// queued, a last); rusqlite bounds each one's wait for SQLite's lock
    /// (its busy timeout, 5 s), not its sync; the service manager's stop
    /// timeout bounds the rest.
    pub(in crate::hub) async fn stop(&self) {
        if let Some(written) = self.close() {
            drop(written.await);
        }
    }
}
