use std::path::PathBuf;

use tempfile::TempDir;
use tokio::time::Instant;

use super::*;

/// A request for a build named `name`, with its one output.
fn named(name: &str) -> BuildRequest {
    let out = format!("/nix/store/00000000000000000000000000000000-{name}");
    BuildRequest {
        system: "x86_64-linux".into(),
        outputs: [("out".to_owned(), out)].into(),
        ..Default::default()
    }
}

/// What a worker measured of a run at `milli` milli-cores for a second.
fn ran(milli: u64) -> BuildUsage {
    BuildUsage {
        wall_ms: 1000,
        cpu_usec: milli * 1000,
        peak_memory_bytes: 7 << 20,
        oom_killed: milli == 64_000,
    }
}

/// Where a record goes in a directory of its own, not yet made.
fn nowhere() -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state/tribuchet/record.sqlite");
    (dir, path)
}

/// A hub's record and what it learned, as its start opens `path`.
fn opened(path: &Path) -> (Record, Used) {
    let (record, used) = (Record::default(), Used::default());
    record.open(path, &used);
    (record, used)
}

fn writes(record: &Record) -> bool {
    record.writer.lock().unwrap().is_some()
}

/// Close `record` and wait for its writer, which ends as its channel
/// does: no bound is needed, and none is read.
fn closed(record: &Record) {
    if let Some(written) = record.close() {
        drop(written.blocking_recv());
    }
}

/// What a hub that opens `path` now takes a build of `name` to use.
fn expected(path: &Path, name: &str) -> u64 {
    let (record, used) = opened(path);
    closed(&record);
    used.expect(&named(name))
}

/// A row but for its time.
type Fields = (String, String, i32, i64, i64, i64, bool);

fn fields(r: &rusqlite::Row<'_>) -> rusqlite::Result<Fields> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
        r.get(6)?,
    ))
}

/// The rows of the record at `path`, in the order they were written.
fn rows(path: &Path) -> Vec<Fields> {
    let conn = Connection::open(path).unwrap();
    let sql = "SELECT system, name, exit_code, wall_ms, cpu_usec, peak_memory_bytes, oom_killed \
               FROM result WHERE at_ms > 0 ORDER BY rowid";
    let mut rows = conn.prepare(sql).unwrap();
    let rows = rows.query_map([], fields).unwrap();
    rows.map(Result::unwrap).collect()
}

/// Run `sql` on the file at `path` as another program would.
fn run(path: &Path, sql: &str) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(sql).unwrap();
}

/// A setting of `conn`, or of its file.
fn pragma<T: rusqlite::types::FromSql>(conn: &Connection, name: &str) -> T {
    conn.pragma_query_value(None, name, |r| r.get(0)).unwrap()
}

fn names(path: &Path) -> Vec<String> {
    rows(path).into_iter().map(|row| row.1).collect()
}

/// A row as the writer's channel carries it.
fn row(name: &str) -> Row {
    let text = |s: &str| Value::Text(s.to_owned());
    let int = Value::Integer;
    let values = vec![
        int(1),
        text("x86_64-linux"),
        text(name),
        int(0),
        int(1000),
        int(3_000_000),
        int(7 << 20),
        int(0),
        text("b"),
        text("k"),
        int(0),
        Value::Null,
    ];
    Row {
        sql: INSERT_RESULT,
        values,
    }
}

/// Hand `names` to `write` as one batch, the channel then closed.
fn batch(conn: &Connection, dropped: &AtomicU64, names: &[&str]) {
    let (tx, rx) = mpsc::channel();
    for name in names {
        tx.send(row(name)).unwrap();
    }
    drop(tx);
    write(conn, &rx, dropped);
}

/// A hub's stop commits the rows queued, and the hub that opens the
/// record next expects what the first learned: the fold of the rows
/// is what `Used::learn` took from the results as they came. A run
/// that failed is a row too and teaches nothing. The file was there
/// and empty, in a directory there too.
#[test]
fn rows_queued_at_close_are_committed_and_the_next_open_folds_them() {
    let (_dir, path) = nowhere();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    File::create(&path).unwrap();
    let (record, used) = opened(&path);
    assert_eq!(used.expect(&named("hello-2.12")), 1000);
    for milli in [2000, 4000, 9000] {
        record.result(&used, &named("hello-2.12"), 0, &ran(milli), &Of::default());
    }
    record.result(
        &used,
        &named("hello-2.12"),
        137,
        &ran(64_000),
        &Of::default(),
    );
    closed(&record);
    assert_eq!(record.dropped.load(Ordering::Relaxed), 0);
    assert_eq!(used.expect(&named("hello-2.13")), 4000);
    assert_eq!(expected(&path, "hello-2.13"), 4000);
    let run_of = |(exit_code, milli): (i32, i64)| -> Fields {
        let name = ("x86_64-linux".to_owned(), "hello-2.12".to_owned());
        let oom = exit_code == 137;
        (name.0, name.1, exit_code, 1000, milli * 1000, 7 << 20, oom)
    };
    let all = [(0, 2000), (0, 4000), (0, 9000), (137, 64_000)];
    let all: Vec<Fields> = all.into_iter().map(run_of).collect();
    assert_eq!(rows(&path), all);
    let mode: String = pragma(&Connection::open(&path).unwrap(), "journal_mode");
    assert_eq!(mode, "wal");
}

/// A record of `user_version` 2 gains the columns and the dispatch
/// table of 3, its rows kept with their ids, and is written on.
#[test]
fn a_record_of_version_2_is_widened_and_keeps_its_rows() {
    let (_dir, path) = nowhere();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let v2 = format!(
        "{TABLE}; PRAGMA user_version = 2; INSERT INTO result \
         VALUES (7, 1, 'x86_64-linux', 'hello-2.12', 0, 1000, 9000000, 0, 0);"
    );
    run(&path, &v2);
    let (record, used) = opened(&path);
    assert!(writes(&record), "not written");
    assert_eq!(used.expect(&named("hello-2.12")), 9000);
    let of = Of {
        build: "b",
        key: "k",
        ..Of::default()
    };
    record.result(&used, &named("hello-2.12"), 0, &ran(4000), &of);
    closed(&record);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(pragma::<i64>(&conn, "user_version"), 3);
    let sql = "SELECT id, build, key FROM result ORDER BY id";
    let mut ids = conn.prepare(sql).unwrap();
    let id = |r: &rusqlite::Row<'_>| Ok((r.get(0)?, r.get(1)?, r.get(2)?));
    let ids: Vec<(i64, Option<String>, Option<String>)> =
        ids.query_map([], id).unwrap().map(Result::unwrap).collect();
    let b = (Some("b".to_owned()), Some("k".to_owned()));
    assert_eq!(ids, [(7, None, None), (8, b.0, b.1)]);
    assert_eq!(expected(&path, "hello-2.12"), 6500);
}

/// A record whose directory is not there is made with it, and every
/// commit of its writer is synced.
#[test]
fn a_record_that_is_missing_is_made_and_its_commits_are_synced() {
    let (_dir, path) = nowhere();
    let (conn, lock, _used) = take(&path).unwrap().unwrap();
    assert_eq!(pragma::<i64>(&conn, "synchronous"), 2, "FULL");
    batch(&conn, &AtomicU64::new(0), &["hello-2.12"]);
    release(conn, lock);
    assert_eq!(names(&path), ["hello-2.12"]);
    assert_eq!(expected(&path, "hello-2.13"), 3000);
}

/// A count that SQLite's integer cannot hold is stored as the largest
/// it can.
#[test]
fn a_count_past_sqlites_integer_is_stored_as_the_largest() {
    let (_dir, path) = nowhere();
    let (record, used) = opened(&path);
    let usage = BuildUsage {
        wall_ms: u64::MAX,
        cpu_usec: u64::MAX,
        peak_memory_bytes: u64::MAX,
        oom_killed: false,
    };
    record.result(&used, &named("hello-2.12"), 1, &usage, &Of::default());
    closed(&record);
    let row = rows(&path).remove(0);
    assert_eq!((row.3, row.4, row.5), (i64::MAX, i64::MAX, i64::MAX));
}

/// A file that is not this hub's record is left byte for byte, and
/// the hub starts from nothing learned and records nothing: a file
/// that is no database, a database with another table, the record's
/// table under another `user_version`, a `result` table with the
/// record's columns and one more, and a record of `user_version` 1,
/// whose table had no `id`, with a row.
#[test]
fn a_file_of_another_schema_is_left_byte_for_byte() {
    let wider = TABLE.replace("oom_killed INTEGER NOT NULL", "oom_killed, worker");
    let version_1 = "CREATE TABLE result (at_ms INTEGER NOT NULL, system TEXT NOT NULL, \
        name TEXT NOT NULL, exit_code INTEGER NOT NULL, wall_ms INTEGER NOT NULL, \
        cpu_usec INTEGER NOT NULL, peak_memory_bytes INTEGER NOT NULL, \
        oom_killed INTEGER NOT NULL); PRAGMA user_version = 1; \
        INSERT INTO result VALUES (1, 'x86_64-linux', 'hello-2.12', 0, 1000, 9000000, 0, 0);";
    let others = [
        "",
        "CREATE TABLE other (x);",
        &format!("{TABLE}; PRAGMA user_version = {};", VERSION + 1),
        &format!("{wider}; PRAGMA user_version = {VERSION};"),
        version_1,
    ];
    for (n, other) in others.into_iter().enumerate() {
        let (_dir, path) = nowhere();
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        if n == 0 {
            fs::write(&path, "not a database\n").unwrap();
        } else {
            run(&path, other);
        }
        let before = fs::read(&path).unwrap();
        let (record, used) = opened(&path);
        assert!(!writes(&record), "case {n} is written");
        assert_eq!(used.expect(&named("hello-2.12")), 1000, "case {n}");
        record.result(&used, &named("hello-2.12"), 0, &ran(4000), &Of::default());
        closed(&record);
        assert_eq!(used.expect(&named("hello-2.12")), 4000, "case {n}");
        assert_eq!(fs::read(&path).unwrap(), before, "case {n} changed");
    }
}

/// A record with a row that does not read (a time that is no number, a
/// count below zero) teaches nothing, not what the rows before it
/// would, and is not written.
#[test]
fn a_record_with_a_row_that_does_not_read_teaches_nothing() {
    for wall_ms in ["'soon'", "-1"] {
        let (_dir, path) = nowhere();
        let (record, used) = opened(&path);
        record.result(&used, &named("hello-2.12"), 0, &ran(4000), &Of::default());
        closed(&record);
        assert_eq!(expected(&path, "hello-2.12"), 4000);
        let odd = "INSERT INTO result (at_ms, system, name, exit_code, wall_ms, cpu_usec, \
                   peak_memory_bytes, oom_killed) VALUES (1, 'x86_64-linux', 'hello-2.12', 0, ";
        run(&path, &format!("{odd}{wall_ms}, 4000000, 0, 0)"));
        let before = fs::read(&path).unwrap();
        let (record, used) = opened(&path);
        assert!(!writes(&record), "{wall_ms} is read");
        assert_eq!(used.expect(&named("hello-2.12")), 1000, "{wall_ms}");
        assert_eq!(fs::read(&path).unwrap(), before);
    }
}

/// The fold learns the rows in the order they were written: of nine
/// runs of a name, the last eight.
#[test]
fn the_fold_learns_the_last_eight_runs_of_a_name_in_order() {
    let (_dir, path) = nowhere();
    let (record, used) = opened(&path);
    for milli in (1..=9).map(|n| n * 1000) {
        record.result(&used, &named("hello-2.12"), 0, &ran(milli), &Of::default());
    }
    closed(&record);
    assert_eq!(used.expect(&named("hello-2.12")), 5500);
    assert_eq!(expected(&path, "hello-2.12"), 5500, "not in order");
}

/// While one hub writes a record, another that opens it records
/// nothing and learns nothing from it.
#[test]
fn a_second_opener_records_nothing() {
    let (_dir, path) = nowhere();
    let (first, learned) = opened(&path);
    first.result(
        &learned,
        &named("hello-2.12"),
        0,
        &ran(4000),
        &Of::default(),
    );
    let (second, used) = opened(&path);
    assert!(writes(&first) && !writes(&second));
    second.result(&used, &named("other-1.0"), 0, &ran(4000), &Of::default());
    assert_eq!(used.expect(&named("hello-2.12")), 1000);
    closed(&second);
    closed(&first);
    assert_eq!(second.dropped.load(Ordering::Relaxed), 0);
    assert_eq!(names(&path), ["hello-2.12"]);
    let (third, _used) = opened(&path);
    assert!(writes(&third), "the lock outlived its writer");
    closed(&third);
}

/// A released record can be taken again while a copy of its lock's
/// descriptor lives on, as in a child forked meanwhile.
#[test]
fn a_released_record_is_free_while_a_copy_of_its_lock_lives() {
    let (_dir, path) = nowhere();
    let (conn, lock, _used) = take(&path).unwrap().unwrap();
    let copy = lock.try_clone().unwrap();
    release(conn, lock);
    assert!(take(&path).unwrap().is_some(), "the copy holds the lock");
    drop(copy);
}

/// A batch whose commit fails is dropped whole and counted, and not
/// tried again: the file refuses one row of two (a trigger of the
/// test's), then takes a later batch, then is opened read-only.
#[test]
fn a_batch_whose_commit_fails_is_dropped_and_counted() {
    let (_dir, path) = nowhere();
    let (conn, _lock, _used) = take(&path).unwrap().unwrap();
    let refuse = "CREATE TRIGGER refuse BEFORE INSERT ON result WHEN NEW.name = 'refused-1' \
                  BEGIN SELECT RAISE(ABORT, 'refused'); END;";
    run(&path, refuse);
    let dropped = AtomicU64::new(0);
    batch(&conn, &dropped, &["first-1", "refused-1"]);
    assert_eq!(dropped.load(Ordering::Relaxed), 2);
    assert!(names(&path).is_empty());
    batch(&conn, &dropped, &["later-1"]);
    assert_eq!(dropped.load(Ordering::Relaxed), 2);
    assert_eq!(names(&path), ["later-1"]);
    let read_only = OpenFlags::SQLITE_OPEN_READ_ONLY;
    let read_only = Connection::open_with_flags(&path, read_only).unwrap();
    batch(&read_only, &dropped, &["unwritable-1"]);
    assert_eq!(dropped.load(Ordering::Relaxed), 3);
    assert_eq!(names(&path), ["later-1"]);
}

/// A record whose writer's channel is `rows`, the writer's end told
/// by the sender returned.
fn written_to(rows: mpsc::Sender<Row>) -> (Record, oneshot::Sender<()>) {
    let record = Record::default();
    let (done, written) = oneshot::channel();
    *record.writer.lock().unwrap() = Some((rows, written));
    (record, done)
}

/// A result is a row where it has a name and the record is written;
/// one the writer is not there to take is counted.
#[test]
fn a_row_the_writer_is_not_there_to_take_is_counted() {
    let (never_opened, used) = (Record::default(), Used::default());
    never_opened.result(&used, &named("hello-2.12"), 0, &ran(4000), &Of::default());
    assert_eq!(never_opened.dropped.load(Ordering::Relaxed), 0);
    assert!(never_opened.close().is_none());
    let (tx, rx) = mpsc::channel();
    let (record, _done) = written_to(tx);
    record.result(
        &used,
        &BuildRequest::default(),
        0,
        &ran(4000),
        &Of::default(),
    );
    record.result(&used, &named("hello-2.12"), 0, &ran(4000), &Of::default());
    let sent: Vec<Row> = rx.try_iter().collect();
    assert_eq!(sent.len(), 1, "a result without a name is no row");
    let now = matches!(sent[0].values[0], Value::Integer(t) if t > 1_700_000_000_000);
    assert!(now, "the time is now");
    assert_eq!(record.dropped.load(Ordering::Relaxed), 0);
    drop(rx);
    record.result(&used, &named("hello-2.12"), 0, &ran(4000), &Of::default());
    assert_eq!(record.dropped.load(Ordering::Relaxed), 1);
}

/// The hub's stop waits for the writer's last commit and no longer
/// than five seconds: a writer that never ends holds it that long on
/// tokio's clock, one that ended not at all, and none not at all.
#[tokio::test(start_paused = true)]
async fn the_stop_waits_for_the_last_commit_and_for_no_more_than_its_bound() {
    let (tx, _rx) = mpsc::channel();
    let (record, _never) = written_to(tx);
    let start = Instant::now();
    record.stop().await;
    let waited = start.elapsed();
    let bound = Duration::from_secs(5);
    let late = bound + Duration::from_millis(2);
    assert!(bound <= waited && waited < late, "{waited:?}");
    assert!(!writes(&record));
    let (tx, _rx) = mpsc::channel();
    let (record, done) = written_to(tx);
    drop(done);
    let start = Instant::now();
    record.stop().await;
    record.stop().await;
    assert_eq!(start.elapsed(), Duration::ZERO);
}
