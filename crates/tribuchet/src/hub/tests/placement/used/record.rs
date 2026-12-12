use std::path::Path;

use rusqlite::Connection;
use rusqlite::types::Value;

use super::*;

/// A row's exit code and name, and the milli-cores of its run.
fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<(i32, String, i64)> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
}

/// The exit codes in the record of a hub in which the run of
/// `s_takes_in` ended with `exit_code`, each with the name and the
/// cores of its row, and what the hub that opens the record next
/// takes a build of that name to use.
async fn recorded(exit_code: i32) -> (Vec<(i32, String, i64)>, u64) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.sqlite");
    let state = hub();
    state.record.open(&path, &state.used);
    s_takes_in(&state, exit_code).await;
    // The writer ends as its channel does: no bound, and no clock.
    drop(state.record.close().unwrap().await);
    let next = hub();
    next.record.open(&path, &next.used);
    drop(next.record.close().unwrap().await);
    let conn = Connection::open(&path).unwrap();
    let sql = "SELECT exit_code, name, cpu_usec / wall_ms FROM result";
    let mut rows = conn.prepare(sql).unwrap();
    let rows = rows.query_map([], row).unwrap();
    let rows = rows.map(Result::unwrap).collect();
    (rows, next.used.expect(&named("heavy-2.0")))
}

/// A result with usage is a row of the record as the hub receives
/// it, and the next hub expects of the name what the run used.
#[tokio::test(start_paused = true)]
async fn a_run_that_succeeded_is_in_the_record_and_the_next_hub_expects_it() {
    let (rows, expects) = recorded(0).await;
    assert_eq!(rows, [(0, "heavy-1.0".to_owned(), 8000)]);
    assert_eq!(expects, 8000);
}

/// `sql`'s one row in the record at `path`.
fn values(path: &Path, sql: &str) -> Vec<Value> {
    let conn = Connection::open(path).unwrap();
    let row = |r: &rusqlite::Row<'_>| {
        let n = r.as_ref().column_count();
        (0..n)
            .map(|i| r.get(i))
            .collect::<rusqlite::Result<Vec<Value>>>()
    };
    conn.query_row(sql, [], row).unwrap()
}

/// The hub records each dispatch, with the session's admission, what
/// the build is taken to use and from which runs, and the worker's
/// cores, and with each
/// result the build, its key and its output.
#[tokio::test(start_paused = true)]
async fn a_dispatch_and_its_result_are_rows_naming_the_build() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.sqlite");
    let state = hub();
    state.record.open(&path, &state.used);
    s_takes_in(&state, 0).await;
    drop(state.record.close().unwrap().await);
    let (id, text) = (format!("{:032x}", 0), |s: &str| Value::Text(s.to_owned()));
    let sql = "SELECT build, key, worker, name, resumed, capacity, assignments, free, sent, \
               features, expect_cores, cores, idle_elsewhere FROM dispatch";
    let sent = [
        text(&id),
        text("k0"),
        text(""),
        text("heavy-1.0"),
        Value::Integer(0),
    ];
    let admission = [3, 0, 2, 1].map(Value::Integer);
    let rest = [text(""), Value::Real(1.0), Value::Real(8.0), Value::Null];
    assert_eq!(values(&path, sql), [&sent[..], &admission, &rest].concat());
    let sql = "SELECT learned, expect_mem, expect_secs, oom_runs FROM dispatch";
    let prior = [
        text("prior"),
        Value::Integer(1 << 30),
        Value::Null,
        Value::Integer(0),
    ];
    assert_eq!(values(&path, sql), prior, "the first of its name");
    let sql = "SELECT build, key, declared, out_path, frozen_ms FROM result";
    let output = text(&named("heavy-1.0").outputs["out"]);
    let ran = [
        text(&id),
        text("k0"),
        Value::Integer(0),
        output,
        Value::Integer(0),
    ];
    assert_eq!(values(&path, sql), ran);
}

/// A run that failed is a row too, and teaches the next hub no cores.
#[tokio::test(start_paused = true)]
async fn a_run_that_failed_is_in_the_record_and_teaches_nothing() {
    let (rows, expects) = recorded(1).await;
    assert_eq!(rows, [(1, "heavy-1.0".to_owned(), 8000)]);
    assert_eq!(expects, 1000);
}
