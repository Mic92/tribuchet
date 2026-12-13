use rusqlite::Connection;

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

/// A run that failed is a row too, and teaches the next hub nothing.
#[tokio::test(start_paused = true)]
async fn a_run_that_failed_is_in_the_record_and_teaches_nothing() {
    let (rows, expects) = recorded(1).await;
    assert_eq!(rows, [(1, "heavy-1.0".to_owned(), 8000)]);
    assert_eq!(expects, 1000);
}
