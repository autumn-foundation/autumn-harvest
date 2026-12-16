//! Issue #2031: the append-only guard on `harvest_events`.
//!
//! Postgres guards the log with a trigger (issue #1817). This backend keeps
//! the same rules. Only `event_json` can change, and only while a sanctioned
//! writer holds a row in `harvest_event_rewrite_sanction`. The `type` key
//! never changes, and no other column changes. The guard also refuses an
//! `INSERT OR REPLACE` of a stored event. `DELETE` stays open for retention.
//!
//! The tests below the first five mirror `append_only_guard_tests.rs` of
//! the core.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::SqliteRuntime;
use autumn_harvest_sqlite::append_only::with_guard_off;
use rusqlite::Connection;
use serde_json::json;

#[workflow]
async fn echo(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// A file with one completed run. Returns the dir, the path and the run id.
async fn file_with_history() -> (tempfile::TempDir, std::path::PathBuf, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("guard.sqlite3");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.register_workflow(&echo_info());
    let exec = rt.start_workflow("echo", json!(7)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    drop(rt);
    (dir, path, exec.to_string())
}

fn first_event(conn: &Connection, exec: &str) -> String {
    conn.query_row(
        "SELECT event_json FROM harvest_events WHERE exec_id = ?1 AND seq = 0",
        [exec],
        |r| r.get(0),
    )
    .unwrap()
}

// AC3: an `UPDATE` on `harvest_events` fails, on every column, and the row
// keeps its bytes.
#[tokio::test]
async fn an_update_on_harvest_events_fails() {
    let (_dir, path, exec) = file_with_history().await;
    let conn = Connection::open(&path).unwrap();
    let before = first_event(&conn, &exec);

    for set in ["event_json = '{}'", "seq = seq + 100", "exec_id = 'other'"] {
        let err = conn
            .execute(
                &format!("UPDATE harvest_events SET {set} WHERE exec_id = ?1"),
                [&exec],
            )
            .expect_err("the guard refuses the update");
        assert!(
            err.to_string().contains("append-only"),
            "the error names the rule for `{set}`: {err}"
        );
    }
    assert_eq!(first_event(&conn, &exec), before, "the row is unchanged");
}

// An `INSERT OR REPLACE` deletes and re-inserts. It fires no `UPDATE`
// trigger, so the guard refuses it on insert.
#[tokio::test]
async fn insert_or_replace_cannot_rewrite_an_event() {
    let (_dir, path, exec) = file_with_history().await;
    let conn = Connection::open(&path).unwrap();
    let before = first_event(&conn, &exec);

    for sql in [
        "INSERT OR REPLACE INTO harvest_events (exec_id, seq, event_json) VALUES (?1, 0, '{}')",
        "REPLACE INTO harvest_events (exec_id, seq, event_json) VALUES (?1, 0, '{}')",
        "INSERT INTO harvest_events (exec_id, seq, event_json) VALUES (?1, 0, '{}') \
         ON CONFLICT (exec_id, seq) DO UPDATE SET event_json = excluded.event_json",
    ] {
        let err = conn
            .execute(sql, [&exec])
            .expect_err("the guard refuses it");
        assert!(err.to_string().contains("append-only"), "{sql}: {err}");
    }
    assert_eq!(first_event(&conn, &exec), before, "the row is unchanged");

    conn.execute(
        "INSERT INTO harvest_events (exec_id, seq, event_json) VALUES (?1, 999, '{}')",
        [&exec],
    )
    .expect("a new event still appends");
}

// Retention needs `DELETE`, as on Postgres.
#[tokio::test]
async fn delete_is_not_guarded() {
    let (_dir, path, exec) = file_with_history().await;
    let conn = Connection::open(&path).unwrap();
    let removed = conn
        .execute("DELETE FROM harvest_events WHERE exec_id = ?1", [&exec])
        .unwrap();
    assert!(removed > 0);
}

// A file written before the guard gains it on its next open.
#[tokio::test]
async fn an_old_file_gains_the_guard_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.sqlite3");
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_events (exec_id TEXT NOT NULL, seq INTEGER NOT NULL, \
             event_json TEXT NOT NULL, PRIMARY KEY (exec_id, seq)); \
             INSERT INTO harvest_events VALUES ('e', 0, '{}');",
        )
        .unwrap();
        conn.execute("UPDATE harvest_events SET event_json = '[]'", [])
            .expect("the old file has no guard yet");
    }

    drop(SqliteRuntime::open(&path).unwrap());

    let conn = Connection::open(&path).unwrap();
    let err = conn
        .execute("UPDATE harvest_events SET event_json = '{}'", [])
        .expect_err("the reopened file has the guard");
    assert!(err.to_string().contains("append-only"), "{err}");
}

// A test fixture turns the guard off for one transaction. The guard is back
// after it, and after an error inside it.
#[tokio::test]
async fn a_fixture_can_turn_the_guard_off_for_one_transaction() {
    let (_dir, path, exec) = file_with_history().await;
    let mut conn = Connection::open(&path).unwrap();

    let err = with_guard_off(&mut conn, |tx| {
        tx.execute("UPDATE harvest_events SET event_json = '[]'", [])?;
        tx.execute("SELECT no_such_function()", [])
    });
    assert!(err.is_err(), "the fixture error returns");
    assert_ne!(
        first_event(&conn, &exec),
        "[]",
        "the error rolls back the write"
    );

    let changed = with_guard_off(&mut conn, |tx| {
        tx.execute(
            "UPDATE harvest_events SET event_json = '[]' WHERE exec_id = ?1 AND seq = 0",
            [&exec],
        )
    })
    .unwrap();
    assert_eq!(changed, 1);
    assert_eq!(first_event(&conn, &exec), "[]");

    let err = conn
        .execute("UPDATE harvest_events SET event_json = '{}'", [])
        .expect_err("the guard is back");
    assert!(err.to_string().contains("append-only"), "{err}");
}

/// The table that holds the sanction of a rewrite.
const SANCTION: &str = "harvest_event_rewrite_sanction";

/// A rewrite of a payload field of event 0. It keeps the `type` key.
const REWRITE: &str = "event_json = json_set(event_json, '$.data.input', 'rewritten')";

/// A second rewrite. It differs from [`REWRITE`], so it is never a no-op.
const REWRITE_AGAIN: &str = "event_json = json_set(event_json, '$.data.input', 'again')";

/// Run `set` against event 0 of `exec`. Return the error, if any.
fn try_update(conn: &Connection, exec: &str, set: &str) -> Option<rusqlite::Error> {
    conn.execute(
        &format!("UPDATE harvest_events SET {set} WHERE exec_id = ?1 AND seq = 0"),
        [exec],
    )
    .err()
}

/// Run `setup`, then `set` against event 0 of `exec`, in one transaction.
/// The transaction commits when the update passes.
fn try_in_transaction(
    conn: &mut Connection,
    exec: &str,
    setup: &str,
    set: &str,
) -> Option<rusqlite::Error> {
    let tx = conn.transaction().unwrap();
    tx.execute_batch(setup).unwrap();
    let err = try_update(&tx, exec, set);
    if err.is_none() {
        tx.commit().unwrap();
    }
    err
}

/// Run `set` in a transaction that holds the sanction `value`, and then
/// revokes it, as a sanctioned writer does.
fn try_sanctioned_update(
    conn: &mut Connection,
    exec: &str,
    value: &str,
    set: &str,
) -> Option<rusqlite::Error> {
    let tx = conn.transaction().unwrap();
    tx.execute(
        &format!("INSERT INTO {SANCTION} (rewrite) VALUES (?1)"),
        [value],
    )
    .unwrap();
    let err = try_update(&tx, exec, set);
    tx.execute(&format!("DELETE FROM {SANCTION}"), []).unwrap();
    if err.is_none() {
        tx.commit().unwrap();
    }
    err
}

/// Assert that the guard refused the update.
fn assert_rejected(err: Option<rusqlite::Error>, what: &str) {
    let err = err.unwrap_or_else(|| panic!("{what}: the guard must reject this UPDATE"));
    assert!(
        err.to_string().contains("harvest_events is append-only:"),
        "{what}: the refusal must come from the append-only guard; got {err}"
    );
}

#[tokio::test]
async fn a_plain_event_data_update_is_rejected() {
    let (_dir, path, exec) = file_with_history().await;
    let conn = Connection::open(&path).unwrap();
    let before = first_event(&conn, &exec);

    assert_rejected(try_update(&conn, &exec, REWRITE), "plain UPDATE");
    assert_eq!(first_event(&conn, &exec), before, "the row must not change");
}

#[tokio::test]
async fn each_sanctioned_writer_may_rewrite_event_data() {
    for value in ["erase", "codec_rotation"] {
        let (_dir, path, exec) = file_with_history().await;
        let mut conn = Connection::open(&path).unwrap();
        let err = try_sanctioned_update(&mut conn, &exec, value, REWRITE);
        assert!(
            err.is_none(),
            "sanction {value} must allow the rewrite: {err:?}"
        );
        assert!(first_event(&conn, &exec).contains("rewritten"));
    }
}

#[tokio::test]
async fn an_unknown_sanction_is_rejected() {
    let (_dir, path, exec) = file_with_history().await;
    let mut conn = Connection::open(&path).unwrap();
    for value in ["", "migration", "ERASE"] {
        assert_rejected(
            try_sanctioned_update(&mut conn, &exec, value, REWRITE),
            &format!("sanction {value:?}"),
        );
    }
}

// A sanction row that a crash left behind does not open the guard. The
// next open of the file clears it.
#[tokio::test]
async fn a_leaked_sanction_is_cleared_on_open() {
    let (_dir, path, exec) = file_with_history().await;
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute(
            &format!("INSERT INTO {SANCTION} (rewrite) VALUES ('erase')"),
            [],
        )
        .unwrap();
    }

    drop(SqliteRuntime::open(&path).unwrap());

    let conn = Connection::open(&path).unwrap();
    assert_rejected(
        try_update(&conn, &exec, REWRITE),
        "an UPDATE after a reopen clears a leaked sanction",
    );
}

#[tokio::test]
async fn identity_columns_stay_immutable_under_a_sanction() {
    let (_dir, path, exec) = file_with_history().await;
    let mut conn = Connection::open(&path).unwrap();
    for set in [
        "rowid = rowid + 1000000",
        "seq = 99",
        "exec_id = 'other'",
        "recorded_at = recorded_at - 86400000000",
        // The event variant inside the payload is identity too.
        "event_json = json_set(event_json, '$.type', 'WorkflowFailed')",
    ] {
        assert_rejected(try_update(&conn, &exec, set), set);
        assert_rejected(
            try_sanctioned_update(&mut conn, &exec, "erase", set),
            &format!("{set} under a sanction"),
        );
    }
}

#[tokio::test]
async fn a_no_op_update_passes() {
    let (_dir, path, exec) = file_with_history().await;
    let conn = Connection::open(&path).unwrap();
    for set in ["event_json = event_json", "seq = seq"] {
        let err = try_update(&conn, &exec, set);
        assert!(
            err.is_none(),
            "an UPDATE that changes nothing must pass: {err:?}"
        );
    }
}

#[tokio::test]
async fn the_guard_trigger_is_installed() {
    let (_dir, path, _exec) = file_with_history().await;
    let conn = Connection::open(&path).unwrap();
    let n: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' \
             AND tbl_name = 'harvest_events' AND name = 'harvest_events_append_only_guard'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 1, "the open must install the guard on harvest_events");
}

// The writer revokes its sanction before the commit. So a later plain
// update finds no sanction.
#[tokio::test]
async fn a_sanction_ends_with_its_transaction() {
    let (_dir, path, exec) = file_with_history().await;
    let mut conn = Connection::open(&path).unwrap();
    let err = try_sanctioned_update(&mut conn, &exec, "erase", REWRITE);
    assert!(err.is_none(), "the sanctioned rewrite must pass: {err:?}");
    assert_rejected(
        try_update(&conn, &exec, REWRITE_AGAIN),
        "a plain UPDATE after the sanctioned transaction commits",
    );

    // A rollback takes the sanction row with it.
    {
        let tx = conn.transaction().unwrap();
        tx.execute(
            &format!("INSERT INTO {SANCTION} (rewrite) VALUES ('erase')"),
            [],
        )
        .unwrap();
        tx.rollback().unwrap();
    }
    assert_rejected(
        try_update(&conn, &exec, REWRITE_AGAIN),
        "a plain UPDATE after a rolled-back sanction",
    );
}

#[tokio::test]
async fn a_revoked_sanction_no_longer_applies() {
    let (_dir, path, exec) = file_with_history().await;
    let mut conn = Connection::open(&path).unwrap();
    let setup = format!(
        "INSERT INTO {SANCTION} (rewrite) VALUES ('erase'); \
         DELETE FROM {SANCTION};"
    );
    assert_rejected(
        try_in_transaction(&mut conn, &exec, &setup, REWRITE),
        "an UPDATE after the sanction is revoked",
    );
}

// This is why each writer revokes its sanction after the write.
#[tokio::test]
async fn a_sanction_outlives_a_released_savepoint() {
    let (_dir, path, exec) = file_with_history().await;
    let mut conn = Connection::open(&path).unwrap();
    let setup = format!(
        "SAVEPOINT s; \
         INSERT INTO {SANCTION} (rewrite) VALUES ('erase'); \
         RELEASE SAVEPOINT s;"
    );
    let err = try_in_transaction(&mut conn, &exec, &setup, REWRITE);
    assert!(
        err.is_none(),
        "a released savepoint keeps the sanction until the transaction ends: {err:?}"
    );
}
