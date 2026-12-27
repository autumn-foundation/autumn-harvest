//! Issue #2031: `purge_terminal` removes old terminal runs.
//!
//! A terminal write stores `closed_at` from the real clock. These tests move
//! the runtime clock forward to age a run past the window.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]

use std::time::Duration;

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ActivitySpec, RunState, SqliteError, SqliteRuntime};
use jiff::Timestamp;
use rusqlite::Connection;
use serde_json::json;

/// One activity, then wait for `go`, so a run has rows in every table.
#[workflow]
async fn busy(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity_raw("work", json!(n), "default")
        .await
        .map_err(|e| e.to_string())?;
    ctx.timer("nap", 0).await.map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Opens a worker session and leaves it open, so the run end breaks it.
#[workflow]
async fn holds_a_session(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.create_session(SessionOptions::new("default"))
        .await
        .map(drop)
        .map_err(|e| e.to_string())
}

#[workflow]
async fn echo(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs `work` forever, so a history cap ends it with a dead letter.
#[workflow]
async fn endless(ctx: &WorkflowContext, n: i64) -> Result<(), String> {
    loop {
        ctx.execute_activity_raw("work", json!(n), "default")
            .await
            .map_err(|e| e.to_string())?;
    }
}

const HOUR: Duration = Duration::from_secs(3600);

/// The tables that hold rows of a run.
const RUN_TABLES: [&str; 6] = [
    "harvest_executions",
    "harvest_events",
    "harvest_tasks",
    "harvest_timers",
    "harvest_signals",
    "harvest_activity_attempts",
];

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&busy_info());
    rt.register_workflow(&echo_info());
    rt.register_workflow(&endless_info());
    rt.register_workflow(&holds_a_session_info());
    rt.register_activity_raw("work", ActivitySpec::new(1, Ok));
    rt
}

/// Rows of `exec` in each run table.
fn rows_of(path: &std::path::Path, exec: &str) -> Vec<(&'static str, i64)> {
    let conn = Connection::open(path).unwrap();
    RUN_TABLES
        .iter()
        .map(|table| {
            let n = conn
                .query_row(
                    &format!("SELECT COUNT(*) FROM {table} WHERE exec_id = ?1"),
                    [exec],
                    |r| r.get(0),
                )
                .unwrap();
            (*table, n)
        })
        .collect()
}

/// Purge with the window counted from two hours on, so each run closed now
/// is past a one-hour window.
fn purge_two_hours_on(rt: &mut SqliteRuntime) -> u64 {
    rt.purge_terminal_as_of(Timestamp::now() + jiff::SignedDuration::from_hours(2), HOUR)
        .unwrap()
}

// AC2: purge removes a terminal run past the window, with every row of it,
// and keeps a live run.
#[tokio::test]
async fn purge_removes_terminal_runs_past_the_window_and_keeps_live_ones() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("purge.sqlite3");
    let mut rt = runtime(&path);

    let done = rt.start_workflow("busy", json!(1)).unwrap();
    rt.run_until_blocked(done).await.unwrap();
    rt.send_signal(done, "go", json!(null)).unwrap();
    assert!(matches!(
        rt.run_until_blocked(done).await.unwrap(),
        RunState::Completed(_)
    ));
    let live = rt.start_workflow("busy", json!(2)).unwrap();
    rt.run_until_blocked(live).await.unwrap();
    assert!(
        rows_of(&path, &done.to_string())
            .iter()
            .all(|(_, n)| *n > 0),
        "the finished run has rows in every table first: {:?}",
        rows_of(&path, &done.to_string())
    );

    assert_eq!(purge_two_hours_on(&mut rt), 1);

    for (table, n) in rows_of(&path, &done.to_string()) {
        assert_eq!(n, 0, "{table} keeps no row of the purged run");
    }
    assert!(matches!(
        rt.describe(done),
        Err(SqliteError::ExecutionNotFound(_))
    ));

    rt.send_signal(live, "go", json!(null)).unwrap();
    assert!(
        matches!(
            rt.run_until_blocked(live).await.unwrap(),
            RunState::Completed(_)
        ),
        "the live run still finishes"
    );
    assert_eq!(rt.purge_terminal(HOUR).unwrap(), 0, "it closed just now");
}

// A run closed inside the window stays. The window counts on the real clock,
// as `closed_at` does, so the runtime clock does not move it.
#[tokio::test]
async fn purge_keeps_terminal_runs_inside_the_window() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("window.sqlite3");
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("echo", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    assert_eq!(rt.purge_terminal(HOUR).unwrap(), 0);
    rt.set_clock(|| Timestamp::now() + autumn_harvest::time::days(30));
    assert_eq!(
        rt.purge_terminal(HOUR).unwrap(),
        0,
        "the runtime clock is not used"
    );
    rt.describe(exec).expect("the run stays");
    assert_eq!(rt.purge_terminal(Duration::MAX).unwrap(), 0);
}

// A RUNNING row is never a candidate, even with a close time.
#[tokio::test]
async fn purge_never_removes_a_running_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("running.sqlite3");
    let mut rt = runtime(&path);
    let live = rt.start_workflow("busy", json!(1)).unwrap();
    rt.run_until_blocked(live).await.unwrap();
    Connection::open(&path)
        .unwrap()
        .execute("UPDATE harvest_executions SET closed_at = 1", [])
        .unwrap();

    assert_eq!(purge_two_hours_on(&mut rt), 0);
    rt.describe(live).expect("the running row stays");
}

// Only the close time counts, as on Postgres. The old run of a chain goes,
// even while the newest run of the chain still runs.
#[tokio::test]
async fn purge_removes_an_old_run_of_a_live_chain() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("prior.sqlite3");
    let mut rt = runtime(&path);
    let old = rt.start_workflow_with_id("busy", "k", json!(1)).unwrap();
    rt.run_until_blocked(old).await.unwrap();
    let new = rt
        .start_workflow_with_reuse_policy(
            "busy",
            "k",
            json!(2),
            WorkflowIdReusePolicy::TerminateIfRunning,
        )
        .unwrap();
    rt.run_until_blocked(new.exec_id).await.unwrap();

    assert_eq!(purge_two_hours_on(&mut rt), 1);
    assert!(matches!(
        rt.describe(old),
        Err(SqliteError::ExecutionNotFound(_))
    ));
    rt.send_signal(new.exec_id, "go", json!(null)).unwrap();
    assert!(matches!(
        rt.run_until_blocked(new.exec_id).await.unwrap(),
        RunState::Completed(_)
    ));
}

// A row closed before issue #2027 has no `closed_at`. Its age is unknown, so
// it stays.
#[tokio::test]
async fn purge_keeps_a_row_with_no_close_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.sqlite3");
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("echo", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    Connection::open(&path)
        .unwrap()
        .execute("UPDATE harvest_executions SET closed_at = NULL", [])
        .unwrap();

    assert_eq!(purge_two_hours_on(&mut rt), 0);
}

// A damaged id cannot stall retention. The purge skips it and removes the
// rest, and a second purge ends at once.
#[tokio::test]
async fn purge_skips_a_damaged_id() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("damaged.sqlite3");
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("echo", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state, closed_at) \
             VALUES (x'00ff', 'echo', '1', 'COMPLETED', 1)",
            [],
        )
        .unwrap();

    assert_eq!(purge_two_hours_on(&mut rt), 1);
    assert_eq!(purge_two_hours_on(&mut rt), 0);
}

// More runs than one batch all go, and the count is exact.
#[tokio::test]
async fn purge_removes_more_runs_than_one_batch() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&echo_info());
    for n in 0..600 {
        rt.start_workflow("echo", json!(n)).unwrap();
    }
    rt.run_until_idle().await.unwrap();

    assert_eq!(purge_two_hours_on(&mut rt), 600);
    assert_eq!(purge_two_hours_on(&mut rt), 0);
}

// A purge removes the session rows of a run with the run.
#[tokio::test]
async fn purge_removes_the_sessions_of_a_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("holds_a_session", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let sessions = |path: &std::path::Path| -> i64 {
        Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM harvest_sessions WHERE exec_id = ?1",
                [exec.to_string()],
                |r| r.get(0),
            )
            .unwrap()
    };
    assert_eq!(sessions(&path), 1, "the run holds a session row");

    assert_eq!(purge_two_hours_on(&mut rt), 1);
    assert_eq!(sessions(&path), 0, "the purge removes the session row");
}

/// Mirrors the Postgres purge, which deletes the dead letters of a run with
/// the run.
#[tokio::test]
async fn a_purge_removes_the_dead_letters_of_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("purge.sqlite3");
    let mut rt = runtime(&path);
    rt.set_history_event_hard_cap(Some(10));
    let exec = rt.start_workflow("endless", json!(1)).unwrap();
    assert!(matches!(
        rt.run_until_blocked(exec).await.unwrap(),
        RunState::Failed(_)
    ));
    assert_eq!(rt.dead_letter_count().unwrap(), 1);

    assert_eq!(purge_two_hours_on(&mut rt), 1);

    assert_eq!(rt.dead_letter_count().unwrap(), 0);
    let left: i64 = Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM harvest_dead_letters WHERE exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(left, 0);
}

// ── Completion callback rows ─────────────────────────────────────────────────

/// Insert one delivery row of `exec` in `state`, with `payload`. Returns its
/// id. The row is due far in the future, so no pump claims it.
fn insert_delivery(
    path: &std::path::Path,
    exec: &str,
    index: i64,
    state: &str,
    payload: &serde_json::Value,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_completion_deliveries \
               (id, exec_id, callback_index, workflow_name, workflow_id, target_url, \
                event_filter, terminal_state, payload, state, attempt, max_attempts, \
                retry_policy, next_attempt_at, created_at_us, updated_at_us) \
             VALUES (?1, ?2, ?3, 'echo', 'echo', 'https://receiver.example.com/hook', \
                     '{\"type\":\"AnyTerminal\"}', 'COMPLETED', ?4, ?5, 0, 5, '{}', \
                     ?6, ?7, ?7)",
            rusqlite::params![
                id,
                exec,
                index,
                payload.to_string(),
                state,
                i64::MAX / 2,
                Timestamp::now().as_microsecond(),
            ],
        )
        .unwrap();
    id
}

/// Insert the `CALLBACK` dead letter of the delivery `delivery` of `exec`.
/// Returns its id.
fn insert_callback_dead_letter(path: &std::path::Path, exec: &str, delivery: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, input_json, error, \
                attempts, failed_at) \
             VALUES (?1, ?2, 'completion-callback', 'CALLBACK', ?3, ?4, \
                     'delivery exhausted 5 attempts', 5, ?5)",
            rusqlite::params![
                id,
                delivery,
                exec,
                json!({ "delivery_id": delivery, "state": "COMPLETED" }).to_string(),
                Timestamp::now().as_microsecond(),
            ],
        )
        .unwrap();
    id
}

/// The count of rows of `table` whose `id` is `id`.
fn rows_with_id(path: &std::path::Path, table: &str, id: &str) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row(
            &format!("SELECT COUNT(*) FROM {table} WHERE id = ?1"),
            [id],
            |r| r.get(0),
        )
        .unwrap()
}

/// The states of the delivery rows of `exec`, in index order.
fn delivery_states(path: &std::path::Path, exec: &str) -> Vec<String> {
    let conn = Connection::open(path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT state FROM harvest_completion_deliveries WHERE exec_id = ?1 \
             ORDER BY callback_index",
        )
        .unwrap();
    stmt.query_map([exec], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Start `echo` and drive it to its end. The history replays.
async fn completed_echo(rt: &mut SqliteRuntime) -> String {
    let exec = rt.start_workflow("echo", json!(1)).unwrap();
    assert!(matches!(
        rt.run_until_blocked(exec).await.unwrap(),
        RunState::Completed(_)
    ));
    let report = WorkflowReplayer::new()
        .register_fn("echo", echo_info().handler)
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
    exec.to_string()
}

/// A one-hour policy, applied two hours on.
fn purge_with_two_hours_on(
    rt: &mut SqliteRuntime,
    dry_run: bool,
) -> autumn_harvest_sqlite::PurgeReport {
    let policy = autumn_harvest_sqlite::PurgePolicy::new()
        .max_age(HOUR)
        .dry_run(dry_run);
    rt.purge_with_as_of(
        Timestamp::now() + jiff::SignedDuration::from_hours(2),
        &policy,
    )
    .unwrap()
}

/// Mirrors `retention_preserves_a_failed_callback_delivery_and_its_dead_letter`.
///
/// An operator must still redrive a `FAILED` delivery after its run goes.
/// So the delivery row and its `CALLBACK` dead letter stay, and the dead
/// letter stays in the list.
#[tokio::test]
async fn retention_preserves_a_failed_callback_delivery_and_its_dead_letter() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("purge.sqlite3");
    let mut rt = runtime(&path);
    let exec = completed_echo(&mut rt).await;
    let delivery = insert_delivery(&path, &exec, 0, "FAILED", &json!({ "state": "COMPLETED" }));
    let letter = insert_callback_dead_letter(&path, &exec, &delivery);

    assert_eq!(purge_two_hours_on(&mut rt), 1);

    assert!(matches!(
        rt.describe(exec.parse().unwrap()),
        Err(SqliteError::ExecutionNotFound(_))
    ));
    assert_eq!(
        rows_with_id(&path, "harvest_completion_deliveries", &delivery),
        1,
        "a FAILED delivery survives the retention of its run"
    );
    assert_eq!(
        rows_with_id(&path, "harvest_dead_letters", &letter),
        1,
        "its CALLBACK dead letter survives too"
    );
    assert_eq!(rt.dead_letter_count().unwrap(), 1, "the list still has it");
}

/// The per-run delete of the Postgres purge removes a `DELIVERED` delivery
/// with its run. A `PENDING`, `INFLIGHT` or `FAILED` delivery stays.
#[tokio::test]
async fn retention_deletes_only_the_delivered_deliveries_of_a_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("purge.sqlite3");
    let mut rt = runtime(&path);
    let exec = completed_echo(&mut rt).await;
    for (index, state) in ["DELIVERED", "PENDING", "INFLIGHT", "FAILED"]
        .into_iter()
        .enumerate()
    {
        let index = i64::try_from(index).unwrap();
        insert_delivery(&path, &exec, index, state, &json!({}));
    }

    let report = purge_with_two_hours_on(&mut rt, false);

    assert_eq!(report.removed, 1);
    assert_eq!(
        delivery_states(&path, &exec),
        ["PENDING", "INFLIGHT", "FAILED"],
        "only the DELIVERED row goes with its run"
    );
}

/// Mirrors `retention_reclaims_an_orphaned_delivered_completion_delivery`.
///
/// A delivery can resolve to `DELIVERED` after its run is gone. Each pass
/// deletes such an orphan. An orphan that is not `DELIVERED` stays, and so
/// does a `DELIVERED` row of a live run.
#[tokio::test]
async fn retention_reclaims_an_orphaned_delivered_completion_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("purge.sqlite3");
    let mut rt = runtime(&path);
    let orphan_delivered = insert_delivery(
        &path,
        &uuid::Uuid::new_v4().to_string(),
        0,
        "DELIVERED",
        &json!({}),
    );
    let orphan_failed = insert_delivery(
        &path,
        &uuid::Uuid::new_v4().to_string(),
        0,
        "FAILED",
        &json!({}),
    );
    let live = rt.start_workflow("busy", json!(1)).unwrap();
    rt.run_until_blocked(live).await.unwrap();
    let live_delivered = insert_delivery(&path, &live.to_string(), 0, "DELIVERED", &json!({}));

    let report = purge_with_two_hours_on(&mut rt, false);

    assert_eq!(report.removed, 0, "no run is a candidate");
    assert_eq!(report.reclaimed_deliveries, 1, "{report:?}");
    let table = "harvest_completion_deliveries";
    assert_eq!(rows_with_id(&path, table, &orphan_delivered), 0);
    assert_eq!(
        rows_with_id(&path, table, &orphan_failed),
        1,
        "a FAILED orphan waits for a redrive"
    );
    assert_eq!(
        rows_with_id(&path, table, &live_delivered),
        1,
        "the row of a live run is no orphan"
    );
}

/// A dry run removes nothing, so it reclaims no orphaned delivery.
#[tokio::test]
async fn a_dry_run_reclaims_no_orphaned_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("purge.sqlite3");
    let mut rt = runtime(&path);
    let orphan = insert_delivery(
        &path,
        &uuid::Uuid::new_v4().to_string(),
        0,
        "DELIVERED",
        &json!({}),
    );

    let report = purge_with_two_hours_on(&mut rt, true);

    assert_eq!(report.reclaimed_deliveries, 0);
    assert_eq!(
        rows_with_id(&path, "harvest_completion_deliveries", &orphan),
        1
    );
}

/// The plain purge reclaims an orphan too.
#[tokio::test]
async fn the_plain_purge_reclaims_an_orphaned_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("purge.sqlite3");
    let mut rt = runtime(&path);
    let orphan = insert_delivery(
        &path,
        &uuid::Uuid::new_v4().to_string(),
        0,
        "DELIVERED",
        &json!({}),
    );

    assert_eq!(purge_two_hours_on(&mut rt), 0);
    assert_eq!(
        rows_with_id(&path, "harvest_completion_deliveries", &orphan),
        0
    );
}
