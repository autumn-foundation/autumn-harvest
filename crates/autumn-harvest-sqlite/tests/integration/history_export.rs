//! The candidate read of the batch history export on the `SQLite` backend.
//!
//! The Postgres twins are the batch tests of
//! `crates/autumn-harvest-plugin/tests/history_export_integration.rs`. The
//! read keys each run by the time of its newest event, as the Postgres
//! candidate query does.

// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]

use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{HistorySnapshot, ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ExecutionId, HistoryExportFilter, HistoryExportRow, RunState, SqliteReader, SqliteRuntime,
};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

/// Waits for `go`, then returns its input.
#[workflow]
async fn export_wait(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Returns its input.
#[workflow]
async fn export_echo(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&export_wait_info());
    rt.register_workflow(&export_echo_info());
    rt
}

/// Start `workflow` and drive it until it blocks or ends.
async fn run(rt: &mut SqliteRuntime, workflow: &str) -> ExecutionId {
    let exec = rt.start_workflow(workflow, json!({ "n": 1 })).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingSignal(_) | RunState::Completed(_)),
        "{state:?}"
    );
    // Each run gets its own event microseconds, so the order is by run.
    tokio::time::sleep(Duration::from_millis(2)).await;
    exec
}

fn filter() -> HistoryExportFilter {
    HistoryExportFilter {
        limit: 100,
        ..HistoryExportFilter::default()
    }
}

fn ids(rows: &[HistoryExportRow]) -> Vec<ExecutionId> {
    rows.iter().map(|row| row.exec_id).collect()
}

/// Move the start time of `exec` to `at`. The history keeps its own times.
fn set_started_at(path: &std::path::Path, exec: ExecutionId, at: Timestamp) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute(
        "UPDATE harvest_executions SET started_at = ?1 WHERE exec_id = ?2",
        rusqlite::params![at.as_microsecond(), exec.to_string()],
    )
    .unwrap();
}

/// Mirrors `batch_limit_is_applied_after_global_history_timestamp_ordering`.
/// The order is by the newest event, not by the start time.
#[tokio::test]
async fn the_rows_are_newest_history_first_and_take_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    let first = run(&mut rt, "export_echo").await;
    let second = run(&mut rt, "export_echo").await;
    let third = run(&mut rt, "export_echo").await;
    // The oldest history has the newest start, so a start-time order fails.
    let long_ago = Timestamp::now() - SignedDuration::from_hours(48);
    set_started_at(&path, third, long_ago);
    set_started_at(&path, second, long_ago + SignedDuration::from_hours(1));
    set_started_at(&path, first, Timestamp::now());

    let reader = SqliteReader::open(&path).unwrap();
    let rows = reader.history_export_rows(&filter()).unwrap();
    assert_eq!(ids(&rows), vec![third, second, first]);
    assert!(rows[0].last_history_event_at >= rows[1].last_history_event_at);

    let two = reader
        .history_export_rows(&HistoryExportFilter {
            limit: 2,
            ..filter()
        })
        .unwrap();
    assert_eq!(ids(&two), vec![third, second]);
    assert_eq!(two[0].workflow_name, "export_echo");
    assert_eq!(two[0].state, "COMPLETED");
    assert_eq!(two[0].workflow_id, third.to_string());
    assert_eq!(two[0].parent, None);
}

/// Mirrors `batch_redacted_history_export_filters_and_reports_shard_coverage`.
#[tokio::test]
async fn the_rows_take_the_workflow_name_and_the_states() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    let waiting = run(&mut rt, "export_wait").await;
    let done = run(&mut rt, "export_echo").await;

    let reader = SqliteReader::open(&path).unwrap();
    let named = reader
        .history_export_rows(&HistoryExportFilter {
            workflow_name: Some("export_wait".to_owned()),
            ..filter()
        })
        .unwrap();
    assert_eq!(ids(&named), vec![waiting]);
    let terminal = reader
        .history_export_rows(&HistoryExportFilter {
            states: vec!["COMPLETED".to_owned(), "FAILED".to_owned()],
            ..filter()
        })
        .unwrap();
    assert_eq!(ids(&terminal), vec![done]);
    let none = reader
        .history_export_rows(&HistoryExportFilter {
            workflow_name: Some("unknown".to_owned()),
            ..filter()
        })
        .unwrap();
    assert_eq!(ids(&none), Vec::<ExecutionId>::new());
}

/// Mirrors `batch_updated_window_uses_latest_history_event_timestamp`.
#[tokio::test]
async fn the_updated_window_uses_the_newest_event_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    let exec = run(&mut rt, "export_wait").await;
    set_started_at(
        &path,
        exec,
        Timestamp::now() - SignedDuration::from_hours(720),
    );

    let reader = SqliteReader::open(&path).unwrap();
    let hour_ago = Timestamp::now() - SignedDuration::from_hours(1);
    let after = reader
        .history_export_rows(&HistoryExportFilter {
            updated_after: Some(hour_ago),
            ..filter()
        })
        .unwrap();
    assert_eq!(ids(&after), vec![exec]);
    let before = reader
        .history_export_rows(&HistoryExportFilter {
            updated_before: Some(hour_ago),
            ..filter()
        })
        .unwrap();
    assert!(before.is_empty(), "{before:?}");
    assert!(after[0].last_history_event_at >= hour_ago);
}

/// Each selected run replays clean from its stored history. The waiting run
/// replays as far as its history goes.
#[tokio::test]
async fn each_row_replays_from_its_stored_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    run(&mut rt, "export_wait").await;
    run(&mut rt, "export_echo").await;

    let reader = SqliteReader::open(&path).unwrap();
    let rows = reader.history_export_rows(&filter()).unwrap();
    assert_eq!(rows.len(), 2);
    let replayer = WorkflowReplayer::new().register(vec![export_wait_info(), export_echo_info()]);
    for row in &rows {
        let replay = reader.stored_replay_input(row.exec_id).unwrap();
        let (execution_timeout, deadline_at) = replay.deadline();
        let snapshot = HistorySnapshot {
            workflow_name: row.workflow_name.clone(),
            execution_id: row.exec_id,
            parent_execution_id: row.parent,
            execution_timeout,
            deadline_at,
            events: replay.into_history(),
            context_headers: None,
            start_provenance: None,
            workflow_id: Some(row.workflow_id.clone()),
            queue_name: None,
        };
        // A run that still waits replays as the canary replays it.
        let report = if row.state == "RUNNING" {
            replayer.replay_canary_snapshot(snapshot).await
        } else {
            replayer.replay_from_snapshot(snapshot).await
        };
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}
