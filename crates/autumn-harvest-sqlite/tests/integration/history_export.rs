//! The candidate reads of the batch history export and of the stratified
//! history sample on the `SQLite` backend.
//!
//! The Postgres twins are the batch tests of
//! `crates/autumn-harvest-plugin/tests/history_export_integration.rs` and the
//! sample tests of `replay_sample_export_integration.rs`. The batch read keys
//! each run by the time of its newest event, as the Postgres candidate query
//! does. The sample read ranks the in-flight runs of each type by start time,
//! as the Postgres sample query does.

// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]

use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::replay_sample::{MAX_SAMPLE_TOTAL, SampleOrder};
use autumn_harvest::testing::{HistorySnapshot, ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ExecutionId, HistoryExportFilter, HistoryExportRow, HistorySampleFilter, HistorySampleRow,
    RunState, SqliteReader, SqliteRuntime,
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

// ── The stratified sample read ───────────────────────────────────────────────

/// `export_wait` under the name `name`, so one body serves many types.
fn waiter_named(name: &'static str) -> WorkflowInfo {
    WorkflowInfo {
        name,
        ..export_wait_info()
    }
}

fn sample_filter() -> HistorySampleFilter {
    HistorySampleFilter {
        states: vec!["PAUSED".to_owned(), "RUNNING".to_owned()],
        workflow_name: None,
        per_workflow: 50,
        order: SampleOrder::Oldest,
        max_total: MAX_SAMPLE_TOTAL,
    }
}

fn sample_ids(rows: &[HistorySampleRow]) -> Vec<ExecutionId> {
    rows.iter().map(|row| row.exec_id).collect()
}

/// The start time `seconds` after a fixed base.
fn at(seconds: i64) -> Timestamp {
    Timestamp::from_second(1_767_225_600 + seconds).unwrap()
}

/// Mirrors `sample_is_stratified_per_workflow_type_and_reports_coverage`.
/// Each type gives its own first runs by start time, and each row counts
/// the runs of its type. A terminal run is not in flight.
#[tokio::test]
async fn the_sample_takes_each_type_from_the_start_order_and_counts_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    rt.register_workflow(&waiter_named("sample_quiet"));
    let mut noisy = Vec::new();
    for index in 0..4 {
        let exec = run(&mut rt, "export_wait").await;
        set_started_at(&path, exec, at(10 - index));
        noisy.push(exec);
    }
    let quiet = run(&mut rt, "sample_quiet").await;
    set_started_at(&path, quiet, at(100));
    run(&mut rt, "export_echo").await;

    let reader = SqliteReader::open(&path).unwrap();
    let oldest = reader
        .history_sample_rows(&HistorySampleFilter {
            per_workflow: 2,
            ..sample_filter()
        })
        .unwrap();
    assert_eq!(sample_ids(&oldest), vec![noisy[3], noisy[2], quiet]);
    assert_eq!(oldest[0].workflow_name, "export_wait");
    assert_eq!(oldest[0].in_flight_total, 4);
    assert_eq!(oldest[0].state, "RUNNING");
    assert_eq!(oldest[0].started_at, at(7));
    assert_eq!(oldest[0].workflow_id, noisy[3].to_string());
    assert_eq!(oldest[0].parent, None);
    assert_eq!(oldest[2].in_flight_total, 1);

    let newest = reader
        .history_sample_rows(&HistorySampleFilter {
            per_workflow: 2,
            order: SampleOrder::Newest,
            ..sample_filter()
        })
        .unwrap();
    assert_eq!(sample_ids(&newest), vec![noisy[0], noisy[1], quiet]);

    // A sampled history replays as the canary replays a waiting run.
    let replay = reader.stored_replay_input(quiet).unwrap();
    let (execution_timeout, deadline_at) = replay.deadline();
    let snapshot = HistorySnapshot {
        workflow_name: "sample_quiet".to_owned(),
        execution_id: quiet,
        parent_execution_id: None,
        execution_timeout,
        deadline_at,
        events: replay.into_history(),
        context_headers: None,
        start_provenance: None,
        workflow_id: Some(quiet.to_string()),
        queue_name: None,
    };
    let report = WorkflowReplayer::new()
        .register(vec![waiter_named("sample_quiet")])
        .replay_canary_snapshot(snapshot)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Mirrors `paused_executions_are_sampled_by_default`,
/// `caller_specified_states_narrow_the_sample` and
/// `workflow_name_filter_narrows_the_sample`.
#[tokio::test]
async fn the_sample_takes_the_states_and_the_workflow_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    rt.register_workflow(&waiter_named("sample_other"));
    let running = run(&mut rt, "export_wait").await;
    set_started_at(&path, running, at(0));
    let paused = run(&mut rt, "export_wait").await;
    set_started_at(&path, paused, at(1));
    rt.pause_workflow(paused, None, "test").unwrap();
    let other = run(&mut rt, "sample_other").await;

    let reader = SqliteReader::open(&path).unwrap();
    let both = reader.history_sample_rows(&sample_filter()).unwrap();
    assert_eq!(sample_ids(&both), vec![running, paused, other]);
    assert_eq!(both[1].state, "PAUSED");
    let only_running = reader
        .history_sample_rows(&HistorySampleFilter {
            states: vec!["RUNNING".to_owned()],
            ..sample_filter()
        })
        .unwrap();
    assert_eq!(sample_ids(&only_running), vec![running, other]);
    assert_eq!(only_running[0].in_flight_total, 1);
    let named = reader
        .history_sample_rows(&HistorySampleFilter {
            workflow_name: Some("sample_other".to_owned()),
            ..sample_filter()
        })
        .unwrap();
    assert_eq!(sample_ids(&named), vec![other]);
}

/// Mirrors `many_types_keep_their_population_census_under_the_discovery_bound`.
/// The budget lowers the share of each type, but each type keeps one row and
/// its whole count.
#[tokio::test]
async fn the_budget_keeps_one_row_and_the_count_of_each_type() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    let names = ["sample_a", "sample_b", "sample_c"];
    for name in names {
        rt.register_workflow(&waiter_named(name));
        for _ in 0..2 {
            run(&mut rt, name).await;
        }
    }

    let reader = SqliteReader::open(&path).unwrap();
    let rows = reader
        .history_sample_rows(&HistorySampleFilter {
            max_total: 2,
            ..sample_filter()
        })
        .unwrap();
    let got: Vec<(&str, u64)> = rows
        .iter()
        .map(|row| (row.workflow_name.as_str(), row.in_flight_total))
        .collect();
    assert_eq!(got, vec![("sample_a", 2), ("sample_b", 2), ("sample_c", 2)]);

    let shared = reader
        .history_sample_rows(&HistorySampleFilter {
            max_total: 4,
            ..sample_filter()
        })
        .unwrap();
    assert_eq!(shared.len(), 3, "4 / 3 types is one row each: {shared:?}");
    let wide = reader.history_sample_rows(&sample_filter()).unwrap();
    assert_eq!(wide.len(), 6, "{wide:?}");
}

/// The read binds the core canary prefix and compares a prefix, never a
/// `LIKE` pattern. A name that only a `LIKE` wildcard matches stays in.
#[tokio::test]
async fn the_sample_binds_the_core_canary_prefix() {
    let canary: &'static str = Box::leak(
        format!(
            "{}__default",
            autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX
        )
        .into_boxed_str(),
    );
    let lookalike = "xxharvest_canary_probe__default";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    rt.register_workflow(&waiter_named(canary));
    rt.register_workflow(&waiter_named(lookalike));
    run(&mut rt, canary).await;
    let kept = run(&mut rt, lookalike).await;
    let real = run(&mut rt, "export_wait").await;

    let reader = SqliteReader::open(&path).unwrap();
    let rows = reader.history_sample_rows(&sample_filter()).unwrap();
    let got: std::collections::BTreeSet<_> = rows.iter().map(|row| row.exec_id.as_uuid()).collect();
    let want = std::collections::BTreeSet::from([kept.as_uuid(), real.as_uuid()]);
    assert_eq!(got, want, "{rows:?}");
    assert!(rows.iter().all(|row| row.workflow_name != canary));
}

/// A run with no start time sorts at the Unix epoch, before each run that
/// has one.
#[tokio::test]
async fn a_run_with_no_start_time_sorts_at_the_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    let dated = run(&mut rt, "export_wait").await;
    set_started_at(&path, dated, at(0));
    let undated = run(&mut rt, "export_wait").await;
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE harvest_executions SET started_at = NULL WHERE exec_id = ?1",
        [undated.to_string()],
    )
    .unwrap();

    let reader = SqliteReader::open(&path).unwrap();
    let rows = reader
        .history_sample_rows(&HistorySampleFilter {
            per_workflow: 1,
            ..sample_filter()
        })
        .unwrap();
    assert_eq!(sample_ids(&rows), vec![undated]);
    assert_eq!(rows[0].started_at, Timestamp::UNIX_EPOCH);
    assert_eq!(rows[0].in_flight_total, 2);
}
