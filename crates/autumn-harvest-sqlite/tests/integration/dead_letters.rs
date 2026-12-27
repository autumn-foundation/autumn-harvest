//! The dead letter queue on the `SQLite` backend.
//!
//! A run that reaches a history cap writes one dead letter, as the Postgres
//! worker does. The list, the aggregate, the replay, the discard and the
//! redrive mirror `redrive_tests.rs`, `history_default_caps_tests.rs` and
//! the DLQ suites of the plugin.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]

use std::sync::{Arc, Mutex};

use autumn_harvest::dlq_model::{
    BulkDlqFilter, DeadLetterReason, DlqAggregateParams, RedriveFilter, RedriveOutcome, dlq_reason,
    merge_dlq_aggregates,
};
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ActivitySpec, RunState, SqliteError, SqliteRuntime};
use rusqlite::Connection;
use serde_json::{Value, json};
use uuid::Uuid;

/// Runs `step` forever. Each turn adds three events.
#[workflow]
async fn endless_loop(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    loop {
        ctx.execute_activity_raw("step", json!(null), "default")
            .await
            .map_err(|e| e.to_string())?;
    }
}

/// Runs four steps, then completes. Thirteen events with its completion.
#[workflow]
async fn four_steps_then_complete(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    for _ in 0..4 {
        ctx.execute_activity_raw("step", json!(null), "default")
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(4)
}

/// Waits for `go`, so the run stays `RUNNING`.
#[workflow]
async fn waits_for_go(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Completes at once.
#[workflow]
async fn echo(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Records each redrive outcome.
#[derive(Debug, Default)]
struct RecordingMetrics {
    redriven: Mutex<Vec<(String, String)>>,
}

impl MetricsRecorder for RecordingMetrics {
    fn record_dlq_redriven(&self, queue: &str, outcome: &str) {
        self.redriven
            .lock()
            .unwrap()
            .push((queue.to_owned(), outcome.to_owned()));
    }
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dead_letters.sqlite3");
    (dir, path)
}

/// A step result of about 500 bytes, so the byte cap is reached fast.
fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&endless_loop_info());
    rt.register_workflow(&four_steps_then_complete_info());
    rt.register_workflow(&waits_for_go_info());
    rt.register_workflow(&echo_info());
    rt.register_activity_raw(
        "step",
        ActivitySpec::new(1, |_: Value| Ok(json!("x".repeat(500)))),
    );
    rt
}

/// Start `workflow` and drive it into the event cap of 10.
async fn fail_at_event_cap(rt: &mut SqliteRuntime, workflow: &str) -> ExecutionId {
    rt.set_history_event_hard_cap(Some(10));
    let exec = rt.start_workflow(workflow, json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    rt.set_history_event_hard_cap(None);
    exec
}

/// Start `endless_loop` and drive it into the byte cap of 2,000.
async fn fail_at_byte_cap(rt: &mut SqliteRuntime) -> ExecutionId {
    rt.set_history_byte_hard_cap(Some(2_000));
    let exec = rt.start_workflow("endless_loop", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    rt.set_history_byte_hard_cap(None);
    exec
}

/// The id of the one dead letter of `exec`.
fn dead_letter_of(rt: &SqliteRuntime, exec: ExecutionId) -> Uuid {
    let rows: Vec<_> = rt
        .list_dead_letters(200, None)
        .unwrap()
        .into_iter()
        .filter(|row| row.workflow_exec_id == Some(exec.as_uuid()))
        .collect();
    assert_eq!(rows.len(), 1, "{rows:?}");
    rows[0].id
}

/// Insert a dead letter for `exec` with a raw connection. A history cap is
/// the one writer here, so this is how a row reaches a run in another state.
fn insert_dead_letter(path: &std::path::Path, exec: ExecutionId, error: &str) -> Uuid {
    let id = Uuid::new_v4();
    Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at, owner, severity, workflow_name, \
                quota_key) \
             VALUES (?1, ?2, 'default', 'workflow', ?3, NULL, '{}', ?4, 3, ?5, NULL, NULL, \
                     NULL, NULL)",
            rusqlite::params![
                id.to_string(),
                Uuid::new_v4().to_string(),
                exec.to_string(),
                error,
                jiff::Timestamp::now().as_microsecond(),
            ],
        )
        .unwrap();
    id
}

fn state_of(path: &std::path::Path, exec: ExecutionId) -> String {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT state FROM harvest_executions WHERE exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap()
}

fn count_events(rt: &SqliteRuntime, exec: ExecutionId, kind: &str) -> usize {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .filter(|event| serde_json::to_value(event).unwrap()["type"] == json!(kind))
        .count()
}

fn dead_letter_exists(rt: &SqliteRuntime, id: Uuid) -> bool {
    rt.list_dead_letters(200, None)
        .unwrap()
        .iter()
        .any(|row| row.id == id)
}

async fn assert_replays(history: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register_fn(
            "four_steps_then_complete",
            four_steps_then_complete_info().handler,
        )
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

// ── The history cap writer ──────────────────────────────────────────────────

/// Mirrors `default_event_cap_fails_a_run_at_fifty_thousand_events`, which
/// asserts the DLQ row of the cap.
#[tokio::test]
async fn a_run_past_the_event_cap_writes_one_dead_letter() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = fail_at_event_cap(&mut rt, "endless_loop").await;

    let rows = rt.list_dead_letters(50, None).unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(row.workflow_exec_id, Some(exec.as_uuid()));
    assert_eq!(row.task_type, "workflow");
    assert_eq!(row.queue_name, "default");
    assert_eq!(row.activity_name, None);
    assert_eq!(row.attempts, 1);
    assert_eq!(row.workflow_name.as_deref(), Some("endless_loop"));
    assert_eq!(row.input, json!(0));
    let reason: DeadLetterReason = serde_json::from_str(&row.error).unwrap();
    assert_eq!(
        reason,
        DeadLetterReason::HistoryCapExceeded {
            count: 11,
            cap: 10,
            workflow_type: "endless_loop".to_string(),
        }
    );
    // The row and the `WorkflowFailed` event hold the same reason.
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        serde_json::to_value(history.last().unwrap()).unwrap(),
        serde_json::to_value(WorkflowEvent::workflow_failed(row.error.clone())).unwrap()
    );
    assert_eq!(rt.dead_letter_count().unwrap(), 1);

    // A later drive reads the stored failure and writes no second row.
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(rt.dead_letter_count().unwrap(), 1);
}

/// Mirrors `default_byte_cap_fails_a_run_at_fifty_mib`.
#[tokio::test]
async fn the_byte_cap_writes_a_history_bytes_dead_letter() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = fail_at_byte_cap(&mut rt).await;

    let rows = rt.list_dead_letters(50, None).unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].workflow_exec_id, Some(exec.as_uuid()));
    let reason: DeadLetterReason = serde_json::from_str(&rows[0].error).unwrap();
    assert!(
        matches!(
            reason,
            DeadLetterReason::HistoryBytesCapExceeded { cap: 2_000, .. }
        ),
        "{reason:?}"
    );
    assert_eq!(dlq_reason(&rows[0].error), "history_bytes_cap_exceeded");
}

#[tokio::test]
async fn the_list_reads_newest_first_and_filters_by_owner() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let first = fail_at_event_cap(&mut rt, "endless_loop").await;
    let owned = rt.start_workflow("waits_for_go", json!(0)).unwrap();
    let second = insert_dead_letter(&path, owned, "boom");
    Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE harvest_dead_letters SET owner = 'team-a' WHERE id = ?1",
            [second.to_string()],
        )
        .unwrap();

    let rows = rt.list_dead_letters(1, None).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, second, "the newest row comes first");
    let owned_rows = rt.list_dead_letters(50, Some("team-a")).unwrap();
    assert_eq!(owned_rows.len(), 1);
    assert_eq!(owned_rows[0].id, second);
    assert_ne!(dead_letter_of(&rt, first), second);
}

// ── Replay ──────────────────────────────────────────────────────────────────

/// Mirrors the `WorkflowNotRunning` refusal of `replay_dead_letter_at`.
#[tokio::test]
async fn replay_of_a_terminal_run_is_refused() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = fail_at_event_cap(&mut rt, "endless_loop").await;
    let id = dead_letter_of(&rt, exec);

    let err = rt.replay_dead_letter(id).unwrap_err();
    assert!(
        matches!(&err, SqliteError::WorkflowNotRunning { state, .. } if state == "FAILED"),
        "{err:?}"
    );
    assert!(dead_letter_exists(&rt, id), "a refusal keeps the row");
}

#[tokio::test]
async fn replay_of_a_running_run_consumes_the_row() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("waits_for_go", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let id = insert_dead_letter(&path, exec, "boom");

    rt.replay_dead_letter(id).unwrap();

    assert!(!dead_letter_exists(&rt, id));
    assert_eq!(state_of(&path, exec), "RUNNING");
    let err = rt.replay_dead_letter(id).unwrap_err();
    assert!(
        matches!(err, SqliteError::DeadLetterNotFound(missing) if missing == id),
        "{err:?}"
    );
}

#[tokio::test]
async fn bulk_replay_reports_each_refused_row() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = fail_at_event_cap(&mut rt, "endless_loop").await;
    let id = dead_letter_of(&rt, exec);
    let filter = BulkDlqFilter {
        dlq_reason: Some("history_cap_exceeded".to_string()),
        ..Default::default()
    };

    let result = rt.bulk_replay_dead_letters(&filter.into()).unwrap();

    assert_eq!(result.matched, 1);
    assert_eq!(result.acted_on, 0);
    assert_eq!(result.failures.len(), 1);
    assert_eq!(result.failures[0].id, id.to_string());
    assert!(dead_letter_exists(&rt, id));
}

// ── Discard ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn bulk_discard_deletes_the_rows_of_the_cause() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let by_count = fail_at_event_cap(&mut rt, "endless_loop").await;
    let by_bytes = fail_at_byte_cap(&mut rt).await;
    let filter = BulkDlqFilter {
        dlq_reason: Some("history_bytes_cap_exceeded".to_string()),
        dry_run: true,
        ..Default::default()
    };

    let preview = rt
        .bulk_discard_dead_letters(&filter.clone().into())
        .unwrap();
    assert!(preview.dry_run);
    assert_eq!(preview.matched, 1);
    assert_eq!(preview.ids, vec![dead_letter_of(&rt, by_bytes).to_string()]);
    assert_eq!(
        rt.dead_letter_count().unwrap(),
        2,
        "a dry run deletes nothing"
    );

    let done = rt
        .bulk_discard_dead_letters(
            &BulkDlqFilter {
                dry_run: false,
                ..filter
            }
            .into(),
        )
        .unwrap();
    assert_eq!(done.acted_on, 1);
    assert_eq!(done.skipped, 0);
    assert_eq!(rt.dead_letter_count().unwrap(), 1);
    dead_letter_of(&rt, by_count);
    assert_eq!(
        state_of(&path, by_bytes),
        "FAILED",
        "a discard keeps the run"
    );
}

#[tokio::test]
async fn a_discard_batch_skips_a_missing_id() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = fail_at_event_cap(&mut rt, "endless_loop").await;
    let id = dead_letter_of(&rt, exec);

    let deleted = rt
        .discard_dead_letters_batch(&[id, Uuid::new_v4()])
        .unwrap();

    assert_eq!(deleted, vec![id]);
    assert_eq!(rt.dead_letter_count().unwrap(), 0);
}

// ── Redrive ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn redrive_failed_execution_reactivates_and_appends() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = fail_at_event_cap(&mut rt, "endless_loop").await;
    let id = dead_letter_of(&rt, exec);
    assert_eq!(count_events(&rt, exec, "WorkflowFailed"), 1);

    let outcome = rt.redrive_dead_letter(id, Some("fixed")).unwrap();

    assert!(
        matches!(outcome, RedriveOutcome::Redriven(_)),
        "{outcome:?}"
    );
    assert_eq!(state_of(&path, exec), "RUNNING");
    assert_eq!(count_events(&rt, exec, "WorkflowRedriven"), 1);
    assert_eq!(count_events(&rt, exec, "WorkflowFailed"), 1);
    let history = rt.load_history(exec).unwrap();
    assert!(
        matches!(
            history.last().unwrap(),
            WorkflowEvent::WorkflowRedriven { dead_letter_id, reason, .. }
                if *dead_letter_id == id && reason.as_deref() == Some("fixed")
        ),
        "{:?}",
        history.last()
    );
    assert!(!dead_letter_exists(&rt, id));
}

#[tokio::test]
async fn redrive_idempotent_second_call_skips() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = fail_at_event_cap(&mut rt, "endless_loop").await;
    let id = dead_letter_of(&rt, exec);

    let first = rt.redrive_dead_letter(id, None).unwrap();
    assert!(matches!(first, RedriveOutcome::Redriven(_)), "{first:?}");
    let second = rt.redrive_dead_letter(id, None).unwrap();

    assert_eq!(second, RedriveOutcome::Skipped);
    assert_eq!(count_events(&rt, exec, "WorkflowRedriven"), 1);
}

#[tokio::test]
async fn redrive_running_execution_is_skip_noop() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("waits_for_go", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let id = insert_dead_letter(&path, exec, "boom");

    let outcome = rt.redrive_dead_letter(id, None).unwrap();

    assert_eq!(outcome, RedriveOutcome::Skipped);
    assert_eq!(count_events(&rt, exec, "WorkflowRedriven"), 0);
    assert!(!dead_letter_exists(&rt, id), "the stale row converges");
}

#[tokio::test]
async fn redrive_completed_execution_is_rejected() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("echo", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let id = insert_dead_letter(&path, exec, "boom");

    let err = rt.redrive_dead_letter(id, None).unwrap_err();

    assert!(
        err.to_string().to_lowercase().contains("not resurrectable"),
        "{err}"
    );
    assert!(dead_letter_exists(&rt, id));
    assert_eq!(state_of(&path, exec), "COMPLETED");
}

#[tokio::test]
async fn redrive_cancelled_execution_is_rejected() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("waits_for_go", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.cancel(exec, "stop").unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(state_of(&path, exec), "CANCELLED");
    let id = insert_dead_letter(&path, exec, "boom");

    let err = rt.redrive_dead_letter(id, None).unwrap_err();

    assert!(
        err.to_string().to_lowercase().contains("not resurrectable"),
        "{err}"
    );
    assert!(dead_letter_exists(&rt, id));
}

#[tokio::test]
async fn redrive_of_an_erased_run_is_refused() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = fail_at_event_cap(&mut rt, "endless_loop").await;
    let id = dead_letter_of(&rt, exec);
    rt.erase_workflow_payloads(exec, "gdpr").unwrap();

    let err = rt.redrive_dead_letter(id, None).unwrap_err();

    assert!(err.to_string().contains("erased payloads"), "{err}");
    assert_eq!(state_of(&path, exec), "FAILED");
    assert!(dead_letter_exists(&rt, id));
}

#[tokio::test]
async fn bulk_redrive_respects_max_matched_vs_redriven() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let metrics = Arc::new(RecordingMetrics::default());
    rt.set_metrics(metrics.clone());
    for _ in 0..5 {
        fail_at_event_cap(&mut rt, "endless_loop").await;
    }
    let filter = RedriveFilter {
        queue: Some("default".to_string()),
        max: Some(2),
        spread_secs: Some(0),
        ..Default::default()
    };

    let result = rt.redrive_dead_letters(&filter, None).unwrap();

    assert_eq!(
        result.matched, 5,
        "matched must reflect the full filter set"
    );
    assert_eq!(result.redriven, 2, "max caps the redriven set");
    assert_eq!(result.failed, 0);
    assert_eq!(result.ids.len(), 2);
    assert_eq!(rt.dead_letter_count().unwrap(), 3);
    let recorded = metrics.redriven.lock().unwrap().clone();
    assert_eq!(
        *recorded,
        vec![("default".to_string(), "redriven".to_string()); 2]
    );
}

#[tokio::test]
async fn bulk_redrive_dry_run_mutates_nothing() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = fail_at_event_cap(&mut rt, "endless_loop").await;
    let id = dead_letter_of(&rt, exec);
    let filter = RedriveFilter {
        queue: Some("default".to_string()),
        dry_run: true,
        ..Default::default()
    };

    let result = rt.redrive_dead_letters(&filter, None).unwrap();

    assert!(result.dry_run);
    assert_eq!(result.matched, 1);
    assert_eq!(result.redriven, 0);
    assert_eq!(result.ids, vec![id.to_string()]);
    assert_eq!(state_of(&path, exec), "FAILED");
    assert_eq!(count_events(&rt, exec, "WorkflowRedriven"), 0);
    assert!(dead_letter_exists(&rt, id));
}

#[tokio::test]
async fn redrive_by_explicit_ids_targets_only_those_rows() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let a = fail_at_event_cap(&mut rt, "endless_loop").await;
    let b = fail_at_event_cap(&mut rt, "endless_loop").await;
    let (a, b) = (dead_letter_of(&rt, a), dead_letter_of(&rt, b));
    let filter = RedriveFilter {
        dead_letter_ids: Some(vec![a]),
        ..Default::default()
    };

    let result = rt.redrive_dead_letters(&filter, None).unwrap();

    assert_eq!(result.matched, 1);
    assert_eq!(result.redriven, 1);
    assert!(!dead_letter_exists(&rt, a));
    assert!(dead_letter_exists(&rt, b));
}

#[tokio::test]
async fn redrive_filter_dimensions_select_the_right_subset() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let by_count = fail_at_event_cap(&mut rt, "endless_loop").await;
    let by_bytes = fail_at_byte_cap(&mut rt).await;
    let (other, target) = (dead_letter_of(&rt, by_count), dead_letter_of(&rt, by_bytes));
    // `error_contains` matches without case, so it selects the byte cap only.
    let filter = RedriveFilter {
        error_contains: Some("HISTORYBYTES".to_string()),
        ..Default::default()
    };

    let result = rt.redrive_dead_letters(&filter, None).unwrap();

    assert_eq!(result.matched, 1);
    assert_eq!(result.redriven, 1);
    assert!(!dead_letter_exists(&rt, target));
    assert!(dead_letter_exists(&rt, other));
}

#[tokio::test]
async fn redrive_reports_a_rejected_row_as_failed() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let metrics = Arc::new(RecordingMetrics::default());
    rt.set_metrics(metrics.clone());
    fail_at_event_cap(&mut rt, "endless_loop").await;
    let done = rt.start_workflow("echo", json!(1)).unwrap();
    rt.run_until_blocked(done).await.unwrap();
    insert_dead_letter(&path, done, "boom");
    let filter = RedriveFilter {
        queue: Some("default".to_string()),
        ..Default::default()
    };

    let result = rt.redrive_dead_letters(&filter, None).unwrap();

    assert_eq!(result.redriven, 1);
    assert_eq!(result.failed, 1);
    let recorded = metrics.redriven.lock().unwrap().clone();
    assert!(recorded.contains(&("default".to_string(), "redriven".to_string())));
    assert!(recorded.contains(&("default".to_string(), "failed".to_string())));
}

#[tokio::test]
async fn a_spread_redrive_holds_each_run_until_its_slot() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let first = fail_at_event_cap(&mut rt, "endless_loop").await;
    let second = fail_at_event_cap(&mut rt, "endless_loop").await;
    let filter = RedriveFilter {
        queue: Some("default".to_string()),
        spread_secs: Some(3_600),
        ..Default::default()
    };

    let result = rt.redrive_dead_letters(&filter, None).unwrap();

    assert_eq!(result.redriven, 2);
    // The second row lands in the second half of the window, so its run
    // waits for its slot.
    assert_eq!(state_of(&path, second), "RUNNING");
    let state = rt.run_until_blocked(second).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    assert_eq!(state_of(&path, first), "RUNNING");
}

/// Mirrors `a_redriven_history_re_dispatches_the_work_its_failing_cycle_abandoned`:
/// the reopened run resumes, and its whole history replays.
#[tokio::test]
async fn a_redriven_history_replays_with_replay_succeeded() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = fail_at_event_cap(&mut rt, "four_steps_then_complete").await;
    let id = dead_letter_of(&rt, exec);

    rt.redrive_dead_letter(id, Some("cap raised")).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(4)),
        "{state:?}"
    );
    assert_eq!(state_of(&path, exec), "COMPLETED");
    assert_replays(rt.load_history(exec).unwrap()).await;
}

// ── Aggregate ───────────────────────────────────────────────────────────────

/// The fixture of `dlq_aggregate_integration.rs`: the larger group first.
#[tokio::test]
async fn aggregate_group_by_dlq_reason_orders_by_count() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    fail_at_event_cap(&mut rt, "endless_loop").await;
    fail_at_event_cap(&mut rt, "endless_loop").await;
    fail_at_byte_cap(&mut rt).await;
    let params = DlqAggregateParams::from_query_pairs(
        &[("group_by".to_string(), "dlq_reason".to_string())],
        jiff::Timestamp::now(),
    )
    .unwrap();

    let partial = rt.aggregate_dead_letters(&params).unwrap();
    let merged = merge_dlq_aggregates(&params, vec![partial]);

    assert_eq!(merged.total, 3);
    assert_eq!(merged.filtered_total, 3);
    assert!(!merged.truncated);
    assert_eq!(merged.groups.len(), 2);
    assert_eq!(
        merged.groups[0].key,
        json!({ "dlq_reason": "history_cap_exceeded" })
    );
    assert_eq!(merged.groups[0].count, 2);
    assert_eq!(merged.groups[0].sample_dead_letter_ids.len(), 2);
    assert_eq!(
        merged.groups[1].key,
        json!({ "dlq_reason": "history_bytes_cap_exceeded" })
    );
    assert_eq!(merged.groups[1].count, 1);
}

#[tokio::test]
async fn aggregate_groups_by_workflow_name_and_filters() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    fail_at_event_cap(&mut rt, "endless_loop").await;
    fail_at_event_cap(&mut rt, "four_steps_then_complete").await;
    let params = DlqAggregateParams::from_query_pairs(
        &[
            ("group_by".to_string(), "workflow_name".to_string()),
            ("workflow_name".to_string(), "endless_loop".to_string()),
        ],
        jiff::Timestamp::now(),
    )
    .unwrap();

    let partial = rt.aggregate_dead_letters(&params).unwrap();
    let merged = merge_dlq_aggregates(&params, vec![partial]);

    assert_eq!(merged.total, 2);
    assert_eq!(merged.filtered_total, 1);
    assert_eq!(
        merged.groups[0].key,
        json!({ "workflow_name": "endless_loop" })
    );
}

// ── The status report reads ──────────────────────────────────────────────────

/// The newest age rounds up to whole seconds, as the Postgres
/// `DLQ_NEWEST_AGE_SQL` rounds it. An empty table has no age.
#[tokio::test]
async fn the_newest_dead_letter_age_rounds_up_to_whole_seconds() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("waits_for_go", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let reader = autumn_harvest_sqlite::SqliteReader::open(&path).unwrap();
    let now = jiff::Timestamp::now();
    assert_eq!(reader.dead_letter_newest_age_secs(now).unwrap(), None);

    let id = insert_dead_letter(&path, exec, "boom");
    let stamp = |micros: i64| {
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE harvest_dead_letters SET failed_at = ?2 WHERE id = ?1",
                rusqlite::params![id.to_string(), micros],
            )
            .unwrap();
    };
    let at = now.as_microsecond();
    stamp(at - 90_000_001);
    assert_eq!(reader.dead_letter_newest_age_secs(now).unwrap(), Some(91));
    stamp(at - 90_000_000);
    assert_eq!(reader.dead_letter_newest_age_secs(now).unwrap(), Some(90));
    stamp(at + 1_500_000);
    assert_eq!(reader.dead_letter_newest_age_secs(now).unwrap(), Some(-1));
    let newer = insert_dead_letter(&path, exec, "later");
    Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE harvest_dead_letters SET failed_at = ?2 WHERE id = ?1",
            rusqlite::params![newer.to_string(), at - 5_000_000],
        )
        .unwrap();
    stamp(at - 3_600_000_000);
    assert_eq!(
        reader.dead_letter_newest_age_secs(now).unwrap(),
        Some(5),
        "the newest row gives the age"
    );
}

/// The stalled count reads the runs of the stalled list, and stops at its
/// bound, as the Postgres status report counts at most its cap.
#[tokio::test]
async fn the_stalled_count_stops_at_its_bound() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    for _ in 0..3 {
        let exec = rt.start_workflow("waits_for_go", json!(0)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
    }
    let reader = autumn_harvest_sqlite::SqliteReader::open(&path).unwrap();
    let now = jiff::Timestamp::now();
    let query = |since: jiff::Timestamp| autumn_harvest_sqlite::StalledQuery {
        filter: autumn_harvest_sqlite::ExecutionFilter::new(),
        since,
        now,
        include_sleeping: false,
    };
    let later = now + jiff::SignedDuration::from_secs(60);
    assert_eq!(reader.stalled(&query(later)).unwrap().len(), 3);
    assert_eq!(reader.count_stalled(&query(later), 10).unwrap(), 3);
    assert_eq!(reader.count_stalled(&query(later), 2).unwrap(), 2);
    assert_eq!(reader.count_stalled(&query(later), 0).unwrap(), 0);
    let earlier = now - jiff::SignedDuration::from_secs(3_600);
    assert_eq!(
        reader.count_stalled(&query(earlier), 10).unwrap(),
        0,
        "a run with a recent event is not stalled"
    );
}
