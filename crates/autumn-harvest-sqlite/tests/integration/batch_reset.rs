//! Batch reset on the `SQLite` backend.
//!
//! Each test mirrors a rule of the Postgres `POST /workflows/batch_reset`.
//! The filter picks a cohort. Each run of the cohort is reset, skipped with a
//! typed reason, or previewed. No run is left out of the report.

// The `#[workflow]` macro reads its input through an underscore binding.
#![allow(clippy::used_underscore_binding)]

use autumn_harvest::batch::BatchFilter;
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{
    BatchResetItem, BatchResetOutcome, ResetPoint, ResetSignalReapplyPolicy, ResetSkipReason,
};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    BATCH_RESET_MAX_COHORT, BatchResetRequest, ExecutionId, RunState, SqliteError, SqliteRuntime,
    StartOptions,
};
use serde_json::{Value, json};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Waits for `go`. It fails on the payload `"fail"`, and returns any other
/// payload.
#[workflow]
async fn waits_then_fails(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    if go == json!("fail") {
        return Err("boom".to_string());
    }
    Ok(go)
}

/// Waits for `go` and returns its payload.
#[workflow]
async fn waits(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Spawns `waits` as an awaited child and returns its output.
#[workflow]
async fn awaits_a_child(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("waits", json!(0))
        .await
        .map_err(|e| e.to_string())
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&waits_then_fails_info());
    rt.register_workflow(&waits_info());
    rt.register_workflow(&awaits_a_child_info());
    rt
}

/// The Postgres test body: the failed cohort of one type, reset to event 0.
fn failed_cohort(preview: bool) -> BatchResetRequest {
    BatchResetRequest {
        filter: BatchFilter {
            states: vec![
                "FAILED".to_string(),
                "CANCELLED".to_string(),
                "TIMED_OUT".to_string(),
            ],
            workflow_name: Some("waits_then_fails".to_string()),
            search_attrs: Vec::new(),
        },
        reset_point: ResetPoint::EventId { event_id: 0 },
        reason: "replay the failed cohort".to_string(),
        operator_id: "oncall".to_string(),
        signal_reapply: ResetSignalReapplyPolicy::Drop,
        preview,
    }
}

/// A run of `waits_then_fails` that ended `FAILED`.
async fn failed_run(rt: &mut SqliteRuntime, workflow_id: &str) -> ExecutionId {
    let exec = rt
        .start_workflow_with_id("waits_then_fails", workflow_id, json!(1))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.send_signal(exec, "go", json!("fail")).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    exec
}

/// Tombstones the input of `exec`, as an erasure does.
fn erase(path: &std::path::Path, exec: ExecutionId) {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.execute(
        "UPDATE harvest_executions SET input_json = '{\"_harvest_erased\":true}' \
         WHERE exec_id = ?1",
        [exec.to_string()],
    )
    .unwrap();
}

/// The number of runs that started from `exec`.
fn fork_count(path: &std::path::Path, exec: ExecutionId) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT COUNT(*) FROM harvest_executions WHERE start_source_ref = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

fn state(path: &std::path::Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT state FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

fn item(items: &[BatchResetItem], exec: ExecutionId) -> &BatchResetItem {
    items
        .iter()
        .find(|item| item.exec_id == exec.to_string())
        .unwrap_or_else(|| panic!("no item for {exec}: {items:?}"))
}

fn invalid_batch(error: SqliteError) -> String {
    match error {
        SqliteError::InvalidBatch(message) => message,
        other => panic!("expected an invalid batch, got {other:?}"),
    }
}

// ── The cohort ───────────────────────────────────────────────────────────────

// Mirrors `batch_reset_skips_an_erased_source_and_resets_the_rest`.
#[tokio::test]
async fn a_batch_reset_skips_an_erased_source_and_resets_the_rest() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let erased = failed_run(&mut rt, "wf-batch-erased").await;
    let intact = failed_run(&mut rt, "wf-batch-intact").await;
    erase(&path, erased);

    let report = rt.batch_reset(&failed_cohort(false)).unwrap();

    assert!(!report.preview);
    assert_eq!(report.total, 2, "{report:?}");
    assert_eq!(report.reset_count, 1, "{report:?}");
    assert_eq!(report.skipped_count, 1, "{report:?}");

    let skipped = item(&report.items, erased);
    assert_eq!(skipped.outcome, BatchResetOutcome::Skipped);
    assert_eq!(skipped.skip_reason, Some(ResetSkipReason::ErasedSource));
    assert_eq!(skipped.new_exec_id, None);
    assert_eq!(fork_count(&path, erased), 0);
    assert_eq!(state(&path, erased), "FAILED");

    let reset = item(&report.items, intact);
    assert_eq!(reset.outcome, BatchResetOutcome::Reset);
    assert_eq!(reset.resolved_event_id, Some(0));
    assert_eq!(reset.skip_reason, None);
    assert_eq!(fork_count(&path, intact), 1);
    assert_eq!(state(&path, intact), "TERMINATED");

    // The wire shape is the Postgres shape.
    let wire = serde_json::to_value(skipped).unwrap();
    assert_eq!(wire["outcome"], json!("skipped"));
    assert_eq!(wire["skip_reason"], json!({ "type": "erased_source" }));
    assert!(wire.get("new_exec_id").is_none(), "{wire}");

    // The new run waits for `go` again, completes, and its history replays.
    let fork: ExecutionId = reset.new_exec_id.as_deref().unwrap().parse().unwrap();
    let state = rt.run_until_blocked(fork).await.unwrap();
    assert!(
        matches!(&state, RunState::WaitingSignal(name) if name == "go"),
        "{state:?}"
    );
    rt.send_signal(fork, "go", json!("ok")).unwrap();
    let state = rt.run_until_blocked(fork).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let report = WorkflowReplayer::new()
        .register_fn("waits_then_fails", waits_then_fails_info().handler)
        .replay_from_events(rt.load_history(fork).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

// Mirrors `batch_reset_preview_reports_an_erased_source_as_skipped`.
#[tokio::test]
async fn a_batch_reset_preview_reports_an_erased_source_as_skipped() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let erased = failed_run(&mut rt, "wf-batch-preview-erased").await;
    let intact = failed_run(&mut rt, "wf-batch-preview-intact").await;
    erase(&path, erased);

    let report = rt.batch_reset(&failed_cohort(true)).unwrap();

    assert!(report.preview);
    assert_eq!(report.total, 2, "{report:?}");
    assert_eq!(report.reset_count, 0, "{report:?}");
    assert_eq!(report.skipped_count, 1, "{report:?}");
    assert_eq!(
        item(&report.items, erased).skip_reason,
        Some(ResetSkipReason::ErasedSource)
    );
    let previewed = item(&report.items, intact);
    assert_eq!(previewed.outcome, BatchResetOutcome::Previewed);
    assert_eq!(previewed.resolved_event_id, Some(0));
    assert_eq!(previewed.new_exec_id, None);
    assert_eq!(fork_count(&path, erased), 0, "a preview forks nothing");
    assert_eq!(fork_count(&path, intact), 0, "a preview forks nothing");
    assert_eq!(state(&path, intact), "FAILED");
}

// With no states, the cohort is every run that a reset can seal. A completed
// run is not in it.
#[tokio::test]
async fn the_default_states_leave_out_a_completed_run() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let done = rt
        .start_workflow_with_id("waits", "done", json!(0))
        .unwrap();
    rt.run_until_blocked(done).await.unwrap();
    rt.send_signal(done, "go", json!(1)).unwrap();
    rt.run_until_blocked(done).await.unwrap();
    let live = rt
        .start_workflow_with_id("waits", "live", json!(0))
        .unwrap();
    rt.run_until_blocked(live).await.unwrap();

    let mut request = failed_cohort(false);
    request.filter = BatchFilter {
        workflow_name: Some("waits".to_string()),
        ..BatchFilter::default()
    };
    let report = rt.batch_reset(&request).unwrap();

    assert_eq!(report.total, 1, "{report:?}");
    assert_eq!(item(&report.items, live).outcome, BatchResetOutcome::Reset);
    assert_eq!(state(&path, done), "COMPLETED");
    assert_eq!(state(&path, live), "TERMINATED");
}

// An explicit state that a reset cannot seal is skipped with its state, and
// a child run is skipped, as on Postgres.
#[tokio::test]
async fn a_completed_run_and_a_child_are_skipped() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let parent = rt.start_workflow("awaits_a_child", json!(0)).unwrap();
    rt.run_until_idle().await.unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    let child: String = raw
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE parent_exec_id = ?1",
            [parent.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    let child: ExecutionId = child.parse().unwrap();
    let done = rt
        .start_workflow_with_id("waits", "done", json!(0))
        .unwrap();
    rt.run_until_blocked(done).await.unwrap();
    rt.send_signal(done, "go", json!(1)).unwrap();
    rt.run_until_blocked(done).await.unwrap();

    let mut request = failed_cohort(false);
    request.filter = BatchFilter {
        states: vec!["RUNNING".to_string(), "COMPLETED".to_string()],
        workflow_name: Some("waits".to_string()),
        search_attrs: Vec::new(),
    };
    let report = rt.batch_reset(&request).unwrap();

    assert_eq!(report.total, 2, "{report:?}");
    assert_eq!(report.skipped_count, 2, "{report:?}");
    assert_eq!(
        item(&report.items, child).skip_reason,
        Some(ResetSkipReason::ChildWorkflow)
    );
    assert_eq!(
        item(&report.items, done).skip_reason,
        Some(ResetSkipReason::TerminalSource {
            state: "COMPLETED".to_string()
        })
    );
    assert_eq!(state(&path, child), "RUNNING");
}

// A logical point that does not resolve is a typed skip.
#[tokio::test]
async fn an_unresolved_point_is_a_typed_skip() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = failed_run(&mut rt, "wf-no-activity").await;

    let mut request = failed_cohort(false);
    request.reset_point = ResetPoint::FirstActivityRun {
        activity_name: "absent".to_string(),
    };
    let report = rt.batch_reset(&request).unwrap();

    assert_eq!(
        item(&report.items, exec).skip_reason,
        Some(ResetSkipReason::NoMatchingActivity {
            activity_name: "absent".to_string()
        })
    );
    assert_eq!(fork_count(&path, exec), 0);
}

// Each search attribute predicate is a JSON containment, as `@>` is on
// Postgres. The predicates narrow the cohort together.
#[tokio::test]
async fn the_search_attribute_predicates_narrow_the_cohort() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let mut started = Vec::new();
    for (id, tenant, tier) in [("a", "acme", 1), ("b", "acme", 2), ("c", "other", 1)] {
        let mut attrs = serde_json::Map::new();
        attrs.insert("tenant".to_string(), json!(tenant));
        attrs.insert("tier".to_string(), json!(tier));
        let mut options = StartOptions::new().workflow_id(id);
        options.search_attributes = attrs;
        let exec = rt
            .start_workflow_with_options("waits", json!(0), options)
            .unwrap()
            .exec_id;
        started.push(exec);
    }
    rt.run_until_idle().await.unwrap();

    let mut request = failed_cohort(true);
    request.filter = BatchFilter {
        states: Vec::new(),
        workflow_name: None,
        search_attrs: vec![json!({ "tenant": "acme" }), json!({ "tier": 1 })],
    };
    let report = rt.batch_reset(&request).unwrap();

    assert_eq!(report.total, 1, "{report:?}");
    assert_eq!(report.items[0].exec_id, started[0].to_string());
}

// ── Refusals ─────────────────────────────────────────────────────────────────

// An empty filter is refused with the Postgres text.
#[tokio::test]
async fn an_empty_filter_is_refused() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let mut request = failed_cohort(false);
    request.filter = BatchFilter::default();

    let message = invalid_batch(rt.batch_reset(&request).unwrap_err());

    assert_eq!(
        message,
        "filter must not be empty — specify at least one of states, workflow_name, or search_attrs"
    );
}

// A cohort over the cap is refused before any run is reset.
#[tokio::test]
async fn a_cohort_over_the_cap_is_refused() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    for i in 0..=BATCH_RESET_MAX_COHORT {
        rt.start_workflow_with_id("waits", &format!("w{i}"), json!(0))
            .unwrap();
    }

    let mut request = failed_cohort(false);
    request.filter = BatchFilter {
        workflow_name: Some("waits".to_string()),
        ..BatchFilter::default()
    };
    let message = invalid_batch(rt.batch_reset(&request).unwrap_err());

    assert_eq!(
        message,
        format!(
            "cohort size ({}) exceeds DEFAULT_BATCH_RESET_MAX_COHORT ({BATCH_RESET_MAX_COHORT}); \
             narrow the filter or use a streaming API",
            BATCH_RESET_MAX_COHORT + 1
        )
    );
    let raw = rusqlite::Connection::open(&path).unwrap();
    let terminated: i64 = raw
        .query_row(
            "SELECT COUNT(*) FROM harvest_executions WHERE state = 'TERMINATED'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(terminated, 0);
}
