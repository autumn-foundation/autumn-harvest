//! Operator rerun of a finished run on the `SQLite` backend.
//!
//! Each test mirrors a test of the Postgres `workflow_rerun_integration.rs`.
//! A rerun starts a new run from the recorded start parameters of a finished
//! run. A rerun under the key of its source seals the source to
//! `CONTINUED_AS_NEW`. Each refusal is the Postgres text from
//! `autumn_harvest::rerun_plan`, and writes nothing. Each new history replays
//! on the core `WorkflowReplayer`.

// A fixture workflow does not await.
#![allow(clippy::unused_async)]

use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::rerun_plan;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ExecutionId, RunState, SqliteError, SqliteRerunRequest, SqliteRuntime, StartOptions,
};
use serde_json::{Map, Value, json};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Fails with `boom` when the input sets `"fail": true`. Otherwise it
/// completes with its input.
#[workflow]
async fn rerun_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["fail"] == json!(true) {
        return Err("boom".to_string());
    }
    Ok(input)
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

fn runtime_with(path: &std::path::Path, info: &WorkflowInfo) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(info);
    rt
}

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    runtime_with(path, &rerun_wf_info())
}

/// Starts `rerun_wf` under `workflow_id` with `input`, and drives it to its
/// end.
async fn finished(rt: &mut SqliteRuntime, workflow_id: &str, input: Value) -> ExecutionId {
    let options = StartOptions {
        workflow_id: Some(workflow_id.to_string()),
        ..StartOptions::default()
    };
    let exec = rt
        .start_workflow_with_options("rerun_wf", input, options)
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(_) | RunState::Failed(_)),
        "{state:?}"
    );
    exec
}

/// A finished source under `workflow_id`, set to `state`.
async fn source_in(
    rt: &mut SqliteRuntime,
    path: &std::path::Path,
    workflow_id: &str,
    state: &str,
) -> ExecutionId {
    let exec = finished(rt, workflow_id, json!({ "n": 1 })).await;
    set(path, exec, "state", &json!(state));
    exec
}

fn rerun(rt: &mut SqliteRuntime, exec: ExecutionId) -> Result<RerunOutcomeView, SqliteError> {
    rt.rerun(exec, SqliteRerunRequest::default())
        .map(RerunOutcomeView::from)
}

/// The fields of a rerun outcome that the tests read.
#[derive(Debug)]
struct RerunOutcomeView {
    exec_id: ExecutionId,
    workflow_id: String,
    state: String,
    reran_from: ExecutionId,
    source_prior_state: String,
    source_sealed: bool,
}

impl From<rerun_plan::RerunOutcome> for RerunOutcomeView {
    fn from(outcome: rerun_plan::RerunOutcome) -> Self {
        Self {
            exec_id: outcome.exec_id,
            workflow_id: outcome.workflow_id,
            state: outcome.state,
            reran_from: outcome.reran_from,
            source_prior_state: outcome.source_prior_state,
            source_sealed: outcome.source_sealed,
        }
    }
}

fn refusal(error: SqliteError) -> String {
    match error {
        SqliteError::Rerun(text) => text,
        other => panic!("expected a rerun refusal, got {other:?}"),
    }
}

/// Sets one column of the execution row of `exec` to `value`. Only
/// `harvest_events` is append-only, so a fixture can write a run row.
fn set(path: &std::path::Path, exec: ExecutionId, name: &str, value: &Value) {
    let raw = rusqlite::Connection::open(path).unwrap();
    let value: rusqlite::types::Value = match value {
        Value::Null => rusqlite::types::Value::Null,
        Value::String(text) => rusqlite::types::Value::Text(text.clone()),
        Value::Number(n) => rusqlite::types::Value::Integer(n.as_i64().unwrap()),
        other => rusqlite::types::Value::Text(other.to_string()),
    };
    raw.execute(
        &format!("UPDATE harvest_executions SET {name} = ?1 WHERE exec_id = ?2"),
        rusqlite::params![value, exec.to_string()],
    )
    .unwrap();
}

/// One column of the execution row of `exec`, as text.
fn column(path: &std::path::Path, exec: ExecutionId, name: &str) -> Option<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        &format!("SELECT CAST({name} AS TEXT) FROM harvest_executions WHERE exec_id = ?1"),
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// The JSON column `name` of `exec`, parsed.
fn json_column(path: &std::path::Path, exec: ExecutionId, name: &str) -> Value {
    column(path, exec, name).map_or(Value::Null, |text| serde_json::from_str(&text).unwrap())
}

/// Every column of the execution row of `exec`, as text.
fn row_text(path: &std::path::Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT quote(state) || quote(workflow_id) || quote(input_json) || quote(output_json) \
           || quote(error) || quote(closed_at) || quote(memo) || quote(search_attrs) \
           || quote(schedule_name) || quote(scheduled_for) || quote(schedule_origin) \
         FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// The runs of the key `workflow_id`, in any state.
fn runs_of(path: &std::path::Path, workflow_id: &str) -> usize {
    let raw = rusqlite::Connection::open(path).unwrap();
    let count: i64 = raw
        .query_row(
            "SELECT count(*) FROM harvest_executions WHERE workflow_id = ?1",
            [workflow_id],
            |r| r.get(0),
        )
        .unwrap();
    usize::try_from(count).unwrap()
}

/// Drives `exec` to its end, and checks that its history replays.
async fn assert_runs_and_replays(rt: &mut SqliteRuntime, exec: ExecutionId) {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(_) | RunState::Failed(_)),
        "{state:?}"
    );
    let report = WorkflowReplayer::new()
        .register_fn("rerun_wf", rerun_wf_info().handler)
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

// ── The clone ────────────────────────────────────────────────────────────────

/// Mirrors `rerun_completed_source_creates_new_execution`.
#[tokio::test]
async fn rerun_completed_source_creates_new_execution() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-basic", json!({ "n": 1 })).await;

    let outcome = rerun(&mut rt, source).unwrap();
    assert_ne!(outcome.exec_id, source, "a rerun makes a new run");
    assert_eq!(outcome.reran_from, source);
    assert_eq!(outcome.source_prior_state, "COMPLETED");
    assert_eq!(outcome.workflow_id, "rr-basic");
    assert_eq!(outcome.state, "RUNNING");
    assert_eq!(
        column(&path, outcome.exec_id, "state").as_deref(),
        Some("RUNNING")
    );
    let history = rt.load_history(outcome.exec_id).unwrap();
    assert_eq!(history.len(), 1, "a fresh run has one event: {history:?}");
    assert!(matches!(history[0], WorkflowEvent::WorkflowStarted { .. }));
    assert_runs_and_replays(&mut rt, outcome.exec_id).await;
}

/// Mirrors `rerun_clones_start_params_verbatim`. This backend stores no
/// queue, SLA, owner, callbacks or context headers on a run, so the test
/// reads the columns that it stores.
#[tokio::test]
async fn rerun_clones_start_params_verbatim() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let mut attrs = Map::new();
    attrs.insert("tenant".into(), json!("acme"));
    // A divergence diagnostic key. A rerun drops it, as on Postgres.
    attrs.insert("expected".into(), json!("ScheduleActivity"));
    let options = StartOptions {
        workflow_id: Some("rr-clone".into()),
        memo: Some(json!({ "note": "important" })),
        search_attributes: attrs,
        ..StartOptions::default()
    };
    let input = json!({ "order": 42, "nested": { "k": "v" }, "fail": true });
    let source = rt
        .start_workflow_with_options("rerun_wf", input.clone(), options)
        .unwrap()
        .exec_id;
    rt.run_until_blocked(source).await.unwrap();
    let policy = serde_json::to_string(&RetryPolicy::default()).unwrap();
    set(&path, source, "execution_timeout_ms", &json!(1_800_000));
    set(&path, source, "retry_policy_json", &json!(policy));
    set(&path, source, "workflow_attempt", &json!(3));

    let outcome = rerun(&mut rt, source).unwrap();
    let new = outcome.exec_id;
    assert_eq!(json_column(&path, new, "input_json"), input);
    assert_eq!(
        json_column(&path, new, "memo"),
        json!({ "note": "important" })
    );
    assert_eq!(
        json_column(&path, new, "search_attrs"),
        json!({ "tenant": "acme" }),
        "the divergence diagnostic does not carry over"
    );
    assert_eq!(
        column(&path, new, "execution_timeout_ms").as_deref(),
        Some("1800000")
    );
    assert_eq!(
        column(&path, new, "retry_policy_json").as_deref(),
        Some(policy.as_str())
    );
    assert_eq!(
        column(&path, new, "workflow_attempt").as_deref(),
        Some("1"),
        "a rerun starts a fresh retry chain"
    );
    assert_eq!(column(&path, new, "retry_of_exec_id"), None);
    assert!(
        column(&path, new, "deadline_at").is_some(),
        "the cloned timeout sets a deadline"
    );
}

/// Mirrors `rerun_input_override_accepts_json_null`.
#[tokio::test]
async fn rerun_input_override_accepts_json_null() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-null", json!({ "clone_me": true })).await;
    let request = SqliteRerunRequest {
        input_override: Some(Value::Null),
        ..SqliteRerunRequest::default()
    };
    let outcome = rt.rerun(source, request).unwrap();
    assert_eq!(
        json_column(&path, outcome.exec_id, "input_json"),
        Value::Null
    );
    assert_eq!(
        json_column(&path, source, "input_json"),
        json!({ "clone_me": true }),
        "the source input never changes"
    );
}

/// Mirrors `rerun_stamps_provenance` and
/// `rerun_of_a_rerun_records_one_hop_provenance`.
#[tokio::test]
async fn rerun_of_a_rerun_records_one_hop_provenance() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let first = finished(&mut rt, "rr-rerun2", json!({ "fail": true })).await;

    let second = rerun(&mut rt, first).unwrap().exec_id;
    assert_eq!(
        column(&path, second, "start_source").as_deref(),
        Some("rerun")
    );
    assert_eq!(
        column(&path, second, "start_source_ref"),
        Some(first.to_string())
    );
    assert_runs_and_replays(&mut rt, second).await;

    let third = rerun(&mut rt, second).unwrap();
    assert_eq!(third.source_prior_state, "FAILED");
    assert_eq!(
        column(&path, third.exec_id, "start_source_ref"),
        Some(second.to_string()),
        "provenance is one hop"
    );
}

// ── The seal ─────────────────────────────────────────────────────────────────

/// Mirrors `rerun_seals_source_and_preserves_completed_at` and
/// `rerun_preserves_source_output_and_error`.
#[tokio::test]
async fn rerun_seals_source_and_preserves_completed_at() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-seal", json!({ "fail": true })).await;
    set(
        &path,
        source,
        "closed_at",
        &json!(1_770_091_506_000_000_i64),
    );
    let error = column(&path, source, "error");

    let outcome = rerun(&mut rt, source).unwrap();
    assert!(outcome.source_sealed);
    assert_eq!(outcome.source_prior_state, "FAILED");
    assert_eq!(
        column(&path, source, "state").as_deref(),
        Some("CONTINUED_AS_NEW")
    );
    assert_eq!(
        column(&path, source, "closed_at").as_deref(),
        Some("1770091506000000"),
        "the seal keeps the first close time"
    );
    assert_eq!(column(&path, source, "error"), error);
    assert_runs_and_replays(&mut rt, outcome.exec_id).await;
}

/// Mirrors `rerun_workflow_id_override_starts_under_new_key`.
#[tokio::test]
async fn rerun_workflow_id_override_starts_under_new_key() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-wfid-src", json!({ "n": 1 })).await;
    let request = SqliteRerunRequest {
        workflow_id_override: Some("rr-wfid-dst".into()),
        ..SqliteRerunRequest::default()
    };
    let outcome = rt.rerun(source, request).unwrap();
    assert_eq!(outcome.workflow_id, "rr-wfid-dst");
    assert!(!outcome.source_sealed);
    assert_eq!(
        column(&path, source, "state").as_deref(),
        Some("COMPLETED"),
        "an override never seals the source"
    );
}

/// Mirrors `rerun_of_terminated_source_does_not_seal_anything`.
#[tokio::test]
async fn rerun_of_terminated_source_does_not_seal_anything() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = source_in(&mut rt, &path, "rr-terminated", "TERMINATED").await;

    let outcome = rerun(&mut rt, source).unwrap();
    assert!(!outcome.source_sealed);
    assert_eq!(outcome.source_prior_state, "TERMINATED");
    assert_eq!(
        column(&path, source, "state").as_deref(),
        Some("TERMINATED")
    );
    assert_eq!(
        column(&path, outcome.exec_id, "state").as_deref(),
        Some("RUNNING")
    );
}

/// Mirrors `rerun_accepts_all_five_terminal_states`.
#[tokio::test]
async fn rerun_accepts_all_five_terminal_states() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    for state in rerun_plan::RERUNNABLE_SOURCE_STATES {
        let key = format!("rr-state-{}", state.to_lowercase());
        let source = source_in(&mut rt, &path, &key, state).await;
        let outcome = rerun(&mut rt, source).unwrap();
        assert_eq!(outcome.source_prior_state, *state);
    }
}

// ── The refusals ─────────────────────────────────────────────────────────────

/// Mirrors `rerun_rejects_running_source`, `rerun_rejects_paused_source` and
/// `rerun_rejects_continued_as_new_source`.
#[tokio::test]
async fn rerun_rejects_a_source_that_has_not_finished() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let running = rt
        .start_workflow_with_id("rerun_wf", "rr-running", json!(1))
        .unwrap();
    let refused = refusal(rerun(&mut rt, running).unwrap_err());
    assert_eq!(Some(refused), rerun_plan::state_refusal(running, "RUNNING"));
    assert_eq!(runs_of(&path, "rr-running"), 1, "no new run");

    for state in ["PAUSED", "CONTINUED_AS_NEW"] {
        let key = format!("rr-{}", state.to_lowercase());
        let source = source_in(&mut rt, &path, &key, state).await;
        let before = row_text(&path, source);
        let refused = refusal(rerun(&mut rt, source).unwrap_err());
        assert_eq!(Some(refused), rerun_plan::state_refusal(source, state));
        assert_eq!(runs_of(&path, &key), 1, "no new run");
        assert_eq!(row_text(&path, source), before, "the source is untouched");
    }
}

/// A refusal from the other files of a fleet comes after the source checks.
/// It binds a new key only.
#[tokio::test]
async fn a_fleet_refusal_binds_a_new_key_after_the_source_checks() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let elsewhere = |key: &str| SqliteRerunRequest {
        workflow_id_override: Some(key.to_string()),
        other_files_refusal: Some("held in another file".to_string()),
        ..SqliteRerunRequest::default()
    };

    let running = rt
        .start_workflow_with_id("rerun_wf", "rr-fleet-running", json!(1))
        .unwrap();
    let refused = refusal(rt.rerun(running, elsewhere("rr-fleet-new")).unwrap_err());
    assert_eq!(Some(refused), rerun_plan::state_refusal(running, "RUNNING"));

    let source = finished(&mut rt, "rr-fleet-src", json!(1)).await;
    let refused = refusal(rt.rerun(source, elsewhere("rr-fleet-new")).unwrap_err());
    assert_eq!(refused, "held in another file");
    assert_eq!(runs_of(&path, "rr-fleet-new"), 0, "no new run");

    // The source key is checked in this file only.
    let outcome = rt.rerun(source, elsewhere("rr-fleet-src")).unwrap();
    assert_eq!(outcome.workflow_id, "rr-fleet-src");
}

/// A value of `depth` nested one-element arrays, built without recursion.
fn nested_arrays(depth: usize) -> Value {
    let mut value = Value::Null;
    for _ in 0..depth {
        value = Value::Array(vec![value]);
    }
    value
}

/// Mirrors `a_rerun_refuses_an_input_nested_past_the_depth_cap`.
#[tokio::test]
async fn a_rerun_refuses_an_input_nested_past_the_depth_cap() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-deep", json!(1)).await;
    let deep = |workflow_id_override: Option<&str>| SqliteRerunRequest {
        input_override: Some(nested_arrays(100_000)),
        workflow_id_override: workflow_id_override.map(str::to_string),
        other_files_refusal: None,
    };

    let error = rt.rerun(source, deep(None)).unwrap_err();
    assert!(
        matches!(error, SqliteError::PayloadTooDeep { .. }),
        "{error:?}"
    );
    // A refusal that comes before the depth check drops the input too.
    let error = rt.rerun(source, deep(Some(" "))).unwrap_err();
    assert!(
        matches!(error, SqliteError::PayloadTooDeep { .. }),
        "{error:?}"
    );
    assert_eq!(runs_of(&path, "rr-deep"), 1, "no new run");
}

/// Mirrors `rerun_twice_is_rejected_the_second_time`.
#[tokio::test]
async fn rerun_twice_is_rejected_the_second_time() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-twice", json!({ "n": 1 })).await;
    rerun(&mut rt, source).unwrap();
    let refused = refusal(rerun(&mut rt, source).unwrap_err());
    assert_eq!(
        Some(refused),
        rerun_plan::state_refusal(source, "CONTINUED_AS_NEW")
    );
    assert_eq!(runs_of(&path, "rr-twice"), 2);
}

/// Mirrors `rerun_rejects_when_business_key_held_by_another_run`.
#[tokio::test]
async fn rerun_rejects_when_business_key_held_by_another_run() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = source_in(&mut rt, &path, "rr-held", "TERMINATED").await;
    let occupant = rt
        .start_workflow_with_id("rerun_wf", "rr-held", json!(1))
        .unwrap();

    let refused = refusal(rerun(&mut rt, source).unwrap_err());
    assert_eq!(
        refused,
        rerun_plan::key_holder_refusal("rr-held", occupant, "RUNNING")
    );
    assert_eq!(runs_of(&path, "rr-held"), 2, "no third run");
}

/// Mirrors `rerun_workflow_id_override_onto_occupied_key_is_rejected`.
#[tokio::test]
async fn rerun_workflow_id_override_onto_occupied_key_is_rejected() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-ovr-src", json!({ "n": 1 })).await;
    let occupant = finished(&mut rt, "rr-ovr-taken", json!({ "n": 2 })).await;
    let request = SqliteRerunRequest {
        workflow_id_override: Some("rr-ovr-taken".into()),
        ..SqliteRerunRequest::default()
    };
    match rt.rerun(source, request).unwrap_err() {
        SqliteError::AlreadyExists {
            existing_exec_id,
            existing_state,
        } => {
            assert_eq!(existing_exec_id, occupant);
            assert_eq!(existing_state, "COMPLETED");
        }
        other => panic!("expected AlreadyExists, got {other:?}"),
    }
    assert_eq!(runs_of(&path, "rr-ovr-taken"), 1);
    assert_eq!(column(&path, source, "state").as_deref(), Some("COMPLETED"));
}

/// Mirrors `rerun_rejects_erased_source_input` and
/// `rerun_erased_source_allowed_with_explicit_input`.
#[tokio::test]
async fn rerun_rejects_erased_source_input() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-erased", json!({ "n": 1 })).await;
    set(
        &path,
        source,
        "input_json",
        &json!({ "_harvest_erased": true }),
    );
    set(&path, source, "memo", &json!({ "_harvest_erased": true }));

    let refused = refusal(rerun(&mut rt, source).unwrap_err());
    assert_eq!(refused, rerun_plan::erased_input_refusal(source));
    assert_eq!(runs_of(&path, "rr-erased"), 1, "no new run");

    let request = SqliteRerunRequest {
        input_override: Some(json!({ "fresh": true })),
        ..SqliteRerunRequest::default()
    };
    let outcome = rt.rerun(source, request).unwrap();
    assert_eq!(
        column(&path, outcome.exec_id, "memo"),
        None,
        "an erased memo does not carry over"
    );
    assert_runs_and_replays(&mut rt, outcome.exec_id).await;
}

/// Mirrors `rerun_of_schedule_attributed_source_is_rejected` and
/// `rerun_of_schedule_attributed_source_with_override_is_allowed`. This
/// backend names a schedule by its workflow name.
#[tokio::test]
async fn rerun_of_schedule_attributed_source_is_rejected() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-sched", json!({ "n": 1 })).await;
    let slot = 1_770_091_506_000_000_i64;
    set(&path, source, "schedule_name", &json!("rerun_wf"));
    set(&path, source, "scheduled_for", &json!(slot));
    set(&path, source, "schedule_origin", &json!("scheduled"));
    let before = row_text(&path, source);

    let refused = refusal(rerun(&mut rt, source).unwrap_err());
    let at = autumn_harvest::time::rfc3339(jiff::Timestamp::from_microsecond(slot).unwrap());
    assert_eq!(
        refused,
        rerun_plan::schedule_seal_refusal(source, "rerun_wf", &at)
    );
    assert_eq!(row_text(&path, source), before, "the source is untouched");
    assert_eq!(runs_of(&path, "rr-sched"), 1);

    let request = SqliteRerunRequest {
        workflow_id_override: Some("rr-sched-manual".into()),
        ..SqliteRerunRequest::default()
    };
    let outcome = rt.rerun(source, request).unwrap();
    assert_eq!(column(&path, outcome.exec_id, "schedule_name"), None);
    assert_eq!(column(&path, outcome.exec_id, "scheduled_for"), None);
    assert_eq!(row_text(&path, source), before);
}

/// Mirrors `rerun_rejects_failed_source_with_a_running_retry_successor`,
/// `rerun_rejects_failed_source_with_a_completed_retry_successor` and
/// `rerun_of_failed_source_with_no_retry_successor_still_works`.
#[tokio::test]
async fn rerun_rejects_failed_source_with_a_retry_successor() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-retry", json!({ "fail": true })).await;
    for state in ["RUNNING", "COMPLETED"] {
        let key = format!("rr-retry-succ-{}", state.to_lowercase());
        let successor = rt
            .start_workflow_with_id("rerun_wf", &key, json!(1))
            .unwrap();
        set(
            &path,
            successor,
            "retry_of_exec_id",
            &json!(source.to_string()),
        );
        set(&path, successor, "state", &json!(state));
        let refused = refusal(rerun(&mut rt, source).unwrap_err());
        assert_eq!(refused, rerun_plan::retry_successor_refusal(source));
        assert_eq!(column(&path, source, "state").as_deref(), Some("FAILED"));
        set(&path, successor, "retry_of_exec_id", &Value::Null);
    }
    assert_eq!(runs_of(&path, "rr-retry"), 1, "no new run");
    rerun(&mut rt, source).unwrap();
}

/// A rerun of an unknown id is `ExecutionNotFound`, as Postgres answers
/// `NotFound`.
#[tokio::test]
async fn rerun_unknown_execution_is_not_found() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let missing = ExecutionId::new();
    assert!(matches!(
        rerun(&mut rt, missing).unwrap_err(),
        SqliteError::ExecutionNotFound(id) if id == missing
    ));
}

/// Mirrors `rerun_oversized_input_override_returns_413`. A cap of a type
/// only raises the global cap, and this backend has no setting that lowers
/// it. So the override passes the global cap.
#[tokio::test]
async fn rerun_oversized_input_override_is_refused() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let source = finished(&mut rt, "rr-oversized", json!({ "n": 1 })).await;
    let cap = usize::try_from(autumn_harvest::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES).unwrap();
    let request = SqliteRerunRequest {
        input_override: Some(json!({ "blob": "x".repeat(cap) })),
        ..SqliteRerunRequest::default()
    };
    assert!(matches!(
        rt.rerun(source, request).unwrap_err(),
        SqliteError::PayloadTooLarge { .. }
    ));
    assert_eq!(runs_of(&path, "rr-oversized"), 1);
    assert_eq!(
        column(&path, source, "state").as_deref(),
        Some("COMPLETED"),
        "the source is not sealed"
    );
}

/// Mirrors `rerun_rejects_debounced_workflow`. A start that a debounce holds
/// returns no run, so a rerun refuses it.
#[tokio::test]
async fn rerun_rejects_debounced_workflow() {
    let (_dir, path) = temp_db();
    let mut info = rerun_wf_info();
    info.debounce = Some(autumn_harvest::debounce::DebouncePolicy {
        key_expr: "tenant",
        window: std::time::Duration::from_secs(30),
        max_wait: None,
    });
    let mut rt = runtime_with(&path, &info);
    // No `tenant` key, so the debounce does not apply to the source start.
    let source = finished(&mut rt, "rr-debounced", json!({ "n": 1 })).await;
    let request = SqliteRerunRequest {
        input_override: Some(json!({ "tenant": "acme" })),
        ..SqliteRerunRequest::default()
    };
    assert!(matches!(
        rt.rerun(source, request).unwrap_err(),
        SqliteError::DeferrableStart {
            feature: "debounce",
            ..
        }
    ));
    assert_eq!(runs_of(&path, "rr-debounced"), 1);
}
