//! PII erasure of a terminal run on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of `erase_payloads_integration.rs`,
//! `legal_hold_tests.rs`, `workflow_logs_tests.rs`, `llm_ledger_tests.rs` or
//! `entity_state_db_tests.rs`. An erasure tombstones each payload field of the
//! stored events. It keeps the event type, the order and the count. It also
//! scrubs the run row and the signals, and deletes the log lines and the
//! ledger rows. Each history replays on the core `WorkflowReplayer` before
//! its erasure.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use autumn_harvest::ParentClosePolicy;
use autumn_harvest::context::WorkflowLogPolicy;
use autumn_harvest::llm_ledger::LlmCall;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ExternalActivityToken, ExternalHandoffFilter, ExternalTaskState, RunState, SqliteError,
    SqliteRuntime,
};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

/// The personal data of each run in this file.
const PII: &str = "alice@example.com";

/// Copies its input, and records one LLM call.
#[activity]
async fn copy_pii(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    ctx.record_llm_call(LlmCall::new("erase-model", 3, 4))?;
    Ok(json!({ "copied": input }))
}

/// Logs the input, copies it in an activity, waits for `go` and returns
/// both payloads.
#[workflow]
async fn pii_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.log_info(&format!("charged {}", input["email"]));
    let copied: Value = ctx
        .execute_activity(&copy_pii_info(), input.clone())
        .await
        .map_err(|e| e.to_string())?;
    let pin = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!({ "copied": copied, "pin": pin }))
}

/// Copies its input in an activity forever, so a history cap fails it.
#[workflow]
async fn looping_pii_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    loop {
        let _: Value = ctx
            .execute_activity(&copy_pii_info(), input.clone())
            .await
            .map_err(|e| e.to_string())?;
    }
}

/// Completes at once with its input.
#[workflow]
async fn child_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Waits for `go`, so it stays `RUNNING`.
#[workflow]
async fn waiting_child(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Awaits one `child_wf` with its input.
#[workflow]
async fn parent_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let child = ctx
        .spawn_child_workflow_raw("child_wf", input.clone())
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "child": child }))
}

/// Starts one detached `waiting_child` and completes.
#[workflow]
async fn detached_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw("waiting_child", input, ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    Ok(json!("spawned"))
}

/// Awaits one external activity with its input, and returns the reply.
#[workflow]
async fn external_pii_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity_external("bridge", input, "camel", 60)
        .await
        .map_err(|e| e.to_string())
}

/// Checkpoints its input in a heartbeat, then completes.
#[activity]
async fn beat_pii(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    ctx.heartbeat(json!({ "seen": input }))
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

/// Runs `beat_pii` with its input.
#[workflow]
async fn beat_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&beat_pii_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// Awaits one `beat_wf` child with its input.
#[workflow]
async fn beat_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("beat_wf", input)
        .await
        .map_err(|e| e.to_string())
}

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&pii_wf_info());
    rt.register_workflow(&looping_pii_wf_info());
    rt.register_workflow(&child_wf_info());
    rt.register_workflow(&waiting_child_info());
    rt.register_workflow(&parent_wf_info());
    rt.register_workflow(&detached_parent_info());
    rt.register_workflow(&external_pii_wf_info());
    rt.register_workflow(&beat_wf_info());
    rt.register_workflow(&beat_parent_info());
    rt.register_activity(&copy_pii_info());
    rt.register_activity(&beat_pii_info());
    rt.set_workflow_log_policy(Some(WorkflowLogPolicy::new()));
    rt
}

fn input() -> Value {
    json!({ "email": PII })
}

/// Start a `pii_wf` run and drive it to its end. The history replays.
async fn completed_pii_run(rt: &mut SqliteRuntime) -> ExecutionId {
    let exec = rt.start_workflow("pii_wf", input()).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.send_signal(exec, "go", json!({ "pin": PII })).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let report = WorkflowReplayer::new()
        .register_fn("pii_wf", pii_wf_info().handler)
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
    exec
}

/// Start `workflow` and drive it, and each child it awaits, to the end.
async fn completed(rt: &mut SqliteRuntime, workflow: &str) -> ExecutionId {
    let exec = rt.start_workflow(workflow, input()).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    exec
}

/// The single child of `parent`.
fn only_child(rt: &SqliteRuntime, parent: ExecutionId) -> ExecutionId {
    let children: Vec<ExecutionId> = rt
        .load_history(parent)
        .unwrap()
        .iter()
        .filter_map(|e| match e {
            WorkflowEvent::ChildWorkflowStarted { child_id, .. }
            | WorkflowEvent::ChildWorkflowSpawnedDetached { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .collect();
    assert_eq!(children.len(), 1, "{children:?}");
    children[0]
}

/// The count of rows of `sql` with `exec` bound to `?1`.
fn count(path: &std::path::Path, sql: &str, exec: ExecutionId) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(sql, [exec.to_string()], |r| r.get(0))
        .unwrap()
}

/// Whether [`PII`] is in any stored row of `exec` in `table`.
fn pii_in(path: &std::path::Path, table: &str, exec: ExecutionId) -> bool {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare(&format!("SELECT * FROM {table} WHERE exec_id = ?1"))
        .unwrap();
    let width = stmt.column_count();
    let mut rows = stmt.query([exec.to_string()]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        for i in 0..width {
            let cell: rusqlite::types::Value = row.get(i).unwrap();
            if let rusqlite::types::Value::Text(text) = cell
                && text.contains(PII)
            {
                return true;
            }
        }
    }
    false
}

/// The count of events of `exec` whose input is the erasure tombstone.
fn tombstoned_inputs(path: &std::path::Path, exec: ExecutionId) -> i64 {
    count(
        path,
        "SELECT count(*) FROM harvest_events WHERE exec_id = ?1 \
         AND json_extract(event_json, '$.data.input._harvest_erased') = 1",
        exec,
    )
}

/// Start `external_pii_wf` and drive it to its park on the handoff.
async fn parked_external(rt: &mut SqliteRuntime) -> (ExecutionId, ExternalActivityToken) {
    let exec = rt.start_workflow("external_pii_wf", input()).unwrap();
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::WaitingExternal(token) => (exec, token),
        other => panic!("expected WaitingExternal, got {other:?}"),
    }
}

/// Settle the handoff of a parked `external_pii_wf`, and drive it to its end.
async fn settled_external(rt: &mut SqliteRuntime) -> (ExecutionId, ExternalActivityToken) {
    let (exec, token) = parked_external(rt).await;
    assert!(
        rt.complete_external(token, json!({ "reply": PII }))
            .unwrap()
    );
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    (exec, token)
}

/// The one handoff of `token`, in any state.
fn handoff(
    rt: &SqliteRuntime,
    token: ExternalActivityToken,
) -> autumn_harvest_sqlite::ExternalHandoff {
    let mut rows = rt
        .list_external_handoffs(&ExternalHandoffFilter::default().token(token))
        .unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    rows.remove(0)
}

fn hold_refusal(exec: ExecutionId, reason: &str) -> String {
    format!(
        "invalid configuration: workflow execution {exec} is under legal hold \
         (reason: {reason}); payload erasure rejected until the hold is released"
    )
}

// ── The scope of one erasure ─────────────────────────────────────────────────

/// Mirrors `erase_tombstones_pii_in_events_row_and_signals`. No PII stays in
/// the events, the run row or the signals. The events and the run row stay.
#[tokio::test]
async fn erase_tombstones_pii_in_events_row_and_signals() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("erase.db");
    let mut rt = runtime(&path);
    let exec = completed_pii_run(&mut rt).await;
    let events_before = rt.load_history(exec).unwrap().len();
    for table in ["harvest_events", "harvest_executions", "harvest_signals"] {
        assert!(
            pii_in(&path, table, exec),
            "the fixture stores PII in {table}"
        );
    }

    let outcome = rt
        .erase_workflow_payloads(exec, "GDPR Art. 17 DSR-001")
        .unwrap();

    assert!(outcome.fields_tombstoned > 0, "{outcome:?}");
    assert!(outcome.events_scrubbed > 0, "{outcome:?}");
    assert!(outcome.execution_row_scrubbed, "{outcome:?}");
    assert_eq!(outcome.signals_scrubbed, 1, "{outcome:?}");
    assert_eq!(outcome.execution_id, exec.to_string());
    for table in [
        "harvest_events",
        "harvest_executions",
        "harvest_signals",
        "harvest_tasks",
        "harvest_activity_attempts",
        "harvest_workflow_logs",
        "harvest_external_tasks",
    ] {
        assert!(
            !pii_in(&path, table, exec),
            "PII must not survive in {table}"
        );
    }
    let history = rt.load_history(exec).unwrap();
    assert_eq!(history.len(), events_before, "each event row stays");
    assert!(
        serde_json::to_string(&history)
            .unwrap()
            .contains("_harvest_erased"),
        "the history reads the tombstone"
    );
}

/// An erasure tombstones the input of a settled external handoff. The
/// handoff read then serves the tombstone, and the state stays.
#[tokio::test]
async fn an_erasure_tombstones_the_input_of_a_settled_external_activity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("external.db");
    let mut rt = runtime(&path);
    let (exec, token) = settled_external(&mut rt).await;
    assert!(
        pii_in(&path, "harvest_external_tasks", exec),
        "the fixture stores PII in the handoff"
    );

    rt.erase_workflow_payloads(exec, "gdpr-external").unwrap();

    assert!(
        !pii_in(&path, "harvest_external_tasks", exec),
        "PII must not survive in harvest_external_tasks"
    );
    let row = handoff(&rt, token);
    assert_eq!(row.input, autumn_harvest::erase::erasure_tombstone());
    assert_eq!(row.state, ExternalTaskState::Completed);
    assert!(!format!("{row:?}").contains(PII), "{row:?}");

    rt.erase_workflow_payloads(exec, "gdpr-external").unwrap();
    let again = handoff(&rt, token);
    assert_eq!(again.input, autumn_harvest::erase::erasure_tombstone());
    assert_eq!(again.state, ExternalTaskState::Completed);
}

/// A terminate cancels the handoff and keeps its input. An erasure then
/// tombstones that input, and the handoff stays cancelled.
#[tokio::test]
async fn an_erasure_tombstones_the_input_of_a_terminated_external_activity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("external-terminated.db");
    let mut rt = runtime(&path);
    let (exec, token) = parked_external(&mut rt).await;
    rt.terminate(exec, "stop").unwrap();
    assert_eq!(handoff(&rt, token).state, ExternalTaskState::Cancelled);
    assert!(
        pii_in(&path, "harvest_external_tasks", exec),
        "the cancelled handoff keeps its input"
    );

    rt.erase_workflow_payloads(exec, "gdpr-terminated").unwrap();

    let row = handoff(&rt, token);
    assert_eq!(row.input, autumn_harvest::erase::erasure_tombstone());
    assert_eq!(row.state, ExternalTaskState::Cancelled);
    assert!(!pii_in(&path, "harvest_external_tasks", exec));
}

/// An erasure of one run keeps the handoff input of another run.
#[tokio::test]
async fn an_erasure_keeps_the_external_input_of_another_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("external-adjacent.db");
    let mut rt = runtime(&path);
    let (erased, erased_token) = settled_external(&mut rt).await;
    let (live, live_token) = parked_external(&mut rt).await;

    rt.erase_workflow_payloads(erased, "gdpr-adjacent").unwrap();

    let pending = rt
        .list_external_handoffs(&ExternalHandoffFilter::pending())
        .unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].token, live_token);
    assert_eq!(pending[0].execution_id, live);
    assert_eq!(pending[0].input, input());
    assert_eq!(
        handoff(&rt, erased_token).input,
        autumn_harvest::erase::erasure_tombstone()
    );
}

/// An erasure tombstones the heartbeat checkpoint of a task row. A task
/// that never heartbeats keeps no checkpoint.
#[tokio::test]
async fn an_erasure_tombstones_the_heartbeat_checkpoint_of_a_task() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("heartbeat.db");
    let mut rt = runtime(&path);
    let exec = completed(&mut rt, "beat_wf").await;
    let with_pii = "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1 \
                    AND heartbeat_details LIKE '%alice@example.com%'";
    let tombstoned = "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1 \
                      AND json_extract(heartbeat_details, '$._harvest_erased') = 1";
    assert_eq!(
        count(&path, with_pii, exec),
        1,
        "the task keeps a checkpoint"
    );

    rt.erase_workflow_payloads(exec, "gdpr-heartbeat").unwrap();

    assert_eq!(count(&path, with_pii, exec), 0, "the checkpoint loses PII");
    assert_eq!(
        count(&path, tombstoned, exec),
        1,
        "the checkpoint is a tombstone"
    );

    let quiet = completed_pii_run(&mut rt).await;
    rt.erase_workflow_payloads(quiet, "gdpr-quiet").unwrap();
    assert_eq!(
        count(
            &path,
            "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1 \
             AND heartbeat_details IS NOT NULL",
            quiet,
        ),
        0,
        "a task with no heartbeat keeps a NULL checkpoint"
    );
}

/// An erasure tombstones only the task rows of the erased run. The task
/// rows of another run keep their input and their checkpoint.
#[tokio::test]
async fn an_erasure_keeps_the_task_rows_of_another_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("other.db");
    let mut rt = runtime(&path);
    let erased = completed(&mut rt, "beat_wf").await;
    let kept = completed(&mut rt, "beat_wf").await;
    let input_pii = "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1 \
                     AND input_json LIKE '%alice@example.com%'";
    let checkpoint_pii = "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1 \
                          AND heartbeat_details LIKE '%alice@example.com%'";
    let tombstoned = "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1 \
                      AND json_extract(input_json, '$._harvest_erased') = 1 \
                      AND json_extract(heartbeat_details, '$._harvest_erased') = 1";

    rt.erase_workflow_payloads(erased, "gdpr-one-run").unwrap();

    assert_eq!(count(&path, tombstoned, erased), 1, "the erased run");
    assert_eq!(count(&path, input_pii, erased), 0);
    assert_eq!(count(&path, checkpoint_pii, erased), 0);
    assert_eq!(count(&path, input_pii, kept), 1, "the other input stays");
    assert_eq!(
        count(&path, checkpoint_pii, kept),
        1,
        "the other checkpoint stays"
    );
    assert_eq!(count(&path, tombstoned, kept), 0);
}

/// Mirrors `an_erasure_tombstones_the_task_queue_rows_of_the_run`. An
/// erasure of a parent tombstones the task rows of its erased child. A
/// second erasure finds each row tombstoned, so it writes no task row.
#[tokio::test]
async fn an_erasure_tombstones_the_task_rows_of_an_erased_child_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("child_tasks.db");
    let mut rt = runtime(&path);
    let parent = completed(&mut rt, "beat_parent").await;
    let child = only_child(&rt, parent);
    let input_pii = "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1 \
                     AND input_json LIKE '%alice@example.com%'";
    let checkpoint_pii = "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1 \
                          AND heartbeat_details LIKE '%alice@example.com%'";
    let tombstoned = "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1 \
                      AND json_extract(input_json, '$._harvest_erased') = 1 \
                      AND json_extract(heartbeat_details, '$._harvest_erased') = 1";
    assert_eq!(count(&path, input_pii, child), 1, "the child ran its task");

    let outcome = rt.erase_workflow_payloads(parent, "gdpr-child").unwrap();
    assert_eq!(outcome.children.len(), 1, "{outcome:?}");
    assert_eq!(count(&path, tombstoned, child), 1, "the child task row");
    assert_eq!(count(&path, input_pii, child), 0);
    assert_eq!(count(&path, checkpoint_pii, child), 0);

    // A trigger in the file counts each task row that an update writes.
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch(
        "CREATE TABLE task_writes (exec_id TEXT NOT NULL); \
         CREATE TRIGGER task_writes_trg AFTER UPDATE ON harvest_tasks \
         BEGIN INSERT INTO task_writes VALUES (NEW.exec_id); END;",
    )
    .unwrap();
    rt.erase_workflow_payloads(parent, "gdpr-child").unwrap();
    let writes: i64 = raw
        .query_row("SELECT count(*) FROM task_writes", [], |r| r.get(0))
        .unwrap();
    assert_eq!(writes, 0, "a second erasure writes no task row");
}

/// Start `looping_pii_wf` and drive it into the event cap of 10. The cap
/// writes one dead letter with a copy of the run input.
async fn failed_at_history_cap(rt: &mut SqliteRuntime) -> ExecutionId {
    rt.set_history_event_hard_cap(Some(10));
    let exec = rt.start_workflow("looping_pii_wf", input()).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    rt.set_history_event_hard_cap(None);
    exec
}

/// Insert an activity dead letter of `exec` with a PII input. The history
/// cap writes only workflow rows, so this is how an activity row exists.
fn insert_activity_dead_letter(path: &std::path::Path, exec: ExecutionId) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at) \
             VALUES (?1, ?2, 'default', 'activity', ?3, 'copy_pii', ?4, 'boom', 3, ?5)",
            rusqlite::params![
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string(),
                exec.to_string(),
                input().to_string(),
                Timestamp::now().as_microsecond(),
            ],
        )
        .unwrap();
}

/// Mirrors `erase_tombstones_every_dead_letter_of_the_run`. A history cap
/// copies the run input into a dead letter. An erasure tombstones that
/// input, and keeps the error, the attempts and the type of the row. The
/// dead letter of another run keeps its input.
#[tokio::test]
async fn an_erasure_tombstones_the_input_of_a_history_cap_dead_letter() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dead_letter.db");
    let mut rt = runtime(&path);
    let erased = failed_at_history_cap(&mut rt).await;
    let kept = failed_at_history_cap(&mut rt).await;
    insert_activity_dead_letter(&path, erased);
    assert!(
        pii_in(&path, "harvest_dead_letters", erased),
        "the cap copy"
    );
    let before = rt.list_dead_letters(10, None).unwrap();

    let outcome = rt.erase_workflow_payloads(erased, "gdpr-dlq").unwrap();

    assert_eq!(outcome.dead_letters_scrubbed, 2, "{outcome:?}");
    assert!(!pii_in(&path, "harvest_dead_letters", erased));
    assert!(pii_in(&path, "harvest_dead_letters", kept), "another run");
    let tombstone = json!({ "_harvest_erased": true });
    for row in rt.list_dead_letters(10, None).unwrap() {
        let old = before.iter().find(|old| old.id == row.id).unwrap();
        assert_eq!(row.error, old.error, "the error stays");
        assert_eq!(row.attempts, old.attempts, "the attempts stay");
        assert_eq!(row.task_type, old.task_type, "the type stays");
        if row.workflow_exec_id == Some(erased.as_uuid()) {
            assert_eq!(row.input, tombstone);
        } else {
            assert_eq!(row.input, old.input, "the other input stays");
        }
    }

    // A repeat counts each row of the run again, as on Postgres.
    let again = rt.erase_workflow_payloads(erased, "gdpr-dlq").unwrap();
    assert_eq!(again.dead_letters_scrubbed, 2, "{again:?}");
}

/// Mirrors `erase_tombstones_the_dead_letters_of_an_erased_child`. The
/// cascade tombstones the dead letters of each erased child.
#[tokio::test]
async fn an_erasure_tombstones_the_dead_letters_of_an_erased_child() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("child_dead_letter.db");
    let mut rt = runtime(&path);
    let parent = completed(&mut rt, "parent_wf").await;
    let child = only_child(&rt, parent);
    insert_activity_dead_letter(&path, child);

    let outcome = rt.erase_workflow_payloads(parent, "gdpr-child").unwrap();

    assert_eq!(outcome.dead_letters_scrubbed, 0, "{outcome:?}");
    assert_eq!(outcome.children.len(), 1, "{outcome:?}");
    assert_eq!(outcome.children[0].dead_letters_scrubbed, 1);
    assert!(!pii_in(&path, "harvest_dead_letters", child));
}

/// Mirrors `erase_workflow_payloads_deletes_logs_and_reports_the_count`.
#[tokio::test]
async fn erase_deletes_logs_and_reports_the_count() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("logs.db");
    let mut rt = runtime(&path);
    let exec = completed_pii_run(&mut rt).await;
    let sql = "SELECT count(*) FROM harvest_workflow_logs WHERE exec_id = ?1";
    let lines = count(&path, sql, exec);
    assert!(lines > 0, "the run logs a line");

    let outcome = rt.erase_workflow_payloads(exec, "gdpr-req-1").unwrap();

    assert_eq!(
        i64::try_from(outcome.logs_deleted).unwrap(),
        lines,
        "{outcome:?}"
    );
    assert_eq!(count(&path, sql, exec), 0, "the log lines go");
}

/// Mirrors `an_erase_deletes_the_ledger_rows_of_the_run`.
#[tokio::test]
async fn an_erase_deletes_the_ledger_rows_of_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("ledger.db"));
    let exec = completed_pii_run(&mut rt).await;
    assert_eq!(rt.llm_ledger(exec).unwrap().len(), 1);

    let outcome = rt.erase_workflow_payloads(exec, "gdpr-ledger").unwrap();

    assert_eq!(outcome.ledger_rows_deleted, 1, "{outcome:?}");
    assert_eq!(rt.llm_ledger(exec).unwrap().len(), 0);
}

/// Mirrors `erasure_tombstones_the_projection_of_the_erased_run`. An erase
/// tombstones the snapshot of the run that wrote the row last.
#[tokio::test]
async fn erasure_tombstones_the_projection_of_the_erased_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("entity.db");
    let mut rt = runtime(&path);
    let exec = completed_pii_run(&mut rt).await;
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute(
        "INSERT INTO harvest_entity_state (workflow_name, workflow_id, exec_id, seq, \
           event_rowid, deleted, snapshot, updated_at) \
         VALUES ('pii_wf', 'entity-1', ?1, 0, 0, 0, ?2, 0)",
        rusqlite::params![exec.to_string(), json!({ "email": PII }).to_string()],
    )
    .unwrap();

    let outcome = rt.erase_workflow_payloads(exec, "test").unwrap();
    assert_eq!(outcome.entity_states_scrubbed, 1, "{outcome:?}");
    let snapshot: String = raw
        .query_row(
            "SELECT snapshot FROM harvest_entity_state WHERE workflow_id = 'entity-1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&snapshot).unwrap(),
        json!({ "_harvest_erased": true })
    );

    let again = rt.erase_workflow_payloads(exec, "test").unwrap();
    assert_eq!(
        again.entity_states_scrubbed, 0,
        "a tombstone is not scrubbed twice"
    );
}

/// Mirrors `erase_returns_409_on_non_terminal_execution`. The refusal
/// writes nothing.
#[tokio::test]
async fn erase_refuses_a_non_terminal_execution() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("running.db");
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("pii_wf", input()).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let err = rt.erase_workflow_payloads(exec, "gdpr").unwrap_err();

    assert_eq!(
        err.to_string(),
        format!(
            "invalid configuration: workflow execution {exec} is not in a terminal state \
             (current state: RUNNING); payload erasure is only permitted for terminal executions"
        )
    );
    assert_eq!(tombstoned_inputs(&path, exec), 0);
    assert!(pii_in(&path, "harvest_executions", exec));
}

/// Mirrors `erase_is_idempotent`.
#[tokio::test]
async fn erase_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("again.db"));
    let exec = completed_pii_run(&mut rt).await;

    let first = rt.erase_workflow_payloads(exec, "").unwrap();
    assert!(first.fields_tombstoned > 0, "{first:?}");
    let second = rt.erase_workflow_payloads(exec, "").unwrap();
    assert_eq!(second.fields_tombstoned, 0, "{second:?}");
    assert_eq!(second.events_scrubbed, 0, "{second:?}");
    assert!(second.execution_row_scrubbed);
}

/// Mirrors `erase_does_not_affect_adjacent_running_workflow`.
#[tokio::test]
async fn erase_does_not_affect_an_adjacent_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("adjacent.db");
    let mut rt = runtime(&path);
    let target = completed_pii_run(&mut rt).await;
    let adjacent = rt.start_workflow("pii_wf", input()).unwrap();
    rt.run_until_blocked(adjacent).await.unwrap();

    rt.erase_workflow_payloads(target, "").unwrap();

    assert!(!pii_in(&path, "harvest_events", target));
    assert!(pii_in(&path, "harvest_events", adjacent));
    assert!(pii_in(&path, "harvest_executions", adjacent));
}

/// Mirrors `erase_returns_404_for_unknown_execution`.
#[tokio::test]
async fn erase_of_an_unknown_execution_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("unknown.db"));
    let missing = ExecutionId::new();
    let err = rt.erase_workflow_payloads(missing, "").unwrap_err();
    assert!(
        matches!(err, SqliteError::ExecutionNotFound(id) if id == missing),
        "{err:?}"
    );
}

// ── The cascade to children ──────────────────────────────────────────────────

/// An erase of a parent reaches its terminal child, and reports it.
#[tokio::test]
async fn erase_cascades_into_a_terminal_child() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("child.db");
    let mut rt = runtime(&path);
    let parent = completed(&mut rt, "parent_wf").await;
    let child = only_child(&rt, parent);
    assert!(pii_in(&path, "harvest_events", child));

    let outcome = rt.erase_workflow_payloads(parent, "gdpr").unwrap();

    assert_eq!(outcome.children.len(), 1, "{outcome:?}");
    assert_eq!(outcome.children[0].execution_id, child.to_string());
    assert!(outcome.children[0].execution_row_scrubbed);
    assert!(outcome.skipped_children.is_empty(), "{outcome:?}");
    assert!(outcome.failures.is_empty(), "{outcome:?}");
    for exec in [parent, child] {
        assert!(!pii_in(&path, "harvest_events", exec));
        assert!(!pii_in(&path, "harvest_executions", exec));
    }
}

/// A child that is not terminal is a skip with no reason. Its PII stays.
#[tokio::test]
async fn a_non_terminal_child_is_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live-child.db");
    let mut rt = runtime(&path);
    let parent = completed(&mut rt, "detached_parent").await;
    let child = only_child(&rt, parent);
    rt.run_until_blocked(child).await.unwrap();

    let outcome = rt.erase_workflow_payloads(parent, "gdpr").unwrap();

    assert!(outcome.children.is_empty(), "{outcome:?}");
    assert!(outcome.failures.is_empty(), "{outcome:?}");
    assert_eq!(outcome.skipped_children.len(), 1, "{outcome:?}");
    let skipped = &outcome.skipped_children[0];
    assert_eq!(skipped.execution_id, child.to_string());
    assert_eq!(skipped.state, "RUNNING");
    assert_eq!(skipped.reason, None);
    assert!(pii_in(&path, "harvest_events", child));
}

// ── The legal hold ───────────────────────────────────────────────────────────

/// Mirrors `erase_rejected_while_held`. The refusal names the hold and
/// tombstones nothing. After a release, the erase tombstones the input.
#[tokio::test]
async fn erasure_of_a_run_under_legal_hold_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("held.db");
    let mut rt = runtime(&path);
    let exec = completed_pii_run(&mut rt).await;
    rt.set_legal_hold(exec, "subpoena-42", None, "legal")
        .unwrap();

    let err = rt.erase_workflow_payloads(exec, "gdpr").unwrap_err();

    assert_eq!(err.to_string(), hold_refusal(exec, "subpoena-42"));
    assert_eq!(tombstoned_inputs(&path, exec), 0, "nothing is tombstoned");
    assert!(pii_in(&path, "harvest_executions", exec));

    rt.release_legal_hold(exec).unwrap();
    rt.erase_workflow_payloads(exec, "gdpr").unwrap();
    assert!(
        tombstoned_inputs(&path, exec) > 0,
        "the input is tombstoned"
    );
}

/// A hold with no reason names `no reason recorded`, as on Postgres.
#[tokio::test]
async fn a_hold_without_a_reason_is_named_in_the_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("no-reason.db"));
    let exec = completed_pii_run(&mut rt).await;
    rt.set_legal_hold(exec, "", None, "legal").unwrap();

    let err = rt.erase_workflow_payloads(exec, "gdpr").unwrap_err();

    assert_eq!(err.to_string(), hold_refusal(exec, "no reason recorded"));
}

/// Mirrors `held_child_is_skipped_not_failed_during_cascade`. The held child
/// is a skip that names the hold. The parent erases, and the child keeps its
/// events.
#[tokio::test]
async fn a_held_child_is_skipped_and_the_parent_erases() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("held-child.db");
    let mut rt = runtime(&path);
    let parent = completed(&mut rt, "parent_wf").await;
    let child = only_child(&rt, parent);
    rt.set_legal_hold(child, "child subpoena", None, "legal")
        .unwrap();

    let outcome = rt.erase_workflow_payloads(parent, "gdpr").unwrap();

    assert!(outcome.failures.is_empty(), "{outcome:?}");
    assert!(outcome.children.is_empty(), "{outcome:?}");
    assert_eq!(outcome.skipped_children.len(), 1, "{outcome:?}");
    let skipped = &outcome.skipped_children[0];
    assert_eq!(skipped.execution_id, child.to_string());
    assert_eq!(skipped.state, "COMPLETED");
    assert_eq!(
        skipped.reason.as_deref(),
        Some("legal hold (child subpoena)")
    );
    assert!(tombstoned_inputs(&path, parent) > 0, "the parent erases");
    assert_eq!(
        tombstoned_inputs(&path, child),
        0,
        "the child keeps its events"
    );
    assert!(pii_in(&path, "harvest_events", child));
}

/// A hold past its expiry does not block an erasure.
#[tokio::test]
async fn an_expired_legal_hold_does_not_block_erasure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("expired.db");
    let mut rt = runtime(&path);
    let exec = completed_pii_run(&mut rt).await;
    let past = Timestamp::now() - SignedDuration::from_hours(1);
    let outcome = rt
        .set_legal_hold(exec, "lapsed", Some(past), "legal")
        .unwrap();
    assert!(!outcome.held, "{outcome:?}");

    let erased = rt.erase_workflow_payloads(exec, "gdpr").unwrap();

    assert!(erased.fields_tombstoned > 0, "{erased:?}");
    assert!(!pii_in(&path, "harvest_events", exec));
}

/// An expired hold on a child does not skip it.
#[tokio::test]
async fn an_expired_hold_on_a_child_does_not_skip_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("expired-child.db");
    let mut rt = runtime(&path);
    let parent = completed(&mut rt, "parent_wf").await;
    let child = only_child(&rt, parent);
    let past = Timestamp::now() - SignedDuration::from_hours(1);
    rt.set_legal_hold(child, "lapsed", Some(past), "legal")
        .unwrap();

    let outcome = rt.erase_workflow_payloads(parent, "gdpr").unwrap();

    assert_eq!(outcome.children.len(), 1, "{outcome:?}");
    assert!(outcome.skipped_children.is_empty(), "{outcome:?}");
    assert!(!pii_in(&path, "harvest_events", child));
}

// ── Completion callback rows ─────────────────────────────────────────────────

/// The frozen envelope of a callback of `exec`, with PII in its result.
fn envelope(exec: ExecutionId) -> Value {
    json!({
        "execution_id": exec.to_string(),
        "state": "COMPLETED",
        "result": { "email": PII },
    })
}

/// Insert one delivery row of `exec` in `state`, with the envelope of
/// [`envelope`]. It has made 2 attempts, and its next one is due far in the
/// future. Returns its id.
fn insert_delivery(path: &std::path::Path, exec: ExecutionId, state: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_completion_deliveries \
               (id, exec_id, callback_index, workflow_name, workflow_id, target_url, \
                event_filter, terminal_state, payload, state, attempt, max_attempts, \
                retry_policy, next_attempt_at, created_at_us, updated_at_us) \
             VALUES (?1, ?2, 0, 'pii_wf', 'pii', 'https://receiver.example.com/hook', \
                     '{\"type\":\"AnyTerminal\"}', 'COMPLETED', ?3, ?4, 2, 5, '{}', \
                     ?5, ?6, ?6)",
            rusqlite::params![
                id,
                exec.to_string(),
                envelope(exec).to_string(),
                state,
                DUE,
                Timestamp::now().as_microsecond(),
            ],
        )
        .unwrap();
    id
}

/// The due time of each delivery of [`insert_delivery`], in epoch
/// milliseconds.
const DUE: i64 = 4_102_444_800_000;

/// Insert the `CALLBACK` dead letter of `delivery`, with the envelope of
/// [`envelope`] as its input.
fn insert_callback_dead_letter(path: &std::path::Path, exec: ExecutionId, delivery: &str) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, input_json, error, \
                attempts, failed_at) \
             VALUES (?1, ?2, 'completion-callback', 'CALLBACK', ?3, ?4, \
                     'delivery exhausted 10 attempts', 10, ?5)",
            rusqlite::params![
                uuid::Uuid::new_v4().to_string(),
                delivery,
                exec.to_string(),
                envelope(exec).to_string(),
                Timestamp::now().as_microsecond(),
            ],
        )
        .unwrap();
}

/// The stored JSON of `column` in the rows of `exec` in `table`.
fn stored(path: &std::path::Path, table: &str, column: &str, exec: ExecutionId) -> Vec<Value> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare(&format!("SELECT {column} FROM {table} WHERE exec_id = ?1"))
        .unwrap();
    stmt.query_map([exec.to_string()], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|text| serde_json::from_str(&text.unwrap()).unwrap())
        .collect()
}

/// The state, the attempt and the due time of the delivery `id`.
fn schedule(path: &std::path::Path, id: &str) -> (String, i64, i64) {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT state, attempt, next_attempt_at FROM harvest_completion_deliveries \
             WHERE id = ?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
}

/// Purge each run two hours on, under a one-hour age. With `summary`, each
/// purged run keeps a summary.
fn purge(rt: &mut SqliteRuntime, summary: bool) -> u64 {
    let mut policy =
        autumn_harvest_sqlite::PurgePolicy::new().max_age(std::time::Duration::from_secs(3600));
    if summary {
        policy = policy.summary(autumn_harvest::retention::SummaryPolicy::for_days(30));
    }
    rt.purge_with_as_of(Timestamp::now() + SignedDuration::from_hours(2), &policy)
        .unwrap()
        .removed
}

/// Mirrors `erase_execution_exists_still_scrubs_callback_pii` and
/// `erase_tombstones_pii_in_a_pending_completion_delivery_without_touching_its_schedule`.
///
/// The erasure tombstones the payload of a pending delivery and the input of
/// a `CALLBACK` dead letter. The state, the attempt and the due time of the
/// delivery stay, so it still posts, with the tombstone.
#[tokio::test]
async fn erase_execution_exists_still_scrubs_callback_pii() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("callback.db");
    let mut rt = runtime(&path);
    let exec = completed_pii_run(&mut rt).await;
    let delivery = insert_delivery(&path, exec, "PENDING");
    insert_callback_dead_letter(&path, exec, &delivery);
    let before = schedule(&path, &delivery);
    assert!(pii_in(&path, "harvest_completion_deliveries", exec));

    let outcome = rt.erase_workflow_payloads(exec, "DSR-002").unwrap();

    assert!(outcome.execution_row_scrubbed, "{outcome:?}");
    assert_eq!(outcome.completion_deliveries_scrubbed, 1, "{outcome:?}");
    assert_eq!(outcome.dead_letters_scrubbed, 1, "{outcome:?}");
    let tombstone = [json!({ "_harvest_erased": true })];
    assert_eq!(
        stored(&path, "harvest_completion_deliveries", "payload", exec),
        tombstone
    );
    assert_eq!(
        stored(&path, "harvest_dead_letters", "input_json", exec),
        tombstone
    );
    assert!(!pii_in(&path, "harvest_completion_deliveries", exec));
    assert!(!pii_in(&path, "harvest_dead_letters", exec));
    assert_eq!(
        schedule(&path, &delivery),
        before,
        "the erasure leaves the schedule of the delivery alone"
    );

    // A repeat counts the rows again, as the Postgres update does.
    let again = rt.erase_workflow_payloads(exec, "DSR-002").unwrap();
    assert_eq!(again.completion_deliveries_scrubbed, 1, "{again:?}");
}

/// Mirrors `erase_tombstones_pii_in_a_callback_dead_letter_row`. The scrub
/// reaches the `CALLBACK` dead letter of the run only. An activity dead
/// letter of another run keeps its input.
#[tokio::test]
async fn erase_tombstones_pii_in_a_callback_dead_letter_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("callback.db");
    let mut rt = runtime(&path);
    let exec = completed_pii_run(&mut rt).await;
    let other = completed_pii_run(&mut rt).await;
    let delivery = insert_delivery(&path, exec, "FAILED");
    insert_callback_dead_letter(&path, exec, &delivery);
    insert_activity_dead_letter(&path, other);

    let outcome = rt.erase_workflow_payloads(exec, "DSR-003").unwrap();

    assert_eq!(outcome.dead_letters_scrubbed, 1, "{outcome:?}");
    assert_eq!(
        stored(&path, "harvest_dead_letters", "input_json", exec),
        [json!({ "_harvest_erased": true })]
    );
    assert_eq!(
        stored(&path, "harvest_dead_letters", "input_json", other),
        [input()],
        "the dead letter of another run keeps its input"
    );
}

/// Mirrors `erase_summary_only_scrubs_lingering_completion_callback_pii`.
///
/// A purge keeps a `FAILED` delivery and its `CALLBACK` dead letter, and a
/// summary of the run. An erasure of the summarized run scrubs all three.
#[tokio::test]
async fn erase_summary_only_scrubs_lingering_completion_callback_pii() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("callback.db");
    let mut rt = runtime(&path);
    let exec = completed_pii_run(&mut rt).await;
    let delivery = insert_delivery(&path, exec, "FAILED");
    insert_callback_dead_letter(&path, exec, &delivery);
    assert_eq!(purge(&mut rt, true), 1);
    assert!(pii_in(&path, "harvest_completion_deliveries", exec));
    assert!(pii_in(&path, "harvest_dead_letters", exec));

    let outcome = rt.erase_workflow_payloads(exec, "DSR-004").unwrap();

    assert!(!outcome.execution_row_scrubbed, "the run row is gone");
    assert!(outcome.summary_scrubbed, "{outcome:?}");
    assert_eq!(outcome.completion_deliveries_scrubbed, 1, "{outcome:?}");
    assert_eq!(outcome.dead_letters_scrubbed, 1, "{outcome:?}");
    assert!(!pii_in(&path, "harvest_completion_deliveries", exec));
    assert!(!pii_in(&path, "harvest_dead_letters", exec));
    assert_eq!(schedule(&path, &delivery).0, "FAILED");
}

/// A purge with no summary keeps the callback rows of the run too. The
/// summary-only path of Postgres counts them, so the erasure scrubs them
/// and answers with an outcome, not with not found.
#[tokio::test]
async fn erase_of_a_purged_run_scrubs_its_lingering_callback_pii() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("callback.db");
    let mut rt = runtime(&path);
    let exec = completed_pii_run(&mut rt).await;
    let delivery = insert_delivery(&path, exec, "FAILED");
    insert_callback_dead_letter(&path, exec, &delivery);
    assert_eq!(purge(&mut rt, false), 1);

    let outcome = rt.erase_workflow_payloads(exec, "DSR-005").unwrap();

    assert!(!outcome.summary_scrubbed, "{outcome:?}");
    assert_eq!(outcome.completion_deliveries_scrubbed, 1, "{outcome:?}");
    assert_eq!(outcome.dead_letters_scrubbed, 1, "{outcome:?}");
    assert!(!pii_in(&path, "harvest_completion_deliveries", exec));
    assert!(!pii_in(&path, "harvest_dead_letters", exec));
}

/// Mirrors `erasing_a_source_without_a_pool_reports_a_cross_shard_trigger_target_as_a_failure`.
///
/// A slot file can hold a fires row that names a target in another slot.
/// A runtime with no fleet cannot open that file. The erasure reports a
/// failure that names the source, and the source still erases.
#[tokio::test]
async fn a_trigger_target_in_another_slot_without_a_fleet_is_a_failure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("slot.harvest.db");
    let mut rt = runtime(&path);
    rt.claim_shard(autumn_harvest::types::ShardId::new(4096), "slot-04096")
        .unwrap();
    let source = completed(&mut rt, "child_wf").await;
    let trigger = uuid::Uuid::new_v4();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_completion_trigger_fires (source_exec_id, trigger_id, \
               fired_at_us, target_shard, target_workflow_name) \
             VALUES (?1, ?2, 0, 8192, 'child_wf')",
            [source.to_string(), trigger.to_string()],
        )
        .unwrap();

    let outcome = rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert!(outcome.execution_row_scrubbed, "{outcome:?}");
    let failure = outcome
        .failures
        .iter()
        .find(|failure| failure.execution_id == source.to_string())
        .unwrap_or_else(|| panic!("a failure names the source: {outcome:?}"));
    for part in [
        format!("'completion-trigger-{trigger}-{source}'"),
        "on shard 8192".to_string(),
        "Its payloads were not erased".to_string(),
    ] {
        assert!(failure.reason.contains(&part), "{part}: {}", failure.reason);
    }
}
