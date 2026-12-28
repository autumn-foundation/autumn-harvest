//! Fork of a workflow run on the `SQLite` backend.
//!
//! Each test mirrors a test of the Postgres `fork_tests.rs`. A fork copies a
//! history prefix of its source to a new run with a new workflow id. The
//! source keeps every row. A recorded fork takes each activity result from
//! the source record and never runs the activity again. A live fork runs it.
//! Each new history replays on the core `WorkflowReplayer`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::{ForkActivityOverride, WorkflowForkError, WorkflowForkRequest};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetPoint, ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionId, PURGE_BATCH, PurgePolicy, RunState, SqliteError, SqliteRuntime,
};
use jiff::Timestamp;
use serde_json::{Value, json};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Charges `amount`, then writes a receipt for the charge, as the Postgres
/// `fork_pay_wf` does. With `"local": true`, it first runs the local
/// activity `fork_lookup`. With `"session": true`, it charges in a worker
/// session. With `"race": true`, the charge races a receipt, and the charge
/// wins. With `"shield": true`, it waits for the signal `go` in a
/// non-cancellable block, and `"local": true` then runs `fork_lookup` in the
/// block.
#[workflow]
async fn fork_pay_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["shield"] == json!(true) {
        return ctx
            .non_cancellable(async {
                ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
                if input["local"] == json!(true) {
                    ctx.execute_local_activity_raw("fork_lookup", input.clone(), None, Some(30))
                        .await
                        .map_err(|e| e.to_string())?;
                }
                Ok::<Value, String>(json!("shielded"))
            })
            .await
            .map_err(|e| e.to_string())?;
    }
    if input["race"] == json!(true) {
        let won = ctx
            .race()
            .activity_raw("fork_charge", input.clone(), "default")
            .activity_raw("fork_receipt", json!({ "charge": "none" }), "default")
            .run()
            .await
            .map_err(|e| e.to_string())?;
        return Ok(json!({ "winner": won.index, "value": won.value }));
    }
    if input["local"] == json!(true) {
        ctx.execute_local_activity_raw("fork_lookup", input.clone(), None, Some(30))
            .await
            .map_err(|e| e.to_string())?;
    }
    let charge = if input["session"] == json!(true) {
        let session = ctx
            .create_session(autumn_harvest::context::SessionOptions::new("default"))
            .await
            .map_err(|e| e.to_string())?;
        let charge = session
            .execute_activity_raw("fork_charge", input.clone(), "default")
            .await
            .map_err(|e| e.to_string())?;
        session.complete().await.map_err(|e| e.to_string())?;
        charge
    } else {
        ctx.execute_activity_raw("fork_charge", input.clone(), "default")
            .await
            .map_err(|e| e.to_string())?
    };
    let receipt = ctx
        .execute_activity_raw("fork_receipt", json!({ "charge": charge }), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "charge": charge, "receipt": receipt }))
}

/// The calls of the two activities with a side effect.
#[derive(Clone, Default)]
struct Calls {
    /// Calls of `fork_charge`.
    charges: Arc<AtomicUsize>,
    /// Calls of `fork_lookup`.
    lookups: Arc<AtomicUsize>,
}

impl Calls {
    fn charges(&self) -> usize {
        self.charges.load(Ordering::SeqCst)
    }

    fn lookups(&self) -> usize {
        self.lookups.load(Ordering::SeqCst)
    }
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

/// Opens a runtime with `fork_pay_wf` under `info` and its three activities.
fn runtime_with(path: &std::path::Path, info: &WorkflowInfo) -> (SqliteRuntime, Calls) {
    let calls = Calls::default();
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(info);
    let charges = Arc::clone(&calls.charges);
    rt.register_activity_raw(
        "fork_charge",
        ActivitySpec::new(1, move |input| {
            let count = charges.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(json!({ "charge_id": format!("ch-{count}"), "amount": input["amount"] }))
        }),
    );
    rt.register_activity_raw(
        "fork_receipt",
        ActivitySpec::new(1, |input| {
            Ok(json!({ "receipt_for": input["charge"]["charge_id"] }))
        }),
    );
    let lookups = Arc::clone(&calls.lookups);
    rt.register_activity_raw(
        "fork_lookup",
        ActivitySpec::new(1, move |_| {
            lookups.fetch_add(1, Ordering::SeqCst);
            Ok(json!("found"))
        }),
    );
    (rt, calls)
}

fn runtime(path: &std::path::Path) -> (SqliteRuntime, Calls) {
    runtime_with(path, &fork_pay_wf_info())
}

fn request(effects: ForkEffects) -> WorkflowForkRequest {
    WorkflowForkRequest {
        reason: "what-if".to_string(),
        operator_id: "tester".to_string(),
        effects,
        ..WorkflowForkRequest::default()
    }
}

/// Runs a source with `input` to `COMPLETED`.
async fn completed_source(rt: &mut SqliteRuntime, input: Value) -> ExecutionId {
    let source = rt.start_workflow("fork_pay_wf", input).unwrap();
    let state = rt.run_until_blocked(source).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    source
}

/// Forks `source` and returns the new run.
fn fork(rt: &mut SqliteRuntime, source: ExecutionId, request: WorkflowForkRequest) -> ExecutionId {
    rt.fork(source, request).unwrap().new_exec_id
}

fn fork_error(error: SqliteError) -> WorkflowForkError {
    match error {
        SqliteError::Fork(inner) => *inner,
        other => panic!("expected a fork refusal, got {other:?}"),
    }
}

/// The stored `event_json` rows of `exec`, in `seq` order.
fn event_rows(path: &std::path::Path, exec: ExecutionId) -> Vec<(i64, String)> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare("SELECT seq, event_json FROM harvest_events WHERE exec_id = ?1 ORDER BY seq")
        .unwrap();
    stmt.query_map([exec.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// Every column of the execution row of `exec`, as text.
fn row_text(path: &std::path::Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT quote(state) || quote(workflow_id) || quote(input_json) || quote(output_json) \
           || quote(error) || quote(closed_at) || quote(started_at) || quote(memo) \
           || quote(search_attrs) || quote(quota_key) || quote(start_source) \
           || quote(start_source_ref) FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// One column of the execution row of `exec`, read raw.
fn column(path: &std::path::Path, exec: ExecutionId, name: &str) -> Option<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        &format!("SELECT {name} FROM harvest_executions WHERE exec_id = ?1"),
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// Runs `sql` on a raw connection with `exec` bound to `?1`.
fn execute(path: &std::path::Path, sql: &str, exec: ExecutionId) {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.execute(sql, [exec.to_string()]).unwrap();
}

/// Replaces the stored input of `exec` with the erasure tombstone, as an
/// erasure does.
fn erase_input(path: &std::path::Path, exec: ExecutionId) {
    execute(
        path,
        "UPDATE harvest_executions SET input_json = '{\"_harvest_erased\":true}' \
         WHERE exec_id = ?1",
        exec,
    );
}

fn execution_count(path: &std::path::Path) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row("SELECT COUNT(*) FROM harvest_executions", [], |r| r.get(0))
        .unwrap()
}

async fn assert_replays(history: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register_fn("fork_pay_wf", fork_pay_wf_info().handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

fn error_of(path: &std::path::Path, exec: ExecutionId) -> String {
    column(path, exec, "error").unwrap_or_default()
}

// ── A fork leaves its source and takes the record ─────────────────────────────

/// Mirrors `fork_of_a_completed_run_leaves_the_source_unchanged`.
#[tokio::test]
async fn fork_of_a_completed_run_leaves_the_source_unchanged() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "ac1", "amount": 42 })).await;
    let before = (row_text(&path, source), event_rows(&path, source));

    let forked = fork(&mut rt, source, request(ForkEffects::Recorded));
    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let after = (row_text(&path, source), event_rows(&path, source));
    assert_eq!(before, after, "the source row and history are unchanged");
    assert_ne!(
        column(&path, forked, "workflow_id"),
        column(&path, source, "workflow_id"),
        "a new workflow id"
    );
    assert_eq!(column(&path, forked, "parent_exec_id"), None, "a root");
    assert_eq!(
        column(&path, forked, "start_source").as_deref(),
        Some("fork")
    );
    assert_eq!(
        column(&path, forked, "start_source_ref"),
        Some(source.to_string())
    );
    assert_eq!(
        column(&path, forked, "output_json"),
        column(&path, source, "output_json"),
        "the fork returns the recorded result"
    );
    let history = rt.load_history(forked).unwrap();
    assert!(
        history.iter().any(|event| matches!(
            event,
            WorkflowEvent::WorkflowForked { forked_from_exec_id, effects: ForkEffects::Recorded, .. }
                if *forked_from_exec_id == source
        )),
        "the fork history names its source: {history:?}"
    );
    assert_replays(rt.load_history(forked).unwrap()).await;
}

/// Mirrors `recorded_fork_does_not_run_a_completed_activity_again`.
#[tokio::test]
async fn recorded_fork_does_not_run_a_completed_activity_again() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "ac2", "amount": 42 })).await;
    assert_eq!(calls.charges(), 1);

    // The default request sets no effects mode.
    let forked = fork(
        &mut rt,
        source,
        WorkflowForkRequest {
            reason: "replay".to_string(),
            ..WorkflowForkRequest::default()
        },
    );
    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(calls.charges(), 1, "the fork must not charge again");
    assert_replays(rt.load_history(forked).unwrap()).await;
}

/// Mirrors `live_fork_runs_the_activity`.
#[tokio::test]
async fn live_fork_runs_the_activity() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "ac3", "amount": 42 })).await;

    let forked = fork(&mut rt, source, request(ForkEffects::Live));
    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(calls.charges(), 2, "a live fork runs the activity");
    assert_replays(rt.load_history(forked).unwrap()).await;
}

/// Mirrors `recorded_fork_fails_closed_without_a_record`.
#[tokio::test]
async fn recorded_fork_fails_closed_without_a_record() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "closed", "amount": 42 })).await;

    let mut changed = request(ForkEffects::Recorded);
    changed.input = Some(json!({ "tag": "closed", "amount": 7 }));
    let forked = fork(&mut rt, source, changed);
    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");

    assert_eq!(calls.charges(), 1, "no record, so no charge");
    let error = error_of(&path, forked);
    assert!(
        error.contains("ForkEffectUnavailable") || error.contains("no recorded result"),
        "the failure names the missing record: {error}"
    );
    assert_eq!(
        column(&path, forked, "input_json").as_deref(),
        Some(r#"{"amount":7,"tag":"closed"}"#)
    );
    assert_replays(rt.load_history(forked).unwrap()).await;
}

/// Mirrors `recorded_fork_fails_before_a_local_activity`.
#[tokio::test]
async fn recorded_fork_fails_before_a_local_activity() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "local", "amount": 42 })).await;

    // The new input takes the local-activity branch that the source skipped.
    let mut local = request(ForkEffects::Recorded);
    local.input = Some(json!({ "tag": "local", "amount": 42, "local": true }));
    let forked = fork(&mut rt, source, local);
    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");

    assert_eq!(calls.lookups(), 0, "the local activity never runs");
    assert_eq!(calls.charges(), 1);
    assert_eq!(
        error_of(&path, forked),
        "invalid configuration: recorded fork refused RunLocalActivity: recorded mode cannot \
         serve it, so fork with effects = live to run it"
    );
    assert_replays(rt.load_history(forked).unwrap()).await;
}

/// Mirrors `recorded_fork_refusal_completes_a_deferred_cancel`.
#[tokio::test]
async fn recorded_fork_refusal_completes_a_deferred_cancel() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let source = rt
        .start_workflow("fork_pay_wf", json!({ "tag": "shield", "shield": true }))
        .unwrap();
    let state = rt.run_until_blocked(source).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    rt.send_signal(source, "go", Value::Null).unwrap();
    let state = rt.run_until_blocked(source).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    // The new input takes the local-activity branch that the source skipped.
    let mut local = request(ForkEffects::Recorded);
    local.input = Some(json!({ "tag": "shield", "shield": true, "local": true }));
    let forked = fork(&mut rt, source, local);
    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    rt.cancel(forked, "operator abort").unwrap();
    rt.send_signal(forked, "go", Value::Null).unwrap();
    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(
        matches!(&state, RunState::Cancelled(reason) if reason == "operator abort"),
        "{state:?}"
    );

    assert_eq!(calls.lookups(), 0, "the refused local activity never runs");
    assert_eq!(error_of(&path, forked), "operator abort");
    // The refused cycle stores none of its commands, as on Postgres. The
    // cancel seals the run at the refused command, so the replay stops there.
    assert_replays(rt.load_history(forked).unwrap()).await;
}

/// Mirrors `override_replaces_a_recorded_result`.
#[tokio::test]
async fn override_replaces_a_recorded_result() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "override", "amount": 42 })).await;

    let mut overridden = request(ForkEffects::Recorded);
    // The new charge changes the receipt input, so no record matches it. The
    // receipt therefore needs its own override.
    overridden.activity_overrides = vec![
        ForkActivityOverride {
            activity_name: "fork_charge".to_string(),
            occurrence: 1,
            output: json!({ "charge_id": "stub", "amount": 0 }),
        },
        ForkActivityOverride {
            activity_name: "fork_receipt".to_string(),
            occurrence: 1,
            output: json!({ "receipt_for": "stub" }),
        },
    ];
    let forked = fork(&mut rt, source, overridden);
    let state = rt.run_until_blocked(forked).await.unwrap();
    let RunState::Completed(output) = state else {
        panic!("the fork completes, got {state:?}");
    };

    assert_eq!(calls.charges(), 1, "an override never runs the activity");
    assert_eq!(output["charge"]["charge_id"], json!("stub"));
    assert_eq!(output["receipt"]["receipt_for"], json!("stub"));
    assert_replays(rt.load_history(forked).unwrap()).await;
}

/// An activity with a result cap of 3 MiB, over the default cap of 2 MiB.
// The `#[activity]` macro needs an `async fn`.
#[allow(clippy::unused_async)]
#[activity(max_result_bytes = "3MiB")]
async fn fork_capped(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Mirrors `fork::tests::an_override_output_passes_the_declared_result_cap`.
///
/// The `max_result_bytes` of an activity raises the cap of its override
/// output, as it raises the cap of a real result. The source run never
/// schedules `fork_capped`, so the registry of this process gives its cap.
/// Activities with no declared cap get the default cap.
#[tokio::test]
async fn an_override_output_passes_the_declared_result_cap() {
    let (_dir, path) = temp_db();
    let (mut rt, _calls) = runtime(&path);
    rt.register_activity(&fork_capped_info());
    let source = completed_source(&mut rt, json!({ "tag": "cap", "amount": 1 })).await;
    let with = |activity_name: &str, bytes: usize| {
        let mut capped = request(ForkEffects::Recorded);
        capped.activity_overrides = vec![ForkActivityOverride {
            activity_name: activity_name.to_string(),
            occurrence: 1,
            output: json!("X".repeat(bytes)),
        }];
        capped
    };
    let refusal = |result: Result<_, SqliteError>| match result.map(|_| ()) {
        Err(error) => match fork_error(error) {
            WorkflowForkError::InvalidOverride { message } => message,
            other => panic!("expected an override refusal, got {other:?}"),
        },
        Ok(()) => panic!("expected an override refusal"),
    };
    // Over the default cap, under the declared cap.
    let mid = 2_500_000;
    rt.fork(source, with("fork_capped", mid))
        .expect("an output under the declared cap passes");
    let message = refusal(rt.fork(source, with("fork_capped", 3_200_000)));
    assert!(message.contains("over the cap of 3145728"), "{message}");
    // No declared cap, and no registration: the default cap applies.
    for name in ["fork_receipt", "fork_unregistered"] {
        let message = refusal(rt.fork(source, with(name, mid)));
        assert!(
            message.contains("over the cap of 2097152"),
            "{name}: {message}"
        );
    }
}

/// A workflow that runs [`fork_capped`] once.
#[workflow]
async fn fork_capped_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&fork_capped_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// Mirrors `fork_tests::an_override_reads_the_cap_that_the_source_recorded`.
///
/// The source run records the result cap of each activity that it
/// schedules. A fork on a process that does not register the activity
/// checks an override output against that cap, not the default cap.
#[tokio::test]
async fn an_override_reads_the_cap_that_the_source_recorded() {
    let (_dir, path) = temp_db();
    let source = {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&fork_capped_wf_info());
        rt.register_activity(&fork_capped_info());
        let source = rt.start_workflow("fork_capped_wf", json!("small")).unwrap();
        let state = rt.run_until_blocked(source).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        source
    };
    let recorded = rt_events_cap(&path, source);
    assert_eq!(
        recorded,
        Some(3 * 1024 * 1024),
        "the schedule records the cap"
    );

    // A process of another build: it runs the workflow, not the activity.
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.register_workflow(&fork_capped_wf_info());
    let with = |bytes: usize| {
        let mut capped = request(ForkEffects::Recorded);
        capped.activity_overrides = vec![ForkActivityOverride {
            activity_name: "fork_capped".to_string(),
            occurrence: 1,
            output: json!("X".repeat(bytes)),
        }];
        capped
    };
    rt.fork(source, with(2_500_000))
        .expect("an output under the recorded cap passes");
    let refused = rt.fork(source, with(3_200_000)).map(|_| ());
    let message = match refused {
        Err(error) => match fork_error(error) {
            WorkflowForkError::InvalidOverride { message } => message,
            other => panic!("expected an override refusal, got {other:?}"),
        },
        Ok(()) => panic!("expected an override refusal"),
    };
    assert!(message.contains("over the cap of 3145728"), "{message}");
}

/// The `result_cap` of the first `ActivityScheduled` event of `exec`.
fn rt_events_cap(path: &std::path::Path, exec: ExecutionId) -> Option<u64> {
    event_rows(path, exec).into_iter().find_map(|(_, json)| {
        let event: Value = serde_json::from_str(&json).unwrap();
        (event["type"] == json!("ActivityScheduled"))
            .then(|| event["data"]["result_cap"].as_u64())?
    })
}

// ── Refusals ─────────────────────────────────────────────────────────────────

/// Mirrors `fork_refuses_an_erased_source`.
#[tokio::test]
async fn fork_refuses_an_erased_source() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "erased", "amount": 1 })).await;
    erase_input(&path, source);

    for effects in [ForkEffects::Recorded, ForkEffects::Live] {
        let error = fork_error(rt.fork(source, request(effects)).unwrap_err());
        assert!(
            matches!(error, WorkflowForkError::ErasedSource { exec_id } if exec_id == source),
            "unexpected error: {error}"
        );
    }
    assert_eq!(execution_count(&path), 1, "a refused fork writes no row");
}

/// Mirrors `a_fork_of_a_fork_of_an_erased_source_is_refused`.
#[tokio::test]
async fn a_fork_of_a_fork_of_an_erased_source_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "lineage", "amount": 1 })).await;
    let first = fork(&mut rt, source, request(ForkEffects::Recorded));
    erase_input(&path, source);

    let error = fork_error(rt.fork(first, request(ForkEffects::Live)).unwrap_err());
    assert!(
        matches!(error, WorkflowForkError::ErasedSource { exec_id } if exec_id == source),
        "unexpected error: {error}"
    );
}

/// Mirrors `a_fork_lineage_with_a_deleted_ancestor_is_refused`.
#[tokio::test]
async fn a_fork_lineage_with_a_deleted_ancestor_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let root = completed_source(&mut rt, json!({ "tag": "gap", "amount": 1 })).await;
    let first = fork(&mut rt, root, request(ForkEffects::Recorded));
    execute(
        &path,
        "DELETE FROM harvest_executions WHERE exec_id = ?1",
        root,
    );

    let error = fork_error(rt.fork(first, request(ForkEffects::Recorded)).unwrap_err());
    assert!(
        matches!(error, WorkflowForkError::LineageGap { exec_id } if exec_id == root),
        "a deleted ancestor fails closed: {error}"
    );
    assert_eq!(
        error.to_string(),
        format!(
            "fork lineage ancestor {root} no longer exists on this shard, so its erasure cannot \
             be ruled out"
        )
    );
}

/// Mirrors `a_fork_of_an_unregistered_workflow_is_refused`.
#[tokio::test]
async fn a_fork_of_an_unregistered_workflow_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = rt
        .start_workflow("fork_pay_wf", json!({ "tag": "unregistered", "amount": 1 }))
        .unwrap();
    execute(
        &path,
        "UPDATE harvest_executions SET workflow_name = 'retired_wf' WHERE exec_id = ?1",
        source,
    );
    let error = fork_error(rt.fork(source, request(ForkEffects::Recorded)).unwrap_err());
    assert!(
        matches!(&error, WorkflowForkError::WorkflowNotRegistered { workflow_name } if workflow_name == "retired_wf"),
        "unexpected error: {error}"
    );
}

/// A refusal from the other files of a fleet binds a caller-chosen key only.
#[tokio::test]
async fn a_fleet_refusal_binds_a_caller_key_only() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = rt
        .start_workflow("fork_pay_wf", json!({ "tag": "fleet", "amount": 1 }))
        .unwrap();
    let refusal = || WorkflowForkError::WorkflowIdInUse {
        workflow_id: "elsewhere".to_string(),
    };

    // A key that this file refuses gets the local refusal first.
    let mut own_key = request(ForkEffects::Recorded);
    own_key.workflow_id = column(&path, source, "workflow_id");
    let error = fork_error(
        rt.fork_in_fleet(source, own_key, Some(refusal()))
            .unwrap_err(),
    );
    assert!(
        matches!(error, WorkflowForkError::InvalidOverride { .. }),
        "unexpected error: {error}"
    );

    let mut free_key = request(ForkEffects::Recorded);
    free_key.workflow_id = Some("elsewhere".to_string());
    let error = fork_error(
        rt.fork_in_fleet(source, free_key, Some(refusal()))
            .unwrap_err(),
    );
    assert!(
        matches!(&error, WorkflowForkError::WorkflowIdInUse { workflow_id } if workflow_id == "elsewhere"),
        "unexpected error: {error}"
    );
    assert_eq!(execution_count(&path), 1, "a refused fork writes no row");

    // A derived key cannot be held in another file, so the fork ignores it.
    let derived = rt
        .fork_in_fleet(source, request(ForkEffects::Recorded), Some(refusal()))
        .unwrap();
    assert_ne!(derived.new_exec_id, source);
    assert_eq!(execution_count(&path), 2);
}

/// Mirrors `fork_refuses_a_workflow_id_in_use`.
#[tokio::test]
async fn fork_refuses_a_workflow_id_in_use() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = rt
        .start_workflow("fork_pay_wf", json!({ "tag": "id", "amount": 1 }))
        .unwrap();
    let other = rt
        .start_workflow("fork_pay_wf", json!({ "tag": "id", "amount": 2 }))
        .unwrap();

    let mut other_id = request(ForkEffects::Recorded);
    other_id.workflow_id = column(&path, other, "workflow_id");
    let error = fork_error(rt.fork(source, other_id).unwrap_err());
    assert!(
        matches!(error, WorkflowForkError::WorkflowIdInUse { .. }),
        "unexpected error: {error}"
    );

    // The source key routes by-id calls to the real entity, so it is refused.
    let mut own_id = request(ForkEffects::Recorded);
    own_id.workflow_id = column(&path, source, "workflow_id");
    let error = fork_error(rt.fork(source, own_id).unwrap_err());
    assert!(
        matches!(error, WorkflowForkError::InvalidOverride { .. }),
        "unexpected error: {error}"
    );
    assert_eq!(execution_count(&path), 2, "a refused fork writes no row");
}

/// A value of `depth` nested one-element arrays, built without recursion.
fn nested_arrays(depth: usize) -> Value {
    let mut value = Value::Null;
    for _ in 0..depth {
        value = Value::Array(vec![value]);
    }
    value
}

/// Mirrors `a_fork_refuses_a_payload_nested_past_the_depth_cap`.
#[tokio::test]
async fn a_fork_refuses_a_payload_nested_past_the_depth_cap() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "deep", "amount": 1 })).await;

    let mut deep_input = request(ForkEffects::Recorded);
    deep_input.input = Some(nested_arrays(100_000));
    let error = fork_error(rt.fork(source, deep_input).unwrap_err());
    assert!(
        matches!(error, WorkflowForkError::InvalidOverride { .. }),
        "unexpected error: {error}"
    );

    let mut deep_output = request(ForkEffects::Recorded);
    deep_output.activity_overrides = vec![ForkActivityOverride {
        activity_name: "fork_charge".to_string(),
        occurrence: 1,
        output: nested_arrays(100_000),
    }];
    let error = fork_error(rt.fork(source, deep_output).unwrap_err());
    assert!(
        matches!(error, WorkflowForkError::InvalidOverride { .. }),
        "unexpected error: {error}"
    );
    assert_eq!(execution_count(&path), 1, "a refused fork writes no row");
}

/// Mirrors `a_fork_that_reaches_a_history_cap_is_refused`.
#[tokio::test]
async fn a_fork_that_reaches_a_history_cap_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = rt
        .start_workflow("fork_pay_wf", json!({ "tag": "cap", "amount": 1 }))
        .unwrap();
    for capped in [true, false] {
        if capped {
            rt.set_history_event_hard_cap(Some(1));
        } else {
            rt.set_history_event_hard_cap(None);
            rt.set_history_byte_hard_cap(Some(1));
        }
        let mut named = request(ForkEffects::Recorded);
        named.workflow_id = Some(format!("capped-fork-{capped}"));
        let error = fork_error(rt.fork(source, named).unwrap_err());
        assert!(
            matches!(error, WorkflowForkError::HistoryCapReached { measure, .. }
                if measure == if capped { "events" } else { "bytes" }),
            "a fork that reaches the cap is refused: {error}"
        );
        assert_eq!(execution_count(&path), 1, "a refused fork writes no row");
    }
}

// ── The prefix, the session, the race and a reset ────────────────────────────

/// Mirrors `a_fork_at_a_later_point_carries_the_prefix`.
#[tokio::test]
async fn a_fork_at_a_later_point_carries_the_prefix() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "later", "amount": 42 })).await;

    let mut later = request(ForkEffects::Recorded);
    later.fork_point = Some(ResetPoint::FirstActivityRun {
        activity_name: "fork_receipt".to_string(),
    });
    let result = rt.fork(source, later).unwrap();
    assert!(result.fork_event_id > 0, "the fork starts after the charge");
    assert_eq!(result.forked_from_exec_id, source);
    assert_eq!(result.effects, ForkEffects::Recorded);
    let carried = usize::try_from(result.fork_event_id).unwrap() + 1;
    assert_eq!(result.events_carried_over, carried);
    let state = rt.run_until_blocked(result.new_exec_id).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert_eq!(calls.charges(), 1, "the carried charge does not run again");
    assert_eq!(
        column(&path, result.new_exec_id, "output_json"),
        column(&path, source, "output_json")
    );
    let source_rows = event_rows(&path, source);
    let fork_rows = event_rows(&path, result.new_exec_id);
    assert_eq!(
        &fork_rows[..carried],
        &source_rows[..carried],
        "the prefix is copied"
    );
    let history = rt.load_history(result.new_exec_id).unwrap();
    assert!(
        matches!(history[carried], WorkflowEvent::WorkflowForked { .. }),
        "the marker follows the prefix: {history:?}"
    );
    assert!(
        history[..carried]
            .iter()
            .any(|event| matches!(event, WorkflowEvent::ActivityCompleted { .. })),
        "the prefix carries the charge result"
    );
    assert_replays(rt.load_history(result.new_exec_id).unwrap()).await;
}

/// Mirrors `recorded_fork_serves_a_member_of_a_closed_session`.
#[tokio::test]
async fn recorded_fork_serves_a_member_of_a_closed_session() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let input = json!({ "tag": "session", "amount": 5, "session": true });
    let source = completed_source(&mut rt, input).await;
    assert_eq!(calls.charges(), 1, "the source charges once");

    let mut at_member = request(ForkEffects::Recorded);
    at_member.fork_point = Some(ResetPoint::FirstActivityRun {
        activity_name: "fork_charge".to_string(),
    });
    let result = rt.fork(source, at_member).unwrap();
    assert!(result.fork_event_id > 0, "the fork carries the session");
    let state = rt.run_until_blocked(result.new_exec_id).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert_eq!(calls.charges(), 1, "the fork never charges");
    assert_eq!(
        column(&path, result.new_exec_id, "output_json"),
        column(&path, source, "output_json")
    );
    assert_replays(rt.load_history(result.new_exec_id).unwrap()).await;
}

/// Mirrors `a_held_race_loser_gets_its_terminal_in_the_fork`.
#[tokio::test]
async fn a_held_race_loser_gets_its_terminal_in_the_fork() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let source =
        completed_source(&mut rt, json!({ "tag": "race", "amount": 1, "race": true })).await;
    assert_eq!(calls.charges(), 1);

    let forked = fork(&mut rt, source, request(ForkEffects::Recorded));
    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(
        column(&path, forked, "output_json"),
        column(&path, source, "output_json")
    );
    assert_eq!(calls.charges(), 1, "the fork never charges");

    let history = rt.load_history(forked).unwrap();
    let scheduled = history
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityScheduled { .. }))
        .count();
    let terminals = history
        .iter()
        .filter(|event| {
            matches!(
                event,
                WorkflowEvent::ActivityCompleted { .. } | WorkflowEvent::ActivityFailed { .. }
            )
        })
        .count();
    assert_eq!(
        scheduled, terminals,
        "every scheduled activity has a terminal: {history:#?}"
    );
    assert_replays(rt.load_history(forked).unwrap()).await;
}

/// Mirrors `a_source_erased_after_the_fork_serves_no_record`.
#[tokio::test]
async fn a_source_erased_after_the_fork_serves_no_record() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "erased-later", "amount": 1 })).await;
    let forked = fork(&mut rt, source, request(ForkEffects::Recorded));
    erase_input(&path, source);

    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(calls.charges(), 1);
    let error = error_of(&path, forked);
    assert!(error.contains("no recorded result"), "{error}");
    assert_replays(rt.load_history(forked).unwrap()).await;
}

/// Mirrors `fork_of_a_running_source_leaves_it_running`.
#[tokio::test]
async fn fork_of_a_running_source_leaves_it_running() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = rt
        .start_workflow("fork_pay_wf", json!({ "tag": "running", "amount": 1 }))
        .unwrap();
    let before = event_rows(&path, source);

    let forked = fork(&mut rt, source, request(ForkEffects::Recorded));

    assert_eq!(column(&path, source, "state").as_deref(), Some("RUNNING"));
    assert_eq!(
        before,
        event_rows(&path, source),
        "the source history is unchanged"
    );
    assert_eq!(column(&path, forked, "state").as_deref(), Some("RUNNING"));
}

/// Mirrors `a_reset_of_a_recorded_fork_stays_recorded`.
#[tokio::test]
async fn a_reset_of_a_recorded_fork_stays_recorded() {
    let (_dir, path) = temp_db();
    let (mut rt, calls) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "reset", "amount": 42 })).await;
    let forked = fork(&mut rt, source, request(ForkEffects::Recorded));

    // Event 0 is before the fork marker. The reset appends its own marker.
    let reset = rt
        .reset(
            forked,
            WorkflowResetRequest {
                reset_to_event_id: Some(0),
                reset_point: None,
                reason: "retry".to_string(),
                operator_id: "tester".to_string(),
                signal_reapply: ResetSignalReapplyPolicy::Drop,
                allow_terminal_source: false,
            },
        )
        .unwrap();
    assert_eq!(
        column(&path, reset.new_exec_id, "start_source").as_deref(),
        Some("fork")
    );
    let state = rt.run_until_blocked(reset.new_exec_id).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(calls.charges(), 1, "the reset fork never charges");
    assert_replays(rt.load_history(reset.new_exec_id).unwrap()).await;
}

// ── Quota ────────────────────────────────────────────────────────────────────

/// Mirrors `a_fork_resolves_its_quota_key_under_the_current_policy`.
#[tokio::test]
async fn a_fork_resolves_its_quota_key_under_the_current_policy() {
    let (_dir, path) = temp_db();
    let mut info = fork_pay_wf_info();
    info.quota =
        Some(autumn_harvest::quota::QuotaPolicy::new("tenant").with_max_active_executions(5));
    let (mut rt, _) = runtime_with(&path, &info);
    let input = json!({ "tag": "quota-now", "amount": 1, "tenant": "acme" });
    let source = rt.start_workflow("fork_pay_wf", input).unwrap();
    execute(
        &path,
        "UPDATE harvest_executions SET quota_key = 'stale-tenant' WHERE exec_id = ?1",
        source,
    );

    let forked = fork(&mut rt, source, request(ForkEffects::Live));
    assert_eq!(column(&path, forked, "quota_key").as_deref(), Some("acme"));
}

/// Mirrors `the_copied_prefix_counts_against_the_history_quota`.
#[tokio::test]
async fn the_copied_prefix_counts_against_the_history_quota() {
    let (_dir, path) = temp_db();
    let mut info = fork_pay_wf_info();
    info.quota = Some(autumn_harvest::quota::QuotaPolicy::new("tenant").with_max_history_bytes(16));
    let (mut rt, _) = runtime_with(&path, &info);
    let input = json!({ "tag": "quota-bytes", "amount": 1, "tenant": "acme" });
    let source = rt.start_workflow("fork_pay_wf", input).unwrap();

    let error = rt.fork(source, request(ForkEffects::Live)).unwrap_err();
    assert!(
        matches!(
            error,
            SqliteError::QuotaExceeded {
                resource: autumn_harvest::quota::QuotaResource::HistoryBytes,
                ..
            }
        ),
        "the prefix alone exceeds the cap: {error:?}"
    );
    assert_eq!(execution_count(&path), 1, "a refused fork writes no row");
}

// ── Retention ────────────────────────────────────────────────────────────────

/// Purges with the window counted from two hours on, so each run closed now
/// is past a one-hour window.
fn purge_two_hours_on(rt: &mut SqliteRuntime) -> u64 {
    rt.purge_terminal_as_of(
        Timestamp::now() + jiff::SignedDuration::from_hours(2),
        std::time::Duration::from_secs(3600),
    )
    .unwrap()
}

/// Mirrors `retention_keeps_the_source_of_a_running_recorded_fork`.
#[tokio::test]
async fn retention_keeps_the_source_of_a_running_recorded_fork() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "pin", "amount": 1 })).await;
    // No drive runs the fork, so it stays `RUNNING`.
    let forked = fork(&mut rt, source, request(ForkEffects::Recorded));

    // The gate runs before the archive, so a kept source is not archived.
    let archiver = ForkRaceArchiver::default();
    let report = archive_two_hours_on(&mut rt, &archiver).await;
    assert_eq!(report.removed, 0, "the fork reads the source");
    assert!(archiver.ids().is_empty(), "a kept source is not archived");
    assert_eq!(purge_two_hours_on(&mut rt), 0, "the fork reads the source");
    assert!(column(&path, source, "state").is_some());

    // Once the fork ends, the source is a candidate again.
    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(purge_two_hours_on(&mut rt), 2, "no open fork reads it");
    assert_eq!(execution_count(&path), 0);
}

/// An archiver that records the id of each archived run.
#[derive(Default)]
struct ForkRaceArchiver {
    archived: std::sync::Mutex<Vec<ExecutionId>>,
}

impl ForkRaceArchiver {
    fn ids(&self) -> Vec<ExecutionId> {
        self.archived.lock().unwrap().clone()
    }
}

impl autumn_harvest::HistoryArchiver for ForkRaceArchiver {
    fn archive(
        &self,
        doc: &autumn_harvest::history_export::HistoryExportDocument,
    ) -> autumn_harvest::ArchiverFuture<'_> {
        self.archived.lock().unwrap().push(doc.execution_id);
        Box::pin(async { Ok(()) })
    }
}

/// The policy of [`purge_two_hours_on`].
fn one_hour() -> PurgePolicy {
    PurgePolicy::new().max_age(std::time::Duration::from_secs(3600))
}

fn two_hours_on() -> Timestamp {
    Timestamp::now() + jiff::SignedDuration::from_hours(2)
}

/// One archive pass of [`one_hour`], two hours on.
async fn archive_two_hours_on(
    rt: &mut SqliteRuntime,
    archiver: &ForkRaceArchiver,
) -> autumn_harvest_sqlite::PurgeReport {
    autumn_harvest_sqlite::purge_with_archiver_as_of(
        rt,
        two_hours_on(),
        &one_hour(),
        archiver,
        std::time::Duration::from_secs(30),
    )
    .await
    .unwrap()
}

/// Mirrors `a_fork_committed_after_the_scan_keeps_the_source`. The fork
/// commits after the read and before the commit of the archive. The commit
/// checks the fork pin again.
#[tokio::test]
async fn a_fork_committed_after_the_scan_keeps_the_source() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "race", "amount": 1 })).await;
    let archiver = ForkRaceArchiver::default();

    let mut batch = rt
        .select_archive_batch_as_of(two_hours_on(), &one_hour())
        .unwrap()
        .expect("the source is a candidate");
    batch
        .archive(None, &archiver, std::time::Duration::from_secs(30))
        .await;
    assert_eq!(archiver.ids(), vec![source], "the gate passed the source");
    let forked = fork(&mut rt, source, request(ForkEffects::Recorded));
    let report = rt.commit_archive_batch(batch).unwrap();
    assert_eq!(report.removed, 0, "the commit saw the new fork");
    assert!(column(&path, source, "state").is_some());

    rt.terminate(forked, "done").unwrap();
    assert_eq!(purge_two_hours_on(&mut rt), 2, "no open fork reads it");
}

/// Mirrors `a_fork_in_flight_at_the_delete_keeps_the_source`. A second
/// connection holds the write lock while it adds a recorded fork. The
/// commit waits for that lock, then sees the fork.
#[tokio::test]
async fn a_fork_in_flight_at_the_delete_keeps_the_source() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "in-flight", "amount": 1 })).await;
    let archiver = ForkRaceArchiver::default();
    let mut batch = rt
        .select_archive_batch_as_of(two_hours_on(), &one_hour())
        .unwrap()
        .expect("the source is a candidate");
    batch
        .archive(None, &archiver, std::time::Duration::from_secs(30))
        .await;

    let fork_id = ExecutionId::new();
    let (locked, held) = std::sync::mpsc::channel();
    let writer = {
        let path = path.clone();
        std::thread::spawn(move || {
            let mut raw = rusqlite::Connection::open(&path).unwrap();
            let tx = raw
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap();
            // A fork with no marker reads its source, as a recorded fork does.
            tx.execute(
                "INSERT INTO harvest_executions (exec_id, workflow_name, workflow_id, \
                 input_json, state, start_source, start_source_ref) \
                 VALUES (?1, 'fork_pay_wf', ?1, '{}', 'RUNNING', 'fork', ?2)",
                rusqlite::params![fork_id.to_string(), source.to_string()],
            )
            .unwrap();
            locked.send(()).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(300));
            tx.commit().unwrap();
        })
    };
    held.recv().unwrap();
    let report = rt.commit_archive_batch(batch).unwrap();
    writer.join().unwrap();
    assert_eq!(report.removed, 0, "the commit saw the held fork");
    assert!(column(&path, source, "state").is_some());

    execute(
        &path,
        "UPDATE harvest_executions SET state = 'COMPLETED', \
         closed_at = CAST(strftime('%s', 'now') AS INTEGER) * 1000000 WHERE exec_id = ?1",
        fork_id,
    );
    assert_eq!(purge_two_hours_on(&mut rt), 2, "no open fork reads it");
}

/// Mirrors `retention_deletes_the_source_once_its_recorded_forks_end`, with
/// `retention_does_not_keep_the_source_of_a_live_mode_fork`.
#[tokio::test]
async fn retention_deletes_the_source_once_its_recorded_forks_end() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "unpin", "amount": 1 })).await;
    let first = fork(&mut rt, source, request(ForkEffects::Recorded));
    let second = fork(&mut rt, source, request(ForkEffects::Recorded));

    rt.terminate(first, "done").unwrap();
    assert_eq!(purge_two_hours_on(&mut rt), 1, "only the ended fork goes");
    assert!(
        column(&path, source, "state").is_some(),
        "one fork still runs"
    );

    rt.terminate(second, "done").unwrap();
    assert_eq!(purge_two_hours_on(&mut rt), 2);
    assert_eq!(execution_count(&path), 0);

    // A live fork reads no source, so it keeps nothing.
    let live_source = completed_source(&mut rt, json!({ "tag": "live", "amount": 1 })).await;
    let live = fork(&mut rt, live_source, request(ForkEffects::Live));
    assert_eq!(purge_two_hours_on(&mut rt), 1, "a live fork pins nothing");
    assert_eq!(column(&path, live, "state").as_deref(), Some("RUNNING"));
}

/// Mirrors `retention_does_not_keep_the_source_of_a_quiet_live_fork`.
#[tokio::test]
async fn retention_does_not_keep_the_source_of_a_quiet_live_fork() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "quiet", "amount": 1 })).await;
    let quiet = fork(&mut rt, source, request(ForkEffects::LiveQuiet));
    assert_eq!(
        purge_two_hours_on(&mut rt),
        1,
        "a quiet live fork pins nothing"
    );
    assert_eq!(column(&path, quiet, "state").as_deref(), Some("RUNNING"));
}

/// Mirrors `retention_moves_past_more_pinned_sources_than_one_tick_reads`.
///
/// The oldest runs fill a whole bounded call, and an open recorded fork
/// reads each of them. The next call starts past them, so the newer runs go.
#[tokio::test]
async fn retention_moves_past_more_pinned_sources_than_one_call_reads() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let mut pinned = Vec::new();
    for n in 0..=PURGE_BATCH {
        let source = completed_source(&mut rt, json!({ "tag": "pin", "amount": n })).await;
        fork(&mut rt, source, request(ForkEffects::Recorded));
        pinned.push(source);
    }
    let free = [
        completed_source(&mut rt, json!({ "tag": "free", "amount": 1 })).await,
        completed_source(&mut rt, json!({ "tag": "free", "amount": 2 })).await,
    ];

    let policy = PurgePolicy::new()
        .max_age(std::time::Duration::from_secs(3600))
        .batch_limit(1);
    let later = Timestamp::now() + jiff::SignedDuration::from_hours(2);
    let mut cursor = None;
    let mut removed = 0;
    for _ in 0..3 {
        let report = rt
            .purge_with_as_of(later, &policy.clone().resume_from(cursor))
            .unwrap();
        removed += report.removed;
        cursor = report.next_cursor;
        if report.complete {
            break;
        }
    }
    assert_eq!(removed, 2, "only the runs that no fork reads go");
    for exec in free {
        assert!(
            matches!(rt.describe(exec), Err(SqliteError::ExecutionNotFound(_))),
            "{exec} goes"
        );
    }
    for exec in &pinned {
        assert!(column(&path, *exec, "state").is_some(), "{exec} stays");
    }
    assert_replays(rt.load_history(pinned[0]).unwrap()).await;

    // With only pinned runs left, a bounded pass still reaches its end.
    let mut calls = 0;
    let mut cursor = None;
    loop {
        calls += 1;
        let report = rt
            .purge_with_as_of(later, &policy.clone().resume_from(cursor))
            .unwrap();
        assert_eq!(report.removed, 0);
        if report.complete {
            assert_eq!(report.next_cursor, None, "a complete pass starts over");
            break;
        }
        assert!(calls < 3, "the pass ends past the pinned runs");
        cursor = report.next_cursor;
    }
}

/// Moves the close time of `exec` three hours back, so a purge with a
/// one-hour window counted from now takes it.
fn age(path: &std::path::Path, exec: ExecutionId) {
    execute(
        path,
        "UPDATE harvest_executions SET closed_at = closed_at - 10800000000 \
         WHERE exec_id = ?1",
        exec,
    );
}

/// Seals `exec` `FAILED` now and stores one dead letter of `task_type` for
/// it, as a quarantine does.
fn dead_letter_the_fork(path: &std::path::Path, exec: ExecutionId, task_type: &str) {
    let raw = rusqlite::Connection::open(path).unwrap();
    let now = Timestamp::now().as_microsecond();
    raw.execute(
        "UPDATE harvest_executions SET state = 'FAILED', closed_at = ?2 WHERE exec_id = ?1",
        rusqlite::params![exec.to_string(), now],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
            input_json, error, attempts, failed_at, owner, severity, workflow_name, \
            quota_key) \
         VALUES (?1, ?2, 'default', ?3, ?4, NULL, '{}', 'poison', 3, ?5, NULL, NULL, \
                 'fork_pay_wf', NULL)",
        rusqlite::params![
            uuid::Uuid::new_v4().to_string(),
            uuid::Uuid::new_v4().to_string(),
            task_type,
            exec.to_string(),
            now,
        ],
    )
    .unwrap();
}

/// Purges each run closed over one hour ago.
fn purge_aged(rt: &mut SqliteRuntime) -> u64 {
    rt.purge_terminal_as_of(Timestamp::now(), std::time::Duration::from_secs(3600))
        .unwrap()
}

/// Mirrors `retention_keeps_the_source_of_a_dead_lettered_recorded_fork`.
///
/// A dead-lettered recorded fork is `FAILED`, but a redrive can reopen it.
/// So it keeps its source until the dead letter goes.
#[tokio::test]
async fn retention_keeps_the_source_of_a_dead_lettered_recorded_fork() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "dlq", "amount": 1 })).await;
    let forked = fork(&mut rt, source, request(ForkEffects::Recorded));
    age(&path, source);
    dead_letter_the_fork(&path, forked, "workflow");

    assert_eq!(purge_aged(&mut rt), 0, "a redrive can reopen the fork");
    assert!(column(&path, source, "state").is_some());

    execute(
        &path,
        "DELETE FROM harvest_dead_letters WHERE exec_id = ?1",
        forked,
    );
    assert_eq!(purge_aged(&mut rt), 1, "nothing can reopen the fork");
    assert!(matches!(
        rt.describe(source),
        Err(SqliteError::ExecutionNotFound(_))
    ));
    assert_eq!(column(&path, forked, "state").as_deref(), Some("FAILED"));
}

/// Mirrors `retention_ignores_a_callback_dead_letter_of_a_fork`.
///
/// A callback dead letter redrives only a delivery, so it never reopens the
/// fork. The pin matches its type in any case, as a redrive does.
#[tokio::test]
async fn retention_ignores_a_callback_dead_letter_of_a_fork() {
    let (_dir, path) = temp_db();
    let (mut rt, _) = runtime(&path);
    let source = completed_source(&mut rt, json!({ "tag": "dlq-cb", "amount": 1 })).await;
    let forked = fork(&mut rt, source, request(ForkEffects::Recorded));
    age(&path, source);
    dead_letter_the_fork(&path, forked, "callback");

    assert_eq!(purge_aged(&mut rt), 1, "a delivery cannot reopen the fork");
    assert!(matches!(
        rt.describe(source),
        Err(SqliteError::ExecutionNotFound(_))
    ));
}
