//! The run tenant on the `SQLite` backend (issue #1977).
//!
//! A run stamped with a tenant passes the tenant to every run derived from
//! it. That is awaited and detached children, continue-as-new successors,
//! retries, resets, forks and re-runs. A run with no tenant passes none. A
//! start with a tenant never attaches to, replaces or seals a run of another
//! tenant.
//! Each test mirrors `tenant_propagation_tests.rs` of the core crate. Each
//! history replays on the core `WorkflowReplayer`.

// The `#[workflow]` macro reads its input through an underscore binding.
#![allow(clippy::used_underscore_binding)]
// `#[activity]` needs an `async fn`, also for a body with no `.await`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::batch::BatchFilter;
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetPoint, ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::ParentClosePolicy;
use autumn_harvest::{UpdateId, WorkflowInfo};
use autumn_harvest_sqlite::{
    ActivitySpec, BatchResetRequest, ExecutionFilter, RunState, SignalWithStart, SqliteError,
    SqliteRerunRequest, SqliteRuntime, StartOptions, UpdateWithStart,
};
use serde_json::{Value, json};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Spawns an awaited and a detached child, then continues as new once.
#[workflow]
async fn tp_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("tp_child", json!({}))
        .await
        .map_err(|e| e.to_string())?;
    ctx.spawn_child_workflow_detached_raw("tp_child", json!({}), ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    if input["hop"] == 0 {
        ctx.continue_as_new(json!({ "hop": 1 }))
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(json!("parent done"))
}

#[workflow]
async fn tp_child(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(json!("child done"))
}

/// Continues as a run of another type.
#[workflow]
async fn tp_cross(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.continue_as_new_as_type("tp_child", json!({}))
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!("cross done"))
}

const fn retry_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 3,
        initial_interval: Duration::ZERO,
        backoff_coefficient: 1.0,
        max_interval: Duration::ZERO,
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

/// Fails while the `attempt` activity reports a value below 2.
#[workflow(retry = retry_policy())]
async fn tp_retry(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let attempt = ctx
        .execute_activity_raw("attempt", json!(null), "default")
        .await
        .map_err(|e| e.to_string())?
        .as_i64()
        .unwrap_or_default();
    if attempt < 2 {
        return Err(format!("attempt {attempt} failed"));
    }
    Ok(json!(attempt))
}

/// Waits for `go`. It fails on the payload `"fail"`. The update `bump`
/// returns its input.
#[workflow]
async fn tp_waits(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("bump", |input: Value| async move { Ok(input) });
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    if go == json!("fail") {
        return Err("boom".to_string());
    }
    Ok(go)
}

/// Returns the verified tenant that the activity reads (issue #1998).
#[activity(start_to_close = "30s")]
async fn tp_read_tenant(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    let tenant = ctx.run_tenant().await.map_err(|e| e.to_string())?;
    Ok(json!({ "keeps": ctx.keeps_run_tenant(), "tenant": tenant }))
}

/// Runs `tp_read_tenant` and returns its result.
#[workflow]
async fn tp_tenant_reader(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.execute_activity(&tp_read_tenant_info(), json!({}))
        .await
        .map_err(|e| e.to_string())
}

/// A debounced type: a start of it can be held.
#[workflow(debounce(key = "input.k", window = "2s"))]
async fn tp_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

fn infos() -> Vec<WorkflowInfo> {
    vec![
        tp_parent_info(),
        tp_child_info(),
        tp_cross_info(),
        tp_retry_info(),
        tp_waits_info(),
        tp_tenant_reader_info(),
        tp_debounced_info(),
    ]
}

fn register(rt: &mut SqliteRuntime) {
    for info in infos() {
        rt.register_workflow(&info);
    }
    let calls = Arc::new(AtomicU32::new(0));
    rt.register_activity_raw(
        "attempt",
        ActivitySpec::new(1, move |_| {
            Ok(json!(calls.fetch_add(1, Ordering::SeqCst) + 1))
        }),
    );
    rt.register_activity(&tp_read_tenant_info());
}

fn runtime() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt
}

fn tenant_options(workflow_id: &str, tenant: Option<&str>) -> StartOptions {
    StartOptions {
        tenant: tenant.map(str::to_owned),
        ..StartOptions::new().workflow_id(workflow_id)
    }
}

/// Every run of the given types, as `(exec, workflow_name, state)`.
fn runs(rt: &SqliteRuntime, names: &[&str]) -> Vec<(ExecutionId, String, String)> {
    let mut all = Vec::new();
    for name in names {
        let page = rt
            .list_executions(&ExecutionFilter::new().workflow_name(*name))
            .unwrap();
        for row in page.executions {
            let exec = row.execution_id().expect("a stored exec id");
            let state = match row.state {
                autumn_harvest_sqlite::Stored::Value(state) => state,
                other => panic!("a stored state, got {other:?}"),
            };
            all.push((exec, (*name).to_string(), state));
        }
    }
    all
}

/// Completes each `tp_waits` run that still waits, so that its history
/// ends and replays.
async fn finish_live_runs(rt: &mut SqliteRuntime) {
    for (exec, _, state) in runs(rt, &["tp_waits"]) {
        if state == "RUNNING" {
            rt.send_signal(exec, "go", json!(1)).unwrap();
            let state = rt.run_until_blocked(exec).await.unwrap();
            assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        }
    }
}

/// The stored history of each run, with its type.
fn histories(
    rt: &SqliteRuntime,
    runs: &[(ExecutionId, String, String)],
) -> Vec<(ExecutionId, String, Vec<WorkflowEvent>)> {
    runs.iter()
        .map(|(exec, name, _)| (*exec, name.clone(), rt.load_history(*exec).unwrap()))
        .collect()
}

/// Each history replays on the core replayer with its own handler.
async fn assert_all_replay(histories: Vec<(ExecutionId, String, Vec<WorkflowEvent>)>) {
    let by_name: HashMap<&str, WorkflowInfo> = infos().into_iter().map(|i| (i.name, i)).collect();
    for (exec, name, history) in histories {
        let info = by_name[name.as_str()].clone();
        let report = WorkflowReplayer::new()
            .register(vec![info])
            .replay_from_events(history)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{name} {exec} must replay:\n{report}"
        );
    }
}

/// Starts `tp_waits` with `tenant`, and drives it until it waits.
async fn waiting(rt: &mut SqliteRuntime, workflow_id: &str, tenant: Option<&str>) -> ExecutionId {
    let exec = rt
        .start_workflow_with_options("tp_waits", json!({}), tenant_options(workflow_id, tenant))
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    exec
}

/// Fails the waiting `exec` with the payload `"fail"`.
async fn fail(rt: &mut SqliteRuntime, exec: ExecutionId) {
    rt.send_signal(exec, "go", json!("fail")).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
}

/// The stored history of `exec`, as JSON.
fn history_json(rt: &SqliteRuntime, exec: ExecutionId) -> Value {
    serde_json::to_value(rt.load_history(exec).unwrap()).unwrap()
}

fn reset_request() -> WorkflowResetRequest {
    WorkflowResetRequest {
        reset_to_event_id: Some(0),
        reset_point: None,
        reason: "tenant propagation".to_string(),
        operator_id: "test-operator".to_string(),
        signal_reapply: ResetSignalReapplyPolicy::Drop,
        allow_terminal_source: false,
    }
}

// ── Propagation ──────────────────────────────────────────────────────────────

/// Children, continue-as-new successors and retries copy the tenant. A
/// cross-type successor copies it too.
#[tokio::test]
async fn derived_runs_copy_the_tenant() {
    let mut rt = runtime();
    for (name, input) in [
        ("tp_parent", json!({ "hop": 0 })),
        ("tp_retry", json!({})),
        ("tp_cross", json!({})),
    ] {
        rt.start_workflow_with_options(name, input, StartOptions::new().tenant("acme"))
            .unwrap();
    }
    rt.run_until_idle().await.unwrap();

    let settled = runs(&rt, &["tp_parent", "tp_child", "tp_retry", "tp_cross"]);
    let count = |name: &str| settled.iter().filter(|r| r.1 == name).count();
    assert_eq!(count("tp_parent"), 2, "{settled:?}");
    assert_eq!(count("tp_child"), 5, "{settled:?}");
    assert_eq!(count("tp_retry"), 2, "{settled:?}");
    assert_eq!(count("tp_cross"), 1, "{settled:?}");
    assert!(
        settled
            .iter()
            .all(|r| !matches!(r.2.as_str(), "RUNNING" | "PAUSED")),
        "{settled:?}"
    );
    for (exec, name, _) in &settled {
        assert_eq!(
            rt.run_tenant(*exec).unwrap().as_deref(),
            Some("acme"),
            "every derived run carries the tenant: {name} {exec}"
        );
    }
    assert_all_replay(histories(&rt, &settled)).await;
}

/// A batch reset, a reset, a fork and a re-run copy the tenant. A run with
/// no tenant passes none.
#[tokio::test]
async fn reset_and_rerun_copy_the_tenant() {
    for tenant in [Some("acme"), None] {
        let mut rt = runtime();
        let source = waiting(&mut rt, "reset-source", tenant).await;
        fail(&mut rt, source).await;

        let forked = rt
            .fork(
                source,
                WorkflowForkRequest {
                    reason: "tenant propagation".to_string(),
                    operator_id: "test-operator".to_string(),
                    fork_point: Some(ResetPoint::EventId { event_id: 0 }),
                    ..WorkflowForkRequest::default()
                },
            )
            .unwrap()
            .new_exec_id;

        let batch = rt
            .batch_reset(&BatchResetRequest {
                filter: BatchFilter {
                    states: vec!["FAILED".to_string()],
                    workflow_name: Some("tp_waits".to_string()),
                    search_attrs: Vec::new(),
                },
                reset_point: ResetPoint::EventId { event_id: 0 },
                reason: "tenant propagation".to_string(),
                operator_id: "test-operator".to_string(),
                signal_reapply: ResetSignalReapplyPolicy::Drop,
                preview: false,
            })
            .unwrap();
        assert_eq!(batch.reset_count, 1, "{batch:?}");
        let batch_reset: ExecutionId = batch.items[0]
            .new_exec_id
            .as_deref()
            .expect("the reset run")
            .parse()
            .unwrap();

        let reset = rt.reset(batch_reset, reset_request()).unwrap().new_exec_id;
        let state = rt.run_until_blocked(reset).await.unwrap();
        assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
        fail(&mut rt, reset).await;
        let rerun = rt
            .rerun(reset, SqliteRerunRequest::default())
            .unwrap()
            .exec_id;

        let all = runs(&rt, &["tp_waits"]);
        assert_eq!(all.len(), 5, "{all:?}");
        for exec in [source, forked, batch_reset, reset, rerun] {
            assert_eq!(
                rt.run_tenant(exec).unwrap().as_deref(),
                tenant,
                "every derived run shares tenant {tenant:?}: {exec}"
            );
        }
        finish_live_runs(&mut rt).await;
        // A reset seals its source with `WorkflowResetTerminated`, outside
        // the body. So only the runs that no reset sealed replay here.
        let unsealed: Vec<_> = runs(&rt, &["tp_waits"])
            .into_iter()
            .filter(|(exec, _, _)| [forked, reset, rerun].contains(exec))
            .collect();
        assert_eq!(unsealed.len(), 3, "{unsealed:?}");
        assert_all_replay(histories(&rt, &unsealed)).await;
    }
}

// ── The start checks ─────────────────────────────────────────────────────────

/// An invalid tenant fails the start, so no run can hold a key that no
/// credential could match.
#[tokio::test]
async fn an_invalid_tenant_fails_the_start() {
    let mut rt = runtime();
    let long = "t".repeat(129);
    for bad in ["", "a b", long.as_str()] {
        let result = rt.start_workflow_with_options(
            "tp_waits",
            json!({}),
            StartOptions::new().workflow_id("invalid").tenant(bad),
        );
        assert!(
            matches!(result, Err(SqliteError::InvalidTenant(ref text)) if text.starts_with("invalid tenant: ")),
            "{bad:?}: {result:?}"
        );
        let signalled = rt.signal_with_start(SignalWithStart {
            workflow_name: "tp_waits",
            workflow_id: "invalid",
            input: json!({}),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            signal_name: "go",
            signal_payload: json!(1),
            idempotency_key: None,
            tenant: Some(bad),
            queue: None,
            load_shed: false,
        });
        assert!(
            matches!(signalled, Err(SqliteError::InvalidTenant(_))),
            "{bad:?}: {signalled:?}"
        );
    }
    assert_eq!(runs(&rt, &["tp_waits"]).len(), 0);
}

/// A prior run of another tenant is out of reach (issue #1977). A tenant
/// start must not attach to it, report it, or replace it. The prior run
/// keeps its state and its history. The core test seals the prior to
/// `MIGRATED`. This backend has no such state, so each live and terminal
/// state stands in for it.
#[tokio::test]
async fn a_tenant_start_refuses_a_reconciled_seal_of_another_tenant() {
    let policies = [
        WorkflowIdReusePolicy::AllowDuplicate,
        WorkflowIdReusePolicy::RejectDuplicate,
        WorkflowIdReusePolicy::AllowDuplicateFailedOnly,
        WorkflowIdReusePolicy::TerminateIfRunning,
    ];
    for prior_tenant in [Some("globex"), None] {
        for end in ["RUNNING", "COMPLETED", "FAILED"] {
            for policy in policies {
                let mut rt = runtime();
                let prior = waiting(&mut rt, "seal", prior_tenant).await;
                match end {
                    "COMPLETED" => {
                        rt.send_signal(prior, "go", json!(1)).unwrap();
                        rt.run_until_blocked(prior).await.unwrap();
                    }
                    "FAILED" => fail(&mut rt, prior).await,
                    _ => {}
                }
                let history = history_json(&rt, prior);
                let result = rt.start_workflow_with_options(
                    "tp_waits",
                    json!({}),
                    StartOptions::new()
                        .workflow_id("seal")
                        .reuse_policy(policy)
                        .tenant("acme"),
                );
                assert!(
                    matches!(result, Err(SqliteError::TenantConflict { ref workflow_id, .. }) if workflow_id == "seal"),
                    "{policy:?} over a {end} run of {prior_tenant:?}: {result:?}"
                );
                let all = runs(&rt, &["tp_waits"]);
                assert_eq!(all.len(), 1, "no run starts: {all:?}");
                assert_eq!(all[0].2, end, "the prior keeps its state");
                assert_eq!(
                    history_json(&rt, prior),
                    history,
                    "the prior keeps its history"
                );
                finish_live_runs(&mut rt).await;
                assert_all_replay(histories(&rt, &runs(&rt, &["tp_waits"]))).await;
            }
        }
    }
}

/// A signal-with-start and an update-with-start of a tenant refuse a run of
/// another tenant. The run gets no signal and no update.
#[tokio::test]
async fn a_signal_with_start_of_another_tenant_conflicts() {
    for policy in [
        WorkflowIdReusePolicy::AllowDuplicate,
        WorkflowIdReusePolicy::TerminateIfRunning,
    ] {
        let mut rt = runtime();
        let prior = waiting(&mut rt, "with-start", Some("globex")).await;
        let history = history_json(&rt, prior);
        let signalled = rt.signal_with_start(SignalWithStart {
            workflow_name: "tp_waits",
            workflow_id: "with-start",
            input: json!({}),
            reuse_policy: policy,
            signal_name: "go",
            signal_payload: json!(1),
            idempotency_key: None,
            tenant: Some("acme"),
            queue: None,
            load_shed: false,
        });
        assert!(
            matches!(signalled, Err(SqliteError::TenantConflict { .. })),
            "{policy:?}: {signalled:?}"
        );
        let updated = rt
            .update_with_start(UpdateWithStart {
                workflow_name: "tp_waits",
                workflow_id: "with-start",
                input: json!({}),
                reuse_policy: policy,
                update_name: "bump",
                update_input: json!(1),
                update_id: UpdateId::new(),
                idempotency_key: None,
                tenant: Some("acme"),
                queue: None,
                load_shed: false,
            })
            .await;
        assert!(
            matches!(updated, Err(SqliteError::TenantConflict { .. })),
            "{policy:?}: {updated:?}"
        );
        // The prior got no signal, so it still waits.
        let state = rt.run_until_blocked(prior).await.unwrap();
        assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
        assert_eq!(history_json(&rt, prior), history);
        assert_eq!(runs(&rt, &["tp_waits"]).len(), 1);

        // The owner tenant reaches its own run.
        let own = rt
            .signal_with_start(SignalWithStart {
                workflow_name: "tp_waits",
                workflow_id: "with-start",
                input: json!({}),
                reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
                signal_name: "go",
                signal_payload: json!(1),
                idempotency_key: None,
                tenant: Some("globex"),
                queue: None,
                load_shed: false,
            })
            .unwrap();
        assert_eq!(own.exec_id, prior);
        assert!(!own.started_fresh);
        let state = rt.run_until_blocked(prior).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert_all_replay(histories(&rt, &runs(&rt, &["tp_waits"]))).await;
    }
}

/// A start with no tenant is trusted code, so it attaches to a run of any
/// tenant, as on Postgres. A start of the same tenant attaches too.
#[tokio::test]
async fn an_untenanted_start_attaches_as_trusted_code() {
    let mut rt = runtime();
    let prior = waiting(&mut rt, "trusted", Some("acme")).await;
    for tenant in [None, Some("acme")] {
        let attached = rt
            .start_workflow_with_options("tp_waits", json!({}), tenant_options("trusted", tenant))
            .unwrap();
        assert_eq!(attached.exec_id, prior, "{tenant:?}");
        assert!(!attached.created, "{tenant:?}");
    }
    let rejected = rt.start_workflow_with_options(
        "tp_waits",
        json!({}),
        StartOptions::new()
            .workflow_id("trusted")
            .reuse_policy(WorkflowIdReusePolicy::RejectDuplicate),
    );
    assert!(
        matches!(rejected, Err(SqliteError::AlreadyExists { existing_exec_id, .. }) if existing_exec_id == prior),
        "{rejected:?}"
    );
    assert_eq!(rt.run_tenant(prior).unwrap().as_deref(), Some("acme"));
}

/// A held start would lose its tenant, so a tenant start of a type that can
/// hold it is refused with the Postgres text.
#[tokio::test]
async fn a_tenant_start_cannot_be_held() {
    let mut rt = runtime();
    let refused = rt.admit_start(
        "tp_debounced",
        json!({ "k": "a" }),
        StartOptions::new().tenant("acme"),
    );
    assert!(
        matches!(refused, Err(SqliteError::InvalidAdmission(ref text))
            if text == "a tenant-bound start cannot be throttled, debounced or batched"),
        "{refused:?}"
    );
    assert_eq!(rt.pending_starts().unwrap().len(), 0);
}

// ── The activity reads the tenant ────────────────────────────────────────────

/// An activity reads the verified tenant of its run, and `None` for a run
/// with no tenant (issue #1998).
#[tokio::test]
async fn an_activity_reads_the_verified_tenant() {
    let mut rt = runtime();
    let mut outputs = Vec::new();
    for tenant in [Some("acme"), None] {
        let options = StartOptions {
            tenant: tenant.map(str::to_owned),
            ..StartOptions::new()
        };
        let exec = rt
            .start_workflow_with_options("tp_tenant_reader", json!({}), options)
            .unwrap()
            .exec_id;
        match rt.run_until_blocked(exec).await.unwrap() {
            RunState::Completed(output) => outputs.push(output),
            other => panic!("the run must complete, got {other:?}"),
        }
    }
    assert_eq!(
        outputs,
        vec![
            json!({ "keeps": true, "tenant": "acme" }),
            json!({ "keeps": true, "tenant": null }),
        ]
    );
    assert_all_replay(histories(&rt, &runs(&rt, &["tp_tenant_reader"]))).await;
}

// ── An old file ──────────────────────────────────────────────────────────────

/// An old file gains the tenant column on open. An old row has no tenant.
#[tokio::test]
async fn an_old_file_gains_the_tenant_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("old.db");
    let old = ExecutionId::new();
    let raw = rusqlite::Connection::open(&db).unwrap();
    raw.execute_batch(
        "CREATE TABLE harvest_executions (exec_id TEXT PRIMARY KEY, \
         workflow_name TEXT NOT NULL, workflow_id TEXT NOT NULL DEFAULT '', \
         input_json TEXT NOT NULL, state TEXT NOT NULL, output_json TEXT, error TEXT);",
    )
    .unwrap();
    raw.execute(
        "INSERT INTO harvest_executions (exec_id, workflow_name, workflow_id, input_json, state) \
         VALUES (?1, 'tp_waits', 'old', '{}', 'COMPLETED')",
        [old.to_string()],
    )
    .unwrap();
    drop(raw);

    let mut rt = SqliteRuntime::open(&db).unwrap();
    register(&mut rt);
    assert_eq!(rt.run_tenant(old).unwrap(), None);
    let fresh = waiting(&mut rt, "fresh", Some("acme")).await;
    assert_eq!(rt.run_tenant(fresh).unwrap().as_deref(), Some("acme"));
    // A tenant start meets the old row as a run of another tenant.
    let refused = rt.start_workflow_with_options(
        "tp_waits",
        json!({}),
        StartOptions::new().workflow_id("old").tenant("acme"),
    );
    assert!(
        matches!(refused, Err(SqliteError::TenantConflict { .. })),
        "{refused:?}"
    );
    assert!(matches!(
        rt.run_tenant(ExecutionId::new()),
        Err(SqliteError::ExecutionNotFound(_))
    ));
}
