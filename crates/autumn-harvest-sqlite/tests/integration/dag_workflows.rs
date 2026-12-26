//! Issue #2934: `#[dag]` workflows run on the `SQLite` backend.
//!
//! Each test registers a DAG with `register_dag`, starts it with
//! `trigger_dag` or a schedule, and drives it to an end. Each test then
//! replays the history on the core `WorkflowReplayer`, as epic #2019 asks.
//! The Postgres suites in `crates/autumn-harvest/tests/integration/dag_*`
//! cover the same features.

// A `#[workflow]` or `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{DagInfo, WorkflowInfo};
use autumn_harvest_sqlite::{
    ExecutionFilter, ExecutionId, ExecutionOutcome, RunState, ScheduleRunFilter, SqliteError,
    SqliteRuntime, Stored,
};
use jiff::Timestamp;
use serde_json::{Value, json};

// ── Activities ──────────────────────────────────────────────────────────────

#[activity]
async fn dag_extract(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!([1, 2, 3]))
}

#[activity]
async fn dag_sum(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    let total: i64 = input
        .as_array()
        .ok_or("expected an array")?
        .iter()
        .filter_map(Value::as_i64)
        .sum();
    Ok(json!(total))
}

#[activity]
async fn dag_list(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!([1, -2, 3]))
}

/// Squares an item. A negative item fails on its only attempt.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn dag_square(_ctx: &ActivityContext, item: i64) -> Result<i64, String> {
    if item < 0 {
        return Err(format!("negative item {item}"));
    }
    Ok(item * item)
}

/// Sums the `value` of each succeeded mapped instance.
#[activity]
async fn dag_collect(_ctx: &ActivityContext, items: Vec<Value>) -> Result<i64, String> {
    Ok(items
        .iter()
        .filter(|item| item["status"] == "succeeded")
        .filter_map(|item| item["value"].as_i64())
        .sum())
}

/// Always fails on its only attempt.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn dag_boom(_ctx: &ActivityContext) -> Result<Value, String> {
    Err("boom".to_string())
}

#[activity]
async fn dag_after_all(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("after_all"))
}

#[activity]
async fn dag_after_success(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("after_success"))
}

#[activity]
async fn dag_score(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!({ "fraud_score": 0.2 }))
}

#[activity]
async fn dag_review(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("reviewed"))
}

#[activity]
async fn dag_reserve(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("reserved"))
}

#[activity]
async fn dag_release(_ctx: &ActivityContext, envelope: Value) -> Result<Value, String> {
    Ok(json!({ "released": envelope["output"] }))
}

#[activity]
async fn dag_echo(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(json!({ "echo": input }))
}

#[activity(local = true)]
async fn dag_local(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(Value::Null)
}

// ── DAGs ────────────────────────────────────────────────────────────────────

/// `extract → sum`, bound by `input_from` (issue #702).
#[dag]
fn sqlite_etl(dag: &mut DagBuilder) {
    let extract = dag.activity(dag_extract);
    let _sum = dag.activity(dag_sum).input_from(&extract);
}

/// `list → square (mapped, collect-all) → collect` (issue #485).
#[dag]
fn sqlite_mapped(dag: &mut DagBuilder) {
    let list = dag.activity(dag_list);
    let square = dag
        .map_activity(dag_square)
        .over(&list)
        .map_failure_policy(MapFailurePolicy::CollectAll);
    let _collect = dag.activity(dag_collect).upstream(&square);
}

/// A failed root. `AllSuccess` skips its downstream; `AllDone` runs it.
#[dag]
fn sqlite_trigger_rules(dag: &mut DagBuilder) {
    let boom = dag.activity(dag_boom);
    let _success = dag.activity(dag_after_success).upstream(&boom);
    let _all = dag
        .activity(dag_after_all)
        .upstream(&boom)
        .trigger_rule(TriggerRule::AllDone);
}

/// A condition that is false skips its node with a `dag_skip:` marker.
#[dag]
fn sqlite_condition(dag: &mut DagBuilder) {
    let score = dag.activity(dag_score);
    let _review = dag
        .activity(dag_review)
        .upstream(&score)
        .condition(|ups| ups[0]["fraud_score"].as_f64().is_some_and(|s| s > 0.8));
}

/// A failure after `reserve` runs its compensation (issue #780).
#[dag]
fn sqlite_compensation(dag: &mut DagBuilder) {
    let reserve = dag.activity(dag_reserve).compensate(dag_release);
    let _boom = dag.activity(dag_boom).upstream(&reserve);
}

/// A signal gate feeds its payload to the next node (issue #746).
#[dag]
fn sqlite_gate(dag: &mut DagBuilder) {
    let gate = dag.signal_gate("approve");
    let _echo = dag.activity(dag_echo).input_from(&gate);
}

/// A gate with a deadline that continues when the deadline fires first.
#[dag]
fn sqlite_gate_timeout(dag: &mut DagBuilder) {
    let gate =
        dag.signal_gate_with_timeout("late", Duration::from_secs(60), GateTimeoutAction::Continue);
    let _echo = dag.activity(dag_echo).input_from(&gate);
}

/// A DAG on a cron schedule, one run at a time.
#[dag(schedule = "0 * * * * *", jitter = "0s")]
fn sqlite_scheduled(dag: &mut DagBuilder) {
    let _extract = dag.activity(dag_extract);
}

/// A DAG with a local activity node. Postgres refuses it at build.
#[dag]
fn sqlite_local_node(dag: &mut DagBuilder) {
    let _local = dag.activity(dag_local);
}

// ── Helpers ─────────────────────────────────────────────────────────────────

/// A runtime with every test activity registered.
fn runtime() -> SqliteRuntime {
    with_activities(SqliteRuntime::open_in_memory().unwrap())
}

/// `rt` with every test activity registered.
fn with_activities(mut rt: SqliteRuntime) -> SqliteRuntime {
    for info in [
        dag_extract_info(),
        dag_sum_info(),
        dag_list_info(),
        dag_square_info(),
        dag_collect_info(),
        dag_boom_info(),
        dag_after_all_info(),
        dag_after_success_info(),
        dag_score_info(),
        dag_review_info(),
        dag_reserve_info(),
        dag_release_info(),
        dag_echo_info(),
    ] {
        rt.register_activity(&info);
    }
    rt
}

/// The shadow workflow of `dag`, for the core replayer.
fn shadow(dag: &DagInfo) -> WorkflowInfo {
    dag.as_workflow_info().unwrap()
}

/// Assert that `history`, read from a SQLite run, replays on the core.
///
/// The caller reads the history. The runtime is not `Sync`, so the future
/// must hold no borrow of it.
async fn assert_replays(dag: &DagInfo, history: Vec<WorkflowEvent>) {
    let info = shadow(dag);
    let report = WorkflowReplayer::new()
        .register_fn(info.name, info.handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "the SQLite DAG history must replay on the core:\n{report}"
    );
}

/// The outputs of every completed activity of `exec`, in order.
fn outputs(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<Value> {
    rt.load_history(exec)
        .unwrap()
        .into_iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityCompleted { output, .. } => Some(output),
            _ => None,
        })
        .collect()
}

/// The names of every marker of `exec`.
fn markers(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<String> {
    rt.load_history(exec)
        .unwrap()
        .into_iter()
        .filter_map(|event| match event {
            WorkflowEvent::MarkerRecorded { name, .. } => Some(name),
            _ => None,
        })
        .collect()
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_dag_binds_each_node_to_its_upstream_output() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_etl();
    rt.register_dag(&dag);

    let exec = rt.trigger_dag("sqlite_etl", None).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(&state, RunState::Completed(Value::Null)),
        "{state:?}"
    );
    assert_eq!(outputs(&rt, exec), [json!([1, 2, 3]), json!(6)]);
    let run = rt.describe(exec).unwrap();
    let Stored::Value(workflow_id) = &run.summary.workflow_id else {
        panic!("a run has a workflow id: {run:?}");
    };
    assert!(
        workflow_id.starts_with("sqlite_etl-"),
        "a trigger names the run `<dag>-<uuid>`, as on Postgres: {workflow_id}"
    );
    assert_replays(&dag, rt.load_history(exec).unwrap()).await;
}

#[tokio::test]
async fn a_mapped_node_collects_every_instance() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_mapped();
    rt.register_dag(&dag);

    let exec = rt.trigger_dag("sqlite_mapped", None).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    // 1 and 9 succeed, -2 fails, and `collect` still runs under CollectAll.
    let outs = outputs(&rt, exec);
    assert_eq!(outs.last(), Some(&json!(10)), "{outs:?}");
    assert_replays(&dag, rt.load_history(exec).unwrap()).await;
}

#[tokio::test]
async fn trigger_rules_skip_and_run_after_a_failure() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_trigger_rules();
    rt.register_dag(&dag);

    let exec = rt.trigger_dag("sqlite_trigger_rules", None).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();

    let RunState::Failed(reason) = state else {
        panic!("a DAG with a failed node fails, got {state:?}");
    };
    assert!(reason.contains("one or more DAG tasks failed"), "{reason}");
    assert_eq!(outputs(&rt, exec), [json!("after_all")]);
    assert_replays(&dag, rt.load_history(exec).unwrap()).await;
}

#[tokio::test]
async fn a_false_condition_skips_its_node_with_a_marker() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_condition();
    rt.register_dag(&dag);

    let exec = rt.trigger_dag("sqlite_condition", None).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(&state, RunState::Completed(Value::Null)),
        "{state:?}"
    );
    assert_eq!(outputs(&rt, exec), [json!({ "fraud_score": 0.2 })]);
    assert!(
        markers(&rt, exec)
            .iter()
            .any(|m| m.starts_with("dag_skip:")),
        "{:?}",
        markers(&rt, exec)
    );
    assert_replays(&dag, rt.load_history(exec).unwrap()).await;
}

#[tokio::test]
async fn a_failed_dag_runs_its_compensations() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_compensation();
    rt.register_dag(&dag);

    let exec = rt.trigger_dag("sqlite_compensation", None).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(
        outputs(&rt, exec),
        [json!("reserved"), json!({ "released": "reserved" })]
    );
    assert_replays(&dag, rt.load_history(exec).unwrap()).await;
}

#[tokio::test]
async fn a_signal_gate_waits_and_feeds_its_payload_downstream() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_gate();
    rt.register_dag(&dag);

    let exec = rt.trigger_dag("sqlite_gate", None).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::WaitingSignal(name) if name == "approve"),
        "{state:?}"
    );

    rt.send_signal(exec, "approve", json!({ "by": "ops" }))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(&state, RunState::Completed(Value::Null)),
        "{state:?}"
    );
    assert_eq!(outputs(&rt, exec), [json!({ "echo": { "by": "ops" } })]);
    assert_replays(&dag, rt.load_history(exec).unwrap()).await;
}

#[tokio::test]
async fn a_gate_deadline_continues_with_a_null_output() {
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime();
    follow(&mut rt, &clock);
    let dag = __autumn_dag_info_sqlite_gate_timeout();
    rt.register_dag(&dag);

    let exec = rt.trigger_dag("sqlite_gate_timeout", None).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingSignal(_) | RunState::WaitingTimer),
        "{state:?}"
    );

    clock.fetch_add(61_000, Ordering::SeqCst);
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(&state, RunState::Completed(Value::Null)),
        "{state:?}"
    );
    assert_eq!(outputs(&rt, exec), [json!({ "echo": null })]);
    assert_replays(&dag, rt.load_history(exec).unwrap()).await;
}

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;

/// Make the clock of `rt` read `clock`, in epoch milliseconds.
fn follow(rt: &mut SqliteRuntime, clock: &Arc<AtomicI64>) {
    let clock = clock.clone();
    rt.set_clock(move || Timestamp::from_millisecond(clock.load(Ordering::SeqCst)).unwrap());
}

#[tokio::test]
async fn a_scheduled_dag_fires_on_its_cron() {
    let clock = Arc::new(AtomicI64::new(T0 + 1_000));
    let mut rt = runtime();
    follow(&mut rt, &clock);
    let dag = __autumn_dag_info_sqlite_scheduled();
    rt.register_dag(&dag);
    rt.upsert_schedule(&dag.as_workflow_schedule().unwrap())
        .unwrap();

    clock.store(T0 + 60_000, Ordering::SeqCst);
    rt.run_until_idle().await.unwrap();

    let runs = rt
        .list_executions(&ExecutionFilter::default())
        .unwrap()
        .executions;
    assert_eq!(runs.len(), 1, "{runs:?}");
    let Stored::Value(exec) = &runs[0].exec_id else {
        panic!("a run has an id: {runs:?}");
    };
    let exec: ExecutionId = exec.parse().unwrap();
    assert!(
        matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Completed(_)),
        "{:?}",
        rt.outcome(exec)
    );
    assert_eq!(outputs(&rt, exec), [json!([1, 2, 3])]);
}

#[tokio::test]
async fn a_trigger_respects_a_paused_dag_schedule() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_scheduled();
    rt.register_dag(&dag);
    rt.upsert_schedule(&dag.as_workflow_schedule().unwrap())
        .unwrap();
    rt.pause_schedule("sqlite_scheduled").unwrap();

    let error = rt.trigger_dag("sqlite_scheduled", None).unwrap_err();

    assert!(
        matches!(&error, SqliteError::DagTriggerRejected { reason, .. } if reason.contains("paused")),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_trigger_respects_max_active_runs() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_gate();
    rt.register_dag(&dag);
    let mut schedule = dag.as_workflow_schedule().unwrap_or_else(|| {
        autumn_harvest::policy::WorkflowSchedule::new(
            "sqlite_gate",
            autumn_harvest::policy::Schedule::Cron("0 0 * * * *".into()),
        )
    });
    schedule.dag_name = Some("sqlite_gate".to_string());
    schedule.max_active_runs = 1;
    rt.upsert_schedule(&schedule).unwrap();

    let first = rt.trigger_dag("sqlite_gate", None).unwrap();
    rt.run_until_blocked(first).await.unwrap();
    let error = rt.trigger_dag("sqlite_gate", None).unwrap_err();

    assert!(
        matches!(&error, SqliteError::DagTriggerRejected { reason, .. } if reason.contains("max_active_runs")),
        "{error:?}"
    );
}

/// A trigger records the `manual_trigger` origin on its run, as the Postgres
/// `trigger_unified_dag` does. The origin filter of the run history then
/// finds the run.
#[tokio::test]
async fn a_trigger_records_the_manual_trigger_origin() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_etl();
    rt.register_dag(&dag);

    let exec = rt.trigger_dag("sqlite_etl", None).unwrap();

    let runs = rt
        .schedule_runs(
            "sqlite_etl",
            &ScheduleRunFilter::new(10).origins(["manual_trigger"]),
        )
        .unwrap();
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].execution_id, exec);
    assert_eq!(runs[0].origin.as_deref(), Some("manual_trigger"));
    assert_eq!(runs[0].nominal_fire_time, None, "a trigger has no slot");
}

/// An on-demand DAG has no schedule attribute, but its `max_active_runs`
/// still binds a trigger. Postgres writes a schedule row for it at the first
/// trigger (`ensure_dag_schedule`), and so does this backend.
#[tokio::test]
async fn an_unscheduled_dag_still_enforces_max_active_runs() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_gate();
    assert!(dag.as_workflow_schedule().is_none());
    assert_eq!(dag.max_active_runs, 1);
    rt.register_dag(&dag);

    let first = rt.trigger_dag("sqlite_gate", None).unwrap();
    rt.run_until_blocked(first).await.unwrap();
    let error = rt.trigger_dag("sqlite_gate", None).unwrap_err();

    assert!(
        matches!(&error, SqliteError::DagTriggerRejected { reason, .. } if reason.contains("max_active_runs")),
        "{error:?}"
    );
    let rows = rt.list_schedules().unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].next_run_at, None, "the row never fires on its own");
}

/// A run that `start_workflow` starts counts against the run limit of a
/// trigger, as on Postgres (issue #2951).
#[tokio::test]
async fn a_directly_started_run_counts_toward_max_active_runs() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_gate();
    assert_eq!(dag.max_active_runs, 1);
    rt.register_dag(&dag);

    let direct = rt.start_workflow("sqlite_gate", Value::Null).unwrap();
    rt.run_until_blocked(direct).await.unwrap();
    let error = rt.trigger_dag("sqlite_gate", None).unwrap_err();

    assert!(
        matches!(&error, SqliteError::DagTriggerRejected { reason, .. } if reason.contains("(1/1)")),
        "{error:?}"
    );

    // Once the direct run ends, a trigger starts a run.
    rt.send_signal(direct, "approve", json!({ "by": "ops" }))
        .unwrap();
    rt.run_until_blocked(direct).await.unwrap();
    assert!(
        matches!(rt.outcome(direct).unwrap(), ExecutionOutcome::Completed(_)),
        "{:?}",
        rt.outcome(direct)
    );
    rt.trigger_dag("sqlite_gate", None).unwrap();
}

/// `AllowAll` skips the run limit of a trigger, as on Postgres (issue
/// #1985). An on-demand DAG keeps that policy in its manual row.
#[tokio::test]
async fn an_unscheduled_allow_all_dag_ignores_its_run_limit() {
    let mut rt = runtime();
    let mut dag = __autumn_dag_info_sqlite_gate();
    dag.overlap_policy = OverlapPolicy::AllowAll;
    rt.register_dag(&dag);

    let first = rt.trigger_dag("sqlite_gate", None).unwrap();
    rt.run_until_blocked(first).await.unwrap();
    let second = rt.trigger_dag("sqlite_gate", None).unwrap();

    assert_ne!(first, second);
}

/// The manual row of an on-demand DAG follows the code. A new limit binds
/// the next trigger after a restart, and a pause survives the refresh.
#[tokio::test]
async fn an_unscheduled_dag_row_follows_a_new_run_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dag.db");
    let dag = __autumn_dag_info_sqlite_gate();
    {
        let mut rt = with_activities(SqliteRuntime::open(&path).unwrap());
        rt.register_dag(&dag);
        let first = rt.trigger_dag("sqlite_gate", None).unwrap();
        rt.run_until_blocked(first).await.unwrap();
    }
    let mut wider = dag.clone();
    wider.max_active_runs = 2;
    let mut rt = with_activities(SqliteRuntime::open(&path).unwrap());
    rt.register_dag(&wider);

    let second = rt.trigger_dag("sqlite_gate", None).unwrap();
    rt.run_until_blocked(second).await.unwrap();
    let error = rt.trigger_dag("sqlite_gate", None).unwrap_err();

    assert!(
        matches!(&error, SqliteError::DagTriggerRejected { reason, .. } if reason.contains("(2/2)")),
        "{error:?}"
    );
    rt.pause_schedule("sqlite_gate").unwrap();
    let error = rt.trigger_dag("sqlite_gate", None).unwrap_err();
    assert!(
        matches!(&error, SqliteError::DagTriggerRejected { reason, .. } if reason.contains("paused")),
        "{error:?}"
    );
}

/// A trigger never installs the cadence of a scheduled DAG. Only an
/// explicit upsert does, so a tenant file gets no recurring runs.
#[tokio::test]
async fn a_trigger_does_not_install_a_dag_cadence() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_scheduled();
    rt.register_dag(&dag);

    let exec = rt.trigger_dag("sqlite_scheduled", None).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let rows = rt.list_schedules().unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].next_run_at, None, "the row never fires on its own");
}

#[tokio::test]
async fn a_trigger_passes_its_conf_to_the_nodes() {
    let mut rt = runtime();
    let dag = __autumn_dag_info_sqlite_gate();
    rt.register_dag(&dag);

    let exec = rt
        .trigger_dag("sqlite_gate", Some(json!({ "region": "eu" })))
        .unwrap();

    let history = rt.load_history(exec).unwrap();
    let Some(WorkflowEvent::WorkflowStarted { input, .. }) = history.first() else {
        panic!("a run starts with WorkflowStarted: {history:?}");
    };
    assert_eq!(input, &json!({ "region": "eu" }));
}

#[test]
fn an_unknown_dag_is_refused_by_name() {
    let mut rt = runtime();

    let error = rt.trigger_dag("nope", None).unwrap_err();

    assert!(
        matches!(&error, SqliteError::UnknownDag(name) if name == "nope"),
        "{error:?}"
    );
}

#[test]
fn a_dag_schedule_for_an_unregistered_dag_is_refused() {
    let mut rt = runtime();
    rt.register_workflow(&shadow(&__autumn_dag_info_sqlite_scheduled()));
    let schedule = __autumn_dag_info_sqlite_scheduled()
        .as_workflow_schedule()
        .unwrap();

    let error = rt.upsert_schedule(&schedule).unwrap_err();

    assert!(
        matches!(&error, SqliteError::UnknownDag(name) if name == "sqlite_scheduled"),
        "{error:?}"
    );
}

#[test]
#[should_panic(expected = "local activity")]
fn a_dag_with_a_local_activity_node_is_refused_at_registration() {
    let mut rt = runtime();
    rt.register_activity(&dag_local_info());

    rt.register_dag(&__autumn_dag_info_sqlite_local_node());
}

#[test]
fn registered_dags_list_in_name_order() {
    let mut rt = runtime();
    rt.register_dag(&__autumn_dag_info_sqlite_gate());
    rt.register_dag(&__autumn_dag_info_sqlite_etl());

    let names: Vec<String> = rt.dags().map(|dag| dag.name.to_string()).collect();

    assert_eq!(names, ["sqlite_etl", "sqlite_gate"]);
}

#[test]
#[should_panic(expected = "local activity")]
fn a_local_activity_that_a_registered_dag_names_is_refused() {
    let mut rt = runtime();
    rt.register_dag(&__autumn_dag_info_sqlite_local_node());

    rt.register_activity(&dag_local_info());
}
