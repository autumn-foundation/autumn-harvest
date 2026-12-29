//! Operator admission gates. Mirrors `admission_gate_tests.rs` and
//! `admission_gate_authoritative_tests.rs` of the core crate.
//!
//! A gate lives in the Harvest file. Each start producer reads the active
//! gates in its start transaction. A start that creates a run faces the
//! gate. A start that attaches to a live run does not, as on Postgres.

#![allow(clippy::used_underscore_binding)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::admission_gate::{
    AdmissionGate, GateScope, MAX_ACTIVE_GATES, sentinel_gate_id,
};
use autumn_harvest::batch_start::{BatchStartItem, BatchStartItemStatus};
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::schedule_patch::ScheduleOverridePatch;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::{UpdateId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    Admission, BackfillRequest, BatchStartReport, BatchStartRequest, DecisionFilter,
    ExecutionFilter, ExecutionId, ExecutionSummary, FileGateStore, FleetGateStore, PendingKind,
    SignalWithStart, SqliteError, SqliteRerunRequest, SqliteRuntime, StartOptions,
    UNREAD_GATE_REASON, UpdateWithStart,
};
use jiff::Timestamp;
use serde_json::{Value, json};

use super::{T0, assert_replays, runtime};

#[workflow]
async fn gated_plain(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow]
async fn gated_other(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(owner = "team-a")]
async fn gated_owned(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Waits for `go`, so it stays live. `add` admits one update.
#[workflow]
async fn gated_waiting(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

#[workflow(throttle(rate = "1/s", burst = 1, key = "input.k"))]
async fn gated_paced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(debounce(key = "input.k", window = "1s"))]
async fn gated_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(batch(key = "input.k", max_size = 5, max_wait = "1s"))]
async fn gated_batched(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[activity]
async fn gated_dag_step(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!(1))
}

#[dag]
fn gated_dag(dag: &mut DagBuilder) {
    let _step = dag.activity(gated_dag_step);
}

#[dag(default_queue = "etl")]
fn gated_etl_dag(dag: &mut DagBuilder) {
    let _step = dag.activity(gated_dag_step);
}

fn infos() -> Vec<WorkflowInfo> {
    vec![
        gated_plain_info(),
        gated_other_info(),
        gated_owned_info(),
        gated_waiting_info(),
        gated_paced_info(),
        gated_debounced_info(),
        gated_batched_info(),
    ]
}

fn gate(rt: &mut SqliteRuntime, scope: &GateScope, reason: &str) -> AdmissionGate {
    rt.create_admission_gate(scope, reason, None, "ops", None)
        .unwrap()
}

fn by_name(name: &str) -> GateScope {
    GateScope::WorkflowName(name.to_string())
}

/// Assert that `result` is the block of `gate`.
#[track_caller]
fn assert_blocked<T: std::fmt::Debug>(result: Result<T, SqliteError>, gate: &AdmissionGate) {
    match result {
        Err(SqliteError::AdmissionBlocked { gate_id, reason }) => {
            assert_eq!(gate_id, gate.id.0);
            assert_eq!(reason, gate.reason);
        }
        other => panic!("expected the block of gate {}, got {other:?}", gate.id),
    }
}

fn run_count(rt: &SqliteRuntime, name: &str) -> usize {
    rt.list_executions(&ExecutionFilter {
        workflow_name: Some(name.to_string()),
        ..ExecutionFilter::default()
    })
    .unwrap()
    .executions
    .len()
}

fn exec_of(run: &ExecutionSummary) -> ExecutionId {
    run.exec_id.value().expect("a stored id").parse().unwrap()
}

fn throttle_rows(rt: &SqliteRuntime) -> usize {
    rt.pending_starts()
        .unwrap()
        .iter()
        .filter(|row| row.kind == PendingKind::Throttle)
        .count()
}

fn keyed(id: &str) -> StartOptions {
    StartOptions::new().workflow_id(id)
}

// ── The gate rows ────────────────────────────────────────────────────────────

/// Mirrors the create, list and lift path of `api/gates.rs`.
#[tokio::test]
async fn a_gate_is_created_listed_and_lifted_once() {
    let (mut rt, _clock) = runtime(&infos());
    let expires = Timestamp::now() + Duration::from_secs(3600);
    let created = rt
        .create_admission_gate(
            &GateScope::Queue("default".to_string()),
            "incident-42",
            Some("drain the queue"),
            "ops",
            Some(expires),
        )
        .unwrap();
    assert_eq!(created.scope, GateScope::Queue("default".to_string()));
    assert_eq!(created.reason, "incident-42");
    assert_eq!(created.message.as_deref(), Some("drain the queue"));
    assert_eq!(created.created_by, "ops");
    assert_eq!(
        created.expires_at.map(Timestamp::as_microsecond),
        Some(expires.as_microsecond())
    );

    let listed = rt.admission_gates().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, created.id);
    assert_eq!(listed[0].created_at, created.created_at);

    assert!(rt.lift_admission_gate(created.id.0, "ops").unwrap());
    assert!(
        !rt.lift_admission_gate(created.id.0, "ops").unwrap(),
        "a second lift finds no active gate, as on Postgres"
    );
    assert!(!rt.lift_admission_gate(uuid::Uuid::new_v4(), "ops").unwrap());
    assert_eq!(rt.admission_gates().unwrap().len(), 0);
}

/// Mirrors `admission_gate_tests.rs`: an empty reason and the cap.
#[tokio::test]
async fn an_empty_reason_and_a_full_cap_refuse_a_gate() {
    let (mut rt, _clock) = runtime(&infos());
    let empty = rt.create_admission_gate(&GateScope::Fleet, "  ", None, "ops", None);
    assert!(
        matches!(&empty, Err(SqliteError::InvalidGate(message)) if message == "admission gate reason must not be empty"),
        "{empty:?}"
    );
    for n in 0..MAX_ACTIVE_GATES {
        gate(&mut rt, &by_name(&format!("wf-{n}")), "cap");
    }
    let over = rt.create_admission_gate(&GateScope::Fleet, "one more", None, "ops", None);
    assert!(
        matches!(over, Err(SqliteError::GateLimitReached { limit }) if limit == MAX_ACTIVE_GATES)
    );
    // A lifted gate frees its slot.
    let first = rt.admission_gates().unwrap()[0].id.0;
    rt.lift_admission_gate(first, "ops").unwrap();
    gate(&mut rt, &GateScope::Fleet, "now it fits");
}

/// The gates persist in the file and bind after a reopen.
#[tokio::test]
async fn a_gate_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gates.db");
    let gate_row = {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&gated_plain_info());
        gate(&mut rt, &GateScope::Fleet, "persisted")
    };
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.register_workflow(&gated_plain_info());
    assert_eq!(rt.admission_gates().unwrap()[0].id, gate_row.id);
    assert_blocked(rt.start_workflow("gated_plain", json!(1)), &gate_row);
}

// ── The start route ──────────────────────────────────────────────────────────

/// Mirrors `scoped_gate_blocks_matching_start_and_passes_non_matching`.
#[tokio::test]
async fn a_scoped_gate_blocks_a_matching_start_and_passes_another() {
    let (mut rt, _clock) = runtime(&infos());
    gate(&mut rt, &by_name("gated_other"), "scoped-incident");
    let exec = rt.start_workflow("gated_plain", json!(1)).unwrap();
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, exec, &infos()).await;

    let matching = gate(&mut rt, &by_name("gated_plain"), "scoped-incident-match");
    assert_blocked(
        rt.admit_start("gated_plain", json!(2), StartOptions::new()),
        &matching,
    );
    assert_eq!(run_count(&rt, "gated_plain"), 1, "a block writes no run");
}

/// Each scope matches with the queue `default`, the shard 0 and the owner
/// of the type.
#[tokio::test]
async fn each_scope_matches_the_backend_queue_shard_and_owner() {
    let (mut rt, _clock) = runtime(&infos());
    for (scope, blocks) in [
        (GateScope::Queue("fast".to_string()), false),
        (GateScope::ShardId(1), false),
        (GateScope::Owner("team-b".to_string()), false),
        (GateScope::Owner("team-a".to_string()), true),
        (GateScope::Queue("default".to_string()), true),
        (GateScope::ShardId(0), true),
        (GateScope::Fleet, true),
    ] {
        let row = gate(&mut rt, &scope, "scope");
        let owned = rt.start_workflow("gated_owned", json!(1));
        if blocks {
            assert_blocked(owned, &row);
        } else {
            owned.unwrap_or_else(|e| panic!("{scope} must not block: {e}"));
        }
        rt.lift_admission_gate(row.id.0, "ops").unwrap();
    }
    let owner = gate(&mut rt, &GateScope::Owner("team-a".to_string()), "owner");
    rt.start_workflow("gated_plain", json!(1))
        .expect("an owner gate passes a type with no owner");
    rt.lift_admission_gate(owner.id.0, "ops").unwrap();
}

/// Mirrors `admission_gate_tests.rs`: an expired gate never matches. A
/// lifted gate does not either.
#[tokio::test]
async fn an_expired_or_lifted_gate_does_not_block() {
    let (mut rt, _clock) = runtime(&infos());
    let past = Timestamp::now() - Duration::from_secs(60);
    rt.create_admission_gate(&GateScope::Fleet, "expired", None, "ops", Some(past))
        .unwrap();
    rt.start_workflow("gated_plain", json!(1))
        .expect("an expired gate passes a start");
    let listed = rt.admission_gates().unwrap();
    assert_eq!(listed.len(), 1, "the list keeps an expired gate");

    let to_lift = gate(&mut rt, &GateScope::Fleet, "lifted");
    rt.lift_admission_gate(to_lift.id.0, "ops").unwrap();
    rt.start_workflow("gated_plain", json!(2))
        .expect("a lifted gate passes a start");
}

/// Mirrors `gate_checked_start_attaches_to_live_run`: an attach admits no
/// run, so it skips the gate. A fresh key is blocked.
#[tokio::test]
async fn gate_checked_start_attaches_to_a_live_run_and_skips_the_gate() {
    let (mut rt, _clock) = runtime(&infos());
    let live = match rt
        .admit_start("gated_waiting", json!(1), keyed("w-1"))
        .unwrap()
    {
        Admission::Started(outcome) => outcome.exec_id,
        other => panic!("{other:?}"),
    };
    rt.run_until_idle().await.unwrap();
    let fleet = gate(&mut rt, &GateScope::Fleet, "incident");

    match rt
        .admit_start("gated_waiting", json!(2), keyed("w-1"))
        .unwrap()
    {
        Admission::Started(outcome) => {
            assert_eq!(outcome.exec_id, live);
            assert!(!outcome.created);
        }
        other => panic!("{other:?}"),
    }
    assert_blocked(
        rt.admit_start("gated_waiting", json!(3), keyed("w-2")),
        &fleet,
    );
    let replace = keyed("w-1").reuse_policy(WorkflowIdReusePolicy::TerminateIfRunning);
    assert_blocked(rt.admit_start("gated_waiting", json!(4), replace), &fleet);
    assert_eq!(run_count(&rt, "gated_waiting"), 1);

    rt.send_signal(live, "go", json!(true)).unwrap();
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, live, &infos()).await;
}

/// A debounce and an event batch face the gate at admission, as the
/// Postgres start route does.
#[tokio::test]
async fn a_debounce_and_a_batch_admission_face_the_gate() {
    let (mut rt, _clock) = runtime(&infos());
    let fleet = gate(&mut rt, &GateScope::Fleet, "incident");
    assert_blocked(
        rt.admit_start("gated_debounced", json!({"k": "a"}), StartOptions::new()),
        &fleet,
    );
    assert_blocked(
        rt.admit_start("gated_batched", json!({"k": "a"}), StartOptions::new()),
        &fleet,
    );
    assert!(
        rt.pending_starts().unwrap().is_empty(),
        "a block holds nothing"
    );
}

/// Mirrors `throttle_scanner_re_defers_under_a_closed_gate`. A held start
/// stays held while a gate matches, then fires once the gate lifts.
#[tokio::test]
async fn throttle_scanner_re_defers_under_a_closed_gate_and_fires_when_open() {
    let (mut rt, clock) = runtime(&infos());
    let first = rt
        .admit_start("gated_paced", json!({"k": "a"}), keyed("t-1"))
        .unwrap();
    assert!(matches!(first, Admission::Started(_)), "{first:?}");
    let held = rt
        .admit_start("gated_paced", json!({"k": "a"}), keyed("t-2"))
        .unwrap();
    assert!(matches!(held, Admission::Throttled(_)), "{held:?}");

    let closed = gate(&mut rt, &by_name("gated_paced"), "halt beats pace");
    // A fresh admission is blocked. A retry of the held start finds its row.
    assert_blocked(
        rt.admit_start("gated_paced", json!({"k": "a"}), keyed("t-3")),
        &closed,
    );
    let retry = rt
        .admit_start("gated_paced", json!({"k": "a"}), keyed("t-2"))
        .unwrap();
    assert!(matches!(retry, Admission::Throttled(_)), "{retry:?}");

    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(throttle_rows(&rt), 1, "the closed gate re-defers the row");
    assert_eq!(run_count(&rt, "gated_paced"), 1);

    rt.lift_admission_gate(closed.id.0, "ops").unwrap();
    clock.set(10_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(throttle_rows(&rt), 0, "the open gate fires the row");
    assert_eq!(run_count(&rt, "gated_paced"), 2);
    let page = rt
        .list_executions(&ExecutionFilter {
            workflow_name: Some("gated_paced".to_string()),
            ..ExecutionFilter::default()
        })
        .unwrap();
    let fired = page
        .executions
        .iter()
        .find(|run| run.workflow_id.value().map(String::as_str) == Some("t-2"))
        .expect("the held start fired");
    assert_replays(&rt, exec_of(fired), &infos()).await;
}

// ── Signal-with-start and update-with-start ──────────────────────────────────

fn signal_with_start(workflow_id: &str) -> SignalWithStart<'_> {
    SignalWithStart {
        workflow_name: "gated_waiting",
        workflow_id,
        input: json!(1),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        signal_name: "go",
        signal_payload: json!(true),
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: false,
    }
}

fn update_with_start(workflow_id: &str) -> UpdateWithStart<'_> {
    UpdateWithStart {
        workflow_name: "gated_waiting",
        workflow_id,
        input: json!(1),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        update_name: "add",
        update_input: json!(2),
        update_id: UpdateId::new(),
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: false,
    }
}

/// Mirrors `gate_blocks_fresh_signal_with_start_create`. The Postgres route
/// checks the gate before its attach decision, so a live key is blocked too.
#[tokio::test]
async fn gate_blocks_fresh_signal_with_start_create() {
    let (mut rt, _clock) = runtime(&infos());
    let live = rt
        .start_workflow_with_reuse_policy(
            "gated_waiting",
            "s-live",
            json!(1),
            WorkflowIdReusePolicy::AllowDuplicate,
        )
        .unwrap()
        .exec_id;
    rt.run_until_idle().await.unwrap();
    let row = gate(&mut rt, &by_name("gated_waiting"), "incident");
    assert_blocked(rt.signal_with_start(signal_with_start("s-new")), &row);
    assert_blocked(rt.signal_with_start(signal_with_start("s-live")), &row);
    assert_eq!(run_count(&rt, "gated_waiting"), 1);

    rt.lift_admission_gate(row.id.0, "ops").unwrap();
    let opened = rt.signal_with_start(signal_with_start("s-new")).unwrap();
    assert!(opened.started_fresh);
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, opened.exec_id, &infos()).await;
    rt.send_signal(live, "go", json!(true)).unwrap();
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, live, &infos()).await;
}

/// Mirrors `gate_blocks_fresh_update_with_start_create`.
#[tokio::test]
async fn gate_blocks_fresh_update_with_start_create() {
    let (mut rt, _clock) = runtime(&infos());
    let row = gate(&mut rt, &by_name("gated_waiting"), "incident");
    assert_blocked(rt.update_with_start(update_with_start("u-1")).await, &row);
    assert_eq!(run_count(&rt, "gated_waiting"), 0);

    rt.lift_admission_gate(row.id.0, "ops").unwrap();
    let opened = rt
        .update_with_start(update_with_start("u-1"))
        .await
        .unwrap();
    rt.send_signal(opened.exec_id, "go", json!(true)).unwrap();
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, opened.exec_id, &infos()).await;
}

// ── The other producers ──────────────────────────────────────────────────────

/// Mirrors `scheduled_start_blocked_by_gate_records_admission_blocked`. The
/// slot is skipped with an `admission_blocked` decision. The next slot
/// fires once the gate lifts.
#[tokio::test]
async fn scheduled_start_blocked_by_gate_records_admission_blocked() {
    let (mut rt, clock) = runtime(&infos());
    let schedule =
        WorkflowSchedule::new("gated_plain", Schedule::Interval(Duration::from_secs(60)))
            .with_input(json!(7));
    rt.upsert_schedule(&schedule).unwrap();
    let row = gate(&mut rt, &by_name("gated_plain"), "freeze");

    clock.set(60_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(run_count(&rt, "gated_plain"), 0);
    let decisions = rt
        .list_schedule_decisions(&DecisionFilter::new().schedule_name("gated_plain"))
        .unwrap();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(decisions[0].decision, "skipped");
    assert_eq!(decisions[0].reason_code, "admission_blocked");
    assert_eq!(
        decisions[0].detail,
        Some(json!({ "gate_id": row.id.0.to_string(), "reason": "freeze" }))
    );

    rt.lift_admission_gate(row.id.0, "ops").unwrap();
    clock.set(120_000);
    rt.run_until_idle().await.unwrap();
    let page = rt
        .list_executions(&ExecutionFilter {
            workflow_name: Some("gated_plain".to_string()),
            ..ExecutionFilter::default()
        })
        .unwrap();
    assert_eq!(page.executions.len(), 1, "the next slot fires");
    assert_replays(&rt, exec_of(&page.executions[0]), &infos()).await;
}

/// A manual trigger and each backfill slot face the gate, as the Postgres
/// routes do.
#[tokio::test]
async fn a_gate_blocks_the_manual_trigger_and_each_backfill_slot() {
    let (mut rt, _clock) = runtime(&infos());
    let schedule =
        WorkflowSchedule::new("gated_plain", Schedule::Interval(Duration::from_secs(60)))
            .with_input(json!(7));
    rt.upsert_schedule(&schedule).unwrap();
    let row = gate(&mut rt, &GateScope::Fleet, "freeze");

    assert_blocked(rt.trigger_schedule("gated_plain", false, None), &row);

    let at = |m: i64| Timestamp::from_millisecond(T0 + m * 60_000).unwrap();
    let slots = vec![(at(1), at(1)), (at(2), at(2))];
    let report = rt
        .backfill_schedule(
            "gated_plain",
            &BackfillRequest::new(at(1), at(2), slots).by("ops", "api"),
        )
        .unwrap();
    assert_eq!(report.status, "partial");
    assert_eq!((report.dispatched, report.failed), (0, 2));
    let blocked = format!("admission blocked by gate {}: freeze", row.id);
    assert_eq!(report.failures, vec![blocked.clone(), blocked]);
    assert_eq!(run_count(&rt, "gated_plain"), 0);
    let summary = rt.list_schedules().unwrap();
    assert_eq!(summary[0].runs_started, 0, "a block spends no run budget");
}

/// The DAG trigger and a batch start item face the gate.
#[tokio::test]
async fn a_dag_trigger_and_a_batch_start_item_face_the_gate() {
    let (mut rt, _clock) = runtime(&infos());
    rt.register_activity(&gated_dag_step_info());
    rt.register_dag(&__autumn_dag_info_gated_dag());
    let dag_gate = gate(&mut rt, &by_name("gated_dag"), "dag freeze");
    assert_blocked(rt.trigger_dag("gated_dag", None), &dag_gate);
    rt.lift_admission_gate(dag_gate.id.0, "ops").unwrap();

    let attached = rt.start_workflow_with_reuse_policy(
        "gated_waiting",
        "b-live",
        json!(1),
        WorkflowIdReusePolicy::AllowDuplicate,
    );
    let live = attached.unwrap().exec_id;
    let row = gate(&mut rt, &GateScope::Fleet, "batch freeze");
    let item = |id: &str| BatchStartItem {
        workflow_name: "gated_waiting".to_string(),
        workflow_id: Some(id.to_string()),
        input: Some(json!(1)),
        search_attributes: None,
        idempotency_key: None,
        context_headers: None,
        priority: None,
        fairness_key: None,
    };
    let report = rt
        .batch_start(&BatchStartRequest {
            items: vec![item("b-new"), item("b-live")],
            atomic: false,
        })
        .unwrap();
    let BatchStartReport::Results(results) = report else {
        panic!("{report:?}");
    };
    assert_eq!(results[0].status, BatchStartItemStatus::Rejected);
    assert_eq!(
        results[0].error.as_deref(),
        Some(format!("admission blocked by gate {}: batch freeze", row.id).as_str())
    );
    assert_eq!(
        results[1].execution_id.as_deref(),
        Some(live.to_string().as_str()),
        "an item that attaches skips the gate"
    );
    assert_eq!(run_count(&rt, "gated_waiting"), 1);
}

/// A rerun and a fork admit a fresh run, so they face the gate, as on
/// Postgres.
#[tokio::test]
async fn a_rerun_and_a_fork_face_the_gate() {
    let (mut rt, _clock) = runtime(&infos());
    let source = rt.start_workflow("gated_plain", json!(1)).unwrap();
    rt.run_until_idle().await.unwrap();
    let row = gate(&mut rt, &by_name("gated_plain"), "freeze");
    assert_blocked(rt.rerun(source, SqliteRerunRequest::default()), &row);
    assert_blocked(rt.fork(source, WorkflowForkRequest::default()), &row);
    assert_eq!(run_count(&rt, "gated_plain"), 1);
    rt.lift_admission_gate(row.id.0, "ops").unwrap();
    let rerun = rt.rerun(source, SqliteRerunRequest::default()).unwrap();
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, rerun.exec_id, &infos()).await;
}

// ── The block counter ───────────────────────────────────────────────────────

/// Records each `harvest.admission.blocked` count as its scope kind and
/// its reason label.
#[derive(Default)]
struct BlockSpy(Mutex<Vec<(String, String)>>);

impl BlockSpy {
    fn blocked(&self) -> Vec<(String, String)> {
        self.0.lock().unwrap().clone()
    }
}

impl MetricsRecorder for BlockSpy {
    fn record_admission_blocked(&self, scope_kind: &str, reason_hash: &str) {
        self.0
            .lock()
            .unwrap()
            .push((scope_kind.to_string(), reason_hash.to_string()));
    }
}

/// A runtime that records its block counts on the returned spy.
fn spied() -> (SqliteRuntime, super::Clock, Arc<BlockSpy>) {
    let (mut rt, clock) = runtime(&infos());
    let spy = Arc::new(BlockSpy::default());
    rt.set_metrics(Arc::clone(&spy) as Arc<dyn MetricsRecorder>);
    (rt, clock, spy)
}

/// Mirrors `fleet_gate_leaves_zero_uncounted_admissions`. Each gated
/// producer that a fleet gate refuses counts one block, with the scope
/// kind and the reason.
#[tokio::test]
async fn fleet_gate_leaves_zero_uncounted_admissions() {
    let (mut rt, _clock, spy) = spied();
    rt.register_activity(&gated_dag_step_info());
    rt.register_dag(&__autumn_dag_info_gated_dag());
    let schedule =
        WorkflowSchedule::new("gated_plain", Schedule::Interval(Duration::from_secs(3600)))
            .with_input(json!(7));
    rt.upsert_schedule(&schedule).unwrap();
    let source = rt.start_workflow("gated_plain", json!(1)).unwrap();
    rt.run_until_idle().await.unwrap();
    let row = gate(&mut rt, &GateScope::Fleet, "freeze");

    assert_blocked(rt.start_workflow("gated_plain", json!(2)), &row);
    assert_blocked(
        rt.admit_start("gated_plain", json!(3), StartOptions::new()),
        &row,
    );
    assert_blocked(
        rt.admit_start("gated_debounced", json!({"k": "a"}), StartOptions::new()),
        &row,
    );
    assert_blocked(rt.signal_with_start(signal_with_start("s-1")), &row);
    assert_blocked(rt.update_with_start(update_with_start("u-1")).await, &row);
    assert_blocked(rt.fork(source, WorkflowForkRequest::default()), &row);
    assert_blocked(rt.rerun(source, SqliteRerunRequest::default()), &row);
    assert_blocked(rt.trigger_schedule("gated_plain", false, None), &row);
    assert_blocked(rt.trigger_dag("gated_dag", None), &row);
    let at = Timestamp::from_millisecond(T0 + 60_000).unwrap();
    let report = rt
        .backfill_schedule(
            "gated_plain",
            &BackfillRequest::new(at, at, vec![(at, at)]).by("ops", "api"),
        )
        .unwrap();
    assert_eq!(report.failed, 1, "{report:?}");

    let blocked = spy.blocked();
    assert_eq!(
        blocked.len(),
        10,
        "one count per refused producer: {blocked:?}"
    );
    assert!(
        blocked
            .iter()
            .all(|(kind, reason)| kind == "fleet" && reason == "freeze"),
        "{blocked:?}"
    );
}

/// A schedule tick that a gate skips counts one block beside its skip, as
/// the Postgres scheduler does. The label keeps the first 64 characters of
/// the reason.
#[tokio::test]
async fn scheduled_start_blocked_by_gate_counts_admission_blocked() {
    let (mut rt, clock, spy) = spied();
    let schedule =
        WorkflowSchedule::new("gated_plain", Schedule::Interval(Duration::from_secs(60)))
            .with_input(json!(7));
    rt.upsert_schedule(&schedule).unwrap();
    let reason = "r".repeat(70);
    gate(&mut rt, &by_name("gated_plain"), &reason);

    clock.set(60_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(run_count(&rt, "gated_plain"), 0);
    assert_eq!(
        spy.blocked(),
        vec![("workflow_name".to_string(), "r".repeat(64))]
    );
}

/// A throttle fire that a gate holds counts one block per held pass, as
/// the Postgres throttle scanner does.
#[tokio::test]
async fn a_held_throttle_fire_counts_admission_blocked() {
    let (mut rt, clock, spy) = spied();
    rt.admit_start("gated_paced", json!({"k": "a"}), keyed("t-1"))
        .unwrap();
    let held = rt
        .admit_start("gated_paced", json!({"k": "a"}), keyed("t-2"))
        .unwrap();
    assert!(matches!(held, Admission::Throttled(_)), "{held:?}");
    gate(&mut rt, &by_name("gated_paced"), "halt");

    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(throttle_rows(&rt), 1, "the gate holds the row");
    assert_eq!(
        spy.blocked(),
        vec![("workflow_name".to_string(), "halt".to_string())]
    );
}

/// The outbox relay is exempt by design, as on Postgres.
#[tokio::test]
async fn the_undeferred_relay_start_is_exempt() {
    let (mut rt, _clock) = runtime(&infos());
    gate(&mut rt, &GateScope::Fleet, "incident");
    let started = rt
        .start_workflow_undeferred("gated_plain", json!(1), StartOptions::new())
        .unwrap();
    assert!(started.created);
}

/// The producer contract of this backend lists each of its producers once.
#[test]
fn the_producer_contract_names_the_sqlite_producers() {
    let contract = autumn_harvest_sqlite::admission_producer_contract();
    let names: Vec<&str> = contract.iter().map(|entry| entry.producer).collect();
    assert_eq!(
        names,
        [
            "api",
            "batch_start",
            "completion_trigger",
            "webhook_delegate",
            "scheduler",
            "debounce",
            "throttle",
            "event_batch",
            "completion_trigger_outbox",
            "outbox",
        ]
    );
}

// ── The gate store of a fleet ────────────────────────────────────────────────

/// A file runtime that reads the gates of the control file at `control`,
/// with `infos()` registered and a clock at `T0`.
fn fleet_file(control: &std::path::Path) -> (SqliteRuntime, super::Clock) {
    let (mut rt, clock) = runtime(&infos());
    rt.set_gate_store(Some(Arc::new(FileGateStore::new(control))));
    (rt, clock)
}

/// The block of the sentinel gate that a store that does not answer gives.
#[track_caller]
fn assert_sentinel<T: std::fmt::Debug>(result: Result<T, SqliteError>) {
    match result {
        Err(SqliteError::AdmissionBlocked { gate_id, reason }) => {
            assert_eq!(gate_id, sentinel_gate_id());
            assert_eq!(reason, UNREAD_GATE_REASON);
        }
        other => panic!("expected the sentinel block, got {other:?}"),
    }
}

/// A gate of the control file blocks a start of another file of the fleet.
/// A Postgres gate on the default shard blocks a start on each shard alike. A
/// lift on the control file frees the start.
#[tokio::test]
async fn a_gate_of_the_control_file_blocks_a_start_of_a_fleet_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("control.harvest.db");
    let mut control = SqliteRuntime::open(&path).unwrap();
    let row = gate(&mut control, &by_name("gated_plain"), "freeze");
    let waiting = gate(&mut control, &by_name("gated_waiting"), "hold");
    let (mut rt, _clock) = fleet_file(&path);

    assert_blocked(rt.start_workflow("gated_plain", json!(1)), &row);
    assert_blocked(
        rt.signal_with_start(signal_with_start("s-1")).map(|_| ()),
        &waiting,
    );
    rt.start_workflow("gated_other", json!(1)).unwrap();
    assert_eq!(run_count(&rt, "gated_plain"), 0);
    assert_eq!(run_count(&rt, "gated_waiting"), 0);

    control.lift_admission_gate(row.id.0, "ops").unwrap();
    let exec = rt.start_workflow("gated_plain", json!(1)).unwrap();
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, exec, &infos()).await;
}

/// A slot file matches a shard gate with its slot, as a Postgres run
/// matches with its shard. A gate of another slot does not block it.
#[tokio::test]
async fn a_slot_file_matches_a_shard_gate_with_its_slot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("control.harvest.db");
    let mut control = SqliteRuntime::open(&path).unwrap();
    let (mut rt, _clock) = fleet_file(&path);
    let slots = autumn_harvest::shard_rules::fleet_slot_shards(4).unwrap();
    rt.claim_shard(slots[1], "slot-04096").unwrap();
    rt.set_shard_router(Some(autumn_harvest::shard::ShardRouter::new(
        slots.clone(),
        slots.clone(),
        slots[0],
    )));
    gate(&mut control, &GateScope::ShardId(0), "slot zero");
    rt.start_workflow("gated_plain", json!(1)).unwrap();

    let row = gate(&mut control, &GateScope::ShardId(4096), "slot one");
    assert_blocked(rt.start_workflow("gated_plain", json!(2)), &row);
}

/// A gate store that does not answer refuses each fresh start with the
/// sentinel gate, as the fail-closed Postgres cache does. An attach to a
/// live run is no fresh start, so it passes.
#[tokio::test]
async fn an_unread_gate_store_refuses_a_fresh_start_with_the_sentinel() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = fleet_file(&dir.path().join("missing.harvest.db"));

    assert_sentinel(rt.start_workflow("gated_plain", json!(1)));
    assert_sentinel(rt.signal_with_start(signal_with_start("s-1")).map(|_| ()));
    assert_sentinel(
        rt.update_with_start(update_with_start("u-1"))
            .await
            .map(|_| ()),
    );
    assert_eq!(run_count(&rt, "gated_plain"), 0);
    assert_eq!(run_count(&rt, "gated_waiting"), 0);

    rt.set_gate_store(None);
    rt.start_workflow("gated_plain", json!(1)).unwrap();
}

/// A gate store that does not answer fails the fire, so the slot stays due.
/// No decision skips it, as the Postgres tick skips itself. The pass
/// reports the error, and the driver tries again after one tick. The slot
/// fires once the store answers.
#[tokio::test]
async fn an_unread_gate_store_keeps_a_schedule_slot_due() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = fleet_file(&dir.path().join("missing.harvest.db"));
    let schedule =
        WorkflowSchedule::new("gated_plain", Schedule::Interval(Duration::from_secs(60)))
            .with_input(json!(7));
    rt.upsert_schedule(&schedule).unwrap();

    clock.set(60_000);
    let error = rt.run_until_idle().await.unwrap_err();
    assert!(matches!(error, SqliteError::Sqlite(_)), "{error:?}");
    assert_eq!(run_count(&rt, "gated_plain"), 0);
    let decisions = rt
        .list_schedule_decisions(&DecisionFilter::new().schedule_name("gated_plain"))
        .unwrap();
    assert!(
        decisions.iter().all(|row| row.decision != "skipped"),
        "{decisions:?}"
    );

    rt.set_gate_store(None);
    rt.run_until_idle().await.unwrap();
    assert_eq!(run_count(&rt, "gated_plain"), 1, "the kept slot fires");
}

/// Add a gate row to the Harvest file at `path` that no read can decode. So
/// the gate store of that file stops answering.
fn break_gate_store(path: &std::path::Path) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_admission_gates (id, scope_kind, reason, created_at, created_by) \
             VALUES ('not-a-uuid', 'fleet', 'broken', 0, 'test')",
            [],
        )
        .unwrap();
}

/// Mirrors `check_cached_honours_snapshot_under_fail_closed`. A gate store
/// that stops answering keeps the gates of its last read. A throttle fire
/// then matches those gates, as the Postgres scanner matches the cached
/// gates of a fail-closed cache. The fire holds the row and counts the block.
#[tokio::test]
async fn an_unread_gate_store_holds_a_throttle_fire_with_its_last_gates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("control.harvest.db");
    let mut control = SqliteRuntime::open(&path).unwrap();
    let (mut rt, clock) = fleet_file(&path);
    let spy = Arc::new(BlockSpy::default());
    rt.set_metrics(Arc::clone(&spy) as Arc<dyn MetricsRecorder>);
    rt.admit_start("gated_paced", json!({"k": "a"}), keyed("t-1"))
        .unwrap();
    let held = rt
        .admit_start("gated_paced", json!({"k": "a"}), keyed("t-2"))
        .unwrap();
    assert!(matches!(held, Admission::Throttled(_)), "{held:?}");
    let halt = gate(&mut control, &GateScope::Fleet, "incident");
    // The refusal reads the store, so the store keeps the gate.
    assert_blocked(rt.start_workflow("gated_plain", json!(1)), &halt);

    break_gate_store(&path);
    assert_sentinel(rt.start_workflow("gated_plain", json!(2)));
    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(throttle_rows(&rt), 1, "the last read holds the row");
    assert_eq!(run_count(&rt, "gated_paced"), 1);
    // The two refused starts count first. The held fire counts the gate.
    assert_eq!(
        spy.blocked(),
        vec![
            ("fleet".to_string(), "incident".to_string()),
            ("fleet".to_string(), UNREAD_GATE_REASON.to_string()),
            ("fleet".to_string(), "incident".to_string()),
        ]
    );
}

/// A gate store that never answered has no last read. So a throttle fire
/// matches the gates of its own file only. The Postgres scanner matches the
/// empty snapshot of a cache that never loaded the same way.
#[tokio::test]
async fn a_gate_store_that_never_answered_lets_a_throttle_fire_go_on() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("control.harvest.db");
    let (mut rt, clock) = runtime(&infos());
    rt.admit_start("gated_paced", json!({"k": "a"}), keyed("t-1"))
        .unwrap();
    let held = rt
        .admit_start("gated_paced", json!({"k": "a"}), keyed("t-2"))
        .unwrap();
    assert!(matches!(held, Admission::Throttled(_)), "{held:?}");
    rt.set_gate_store(Some(Arc::new(FileGateStore::new(&path))));

    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(throttle_rows(&rt), 0, "the fire goes on");
    assert_eq!(run_count(&rt, "gated_paced"), 2);
}

// ── Queue gates ─────────────────────────────────────────────────────────────

fn on_queue(queue: &str) -> GateScope {
    GateScope::Queue(queue.to_string())
}

fn queued(id: &str, queue: &str) -> StartOptions {
    keyed(id).queue(queue)
}

/// The exec id of the start of `options`, which must create a run.
fn started(rt: &mut SqliteRuntime, name: &str, options: StartOptions) -> ExecutionId {
    match rt.admit_start(name, json!(1), options).unwrap() {
        Admission::Started(outcome) => outcome.exec_id,
        other => panic!("{other:?}"),
    }
}

/// The stored queue of the run of `name` with the business id `id`.
fn queue_of(rt: &SqliteRuntime, name: &str, id: &str) -> Option<String> {
    rt.list_executions(&ExecutionFilter {
        workflow_name: Some(name.to_string()),
        ..ExecutionFilter::default()
    })
    .unwrap()
    .executions
    .into_iter()
    .find(|run| run.workflow_id.value().map(String::as_str) == Some(id))
    .and_then(|run| run.queue_name.value().cloned())
}

/// A queue gate matches the task queue of the new run, as the Postgres
/// start route matches its resolved queue. A gate on `billing` refuses a
/// start on `billing` and admits a start on `default`. A gate on `default`
/// admits a start on `billing`.
#[tokio::test]
async fn a_queue_gate_matches_the_queue_of_the_start() {
    let (mut rt, _clock) = runtime(&infos());
    let billing = gate(&mut rt, &on_queue("billing"), "billing down");
    assert_blocked(
        rt.admit_start("gated_plain", json!(1), queued("q-1", "billing")),
        &billing,
    );
    started(&mut rt, "gated_plain", keyed("q-2"));
    rt.lift_admission_gate(billing.id.0, "ops").unwrap();

    let default = gate(&mut rt, &on_queue("default"), "default down");
    started(&mut rt, "gated_plain", queued("q-3", "billing"));
    assert_blocked(
        rt.admit_start("gated_plain", json!(4), keyed("q-4")),
        &default,
    );
    assert_eq!(run_count(&rt, "gated_plain"), 2, "a block writes no run");
    assert_eq!(
        queue_of(&rt, "gated_plain", "q-3").as_deref(),
        Some("billing")
    );
    rt.run_until_idle().await.unwrap();
}

/// Each other fresh producer matches the queue of the run that it would
/// create. Signal-with-start, update-with-start, a debounce, a batch and a
/// throttle admission take the queue of the call. A rerun and a fork take
/// the queue of their source.
#[tokio::test]
async fn each_producer_matches_the_queue_of_its_run() {
    let (mut rt, _clock) = runtime(&infos());
    let billed = started(&mut rt, "gated_plain", queued("src-billing", "billing"));
    let plain = started(&mut rt, "gated_plain", keyed("src-default"));
    rt.run_until_idle().await.unwrap();
    let row = gate(&mut rt, &on_queue("billing"), "billing down");

    let sws = SignalWithStart {
        queue: Some("billing"),
        ..signal_with_start("s-billing")
    };
    assert_blocked(rt.signal_with_start(sws), &row);
    let uws = UpdateWithStart {
        queue: Some("billing"),
        ..update_with_start("u-billing")
    };
    assert_blocked(rt.update_with_start(uws).await, &row);
    for name in ["gated_debounced", "gated_batched", "gated_paced"] {
        let options = StartOptions::new().queue("billing");
        assert_blocked(rt.admit_start(name, json!({"k": "a"}), options), &row);
    }
    assert!(
        rt.pending_starts().unwrap().is_empty(),
        "a block holds nothing"
    );
    assert_blocked(rt.rerun(billed, SqliteRerunRequest::default()), &row);
    assert_blocked(rt.fork(billed, WorkflowForkRequest::default()), &row);
    assert_eq!(run_count(&rt, "gated_plain"), 2, "a block writes no run");
    assert_eq!(run_count(&rt, "gated_waiting"), 0, "a block writes no run");

    // A source on `default` passes the gate of `billing`.
    let rerun = rt.rerun(plain, SqliteRerunRequest::default()).unwrap();
    let fork = rt.fork(plain, WorkflowForkRequest::default()).unwrap();
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, rerun.exec_id, &infos()).await;
    assert_replays(&rt, fork.new_exec_id, &infos()).await;
}

/// A schedule slot, a manual trigger and each backfill slot match the
/// queue of the schedule, as the Postgres scheduler and routes do. A
/// schedule on `default` still fires under a gate of `billing`.
#[tokio::test]
async fn the_schedule_producers_match_the_queue_of_the_schedule() {
    let (mut rt, clock) = runtime(&infos());
    let billed = WorkflowSchedule::new("gated_plain", Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!(7))
        .with_queue_name("billing");
    rt.upsert_schedule(&billed).unwrap();
    let open = WorkflowSchedule::new("gated_other", Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!(8));
    rt.upsert_schedule(&open).unwrap();
    let row = gate(&mut rt, &on_queue("billing"), "billing down");

    assert_blocked(rt.trigger_schedule("gated_plain", false, None), &row);
    let at = |m: i64| Timestamp::from_millisecond(T0 + m * 60_000).unwrap();
    let slots = vec![(at(1), at(1)), (at(2), at(2))];
    let report = rt
        .backfill_schedule(
            "gated_plain",
            &BackfillRequest::new(at(1), at(2), slots).by("ops", "api"),
        )
        .unwrap();
    assert_eq!((report.dispatched, report.failed), (0, 2), "{report:?}");

    clock.set(60_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(run_count(&rt, "gated_plain"), 0, "the gate holds the queue");
    let decisions = rt
        .list_schedule_decisions(&DecisionFilter::new().schedule_name("gated_plain"))
        .unwrap();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(decisions[0].reason_code, "admission_blocked");
    assert_eq!(run_count(&rt, "gated_other"), 1, "the default queue fires");
}

/// Mirrors `throttle_gate_backoff_does_not_starve_ungated_keys`. A gate on
/// one queue holds the throttle row of that queue and counts one block. The
/// row of another queue fires in the same pass.
#[tokio::test]
async fn throttle_gate_backoff_does_not_starve_ungated_keys() {
    let (mut rt, clock, spy) = spied();
    for (key, queue) in [("gated", "gated-q"), ("open", "open-q")] {
        let first = rt
            .admit_start(
                "gated_paced",
                json!({ "k": key }),
                queued(&format!("{key}-first"), queue),
            )
            .unwrap();
        assert!(matches!(first, Admission::Started(_)), "{first:?}");
        let held = rt
            .admit_start(
                "gated_paced",
                json!({ "k": key }),
                queued(&format!("{key}-starve"), queue),
            )
            .unwrap();
        assert!(matches!(held, Admission::Throttled(_)), "{held:?}");
    }
    gate(&mut rt, &on_queue("gated-q"), "gated incident");

    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(throttle_rows(&rt), 1, "the gated row is held, not dropped");
    assert_eq!(run_count(&rt, "gated_paced"), 3, "only the open row fires");
    assert_eq!(
        queue_of(&rt, "gated_paced", "open-starve").as_deref(),
        Some("open-q")
    );
    assert_eq!(queue_of(&rt, "gated_paced", "gated-starve"), None);
    assert_eq!(
        spy.blocked(),
        vec![("queue".to_string(), "gated incident".to_string())],
        "exactly the gated row counts a block"
    );
}

/// Mirrors `an_admission_gate_refuses_a_fork`. A fork is a fresh admission.
/// A gate on the queue of its source refuses it.
#[tokio::test]
async fn an_admission_gate_refuses_a_fork() {
    let (mut rt, _clock) = runtime(&infos());
    let source = started(&mut rt, "gated_plain", queued("fork-src", "gate-q"));
    rt.run_until_idle().await.unwrap();
    let row = gate(&mut rt, &on_queue("gate-q"), "incident");
    assert_blocked(rt.fork(source, WorkflowForkRequest::default()), &row);
    assert_eq!(run_count(&rt, "gated_plain"), 1);
}

/// A DAG trigger runs on the declared queue of the DAG, else `default`, as
/// the Postgres trigger does. A queue gate matches that queue.
#[tokio::test]
async fn a_dag_trigger_matches_the_queue_of_the_dag() {
    let (mut rt, _clock) = runtime(&infos());
    rt.register_activity(&gated_dag_step_info());
    rt.register_dag(&__autumn_dag_info_gated_dag());
    rt.register_dag(&__autumn_dag_info_gated_etl_dag());
    let etl = gate(&mut rt, &on_queue("etl"), "etl down");
    assert_blocked(rt.trigger_dag("gated_etl_dag", None), &etl);
    let plain = rt.trigger_dag("gated_dag", None).unwrap();
    rt.lift_admission_gate(etl.id.0, "ops").unwrap();

    let default = gate(&mut rt, &on_queue("default"), "default down");
    assert_blocked(rt.trigger_dag("gated_dag", None), &default);
    let declared = rt.trigger_dag("gated_etl_dag", None).unwrap();
    let queue = |exec: ExecutionId| {
        rt.list_executions(&ExecutionFilter::default())
            .unwrap()
            .executions
            .into_iter()
            .find(|run| exec_of(run) == exec)
            .and_then(|run| run.queue_name.value().cloned())
    };
    assert_eq!(queue(plain).as_deref(), Some("default"));
    assert_eq!(queue(declared).as_deref(), Some("etl"));
}

/// An operator cadence on an on-demand DAG keeps the declared queue of the
/// DAG, as the Postgres `lowered_schedule` row does. So a slot, a backfill
/// slot and a trigger of the DAG match a gate on that queue. A gate on
/// `default` blocks none of them.
#[tokio::test]
async fn an_operator_cadence_on_a_dag_keeps_the_queue_of_the_dag() {
    let (mut rt, clock) = runtime(&infos());
    rt.register_activity(&gated_dag_step_info());
    rt.register_dag(&__autumn_dag_info_gated_etl_dag());
    let cadence = ScheduleOverridePatch {
        schedule: Some(Some(Schedule::Interval(Duration::from_secs(60)))),
        ..ScheduleOverridePatch::default()
    };
    let effective = rt
        .set_dag_override("gated_etl_dag", &cadence, "ops", None)
        .unwrap();
    assert_eq!(effective.queue_name, "etl");
    let etl = gate(&mut rt, &on_queue("etl"), "etl down");

    assert_blocked(rt.trigger_dag("gated_etl_dag", None), &etl);
    let at = |m: i64| Timestamp::from_millisecond(T0 + m * 60_000).unwrap();
    let report = rt
        .backfill_schedule(
            "gated_etl_dag",
            &BackfillRequest::new(at(1), at(1), vec![(at(1), at(1))]).by("ops", "api"),
        )
        .unwrap();
    assert_eq!((report.dispatched, report.failed), (0, 1), "{report:?}");
    clock.set(60_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(
        run_count(&rt, "gated_etl_dag"),
        0,
        "the gate holds the slot"
    );
    let decisions = rt
        .list_schedule_decisions(&DecisionFilter::new().schedule_name("gated_etl_dag"))
        .unwrap();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(decisions[0].reason_code, "admission_blocked");

    rt.lift_admission_gate(etl.id.0, "ops").unwrap();
    gate(&mut rt, &on_queue("default"), "default down");
    clock.set(120_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(run_count(&rt, "gated_etl_dag"), 1, "the etl slot fires");
}

// ── The gate store on the control database ───────────────────────────────────

/// A gate store on the control database at `dir`, with its table.
fn control_store(dir: &std::path::Path) -> Arc<FleetGateStore> {
    Arc::new(FleetGateStore::open(dir.join("control.db")).unwrap())
}

/// The ids of `gates`, in order.
fn ids(gates: &[AdmissionGate]) -> Vec<uuid::Uuid> {
    gates.iter().map(|gate| gate.id.0).collect()
}

/// A runtime with `infos()` that reads the gates of `store`.
fn reading(store: &Arc<FleetGateStore>) -> (SqliteRuntime, super::Clock) {
    let (mut rt, clock) = runtime(&infos());
    rt.set_gate_store(Some(
        Arc::clone(store) as Arc<dyn autumn_harvest_sqlite::GateStore>
    ));
    (rt, clock)
}

/// The control database keeps one gate store for each file of a fleet, on
/// each host, as Postgres keeps one store on the default shard. A gate
/// binds each file, and the list names it once. A lift frees each file.
#[tokio::test]
async fn a_control_database_gate_binds_each_file_and_lists_once() {
    let dir = tempfile::tempdir().unwrap();
    let store = control_store(dir.path());
    let (mut one, _c1) = reading(&store);
    let (mut two, _c2) = reading(&store);
    let row = store
        .create_gate(&by_name("gated_plain"), "freeze", None, "ops", None)
        .unwrap();

    assert_eq!(ids(&store.gates().unwrap()), [row.id.0]);
    assert_blocked(one.start_workflow("gated_plain", json!(1)), &row);
    assert_blocked(two.start_workflow("gated_plain", json!(1)), &row);
    one.start_workflow("gated_other", json!(1)).unwrap();

    assert!(store.lift_gate(row.id.0, "ops").unwrap());
    assert!(!store.lift_gate(row.id.0, "ops").unwrap(), "a repeat lift");
    assert_eq!(ids(&store.gates().unwrap()), [] as [uuid::Uuid; 0]);
    let exec = two.start_workflow("gated_plain", json!(1)).unwrap();
    two.run_until_idle().await.unwrap();
    assert_replays(&two, exec, &infos()).await;
}

/// A create on the control database refuses a blank reason and a full cap,
/// as a create on a Harvest file does.
#[tokio::test]
async fn a_control_database_gate_refuses_a_blank_reason_and_a_full_cap() {
    let dir = tempfile::tempdir().unwrap();
    let store = control_store(dir.path());
    assert!(matches!(
        store.create_gate(&GateScope::Fleet, " ", None, "ops", None),
        Err(SqliteError::InvalidGate(_))
    ));
    for n in 0..MAX_ACTIVE_GATES {
        store
            .create_gate(&by_name(&format!("w{n}")), "cap", None, "ops", None)
            .unwrap();
    }
    assert!(matches!(
        store.create_gate(&GateScope::Fleet, "one more", None, "ops", None),
        Err(SqliteError::GateLimitReached { .. })
    ));
}

/// A control database whose gates cannot be read refuses each fresh start
/// with the sentinel gate, as the fail-closed Postgres cache does.
#[tokio::test]
async fn an_unread_control_database_refuses_a_fresh_start_with_the_sentinel() {
    let dir = tempfile::tempdir().unwrap();
    let store = control_store(dir.path());
    let (mut rt, _clock) = reading(&store);
    rt.start_workflow("gated_plain", json!(1)).unwrap();
    rusqlite::Connection::open(dir.path().join("control.db"))
        .unwrap()
        .execute_batch("DROP TABLE harvest_fleet_admission_gates")
        .unwrap();

    assert_sentinel(rt.start_workflow("gated_plain", json!(2)));
    assert!(
        store
            .create_gate(&GateScope::Fleet, "x", None, "ops", None)
            .is_err()
    );
}

/// The gates of a control file move to the control database once, with
/// their ids. The control file then keeps each one as lifted, so it binds
/// through the control database only.
#[tokio::test]
async fn the_gates_of_a_control_file_move_to_the_control_database() {
    let dir = tempfile::tempdir().unwrap();
    let store = control_store(dir.path());
    let mut control = SqliteRuntime::open(dir.path().join("control.harvest.db")).unwrap();
    let row = gate(&mut control, &by_name("gated_plain"), "freeze");

    assert_eq!(control.move_gates_to(&store).unwrap(), 1);
    assert_eq!(control.move_gates_to(&store).unwrap(), 0, "a second move");
    assert_eq!(ids(&store.gates().unwrap()), [row.id.0]);
    assert_eq!(
        ids(&control.admission_gates().unwrap()),
        [] as [uuid::Uuid; 0]
    );
    let (mut rt, _clock) = reading(&store);
    assert_blocked(rt.start_workflow("gated_plain", json!(1)), &row);
}

/// The control files of three hosts of an older build each hold 40 gates,
/// under the cap of each file. The move keeps all 120 on the control
/// database, so no gate that an operator set stops binding. A create then
/// answers `GateLimitReached`, as a Postgres create over the cap does,
/// until the operator lifts gates under the cap.
#[tokio::test]
async fn a_move_over_the_cap_keeps_each_gate_and_refuses_a_create() {
    const PER_HOST: usize = 40;
    let dir = tempfile::tempdir().unwrap();
    let store = control_store(dir.path());
    let mut first = None;
    for host in 0..3 {
        let path = dir.path().join(format!("host-{host}.harvest.db"));
        let mut control = SqliteRuntime::open(path).unwrap();
        for n in 0..PER_HOST {
            let name = if first.is_none() {
                "gated_plain".to_owned()
            } else {
                format!("h{host}-w{n}")
            };
            let row = gate(&mut control, &by_name(&name), "old");
            first.get_or_insert(row);
        }
        assert_eq!(control.move_gates_to(&store).unwrap(), PER_HOST);
    }
    let moved = store.gates().unwrap();
    assert_eq!(moved.len(), 3 * PER_HOST);
    let first = first.unwrap();
    let (mut rt, _clock) = reading(&store);
    assert_blocked(rt.start_workflow("gated_plain", json!(1)), &first);

    assert!(matches!(
        store.create_gate(&GateScope::Fleet, "urgent", None, "ops", None),
        Err(SqliteError::GateLimitReached { limit }) if limit == MAX_ACTIVE_GATES
    ));
    let over = moved.len() - MAX_ACTIVE_GATES + 1;
    for gate in moved.iter().rev().take(over) {
        assert!(store.lift_gate(gate.id.0, "ops").unwrap());
    }
    store
        .create_gate(&GateScope::Fleet, "urgent", None, "ops", None)
        .unwrap();
}
