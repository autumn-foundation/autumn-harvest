#![cfg(feature = "db")]
// Test-code style lints, as in the other integration test files.
#![allow(clippy::too_many_lines)]
//! The metrics of a run that Postgres closes outside a decision.
//!
//! Each test has a `SQLite` twin in `seal_metrics.rs` of the `SQLite` crate:
//!
//! - A schedule overlap cleanup cancels or terminates the oldest run.
//! - The history ceiling scan fails a run at its cap.
//! - A start under `TerminateIfRunning` ends its live prior.
//! - A terminate, a cancel and the timeout scan end a run with an admitted
//!   update that has no result.
//!
//! Each close records the terminal counter, with the `workflow` and `queue`
//! labels, and no `harvest.workflow.duration`. It also reports each update
//! handler that the run left unfinished.
//!
//! Set `HARVEST_TEST_DATABASE_URL` to use a migrated Postgres. Otherwise the
//! suite starts a testcontainers Postgres 16.

use std::sync::{Arc, Mutex};

use autumn_harvest::StartWorkflowParams;
use autumn_harvest::concurrency::ConcurrencyOnConflict;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::execution::{
    cancel_workflow_execution, start_or_load_workflow_execution_with_metrics,
    terminate_workflow_execution,
};
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::policy::{OverlapPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::register_workflow_schedules;
use autumn_harvest::scheduler::{DagCatalog, claim_and_fire_workflow_schedule};
use autumn_harvest::schema::{harvest_schedules, harvest_workflow_executions};
use autumn_harvest::store;
use autumn_harvest::telemetry::{MetricsRecorder, WorkflowStatus};
use autumn_harvest::timeout::{
    enforce_workflow_execution_timeouts, enforce_workflow_history_ceiling,
};
use autumn_harvest::types::{
    ExecutionId, ShardId, UpdateId, WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
};
use autumn_harvest::worker::HandlerRegistry;
use diesel::prelude::*;
use diesel::sql_types::Uuid as SqlUuid;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use serde_json::json;

use crate::integration_e2e::{insert_workflow_execution_with_id, setup_test_database_url_or_env};

/// One metric call.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    Duration(String, String, WorkflowStatus),
    Terminal(String, String, WorkflowStatus),
    Unfinished(String, String, u64),
}

/// Records the terminal, duration and unfinished handler calls.
#[derive(Default)]
struct Spy(Mutex<Vec<Call>>);

impl Spy {
    /// The calls that name `workflow`, in a fixed order. Each close emits its
    /// calls after its commit, and the test checks the set, not the order.
    fn calls_for(&self, workflow: &str) -> Vec<Call> {
        let mut calls: Vec<Call> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|call| match call {
                Call::Duration(name, ..)
                | Call::Terminal(name, ..)
                | Call::Unfinished(name, ..) => name == workflow,
            })
            .cloned()
            .collect();
        calls.sort_by_key(|call| format!("{call:?}"));
        calls
    }
}

impl MetricsRecorder for Spy {
    fn record_workflow_completed(
        &self,
        workflow_name: &str,
        queue: &str,
        _duration_secs: f64,
        status: WorkflowStatus,
    ) {
        self.0.lock().unwrap().push(Call::Duration(
            workflow_name.to_owned(),
            queue.to_owned(),
            status,
        ));
    }

    fn record_workflow_terminal(&self, workflow_name: &str, queue: &str, outcome: WorkflowStatus) {
        self.0.lock().unwrap().push(Call::Terminal(
            workflow_name.to_owned(),
            queue.to_owned(),
            outcome,
        ));
    }

    fn record_workflow_unfinished_handlers(&self, workflow_name: &str, kind: &str, count: u64) {
        self.0.lock().unwrap().push(Call::Unfinished(
            workflow_name.to_owned(),
            kind.to_owned(),
            count,
        ));
    }
}

fn terminal(name: &str, status: WorkflowStatus) -> Call {
    Call::Terminal(name.to_owned(), "default".to_owned(), status)
}

fn unfinished(name: &str) -> Call {
    Call::Unfinished(name.to_owned(), "update".to_owned(), 1)
}

async fn connect() -> (
    AsyncPgConnection,
    Option<testcontainers::ContainerAsync<testcontainers_modules::postgres::Postgres>>,
) {
    let (url, container) = setup_test_database_url_or_env().await;
    let conn = AsyncPgConnection::establish(&url)
        .await
        .expect("connect to test database");
    (conn, container)
}

/// Append an `UpdateAdmitted` that no handler resolves to `exec`.
async fn admit_unfinished_update(conn: &mut AsyncPgConnection, exec: ExecutionId) {
    let history = store::load_history_undecoded(conn, exec)
        .await
        .expect("load history");
    let mut events = Vec::new();
    if history.events.is_empty() {
        events.push(WorkflowEvent::workflow_started(json!({}), Timestamp::now()));
    }
    events.push(WorkflowEvent::UpdateAdmitted {
        update_id: UpdateId::new(),
        name: "never".to_owned(),
        input: serde_json::Value::Null,
        timestamp: Timestamp::now(),
    });
    store::append_events(conn, exec, &events, history.next_event_id)
        .await
        .expect("append the admitted update");
}

/// A RUNNING row with an unfinished update, and its workflow type.
///
/// The type is unique to the test. A scan of a shared database can close
/// the rows of other tests, and the spy then filters their calls out.
async fn running_row_with_unfinished_update(conn: &mut AsyncPgConnection) -> (ExecutionId, String) {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let exec = insert_workflow_execution_with_id(conn, &format!("seal-metrics-{suffix}")).await;
    let workflow = format!("seal_metrics_{suffix}");
    diesel::update(harvest_workflow_executions::table.find(exec.as_uuid()))
        .set(harvest_workflow_executions::workflow_name.eq(&workflow))
        .execute(conn)
        .await
        .expect("name the row");
    admit_unfinished_update(conn, exec).await;
    (exec, workflow)
}

async fn state_of(conn: &mut AsyncPgConnection, exec: ExecutionId) -> String {
    harvest_workflow_executions::table
        .find(exec.as_uuid())
        .select(harvest_workflow_executions::state)
        .first(conn)
        .await
        .expect("load state")
}

/// Register a one-minute schedule of `workflow` with `policy`.
async fn register(
    conn: &mut AsyncPgConnection,
    workflow: &str,
    policy: OverlapPolicy,
) -> HarvestSchedule {
    let ws = WorkflowSchedule::new(
        workflow,
        Schedule::Interval(std::time::Duration::from_secs(60)),
    )
    .with_input(json!(5))
    .with_overlap_policy(policy);
    register_workflow_schedules(conn, std::slice::from_ref(&ws))
        .await
        .expect("register schedule");
    harvest_schedules::table
        .filter(harvest_schedules::dsl::workflow_name.eq(workflow))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .expect("load schedule row")
}

/// Arm the slot `ago_secs` in the past, then fire it.
async fn fire_at(
    conn: &mut AsyncPgConnection,
    schedule: &HarvestSchedule,
    ago_secs: i64,
    metrics: &Arc<dyn MetricsRecorder>,
) {
    let slot = Timestamp::now() - jiff::SignedDuration::from_secs(ago_secs);
    diesel::update(harvest_schedules::table.find(schedule.id))
        .set(harvest_schedules::dsl::next_run_at.eq(Some(slot).to_diesel()))
        .execute(conn)
        .await
        .expect("arm slot");
    let snapshot: HarvestSchedule = harvest_schedules::table
        .find(schedule.id)
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .expect("load schedule row");
    claim_and_fire_workflow_schedule(
        conn,
        &snapshot,
        Timestamp::now(),
        ShardId::new(0),
        &DagCatalog::default(),
        &HandlerRegistry::new(vec![], vec![]),
        metrics,
        &[],
    )
    .await
    .expect("claim and fire");
}

/// The runs of `workflow`, oldest first.
async fn runs_of(conn: &mut AsyncPgConnection, workflow: &str) -> Vec<(ExecutionId, String)> {
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow))
        .order(harvest_workflow_executions::started_at.asc())
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::state,
        ))
        .load::<(uuid::Uuid, String)>(conn)
        .await
        .expect("load runs")
        .into_iter()
        .map(|(id, state)| (ExecutionId::from_uuid(id), state))
        .collect()
}

/// Fire a schedule of `workflow` twice under `policy`. The first run gets an
/// unfinished update before the second fire.
async fn overlap_closes(policy: OverlapPolicy, workflow: &str) -> (Vec<String>, Vec<Call>) {
    let (mut conn, _container) = connect().await;
    let spy = Arc::new(Spy::default());
    let metrics: Arc<dyn MetricsRecorder> = spy.clone();
    let schedule = register(&mut conn, workflow, policy).await;
    fire_at(&mut conn, &schedule, 120, &metrics).await;
    let first = runs_of(&mut conn, workflow).await[0].0;
    admit_unfinished_update(&mut conn, first).await;

    fire_at(&mut conn, &schedule, 60, &metrics).await;

    let states = runs_of(&mut conn, workflow)
        .await
        .into_iter()
        .map(|(_, state)| state)
        .collect();
    (states, spy.calls_for(workflow))
}

/// Twin of the `SQLite`
/// `overlap_terminate_other_records_the_terminated_terminal`.
#[tokio::test]
async fn overlap_terminate_other_records_the_terminated_terminal() {
    let workflow = "seal_metrics_terminate_other";
    let (states, calls) = overlap_closes(OverlapPolicy::TerminateOther, workflow).await;

    assert_eq!(states, vec!["TERMINATED", "RUNNING"]);
    assert_eq!(
        calls,
        vec![
            terminal(workflow, WorkflowStatus::Terminated),
            unfinished(workflow),
        ]
    );
}

/// Twin of the `SQLite` `overlap_cancel_other_*_records_the_cancelled_terminal`
/// tests. Postgres seals the run at the fire.
#[tokio::test]
async fn overlap_cancel_other_records_the_cancelled_terminal() {
    let workflow = "seal_metrics_cancel_other";
    let (states, calls) = overlap_closes(OverlapPolicy::CancelOther, workflow).await;

    assert_eq!(states, vec!["CANCELLED", "RUNNING"]);
    assert_eq!(
        calls,
        vec![
            terminal(workflow, WorkflowStatus::Cancelled),
            unfinished(workflow),
        ]
    );
}

/// Twin of the `SQLite` `an_update_at_the_cap_records_the_failed_terminal`.
///
/// The ceiling scan fails a run outside a decision. It records the `failed`
/// terminal and no duration.
#[tokio::test]
async fn history_ceiling_records_the_failed_terminal_and_no_duration() {
    const CEILING: u64 = 750;
    let (mut conn, _container) = connect().await;
    let (exec, workflow) = running_row_with_unfinished_update(&mut conn).await;
    let history = store::load_history_undecoded(&mut conn, exec)
        .await
        .expect("load history");
    let filler: Vec<WorkflowEvent> = (0..CEILING)
        .map(|_| WorkflowEvent::workflow_started(json!({}), Timestamp::now()))
        .collect();
    store::append_events(&mut conn, exec, &filler, history.next_event_id)
        .await
        .expect("fill the history past the ceiling");
    let spy = Spy::default();

    enforce_workflow_history_ceiling(&mut conn, CEILING, &spy)
        .await
        .expect("ceiling scan");

    assert_eq!(state_of(&mut conn, exec).await, "FAILED");
    assert_eq!(
        spy.calls_for(&workflow),
        vec![
            terminal(&workflow, WorkflowStatus::Failed),
            unfinished(&workflow),
        ]
    );
}

/// The start parameters of a `TerminateIfRunning` start of `workflow_id`.
fn replace_params<'a>(
    workflow_name: &'a str,
    workflow_id: &'a str,
    exec_id: ExecutionId,
) -> StartWorkflowParams<'a> {
    StartWorkflowParams {
        workflow_name,
        workflow_id,
        exec_id,
        input: json!({}).into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        memo: None,
        search_attrs: None,
        reuse_policy: WorkflowIdReusePolicy::TerminateIfRunning,
        conflict_policy: WorkflowIdConflictPolicy::Unspecified,
        trace_context: None,
        max_execution_timeout_ceiling: None,
        chain_execution_timeout: None,
        max_workflow_chain_timeout_ceiling: None,
        inherited_chain_deadline_at: None,
        concurrency_key: None,
        concurrency_limit: None,
        concurrency_on_conflict: ConcurrencyOnConflict::default(),
        priority: autumn_harvest::types::Priority::default(),
        max_workflow_input_bytes: 0,
        start_at: None,
        delay: None,
        max_workflow_start_delay: None,
        owner: None,
        runbook_url: None,
        severity: None,
        context_headers: None,
        sla: None,
        schedule_id: None,
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: None,
        workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
        retry_of_exec_id: None,
        max_workflow_attempts_ceiling: None,
        origin: None,
        completion_callbacks: None,
        start_source: autumn_harvest::StartSource::Api,
        start_source_ref: None,
        started_by: None,
        fairness_key: None,
        tenant: None,
    }
}

/// Twin of the `SQLite`
/// `terminate_if_running_records_the_cancelled_terminal_of_its_prior`.
#[tokio::test]
async fn terminate_if_running_records_the_cancelled_terminal_of_its_prior() {
    let workflow = "seal_metrics_replace";
    let workflow_id = format!("replace-{}", uuid::Uuid::new_v4().simple());
    let (mut conn, _container) = connect().await;
    let spy = Spy::default();
    let prior = start_or_load_workflow_execution_with_metrics(
        &mut conn,
        replace_params(
            workflow,
            &workflow_id,
            ExecutionId::new_for_shard(ShardId::new(0)),
        ),
        Some(&spy),
        None,
    )
    .await
    .expect("start the prior");
    let prior = ExecutionId::from_uuid(prior.exec_id.as_uuid());
    admit_unfinished_update(&mut conn, prior).await;

    let fresh = start_or_load_workflow_execution_with_metrics(
        &mut conn,
        replace_params(
            workflow,
            &workflow_id,
            ExecutionId::new_for_shard(ShardId::new(0)),
        ),
        Some(&spy),
        None,
    )
    .await
    .expect("start the replacement");

    assert_ne!(fresh.exec_id.as_uuid(), prior.as_uuid());
    assert_eq!(
        spy.calls_for(workflow),
        vec![
            terminal(workflow, WorkflowStatus::Cancelled),
            unfinished(workflow),
        ]
    );
}

/// Twin of the `SQLite` `terminate_reports_the_unfinished_update_handlers`.
#[tokio::test]
async fn terminate_reports_the_unfinished_update_handlers() {
    let (mut conn, _container) = connect().await;
    let (exec, workflow) = running_row_with_unfinished_update(&mut conn).await;
    let spy = Spy::default();

    terminate_workflow_execution(&mut conn, exec, "stop", &spy)
        .await
        .expect("terminate");

    assert_eq!(
        spy.calls_for(&workflow),
        vec![
            terminal(&workflow, WorkflowStatus::Terminated),
            unfinished(&workflow),
        ]
    );
}

/// Twin of the `SQLite`
/// `a_cancel_of_a_paused_run_reports_the_unfinished_update_handlers`.
#[tokio::test]
async fn cancel_reports_the_unfinished_update_handlers() {
    let (mut conn, _container) = connect().await;
    let (exec, workflow) = running_row_with_unfinished_update(&mut conn).await;
    let spy = Spy::default();

    cancel_workflow_execution(&mut conn, exec, "stop", &spy)
        .await
        .expect("cancel");

    assert_eq!(
        spy.calls_for(&workflow),
        vec![
            terminal(&workflow, WorkflowStatus::Cancelled),
            unfinished(&workflow),
        ]
    );
}

/// Twin of the `SQLite`
/// `an_overdue_seal_reports_the_unfinished_update_handlers`.
#[tokio::test]
async fn timeout_scan_reports_the_unfinished_update_handlers() {
    let (mut conn, _container) = connect().await;
    let (exec, workflow) = running_row_with_unfinished_update(&mut conn).await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
         SET deadline_at = NOW() - INTERVAL '1 minute' WHERE id = $1",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .execute(&mut conn)
    .await
    .expect("pass the deadline");
    let spy = Spy::default();

    enforce_workflow_execution_timeouts(&mut conn, &spy)
        .await
        .expect("timeout scan");

    assert_eq!(state_of(&mut conn, exec).await, "TIMED_OUT");
    assert_eq!(
        spy.calls_for(&workflow),
        vec![
            terminal(&workflow, WorkflowStatus::TimedOut),
            unfinished(&workflow),
        ]
    );
}

/// A RUNNING detached child of `parent` with an unfinished update, and its
/// workflow type.
async fn detached_child(
    conn: &mut AsyncPgConnection,
    parent: ExecutionId,
    policy: &str,
) -> (ExecutionId, String) {
    let (child, workflow) = running_row_with_unfinished_update(conn).await;
    diesel::update(harvest_workflow_executions::table.find(child.as_uuid()))
        .set((
            harvest_workflow_executions::parent_id.eq(Some(parent.as_uuid())),
            harvest_workflow_executions::parent_close_policy.eq(Some(policy)),
        ))
        .execute(conn)
        .await
        .expect("make the row a detached child");
    (child, workflow)
}

/// The calls for a detached child with `policy` when its parent closes.
async fn cascade_calls(policy: &str) -> (String, String, Vec<Call>) {
    let (mut conn, _container) = connect().await;
    let (parent, _) = running_row_with_unfinished_update(&mut conn).await;
    let (child, workflow) = detached_child(&mut conn, parent, policy).await;
    let spy = Spy::default();

    cancel_workflow_execution(&mut conn, parent, "stop", &spy)
        .await
        .expect("cancel the parent");

    (
        state_of(&mut conn, child).await,
        workflow.clone(),
        spy.calls_for(&workflow),
    )
}

/// Twin of the `SQLite`
/// `a_request_cancel_cascade_records_the_cancelled_terminal_of_its_child`.
#[tokio::test]
async fn a_request_cancel_cascade_records_the_cancelled_terminal_of_its_child() {
    let (state, workflow, calls) = cascade_calls("request_cancel").await;

    assert_eq!(state, "CANCELLED");
    assert_eq!(
        calls,
        vec![
            terminal(&workflow, WorkflowStatus::Cancelled),
            unfinished(&workflow),
        ]
    );
}

/// Twin of the `SQLite`
/// `a_terminate_cascade_records_the_terminated_terminal_of_its_child`.
///
/// The local cascade stores the child as FAILED. The counter says
/// `Terminated`, as the cross-shard cascade and `SQLite` record it.
#[tokio::test]
async fn a_terminate_cascade_records_the_terminated_terminal_of_its_child() {
    let (state, workflow, calls) = cascade_calls("terminate").await;

    assert_eq!(state, "FAILED");
    assert_eq!(
        calls,
        vec![
            terminal(&workflow, WorkflowStatus::Terminated),
            unfinished(&workflow),
        ]
    );
}

/// The spy behind a shared handle, for a registry that owns its recorder.
struct SharedSpy(Arc<Spy>);

impl MetricsRecorder for SharedSpy {
    fn record_workflow_terminal(&self, workflow_name: &str, queue: &str, outcome: WorkflowStatus) {
        self.0
            .record_workflow_terminal(workflow_name, queue, outcome);
    }
}

/// A race loser cancel closes an awaited child. The cascade of that cancel
/// closes the detached grandchild, and records its terminal too.
#[tokio::test]
async fn a_race_loser_cancel_records_the_terminal_of_a_cascaded_grandchild() {
    let (mut conn, _container) = connect().await;
    let (parent, _) = running_row_with_unfinished_update(&mut conn).await;
    let (child, _) = running_row_with_unfinished_update(&mut conn).await;
    diesel::update(harvest_workflow_executions::table.find(child.as_uuid()))
        .set(harvest_workflow_executions::parent_id.eq(Some(parent.as_uuid())))
        .execute(&mut conn)
        .await
        .expect("make the row an awaited child");
    let (grandchild, workflow) = detached_child(&mut conn, child, "terminate").await;
    let spy = Arc::new(Spy::default());
    let telemetry = Arc::new(
        autumn_harvest::telemetry::TelemetryConfig::builder()
            .metrics(Arc::new(SharedSpy(Arc::clone(&spy))) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let registry = HandlerRegistry::with_state_and_telemetry(
        vec![],
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    );
    let mut next_event_id = store::load_history_undecoded(&mut conn, parent)
        .await
        .expect("load the parent history")
        .next_event_id;

    autumn_harvest::worker::apply_race_loser_cancellations(
        &mut conn,
        parent,
        &[autumn_harvest::WorkflowCommand::CancelRaceLosers {
            reason: autumn_harvest::context::LoserCancelReason::RaceLoser,
            activities: vec![],
            children: vec![child],
            timers: vec![],
        }],
        &mut next_event_id,
        &registry,
    )
    .await
    .expect("cancel the losing child");

    assert_eq!(state_of(&mut conn, grandchild).await, "FAILED");
    assert_eq!(
        spy.calls_for(&workflow),
        vec![terminal(&workflow, WorkflowStatus::Terminated)]
    );
}
