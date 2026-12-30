#![cfg(feature = "db")]
//! Worker-driven integration tests for cross-type continue-as-new — issue #803.
//!
//! `ctx.continue_as_new_as_type(target, input)` continues an entity run as a
//! *different* registered workflow type with the same logical `workflow_id`.
//! So each lifecycle phase gets its own focused, replay-safe handler instead of
//! one ever-branching function.
//!
//! Coverage map (acceptance criteria from the issue):
//!
//! - **AC2** — the successor's `workflow_name` is the named type; the
//!   `workflow_id`, shard and queue are unchanged.
//! - **AC3** — the transition is recorded on the existing
//!   `WorkflowContinuedAsNew` event via the additive `new_workflow_type` field.
//! - **AC4** — the successor's `execution_timeout` / `sla` / concurrency /
//!   ops-metadata / retry policy come from the **new type's** `WorkflowInfo`.
//!   The #617 chain cap is still carried verbatim. A type change must not be an
//!   escape hatch from a runaway-loop budget.
//! - **AC5** — continuing into an unregistered type fails the predecessor
//!   terminally and creates no successor.
//! - **AC7** — carryover is type-agnostic: unconsumed signals reassign to the
//!   cross-type successor and `last_completion_result` carries forward.
//! - **AC8** — the root-only guard is unchanged: a child cannot cross-type
//!   continue either.
//! - **Success metric** — after a transition, `signal_with_start` naming the
//!   *new* type attaches to the live successor rather than starting a duplicate.
//! - **Issue #1161** — the transition's payload cap is the TARGET type's own
//!   `max_input_bytes`. A target declaring no override falls back to a
//!   tightened fleet-wide floor. A target declaring its own larger override
//!   admits a payload the floor alone would reject.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it, otherwise a testcontainers instance is booted.

use autumn_harvest::schema::harvest_workflow_executions_ext;
use autumn_harvest::table_split::SetExt;
use autumn_harvest::time::sql::ToPgInterval;
use jiff_diesel::ToDiesel;
use std::pin::Pin;
use std::sync::Arc;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::execution::{
    SignalWithStartOutcome, SignalWithStartParams, StartWorkflowParams,
    signal_with_start_workflow_execution, start_or_load_workflow_execution,
};
use autumn_harvest::info::{ActivityHandlerFn, ActivityInfo, WorkflowHandlerFn};
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::schema::{harvest_schedules, harvest_signals, harvest_workflow_executions};
use autumn_harvest::types::{
    ExecutionId, Priority, StartSource, WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
};
use autumn_harvest::worker::{HandlerRegistry, NO_CAPABLE_WORKER_PREFIX};
use autumn_harvest::{ActivityContext, WorkflowContext, WorkflowInfo};
use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use jiff::{SignedDuration, Timestamp};
use uuid::Uuid;

use crate::integration_e2e::{
    build_runtime_worker, build_runtime_worker_with_capability_miss_budget, build_test_pool,
    load_history_from_url, setup_test_database_url_or_env, spawn_test_worker,
    wait_for_execution_state,
};

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

async fn connect(url: &str) -> AsyncPgConnection {
    <AsyncPgConnection as AsyncConnection>::establish(url)
        .await
        .expect("connect")
}

/// Leak a unique `&'static str` so each test owns an isolated workflow-type
/// namespace — the worker registry and several scanners are global.
fn leaked(prefix: &str) -> &'static str {
    Box::leak(format!("{prefix}_{}", Uuid::new_v4().simple()).into_boxed_str())
}

/// Phase 1: graduate into whatever type the input names, under the same
/// `workflow_id`. Parameterizing the target through the *input* (recorded
/// history) keeps the handler deterministic.
fn phase_one<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let target = input
            .get("next_type")
            .and_then(serde_json::Value::as_str)
            .expect("phase_one input must carry next_type")
            .to_string();
        ctx.continue_as_new_as_type(&target, serde_json::json!({"phase": "two"}))
            .await
            .map_err(|e| e.to_string())?;
        unreachable!("continue_as_new_as_type must not resolve");
    })
}

/// Phase 2: a distinct handler that simply records which phase ran.
fn phase_two<'a>(
    _ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::json!({"ran": "phase_two", "input": input})) })
}

/// Phase 2 that parks on a signal, so a test can prove an external
/// `signal_with_start` attaches to the live successor.
fn phase_two_awaits_signal<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let payload = ctx
            .wait_for_signal("upgrade")
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!({"ran": "phase_two", "signal": payload}))
    })
}

/// Phase 1 variant that forwards `input["payload"]` verbatim as the
/// transition's own input. A test can then control the transition
/// payload's size, independently of the fixed `{"phase": "two"}` `phase_one`
/// sends.
fn phase_one_forwarding<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let target = input
            .get("next_type")
            .and_then(serde_json::Value::as_str)
            .expect("phase_one_forwarding input must carry next_type")
            .to_string();
        let payload = input
            .get("payload")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        ctx.continue_as_new_as_type(&target, payload)
            .await
            .map_err(|e| e.to_string())?;
        unreachable!("continue_as_new_as_type must not resolve");
    })
}

fn wf(name: &'static str, handler: WorkflowHandlerFn) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "cross_type_continue_as_new_tests",
        handler,
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

fn registry(infos: Vec<WorkflowInfo>) -> Arc<HandlerRegistry> {
    Arc::new(HandlerRegistry::new(infos, vec![]))
}

fn act_info(name: &'static str, handler: ActivityHandlerFn) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "cross_type_continue_as_new_tests",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: Some("default"),
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler,
        input_schema: None,
        output_schema: None,
    }
}

/// Start a root execution of `workflow_name`/`workflow_id` through the real
/// start path (so the row and its queue task are shaped exactly as production).
async fn start_root(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    input: serde_json::Value,
) -> ExecutionId {
    let params = StartWorkflowParams {
        workflow_name,
        workflow_id,
        exec_id: ExecutionId::new(),
        input: input.into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        memo: None,
        search_attrs: None,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        conflict_policy: WorkflowIdConflictPolicy::Unspecified,
        trace_context: None,
        max_execution_timeout_ceiling: None,
        chain_execution_timeout: None,
        max_workflow_chain_timeout_ceiling: None,
        inherited_chain_deadline_at: None,
        concurrency_key: None,
        concurrency_limit: None,
        concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
        priority: Priority::default(),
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
        start_source: StartSource::Api,
        start_source_ref: None,
        started_by: None,
        fairness_key: None,
        tenant: None,
    };
    start_or_load_workflow_execution(conn, params, None)
        .await
        .expect("start root execution")
        .exec_id
}

/// Address an entity by `(workflow_name, workflow_id)` and deliver a signal.
/// Start a fresh run only if that pair has no live execution. An external
/// caller makes this exact call after a phase transition.
async fn signal_with_start(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    input: serde_json::Value,
    signal_payload: serde_json::Value,
) -> SignalWithStartOutcome {
    let params = SignalWithStartParams {
        workflow_name,
        workflow_id,
        exec_id: ExecutionId::new(),
        input,
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        memo: None,
        search_attrs: None,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        trace_context: None,
        max_execution_timeout_ceiling: None,
        chain_execution_timeout: None,
        max_workflow_chain_timeout_ceiling: None,
        concurrency_key: None,
        concurrency_limit: None,
        concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
        signal_name: "upgrade",
        signal_payload,
        idempotency_key: None,
        max_workflow_input_bytes: 0,
        max_signal_payload_bytes: 0,
        owner: None,
        runbook_url: None,
        severity: None,
        context_headers: None,
        sla: None,
        reject_fresh_if_debounced: false,
        workflow_retry_policy: None,
        max_workflow_attempts_ceiling: None,
        workflow_info: None,
        start_source_override: None,
        start_source_ref_override: None,
        tenant: None,
    };
    signal_with_start_workflow_execution(conn, params)
        .await
        .expect("signal-with-start")
}

async fn load_execution(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> WorkflowExecution {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .expect("load execution")
}

/// Pull the successor id (and the recorded target type) out of a sealed
/// predecessor's history.
async fn recorded_transition(url: &str, predecessor: ExecutionId) -> (ExecutionId, Option<String>) {
    load_history_from_url(url, predecessor)
        .await
        .events
        .iter()
        .find_map(|e| match e {
            WorkflowEvent::WorkflowContinuedAsNew {
                new_exec_id,
                new_workflow_type,
                ..
            } => Some((*new_exec_id, new_workflow_type.clone())),
            _ => None,
        })
        .expect("predecessor history must contain WorkflowContinuedAsNew")
}

/// Open an explicit transaction on `conn` holding `exec_id`'s execution row.
/// A concurrent writer of that row then parks until `COMMIT`. This reproduces
/// a commit-window race deterministically (see `pause_tests`).
///
/// `FOR NO KEY UPDATE`, not `FOR UPDATE`. The worker's seal is an ordinary
/// non-key `UPDATE`, which takes `FOR NO KEY UPDATE`, so it still blocks. A
/// foreign-key check from an insert into `harvest_signals` needs only
/// `FOR KEY SHARE`. `FOR UPDATE` would block it and deadlock this test against
/// its own held lock.
/// Returns the holder's backend pid so [`wait_for_a_blocked_writer`] can
/// require that *this* connection is the blocker.
async fn hold_execution_row_lock(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> i32 {
    #[derive(diesel::QueryableByName)]
    struct Pid {
        #[diesel(sql_type = diesel::sql_types::Integer)]
        pid: i32,
    }
    conn.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query("SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR NO KEY UPDATE")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut *conn)
        .await
        .expect("lock execution row");
    let pid: Pid = diesel::sql_query("SELECT pg_backend_pid() AS pid")
        .get_result(conn)
        .await
        .expect("read holder pid");
    pid.pid
}

/// Block until a backend is genuinely waiting on **`holder`'s** lock. That
/// signals that the worker's persist transaction reached its seal UPDATE. A
/// fixed sleep would be a race in either direction.
///
/// The check is scoped to the holder's pid *and* the current database. An
/// unscoped `cardinality(pg_blocking_pids(pid)) > 0` matches **any** blocked
/// backend on the cluster, such as a concurrent suite on the shared test
/// Postgres. The test would then release the lock before the worker reached the
/// seal and pass vacuously.
async fn wait_for_a_blocked_writer(conn: &mut AsyncPgConnection, holder: i32) {
    #[derive(diesel::QueryableByName)]
    struct Blocked {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    for _ in 0..600 {
        let blocked: Blocked = diesel::sql_query(
            "SELECT count(*) AS n FROM pg_stat_activity \
             WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))",
        )
        .bind::<diesel::sql_types::Integer, _>(holder)
        .get_result(conn)
        .await
        .expect("probe pg_stat_activity");
        if blocked.n > 0 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the worker's persist transaction never blocked on the held row lock");
}

/// Run a worker until `predecessor` seals, then return the successor.
async fn drive_transition(
    url: &str,
    predecessor: ExecutionId,
    reg: Arc<HandlerRegistry>,
    worker_id: &str,
) -> (ExecutionId, Option<String>) {
    let worker = build_runtime_worker(worker_id, 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(url));
    let _sealed = wait_for_execution_state(url, predecessor, "CONTINUED_AS_NEW").await;
    let transition = recorded_transition(url, predecessor).await;
    worker.shutdown();
    handle.await.expect("worker join");
    transition
}

// ---------------------------------------------------------------------------
// AC2 / AC3 — the headline: the successor runs as the NAMED type, same identity
// ---------------------------------------------------------------------------

#[tokio::test]
async fn successor_runs_as_the_named_type_keeping_workflow_id_shard_and_queue() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;
    let before = load_execution(&mut conn, predecessor).await;

    let reg = registry(vec![wf(phase1, phase_one), wf(phase2, phase_two)]);
    let (successor, recorded_type) =
        drive_transition(&url, predecessor, reg, "w-803-identity").await;

    // AC3: the transition is recorded on the existing event.
    assert_eq!(
        recorded_type.as_deref(),
        Some(phase2),
        "the recorded WorkflowContinuedAsNew must name the target type"
    );

    // AC2: the successor IS the new type, under the SAME logical identity.
    let after = load_execution(&mut conn, successor).await;
    assert_eq!(
        after.workflow_name, phase2,
        "successor runs as the new type"
    );
    assert_eq!(
        after.workflow_id, before.workflow_id,
        "the stable workflow_id must survive the transition"
    );
    assert_eq!(after.shard_id, before.shard_id, "same shard");
    assert_eq!(after.queue_name, before.queue_name, "same queue");
    assert_ne!(successor, predecessor, "a fresh execution id");

    // AC2: "its input is the provided payload". `phase_one` hands the
    // transition `{"phase": "two"}`. It must be the successor's input on both
    // the row and its own `WorkflowStarted`.
    let expected_input = serde_json::json!({"phase": "two"});
    assert_eq!(
        after.input, expected_input,
        "the successor's input must be the payload passed to the transition"
    );

    // The successor's history starts clean — that is the point of the feature.
    let succ_history = load_history_from_url(&url, successor).await;
    match succ_history.events.as_slice().first() {
        Some(WorkflowEvent::WorkflowStarted { input, .. }) => assert_eq!(
            input, &expected_input,
            "the successor's WorkflowStarted must carry the provided payload"
        ),
        other => panic!("successor history must begin fresh with WorkflowStarted, got {other:?}"),
    }

    // The predecessor is sealed and released from the active-uniqueness slot.
    assert_eq!(
        load_execution(&mut conn, predecessor).await.state,
        "CONTINUED_AS_NEW"
    );
}

// ---------------------------------------------------------------------------
// AC4 — lifecycle defaults come from the NEW type; the #617 chain cap does not
// ---------------------------------------------------------------------------

#[tokio::test]
async fn successor_resolves_lifecycle_defaults_from_the_new_type() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;

    // Give the PREDECESSOR row lifecycle values that differ from the target
    // type's declared defaults, plus a chain cap to pin the #617 interaction.
    let frozen_chain_deadline = Timestamp::now() + SignedDuration::from_hours(6);
    diesel::update(harvest_workflow_executions::table.find(predecessor.as_uuid()))
        .set((
            harvest_workflow_executions::execution_timeout
                .eq(Some(SignedDuration::from_secs(600)).to_pg_interval()),
            harvest_workflow_executions::sla
                .eq(Some(SignedDuration::from_secs(300)).to_pg_interval()),
            harvest_workflow_executions::owner.eq(Some("growth-team")),
            harvest_workflow_executions::severity.eq(Some("SEV3")),
            SetExt(
                harvest_workflow_executions_ext::chain_execution_timeout
                    .eq(Some(autumn_harvest::time::days(7)).to_pg_interval()),
            ),
            SetExt(
                harvest_workflow_executions_ext::chain_deadline_at
                    .eq(Some(frozen_chain_deadline).to_diesel()),
            ),
        ))
        .execute(&mut conn)
        .await
        .expect("stamp predecessor lifecycle columns");

    // The TARGET type declares its own, different defaults.
    let mut target = wf(phase2, phase_two);
    target.execution_timeout = Some(std::time::Duration::from_secs(7_200));
    target.sla = Some(std::time::Duration::from_mins(30));
    target.owner = Some("billing-team");
    target.severity = Some("SEV1");

    let reg = registry(vec![wf(phase1, phase_one), target]);
    let (successor, _) = drive_transition(&url, predecessor, reg, "w-803-defaults").await;
    let after = load_execution(&mut conn, successor).await;

    assert_eq!(
        after.execution_timeout,
        Some(SignedDuration::from_secs(7_200)),
        "execution_timeout must come from the NEW type (#243), not the predecessor's 600s"
    );
    assert_eq!(
        after.sla,
        Some(SignedDuration::from_secs(1_800)),
        "sla must come from the NEW type (#487), not the predecessor's 300s"
    );
    assert_eq!(
        after.owner.as_deref(),
        Some("billing-team"),
        "ops metadata follows the phase (#372) so alerts page the right team"
    );
    assert_eq!(after.severity.as_deref(), Some("SEV1"));

    // Per-run deadline re-anchored from the NEW type's budget.
    let deadline = after.deadline_at.expect("successor deadline_at");
    assert!(
        deadline > Timestamp::now() + SignedDuration::from_secs(7_000),
        "deadline must re-anchor to now + the new type's 7200s budget, got {deadline}"
    );

    // …but the CHAIN cap is carried verbatim: changing type is NOT an escape
    // hatch from the #617 runaway-loop budget.
    assert_eq!(
        after.chain_execution_timeout,
        Some(autumn_harvest::time::days(7)),
        "chain cap duration carried verbatim across a type change"
    );
    let chain_deadline = after
        .chain_deadline_at
        .expect("successor chain_deadline_at");
    assert!(
        autumn_harvest::time::num_milliseconds(chain_deadline - frozen_chain_deadline).abs()
            < 1_000,
        "chain_deadline_at must be the predecessor's ABSOLUTE value ({frozen_chain_deadline}), \
         not re-anchored — got {chain_deadline}"
    );
}

/// A target type declaring no lifecycle defaults must CLEAR them, not inherit
/// the predecessor's. Otherwise the successor runs under a timeout its own type
/// never declared.
#[tokio::test]
async fn successor_without_declared_defaults_does_not_inherit_the_predecessors() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("churned");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;
    diesel::update(harvest_workflow_executions::table.find(predecessor.as_uuid()))
        .set((
            harvest_workflow_executions::execution_timeout
                .eq(Some(SignedDuration::from_secs(600)).to_pg_interval()),
            harvest_workflow_executions::owner.eq(Some("growth-team")),
        ))
        .execute(&mut conn)
        .await
        .expect("stamp predecessor");

    let reg = registry(vec![wf(phase1, phase_one), wf(phase2, phase_two)]);
    let (successor, _) = drive_transition(&url, predecessor, reg, "w-803-cleared").await;
    let after = load_execution(&mut conn, successor).await;

    assert!(
        after.execution_timeout.is_none(),
        "a target declaring no timeout must not inherit the predecessor's"
    );
    assert!(after.deadline_at.is_none());
    assert!(
        after.owner.is_none(),
        "a target declaring no owner must not inherit the predecessor's"
    );
}

// ---------------------------------------------------------------------------
// Issue #1161 — a cross-type transition's payload cap is the TARGET's own
// ---------------------------------------------------------------------------

/// A target type declaring NO `max_input_bytes` override falls back to a
/// small fleet-wide floor, even though the PREDECESSOR ran under its own
/// larger declared cap. A type change is not an escape hatch from a phase's
/// tightened cap.
#[tokio::test]
async fn a_tightened_target_cap_rejects_an_oversized_transition() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());
    let big_payload = serde_json::json!({"blob": "x".repeat(300)});

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2, "payload": big_payload}),
    )
    .await;

    // Phase 1 declares its OWN large override; phase 2 declares none, so it
    // falls back to the small fleet-wide floor set below.
    let mut source = wf(phase1, phase_one_forwarding);
    source.max_input_bytes = Some(10_000);
    let target = wf(phase2, phase_two);
    let reg = Arc::new(
        HandlerRegistry::new(vec![source, target], vec![])
            .with_payload_caps(10_000, 100, 10_000, 10_000),
    );

    let worker = build_runtime_worker("w-1161-tightened", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, predecessor, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let error = failed
        .error
        .expect("a terminal failure must carry an error");
    assert!(
        error.contains(phase2),
        "the operator message must name the target type, got: {error}"
    );

    let history = load_history_from_url(&url, predecessor).await;
    assert!(
        !history
            .events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. })),
        "a cap-rejected transition may not record a continue-as-new"
    );
    let rows: i64 = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_id.eq(&workflow_id))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count rows");
    assert_eq!(
        rows, 1,
        "no successor may be created when the target's cap rejects the input"
    );
}

// ---------------------------------------------------------------------------
// Issue #1409 — a continue-as-new redirected to a terminal failure must
// still record the cycle's abandoned dispatches. That is the same
// treatment as any other failing cycle (issue #952's synthetic terminal
// pair). Before the fix, the abandoned-dispatch decision was made against
// the ORIGINAL `ContinuedAsNew` outcome, before the worker discovered the
// redirect. So the pair was silently dropped (a `tracing::warn!` only).
// ---------------------------------------------------------------------------

const ABANDONED_ACTIVITY_NAME: &str = "issue_1409_abandoned_activity";

/// Never actually runs -- the dispatch is abandoned in the same cycle it is
/// pushed. Still must be a REGISTERED activity: the fleet capability-miss
/// guard (issue #804) inspects every command in a decision cycle's batch.
/// It checks abandoned dispatches too, before the cycle is allowed to run
/// at all.
fn abandoned_activity_noop(
    _ctx: &ActivityContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send>> {
    Box::pin(async move { Ok(serde_json::json!({"noop": true})) })
}

/// Phase 1 variant that also dispatches an activity in the SAME decision
/// cycle as the transition. Neither branch resolves in a live cycle: the
/// activity parks on its result channel, and `continue_as_new_as_type`
/// parks forever by design. The executor reads this as "no more progress
/// possible" and extracts `ContinuedAsNew` from the pushed commands, leaving
/// the activity dispatch abandoned in the same batch.
fn phase_one_forwarding_with_abandoned_activity<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let target = input
            .get("next_type")
            .and_then(serde_json::Value::as_str)
            .expect("phase_one_forwarding_with_abandoned_activity input must carry next_type")
            .to_string();
        let payload = input
            .get("payload")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        let dispatch =
            ctx.execute_activity_raw(ABANDONED_ACTIVITY_NAME, serde_json::json!({}), "default");
        let transition = ctx.continue_as_new_as_type(&target, payload);
        let _ = futures::join!(dispatch, transition);
        unreachable!("neither branch resolves within a live decision cycle");
    })
}

/// A cross-type transition redirected to a terminal failure by the target's
/// tightened `max_input_bytes` cap must still record the abandoned activity
/// dispatch from the SAME cycle.
#[tokio::test]
async fn a_cap_redirected_transition_still_records_its_abandoned_dispatch() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());
    let big_payload = serde_json::json!({"blob": "x".repeat(300)});

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2, "payload": big_payload}),
    )
    .await;

    // Same shape as `a_tightened_target_cap_rejects_an_oversized_transition`:
    // phase 2 declares no override, so it falls back to the small
    // fleet-wide floor set below.
    let mut source = wf(phase1, phase_one_forwarding_with_abandoned_activity);
    source.max_input_bytes = Some(10_000);
    let target = wf(phase2, phase_two);
    let reg = Arc::new(
        HandlerRegistry::new(
            vec![source, target],
            vec![act_info(ABANDONED_ACTIVITY_NAME, abandoned_activity_noop)],
        )
        .with_payload_caps(10_000, 100, 10_000, 10_000),
    );

    let worker = build_runtime_worker("w-1409-cap-abandoned", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, predecessor, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let error = failed
        .error
        .expect("a terminal failure must carry an error");
    assert!(
        error.contains(phase2),
        "the operator message must name the target type, got: {error}"
    );

    let history = load_history_from_url(&url, predecessor).await;
    assert!(
        !history
            .events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. })),
        "a cap-rejected transition may not record a continue-as-new"
    );
    assert!(
        history.events.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityScheduled { name, .. } if name == ABANDONED_ACTIVITY_NAME
        )),
        "issue #1409: a continue-as-new redirected to a terminal failure must still record \
         the cycle's abandoned activity dispatch, matching issue #952's rule for any other \
         failing cycle; got {:?}",
        history.events
    );
    assert!(
        history.events.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityFailed {
                non_retryable: true,
                ..
            }
        )),
        "the abandoned dispatch must carry its synthetic terminal half of the pair; got {:?}",
        history.events
    );
    assert!(
        matches!(
            history.events.last(),
            Some(WorkflowEvent::WorkflowFailed { .. })
        ),
        "the abandoned-dispatch pair must be appended BEFORE the terminal event, not after \
         (issue #1409's event-id ordering guarantee); got {:?}",
        history.events
    );
}

/// A cap-rejected transition on a SCHEDULED run must increment the
/// schedule's consecutive-failure counter (PR #1399). The
/// predecessor's real outcome is a terminal failure, not a continuation.
/// Leaving the counter untouched would let a schedule whose target
/// deterministically rejects every fire evade failure-based auto-pausing.
#[tokio::test]
async fn a_cap_rejected_transition_increments_the_schedules_failure_counter() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());
    let big_payload = serde_json::json!({"blob": "x".repeat(300)});

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2, "payload": big_payload}),
    )
    .await;

    // This predecessor is a scheduled run: stamp `schedule_id`/`origin` onto
    // it and insert a schedule row with a failure limit, exactly like a real
    // scheduler-fired execution.
    let schedule_id = Uuid::new_v4();
    diesel::insert_into(harvest_schedules::table)
        .values((
            harvest_schedules::dsl::id.eq(schedule_id),
            harvest_schedules::dsl::workflow_name.eq(phase1),
            harvest_schedules::dsl::schedule_expr.eq("interval:60"),
            harvest_schedules::dsl::timezone.eq("UTC"),
            harvest_schedules::dsl::catchup.eq(false),
            harvest_schedules::dsl::max_active_runs.eq(10),
            harvest_schedules::dsl::is_paused.eq(false),
            harvest_schedules::dsl::next_run_at
                .eq((Timestamp::now() - SignedDuration::from_secs(5)).to_diesel()),
            harvest_schedules::dsl::jitter_secs.eq(0_i64),
            harvest_schedules::dsl::overlap_policy.eq("skip"),
            harvest_schedules::dsl::buffered_runs.eq(serde_json::json!([])),
            harvest_schedules::dsl::buffer_all_max.eq(100),
            harvest_schedules::dsl::skip_policy.eq("skip"),
            harvest_schedules::dsl::consecutive_failure_limit.eq(3),
        ))
        .execute(&mut conn)
        .await
        .expect("insert schedule");
    diesel::update(harvest_workflow_executions::table.find(predecessor.as_uuid()))
        .set((
            harvest_workflow_executions::schedule_id.eq(Some(schedule_id)),
            SetExt(harvest_workflow_executions_ext::origin.eq(Some("scheduled"))),
        ))
        .execute(&mut conn)
        .await
        .expect("stamp schedule lineage");

    // Phase 2 declares no override, so it falls back to the small fleet-wide
    // floor — the same tightened-cap shape as the sibling test above.
    let source = wf(phase1, phase_one_forwarding);
    let target = wf(phase2, phase_two);
    let reg = Arc::new(
        HandlerRegistry::new(vec![source, target], vec![])
            .with_payload_caps(10_000, 100, 10_000, 10_000),
    );

    let worker = build_runtime_worker("w-1161-schedule-counter", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    wait_for_execution_state(&url, predecessor, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let consecutive_failure_count: i32 = harvest_schedules::table
        .find(schedule_id)
        .select(harvest_schedules::dsl::consecutive_failure_count)
        .first(&mut conn)
        .await
        .expect("load schedule");
    assert_eq!(
        consecutive_failure_count, 1,
        "a cap-rejected transition on a scheduled run must count as a schedule failure, \
         not be silently left uncounted as a successful continuation"
    );
}

/// A target type declaring a LARGER `max_input_bytes` than the fleet-wide
/// floor must honour that widened cap. A transition the floor alone would
/// reject must succeed when the target's own declared cap covers it.
#[tokio::test]
async fn a_widened_target_cap_admits_a_transition_the_floor_alone_would_reject() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());
    let big_payload = serde_json::json!({"blob": "x".repeat(300)});

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2, "payload": big_payload.clone()}),
    )
    .await;

    let mut target = wf(phase2, phase_two);
    target.max_input_bytes = Some(10_000);
    let reg = Arc::new(
        HandlerRegistry::new(vec![wf(phase1, phase_one_forwarding), target], vec![])
            .with_payload_caps(100, 100, 100, 100),
    );
    // `with_payload_caps`'s 2nd argument is the fleet-wide workflow-input
    // floor. 100 bytes is comfortably below the 300-byte transition payload.
    // Only the target's own 10,000-byte override can admit it.

    let (successor, _) = drive_transition(&url, predecessor, reg, "w-1161-widened").await;
    let after = load_execution(&mut conn, successor).await;

    assert_eq!(
        after.workflow_name, phase2,
        "the widened-cap transition must succeed and land on the target type"
    );
    assert_eq!(
        after.input, big_payload,
        "the successor's input must be the full, uncapped-by-the-floor payload"
    );
}

// ---------------------------------------------------------------------------
// AC2 — the successor's uniqueness slot
//
// A cross-type successor takes a DIFFERENT `(workflow_name, workflow_id)` slot
// than the predecessor, and sealing the predecessor does not free it. The two
// cases that slot can be in are pinned here end-to-end.
// ---------------------------------------------------------------------------

/// Park a prior run of the target type on the same `workflow_id` in `state`,
/// with no task-queue row. It is a stable slot occupant that the worker never
/// claims or transitions.
async fn park_occupant(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    state: &str,
) -> ExecutionId {
    let occupant = start_root(conn, workflow_name, workflow_id, serde_json::json!({})).await;
    diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
        .bind::<diesel::sql_types::Uuid, _>(occupant.as_uuid())
        .execute(conn)
        .await
        .expect("detach the occupant from the queue");
    let completed_at = autumn_harvest::erase::is_terminal_state(state).then(Timestamp::now);
    diesel::update(harvest_workflow_executions::table.find(occupant.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq(state),
            harvest_workflow_executions::completed_at.eq(completed_at.to_diesel()),
        ))
        .execute(conn)
        .await
        .expect("park the occupant");
    occupant
}

/// A terminal prior run of the target phase (the win-back shape
/// `churned -> trial -> churned`) still *occupies* the successor's uniqueness
/// slot. The partial index excludes only `CONTINUED_AS_NEW` / `TERMINATED`.
/// The transition is REJECTED; it does not release the slot.
///
/// An earlier cut released the slot by re-stating that run `CONTINUED_AS_NEW`.
/// PR #1159 showed that is unsafe:
///
/// - `CONTINUED_AS_NEW` reads as a *link*, so `await_external_workflow` (#757)
///   on the old id parks forever.
/// - For the same reason, `/result` (#527) stops reporting its outcome.
/// - A schedule-attributed run dropped out of #488 carryover rolls an
///   incremental cursor backward. The re-run path in `execution.rs` spells out
///   that rule.
///
/// A terminal run is a durable record that callers may hold an id for, so this
/// path does not rewrite it. The operator resets or erases it, or continues
/// under a different `workflow_id`.
#[tokio::test]
async fn a_terminal_prior_run_of_the_target_type_blocks_the_transition() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("churned");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    // The entity churned once before, was won back, and is now churning again.
    let occupant = park_occupant(&mut conn, phase2, &workflow_id, "COMPLETED").await;
    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;

    let reg = registry(vec![wf(phase1, phase_one), wf(phase2, phase_two)]);
    let worker = build_runtime_worker("w-803-slot-terminal", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, predecessor, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let error = failed
        .error
        .expect("a terminal failure must carry an error");
    assert!(
        error.contains(&occupant.to_string()) && error.contains(phase2),
        "the failure must name the blocking execution and the target type, got {error}"
    );

    // No continue-as-new recorded.
    let history = load_history_from_url(&url, predecessor).await;
    assert!(
        !history
            .events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. })),
        "a blocked transition may not record a continue-as-new"
    );

    // The occupant's recorded outcome is UNTOUCHED — the whole point.
    let untouched = load_execution(&mut conn, occupant).await;
    assert_eq!(
        untouched.state, "COMPLETED",
        "a terminal run's recorded outcome must never be rewritten to make room"
    );

    // And no successor was created.
    let rows: i64 = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_id.eq(&workflow_id))
        .filter(harvest_workflow_executions::workflow_name.eq(phase2))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count rows of the target type");
    assert_eq!(
        rows, 1,
        "only the pre-existing occupant may exist; no successor was created"
    );
}

/// A stored DAG name resolves to the `harvest_stored_dag` handler, but the
/// successor row keeps the full type. So the slot check reads the full type.
/// A prior run of that name blocks the transition with a clear failure.
#[tokio::test]
async fn a_prior_run_of_a_stored_dag_name_blocks_the_transition() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("stored_dag_feeder");
    let target = format!("harvest_stored_dag@nightly_{}", Uuid::new_v4().simple());
    let workflow_id = format!("sd-{}", Uuid::new_v4().simple());

    let occupant = park_occupant(&mut conn, &target, &workflow_id, "COMPLETED").await;
    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": target}),
    )
    .await;

    let reg = registry(vec![
        wf(phase1, phase_one),
        wf("harvest_stored_dag", phase_two),
    ]);
    let worker = build_runtime_worker("w-stored-dag-slot", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, predecessor, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let error = failed
        .error
        .expect("a terminal failure must carry an error");
    assert!(
        error.contains(&occupant.to_string()) && error.contains(&target),
        "the failure must name the blocking run and the stored DAG type, got {error}"
    );
}

/// A reconciled `MIGRATED` seal of the target type must free the successor
/// slot (issue #1317 review). `resolve_successor_slot` used to order a
/// released seal behind a live occupant rather than excluding it. A *sole*
/// reconciled seal therefore still read as an occupant.
/// `classify_successor_slot` terminally failed the predecessor even though
/// the widened active-uniqueness index no longer counts the seal as taken.
#[tokio::test]
async fn a_reconciled_migrated_occupant_of_the_target_type_frees_the_slot() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    // A prior run of the target type was rebalanced elsewhere. Its live
    // copy has since finished — the reconciler already marked this seal
    // `migrated_run_terminal_at`, so it no longer occupies the key.
    let seal = start_root(&mut conn, phase2, &workflow_id, serde_json::json!({})).await;
    diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
        .bind::<diesel::sql_types::Uuid, _>(seal.as_uuid())
        .execute(&mut conn)
        .await
        .expect("detach the seal from the queue");
    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
           SET state = 'MIGRATED', migrated_to_shard = 9, migrated_at = now(), \
               migrated_run_terminal_at = now() \
         WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(seal.as_uuid())
    .execute(&mut conn)
    .await
    .expect("park the reconciled seal");

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;

    let reg = registry(vec![wf(phase1, phase_one), wf(phase2, phase_two)]);
    let (successor, recorded_type) =
        drive_transition(&url, predecessor, reg, "w-1317-slot-reconciled-seal").await;

    assert_eq!(
        recorded_type.as_deref(),
        Some(phase2),
        "the transition must succeed rather than fail the predecessor"
    );
    assert_ne!(
        successor, seal,
        "the successor must be a fresh execution, not the seal"
    );
    let successor_row = load_execution(&mut conn, successor).await;
    assert_eq!(successor_row.workflow_name, phase2);
    // `phase_two` does no parking, so it may already be COMPLETED by the
    // time this reads back. The relevant fact is that it started at all
    // (not "FAILED", the outcome a blocked slot would have produced).
    assert_ne!(successor_row.state, "FAILED");

    // The seal itself is untouched: it is not the run and must never be
    // rewritten to make room.
    let seal_row = load_execution(&mut conn, seal).await;
    assert_eq!(
        seal_row.state, "MIGRATED",
        "the reconciled seal's state must stay MIGRATED"
    );
}

/// Naming the run's OWN type is a supported request. Unlike the legacy
/// `continue_as_new`, it re-resolves *that type's* declared defaults. The
/// natural typed form `continue_as_new_as(&own_info(), input)` produces it. The
/// predecessor occupies the very slot it is about to vacate, so the occupant
/// check must not read it as blocking itself.
#[tokio::test]
async fn naming_the_current_type_continues_normally_instead_of_self_blocking() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase = leaked("trial_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    // `phase_one` continues into whatever `next_type` names — here, itself.
    let predecessor = start_root(
        &mut conn,
        phase,
        &workflow_id,
        serde_json::json!({"next_type": phase}),
    )
    .await;
    diesel::update(harvest_workflow_executions::table.find(predecessor.as_uuid()))
        .set(
            harvest_workflow_executions::execution_timeout
                .eq(Some(SignedDuration::from_secs(600)).to_pg_interval()),
        )
        .execute(&mut conn)
        .await
        .expect("stamp a per-start override the type never declared");

    // Register the type WITHOUT the successor handler looping forever: the
    // successor's input is `{"phase": "two"}`, which `phase_one` would reject,
    // so drive only the transition and stop.
    let reg = registry(vec![wf(phase, phase_one)]);
    let (successor, recorded_type) = drive_transition(&url, predecessor, reg, "w-803-self").await;

    assert_eq!(
        recorded_type.as_deref(),
        Some(phase),
        "naming the current type must still be recorded — it is not normalized away"
    );
    let after = load_execution(&mut conn, successor).await;
    assert_eq!(after.workflow_name, phase);
    assert_eq!(after.workflow_id, workflow_id);
    assert!(
        matches!(after.state.as_str(), "RUNNING" | "FAILED" | "COMPLETED"),
        "the successor must exist and be dispatchable, got {}",
        after.state
    );
    assert!(
        after.execution_timeout.is_none(),
        "naming a type explicitly asks for THAT type's declared defaults, so a \
         per-start override the type never declared is not carried"
    );

    let predecessor_row = load_execution(&mut conn, predecessor).await;
    assert_eq!(
        predecessor_row.state, "CONTINUED_AS_NEW",
        "the predecessor must seal normally, never fail as its own blocker"
    );
    assert!(
        predecessor_row.error.is_none(),
        "a self-named target must not be reported as a live-occupant collision"
    );
}

/// A *live* run of the target type already owns `(target, workflow_id)`.
/// Harvest admits exactly one active run per pair. So the transition must fail
/// the predecessor terminally with an actionable message. It must never cancel
/// the bystander or leave a half-written successor.
#[tokio::test]
async fn a_live_run_of_the_target_type_blocks_the_transition_terminally() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let occupant = park_occupant(&mut conn, phase2, &workflow_id, "RUNNING").await;
    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;

    let reg = registry(vec![wf(phase1, phase_one), wf(phase2, phase_two)]);
    let worker = build_runtime_worker("w-803-slot-live", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, predecessor, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let error = failed
        .error
        .expect("a terminal failure must carry an error");
    assert!(
        error.contains(phase2) && error.contains("already has a live execution"),
        "the operator message must name the target phase and the collision, got: {error}"
    );

    // No continue-as-new recorded, and the bystander is untouched.
    let history = load_history_from_url(&url, predecessor).await;
    assert!(
        !history
            .events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. })),
        "a blocked transition may not record a continue-as-new"
    );
    assert_eq!(
        load_execution(&mut conn, occupant).await.state,
        "RUNNING",
        "the live occupant is a bystander — the transition must not cancel or seal it"
    );

    // Only the failed predecessor and the untouched occupant exist.
    let rows: i64 = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_id.eq(&workflow_id))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count rows");
    assert_eq!(rows, 2, "no successor may be created for a blocked slot");
}

// ---------------------------------------------------------------------------
// AC5 — an unregistered target fails terminally and creates NO successor
// ---------------------------------------------------------------------------

/// Issue #804 reclassified the *first* claim by a worker lacking the target
/// handler. That worker no longer seals the predecessor at once. It RELEASES
/// the task so a capable peer can run the transition. This is the canonical
/// rolling-deploy shape: the old pod runs the source phase, and only the new
/// peer registers the target phase. See
/// `capability_miss_tests::cross_type_continue_as_new_missing_target_is_released_for_a_capable_peer`.
///
/// #803's AC5 still holds, and this test pins it. With **no** capable peer, the
/// release is bounded. Once the budget is spent, the predecessor fails
/// terminally with a `no_capable_worker:` reason naming the missing type. **No**
/// successor row is ever created. The budget is 1, so the escalation lands
/// inside the default wait and does not pay the default 31s of backoff dwell.
///
/// "No capable peer" has to be true of the *registry*, not just of this test's
/// intent. `live_workers_on_queue_query` selects on heartbeat freshness alone.
/// A `Draining` worker is a rollback away from being capable, so excluding it
/// could fabricate an escalation. Every worker this module runs shares the
/// `default` queue. So a sibling test's worker stays "live" for the whole
/// freshness window after it stops. That is far longer than the
/// gap between two tests. The worker reads as an untried peer that may hold the
/// handler, which correctly *withholds* the escalation bound (issue #804).
/// In production those pods are gone and age out on their own. Here the shared
/// database keeps their last heartbeat. So the test clears the fleet
/// explicitly, to leave the single incapable worker it is written for.
#[tokio::test]
async fn continuing_into_an_unregistered_type_fails_terminally_without_a_successor() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let missing = leaked("never_registered");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": missing}),
    )
    .await;

    // Retire the stopped workers of sibling tests (see the doc comment). Safe
    // under the suite's `--test-threads=1`: every one of them has already been
    // shut down and joined.
    conn.batch_execute("DELETE FROM harvest_workers")
        .await
        .expect("clear the ghost fleet");

    // Deliberately register ONLY phase 1.
    let reg = registry(vec![wf(phase1, phase_one)]);
    let worker = build_runtime_worker_with_capability_miss_budget(
        "w-803-unregistered",
        2,
        1,
        reg,
        // One release to a (nonexistent) peer, then escalate.
        1,
    );
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, predecessor, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let error = failed
        .error
        .expect("a terminal failure must carry an error");
    assert!(
        error.starts_with(NO_CAPABLE_WORKER_PREFIX) && error.contains(missing),
        "the operator message must be the bounded-release escalation and must \
         name the missing type, got: {error}"
    );

    // A terminal `WorkflowFailed` event, never a silent no-op.
    let history = load_history_from_url(&url, predecessor).await;
    assert!(
        history
            .events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "the predecessor must be sealed with WorkflowFailed"
    );
    assert!(
        !history
            .events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. })),
        "no continue-as-new may be recorded when the target is unregistered"
    );

    // …and crucially, NO successor row exists under this workflow_id.
    let rows: i64 = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_id.eq(&workflow_id))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count rows");
    assert_eq!(
        rows, 1,
        "only the failed predecessor may exist — an undispatchable successor \
         must never be created"
    );
}

// ---------------------------------------------------------------------------
// AC7 — carryover is type-agnostic
// ---------------------------------------------------------------------------

/// The code that copies scheduled carryover (#488) and schedule lineage (#534)
/// onto the successor never consults the workflow type. So they must survive a
/// *cross-type* transition byte-for-byte.
#[tokio::test]
async fn scheduled_carryover_and_lineage_survive_a_type_change() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;

    let carried = stamp_type_agnostic_carryover(&mut conn, predecessor).await;
    let (schedule_id, slot) = (carried.schedule_id, carried.slot);

    let reg = registry(vec![wf(phase1, phase_one), wf(phase2, phase_two)]);
    let (successor, _) = drive_transition(&url, predecessor, reg, "w-803-carryover").await;

    // The frozen carryover value (#488) rode across the type change.
    let succ_history = load_history_from_url(&url, successor).await;
    match succ_history.events.as_slice().first() {
        Some(WorkflowEvent::WorkflowStarted {
            last_completion_result,
            ..
        }) => assert_eq!(
            last_completion_result.as_ref(),
            Some(&serde_json::json!({"rows": 41})),
            "last_completion_result must carry across a type change"
        ),
        other => panic!("expected WorkflowStarted first, got {other:?}"),
    }

    // …and so did schedule lineage (#534): the continuation is still the same
    // logical scheduled run, in the same slot, even under a new type.
    let after = load_execution(&mut conn, successor).await;
    assert_eq!(
        after.schedule_id,
        Some(schedule_id),
        "schedule lineage must survive a type change"
    );
    assert_eq!(
        after.scheduled_for.map(jiff::Timestamp::as_millisecond),
        Some(slot.as_millisecond()),
        "the logical slot must survive a type change"
    );

    // AC7 in full: every remaining type-agnostic column is byte-identical.
    assert_eq!(
        after.memo,
        Some(carried.memo),
        "memo must carry across a type change"
    );
    assert_eq!(
        after.search_attrs,
        Some(carried.search_attrs),
        "search attributes must carry across a type change (AC7 names them)"
    );
    assert_eq!(
        after.context_headers,
        Some(carried.headers),
        "context headers must carry across a type change"
    );
    assert_eq!(
        after.completion_callbacks,
        Some(carried.callbacks),
        "completion callbacks (#605) must carry across a type change"
    );
    assert_eq!(
        after.assigned_build_id.as_deref(),
        Some("build-2026.08.1"),
        "the assigned build id (#171) must carry — otherwise an incompatible \
         worker could claim the successor"
    );

    // Chain identity (#701): the successor points back at the predecessor and
    // the chain still names its original head.
    assert_eq!(
        after.continued_from_exec_id,
        Some(predecessor.as_uuid()),
        "the successor must link back to the run it continued"
    );
    assert_eq!(
        after.first_exec_id,
        Some(predecessor.as_uuid()),
        "a first transition makes the predecessor the chain head"
    );
}

/// A signal that lands **while the transitioning task is committing** moves to
/// the successor. It is not stranded on the sealed predecessor. The
/// `consumed = false` reassignment in `persist_workflow_continue_as_new` does
/// this. It is unconditional and so type-agnostic.
///
/// Only in that window is a signal genuinely unconsumed at transition time.
/// Every workflow-task pickup ingests all pending signals into history first
/// (`ingest_due_timers_and_signals` marks them `consumed`). The test
/// reproduces the window with the row-lock choreography. It holds `FOR UPDATE`
/// on the predecessor, so the worker's persist transaction blocks on its seal
/// UPDATE. It inserts the signal, then releases the lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_landing_mid_transition_reassigns_to_the_cross_type_successor() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let mut lock_conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;

    // Hold the predecessor's row so the worker's persist transaction parks on
    // its seal UPDATE, *after* ingest has already run and found nothing pending.
    let holder_pid = hold_execution_row_lock(&mut lock_conn, predecessor).await;

    let reg = registry(vec![wf(phase1, phase_one), wf(phase2, phase_two)]);
    let worker = build_runtime_worker("w-803-midflight-signal", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    wait_for_a_blocked_writer(&mut conn, holder_pid).await;

    // The signal arrives in the window the reassignment exists for. The test
    // inserts it directly, not through `send_signal`. Its target validation
    // (issue #753) takes the execution row `FOR UPDATE`. It would queue behind
    // the lock this test holds and deadlock. The row shape is what matters here:
    // an unconsumed signal against the predecessor.
    diesel::sql_query(
        "INSERT INTO harvest_signals (id, workflow_exec_id, signal_name, payload, consumed) \
         VALUES ($1, $2, 'late_arrival', '{\"n\": 1}'::jsonb, false)",
    )
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Uuid, _>(predecessor.as_uuid())
    .execute(&mut conn)
    .await
    .expect("queue an unconsumed signal mid-transition");

    lock_conn
        .batch_execute("COMMIT")
        .await
        .expect("release the row lock");

    let _sealed = wait_for_execution_state(&url, predecessor, "CONTINUED_AS_NEW").await;
    let (successor, _) = recorded_transition(&url, predecessor).await;
    worker.shutdown();
    handle.await.expect("worker join");

    let reassigned: i64 = harvest_signals::table
        .filter(harvest_signals::workflow_exec_id.eq(successor.as_uuid()))
        .filter(harvest_signals::signal_name.eq("late_arrival"))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count signals");
    assert_eq!(
        reassigned, 1,
        "a signal landing mid-transition must follow the entity into the new \
         phase, not be stranded on the sealed predecessor"
    );
    let stranded: i64 = harvest_signals::table
        .filter(harvest_signals::workflow_exec_id.eq(predecessor.as_uuid()))
        .filter(harvest_signals::consumed.eq(false))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count stranded signals");
    assert_eq!(
        stranded, 0,
        "nothing may be left unconsumed on the predecessor"
    );
}

// ---------------------------------------------------------------------------
// Success metric — an external signal-with-start attaches to the LIVE successor
// ---------------------------------------------------------------------------

#[tokio::test]
async fn signal_with_start_naming_the_new_type_attaches_to_the_live_successor() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;

    let reg = registry(vec![
        wf(phase1, phase_one),
        wf(phase2, phase_two_awaits_signal),
    ]);
    let worker = build_runtime_worker("w-803-sws", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let _sealed = wait_for_execution_state(&url, predecessor, "CONTINUED_AS_NEW").await;
    let (successor, _) = recorded_transition(&url, predecessor).await;

    // The entity is now live as `phase2`. An external caller addressing it by
    // the CURRENT phase type + the stable workflow_id attaches to that run —
    // it does not start a duplicate.
    let outcome = signal_with_start(
        &mut conn,
        phase2,
        &workflow_id,
        serde_json::json!({"phase": "two"}),
        serde_json::json!({"plan": "enterprise"}),
    )
    .await;

    assert!(
        !outcome.started_fresh,
        "signal_with_start must ATTACH to the live successor, not start a duplicate"
    );
    assert_eq!(
        outcome.exec_id, successor,
        "it must attach to the exact successor the transition created"
    );

    // The signal unblocks the successor, proving the attachment is live.
    let done = wait_for_execution_state(&url, successor, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let output = done.output.expect("successor output");
    assert_eq!(output["signal"]["plan"], "enterprise");
}

/// The documented **addressing consequence**: harvest's active-run identity is
/// `(workflow_name, workflow_id)`. A caller that names the OLD type after a
/// transition starts a *fresh* run of that old type. It coexists with the live
/// successor, because the two occupy different uniqueness slots. This test
/// makes the contract explicit.
#[tokio::test]
async fn signal_with_start_naming_the_old_type_starts_a_separate_run() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;

    let reg = registry(vec![
        wf(phase1, phase_one),
        wf(phase2, phase_two_awaits_signal),
    ]);
    let worker = build_runtime_worker("w-803-old-name", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let _sealed = wait_for_execution_state(&url, predecessor, "CONTINUED_AS_NEW").await;
    let (successor, _) = recorded_transition(&url, predecessor).await;
    worker.shutdown();
    handle.await.expect("worker join");

    let outcome = signal_with_start(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
        serde_json::json!({}),
    )
    .await;

    assert!(
        outcome.started_fresh,
        "the old type's uniqueness slot was released by the transition, so a \
         caller naming it starts a fresh run"
    );
    assert_ne!(
        outcome.exec_id, successor,
        "that fresh run is NOT the live successor — address the entity by its \
         current phase type"
    );
}

// ---------------------------------------------------------------------------
// AC8 — root-only guard unchanged for the cross-type call too
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_child_workflow_cannot_cross_type_continue_either() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let child_type = leaked("child_phase_one");
    let target = leaked("child_phase_two");
    let workflow_id = format!("child-{}", Uuid::new_v4().simple());

    // A root row to parent the child, then the child itself.
    let parent = start_root(
        &mut conn,
        leaked("parent_holder"),
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({}),
    )
    .await;
    let child = start_root(
        &mut conn,
        child_type,
        &workflow_id,
        serde_json::json!({"next_type": target}),
    )
    .await;
    diesel::update(harvest_workflow_executions::table.find(child.as_uuid()))
        .set(harvest_workflow_executions::parent_id.eq(Some(parent.as_uuid())))
        .execute(&mut conn)
        .await
        .expect("reparent the child");

    let reg = registry(vec![wf(child_type, phase_one), wf(target, phase_two)]);
    let worker = build_runtime_worker("w-803-child", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, child, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    assert!(
        failed
            .error
            .as_deref()
            .is_some_and(|e| e.contains("child workflows")),
        "the root-only guard must still reject a cross-type continuation, got {:?}",
        failed.error
    );
}

/// Issue #1409: the root-only guard is one of several internal paths that
/// can redirect a `ContinuedAsNew` outcome to a terminal failure. It has the
/// most distinct control flow of the four: an early `parent_id.is_some()`
/// check, ahead of `check_continue_as_new_type`'s machinery, with its own
/// `persist_child_workflow_failure` write. A child that also abandons an
/// activity dispatch in the same cycle must still get issue #952's synthetic
/// terminal pair. That matches the target-cap and quota-key redirects.
#[tokio::test]
async fn a_child_workflow_rejected_continue_as_new_still_records_its_abandoned_dispatch() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let child_type = leaked("child_abandoned_phase_one");
    let target = leaked("child_abandoned_phase_two");
    let workflow_id = format!("child-{}", Uuid::new_v4().simple());

    let parent = start_root(
        &mut conn,
        leaked("parent_holder_abandoned"),
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({}),
    )
    .await;
    let child = start_root(
        &mut conn,
        child_type,
        &workflow_id,
        serde_json::json!({"next_type": target}),
    )
    .await;
    diesel::update(harvest_workflow_executions::table.find(child.as_uuid()))
        .set(harvest_workflow_executions::parent_id.eq(Some(parent.as_uuid())))
        .execute(&mut conn)
        .await
        .expect("reparent the child");

    let reg = Arc::new(HandlerRegistry::new(
        vec![
            wf(child_type, phase_one_forwarding_with_abandoned_activity),
            wf(target, phase_two),
        ],
        vec![act_info(ABANDONED_ACTIVITY_NAME, abandoned_activity_noop)],
    ));
    let worker = build_runtime_worker("w-1409-child-abandoned", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, child, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    assert!(
        failed
            .error
            .as_deref()
            .is_some_and(|e| e.contains("child workflows")),
        "the root-only guard must still reject a cross-type continuation, got {:?}",
        failed.error
    );

    let history = load_history_from_url(&url, child).await;
    assert!(
        !history
            .events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. })),
        "a rejected continuation may not record a continue-as-new"
    );
    assert!(
        history.events.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityScheduled { name, .. } if name == ABANDONED_ACTIVITY_NAME
        )),
        "issue #1409: a child's continue-as-new rejected by the root-only guard must still \
         record the cycle's abandoned activity dispatch; got {:?}",
        history.events
    );
    assert!(
        history.events.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityFailed {
                non_retryable: true,
                ..
            }
        )),
        "the abandoned dispatch must carry its synthetic terminal half of the pair; got {:?}",
        history.events
    );
    assert!(
        matches!(
            history.events.last(),
            Some(WorkflowEvent::WorkflowFailed { .. })
        ),
        "the abandoned-dispatch pair must be appended BEFORE the terminal event, not after \
         (issue #1409's event-id ordering guarantee); got {:?}",
        history.events
    );
}

/// Concurrency (#247) is re-resolved against the TARGET type's policy. A target
/// declaring none must clear the predecessor's key. A policy of a different
/// type must not keep governing the successor.
#[tokio::test]
async fn successor_concurrency_key_is_resolved_from_the_new_type() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("trial_subscription");
    let phase2 = leaked("paid_subscription");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2, "tenant_id": "acme"}),
    )
    .await;
    // Predecessor's task carries a key from phase 1's policy.
    diesel::sql_query(
        "UPDATE harvest_task_queue SET concurrency_key = 'trial:acme', concurrency_cap = 3 \
         WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(predecessor.as_uuid())
    .execute(&mut conn)
    .await
    .expect("stamp predecessor task concurrency");

    // Phase 2 declares its OWN policy over a different field.
    let mut target = wf(phase2, phase_two);
    target.concurrency = Some(autumn_harvest::concurrency::ConcurrencyPolicy::new(
        "phase", 7,
    ));

    let reg = registry(vec![wf(phase1, phase_one), target]);
    let (successor, _) = drive_transition(&url, predecessor, reg, "w-803-concurrency").await;

    let keys: TaskKeys = diesel::sql_query(
        "SELECT concurrency_key, concurrency_cap FROM harvest_task_queue WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
    .get_result(&mut conn)
    .await
    .expect("load successor task");

    assert_eq!(
        keys.concurrency_key.as_deref(),
        Some("two"),
        "the key must be re-resolved from the NEW type's policy against the new \
         input, not carried from the predecessor's task"
    );
    assert_eq!(keys.concurrency_cap, Some(7));
}

/// A same-type `continue_as_new` still behaves exactly as before (AC1). The
/// successor keeps the predecessor's name and carries its lifecycle columns
/// verbatim. That includes an execution timeout the type never declared.
#[tokio::test]
async fn same_type_continue_as_new_is_unchanged() {
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let name = leaked("legacy_loop");
    let workflow_id = format!("loop-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        name,
        &workflow_id,
        serde_json::json!({"phase": "one"}),
    )
    .await;
    // A per-start override the TYPE never declares — it must be carried
    // verbatim, which is exactly what distinguishes the same-type path.
    diesel::update(harvest_workflow_executions::table.find(predecessor.as_uuid()))
        .set((
            harvest_workflow_executions::execution_timeout
                .eq(Some(SignedDuration::from_secs(900)).to_pg_interval()),
            harvest_workflow_executions::owner.eq(Some("growth-team")),
        ))
        .execute(&mut conn)
        .await
        .expect("stamp predecessor");

    let reg = registry(vec![wf(name, same_type_loop)]);
    let (successor, recorded_type) =
        drive_transition(&url, predecessor, reg, "w-803-same-type").await;

    assert!(
        recorded_type.is_none(),
        "a same-type continuation records no target type (AC1/AC3)"
    );
    let after = load_execution(&mut conn, successor).await;
    assert_eq!(after.workflow_name, name);
    assert_eq!(
        after.execution_timeout,
        Some(SignedDuration::from_secs(900)),
        "the per-start override must still be carried verbatim"
    );
    assert_eq!(after.owner.as_deref(), Some("growth-team"));
}

/// Silence the unused-import lint when only a subset of the suite compiles.
#[allow(dead_code)]
const fn _unused(_p: Priority, _c: WorkflowIdConflictPolicy) {}

fn same_type_loop<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        if input.get("phase").and_then(serde_json::Value::as_str) == Some("one") {
            ctx.continue_as_new(serde_json::json!({"phase": "two"}))
                .await
                .map_err(|e| e.to_string())?;
            unreachable!("continue_as_new must not resolve");
        }
        Ok(input)
    })
}

/// The type-agnostic columns stamped onto a predecessor by
/// [`stamp_type_agnostic_carryover`], so the assertions can compare against the
/// exact values written.
struct CarriedColumns {
    schedule_id: Uuid,
    slot: jiff::Timestamp,
    memo: serde_json::Value,
    search_attrs: serde_json::Value,
    headers: serde_json::Value,
    callbacks: serde_json::Value,
}

/// Freeze a carryover value onto the predecessor's `WorkflowStarted` and stamp
/// every type-agnostic column a cross-type transition must copy verbatim.
///
/// These lines were *moved* by the #803 diff (the row literal was restructured
/// around the new `defaults` struct), so "unchanged code" is not a defence.
/// `assigned_build_id` is load-bearing in particular: a successor that lost it
/// could be claimed by an incompatible worker (#171).
async fn stamp_type_agnostic_carryover(
    conn: &mut AsyncPgConnection,
    predecessor: ExecutionId,
) -> CarriedColumns {
    let carried = CarriedColumns {
        schedule_id: Uuid::new_v4(),
        slot: Timestamp::now() - SignedDuration::from_mins(5),
        memo: serde_json::json!({"tier": "trial"}),
        search_attrs: serde_json::json!({"customer": "acme", "region": "eu"}),
        headers: serde_json::json!({"traceparent": "00-abc-def-01"}),
        callbacks: serde_json::json!([{"url": "https://example.test/hook"}]),
    };
    autumn_harvest::append_only::with_guard_off(&mut *conn, async |c| {
        diesel::sql_query(
            "UPDATE harvest_events \
             SET event_data = jsonb_set(event_data, '{data,last_completion_result}', '{\"rows\": 41}') \
             WHERE workflow_exec_id = $1 AND event_id = 0",
        )
        .bind::<diesel::sql_types::Uuid, _>(predecessor.as_uuid())
        .execute(c)
        .await
    })
    .await
    .expect("stamp carryover");
    diesel::update(harvest_workflow_executions::table.find(predecessor.as_uuid()))
        .set((
            harvest_workflow_executions::schedule_id.eq(Some(carried.schedule_id)),
            SetExt(
                harvest_workflow_executions_ext::scheduled_for.eq(Some(carried.slot).to_diesel()),
            ),
            SetExt(harvest_workflow_executions_ext::memo.eq(Some(carried.memo.clone()))),
            harvest_workflow_executions::search_attrs.eq(Some(carried.search_attrs.clone())),
            SetExt(
                harvest_workflow_executions_ext::context_headers.eq(Some(carried.headers.clone())),
            ),
            SetExt(
                harvest_workflow_executions_ext::completion_callbacks
                    .eq(Some(carried.callbacks.clone())),
            ),
            SetExt(harvest_workflow_executions_ext::assigned_build_id.eq(Some("build-2026.08.1"))),
        ))
        .execute(conn)
        .await
        .expect("stamp schedule lineage and type-agnostic carryover columns");
    carried
}

/// Row shape for the successor's re-resolved per-key concurrency (#247).
#[derive(diesel::QueryableByName)]
struct TaskKeys {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    concurrency_key: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
    concurrency_cap: Option<i32>,
}
