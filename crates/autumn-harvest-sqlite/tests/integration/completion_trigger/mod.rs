//! Completion triggers on the `SQLite` backend.
//!
//! A trigger starts a run of its target type when a run of its source type
//! ends in one of its states. The terminal transaction of the source writes
//! the fires row and starts the target, so the pair resolves once.
//!
//! These tests mirror `completion_triggers_integration.rs` of the plugin
//! crate, and the completion-trigger tests of `start_source_tests.rs`,
//! `run_defaults_start_paths_tests.rs` and `fork_tests.rs` of the core
//! crate. One file holds every run, so most cross-shard tests have no twin.
//! [`Fixture::in_slot_fleet`] adds the file of a default slot for the
//! schedule queue of a target.
//! Each history here replays on the core `WorkflowReplayer`.
//!
//! [`admission`] holds the twins of the admission gate and the supersede
//! counters. [`outbox`] holds the twins of the quota outbox and its relay.
//! [`erasure`] holds the twins of the erasure cascade to trigger targets.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::completion_trigger::{CompletionTrigger, InputMapping, TerminalState};
use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::policy::{
    JitterPolicy, OverlapPolicy, RetryPolicy, Schedule, WorkflowSchedule,
};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::run_default_rules::RunDefaultChange;
use autumn_harvest::run_defaults::RunDefaultPatch;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::telemetry::{MetricsRecorder, WorkflowStatus};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::ShardId;
use autumn_harvest::{ParentClosePolicy, WorkflowIdReusePolicy, WorkflowInfo};
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionId, FleetOccupancy, RunCeilings, RunState, SlotFileOccupancy,
    SqliteRuntime, StartOptions, run_defaults,
};
use jiff::Timestamp;
use serde_json::{Value, json};
use uuid::Uuid;

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);
/// The default slot of the fleet of [`Fixture::in_slot_fleet`].
const SLOT_ZERO: ShardId = ShardId::new(0);
/// The slot of the fixture file in that fleet.
const SLOT_ONE: ShardId = ShardId::new(8192);

// ── Workflows ───────────────────────────────────────────────────────────────

/// The source type. It waits for `go` when `input.wait` is true. It fails
/// with `input.error` when that is a string. It continues as new once when
/// `input.continue` is true. Otherwise it returns its input.
#[workflow]
async fn ct_source(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["wait"] == json!(true) {
        ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    }
    if let Some(error) = input["error"].as_str() {
        return Err(error.to_string());
    }
    if input["continue"] == json!(true) {
        ctx.continue_as_new(json!({ "continued": true }))
            .await
            .map_err(|e| e.to_string())?;
        unreachable!("continue_as_new does not resolve");
    }
    Ok(input)
}

/// The target type. It waits for `go`, so a target stays `RUNNING`.
#[workflow(execution_timeout = "1h", chain_execution_timeout = "2h", sla = "3h")]
async fn ct_target(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// A second target type.
#[workflow]
async fn ct_other_target(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// A target whose input schema requires `email`. The fixture sets the
/// schema on its info.
#[workflow]
async fn ct_schema_target(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Fails its first attempt. Its retry returns the attempt number.
#[workflow(retry = no_jitter(2))]
async fn ct_flaky(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let attempt = ctx
        .execute_activity_raw("ct_attempt", json!(null), "default")
        .await
        .map_err(|e| e.to_string())?;
    if attempt == json!(1) {
        return Err("first attempt fails".to_string());
    }
    Ok(attempt)
}

/// Waits for `go` under a one-second timeout.
#[workflow(execution_timeout = "1s")]
async fn ct_slow(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Spawns one detached `ct_source` child with the policy that its input
/// names, then waits for `go`.
#[workflow]
async fn ct_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let policy = match input["policy"].as_str() {
        Some("terminate") => ParentClosePolicy::Terminate,
        _ => ParentClosePolicy::RequestCancel,
    };
    ctx.spawn_child_workflow_detached_raw("ct_source", json!({ "wait": true }), policy)
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// The latest run of a doc wins. A start cancels the older run of its doc.
#[workflow(concurrency(key = "input.doc", limit = 1, on_conflict = "cancel_running"))]
async fn ct_latest(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// One active run for each tenant. It waits for `go`.
#[workflow(quota(key = "input.tenant", max_active_executions = 1))]
async fn ct_quota_target(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

const fn no_jitter(max_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        initial_interval: Duration::ZERO,
        backoff_coefficient: 1.0,
        max_interval: Duration::ZERO,
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

fn email_schema() -> Value {
    json!({
        "type": "object",
        "required": ["email"],
        "properties": { "email": { "type": "string" } }
    })
}

fn infos() -> Vec<WorkflowInfo> {
    let mut schema_target = ct_schema_target_info();
    schema_target.input_schema = Some(email_schema);
    vec![
        ct_source_info(),
        ct_target_info(),
        ct_other_target_info(),
        schema_target,
        ct_flaky_info(),
        ct_slow_info(),
        ct_parent_info(),
        ct_latest_info(),
        ct_quota_target_info(),
    ]
}

// ── Metrics ─────────────────────────────────────────────────────────────────

/// A recorder that keeps each fire and each skip of a trigger, each
/// admission block and bypass, and each supersede and cancelled end. It
/// also keeps each quota refusal.
#[derive(Default)]
struct Capture {
    fires: Mutex<Vec<(String, String)>>,
    rejected: Mutex<Vec<(String, String)>>,
    skips: Mutex<Vec<(String, String)>>,
    blocked: Mutex<Vec<(String, String)>>,
    bypassed: Mutex<Vec<String>>,
    superseded: Mutex<Vec<String>>,
    cancelled: Mutex<Vec<String>>,
}

impl Capture {
    fn take_fires(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.fires.lock().unwrap())
    }

    fn take_skips(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.skips.lock().unwrap())
    }

    fn take_blocked(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.blocked.lock().unwrap())
    }

    fn take_bypassed(&self) -> Vec<String> {
        std::mem::take(&mut *self.bypassed.lock().unwrap())
    }

    fn take_superseded(&self) -> Vec<String> {
        std::mem::take(&mut *self.superseded.lock().unwrap())
    }

    fn take_cancelled(&self) -> Vec<String> {
        std::mem::take(&mut *self.cancelled.lock().unwrap())
    }

    fn take_rejected(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.rejected.lock().unwrap())
    }
}

impl MetricsRecorder for Capture {
    fn record_completion_trigger_fired(&self, trigger_id: &str, outcome: &str) {
        self.fires
            .lock()
            .unwrap()
            .push((trigger_id.to_string(), outcome.to_string()));
    }

    fn record_completion_trigger_skipped(&self, trigger_id: &str, reason: &str) {
        self.skips
            .lock()
            .unwrap()
            .push((trigger_id.to_string(), reason.to_string()));
    }

    fn record_admission_blocked(&self, scope_kind: &str, reason_hash: &str) {
        self.blocked
            .lock()
            .unwrap()
            .push((scope_kind.to_string(), reason_hash.to_string()));
    }

    fn record_admission_bypassed(&self, producer: &str) {
        self.bypassed.lock().unwrap().push(producer.to_string());
    }

    fn record_quota_rejected(&self, workflow: &str, resource: &str) {
        self.rejected
            .lock()
            .unwrap()
            .push((workflow.to_string(), resource.to_string()));
    }

    fn record_concurrency_superseded(&self, workflow: &str) {
        self.superseded.lock().unwrap().push(workflow.to_string());
    }

    fn record_workflow_terminal(&self, workflow_name: &str, _queue: &str, outcome: WorkflowStatus) {
        if matches!(outcome, WorkflowStatus::Cancelled) {
            self.cancelled
                .lock()
                .unwrap()
                .push(workflow_name.to_string());
        }
    }
}

/// Add a gate row to the Harvest file at `path` that no read can decode. So
/// the gate store of that file stops answering.
fn break_gate_store(path: &Path) {
    raw(path)
        .execute(
            "INSERT INTO harvest_admission_gates (id, scope_kind, reason, created_at, created_by) \
             VALUES ('not-a-uuid', 'fleet', 'broken', 0, 'test')",
            [],
        )
        .unwrap();
}

// ── Fixture ─────────────────────────────────────────────────────────────────

/// A runtime on a file, with a clock and a metrics capture.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    clock: Arc<AtomicI64>,
    metrics: Arc<Capture>,
    rt: SqliteRuntime,
}

/// The stored facts of one target run.
#[derive(Debug)]
struct Target {
    exec: ExecutionId,
    workflow_name: String,
    state: String,
    input: Value,
    start_source: Option<String>,
    start_source_ref: Option<String>,
    tenant: Option<String>,
    timeout_ms: Option<i64>,
    sla_ms: Option<i64>,
    chain_ms: Option<i64>,
}

impl Fixture {
    fn new() -> Self {
        Self::with_ceilings(RunCeilings::default())
    }

    fn with_ceilings(ceilings: RunCeilings) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let mut rt = SqliteRuntime::open(&path).unwrap();
        for info in infos() {
            rt.register_workflow(&info);
        }
        let attempts = Arc::new(AtomicU32::new(0));
        rt.register_activity_raw(
            "ct_attempt",
            ActivitySpec::new(1, move |_| {
                Ok(json!(attempts.fetch_add(1, Ordering::SeqCst) + 1))
            }),
        );
        rt.set_run_ceilings(ceilings);
        let metrics = Arc::new(Capture::default());
        rt.set_metrics(metrics.clone());
        let clock = Arc::new(AtomicI64::new(T0));
        let read = clock.clone();
        rt.set_clock(move || Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
        Self {
            _dir: dir,
            path,
            clock,
            metrics,
            rt,
        }
    }

    /// Store a trigger from `source` to `target`, as a route does.
    fn trigger(
        &mut self,
        source: &str,
        target: &str,
        states: &[TerminalState],
        mapping: InputMapping,
    ) -> Uuid {
        let mut trigger = CompletionTrigger::new(source, target);
        trigger.terminal_states = states.to_vec();
        trigger.input_mapping = mapping;
        self.put(&trigger)
    }

    /// Make the file of the fixture the file of [`SLOT_ONE`] in a fleet of
    /// two slots. The file of the default slot holds `schedule`, as slot
    /// mode keeps each workflow schedule there.
    fn in_slot_fleet(&mut self, schedule: &WorkflowSchedule) {
        let default_path = self.path.with_file_name("slot-zero.db");
        let mut default = SqliteRuntime::open(&default_path).unwrap();
        for info in infos() {
            default.register_workflow(&info);
        }
        default.upsert_schedule(schedule).unwrap();
        drop(default);
        let slots = vec![SLOT_ZERO, SLOT_ONE];
        let router = ShardRouter::new(slots.clone(), slots, SLOT_ZERO);
        self.rt.claim_shard(SLOT_ONE, "slot-08192").unwrap();
        self.rt.set_shard_router(Some(router.clone()));
        let files = vec![(SLOT_ZERO, default_path), (SLOT_ONE, self.path.clone())];
        let probe = SlotFileOccupancy::new(router, files, |_| true);
        self.rt
            .set_fleet_occupancy(Some(Arc::new(probe) as Arc<dyn FleetOccupancy>));
    }

    fn put(&mut self, trigger: &CompletionTrigger) -> Uuid {
        self.rt.put_completion_trigger(trigger).unwrap();
        trigger.id
    }

    fn raw(&self) -> rusqlite::Connection {
        raw(&self.path)
    }

    /// The target run of the pair `(trigger, source)`, if one started.
    fn target(&self, trigger: Uuid, source: ExecutionId) -> Option<Target> {
        let workflow_id = format!("completion-trigger-{trigger}-{source}");
        let conn = self.raw();
        let mut stmt = conn
            .prepare(
                "SELECT exec_id, workflow_name, state, input_json, start_source, \
                 start_source_ref, tenant, execution_timeout_ms, sla_ms, \
                 chain_execution_timeout_ms FROM harvest_executions WHERE workflow_id = ?1",
            )
            .unwrap();
        let rows: Vec<Target> = stmt
            .query_map([&workflow_id], |r| {
                Ok(Target {
                    exec: r.get::<_, String>(0)?.parse().unwrap(),
                    workflow_name: r.get(1)?,
                    state: r.get(2)?,
                    input: serde_json::from_str(&r.get::<_, String>(3)?).unwrap(),
                    start_source: r.get(4)?,
                    start_source_ref: r.get(5)?,
                    tenant: r.get(6)?,
                    timeout_ms: r.get(7)?,
                    sla_ms: r.get(8)?,
                    chain_ms: r.get(9)?,
                })
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(rows.len() <= 1, "one target for each pair: {rows:?}");
        rows.into_iter().next()
    }

    /// The `(outcome, target_workflow_name)` of the fires row of a pair.
    fn fire(&self, trigger: Uuid, source: ExecutionId) -> Option<(Option<String>, Option<String>)> {
        self.rt
            .completion_trigger_fire(source, trigger)
            .unwrap()
            .map(|fire| (fire.outcome, fire.target_workflow_name))
    }

    /// The stored state and pending cancel reason of `exec`.
    fn row_state(&self, exec: ExecutionId) -> (String, Option<String>) {
        self.raw()
            .query_row(
                "SELECT state, cancel_reason FROM harvest_executions WHERE exec_id = ?1",
                [exec.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
    }

    /// The stored task queue of `exec`.
    fn queue_of(&self, exec: ExecutionId) -> String {
        self.raw()
            .query_row(
                "SELECT queue_name FROM harvest_executions WHERE exec_id = ?1",
                [exec.to_string()],
                |r| r.get(0),
            )
            .unwrap()
    }

    /// The number of runs of `name`.
    fn runs_of(&self, name: &str) -> i64 {
        self.raw()
            .query_row(
                "SELECT COUNT(*) FROM harvest_executions WHERE workflow_name = ?1",
                [name],
                |r| r.get(0),
            )
            .unwrap()
    }

    /// Start `name` with `input` and drive it until it blocks.
    async fn run(&mut self, name: &str, input: Value) -> (ExecutionId, RunState) {
        let exec = self.rt.start_workflow(name, input).unwrap();
        let state = self.rt.run_until_blocked(exec).await.unwrap();
        (exec, state)
    }

    /// Store a run-default override of `name`, as a route does.
    fn set_override(&self, name: &str, patch: RunDefaultPatch) {
        let change = RunDefaultChange {
            workflow_name: name,
            patch,
            clear: false,
            actor: "ops",
            reason: Some("INC-1"),
        };
        let stored = run_defaults::write(&self.raw(), &change).expect("store the override");
        self.rt
            .run_defaults()
            .write_through(name, stored.map(|row| row.fields).unwrap_or_default());
    }

    /// Check that the history of `exec` replays on the core engine.
    fn assert_replays(&self, exec: ExecutionId) -> impl Future<Output = ()> + Send + use<> {
        let name = self
            .rt
            .describe(exec)
            .unwrap()
            .summary
            .workflow_name
            .value()
            .expect("a stored type")
            .clone();
        let info = infos()
            .into_iter()
            .find(|info| info.name == name.as_str())
            .expect("an info for the type");
        let history = self.rt.load_history(exec).unwrap();
        async move {
            let report = WorkflowReplayer::new()
                .register(vec![info])
                .replay_from_events(history)
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "the history must replay on the core engine:\n{report}"
            );
        }
    }
}

fn raw(path: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

/// The stored column of `d`. A column is an `Option`.
#[allow(clippy::unnecessary_wraps)]
fn millis(d: Duration) -> Option<i64> {
    Some(i64::try_from(d.as_millis()).unwrap())
}

const COMPLETED: &[TerminalState] = &[TerminalState::Completed];

// ── Same file: the plugin twins ─────────────────────────────────────────────

/// Mirrors `test_trigger_evaluations_same_shard`: the completion of the
/// source starts the target with the source output.
#[tokio::test]
async fn a_completed_source_starts_its_target_with_the_output() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let (source, state) = f.run("ct_source", json!({ "result": "done" })).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let target = f.target(trigger, source).expect("the target started");
    assert_eq!(target.workflow_name, "ct_target");
    assert_eq!(target.input, json!({ "result": "done" }));
    assert_eq!(target.state, "RUNNING");
    assert_eq!(
        f.fire(trigger, source),
        Some((None, Some("ct_target".to_string())))
    );

    f.rt.send_signal(target.exec, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(target.exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    f.assert_replays(source).await;
    f.assert_replays(target.exec).await;
}

/// Mirrors `test_terminate_fires_terminated_trigger_not_cancelled`.
#[tokio::test]
async fn a_terminate_fires_the_terminated_trigger_and_not_the_cancelled_one() {
    let mut f = Fixture::new();
    let on_terminate = f.trigger(
        "ct_source",
        "ct_target",
        &[TerminalState::Terminated],
        InputMapping::Passthrough,
    );
    let on_cancel = f.trigger(
        "ct_source",
        "ct_other_target",
        &[TerminalState::Cancelled],
        InputMapping::Passthrough,
    );
    let (source, _) = f.run("ct_source", json!({ "wait": true })).await;
    f.rt.terminate(source, "ops").unwrap();

    assert!(f.target(on_terminate, source).is_some(), "Terminated fires");
    assert!(f.target(on_cancel, source).is_none(), "Cancelled does not");
    f.assert_replays(source).await;
}

/// A cancel fires the `Cancelled` trigger, and counts the fire. The
/// Postgres cancel path passes no recorder, so it counts nothing.
#[tokio::test]
async fn a_cancel_fires_the_cancelled_trigger_and_counts_it() {
    let mut f = Fixture::new();
    let on_cancel = f.trigger(
        "ct_source",
        "ct_target",
        &[TerminalState::Cancelled],
        InputMapping::Passthrough,
    );
    let (source, _) = f.run("ct_source", json!({ "wait": true })).await;
    f.rt.cancel(source, "ops").unwrap();
    let state = f.rt.run_until_blocked(source).await.unwrap();
    assert!(matches!(state, RunState::Cancelled(_)), "{state:?}");

    assert!(f.target(on_cancel, source).is_some(), "Cancelled fires");
    assert_eq!(
        f.metrics.take_fires(),
        vec![(on_cancel.to_string(), "started".to_string())]
    );
    f.assert_replays(source).await;
}

/// Mirrors `test_trigger_input_mapping_static_and_projection`.
#[tokio::test]
async fn a_static_and_a_projection_mapping_build_the_target_input() {
    let mut f = Fixture::new();
    let fixed = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Static(json!({ "fixed": "payload" })),
    );
    let projected = f.trigger(
        "ct_source",
        "ct_other_target",
        COMPLETED,
        InputMapping::Projection("response.nested.val".to_string()),
    );
    let (source, _) = f
        .run(
            "ct_source",
            json!({ "response": { "nested": { "val": 999 } } }),
        )
        .await;

    assert_eq!(
        f.target(fixed, source).unwrap().input,
        json!({ "fixed": "payload" })
    );
    assert_eq!(f.target(projected, source).unwrap().input, json!(999));
}

/// Mirrors `test_outcome_mapping_delivers_failure_cause_to_target`.
#[tokio::test]
async fn an_outcome_mapping_delivers_the_failure_cause() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        &[TerminalState::Failed],
        InputMapping::Outcome { projection: None },
    );
    let exec =
        f.rt.start_workflow_with_id(
            "ct_source",
            "source-outcome",
            json!({ "error": "payment declined: insufficient funds" }),
        )
        .unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");

    let input = f.target(trigger, exec).expect("the target started").input;
    assert_eq!(input["terminal_state"], json!("FAILED"));
    assert_eq!(
        input["error"],
        json!("payment declined: insufficient funds")
    );
    assert_eq!(input["output"], Value::Null);
    assert_eq!(input["source_workflow_name"], json!("ct_source"));
    assert_eq!(input["source_workflow_id"], json!("source-outcome"));
    assert_eq!(input["source_exec_id"], json!(exec.to_string()));
}

/// Mirrors `test_outcome_mapping_delivers_output_on_completed_source`.
#[tokio::test]
async fn an_outcome_mapping_delivers_the_output_of_a_completed_source() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Outcome { projection: None },
    );
    let output = json!({ "order": 7 });
    let exec =
        f.rt.start_workflow_with_id("ct_source", "source-outcome-ok", output.clone())
            .unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();

    let input = f.target(trigger, exec).expect("the target started").input;
    assert_eq!(input["output"], output);
    assert_eq!(input["error"], Value::Null);
    assert_eq!(input["terminal_state"], json!("COMPLETED"));
    assert_eq!(input["source_workflow_id"], json!("source-outcome-ok"));
    assert_eq!(input["source_exec_id"], json!(exec.to_string()));
}

/// Mirrors `test_trigger_state_matching_and_deduplication`.
#[tokio::test]
async fn a_trigger_matches_its_states_and_fires_once() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        &[TerminalState::Failed],
        InputMapping::Passthrough,
    );
    let (source, _) = f.run("ct_source", json!({})).await;
    assert!(
        f.target(trigger, source).is_none(),
        "COMPLETED does not match"
    );
    assert_eq!(f.fire(trigger, source), None, "a mismatch writes no row");

    f.rt.evaluate_completion_triggers(source, TerminalState::Failed)
        .unwrap();
    assert_eq!(f.target(trigger, source).unwrap().state, "RUNNING");

    f.rt.evaluate_completion_triggers(source, TerminalState::Failed)
        .unwrap();
    let count: i64 = f
        .raw()
        .query_row(
            "SELECT COUNT(*) FROM harvest_executions WHERE workflow_name = 'ct_target'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 1, "a second evaluation starts no second target");
}

/// Mirrors `test_completion_trigger_via_worker_run`: the drive loop runs
/// the source, the target starts in its terminal commit, and the same loop
/// runs the target.
#[tokio::test]
async fn the_drive_loop_runs_the_source_and_then_the_target() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_schema_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let source =
        f.rt.start_workflow("ct_source", json!({ "email": "a@example.com" }))
            .unwrap();
    f.rt.run_until_idle().await.unwrap();

    let target = f.target(trigger, source).expect("the target started");
    assert_eq!(target.state, "COMPLETED");
    f.assert_replays(source).await;
    f.assert_replays(target.exec).await;
}

/// Mirrors `test_trigger_with_custom_queue`. The target runs on the queue
/// of its trigger, as on Postgres. The trigger keeps its queue.
#[tokio::test]
async fn a_trigger_with_a_custom_queue_still_starts_its_target() {
    let mut f = Fixture::new();
    let mut trigger = CompletionTrigger::new("ct_source", "ct_target");
    trigger.queue_name = Some("custom-queue".to_string());
    let id = f.put(&trigger);
    let (source, _) = f.run("ct_source", json!({})).await;

    let target = f.target(id, source).expect("the target started");
    assert_eq!(f.queue_of(target.exec), "custom-queue");
    let stored = f.rt.completion_triggers().unwrap();
    assert_eq!(stored[0].queue_name.as_deref(), Some("custom-queue"));
}

/// Mirrors `test_static_trigger_sync_and_cleanup`. A sync also keeps a
/// trigger that a route stored.
#[tokio::test]
async fn a_sync_stores_static_triggers_and_drops_removed_ones() {
    let mut f = Fixture::new();
    let dynamic = f.trigger(
        "ct_source",
        "ct_other_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let fixed = CompletionTrigger::new("ct_source", "ct_target");
    f.rt.sync_completion_triggers(std::slice::from_ref(&fixed))
        .unwrap();

    let stored = f.rt.completion_triggers().unwrap();
    let row = stored.iter().find(|t| t.id == fixed.id).expect("synced");
    assert!(row.is_static);
    assert!(!stored.iter().find(|t| t.id == dynamic).unwrap().is_static);

    // The builder owns a static row, so a route write of its id is refused.
    let mut edited = fixed.clone();
    edited.target_workflow_name = "ct_other_target".to_string();
    let refused = f.rt.put_completion_trigger(&edited).unwrap_err();
    assert!(refused.to_string().contains("static"), "{refused}");
    let stored = f.rt.completion_triggers().unwrap();
    let row = stored.iter().find(|t| t.id == fixed.id).unwrap();
    assert!(row.is_static);
    assert_eq!(row.target_workflow_name, "ct_target", "the row stays");

    f.rt.sync_completion_triggers(&[]).unwrap();
    let stored = f.rt.completion_triggers().unwrap();
    assert!(
        stored.iter().all(|t| t.id != fixed.id),
        "the static row is gone"
    );
    assert!(stored.iter().any(|t| t.id == dynamic), "a route row stays");
}

/// Mirrors `test_runner_startup_fails_on_sync_failure`. A failed sync
/// returns its error and keeps the stored rows.
#[tokio::test]
async fn a_failed_sync_returns_an_error_and_changes_nothing() {
    let mut f = Fixture::new();
    let first = CompletionTrigger::new("ct_source", "ct_target");
    f.rt.sync_completion_triggers(std::slice::from_ref(&first))
        .unwrap();
    f.raw()
        .execute_batch(
            "CREATE TRIGGER ct_refuse BEFORE INSERT ON harvest_completion_triggers \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .unwrap();

    let second = CompletionTrigger::new("ct_source", "ct_other_target");
    let err = f.rt.sync_completion_triggers(&[second]).unwrap_err();
    assert!(err.to_string().contains("refused"), "{err}");
    let stored = f.rt.completion_triggers().unwrap();
    assert_eq!(stored.len(), 1, "the sync rolled back: {stored:?}");
    assert_eq!(stored[0].id, first.id);
}

/// Mirrors `test_trigger_evaluations_schema_validation`.
#[tokio::test]
async fn an_input_that_breaks_the_target_schema_starts_nothing() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_schema_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let (valid, _) = f
        .run("ct_source", json!({ "email": "a@example.com" }))
        .await;
    assert!(f.target(trigger, valid).is_some(), "a valid input starts");

    f.metrics.take_fires();
    let (invalid, _) = f.run("ct_source", json!({ "name": "no email" })).await;
    assert!(
        f.target(trigger, invalid).is_none(),
        "an invalid input does not"
    );
    assert_eq!(f.fire(trigger, invalid), None, "the skip writes no row");
    assert_eq!(
        f.metrics.take_fires(),
        vec![(trigger.to_string(), "validation_failed".to_string())]
    );
}

/// Mirrors `test_trigger_emits_fire_metric_outcomes`.
#[tokio::test]
async fn a_fire_counts_started_and_a_redelivery_counts_deduped() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let (source, _) = f.run("ct_source", json!({})).await;
    f.rt.evaluate_completion_triggers(source, TerminalState::Completed)
        .unwrap();

    assert_eq!(
        f.metrics.take_fires(),
        vec![
            (trigger.to_string(), "started".to_string()),
            (trigger.to_string(), "deduped".to_string()),
        ]
    );
}

/// An oversized target input records `payload_too_large`, and the source
/// still ends. Postgres records the same outcome.
#[tokio::test]
async fn an_oversized_target_input_records_payload_too_large() {
    let mut f = Fixture::new();
    let big = "x".repeat(usize::try_from(2 * 1024 * 1024 + 16).unwrap());
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Static(json!({ "big": big })),
    );
    let (source, state) = f.run("ct_source", json!({})).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert!(f.target(trigger, source).is_none(), "no target");
    assert_eq!(
        f.fire(trigger, source),
        Some((
            Some("payload_too_large".to_string()),
            Some("ct_target".to_string())
        ))
    );
    assert_eq!(
        f.metrics.take_fires(),
        vec![(trigger.to_string(), "payload_too_large".to_string())]
    );
}

fn guarded(condition: Value) -> CompletionTrigger {
    let mut trigger = CompletionTrigger::new("ct_source", "ct_target");
    trigger.condition = Some(serde_json::from_value(condition).unwrap());
    trigger
}

/// Mirrors `test_condition_gate_fire_skip_and_exactly_once`.
#[tokio::test]
async fn a_condition_gates_the_fire_and_an_unmet_guard_resolves_once() {
    let mut f = Fixture::new();
    let guarded_id = f.put(&guarded(json!({
        "type": "GreaterThan", "data": { "path": "amount", "value": 1000 }
    })));
    let legacy = f.trigger(
        "ct_source",
        "ct_other_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let missing = f.put(&guarded(json!({
        "type": "Eq", "data": { "path": "nonexistent.field", "value": 1 }
    })));

    let (a, _) = f.run("ct_source", json!({ "amount": 1500 })).await;
    assert!(f.target(guarded_id, a).is_some());
    assert!(f.target(legacy, a).is_some());
    assert_eq!(
        f.fire(guarded_id, a).unwrap().0,
        None,
        "a fire stores no outcome"
    );
    assert_eq!(
        f.fire(missing, a).unwrap().0.as_deref(),
        Some("condition_unmet")
    );
    assert_eq!(
        f.metrics.take_skips(),
        vec![(missing.to_string(), "condition_unmet".to_string())]
    );

    let (b, _) = f.run("ct_source", json!({ "amount": 500 })).await;
    assert!(f.target(guarded_id, b).is_none());
    assert!(f.target(legacy, b).is_some());
    assert_eq!(
        f.fire(guarded_id, b).unwrap().0.as_deref(),
        Some("condition_unmet")
    );
    assert!(
        f.metrics
            .take_skips()
            .contains(&(guarded_id.to_string(), "condition_unmet".to_string()))
    );

    // A redelivery of the terminal of `b` dedupes the resolved skip.
    f.metrics.take_fires();
    f.rt.evaluate_completion_triggers(b, TerminalState::Completed)
        .unwrap();
    assert!(f.target(guarded_id, b).is_none());
    assert_eq!(f.metrics.take_skips(), Vec::new());
    assert!(
        f.metrics
            .take_fires()
            .contains(&(guarded_id.to_string(), "deduped".to_string()))
    );

    // A looser condition never fires a resolved pair late.
    f.raw()
        .execute(
            "UPDATE harvest_completion_triggers SET condition = ?1 WHERE id = ?2",
            rusqlite::params![
                json!({ "type": "GreaterThan", "data": { "path": "amount", "value": 100 } })
                    .to_string(),
                guarded_id.to_string()
            ],
        )
        .unwrap();
    f.rt.evaluate_completion_triggers(b, TerminalState::Completed)
        .unwrap();
    assert!(f.target(guarded_id, b).is_none(), "no late fire");
    assert!(
        f.metrics
            .take_fires()
            .contains(&(guarded_id.to_string(), "deduped".to_string()))
    );
}

/// Mirrors `test_invalid_stored_condition_fails_closed`.
#[tokio::test]
async fn an_invalid_stored_condition_fails_closed() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    f.raw()
        .execute(
            "UPDATE harvest_completion_triggers SET condition = ?1 WHERE id = ?2",
            rusqlite::params![
                json!({ "type": "Regex", "data": {} }).to_string(),
                trigger.to_string()
            ],
        )
        .unwrap();
    let (source, state) = f.run("ct_source", json!({ "amount": 5 })).await;
    assert!(
        matches!(state, RunState::Completed(_)),
        "the source still ends"
    );

    assert!(f.target(trigger, source).is_none());
    assert_eq!(f.fire(trigger, source), None, "no permanent fires row");
    assert_eq!(
        f.metrics.take_skips(),
        vec![(trigger.to_string(), "condition_invalid".to_string())]
    );

    f.raw()
        .execute(
            "UPDATE harvest_completion_triggers SET condition = ?1 WHERE id = ?2",
            rusqlite::params![
                json!({ "type": "Exists", "data": { "path": "amount" } }).to_string(),
                trigger.to_string()
            ],
        )
        .unwrap();
    f.rt.evaluate_completion_triggers(source, TerminalState::Completed)
        .unwrap();
    assert!(
        f.target(trigger, source).is_some(),
        "a repaired guard fires"
    );
    assert_eq!(f.fire(trigger, source).unwrap().0, None);
    assert_eq!(f.metrics.take_skips(), Vec::new());
}

/// Mirrors `test_unparseable_terminal_states_skips_with_a_metric`. Stored
/// states that do not decode skip with the `terminal_states_invalid` metric
/// and no fires row. A repaired row fires on a re-entry.
#[tokio::test]
async fn an_unparseable_terminal_states_skips_with_a_metric() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let set_states = |f: &Fixture, states: Value| {
        f.raw()
            .execute(
                "UPDATE harvest_completion_triggers SET terminal_states = ?1 WHERE id = ?2",
                rusqlite::params![states.to_string(), trigger.to_string()],
            )
            .unwrap();
    };
    set_states(&f, json!(["Completed", "Exploded"]));
    let (source, state) = f.run("ct_source", json!({ "amount": 5 })).await;
    assert!(matches!(state, RunState::Completed(_)), "the source ends");
    assert!(f.target(trigger, source).is_none());
    assert_eq!(f.fire(trigger, source), None, "no fires row");
    assert_eq!(
        f.metrics.take_skips(),
        vec![(trigger.to_string(), "terminal_states_invalid".to_string())]
    );

    set_states(&f, json!(["Completed"]));
    f.rt.evaluate_completion_triggers(source, TerminalState::Completed)
        .unwrap();
    assert!(f.target(trigger, source).is_some(), "a repaired row fires");
    assert_eq!(f.metrics.take_skips(), Vec::new());
}

// ── The terminal paths ──────────────────────────────────────────────────────

/// A retry ends an attempt with no fire. Only the last attempt fires.
#[tokio::test]
async fn a_retried_attempt_does_not_fire() {
    let mut f = Fixture::new();
    let mut trigger = CompletionTrigger::new("ct_flaky", "ct_target");
    trigger.terminal_states = vec![TerminalState::Completed, TerminalState::Failed];
    let id = f.put(&trigger);
    let first = f.rt.start_workflow("ct_flaky", json!({})).unwrap();
    f.rt.run_until_idle().await.unwrap();

    let second = f.rt.successor(first).unwrap().expect("one retry");
    assert!(
        f.target(id, first).is_none(),
        "the retried attempt does not fire"
    );
    assert_eq!(f.fire(id, first), None);
    assert!(f.target(id, second).is_some(), "the last attempt fires");
    f.assert_replays(first).await;
    f.assert_replays(second).await;
}

/// A continue-as-new ends a run in no terminal state, so it fires nothing.
/// Its successor fires when it ends.
#[tokio::test]
async fn a_continue_as_new_does_not_fire() {
    let mut f = Fixture::new();
    let mut trigger = CompletionTrigger::new("ct_source", "ct_target");
    trigger.terminal_states = vec![
        TerminalState::Completed,
        TerminalState::Failed,
        TerminalState::Cancelled,
        TerminalState::Terminated,
        TerminalState::TimedOut,
    ];
    let id = f.put(&trigger);
    let first =
        f.rt.start_workflow("ct_source", json!({ "continue": true }))
            .unwrap();
    f.rt.run_until_idle().await.unwrap();

    let next = f.rt.successor(first).unwrap().expect("a successor");
    assert!(
        f.target(id, first).is_none(),
        "the continued run does not fire"
    );
    assert!(f.target(id, next).is_some(), "the successor fires");
    f.assert_replays(first).await;
    f.assert_replays(next).await;
}

/// A run past its deadline ends `TIMED_OUT` and fires `TimedOut`.
#[tokio::test]
async fn a_timeout_fires_the_timed_out_trigger() {
    let mut f = Fixture::new();
    let id = f.trigger(
        "ct_slow",
        "ct_target",
        &[TerminalState::TimedOut],
        InputMapping::Outcome { projection: None },
    );
    let (exec, _) = f.run("ct_slow", json!({})).await;
    f.clock.store(T0 + 5_000, Ordering::SeqCst);
    f.rt.seal_if_overdue(exec).unwrap();

    let target = f.target(id, exec).expect("TimedOut fires");
    assert_eq!(target.input["terminal_state"], json!("TIMED_OUT"));
    f.assert_replays(exec).await;
}

/// A `terminate` parent-close cascade ends the child `FAILED`, and the
/// child fires `Failed`, as the Postgres cascade does.
#[tokio::test]
async fn a_terminate_cascade_fires_failed_for_the_child() {
    let mut f = Fixture::new();
    let id = f.trigger(
        "ct_source",
        "ct_target",
        &[TerminalState::Failed],
        InputMapping::Passthrough,
    );
    let (parent, _) = f.run("ct_parent", json!({ "policy": "terminate" })).await;
    let child = child_of(&f, parent);
    f.rt.terminate(parent, "ops").unwrap();

    assert!(f.target(id, child).is_some(), "the child fires Failed");
    f.assert_replays(parent).await;
}

/// A `request_cancel` cascade ends the child `CANCELLED`, and the child
/// fires `Cancelled`.
#[tokio::test]
async fn a_request_cancel_cascade_fires_cancelled_for_the_child() {
    let mut f = Fixture::new();
    let id = f.trigger(
        "ct_source",
        "ct_target",
        &[TerminalState::Cancelled],
        InputMapping::Passthrough,
    );
    let (parent, _) = f.run("ct_parent", json!({ "policy": "cancel" })).await;
    let child = child_of(&f, parent);
    f.rt.send_signal(parent, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(parent).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert!(f.target(id, child).is_some(), "the child fires Cancelled");
    f.assert_replays(parent).await;
}

fn child_of(f: &Fixture, parent: ExecutionId) -> ExecutionId {
    f.raw()
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE parent_exec_id = ?1",
            [parent.to_string()],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
        .parse()
        .unwrap()
}

/// A reset ends its source `TERMINATED` with no fire, as on Postgres. The
/// new run fires when it ends.
#[tokio::test]
async fn a_reset_source_does_not_fire() {
    let mut f = Fixture::new();
    let mut trigger = CompletionTrigger::new("ct_source", "ct_target");
    trigger.terminal_states = vec![TerminalState::Terminated, TerminalState::Completed];
    let id = f.put(&trigger);
    let (source, _) = f.run("ct_source", json!({ "wait": true })).await;
    let reset =
        f.rt.reset(
            source,
            WorkflowResetRequest {
                reset_to_event_id: Some(0),
                reset_point: None,
                reason: "bad deploy".to_string(),
                operator_id: "oncall".to_string(),
                signal_reapply: ResetSignalReapplyPolicy::Drop,
                allow_terminal_source: false,
            },
        )
        .unwrap();

    assert!(
        f.target(id, source).is_none(),
        "the reset source does not fire"
    );
    f.rt.send_signal(reset.new_exec_id, "go", json!(null))
        .unwrap();
    f.rt.run_until_blocked(reset.new_exec_id).await.unwrap();
    assert!(
        f.target(id, reset.new_exec_id).is_some(),
        "the new run fires"
    );
}

/// A `TerminateIfRunning` start seals its prior with no fire, as the
/// Postgres replace does.
#[tokio::test]
async fn a_replaced_prior_does_not_fire() {
    let mut f = Fixture::new();
    let mut trigger = CompletionTrigger::new("ct_source", "ct_target");
    trigger.terminal_states = vec![TerminalState::Cancelled, TerminalState::Terminated];
    let id = f.put(&trigger);
    let options = || {
        StartOptions::new()
            .workflow_id("key")
            .reuse_policy(WorkflowIdReusePolicy::TerminateIfRunning)
    };
    let prior =
        f.rt.start_workflow_with_options("ct_source", json!({ "wait": true }), options())
            .unwrap()
            .exec_id;
    f.rt.run_until_blocked(prior).await.unwrap();
    f.rt.start_workflow_with_options("ct_source", json!({ "wait": true }), options())
        .unwrap();

    assert!(
        f.target(id, prior).is_none(),
        "the replaced prior does not fire"
    );
}

/// A latest-wins start cancels a paused older run at once. The older run
/// fires its `Cancelled` trigger, as the Postgres supersede cancel does.
#[tokio::test]
async fn a_superseded_paused_run_fires_its_cancelled_trigger() {
    let mut f = Fixture::new();
    let id = f.trigger(
        "ct_latest",
        "ct_target",
        &[TerminalState::Cancelled],
        InputMapping::Passthrough,
    );
    let (old, _) = f.run("ct_latest", json!({ "doc": "d" })).await;
    f.rt.pause_workflow(old, None, "ops").unwrap();
    f.rt.start_workflow("ct_latest", json!({ "doc": "d" }))
        .unwrap();

    let target = f.target(id, old).expect("the superseded run fires");
    assert_eq!(target.start_source.as_deref(), Some("completion_trigger"));
    assert_eq!(
        f.metrics.take_fires(),
        vec![(id.to_string(), "started".to_string())]
    );
    f.assert_replays(old).await;
}

/// A start closes the paused run that it supersedes at the runtime clock.
/// The fire of its trigger then carries the time of the start.
#[tokio::test]
async fn a_superseded_paused_run_closes_at_the_runtime_clock() {
    let mut f = Fixture::new();
    let id = f.trigger(
        "ct_latest",
        "ct_target",
        &[TerminalState::Cancelled],
        InputMapping::Passthrough,
    );
    let (old, _) = f.run("ct_latest", json!({ "doc": "d" })).await;
    f.rt.pause_workflow(old, None, "ops").unwrap();
    let at = T0 + millis(MINUTE).unwrap();
    f.clock.store(at, Ordering::SeqCst);
    f.rt.start_workflow("ct_latest", json!({ "doc": "d" }))
        .unwrap();

    let fire =
        f.rt.completion_trigger_fire(old, id)
            .unwrap()
            .expect("the superseded run fires");
    assert_eq!(fire.fired_at_us, at * 1000);
}

/// A schedule fire of an as-of drive closes the paused run that it
/// supersedes at the as-of time, not at the wall clock.
#[tokio::test]
async fn a_scheduled_supersede_closes_at_the_as_of_time() {
    let mut f = Fixture::new();
    let id = f.trigger(
        "ct_latest",
        "ct_target",
        &[TerminalState::Cancelled],
        InputMapping::Passthrough,
    );
    let (old, _) = f.run("ct_latest", json!({ "doc": "d" })).await;
    f.rt.pause_workflow(old, None, "ops").unwrap();
    let schedule = WorkflowSchedule::new("ct_latest", Schedule::Interval(MINUTE))
        .with_input(json!({ "doc": "d" }))
        .with_overlap_policy(OverlapPolicy::AllowAll);
    f.rt.upsert_schedule(&schedule).unwrap();
    let at = T0 + millis(MINUTE).unwrap();
    f.rt.poll_once_as_of(Timestamp::from_millisecond(at).unwrap())
        .await
        .unwrap();

    assert_eq!(f.row_state(old).0, "CANCELLED");
    let fire =
        f.rt.completion_trigger_fire(old, id)
            .unwrap()
            .expect("the superseded run fires");
    assert_eq!(fire.fired_at_us, at * 1000);
}

// ── Core twins ──────────────────────────────────────────────────────────────

/// Mirrors `completion_trigger_records_completion_trigger_source_referencing_source`.
/// The target also takes the tenant of its source.
#[tokio::test]
async fn a_target_records_its_source_and_takes_its_tenant() {
    let mut f = Fixture::new();
    let id = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let source =
        f.rt.start_workflow_with_options(
            "ct_source",
            json!({}),
            StartOptions {
                tenant: Some("acme".to_string()),
                ..StartOptions::new()
            },
        )
        .unwrap()
        .exec_id;
    f.rt.run_until_blocked(source).await.unwrap();

    let target = f.target(id, source).expect("the target started");
    assert_eq!(target.start_source.as_deref(), Some("completion_trigger"));
    assert_eq!(target.start_source_ref, Some(source.to_string()));
    assert_eq!(target.tenant.as_deref(), Some("acme"));
}

/// Mirrors `an_inline_target_start_takes_the_overrides`.
#[tokio::test]
async fn an_inline_target_start_takes_the_overrides() {
    let mut f = Fixture::new();
    f.set_override(
        "ct_target",
        RunDefaultPatch {
            execution_timeout: Some(Some(3 * HOUR)),
            sla: Some(Some(30 * MINUTE)),
            chain_execution_timeout: Some(Some(4 * HOUR)),
            ..RunDefaultPatch::default()
        },
    );
    let id = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let (source, _) = f.run("ct_source", json!({})).await;

    let target = f.target(id, source).unwrap();
    assert_eq!(target.timeout_ms, millis(3 * HOUR));
    assert_eq!(target.sla_ms, millis(30 * MINUTE));
    assert_eq!(target.chain_ms, millis(4 * HOUR));
}

/// Mirrors `an_inline_target_start_takes_the_declared_values`.
#[tokio::test]
async fn an_inline_target_start_takes_the_declared_values() {
    let mut f = Fixture::new();
    let id = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let (source, _) = f.run("ct_source", json!({})).await;

    let target = f.target(id, source).unwrap();
    assert_eq!(target.timeout_ms, millis(HOUR));
    assert_eq!(target.chain_ms, millis(2 * HOUR));
}

/// Mirrors `each_target_site_sets_the_override_deadline_and_clamps_the_sla`.
/// This backend has the inline site only.
#[tokio::test]
async fn the_target_takes_the_override_deadline_and_clamps_the_sla() {
    let mut f = Fixture::new();
    f.set_override(
        "ct_target",
        RunDefaultPatch {
            execution_timeout: Some(Some(10 * MINUTE)),
            ..RunDefaultPatch::default()
        },
    );
    let id = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let (source, _) = f.run("ct_source", json!({})).await;

    let target = f.target(id, source).unwrap();
    assert_eq!(target.timeout_ms, millis(10 * MINUTE));
    assert_eq!(target.sla_ms, millis(10 * MINUTE), "the 3h SLA clamps");
}

/// Mirrors `each_target_site_caps_the_override_deadline_at_the_fleet_ceiling`.
#[tokio::test]
async fn the_fleet_ceiling_caps_the_override_deadline_of_the_target() {
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_execution_timeout: Some(HOUR),
        ..RunCeilings::default()
    });
    f.set_override(
        "ct_target",
        RunDefaultPatch {
            execution_timeout: Some(Some(10 * HOUR)),
            ..RunDefaultPatch::default()
        },
    );
    let id = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let (source, _) = f.run("ct_source", json!({})).await;

    let target = f.target(id, source).unwrap();
    assert_eq!(target.timeout_ms, millis(HOUR));
    assert_eq!(target.sla_ms, millis(HOUR), "the SLA clamps to the cap");
}

fn fork_request(effects: ForkEffects) -> WorkflowForkRequest {
    WorkflowForkRequest {
        reason: "what-if".to_string(),
        operator_id: "tester".to_string(),
        effects,
        ..WorkflowForkRequest::default()
    }
}

/// Mirrors `only_a_recorded_fork_suppresses_completion_notifications`. A
/// quiet live fork suppresses them too. A live fork fires.
#[tokio::test]
async fn only_a_live_fork_fires_its_completion_triggers() {
    for (effects, fires) in [
        (ForkEffects::Recorded, false),
        (ForkEffects::LiveQuiet, false),
        (ForkEffects::Live, true),
    ] {
        let mut f = Fixture::new();
        let (source, _) = f.run("ct_source", json!({ "n": 1 })).await;
        let id = f.trigger(
            "ct_source",
            "ct_target",
            COMPLETED,
            InputMapping::Passthrough,
        );
        let forked =
            f.rt.fork(source, fork_request(effects))
                .unwrap()
                .new_exec_id;
        let state = f.rt.run_until_blocked(forked).await.unwrap();
        assert!(
            matches!(state, RunState::Completed(_)),
            "{effects:?}: {state:?}"
        );

        assert_eq!(f.target(id, forked).is_some(), fires, "{effects:?}");
        assert_eq!(f.fire(id, forked).is_some(), fires, "{effects:?}");
        f.assert_replays(forked).await;
    }
}

// ── The guard of the terminal writers ───────────────────────────────────────

/// Each terminal writer of the runtime, with the files that call it and
/// whether that call fires the completion triggers of the run.
///
/// A new call site fails this test. Decide whether it fires, then add it
/// here. A site that fires closes the run with `close_execution` and an
/// effects context. A site that does not fire names its reason.
const TERMINAL_WRITERS: &[(&str, &str, usize, &str)] = &[
    (
        "store::set_completed(",
        "runtime/loaded_cycle.rs",
        1,
        "fires",
    ),
    ("store::set_failed(", "runtime/block.rs", 1, "fires"),
    (
        "store::set_failed(",
        "runtime/cycle.rs",
        2,
        "fires; a retry seals no terminal",
    ),
    (
        "store::set_failed(",
        "composition.rs",
        1,
        "fires; a terminate cascade",
    ),
    (
        "store::set_cancelled(",
        "composition.rs",
        1,
        "fires; a cancel or a cascade",
    ),
    (
        "store::set_terminal_with_reason(",
        "runtime/cycle.rs",
        1,
        "fires; a timeout",
    ),
    (
        "store::set_terminal_with_reason(",
        "runtime/cancel_seal.rs",
        1,
        "fires; cancel and terminate",
    ),
    (
        "store::seal_execution(",
        "runtime/cycle.rs",
        1,
        "no fire; continue-as-new",
    ),
    (
        "store::seal_execution(",
        "runtime/start_tx.rs",
        1,
        "no fire; a replace, as on Postgres",
    ),
    (
        "stored::seal_source(",
        "runtime/reset.rs",
        1,
        "no fire for the root; a reset",
    ),
];

/// Every call of a terminal writer is in [`TERMINAL_WRITERS`].
#[test]
fn every_terminal_writer_is_classified() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = Vec::new();
    for entry in walk(&src) {
        let text = std::fs::read_to_string(&entry).unwrap();
        let rel = entry
            .strip_prefix(&src)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if rel.ends_with("tests.rs") || rel.contains("/tests/") {
            continue;
        }
        for writer in [
            "store::set_completed(",
            "store::set_failed(",
            "store::set_cancelled(",
            "store::set_terminal_with_reason(",
            "store::seal_execution(",
            "stored::seal_source(",
        ] {
            let count = text
                .lines()
                .filter(|line| {
                    let line = line.trim_start();
                    !line.starts_with("//") && line.contains(writer)
                })
                .count();
            if count > 0 {
                found.push((writer.to_string(), rel.clone(), count));
            }
        }
    }
    found.sort();
    let mut expected: Vec<(String, String, usize)> = TERMINAL_WRITERS
        .iter()
        .map(|(writer, file, count, _)| ((*writer).to_string(), (*file).to_string(), *count))
        .collect();
    expected.sort();
    assert_eq!(
        found, expected,
        "classify each terminal writer in TERMINAL_WRITERS"
    );
}

/// The length of the call at the start of `text`, up to and without its
/// closing parenthesis.
fn call_end(text: &str) -> usize {
    let mut depth = 0_i32;
    for (at, ch) in text.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return at;
                }
            }
            _ => {}
        }
    }
    text.len()
}

/// Each `close_execution` call names how it fires, or forwards the mode
/// that its own caller named. A call that fires the root passes
/// `Fire::All`.
#[test]
fn every_close_names_its_fire_mode() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for entry in walk(&src) {
        let text = std::fs::read_to_string(&entry).unwrap();
        for (at, _) in text.match_indices("close_execution(") {
            let call = &text[at..text.len().min(at + 400)];
            if call.contains("conn: &Connection") || text[..at].ends_with("fn ") {
                continue;
            }
            let call = &call[..call_end(call)];
            assert!(
                call.contains("Fire::") || call.ends_with(", fire"),
                "{}: a close must pass a fire mode: {}",
                entry.display(),
                call
            );
        }
    }
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(walk(&path));
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
    out
}

mod admission;
mod erasure;
mod outbox;
