//! The run-default overrides that each `SQLite` start applies.
//!
//! An operator can override five values of a type: the SLA, the execution
//! timeout, the chain cap, the concurrency limit and the quota caps. An
//! override wins over the declared value at each new start. The fleet ceilings still cap the result, and the SLA
//! clamps to the capped timeout. A run in flight keeps its stored values.
//!
//! These tests mirror the start tests of `run_defaults_integration.rs` in
//! the plugin crate, and `run_defaults_chain_tests.rs`,
//! `run_defaults_db_tests.rs`, `quota_override_db_tests.rs` and
//! `run_defaults_start_paths_tests.rs` in the core crate. A test sets an
//! override as a route does: it writes the row, then writes it through to
//! the cache of the runtime. Each history here replays on the core
//! `WorkflowReplayer`.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::time::Duration;

use autumn_harvest::WorkflowInfo;
use autumn_harvest::batch_start::{BatchStartItem, BatchStartItemStatus};
use autumn_harvest::policy::{RetryPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::quota::{QuotaLimitsPatch, QuotaResource};
use autumn_harvest::run_default_rules::RunDefaultChange;
use autumn_harvest::run_defaults::{
    CapRaise, RECOMPUTE_BATCH, RUN_DEFAULTS_TTL, RunDefaultPatch, RunDefaultsCache,
};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{ParentClosePolicy, UpdateId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    ActivitySpec, BatchStartReport, BatchStartRequest, ExecutionFilter, ExecutionOutcome,
    RunCeilings, RunState, SignalWithStart, SqliteError, SqliteRuntime, UpdateWithStart,
    run_defaults,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const SEC: i64 = 1_000;
const MINUTE: i64 = 60 * SEC;
const HOUR: i64 = 60 * MINUTE;

// ── Workflows ───────────────────────────────────────────────────────────────

/// Waits for `go`, under a three-hour SLA.
#[workflow(sla = "3h")]
async fn rd_sla(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// The same SLA on another type.
#[workflow(sla = "3h")]
async fn rd_other(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go`, under a one-hour chain cap.
#[workflow(chain_execution_timeout = "1h")]
async fn rd_chain(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go`, with a one-hour timeout and a three-hour SLA.
#[workflow(execution_timeout = "1h", sla = "3h")]
async fn rd_batch(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// As `rd_batch`, with one start an hour for each tenant.
#[workflow(
    execution_timeout = "1h",
    sla = "3h",
    throttle(rate = "1/h", burst = 1, key = "input.tenant_id")
)]
async fn rd_throttled(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Continues once, as the type that its input names or as itself.
#[workflow(execution_timeout = "1h", chain_execution_timeout = "1h")]
async fn rd_from(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input.get("continued").is_some() {
        return ctx.wait_for_signal("go").await.map_err(|e| e.to_string());
    }
    let next = json!({ "continued": true });
    match input.get("next_type").and_then(Value::as_str) {
        Some(target) => ctx.continue_as_new_as_type(target, next).await,
        None => ctx.continue_as_new(next).await,
    }
    .map_err(|e| e.to_string())?;
    unreachable!("continue_as_new does not resolve");
}

/// The cross-type target of `rd_from`.
#[workflow(execution_timeout = "2h", chain_execution_timeout = "1h")]
async fn rd_to(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Awaits one `rd_batch` child.
#[workflow]
async fn rd_parent(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("rd_batch", json!({}))
        .await
        .map_err(|e| e.to_string())
}

/// Spawns one detached `rd_batch` child, then waits for `go`.
#[workflow]
async fn rd_detacher(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw("rd_batch", json!({}), ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Takes an update, then waits for `go`.
#[workflow]
async fn rd_uws(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("poke", |input: Value| async move {
        Ok(json!({ "poked": input }))
    });
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Three active runs per tenant in code.
#[workflow(quota(key = "input.tenant", max_active_executions = 3))]
async fn rd_quota(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// A quota key with no admission cap in code.
#[workflow(quota(key = "input.tenant"))]
async fn rd_capless(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go`, then fails its first attempt. Its retry completes.
#[workflow(
    quota(key = "input.tenant", max_active_executions = 3),
    retry = RetryPolicy::fixed(2, std::time::Duration::from_millis(1))
)]
async fn rd_quota_flaky(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let attempt = ctx
        .execute_activity_raw("count_attempt", json!(null), "default")
        .await
        .map_err(|e| e.to_string())?;
    if attempt == json!(1) {
        return Err("first attempt fails".to_string());
    }
    Ok(input)
}

/// Runs `step` forever, so a history cap ends it with a dead letter.
#[workflow(quota(key = "input.tenant", max_active_executions = 3))]
async fn rd_dlq_loop(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    loop {
        ctx.execute_activity_raw("step", json!(null), "default")
            .await
            .map_err(|e| e.to_string())?;
    }
}

/// The child type of `rd_quota_parent`. Two active runs per tenant in code.
#[workflow(quota(key = "input.tenant", max_active_executions = 2))]
async fn rd_quota_child(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["wait"] == json!(true) {
        ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    }
    Ok(input)
}

/// Awaits one `rd_quota_child` of its tenant.
#[workflow]
async fn rd_quota_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("rd_quota_child", json!({ "tenant": input["tenant"] }))
        .await
        .map_err(|e| e.to_string())
}

fn infos() -> Vec<WorkflowInfo> {
    vec![
        rd_sla_info(),
        rd_other_info(),
        rd_chain_info(),
        rd_batch_info(),
        rd_throttled_info(),
        rd_from_info(),
        rd_to_info(),
        rd_parent_info(),
        rd_detacher_info(),
        rd_uws_info(),
        rd_quota_info(),
        rd_capless_info(),
        rd_quota_flaky_info(),
        rd_dlq_loop_info(),
        rd_quota_child_info(),
        rd_quota_parent_info(),
    ]
}

// ── Fixture ─────────────────────────────────────────────────────────────────

/// A runtime on a file, with its clock in epoch milliseconds.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    clock: Arc<AtomicI64>,
    rt: SqliteRuntime,
}

/// The stored budgets of one run, in milliseconds from its start.
#[derive(Debug, PartialEq, Eq)]
struct Budgets {
    timeout_ms: Option<i64>,
    deadline_at: Option<i64>,
    sla_ms: Option<i64>,
    sla_deadline_at: Option<i64>,
    chain_ms: Option<i64>,
    chain_deadline_at: Option<i64>,
}

impl Fixture {
    /// A fixture whose clock reads `T0`, with no ceiling.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let mut rt = SqliteRuntime::open(&path).unwrap();
        for info in infos() {
            rt.register_workflow(&info);
        }
        let clock = Arc::new(AtomicI64::new(T0));
        let read = clock.clone();
        rt.set_clock(move || Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
        Self {
            _dir: dir,
            path,
            clock,
            rt,
        }
    }

    /// A fixture whose runtime has `ceilings`.
    fn with_ceilings(ceilings: RunCeilings) -> Self {
        let mut fixture = Self::new();
        fixture.rt.set_run_ceilings(ceilings);
        fixture
    }

    fn set_ms(&self, ms: i64) {
        self.clock.store(ms, Ordering::SeqCst);
    }

    /// Store `patch` for `name`, then write it through, as a route does.
    fn set(&self, name: &str, patch: RunDefaultPatch) {
        self.change(name, patch, false);
    }

    /// Clear the override of `name`, as a route does.
    fn clear(&self, name: &str) {
        self.change(name, RunDefaultPatch::default(), true);
    }

    fn change(&self, name: &str, patch: RunDefaultPatch, clear: bool) {
        let change = RunDefaultChange {
            workflow_name: name,
            patch,
            clear,
            actor: "ops",
            reason: Some("INC-1"),
        };
        let stored = run_defaults::write(&raw(&self.path), &change).expect("store the override");
        self.rt
            .run_defaults()
            .write_through(name, stored.map(|row| row.fields).unwrap_or_default());
    }

    fn budgets(&self, exec: ExecutionId) -> Budgets {
        raw(&self.path)
            .query_row(
                "SELECT execution_timeout_ms, deadline_at, sla_ms, sla_deadline_at, \
                 chain_execution_timeout_ms, chain_deadline_at \
                 FROM harvest_executions WHERE exec_id = ?1",
                rusqlite::params![exec.to_string()],
                |r| {
                    Ok(Budgets {
                        timeout_ms: r.get(0)?,
                        deadline_at: r.get(1)?,
                        sla_ms: r.get(2)?,
                        sla_deadline_at: r.get(3)?,
                        chain_ms: r.get(4)?,
                        chain_deadline_at: r.get(5)?,
                    })
                },
            )
            .unwrap()
    }

    /// The `(timeout, sla)` budgets of one run.
    fn hard_and_soft(&self, exec: ExecutionId) -> (Option<i64>, Option<i64>) {
        let budgets = self.budgets(exec);
        (budgets.timeout_ms, budgets.sla_ms)
    }

    /// The `(cap, deadline)` chain values of one run.
    fn chain(&self, exec: ExecutionId) -> (Option<i64>, Option<i64>) {
        let budgets = self.budgets(exec);
        (budgets.chain_ms, budgets.chain_deadline_at)
    }

    /// The run of `workflow_id`, which a batch or a throttle fire started.
    fn run_of(&self, name: &str, workflow_id: &str) -> ExecutionId {
        self.rt
            .newest_run_of_key(name, workflow_id)
            .unwrap()
            .expect("a run of the key")
    }

    /// The runs of the type `name`.
    fn runs_of(&self, name: &str) -> Vec<ExecutionId> {
        self.rt
            .list_executions(&ExecutionFilter::new().workflow_name(name))
            .unwrap()
            .executions
            .iter()
            .map(|run| run.exec_id.value().unwrap().parse().unwrap())
            .collect()
    }

    /// Send `go` to `exec` and drive it to its end.
    async fn finish(&mut self, exec: ExecutionId) -> RunState {
        self.rt.send_signal(exec, "go", json!(null)).unwrap();
        self.rt.run_until_blocked(exec).await.unwrap()
    }

    /// Check that the history of `exec` replays on the core engine.
    ///
    /// It reads the history at once, so the future holds no runtime.
    fn assert_replays(&self, exec: ExecutionId) -> impl Future<Output = ()> + Send + use<> {
        let summary = self.rt.describe(exec).unwrap().summary;
        let name = summary.workflow_name.value().expect("a stored type");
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

/// The stored column of `n` seconds. A column is an `Option`.
#[allow(clippy::unnecessary_wraps)]
const fn secs(n: i64) -> Option<i64> {
    Some(n * SEC)
}

fn sla_patch(secs: u64) -> RunDefaultPatch {
    RunDefaultPatch {
        sla: Some(Some(Duration::from_secs(secs))),
        ..RunDefaultPatch::default()
    }
}

fn timeout_patch(secs: u64) -> RunDefaultPatch {
    RunDefaultPatch {
        execution_timeout: Some(Some(Duration::from_secs(secs))),
        ..RunDefaultPatch::default()
    }
}

fn chain_patch(secs: u64) -> RunDefaultPatch {
    RunDefaultPatch {
        chain_execution_timeout: Some(Some(Duration::from_secs(secs))),
        ..RunDefaultPatch::default()
    }
}

fn active_patch(max: u32) -> RunDefaultPatch {
    RunDefaultPatch {
        quota: QuotaLimitsPatch {
            max_active_executions: Some(Some(max)),
            ..QuotaLimitsPatch::default()
        },
        ..RunDefaultPatch::default()
    }
}

fn start(f: &mut Fixture, name: &str) -> ExecutionId {
    f.rt.start_workflow(name, json!({})).unwrap()
}

// ── SLA and execution timeout ───────────────────────────────────────────────

/// A new start takes the SLA override. A run in flight keeps its deadline,
/// and another type keeps its code value.
#[tokio::test]
async fn an_override_sla_sets_the_deadline_of_a_new_start() {
    let mut f = Fixture::new();
    let before = start(&mut f, "rd_sla");
    assert_eq!(f.hard_and_soft(before), (None, secs(3 * 3600)));

    f.set("rd_sla", sla_patch(300));
    let after = start(&mut f, "rd_sla");
    assert_eq!(f.hard_and_soft(after), (None, secs(300)));
    assert_eq!(f.budgets(after).sla_deadline_at, Some(T0 + 300 * SEC));
    assert_eq!(
        f.hard_and_soft(before),
        (None, secs(3 * 3600)),
        "a run in flight keeps its deadline"
    );

    let other = start(&mut f, "rd_other");
    assert_eq!(f.hard_and_soft(other), (None, secs(3 * 3600)));

    for exec in [before, after, other] {
        f.rt.run_until_blocked(exec).await.unwrap();
        f.finish(exec).await;
        f.assert_replays(exec).await;
    }
}

/// A stored DAG type takes the override of its own name. The policy of the
/// `harvest_stored_dag` handler serves it, and the override key stays the
/// whole type, so another name keeps no deadline.
#[tokio::test]
async fn a_stored_dag_type_takes_the_override_of_its_name() {
    let mut f = Fixture::new();
    f.rt.register_workflow(&autumn_harvest::stored_dag::workflow_info());
    f.set("harvest_stored_dag@nightly", sla_patch(300));
    let nightly = start(&mut f, "harvest_stored_dag@nightly");
    assert_eq!(f.hard_and_soft(nightly), (None, secs(300)));
    let other = start(&mut f, "harvest_stored_dag@weekly");
    assert_eq!(f.hard_and_soft(other), (None, None));
}

/// A clear returns a new start to the code value.
#[tokio::test]
async fn clearing_the_override_restores_the_code_value() {
    let mut f = Fixture::new();
    f.set("rd_sla", sla_patch(300));
    let set = start(&mut f, "rd_sla");
    assert_eq!(f.hard_and_soft(set), (None, secs(300)));
    f.clear("rd_sla");
    let cleared = start(&mut f, "rd_sla");
    assert_eq!(f.hard_and_soft(cleared), (None, secs(3 * 3600)));
}

/// A timeout override below the SLA clamps the SLA.
#[tokio::test]
async fn an_override_timeout_below_the_sla_clamps_the_sla() {
    let mut f = Fixture::new();
    f.set("rd_sla", timeout_patch(600));
    let exec = start(&mut f, "rd_sla");
    assert_eq!(f.hard_and_soft(exec), (secs(600), secs(600)));
    assert_eq!(f.budgets(exec).deadline_at, Some(T0 + 600 * SEC));
    f.rt.run_until_blocked(exec).await.unwrap();
    f.finish(exec).await;
    f.assert_replays(exec).await;
}

/// The fleet execution ceiling caps an override, as it caps a code value.
#[tokio::test]
async fn the_fleet_execution_ceiling_caps_the_override() {
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_execution_timeout: Some(Duration::from_mins(30)),
        ..RunCeilings::default()
    });
    f.set("rd_sla", timeout_patch(7200));
    let exec = start(&mut f, "rd_sla");
    assert_eq!(f.hard_and_soft(exec), (secs(1800), secs(1800)));
}

// ── In-flight recompute ─────────────────────────────────────────────────────

/// Recompute the SLA of the in-flight runs of `name` on the file of `f`.
fn recompute(
    f: &Fixture,
    name: &str,
    code_sla: Option<Duration>,
    sla: Option<Duration>,
) -> autumn_harvest::run_defaults::Recompute {
    run_defaults::recompute_in_flight_sla(&raw(&f.path), None, name, code_sla, sla)
        .expect("recompute")
}

const THREE_HOURS: Option<Duration> = Some(Duration::from_hours(3));

/// The recompute moves only the open runs of the type that have not
/// breached. Each run keeps its SLA anchor. The breach scan then fires on
/// the new deadline. `the_recompute_moves_in_flight_runs_and_the_scanner_fires`
/// of `run_defaults_integration.rs` is the Postgres twin.
#[tokio::test]
async fn the_recompute_moves_the_open_runs_and_keeps_the_anchor() {
    let mut f = Fixture::new();
    let running = start(&mut f, "rd_sla");
    let done = start(&mut f, "rd_sla");
    let breached = start(&mut f, "rd_sla");
    let other = start(&mut f, "rd_other");
    for exec in [running, done, breached, other] {
        f.rt.run_until_blocked(exec).await.unwrap();
    }
    f.finish(done).await;
    raw(&f.path)
        .execute(
            "UPDATE harvest_executions SET sla_breached = 1 WHERE exec_id = ?1",
            rusqlite::params![breached.to_string()],
        )
        .unwrap();

    f.set_ms(T0 + 10 * MINUTE);
    f.set("rd_sla", sla_patch(60));
    let moved = recompute(&f, "rd_sla", THREE_HOURS, Some(Duration::from_mins(1)));
    assert_eq!((moved.moved, moved.superseded), (1, false));
    assert_eq!(f.budgets(running).sla_ms, secs(60));
    assert_eq!(
        f.budgets(running).sla_deadline_at,
        Some(T0 + 60 * SEC),
        "the run keeps its anchor at its start"
    );
    assert_eq!(
        f.budgets(running).deadline_at,
        None,
        "the hard deadline stays"
    );
    for exec in [done, breached, other] {
        assert_eq!(f.budgets(exec).sla_ms, secs(3 * 3600));
    }

    let again = recompute(&f, "rd_sla", THREE_HOURS, Some(Duration::from_mins(1)));
    assert_eq!(again.moved, 0, "a moved run does not move twice");

    f.rt.poll_once().await.unwrap();
    let flagged = |exec: ExecutionId| -> bool {
        raw(&f.path)
            .query_row(
                "SELECT sla_breached FROM harvest_executions WHERE exec_id = ?1",
                rusqlite::params![exec.to_string()],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
            == 1
    };
    assert!(flagged(running), "the moved run is past its SLA");
    assert!(!flagged(other), "another type keeps its deadline");

    f.finish(running).await;
    f.finish(other).await;
    for exec in [running, done, other] {
        f.assert_replays(exec).await;
    }
}

/// The new SLA clamps to the execution timeout of the run, as at start. A
/// run whose SLA already holds that value does not move. `None` removes the
/// SLA and its deadline.
#[tokio::test]
async fn the_recompute_clamps_to_the_run_timeout() {
    let mut f = Fixture::new();
    let exec = start(&mut f, "rd_batch");
    f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(f.hard_and_soft(exec), (secs(3600), secs(3600)));

    f.set("rd_batch", sla_patch(2 * 3600));
    let clamped = recompute(&f, "rd_batch", THREE_HOURS, Some(Duration::from_hours(2)));
    assert_eq!(clamped.moved, 0, "the clamp keeps the one-hour SLA");

    f.set("rd_batch", sla_patch(1800));
    let moved = recompute(&f, "rd_batch", THREE_HOURS, Some(Duration::from_mins(30)));
    assert_eq!(moved.moved, 1);
    assert_eq!(f.hard_and_soft(exec), (secs(3600), secs(1800)));
    assert_eq!(f.budgets(exec).sla_deadline_at, Some(T0 + 30 * MINUTE));

    f.clear("rd_batch");
    let removed = recompute(&f, "rd_batch", None, None);
    assert_eq!(removed.moved, 1);
    assert_eq!(f.budgets(exec).sla_ms, None);
    assert_eq!(f.budgets(exec).sla_deadline_at, None);
    assert_eq!(f.budgets(exec).deadline_at, Some(T0 + HOUR));

    f.finish(exec).await;
    f.assert_replays(exec).await;
}

// ── Batch start ─────────────────────────────────────────────────────────────

fn batch_item(name: &str, workflow_id: &str) -> BatchStartItem {
    BatchStartItem {
        workflow_name: name.to_string(),
        workflow_id: Some(workflow_id.to_string()),
        input: Some(json!({ "tenant_id": "acme" })),
        search_attributes: None,
        idempotency_key: None,
        context_headers: None,
        priority: None,
        fairness_key: None,
    }
}

fn batch(f: &mut Fixture, atomic: bool, items: Vec<BatchStartItem>) -> Vec<BatchStartItemStatus> {
    match f
        .rt
        .batch_start(&BatchStartRequest { items, atomic })
        .unwrap()
    {
        BatchStartReport::Results(results) => results.into_iter().map(|r| r.status).collect(),
        other @ BatchStartReport::Rejected { .. } => panic!("expected results, got {other:?}"),
    }
}

/// Start one item of `rd_throttled` that takes the token, and one that
/// defers. Fire the deferred one. Return both runs.
async fn throttled_batch(f: &mut Fixture) -> (ExecutionId, ExecutionId) {
    let statuses = batch(
        f,
        false,
        vec![
            batch_item("rd_throttled", "paced-now"),
            batch_item("rd_throttled", "paced-later"),
        ],
    );
    assert_eq!(
        statuses,
        [
            BatchStartItemStatus::Started,
            BatchStartItemStatus::Deferred
        ]
    );
    f.set_ms(T0 + 2 * HOUR);
    f.rt.run_until_idle().await.unwrap();
    (
        f.run_of("rd_throttled", "paced-now"),
        f.run_of("rd_throttled", "paced-later"),
    )
}

/// A batch start, best-effort and atomic, takes the timeout override. The
/// declared three-hour SLA clamps to it.
#[tokio::test]
async fn a_batch_start_takes_the_timeout_override() {
    let mut f = Fixture::new();
    batch(&mut f, false, vec![batch_item("rd_batch", "bulk-code")]);
    assert_eq!(
        f.hard_and_soft(f.run_of("rd_batch", "bulk-code")),
        (secs(3600), secs(3600)),
        "with no override, the declared 1h timeout applies"
    );

    f.set("rd_batch", timeout_patch(600));
    batch(
        &mut f,
        false,
        vec![batch_item("rd_batch", "bulk-best-effort")],
    );
    batch(&mut f, true, vec![batch_item("rd_batch", "bulk-atomic")]);
    for workflow_id in ["bulk-best-effort", "bulk-atomic"] {
        let exec = f.run_of("rd_batch", workflow_id);
        assert_eq!(
            f.hard_and_soft(exec),
            (secs(600), secs(600)),
            "{workflow_id}: the 10m override is the deadline"
        );
        f.rt.run_until_blocked(exec).await.unwrap();
        f.finish(exec).await;
        f.assert_replays(exec).await;
    }
}

/// A throttled batch start takes the override, on the item that takes the
/// token and on the item that the drive fires later.
#[tokio::test]
async fn a_throttled_batch_start_takes_the_timeout_override() {
    let mut f = Fixture::new();
    f.set("rd_throttled", timeout_patch(600));
    let (now, later) = throttled_batch(&mut f).await;
    assert_eq!(f.hard_and_soft(now), (secs(600), secs(600)));
    assert_eq!(
        f.hard_and_soft(later),
        (secs(600), secs(600)),
        "the deferred fire keeps the override deadline"
    );
    // The fire waits two hours, so the first run passed its deadline.
    f.assert_replays(now).await;
    f.finish(later).await;
    f.assert_replays(later).await;
}

/// The fleet ceiling caps the override on each batch path, and the SLA
/// clamps to the capped timeout.
#[tokio::test]
async fn the_fleet_ceiling_caps_a_batch_start_override() {
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_execution_timeout: Some(Duration::from_mins(30)),
        ..RunCeilings::default()
    });
    for name in ["rd_batch", "rd_throttled"] {
        f.set(name, timeout_patch(7200));
    }
    batch(&mut f, false, vec![batch_item("rd_batch", "bulk-capped")]);
    batch(
        &mut f,
        true,
        vec![batch_item("rd_batch", "bulk-capped-atomic")],
    );
    let (now, later) = throttled_batch(&mut f).await;
    for (path, id) in [
        ("immediate", f.run_of("rd_batch", "bulk-capped")),
        (
            "immediate, atomic",
            f.run_of("rd_batch", "bulk-capped-atomic"),
        ),
        ("throttled, token", now),
        ("throttled, deferred", later),
    ] {
        assert_eq!(
            f.hard_and_soft(id),
            (secs(1800), secs(1800)),
            "{path}: the 30m ceiling caps the 2h override and the 3h SLA"
        );
    }
}

// ── Chain cap ───────────────────────────────────────────────────────────────

/// A chain override applies to the next chain. A chain in flight keeps its
/// stored deadline, and another type keeps its code value.
#[tokio::test]
async fn a_chain_override_applies_to_the_next_chain() {
    let mut f = Fixture::new();
    let before = start(&mut f, "rd_chain");
    let stored_before = f.chain(before);
    assert_eq!(stored_before, (secs(3600), Some(T0 + HOUR)));

    f.set("rd_chain", chain_patch(7200));
    let after = start(&mut f, "rd_chain");
    assert_eq!(f.chain(after), (secs(7200), Some(T0 + 2 * HOUR)));
    assert_eq!(
        f.chain(before),
        stored_before,
        "a chain in flight keeps its stored deadline"
    );
    let other = start(&mut f, "rd_sla");
    assert_eq!(f.chain(other), (None, None));

    for exec in [before, after] {
        f.rt.run_until_blocked(exec).await.unwrap();
        f.finish(exec).await;
        f.assert_replays(exec).await;
    }
}

/// An override can set a chain cap that code leaves unset. The SLA keeps
/// its code value.
#[tokio::test]
async fn a_chain_override_sets_a_cap_that_code_leaves_unset() {
    let mut f = Fixture::new();
    f.set("rd_sla", chain_patch(600));
    let exec = start(&mut f, "rd_sla");
    assert_eq!(f.chain(exec), (secs(600), Some(T0 + 600 * SEC)));
    assert_eq!(f.hard_and_soft(exec), (None, secs(3 * 3600)));
}

/// The fleet chain ceiling caps the override. An override below it stays.
#[tokio::test]
async fn the_fleet_chain_ceiling_caps_the_override() {
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_chain_timeout: Some(Duration::from_hours(2)),
        ..RunCeilings::default()
    });
    f.set("rd_chain", chain_patch(10 * 3600));
    let capped = start(&mut f, "rd_chain");
    assert_eq!(f.chain(capped), (secs(7200), Some(T0 + 2 * HOUR)));

    f.set("rd_chain", chain_patch(1800));
    let below = start(&mut f, "rd_chain");
    assert_eq!(f.chain(below), (secs(1800), Some(T0 + 1800 * SEC)));
}

// ── Successors ──────────────────────────────────────────────────────────────

/// Drive `root` to its continue-as-new and return the successor.
async fn successor_of(f: &mut Fixture, root: ExecutionId) -> ExecutionId {
    match f.rt.run_until_blocked(root).await.unwrap() {
        RunState::ContinuedAsNew(next) => next,
        other => panic!("the root continues as new: {other:?}"),
    }
}

/// A same-type successor keeps the stored chain deadline, and the values of
/// its run. The next chain that starts takes the override.
#[tokio::test]
async fn a_same_type_successor_keeps_the_stored_chain_deadline() {
    let mut f = Fixture::new();
    let root = start(&mut f, "rd_from");
    f.set(
        "rd_from",
        RunDefaultPatch {
            execution_timeout: Some(Some(Duration::from_secs(600))),
            chain_execution_timeout: Some(Some(Duration::from_hours(3))),
            ..RunDefaultPatch::default()
        },
    );
    f.set_ms(T0 + 10 * MINUTE);
    let successor = successor_of(&mut f, root).await;
    assert_eq!(f.chain(successor), f.chain(root));
    assert_eq!(f.chain(successor), (secs(3600), Some(T0 + HOUR)));
    assert_eq!(
        f.hard_and_soft(successor),
        (secs(3600), None),
        "a same-type successor keeps the timeout of its run"
    );

    let next = start(&mut f, "rd_from");
    assert_eq!(
        f.chain(next),
        (secs(3 * 3600), Some(T0 + 10 * MINUTE + 3 * HOUR))
    );
    assert_eq!(f.hard_and_soft(next), (secs(600), None));

    f.rt.run_until_blocked(successor).await.unwrap();
    f.finish(successor).await;
    f.assert_replays(root).await;
    f.assert_replays(successor).await;
}

/// A cross-type successor keeps the stored chain deadline, even when its
/// target type has an override.
#[tokio::test]
async fn a_cross_type_successor_keeps_the_stored_chain_deadline() {
    let mut f = Fixture::new();
    let root =
        f.rt.start_workflow("rd_from", json!({ "next_type": "rd_to" }))
            .unwrap();
    f.set("rd_to", chain_patch(3 * 3600));
    f.set_ms(T0 + 10 * MINUTE);
    let successor = successor_of(&mut f, root).await;
    assert_eq!(f.runs_of("rd_to"), [successor]);
    assert_eq!(f.chain(successor), f.chain(root));
    assert_eq!(f.chain(successor), (secs(3600), Some(T0 + HOUR)));

    f.rt.run_until_blocked(successor).await.unwrap();
    f.finish(successor).await;
    f.assert_replays(root).await;
    f.assert_replays(successor).await;
}

/// A cross-type successor is a new run of its target type. It takes the
/// timeout and the SLA override of that type, as on Postgres.
#[tokio::test]
async fn a_cross_type_successor_takes_the_run_overrides_of_its_target() {
    let mut f = Fixture::new();
    let root =
        f.rt.start_workflow("rd_from", json!({ "next_type": "rd_to" }))
            .unwrap();
    f.set(
        "rd_to",
        RunDefaultPatch {
            execution_timeout: Some(Some(Duration::from_secs(600))),
            sla: Some(Some(Duration::from_secs(300))),
            ..RunDefaultPatch::default()
        },
    );
    f.set_ms(T0 + 10 * MINUTE);
    let successor = successor_of(&mut f, root).await;
    let budgets = f.budgets(successor);
    assert_eq!(
        (budgets.timeout_ms, budgets.deadline_at),
        (secs(600), Some(T0 + 10 * MINUTE + 600 * SEC))
    );
    assert_eq!(budgets.sla_ms, secs(300));
    assert_eq!(f.chain(successor), (secs(3600), Some(T0 + HOUR)));
}

// ── Children ────────────────────────────────────────────────────────────────

/// An awaited child takes the overrides of its type, as the Postgres child
/// path does.
#[tokio::test]
async fn an_awaited_child_takes_the_overrides_of_its_type() {
    let mut f = Fixture::new();
    f.set(
        "rd_batch",
        RunDefaultPatch {
            execution_timeout: Some(Some(Duration::from_secs(600))),
            sla: Some(Some(Duration::from_secs(300))),
            chain_execution_timeout: Some(Some(Duration::from_hours(2))),
            ..RunDefaultPatch::default()
        },
    );
    let parent = start(&mut f, "rd_parent");
    f.rt.run_until_blocked(parent).await.unwrap();
    let [child] = f.runs_of("rd_batch")[..] else {
        panic!("one child");
    };
    assert_eq!(f.hard_and_soft(child), (secs(600), secs(300)));
    assert_eq!(f.chain(child), (secs(7200), Some(T0 + 2 * HOUR)));
    f.finish(child).await;
    f.rt.run_until_blocked(parent).await.unwrap();
    f.assert_replays(parent).await;
    f.assert_replays(child).await;
}

/// A detached child takes only the SLA override. It resolves no timeout and
/// no chain cap, as on Postgres.
#[tokio::test]
async fn a_detached_child_takes_only_the_sla_override() {
    let mut f = Fixture::new();
    f.set(
        "rd_batch",
        RunDefaultPatch {
            execution_timeout: Some(Some(Duration::from_secs(600))),
            sla: Some(Some(Duration::from_secs(300))),
            chain_execution_timeout: Some(Some(Duration::from_hours(2))),
            ..RunDefaultPatch::default()
        },
    );
    let parent = start(&mut f, "rd_detacher");
    f.rt.run_until_blocked(parent).await.unwrap();
    let [child] = f.runs_of("rd_batch")[..] else {
        panic!("one child");
    };
    assert_eq!(f.hard_and_soft(child), (None, secs(300)));
    assert_eq!(f.chain(child), (None, None));
    f.finish(parent).await;
    f.assert_replays(parent).await;
}

// ── The cache ───────────────────────────────────────────────────────────────

/// A warm cache sends no query. The probe renames the table away, so a
/// query would fail.
#[tokio::test]
async fn a_warm_cache_sends_no_query() {
    let mut f = Fixture::new();
    run_defaults::write(
        &raw(&f.path),
        &RunDefaultChange {
            workflow_name: "rd_sla",
            patch: sla_patch(300),
            clear: false,
            actor: "ops",
            reason: None,
        },
    )
    .unwrap();
    assert!(f.rt.refresh_run_defaults().expect("cold load"));

    let rename = |from: &str, to: &str| {
        raw(&f.path)
            .execute_batch(&format!("ALTER TABLE {from} RENAME TO {to}"))
            .unwrap();
    };
    rename(
        "harvest_run_default_overrides",
        "harvest_run_default_overrides_away",
    );
    let warm = f.rt.refresh_run_defaults();
    let exec = f.rt.start_workflow("rd_sla", json!({}));
    rename(
        "harvest_run_default_overrides_away",
        "harvest_run_default_overrides",
    );
    assert!(!warm.expect("a warm refresh sends no query"));
    assert_eq!(f.hard_and_soft(exec.unwrap()), (None, secs(300)));

    // A stale cache does send its query, so the rename above was a real probe.
    rename(
        "harvest_run_default_overrides",
        "harvest_run_default_overrides_away",
    );
    let cold = run_defaults::refresh_if_stale(&RunDefaultsCache::new(), &raw(&f.path));
    rename(
        "harvest_run_default_overrides_away",
        "harvest_run_default_overrides",
    );
    assert!(cold.is_err(), "a cold refresh must query the table");
}

/// A change made by another writer reaches the runtime within one TTL, and
/// not before it. The drive refreshes the cache.
#[tokio::test]
async fn another_process_sees_a_change_within_the_ttl() {
    let mut f = Fixture::new();
    assert!(f.rt.refresh_run_defaults().expect("load"));
    let first = start(&mut f, "rd_sla");
    assert_eq!(f.hard_and_soft(first), (None, secs(3 * 3600)));

    run_defaults::write(
        &raw(&f.path),
        &RunDefaultChange {
            workflow_name: "rd_sla",
            patch: sla_patch(300),
            clear: false,
            actor: "ops",
            reason: None,
        },
    )
    .unwrap();
    assert!(!f.rt.refresh_run_defaults().expect("warm"));
    let inside = start(&mut f, "rd_sla");
    assert_eq!(
        f.hard_and_soft(inside),
        (None, secs(3 * 3600)),
        "inside the TTL the old snapshot holds"
    );

    tokio::time::sleep(RUN_DEFAULTS_TTL).await;
    f.rt.poll_once().await.unwrap();
    assert!(
        f.rt.run_defaults().get("rd_sla").is_some(),
        "the drive reloads a stale cache"
    );
    let after = start(&mut f, "rd_sla");
    assert_eq!(f.hard_and_soft(after), (None, secs(300)));
}

/// An installed cache belongs to its owner. The runtime never reloads it
/// from its own file, so a change in the file stays out until the owner
/// loads it.
#[tokio::test]
async fn an_installed_cache_is_never_reloaded_by_the_runtime() {
    let mut f = Fixture::new();
    let shared = Arc::new(RunDefaultsCache::new());
    f.rt.set_run_defaults(Arc::clone(&shared));
    run_defaults::write(
        &raw(&f.path),
        &RunDefaultChange {
            workflow_name: "rd_sla",
            patch: sla_patch(300),
            clear: false,
            actor: "ops",
            reason: None,
        },
    )
    .unwrap();
    f.rt.poll_once().await.unwrap();
    let exec = start(&mut f, "rd_sla");
    assert_eq!(f.hard_and_soft(exec), (None, secs(3 * 3600)));
    assert!(shared.get("rd_sla").is_none());

    run_defaults::refresh_if_stale(&shared, &raw(&f.path)).unwrap();
    let after = start(&mut f, "rd_sla");
    assert_eq!(
        f.hard_and_soft(after),
        (None, secs(300)),
        "the owner loads the shared cache"
    );
    assert!(Arc::ptr_eq(f.rt.run_defaults(), &shared));
}

// ── Start paths ─────────────────────────────────────────────────────────────

fn uws(workflow_id: &str) -> UpdateWithStart<'_> {
    UpdateWithStart {
        workflow_name: "rd_uws",
        workflow_id,
        input: json!({}),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        update_name: "poke",
        update_input: json!(1),
        update_id: UpdateId::new(),
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: false,
    }
}

/// An update-with-start takes the overrides.
#[tokio::test]
async fn update_with_start_takes_the_overrides() {
    let mut f = Fixture::new();
    f.set(
        "rd_uws",
        RunDefaultPatch {
            execution_timeout: Some(Some(Duration::from_hours(3))),
            sla: Some(Some(Duration::from_mins(10))),
            chain_execution_timeout: Some(Some(Duration::from_hours(4))),
            ..RunDefaultPatch::default()
        },
    );
    let outcome = f.rt.update_with_start(uws("uws-1")).await.unwrap();
    assert!(outcome.started_fresh);
    let exec = outcome.exec_id;
    assert_eq!(f.hard_and_soft(exec), (secs(3 * 3600), secs(600)));
    assert_eq!(f.chain(exec), (secs(4 * 3600), Some(T0 + 4 * HOUR)));
    f.finish(exec).await;
    f.assert_replays(exec).await;
}

/// The fleet chain ceiling caps the override of an update-with-start.
#[tokio::test]
async fn the_fleet_chain_ceiling_caps_an_update_with_start_run() {
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_chain_timeout: Some(Duration::from_hours(5)),
        ..RunCeilings::default()
    });
    f.set("rd_uws", chain_patch(20 * 3600));
    let outcome = f.rt.update_with_start(uws("uws-2")).await.unwrap();
    assert_eq!(
        f.chain(outcome.exec_id),
        (secs(5 * 3600), Some(T0 + 5 * HOUR))
    );
}

/// A signal-with-start takes the overrides.
#[tokio::test]
async fn signal_with_start_takes_the_overrides() {
    let mut f = Fixture::new();
    f.set(
        "rd_sla",
        RunDefaultPatch {
            sla: Some(Some(Duration::from_secs(300))),
            chain_execution_timeout: Some(Some(Duration::from_hours(2))),
            ..RunDefaultPatch::default()
        },
    );
    let outcome =
        f.rt.signal_with_start(SignalWithStart {
            workflow_name: "rd_sla",
            workflow_id: "sws-1",
            input: json!({}),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            signal_name: "go",
            signal_payload: json!(1),
            idempotency_key: None,
            tenant: None,
            queue: None,
            load_shed: false,
        })
        .unwrap();
    assert!(outcome.started_fresh);
    assert_eq!(f.hard_and_soft(outcome.exec_id), (None, secs(300)));
    assert_eq!(f.chain(outcome.exec_id), (secs(7200), Some(T0 + 2 * HOUR)));
    let state = f.rt.run_until_blocked(outcome.exec_id).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    f.assert_replays(outcome.exec_id).await;
}

/// A schedule fire takes the overrides.
#[tokio::test]
async fn a_schedule_fire_takes_the_overrides() {
    let mut f = Fixture::new();
    f.set(
        "rd_sla",
        RunDefaultPatch {
            sla: Some(Some(Duration::from_secs(300))),
            execution_timeout: Some(Some(Duration::from_secs(600))),
            ..RunDefaultPatch::default()
        },
    );
    let schedule = WorkflowSchedule::new("rd_sla", Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!({}));
    f.rt.upsert_schedule(&schedule).unwrap();
    f.set_ms(T0 + MINUTE);
    f.rt.poll_once().await.unwrap();
    let [fired] = f.runs_of("rd_sla")[..] else {
        panic!("one fired run");
    };
    assert_eq!(f.hard_and_soft(fired), (secs(600), secs(300)));
    assert_eq!(f.budgets(fired).deadline_at, Some(T0 + MINUTE + 600 * SEC));
    f.finish(fired).await;
    f.assert_replays(fired).await;
}

// ── Quota ───────────────────────────────────────────────────────────────────

fn tenant_start(f: &mut Fixture, name: &str, tenant: &str) -> Result<ExecutionId, SqliteError> {
    f.rt.start_workflow(name, json!({ "tenant": tenant }))
}

fn assert_quota_exceeded(err: &SqliteError, resource: QuotaResource, limit: u64, current: u64) {
    let SqliteError::QuotaExceeded {
        key,
        resource: got,
        limit: got_limit,
        current: got_current,
        ..
    } = err
    else {
        panic!("expected QuotaExceeded, got {err:?}");
    };
    assert_eq!(key, "acme");
    assert_eq!(*got, resource);
    assert_eq!(*got_limit, limit);
    assert_eq!(*got_current, current);
}

/// A lower limit refuses new work. It never ends a run in flight.
#[tokio::test]
async fn a_lower_limit_refuses_new_work_and_keeps_the_runs_in_flight() {
    let mut f = Fixture::new();
    let mut live = Vec::new();
    for _ in 0..3 {
        live.push(tenant_start(&mut f, "rd_quota", "acme").unwrap());
    }
    f.set("rd_quota", active_patch(2));
    let err = tenant_start(&mut f, "rd_quota", "acme").unwrap_err();
    assert_quota_exceeded(&err, QuotaResource::ActiveExecutions, 2, 3);
    assert_eq!(
        f.runs_of("rd_quota").len(),
        3,
        "the refused start leaves no row"
    );
    for exec in &live {
        assert!(matches!(
            f.rt.outcome(*exec).unwrap(),
            ExecutionOutcome::Running
        ));
    }

    // Another tenant under the lower limit still starts.
    tenant_start(&mut f, "rd_quota", "globex").unwrap();

    // A run that ends frees one slot, but acme is still at the lower limit.
    f.rt.run_until_blocked(live[0]).await.unwrap();
    f.finish(live[0]).await;
    tenant_start(&mut f, "rd_quota", "acme").expect_err("2 active runs meet the lower limit");
    f.rt.run_until_blocked(live[1]).await.unwrap();
    f.finish(live[1]).await;
    tenant_start(&mut f, "rd_quota", "acme").unwrap();
    f.assert_replays(live[0]).await;
    f.assert_replays(live[1]).await;
}

/// A workflow retry continues a run that was admitted. A lower limit never
/// refuses it, as the code cap does not.
#[tokio::test]
async fn a_lower_limit_never_refuses_a_workflow_retry() {
    let mut f = Fixture::new();
    let attempts = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&attempts);
    f.rt.register_activity_raw(
        "count_attempt",
        ActivitySpec::new(1, move |_| {
            Ok(json!(seen.fetch_add(1, Ordering::SeqCst) + 1))
        }),
    );
    let first = tenant_start(&mut f, "rd_quota_flaky", "acme").unwrap();
    let blocker = tenant_start(&mut f, "rd_quota", "acme").unwrap();
    f.set("rd_quota_flaky", active_patch(1));
    tenant_start(&mut f, "rd_quota_flaky", "acme")
        .expect_err("a fresh start is refused at the lower limit");

    f.rt.run_until_blocked(first).await.unwrap();
    let retry =
        f.rt.successor(first)
            .unwrap()
            .expect("a retry continuation is exempt");
    f.set_ms(T0 + SEC);
    let state = f.rt.run_until_blocked(retry).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert!(matches!(
        f.rt.outcome(blocker).unwrap(),
        ExecutionOutcome::Running
    ));
    f.assert_replays(first).await;
    f.assert_replays(retry).await;
}

/// A run in flight meets admission only when it spawns a child. A lower cap
/// on the child type parks the parent with a backoff and never fails it. A
/// clear restores the code cap, and the parent completes.
#[tokio::test]
async fn a_lower_limit_defers_a_child_spawn_and_never_fails_the_parent() {
    let mut f = Fixture::new();
    let blocker =
        f.rt.start_workflow("rd_quota_child", json!({ "tenant": "acme", "wait": true }))
            .unwrap();
    f.set("rd_quota_child", active_patch(1));

    let parent = tenant_start(&mut f, "rd_quota_parent", "acme").unwrap();
    let state = f.rt.run_until_blocked(parent).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    assert!(
        matches!(f.rt.outcome(parent).unwrap(), ExecutionOutcome::Running),
        "the lower cap defers the parent and never fails it"
    );
    assert_eq!(
        f.runs_of("rd_quota_child"),
        [blocker],
        "the lower cap refuses the child spawn"
    );

    f.clear("rd_quota_child");
    f.set_ms(T0 + MINUTE);
    let state = f.rt.run_until_blocked(parent).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(
        f.runs_of("rd_quota_child").len(),
        2,
        "the code cap admits the child after the clear"
    );
    f.assert_replays(parent).await;
    f.rt.run_until_blocked(blocker).await.unwrap();
    f.finish(blocker).await;
    f.assert_replays(blocker).await;
}

/// A higher limit admits more runs. A clear restores the code limit.
#[tokio::test]
async fn a_higher_limit_admits_and_a_clear_restores_the_code_limit() {
    let mut f = Fixture::new();
    for _ in 0..3 {
        tenant_start(&mut f, "rd_quota", "acme").unwrap();
    }
    let err = tenant_start(&mut f, "rd_quota", "acme").unwrap_err();
    assert_quota_exceeded(&err, QuotaResource::ActiveExecutions, 3, 3);

    f.set("rd_quota", active_patch(4));
    tenant_start(&mut f, "rd_quota", "acme").unwrap();
    let err = tenant_start(&mut f, "rd_quota", "acme").unwrap_err();
    assert_quota_exceeded(&err, QuotaResource::ActiveExecutions, 4, 4);

    f.clear("rd_quota");
    let err = tenant_start(&mut f, "rd_quota", "acme").unwrap_err();
    assert_quota_exceeded(&err, QuotaResource::ActiveExecutions, 3, 4);
}

/// An override can add a cap that code leaves unset, on a type with another
/// admission cap.
#[tokio::test]
async fn an_override_can_add_a_dead_letter_cap() {
    let mut f = Fixture::new();
    f.rt.register_activity_raw("step", ActivitySpec::new(1, |_: Value| Ok(json!(null))));
    f.rt.set_history_event_hard_cap(Some(10));
    let seed = tenant_start(&mut f, "rd_dlq_loop", "acme").unwrap();
    let state = f.rt.run_until_blocked(seed).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(f.rt.list_dead_letters(10, None).unwrap().len(), 1);
    f.assert_replays(seed).await;
    tenant_start(&mut f, "rd_dlq_loop", "acme").unwrap();

    f.set(
        "rd_dlq_loop",
        RunDefaultPatch {
            quota: QuotaLimitsPatch {
                max_dead_letters: Some(Some(1)),
                ..QuotaLimitsPatch::default()
            },
            ..RunDefaultPatch::default()
        },
    );
    let err = tenant_start(&mut f, "rd_dlq_loop", "acme").unwrap_err();
    assert_quota_exceeded(&err, QuotaResource::DeadLetters, 1, 1);
}

/// A type with no admission cap admits each start, with an override stored.
#[tokio::test]
async fn a_type_with_no_admission_cap_admits_with_an_override_stored() {
    let mut f = Fixture::new();
    f.set("rd_capless", active_patch(1));
    for _ in 0..3 {
        tenant_start(&mut f, "rd_capless", "acme").unwrap();
    }
}

// ── Concurrency ─────────────────────────────────────────────────────────────

/// One run of the key, newest wins in code.
#[workflow(concurrency(key = "input.k", limit = 1, on_conflict = "cancel_running"))]
async fn rd_latest(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// A latest-wins policy keeps its code limit. A later drop of the override
/// would cancel runs in flight, so the override never applies to it.
#[tokio::test]
async fn a_latest_wins_policy_keeps_its_code_limit() {
    let mut f = Fixture::new();
    f.rt.register_workflow(&rd_latest_info());
    f.set(
        "rd_latest",
        RunDefaultPatch {
            concurrency_limit: Some(Some(3)),
            ..RunDefaultPatch::default()
        },
    );
    let first =
        f.rt.start_workflow("rd_latest", json!({ "k": "a" }))
            .unwrap();
    let second =
        f.rt.start_workflow("rd_latest", json!({ "k": "a" }))
            .unwrap();
    f.rt.run_until_blocked(first).await.unwrap();
    assert!(
        matches!(f.rt.outcome(first).unwrap(), ExecutionOutcome::Terminated(state) if state == "CANCELLED"),
        "the code limit of 1 supersedes the first run"
    );
    assert!(matches!(
        f.rt.outcome(second).unwrap(),
        ExecutionOutcome::Running
    ));
}

// ── Concurrency raise ───────────────────────────────────────────────────────

/// Waits for `go`. Five workflow tasks of each `k` run at a time.
#[workflow(concurrency(key = "input.k", limit = 5))]
async fn rd_keyed(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Another type with the policy of [`rd_keyed`].
#[workflow(concurrency(key = "input.k", limit = 5))]
async fn rd_keyed_other(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// The code concurrency policy of [`rd_keyed`].
fn keyed_code() -> autumn_harvest::concurrency::ConcurrencyPolicy {
    rd_keyed_info().concurrency.expect("a concurrency policy")
}

/// A patch that sets the concurrency limit to `limit`.
fn limit_patch(limit: u32) -> RunDefaultPatch {
    RunDefaultPatch {
        concurrency_limit: Some(Some(limit)),
        ..RunDefaultPatch::default()
    }
}

/// A fixture that registers [`rd_keyed`] and [`rd_keyed_other`].
fn keyed_fixture() -> Fixture {
    let mut f = Fixture::new();
    f.rt.register_workflow(&rd_keyed_info());
    f.rt.register_workflow(&rd_keyed_other_info());
    f
}

/// Start `name` with the key `k`.
fn keyed_start(f: &mut Fixture, name: &str, k: &str) -> ExecutionId {
    f.rt.start_workflow(name, json!({ "k": k })).unwrap()
}

/// The stored concurrency limit of `exec`.
fn stored_limit(f: &Fixture, exec: ExecutionId) -> Option<i64> {
    raw(&f.path)
        .query_row(
            "SELECT concurrency_limit FROM harvest_executions WHERE exec_id = ?1",
            rusqlite::params![exec.to_string()],
            |row| row.get(0),
        )
        .unwrap()
}

/// Set a column of `exec` with a raw update, as a fixture of the twin does.
fn raw_set(f: &Fixture, exec: ExecutionId, assignment: &str) {
    raw(&f.path)
        .execute(
            &format!("UPDATE harvest_executions SET {assignment} WHERE exec_id = ?1"),
            rusqlite::params![exec.to_string()],
        )
        .unwrap();
}

/// Raise the live runs of `rd_keyed` on the file of `f` to `limit`.
fn raise(f: &Fixture, control: Option<&rusqlite::Connection>, limit: u32) -> CapRaise {
    run_defaults::raise_live_concurrency_limits(
        &raw(&f.path),
        control,
        "rd_keyed",
        keyed_code(),
        limit,
    )
    .expect("raise")
}

/// A raise lifts the stored limit of each open run of the type, and
/// nothing else. A paused run is open, so it is lifted too. Twin:
/// `the_raise_pass_lifts_waiting_rows_only`.
#[tokio::test]
async fn the_raise_pass_lifts_live_runs_only() {
    let mut f = keyed_fixture();
    f.set("rd_keyed", limit_patch(1));
    f.set("rd_keyed_other", limit_patch(1));
    let running_a = keyed_start(&mut f, "rd_keyed", "a");
    let running_b = keyed_start(&mut f, "rd_keyed", "b");
    let paused = keyed_start(&mut f, "rd_keyed", "c");
    f.rt.pause_workflow(paused, Some("hold"), "ops").unwrap();
    let already_higher = keyed_start(&mut f, "rd_keyed", "d");
    raw_set(&f, already_higher, "concurrency_limit = 9");
    let no_key = keyed_start(&mut f, "rd_keyed", "e");
    raw_set(&f, no_key, "concurrency_key = NULL");
    let ended = keyed_start(&mut f, "rd_keyed", "f");
    raw_set(&f, ended, "state = 'CANCELLED'");
    let other_type = keyed_start(&mut f, "rd_keyed_other", "a");
    assert_eq!(stored_limit(&f, running_a), Some(1), "the start stores 1");
    f.set("rd_keyed", limit_patch(4));

    assert_eq!(
        raise(&f, None, 4),
        CapRaise {
            raised: 3,
            superseded: false
        }
    );
    assert_eq!(stored_limit(&f, running_a), Some(4));
    assert_eq!(stored_limit(&f, running_b), Some(4));
    assert_eq!(stored_limit(&f, paused), Some(4), "a paused run");
    assert_eq!(
        stored_limit(&f, already_higher),
        Some(9),
        "a raise never lowers a limit"
    );
    assert_eq!(stored_limit(&f, no_key), Some(1), "a run with no key");
    assert_eq!(stored_limit(&f, ended), Some(1), "a terminal run");
    assert_eq!(stored_limit(&f, other_type), Some(1), "another type");
}

/// A lower limit changes no stored limit. Twin: `a_lower_limit_changes_no_row`.
#[tokio::test]
async fn a_lower_limit_changes_no_run() {
    let mut f = keyed_fixture();
    let first = keyed_start(&mut f, "rd_keyed", "a");
    let second = keyed_start(&mut f, "rd_keyed", "b");
    f.set("rd_keyed", limit_patch(2));

    assert_eq!(raise(&f, None, 2).raised, 0);
    assert_eq!(stored_limit(&f, first), Some(5));
    assert_eq!(stored_limit(&f, second), Some(5));
}

/// The raise runs in batches and still reaches each open run. Twin:
/// `the_raise_pass_crosses_a_batch_boundary`.
#[tokio::test]
async fn the_raise_pass_crosses_a_batch_boundary() {
    let mut f = keyed_fixture();
    f.set("rd_keyed", limit_patch(1));
    let rows = usize::try_from(RECOMPUTE_BATCH).expect("batch fits") + 1;
    let runs: Vec<ExecutionId> = (0..rows)
        .map(|i| keyed_start(&mut f, "rd_keyed", &format!("k{i}")))
        .collect();
    f.set("rd_keyed", limit_patch(2));

    let raised = raise(&f, None, 2);

    assert_eq!(raised.raised, u64::try_from(rows).expect("fits"));
    assert!(!raised.superseded);
    let first = runs.first().copied().expect("a first run");
    let last = runs.last().copied().expect("a last run");
    assert_eq!(stored_limit(&f, first), Some(2));
    assert_eq!(stored_limit(&f, last), Some(2), "the run past the batch");
}

/// A newer change stops an older raise, so two changes never undo each
/// other. Twin: `a_newer_change_stops_the_raise`.
#[tokio::test]
async fn a_newer_change_stops_the_raise() {
    let mut f = keyed_fixture();
    f.set("rd_keyed", limit_patch(1));
    let waiting = keyed_start(&mut f, "rd_keyed", "a");
    f.set("rd_keyed", limit_patch(2));

    assert_eq!(
        raise(&f, None, 6),
        CapRaise {
            raised: 0,
            superseded: true
        }
    );
    assert_eq!(stored_limit(&f, waiting), Some(1));
}

/// With no stored override, a raise to the code limit runs and is not
/// superseded. Twin: `a_cleared_override_raises_to_the_code_limit`.
#[tokio::test]
async fn a_cleared_override_raises_to_the_code_limit() {
    let mut f = keyed_fixture();
    f.set("rd_keyed", limit_patch(1));
    let waiting = keyed_start(&mut f, "rd_keyed", "a");
    f.clear("rd_keyed");

    let raised = raise(&f, None, 5);
    assert_eq!(raised.raised, 1);
    assert!(!raised.superseded);
    assert_eq!(stored_limit(&f, waiting), Some(5));
}

/// A raise on a tenant file reads the override of the control file, as a
/// Postgres raise on another shard reads the default shard. Twin:
/// `a_raise_on_another_shard_waits_for_the_override_lock`.
#[tokio::test]
async fn a_raise_on_a_tenant_file_reads_the_control_file() {
    let mut f = keyed_fixture();
    f.set("rd_keyed", limit_patch(1));
    let waiting = keyed_start(&mut f, "rd_keyed", "a");
    let dir = tempfile::tempdir().unwrap();
    let control_path = dir.path().join("control.db");
    drop(SqliteRuntime::open(&control_path).unwrap());
    let control = raw(&control_path);
    let change = |limit: u32| RunDefaultChange {
        workflow_name: "rd_keyed",
        patch: limit_patch(limit),
        clear: false,
        actor: "ops",
        reason: None,
    };
    run_defaults::write(&control, &change(2)).unwrap();

    assert_eq!(
        raise(&f, Some(&control), 4),
        CapRaise {
            raised: 0,
            superseded: true
        },
        "the control file holds a newer limit"
    );
    run_defaults::write(&control, &change(4)).unwrap();
    assert_eq!(
        raise(&f, Some(&control), 4),
        CapRaise {
            raised: 1,
            superseded: false
        }
    );
    assert_eq!(stored_limit(&f, waiting), Some(4));
}
