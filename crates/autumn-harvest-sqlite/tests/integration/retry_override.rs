//! The operator override of a workflow retry policy on the `SQLite` backend.
//!
//! A failure applies the retry fields of the run-default override over the
//! stored policy of the run, as the Postgres failure path does. A schedule
//! policy carries its source in the stored JSON, and the override does not
//! apply to it. The fleet ceiling on `max_attempts` clamps each start and
//! the override at the failure.
//!
//! These tests mirror `retry_override_db_tests.rs` in the core crate and the
//! runtime parts of `retry_override_integration.rs` in the plugin crate. A
//! test sets an override as a route does: it writes the row, then writes it
//! through to the cache of the runtime. Each history here replays on the
//! core `WorkflowReplayer`.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::time::Duration;

use autumn_harvest::ParentClosePolicy;
use autumn_harvest::WorkflowInfo;
use autumn_harvest::policy::{
    JitterPolicy, OverlapPolicy, RetryPolicy, Schedule, WorkflowSchedule,
};
use autumn_harvest::prelude::*;
use autumn_harvest::run_default_rules::RunDefaultChange;
use autumn_harvest::run_defaults::RunDefaultPatch;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::workflow_retry::{
    RetryLimits, RetryLimitsPatch, RetryPolicySource, SCHEDULE_SOURCE, SOURCE_KEY, encode_stored,
};
use autumn_harvest_sqlite::{
    ActivitySpec, BackfillRequest, RunCeilings, ScheduleTrigger, SqliteRerunRequest, SqliteRuntime,
    run_defaults,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const SEC: i64 = 1_000;
const MINUTE: i64 = 60 * SEC;
const HOUR: i64 = 60 * MINUTE;

/// A policy with no jitter, so each delay is exact.
const fn policy(max_attempts: u32, interval_ms: u64) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        initial_interval: Duration::from_millis(interval_ms),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_millis(interval_ms),
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

/// The policy of the plugin twins: 5 attempts, 250 ms, capped at 10 s.
fn code_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 5,
        initial_interval: Duration::from_millis(250),
        backoff_coefficient: 2.0,
        max_interval: Duration::from_secs(10),
        non_retryable_errors: vec!["Fatal".to_string()],
        jitter: JitterPolicy::None,
    }
}

// ── Workflows ───────────────────────────────────────────────────────────────

/// Always fails, with two attempts in code.
#[workflow(retry = policy(2, 0))]
async fn ro_fail_two(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Err("transient".to_string())
}

/// Always fails, with three attempts in code.
#[workflow(retry = policy(3, 0))]
async fn ro_fail_three(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Err("transient".to_string())
}

/// Always fails, with one attempt in code.
#[workflow(retry = policy(1, 0))]
async fn ro_fail_one(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Err("transient".to_string())
}

/// Always fails, with five attempts in code.
#[workflow(retry = policy(5, 0))]
async fn ro_fail_five(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Err("transient".to_string())
}

/// Always fails, with three attempts ten seconds apart.
#[workflow(retry = policy(3, 10_000))]
async fn ro_slow_three(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Err("transient".to_string())
}

/// Always fails, with two attempts ten seconds apart.
#[workflow(retry = policy(2, 10_000))]
async fn ro_slow_two(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Err("transient".to_string())
}

/// Fails its first attempt. The retry, three seconds later, completes.
#[workflow(retry = policy(2, 3_000))]
async fn ro_fail_once(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let attempt = ctx
        .execute_activity_raw("attempt", json!(null), "default")
        .await
        .map_err(|e| e.to_string())?;
    if attempt == json!(1) {
        return Err("transient".to_string());
    }
    Ok(json!("done"))
}

/// Waits for `go`, then completes.
#[workflow(retry = policy(3, 0))]
async fn ro_wait(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

/// Always fails. A schedule with its own policy starts it.
#[workflow(retry = policy(3, 0))]
async fn ro_tick_own(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Err("transient".to_string())
}

/// Always fails. A schedule with no policy starts it.
#[workflow(retry = policy(3, 0))]
async fn ro_tick_inherit(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Err("transient".to_string())
}

/// Always fails, under the policy of the plugin twins.
#[workflow(retry = code_policy())]
async fn rp_code(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Err("transient".to_string())
}

/// Spawns one detached `ro_fail_five`, then waits for `go`.
#[workflow]
async fn ro_detacher(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw("ro_fail_five", json!({}), ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

/// Continues once as `ro_fail_five`.
#[workflow]
async fn ro_into_five(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.continue_as_new_as_type("ro_fail_five", input)
        .await
        .map_err(|e| e.to_string())?;
    unreachable!("continue_as_new does not resolve");
}

fn infos() -> Vec<WorkflowInfo> {
    vec![
        ro_fail_two_info(),
        ro_fail_three_info(),
        ro_fail_one_info(),
        ro_fail_five_info(),
        ro_slow_three_info(),
        ro_slow_two_info(),
        ro_fail_once_info(),
        ro_wait_info(),
        ro_tick_own_info(),
        ro_tick_inherit_info(),
        rp_code_info(),
        ro_detacher_info(),
        ro_into_five_info(),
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

/// One stored run.
#[derive(Debug)]
struct Row {
    exec: ExecutionId,
    state: String,
    attempt: i64,
    policy: Option<Value>,
    start_at: Option<i64>,
}

impl Row {
    fn source(&self) -> Option<&str> {
        self.policy
            .as_ref()
            .and_then(|value| value.get(SOURCE_KEY))
            .and_then(Value::as_str)
    }

    fn attempts(&self) -> u64 {
        self.policy
            .as_ref()
            .and_then(|value| value.get("max_attempts"))
            .and_then(Value::as_u64)
            .expect("a stored policy")
    }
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
        let calls = Arc::new(AtomicU32::new(0));
        rt.register_activity_raw(
            "attempt",
            ActivitySpec::new(1, move |_| {
                Ok(json!(calls.fetch_add(1, Ordering::SeqCst) + 1))
            }),
        );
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

    /// Store `retry` for `name`, then write it through, as a route does.
    fn set(&self, name: &str, retry: RetryLimitsPatch) {
        self.change(name, retry, false);
    }

    /// Clear the override of `name`, as a route does.
    fn clear(&self, name: &str) {
        self.change(name, RetryLimitsPatch::default(), true);
    }

    fn change(&self, name: &str, retry: RetryLimitsPatch, clear: bool) {
        let change = RunDefaultChange {
            workflow_name: name,
            patch: RunDefaultPatch {
                retry,
                ..RunDefaultPatch::default()
            },
            clear,
            actor: "retry-test",
            reason: Some("INC-2409"),
        };
        let stored = run_defaults::write(&raw(&self.path), &change).expect("store the override");
        self.rt
            .run_defaults()
            .write_through(name, stored.map(|row| row.fields).unwrap_or_default());
    }

    /// Every run of `name`, by attempt, then by insert order.
    fn runs(&self, name: &str) -> Vec<Row> {
        let conn = raw(&self.path);
        let mut stmt = conn
            .prepare(
                "SELECT exec_id, state, workflow_attempt, retry_policy_json, start_at \
                 FROM harvest_executions WHERE workflow_name = ?1 \
                 ORDER BY workflow_attempt, rowid",
            )
            .unwrap();
        stmt.query_map([name], |r| {
            let exec: String = r.get(0)?;
            let policy: Option<String> = r.get(3)?;
            Ok(Row {
                exec: exec.parse().expect("an exec id"),
                state: r.get(1)?,
                attempt: r.get(2)?,
                policy: policy.map(|text| serde_json::from_str(&text).expect("JSON")),
                start_at: r.get(4)?,
            })
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }

    /// The stored policy of one run.
    fn policy_of(&self, exec: ExecutionId) -> Option<Value> {
        raw(&self.path)
            .query_row(
                "SELECT retry_policy_json FROM harvest_executions WHERE exec_id = ?1",
                [exec.to_string()],
                |r| r.get::<_, Option<String>>(0),
            )
            .unwrap()
            .map(|text| serde_json::from_str(&text).expect("JSON"))
    }

    /// Write `sql` with the exec id of `exec` as `?1`.
    fn rewrite(&self, exec: ExecutionId, sql: &str) {
        raw(&self.path).execute(sql, [exec.to_string()]).unwrap();
    }

    fn start(&mut self, name: &str) -> ExecutionId {
        self.rt.start_workflow(name, json!({})).unwrap()
    }

    /// Fire a manual trigger of the schedule of `name`.
    fn trigger(&mut self, name: &str) -> ExecutionId {
        match self.rt.trigger_schedule(name, false, None).unwrap() {
            ScheduleTrigger::Fired { exec_id, .. } => exec_id,
            other => panic!("the trigger must fire: {other:?}"),
        }
    }

    async fn idle(&mut self) {
        self.rt.run_until_idle().await.unwrap();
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

    /// Whether the history of `exec` holds `WorkflowRetryScheduled`.
    fn retry_scheduled(&self, exec: ExecutionId) -> Option<Timestamp> {
        self.rt
            .load_history(exec)
            .unwrap()
            .into_iter()
            .find_map(|event| match event {
                WorkflowEvent::WorkflowRetryScheduled { fire_at, .. } => Some(fire_at),
                _ => None,
            })
    }
}

fn raw(path: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

/// Write the stored retry policy of `exec`, as an older file or a fault
/// left it.
fn set_policy(path: &Path, exec: ExecutionId, json: &str) {
    raw(path)
        .execute(
            "UPDATE harvest_executions SET retry_policy_json = ?2 WHERE exec_id = ?1",
            rusqlite::params![exec.to_string(), json],
        )
        .unwrap();
}

const fn set_attempts(n: u32) -> RetryLimitsPatch {
    RetryLimitsPatch {
        max_attempts: Some(Some(n)),
        initial_interval: None,
        max_interval: None,
    }
}

/// A schedule of `workflow` each minute, with no jitter and no run limit.
fn every_minute(workflow: &str) -> WorkflowSchedule {
    WorkflowSchedule::new(workflow, Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!({}))
        .with_jitter(Duration::ZERO)
        .with_overlap_policy(OverlapPolicy::AllowAll)
}

fn all_terminal(rows: &[Row]) -> bool {
    rows.iter()
        .all(|row| matches!(row.state.as_str(), "COMPLETED" | "FAILED" | "CANCELLED"))
}

// ── AC 1: the next failure of any run, in flight or new ─────────────────────

/// The control for the AC tests: with no override, the stored policy
/// retries.
#[tokio::test]
async fn with_no_override_the_stored_policy_retries() {
    let mut f = Fixture::new();
    f.start("ro_fail_two");
    f.idle().await;
    let rows = f.runs("ro_fail_two");
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(all_terminal(&rows), "{rows:?}");
    assert_eq!(rows[1].attempt, 2);
    for row in &rows {
        f.assert_replays(row.exec).await;
    }
}

#[tokio::test]
async fn ac1_an_override_stops_the_retries_of_a_run_in_flight() {
    let mut f = Fixture::new();
    // The run starts, and freezes the code policy, before the override.
    let first = f.start("ro_fail_three");
    f.set("ro_fail_three", set_attempts(1));
    f.idle().await;
    let rows = f.runs("ro_fail_three");
    assert_eq!(rows.len(), 1, "max_attempts = 1 starts no retry: {rows:?}");
    assert_eq!(rows[0].state, "FAILED");
    assert!(f.retry_scheduled(first).is_none(), "no retry is scheduled");
    assert_eq!(rows[0].attempts(), 3, "the stored code policy is kept");
    f.assert_replays(first).await;
}

#[tokio::test]
async fn ac1_a_change_mid_chain_applies_to_the_next_failure() {
    let mut f = Fixture::new();
    f.start("ro_slow_three");
    f.idle().await;
    let rows = f.runs("ro_slow_three");
    assert_eq!(rows.len(), 2, "the second attempt exists: {rows:?}");
    // The second attempt waits out its delay. The chain is in flight.
    f.set("ro_slow_three", set_attempts(2));
    f.set_ms(T0 + 10 * SEC);
    f.idle().await;
    f.set_ms(T0 + 20 * SEC);
    f.idle().await;
    let rows = f.runs("ro_slow_three");
    assert_eq!(
        rows.len(),
        2,
        "the code policy would start a third: {rows:?}"
    );
    assert!(all_terminal(&rows), "{rows:?}");
    for row in &rows {
        f.assert_replays(row.exec).await;
    }
}

#[tokio::test]
async fn ac1_an_override_adds_attempts_to_a_new_run() {
    let mut f = Fixture::new();
    f.set("ro_fail_one", set_attempts(3));
    f.start("ro_fail_one");
    f.idle().await;
    let rows = f.runs("ro_fail_one");
    assert_eq!(rows.len(), 3, "the override caps the chain at 3: {rows:?}");
    assert!(all_terminal(&rows), "{rows:?}");
    for row in &rows {
        assert_eq!(
            row.policy,
            Some(encode_stored(&policy(1, 0), RetryPolicySource::Type)),
            "each attempt stores the code policy, never the override"
        );
        f.assert_replays(row.exec).await;
    }
}

#[tokio::test]
async fn ac1_an_override_slows_the_next_retry() {
    let mut f = Fixture::new();
    f.set(
        "ro_fail_three",
        RetryLimitsPatch {
            initial_interval: Some(Some(Duration::from_secs(3_600))),
            ..RetryLimitsPatch::default()
        },
    );
    let first = f.start("ro_fail_three");
    f.idle().await;
    let rows = f.runs("ro_fail_three");
    assert_eq!(rows.len(), 2, "a delayed retry: {rows:?}");
    assert_eq!(
        rows[1].start_at,
        Some(T0 + HOUR),
        "the first delay is the override, 1 hour"
    );
    assert_eq!(
        f.retry_scheduled(first).map(Timestamp::as_millisecond),
        Some(T0 + HOUR)
    );
    assert_eq!(rows[1].state, "RUNNING", "the retry waits its delay");
    f.assert_replays(first).await;
}

#[tokio::test]
async fn ac1_the_fleet_ceiling_clamps_an_override_at_the_failure() {
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_attempts: Some(2),
        ..RunCeilings::default()
    });
    f.set("ro_fail_one", set_attempts(5));
    f.start("ro_fail_one");
    f.idle().await;
    let rows = f.runs("ro_fail_one");
    assert_eq!(rows.len(), 2, "the ceiling of 2 caps the override of 5");
    assert!(all_terminal(&rows), "{rows:?}");
}

// ── AC 2: an attempt that already started is not affected ───────────────────

#[tokio::test]
async fn ac2_a_scheduled_attempt_keeps_its_fire_time_and_its_policy() {
    let mut f = Fixture::new();
    f.start("ro_fail_once");
    f.idle().await;
    let rows = f.runs("ro_fail_once");
    assert_eq!(rows.len(), 2, "the second attempt exists: {rows:?}");
    let fire_before = rows[1].start_at;
    assert_eq!(fire_before, Some(T0 + 3 * SEC));
    // The second attempt exists. Stop the retries and slow them now.
    f.set(
        "ro_fail_once",
        RetryLimitsPatch {
            max_attempts: Some(Some(1)),
            initial_interval: Some(Some(Duration::from_secs(3_600))),
            max_interval: None,
        },
    );
    assert_eq!(
        f.runs("ro_fail_once")[1].start_at,
        fire_before,
        "the fire time does not move"
    );
    f.set_ms(T0 + 3 * SEC);
    f.idle().await;
    let rows = f.runs("ro_fail_once");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].state, "COMPLETED");
    assert_eq!(
        rows[1].policy,
        Some(encode_stored(&policy(2, 3_000), RetryPolicySource::Type)),
        "its stored policy is unchanged"
    );
    for row in &rows {
        f.assert_replays(row.exec).await;
    }
}

#[tokio::test]
async fn ac2_a_running_attempt_runs_to_its_end() {
    let mut f = Fixture::new();
    let exec = f.start("ro_wait");
    f.rt.run_until_blocked(exec).await.unwrap();
    f.set("ro_wait", set_attempts(1));
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    f.idle().await;
    let rows = f.runs("ro_wait");
    assert_eq!(rows.len(), 1, "the change cancels nothing: {rows:?}");
    assert_eq!(rows[0].state, "COMPLETED");
    f.assert_replays(exec).await;
}

// ── AC 3: a clear restores the code value ───────────────────────────────────

#[tokio::test]
async fn ac3_a_clear_mid_chain_restores_the_code_policy() {
    let mut f = Fixture::new();
    f.set("ro_slow_two", set_attempts(4));
    f.start("ro_slow_two");
    f.idle().await;
    assert_eq!(f.runs("ro_slow_two").len(), 2, "the second attempt exists");
    f.clear("ro_slow_two");
    assert!(f.rt.run_defaults().get("ro_slow_two").is_none());
    assert!(
        run_defaults::get_row(&raw(&f.path), "ro_slow_two")
            .unwrap()
            .is_none()
    );
    f.set_ms(T0 + 10 * SEC);
    f.idle().await;
    f.set_ms(T0 + 20 * SEC);
    f.idle().await;
    let rows = f.runs("ro_slow_two");
    assert_eq!(
        rows.len(),
        2,
        "the code policy of 2 attempts applies again: {rows:?}"
    );
    assert!(all_terminal(&rows), "{rows:?}");
    assert_eq!(
        rows[1].policy,
        Some(encode_stored(&policy(2, 10_000), RetryPolicySource::Type)),
        "the second attempt stored the code policy"
    );
}

// ── AC 4: a schedule's own retry_policy still wins ──────────────────────────

#[tokio::test]
async fn ac4_a_schedule_policy_wins_over_the_override() {
    let mut f = Fixture::new();
    let own = policy(2, 0);
    f.set("ro_fail_one", set_attempts(1));
    f.rt.upsert_schedule(&every_minute("ro_fail_one").with_retry_policy(own.clone()))
        .unwrap();
    let first = f.trigger("ro_fail_one");
    f.idle().await;
    let rows = f.runs("ro_fail_one");
    assert_eq!(rows.len(), 2, "the schedule policy retries once: {rows:?}");
    assert!(all_terminal(&rows), "{rows:?}");
    for row in &rows {
        assert_eq!(
            row.policy,
            Some(encode_stored(&own, RetryPolicySource::Schedule)),
            "the retry keeps the schedule policy and its source"
        );
    }
    f.assert_replays(first).await;
}

#[tokio::test]
async fn ac4_a_scheduler_fire_marks_only_a_schedule_policy() {
    let mut f = Fixture::new();
    let own_policy = policy(2, 0);
    f.rt.upsert_schedule(&every_minute("ro_tick_own").with_retry_policy(own_policy))
        .unwrap();
    f.rt.upsert_schedule(&every_minute("ro_tick_inherit"))
        .unwrap();
    // The override stops the retries of the run that inherits the code
    // policy. The run of the schedule that declares a policy keeps it.
    f.set("ro_tick_own", set_attempts(1));
    f.set("ro_tick_inherit", set_attempts(1));
    f.set_ms(T0 + MINUTE);
    f.rt.poll_once().await.unwrap();
    f.idle().await;
    let own_runs = f.runs("ro_tick_own");
    let inherit_runs = f.runs("ro_tick_inherit");
    assert_eq!(own_runs.len(), 2, "{own_runs:?}");
    assert_eq!(inherit_runs.len(), 1, "{inherit_runs:?}");
    assert!(all_terminal(&own_runs) && all_terminal(&inherit_runs));
    assert_eq!(own_runs[0].source(), Some(SCHEDULE_SOURCE));
    assert_eq!(own_runs[0].attempts(), 2);
    assert_eq!(inherit_runs[0].source(), None);
    assert_eq!(inherit_runs[0].attempts(), 3);
    f.assert_replays(own_runs[0].exec).await;
    f.assert_replays(inherit_runs[0].exec).await;
}

#[tokio::test]
async fn a_rerun_keeps_the_source_of_the_stored_policy() {
    let mut f = Fixture::new();
    let own = policy(1, 5_000);
    f.rt.upsert_schedule(&every_minute("ro_fail_one").with_retry_policy(own.clone()))
        .unwrap();
    let scheduled = f.trigger("ro_fail_one");
    let started = f.start("ro_fail_one");
    f.idle().await;
    for (source_run, expected) in [
        (scheduled, encode_stored(&own, RetryPolicySource::Schedule)),
        (
            started,
            encode_stored(&policy(1, 0), RetryPolicySource::Type),
        ),
    ] {
        // A schedule run keeps its key for the schedule, so the rerun takes
        // a new key.
        let request = SqliteRerunRequest {
            workflow_id_override: Some(format!("rerun-{source_run}")),
            ..SqliteRerunRequest::default()
        };
        let outcome = f.rt.rerun(source_run, request).expect("rerun");
        assert_eq!(
            f.policy_of(outcome.exec_id),
            Some(expected),
            "the rerun keeps the policy and its source"
        );
    }
}

// ── The runtime twins of the plugin tests ───────────────────────────────────

/// AC 1: a change applies to the next failure at once. A schedule policy
/// keeps its attempts.
#[tokio::test]
async fn a_patch_stops_the_retries_at_the_next_failure() {
    let mut f = Fixture::new();
    f.set("rp_code", set_attempts(1));
    let plain = f.start("rp_code");
    f.rt.upsert_schedule(&every_minute("rp_code").with_retry_policy(code_policy()))
        .unwrap();
    let scheduled = f.trigger("rp_code");
    f.rt.run_until_blocked(plain).await.unwrap();
    f.rt.run_until_blocked(scheduled).await.unwrap();
    assert_eq!(
        f.rt.successor(plain).unwrap(),
        None,
        "the override stops it"
    );
    assert!(
        f.rt.successor(scheduled).unwrap().is_some(),
        "a schedule policy wins over the override"
    );
    f.assert_replays(plain).await;
    f.assert_replays(scheduled).await;
}

/// AC 1: a longer first delay alone raises the cap to it.
#[tokio::test]
async fn a_patch_slows_the_retries() {
    let mut f = Fixture::new();
    f.set(
        "rp_code",
        RetryLimitsPatch {
            initial_interval: Some(Some(Duration::from_secs(60))),
            ..RetryLimitsPatch::default()
        },
    );
    let first = f.start("rp_code");
    f.rt.run_until_blocked(first).await.unwrap();
    assert_eq!(
        f.retry_scheduled(first).map(Timestamp::as_millisecond),
        Some(T0 + MINUTE)
    );
    assert_eq!(f.runs("rp_code")[1].start_at, Some(T0 + MINUTE));
}

/// A cap alone below the first delay of the policy rises to that delay.
#[tokio::test]
async fn a_cap_below_the_first_delay_rises_to_it() {
    let mut f = Fixture::new();
    f.set(
        "rp_code",
        RetryLimitsPatch {
            max_interval: Some(Some(Duration::from_millis(100))),
            ..RetryLimitsPatch::default()
        },
    );
    let first = f.start("rp_code");
    f.rt.run_until_blocked(first).await.unwrap();
    assert_eq!(f.runs("rp_code")[1].start_at, Some(T0 + 250));
}

/// A `null` returns one retry field to code and keeps the others.
#[tokio::test]
async fn a_null_returns_one_retry_field_to_code() {
    let mut f = Fixture::new();
    f.set(
        "rp_code",
        RetryLimitsPatch {
            max_attempts: Some(Some(2)),
            max_interval: Some(Some(Duration::from_secs(30))),
            ..RetryLimitsPatch::default()
        },
    );
    // A second attempt under the override of 2 attempts starts no retry.
    let capped = f.start("rp_code");
    f.rewrite(
        capped,
        "UPDATE harvest_executions SET workflow_attempt = 2 WHERE exec_id = ?1",
    );
    f.rt.run_until_blocked(capped).await.unwrap();
    assert_eq!(f.rt.successor(capped).unwrap(), None);

    f.set(
        "rp_code",
        RetryLimitsPatch {
            max_attempts: Some(None),
            ..RetryLimitsPatch::default()
        },
    );
    assert_eq!(
        f.rt.run_defaults()
            .get("rp_code")
            .map(|fields| fields.retry),
        Some(RetryLimits {
            max_attempts: None,
            initial_interval: None,
            max_interval: Some(Duration::from_secs(30)),
        })
    );
    // The code value of 5 attempts applies again.
    let retried = f.start("rp_code");
    f.rewrite(
        retried,
        "UPDATE harvest_executions SET workflow_attempt = 2 WHERE exec_id = ?1",
    );
    f.rt.run_until_blocked(retried).await.unwrap();
    assert!(f.rt.successor(retried).unwrap().is_some());
}

/// AC 4: trigger-now and backfill mark a schedule's own policy, and only it.
#[tokio::test]
async fn trigger_now_and_backfill_mark_only_a_schedule_policy() {
    let own = RetryPolicy::fixed(2, Duration::from_secs(1));
    for (policy, mark, attempts) in [(Some(own), Some(SCHEDULE_SOURCE), 2), (None, None, 5)] {
        let mut f = Fixture::new();
        let mut schedule = every_minute("rp_code");
        if let Some(policy) = policy {
            schedule = schedule.with_retry_policy(policy);
        }
        f.rt.upsert_schedule(&schedule).unwrap();
        f.trigger("rp_code");
        let slot = Timestamp::from_millisecond(T0 - 2 * MINUTE).unwrap();
        let report =
            f.rt.backfill_schedule(
                "rp_code",
                &BackfillRequest::new(slot, slot, vec![(slot, slot)]).by("ops", "api"),
            )
            .unwrap();
        assert_eq!(report.dispatched, 1, "{report:?}");
        let rows = f.runs("rp_code");
        assert_eq!(rows.len(), 2, "one trigger and one backfill run");
        for row in &rows {
            assert_eq!(row.source(), mark, "{row:?}");
            assert_eq!(row.attempts(), attempts, "{row:?}");
        }
    }
}

// ── Stored values and the fleet ceiling ─────────────────────────────────────

/// A row from an older file stores plain JSON. It decodes as a code policy,
/// so the override applies. A marked row keeps its policy.
#[tokio::test]
async fn a_plain_row_from_an_older_file_decodes_as_code_source() {
    let mut f = Fixture::new();
    f.set("ro_fail_three", set_attempts(1));
    let plain = f.start("ro_fail_three");
    set_policy(
        &f.path,
        plain,
        &serde_json::to_string(&policy(3, 0)).unwrap(),
    );
    f.rt.run_until_blocked(plain).await.unwrap();
    assert_eq!(f.rt.successor(plain).unwrap(), None, "the override applies");

    let marked = f.start("ro_fail_three");
    let schedule = encode_stored(&policy(3, 0), RetryPolicySource::Schedule).to_string();
    set_policy(&f.path, marked, &schedule);
    f.rt.run_until_blocked(marked).await.unwrap();
    assert!(
        f.rt.successor(marked).unwrap().is_some(),
        "a marked policy wins over the override"
    );
}

/// The attempts ceiling of the builder clamps the stored policy of each
/// start. The test covers a plain start, a schedule start, a rerun, a
/// detached child and a cross-type continue-as-new. A schedule start keeps
/// its source.
#[tokio::test]
async fn the_builder_attempts_ceiling_clamps_a_start() {
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_attempts: Some(2),
        ..RunCeilings::default()
    });
    let plain = f.start("ro_fail_five");
    assert_eq!(
        f.policy_of(plain),
        Some(encode_stored(&policy(2, 0), RetryPolicySource::Type))
    );

    f.rt.upsert_schedule(&every_minute("ro_fail_three").with_retry_policy(policy(4, 0)))
        .unwrap();
    let scheduled = f.trigger("ro_fail_three");
    assert_eq!(
        f.policy_of(scheduled),
        Some(encode_stored(&policy(2, 0), RetryPolicySource::Schedule))
    );

    // A rerun applies the ceiling again to the stored policy of its source.
    let source = f.start("ro_fail_one");
    f.rt.run_until_blocked(source).await.unwrap();
    set_policy(
        &f.path,
        source,
        &serde_json::to_string(&policy(4, 0)).unwrap(),
    );
    let rerun =
        f.rt.rerun(source, SqliteRerunRequest::default())
            .expect("rerun")
            .exec_id;
    assert_eq!(
        f.policy_of(rerun),
        Some(encode_stored(&policy(2, 0), RetryPolicySource::Type))
    );

    let parent = f.start("ro_detacher");
    f.rt.run_until_blocked(parent).await.unwrap();
    let child = f
        .runs("ro_fail_five")
        .into_iter()
        .map(|row| row.exec)
        .find(|exec| *exec != plain)
        .expect("the detached child");
    assert_eq!(
        f.policy_of(child),
        Some(encode_stored(&policy(2, 0), RetryPolicySource::Type))
    );

    let from = f.start("ro_into_five");
    f.rt.run_until_blocked(from).await.unwrap();
    let successor = f.rt.successor(from).unwrap().expect("a successor");
    assert_eq!(
        f.policy_of(successor),
        Some(encode_stored(&policy(2, 0), RetryPolicySource::Type))
    );
    f.rt.send_signal(parent, "go", json!(null)).unwrap();
    f.rt.run_until_blocked(parent).await.unwrap();
    f.assert_replays(parent).await;
    f.assert_replays(from).await;
}

/// A rerun refuses a source whose stored policy does not decode, with the
/// Postgres text.
#[tokio::test]
async fn a_rerun_refuses_a_stored_policy_that_does_not_decode() {
    let mut f = Fixture::new();
    let source = f.start("ro_fail_one");
    f.rt.run_until_blocked(source).await.unwrap();
    set_policy(&f.path, source, r#"{"not":"a policy"}"#);
    let error =
        f.rt.rerun(source, SqliteRerunRequest::default())
            .expect_err("a refusal");
    assert!(
        matches!(
            &error,
            autumn_harvest_sqlite::SqliteError::Rerun(text)
                if text == &format!(
                    "source execution {source} has an unparseable stored \
                     `workflow_retry_policy` value; re-run cannot faithfully clone it"
                )
        ),
        "{error:?}"
    );
}
