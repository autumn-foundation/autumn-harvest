//! The soft workflow SLA on the `SQLite` backend.
//!
//! A run of a type that declares `sla` stores its budget and its deadline at
//! start. Each drive pass flags a run whose deadline passed, and records
//! `harvest.workflow.sla_breached` once for it. The flag never changes the
//! run, and the scan writes no event. The Postgres suites are
//! `sla_breach_tests.rs` and `dag_execution_timeout_tests.rs` in the core
//! crate. Each history here replays on the core `WorkflowReplayer`.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` or `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{DagInfo, WorkflowHandlerFn, WorkflowInfo};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use jiff::Timestamp;
use serde_json::json;

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;

// ── Workflows ───────────────────────────────────────────────────────────────

/// Waits for `go` with a two-hour SLA.
#[workflow(sla = "2h")]
async fn sla_waiter(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Waits for `go` with no SLA.
#[workflow]
async fn plain_waiter(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Declares an SLA longer than its execution timeout.
#[workflow(execution_timeout = "1h", sla = "10h")]
async fn sla_clamped(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Phase 0 waits for `go`, then continues as new. Phase 1 waits again.
#[workflow(sla = "2h")]
async fn sla_looper(ctx: &WorkflowContext, phase: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    if phase == 0 {
        ctx.continue_as_new(json!(1))
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(phase)
}

/// Waits for `go`, then continues as `sla_clamped`.
#[workflow(sla = "2h")]
async fn into_clamped(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.continue_as_new_as_type("sla_clamped", json!(0))
        .await
        .map_err(|e| e.to_string())
}

/// Waits for `go`, then continues as `zero_sla`, a type with a zero SLA.
#[workflow(sla = "2h")]
async fn into_zero_sla(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.continue_as_new_as_type("zero_sla", json!(0))
        .await
        .map_err(|e| e.to_string())
}

/// Starts an `sla_waiter` child and waits for it.
#[workflow]
async fn sla_parent(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.spawn_child_workflow_raw("sla_waiter", json!(0))
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Fails at once. Its workflow retry waits one minute.
#[workflow(sla = "2h", retry = RetryPolicy {
    max_attempts: 2,
    initial_interval: Duration::from_secs(60),
    backoff_coefficient: 1.0,
    max_interval: Duration::from_secs(60),
    non_retryable_errors: Vec::new(),
    jitter: JitterPolicy::None,
})]
async fn sla_flaky(_ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    Err("boom".to_owned())
}

#[activity]
async fn sla_dag_step(_ctx: &ActivityContext) -> Result<i64, String> {
    Ok(1)
}

/// A DAG whose SLA is longer than its execution timeout.
#[dag(execution_timeout = "1h", sla = "10h")]
fn sla_clamped_dag(dag: &mut DagBuilder) {
    let _ = dag.activity(sla_dag_step);
}

/// A DAG with a two-hour SLA.
#[dag(sla = "2h")]
fn sla_dag(dag: &mut DagBuilder) {
    let _ = dag.activity(sla_dag_step);
}

/// `plain_waiter` under the name `zero_sla`, with a zero SLA.
fn zero_sla_info() -> WorkflowInfo {
    let mut info = plain_waiter_info();
    info.name = "zero_sla";
    info.sla = Some(Duration::ZERO);
    info
}

// ── Fixture ─────────────────────────────────────────────────────────────────

/// Records each `record_workflow_sla_breach` call.
#[derive(Default)]
struct Spy {
    breaches: Mutex<Vec<(String, String)>>,
}

impl MetricsRecorder for Spy {
    fn record_workflow_sla_breach(&self, workflow_name: &str, queue: &str) {
        self.breaches
            .lock()
            .unwrap()
            .push((workflow_name.to_owned(), queue.to_owned()));
    }
}

impl Spy {
    fn calls(&self) -> Vec<(String, String)> {
        self.breaches.lock().unwrap().clone()
    }
}

/// A runtime on a file, its clock in epoch microseconds, and the metrics
/// spy.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    clock: Arc<AtomicI64>,
    spy: Arc<Spy>,
    rt: SqliteRuntime,
}

impl Fixture {
    /// A fixture whose clock reads `T0`.
    fn new() -> Self {
        let mut fixture = Self::wall();
        let clock = fixture.clock.clone();
        fixture
            .rt
            .set_clock(move || Timestamp::from_microsecond(clock.load(Ordering::SeqCst)).unwrap());
        fixture
    }

    /// A fixture on the wall clock. A terminal write stores the wall clock,
    /// so a test of a terminal row uses it.
    fn wall() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let mut rt = SqliteRuntime::open(&path).unwrap();
        for info in [
            sla_waiter_info(),
            plain_waiter_info(),
            sla_clamped_info(),
            sla_looper_info(),
            into_clamped_info(),
            into_zero_sla_info(),
            sla_parent_info(),
            sla_flaky_info(),
            zero_sla_info(),
        ] {
            rt.register_workflow(&info);
        }
        rt.register_activity(&sla_dag_step_info());
        rt.register_dag(&__autumn_dag_info_sla_clamped_dag());
        rt.register_dag(&__autumn_dag_info_sla_dag());
        let spy = Arc::new(Spy::default());
        rt.set_metrics(spy.clone());
        Self {
            _dir: dir,
            path,
            clock: Arc::new(AtomicI64::new(T0 * 1000)),
            spy,
            rt,
        }
    }

    /// Move the clock to `micros` epoch microseconds.
    fn set_micros(&self, micros: i64) {
        self.clock.store(micros, Ordering::SeqCst);
    }

    /// Move the clock to `ms` epoch milliseconds.
    fn set_ms(&self, ms: i64) {
        self.set_micros(ms * 1000);
    }

    fn sla(&self, exec: ExecutionId) -> Sla {
        sla_of(&self.path, exec)
    }
}

/// The stored SLA columns of one run.
#[derive(Debug, PartialEq, Eq)]
struct Sla {
    budget_ms: Option<i64>,
    deadline_at: Option<i64>,
    breached: bool,
    breached_at: Option<i64>,
}

fn raw(path: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(path).unwrap()
}

fn sla_of(path: &Path, exec: ExecutionId) -> Sla {
    raw(path)
        .query_row(
            "SELECT sla_ms, sla_deadline_at, sla_breached, sla_breached_at \
             FROM harvest_executions WHERE exec_id = ?1",
            rusqlite::params![exec.to_string()],
            |r| {
                Ok(Sla {
                    budget_ms: r.get(0)?,
                    deadline_at: r.get(1)?,
                    breached: r.get::<_, i64>(2)? != 0,
                    breached_at: r.get(3)?,
                })
            },
        )
        .unwrap()
}

/// A column of `harvest_executions` that is not an SLA column.
fn column(path: &Path, exec: ExecutionId, name: &str) -> Option<i64> {
    raw(path)
        .query_row(
            &format!("SELECT {name} FROM harvest_executions WHERE exec_id = ?1"),
            rusqlite::params![exec.to_string()],
            |r| r.get(0),
        )
        .unwrap()
}

fn state(path: &Path, exec: ExecutionId) -> String {
    raw(path)
        .query_row(
            "SELECT state FROM harvest_executions WHERE exec_id = ?1",
            rusqlite::params![exec.to_string()],
            |r| r.get(0),
        )
        .unwrap()
}

/// Store `deadline_at` as the SLA deadline of `exec`. The run row is not
/// append-only, so a raw write may move it.
fn set_sla_deadline(path: &Path, exec: ExecutionId, deadline_at: i64) {
    raw(path)
        .execute(
            "UPDATE harvest_executions SET sla_deadline_at = ?2 WHERE exec_id = ?1",
            rusqlite::params![exec.to_string(), deadline_at],
        )
        .unwrap();
}

fn event_count(path: &Path, exec: ExecutionId) -> i64 {
    raw(path)
        .query_row(
            "SELECT COUNT(*) FROM harvest_events WHERE exec_id = ?1",
            rusqlite::params![exec.to_string()],
            |r| r.get(0),
        )
        .unwrap()
}

async fn assert_replays(name: &str, handler: WorkflowHandlerFn, history: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register_fn(name, handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "the history must replay:\n{report}"
    );
}

async fn assert_dag_replays(dag: &DagInfo, history: Vec<WorkflowEvent>) {
    let info = dag.as_workflow_info().unwrap();
    assert_replays(info.name, info.handler, history).await;
}

/// Start `workflow` at the fixture clock and drive it until it blocks.
async fn start_blocked(f: &mut Fixture, workflow: &str) -> ExecutionId {
    let exec = f.rt.start_workflow(workflow, json!(0)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    exec
}

/// Signal `go` to a blocked waiter and drive it to its end. The replayer
/// reads a whole history, so a test completes a run before it replays it.
async fn complete(f: &mut Fixture, exec: ExecutionId) {
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
}

// ── The scanner ─────────────────────────────────────────────────────────────

/// The start stores the budget and a deadline from the start time.
#[tokio::test]
async fn a_start_anchors_the_sla_deadline() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_waiter").await;
    assert_eq!(
        f.sla(exec),
        Sla {
            budget_ms: Some(2 * HOUR),
            deadline_at: Some(T0 + 2 * HOUR),
            breached: false,
            breached_at: None,
        }
    );
    let plain = start_blocked(&mut f, "plain_waiter").await;
    assert_eq!(f.sla(plain).budget_ms, None);
    assert_eq!(f.sla(plain).deadline_at, None);
}

/// A pass after the deadline flags the run once and records the metric once.
/// A second pass changes nothing.
#[tokio::test]
async fn scanner_flips_breach_once_and_is_idempotent() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_waiter").await;

    f.set_ms(T0 + 2 * HOUR + 1);
    f.rt.poll_once().await.unwrap();
    let sla = f.sla(exec);
    assert!(sla.breached, "{sla:?}");
    assert_eq!(sla.breached_at, Some((T0 + 2 * HOUR + 1) * 1000));
    assert_eq!(state(&f.path, exec), "RUNNING", "a breach ends no run");

    f.set_ms(T0 + 3 * HOUR);
    f.rt.poll_once().await.unwrap();
    assert_eq!(
        f.sla(exec).breached_at,
        Some((T0 + 2 * HOUR + 1) * 1000),
        "a second pass writes nothing"
    );
    assert_eq!(
        f.spy.calls(),
        [("sla_waiter".to_owned(), "default".to_owned())],
        "the metric fires once, on the default queue"
    );
}

/// The deadline itself is no breach. A run breaches strictly after it, to
/// the microsecond, as the Postgres `<` does.
#[tokio::test]
async fn the_breach_is_strictly_after_the_deadline() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_waiter").await;

    f.set_ms(T0 + 2 * HOUR);
    f.rt.poll_once().await.unwrap();
    assert!(!f.sla(exec).breached, "the deadline itself is no breach");

    f.set_micros((T0 + 2 * HOUR) * 1000 + 500);
    f.rt.poll_once().await.unwrap();
    assert!(f.sla(exec).breached, "half a millisecond late is a breach");
}

/// A breached run is not ended. It can still complete with its result.
#[tokio::test]
async fn breached_run_is_not_terminated_and_can_complete() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_waiter").await;
    f.set_ms(T0 + 3 * HOUR);
    f.rt.poll_once().await.unwrap();
    assert!(f.sla(exec).breached);

    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == 0),
        "{state:?}"
    );
    assert!(f.sla(exec).breached, "the flag stays on the terminal row");
    assert_eq!(f.spy.calls().len(), 1);
    let info = sla_waiter_info();
    assert_replays(info.name, info.handler, f.rt.load_history(exec).unwrap()).await;
}

/// The scan appends no event, and it is no progress of a pass.
#[tokio::test]
async fn breach_scan_leaves_harvest_events_untouched() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_waiter").await;
    let before = event_count(&f.path, exec);

    f.set_ms(T0 + 3 * HOUR);
    let progressed = f.rt.poll_once().await.unwrap();
    assert!(f.sla(exec).breached);
    assert!(!progressed, "a breach is no progress");
    assert_eq!(
        event_count(&f.path, exec),
        before,
        "the scan appends no event"
    );
    complete(&mut f, exec).await;
    let info = sla_waiter_info();
    assert_replays(info.name, info.handler, f.rt.load_history(exec).unwrap()).await;
}

/// `run_until_idle` ends after a breach. The scan never keeps it looping.
#[tokio::test]
async fn run_until_idle_returns_after_a_breach() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_waiter").await;
    f.set_ms(T0 + 3 * HOUR);
    f.rt.run_until_idle().await.unwrap();
    assert!(f.sla(exec).breached);
    assert_eq!(f.spy.calls().len(), 1);
}

/// A running run past its deadline breaches. So does a run that closed
/// after its deadline. A paused run, a run that closed before its
/// deadline, a run with no SLA and a run within its deadline do not.
#[tokio::test]
async fn scanner_eligibility_by_state_and_completion() {
    let mut f = Fixture::wall();
    let now = Timestamp::now().as_millisecond();
    let running = start_blocked(&mut f, "sla_waiter").await;
    let paused = start_blocked(&mut f, "sla_waiter").await;
    f.rt.pause_workflow(paused, None, "ops").unwrap();
    let completed_late = start_blocked(&mut f, "sla_waiter").await;
    let completed_on_time = start_blocked(&mut f, "sla_waiter").await;
    let no_sla = start_blocked(&mut f, "plain_waiter").await;
    let not_yet = start_blocked(&mut f, "sla_waiter").await;
    for exec in [completed_late, completed_on_time] {
        f.rt.send_signal(exec, "go", json!(null)).unwrap();
        f.rt.run_until_blocked(exec).await.unwrap();
    }
    assert!(f.spy.calls().is_empty(), "no deadline has passed yet");

    set_sla_deadline(&f.path, running, now - 10 * MINUTE);
    set_sla_deadline(&f.path, paused, now - 10 * MINUTE);
    let closed_ms = column(&f.path, completed_late, "closed_at").unwrap() / 1000;
    set_sla_deadline(&f.path, completed_late, closed_ms - MINUTE);
    f.rt.poll_once().await.unwrap();

    assert!(f.sla(running).breached);
    assert!(
        f.sla(completed_late).breached,
        "a run that closed after its deadline breaches after the fact"
    );
    assert!(!f.sla(paused).breached, "a pause stops the SLA clock");
    assert!(
        !f.sla(completed_on_time).breached,
        "a run that closed before its deadline never breaches"
    );
    assert!(!f.sla(no_sla).breached);
    assert!(!f.sla(not_yet).breached);
    assert_eq!(f.spy.calls().len(), 2);
}

/// A terminal row past its deadline breaches once.
#[tokio::test]
async fn terminal_row_past_deadline_breaches_once() {
    let mut f = Fixture::wall();
    let exec = start_blocked(&mut f, "sla_waiter").await;
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();
    let closed_ms = column(&f.path, exec, "closed_at").unwrap() / 1000;
    set_sla_deadline(&f.path, exec, closed_ms - 10 * MINUTE);

    f.rt.poll_once().await.unwrap();
    let sla = f.sla(exec);
    assert!(sla.breached && sla.breached_at.is_some(), "{sla:?}");
    assert_eq!(state(&f.path, exec), "COMPLETED");
    f.rt.poll_once().await.unwrap();
    assert_eq!(f.spy.calls().len(), 1, "counted once");
    let info = sla_waiter_info();
    assert_replays(info.name, info.handler, f.rt.load_history(exec).unwrap()).await;
}

// ── Anchoring ───────────────────────────────────────────────────────────────

/// An SLA past the execution timeout is clamped to it at start.
#[tokio::test]
async fn sla_is_clamped_to_execution_timeout_at_start() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_clamped").await;
    let sla = f.sla(exec);
    assert_eq!(sla.budget_ms, Some(HOUR));
    assert_eq!(sla.deadline_at, column(&f.path, exec, "deadline_at"));
    assert_eq!(sla.deadline_at, Some(T0 + HOUR));
}

/// A zero SLA is no SLA. A deadline at the start would breach at once.
#[tokio::test]
async fn a_zero_sla_is_dropped() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "zero_sla").await;
    assert_eq!(f.sla(exec).budget_ms, None);
    assert_eq!(f.sla(exec).deadline_at, None);
}

/// A DAG shadow run clamps its SLA to its execution timeout, as a workflow
/// does.
#[tokio::test]
async fn dag_sla_is_clamped_to_execution_timeout_at_start() {
    let mut f = Fixture::new();
    let exec = f.rt.trigger_dag("sla_clamped_dag", None).unwrap();
    let sla = f.sla(exec);
    assert_eq!(sla.budget_ms, Some(HOUR));
    assert_eq!(sla.deadline_at, Some(T0 + HOUR));
    assert_eq!(sla.deadline_at, column(&f.path, exec, "deadline_at"));
}

/// A DAG run past its SLA breaches once and still completes.
#[tokio::test]
async fn dag_sla_breach_emits_metric_exactly_once_without_terminating() {
    let mut f = Fixture::wall();
    let exec = f.rt.trigger_dag("sla_dag", None).unwrap();
    let now = Timestamp::now().as_millisecond();
    set_sla_deadline(&f.path, exec, now - MINUTE);

    f.rt.run_until_idle().await.unwrap();
    f.rt.poll_once().await.unwrap();
    assert!(f.sla(exec).breached);
    assert_eq!(state(&f.path, exec), "COMPLETED", "a breach ends no run");
    assert_eq!(
        f.spy.calls(),
        [("sla_dag".to_owned(), "default".to_owned())]
    );
    assert_dag_replays(
        &__autumn_dag_info_sla_dag(),
        f.rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A child run takes the SLA of its type, from its own start.
#[tokio::test]
async fn a_child_takes_the_sla_of_its_type() {
    let mut f = Fixture::new();
    let parent = f.rt.start_workflow("sla_parent", json!(0)).unwrap();
    f.rt.run_until_idle().await.unwrap();
    let child: String = raw(&f.path)
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE parent_exec_id = ?1",
            rusqlite::params![parent.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    let child: ExecutionId = child.parse().unwrap();
    assert_eq!(f.sla(child).budget_ms, Some(2 * HOUR));
    assert_eq!(f.sla(child).deadline_at, Some(T0 + 2 * HOUR));
    assert_eq!(f.sla(parent).deadline_at, None);

    f.set_ms(T0 + 3 * HOUR);
    f.rt.poll_once().await.unwrap();
    assert!(f.sla(child).breached);
    assert!(!f.sla(parent).breached);
    f.rt.send_signal(child, "go", json!(null)).unwrap();
    f.rt.run_until_idle().await.unwrap();
    assert_eq!(state(&f.path, parent), "COMPLETED");
    let info = sla_waiter_info();
    assert_replays(info.name, info.handler, f.rt.load_history(child).unwrap()).await;
    let info = sla_parent_info();
    assert_replays(info.name, info.handler, f.rt.load_history(parent).unwrap()).await;
}

/// A continue-as-new successor gets a fresh deadline from its own start,
/// and a clear flag.
#[tokio::test]
async fn a_successor_gets_a_fresh_deadline_and_a_clear_flag() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_looper").await;
    f.set_ms(T0 + 3 * HOUR);
    f.rt.poll_once().await.unwrap();
    assert!(f.sla(exec).breached);

    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    let RunState::ContinuedAsNew(successor) = state else {
        panic!("{state:?}");
    };
    assert_eq!(
        f.sla(successor),
        Sla {
            budget_ms: Some(2 * HOUR),
            deadline_at: Some(T0 + 5 * HOUR),
            breached: false,
            breached_at: None,
        }
    );
    assert!(f.sla(exec).breached, "the sealed run keeps its flag");
    let info = sla_looper_info();
    assert_replays(info.name, info.handler, f.rt.load_history(exec).unwrap()).await;
}

/// A cross-type successor takes the SLA of its new type, clamped to the
/// execution timeout of that type.
#[tokio::test]
async fn cross_type_clamps_sla_to_the_execution_timeout() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "into_clamped").await;
    f.set_ms(T0 + MINUTE);
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    let RunState::ContinuedAsNew(successor) = state else {
        panic!("{state:?}");
    };
    let sla = f.sla(successor);
    assert_eq!(sla.budget_ms, Some(HOUR));
    assert_eq!(sla.deadline_at, Some(T0 + MINUTE + HOUR));
    assert!(!sla.breached);
    let info = into_clamped_info();
    assert_replays(info.name, info.handler, f.rt.load_history(exec).unwrap()).await;
}

/// A cross-type successor of a type with a zero SLA has no SLA, even when
/// the predecessor had one.
#[tokio::test]
async fn cross_type_non_positive_sla_is_dropped() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "into_zero_sla").await;
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    let RunState::ContinuedAsNew(successor) = state else {
        panic!("{state:?}");
    };
    assert_eq!(f.sla(successor).budget_ms, None);
    assert_eq!(f.sla(successor).deadline_at, None);
    let info = into_zero_sla_info();
    assert_replays(info.name, info.handler, f.rt.load_history(exec).unwrap()).await;
}

/// A workflow retry counts its SLA from the end of its backoff, its own
/// start.
#[tokio::test]
async fn a_retry_counts_its_sla_from_its_start() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("sla_flaky", json!(0)).unwrap();
    f.rt.poll_once().await.unwrap();
    let retry: String = raw(&f.path)
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE retry_of_exec_id = ?1",
            rusqlite::params![exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    let retry: ExecutionId = retry.parse().unwrap();
    let sla = f.sla(retry);
    assert_eq!(sla.budget_ms, Some(2 * HOUR));
    assert_eq!(sla.deadline_at, Some(T0 + MINUTE + 2 * HOUR));
    assert!(!sla.breached);
    let info = sla_flaky_info();
    assert_replays(info.name, info.handler, f.rt.load_history(exec).unwrap()).await;
}

/// A reset run counts its SLA from the reset, with a clear flag.
#[tokio::test]
async fn a_reset_re_anchors_the_sla() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_waiter").await;
    f.set_ms(T0 + 3 * HOUR);
    f.rt.poll_once().await.unwrap();
    assert!(f.sla(exec).breached);

    let request = autumn_harvest::reset_plan::WorkflowResetRequest {
        reset_to_event_id: Some(0),
        reset_point: None,
        reason: "bad deploy".to_owned(),
        operator_id: "oncall".to_owned(),
        signal_reapply: autumn_harvest::reset_plan::ResetSignalReapplyPolicy::Drop,
        allow_terminal_source: false,
    };
    let new_exec = f.rt.reset(exec, request).unwrap().new_exec_id;
    assert_eq!(
        f.sla(new_exec),
        Sla {
            budget_ms: Some(2 * HOUR),
            deadline_at: Some(T0 + 5 * HOUR),
            breached: false,
            breached_at: None,
        }
    );
    let state = f.rt.run_until_blocked(new_exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    complete(&mut f, new_exec).await;
    let info = sla_waiter_info();
    assert_replays(
        info.name,
        info.handler,
        f.rt.load_history(new_exec).unwrap(),
    )
    .await;
}

// ── Pause ───────────────────────────────────────────────────────────────────

/// A resume moves a deadline that was ahead at the pause by the pause span.
#[tokio::test]
async fn a_resume_shifts_a_deadline_that_was_ahead() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_waiter").await;
    f.set_ms(T0 + HOUR);
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    f.set_ms(T0 + 4 * HOUR);
    f.rt.poll_once().await.unwrap();
    assert!(!f.sla(exec).breached, "a paused run never breaches");

    f.rt.resume_workflow(exec, "ops").unwrap();
    assert_eq!(f.sla(exec).deadline_at, Some(T0 + 5 * HOUR));
    f.rt.poll_once().await.unwrap();
    assert!(!f.sla(exec).breached);
    complete(&mut f, exec).await;
    let info = sla_waiter_info();
    assert_replays(info.name, info.handler, f.rt.load_history(exec).unwrap()).await;
}

/// A deadline that passed before the pause stays in the past. The next pass
/// after the resume flags it.
#[tokio::test]
async fn a_resume_keeps_an_elapsed_deadline() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_waiter").await;
    f.set_ms(T0 + 3 * HOUR);
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    f.set_ms(T0 + 4 * HOUR);
    f.rt.resume_workflow(exec, "ops").unwrap();
    assert_eq!(f.sla(exec).deadline_at, Some(T0 + 2 * HOUR));
    f.rt.poll_once().await.unwrap();
    assert!(f.sla(exec).breached);
}

/// A shift of a saturated deadline keeps it at the end of the range.
#[tokio::test]
async fn pause_shift_saturates_a_saturated_sla_deadline() {
    let mut f = Fixture::new();
    let exec = start_blocked(&mut f, "sla_waiter").await;
    set_sla_deadline(&f.path, exec, i64::MAX);
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    f.set_ms(T0 + HOUR);
    f.rt.resume_workflow(exec, "ops").unwrap();
    assert_eq!(f.sla(exec).deadline_at, Some(i64::MAX));
    f.rt.poll_once().await.unwrap();
    assert!(!f.sla(exec).breached);
}

/// A terminate of a paused run moves its deadline by the pause span. So the
/// paused time is no breach after the fact.
#[tokio::test]
async fn terminating_a_paused_run_records_no_false_breach() {
    let mut f = Fixture::wall();
    let exec = start_blocked(&mut f, "sla_waiter").await;
    let now = Timestamp::now().as_millisecond();
    // The deadline is ahead at the pause, and behind at the terminate.
    set_sla_deadline(&f.path, exec, now + 200);
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    std::thread::sleep(Duration::from_millis(400));
    f.rt.terminate(exec, "done").unwrap();
    f.rt.poll_once().await.unwrap();
    assert_eq!(state(&f.path, exec), "TERMINATED");
    assert!(!f.sla(exec).breached, "{:?}", f.sla(exec));
    assert_eq!(f.spy.calls().len(), 0);
}
