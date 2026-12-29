//! The metrics of a run that a call seals outside a decision cycle.
//!
//! No cycle ends such a run, so the call that seals it records its metrics.
//! Each test mirrors a Postgres close in `seal_metrics_tests.rs` of the core
//! crate:
//!
//! - A schedule overlap cleanup seals the oldest run. Postgres cancels or
//!   terminates it through the cancel and terminate routes.
//! - An update that reaches a history cap ends the run at the cap. The
//!   Postgres history ceiling scan ends such a run outside a decision.
//! - A start under `TerminateIfRunning` ends its live prior. The Postgres
//!   start records the prior `cancelled`.
//! - A terminate, a cancel of a paused run or a seal at a passed deadline
//!   ends a run. That run has an admitted update with no result.
//!
//! Each close records the terminal counter, with the `workflow` and `queue`
//! labels, and no `harvest.workflow.duration`. It also reports each update
//! handler that the run left unfinished, as each Postgres close does.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::policy::{OverlapPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{MetricsRecorder, WorkflowStatus};
use autumn_harvest::{ParentClosePolicy, UpdateId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    ExecutionFilter, ExecutionSummary, RunState, SqliteError, SqliteRuntime, StartOptions, Stored,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// Waits for `go`. It answers the update `bump`. It checks for a cancel
/// before the wait, so a cancelled history replays.
#[workflow]
async fn sm_hold(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.register_update_handler_no_validator("bump", |input: Value| async move { Ok(input) });
    if ctx.is_cancelled() {
        return Ok(());
    }
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Waits for `go`. Under a cancel it runs the unregistered activity
/// `sm_missing`, so no drive can advance it.
#[workflow]
async fn sm_stuck_cleanup(ctx: &WorkflowContext, n: i64) -> Result<(), String> {
    if ctx.is_cancelled() {
        ctx.execute_activity_raw("sm_missing", json!(n), "default")
            .await
            .map_err(|e| e.to_string())?;
        return Ok(());
    }
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Waits for `go` with a one-second execution timeout.
#[workflow(execution_timeout = "1s")]
async fn sm_bounded(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Spawns a detached `sm_hold` child, then completes on `go`. The input
/// `terminate` picks the `Terminate` parent-close policy, else
/// `RequestCancel`.
#[workflow]
async fn sm_parent(ctx: &WorkflowContext, terminate: bool) -> Result<(), String> {
    let policy = if terminate {
        ParentClosePolicy::Terminate
    } else {
        ParentClosePolicy::RequestCancel
    };
    ctx.spawn_child_workflow_detached_raw("sm_hold", json!(1), policy)
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const MINUTE: i64 = 60_000;

/// One metric call.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    Started(String, String),
    Duration(String, String, WorkflowStatus),
    Terminal(String, String, WorkflowStatus),
    Timeout(String, String),
    HistorySize(String),
    Unfinished(String, String, u64),
    Superseded(String),
}

/// Records each workflow call.
#[derive(Default)]
struct Spy(Mutex<Vec<Call>>);

impl Spy {
    fn push(&self, call: Call) {
        self.0.lock().unwrap().push(call);
    }

    fn calls(&self) -> Vec<Call> {
        self.0.lock().unwrap().clone()
    }

    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }
}

impl MetricsRecorder for Spy {
    fn record_workflow_started(&self, workflow_name: &str, queue: &str) {
        self.push(Call::Started(workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_workflow_completed(
        &self,
        workflow_name: &str,
        queue: &str,
        _duration_secs: f64,
        status: WorkflowStatus,
    ) {
        self.push(Call::Duration(
            workflow_name.to_owned(),
            queue.to_owned(),
            status,
        ));
    }

    fn record_workflow_terminal(&self, workflow_name: &str, queue: &str, outcome: WorkflowStatus) {
        self.push(Call::Terminal(
            workflow_name.to_owned(),
            queue.to_owned(),
            outcome,
        ));
    }

    fn record_workflow_timeout(&self, workflow_name: &str, queue: &str) {
        self.push(Call::Timeout(workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_workflow_history_size(&self, workflow_name: &str, _event_count: u64) {
        self.push(Call::HistorySize(workflow_name.to_owned()));
    }

    fn record_workflow_unfinished_handlers(&self, workflow_name: &str, kind: &str, count: u64) {
        self.push(Call::Unfinished(
            workflow_name.to_owned(),
            kind.to_owned(),
            count,
        ));
    }

    fn record_concurrency_superseded(&self, workflow: &str) {
        self.push(Call::Superseded(workflow.to_owned()));
    }
}

/// A runtime on a file, so that a test can write a raw history row.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    clock: Arc<AtomicI64>,
    spy: Arc<Spy>,
    rt: SqliteRuntime,
}

fn runtime_at(path: &Path, clock: &Arc<AtomicI64>, spy: &Arc<Spy>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&sm_hold_info());
    rt.register_workflow(&sm_bounded_info());
    rt.register_workflow(&sm_stuck_cleanup_info());
    rt.register_workflow(&sm_parent_info());
    let ticks = clock.clone();
    rt.set_clock(move || Timestamp::from_millisecond(ticks.load(Ordering::SeqCst)).unwrap());
    rt.set_metrics(spy.clone());
    rt
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        let clock = Arc::new(AtomicI64::new(T0));
        let spy = Arc::new(Spy::default());
        let rt = runtime_at(&path, &clock, &spy);
        Self {
            _dir: dir,
            path,
            clock,
            spy,
            rt,
        }
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_millisecond(self.clock.load(Ordering::SeqCst)).unwrap()
    }

    fn advance(&self, ms: i64) {
        self.clock.fetch_add(ms, Ordering::SeqCst);
    }

    async fn poll_at(&mut self, at: i64) {
        self.clock.store(at, Ordering::SeqCst);
        self.rt.poll_once().await.unwrap();
    }

    /// Start `sm_hold` and drive it until it waits for `go`.
    async fn parked_hold(&mut self) -> ExecutionId {
        let exec = self.rt.start_workflow("sm_hold", json!(1)).unwrap();
        let parked = self.rt.run_until_blocked_as_of(exec, self.now()).await;
        assert!(
            matches!(parked, Ok(RunState::WaitingSignal(_))),
            "{parked:?}"
        );
        exec
    }

    /// Append an `UpdateAdmitted` that no handler resolves to the stored
    /// history of `exec`, as the Postgres twins seed one.
    fn admit_unfinished_update(&self, exec: ExecutionId) {
        let event = WorkflowEvent::UpdateAdmitted {
            update_id: UpdateId::new(),
            name: "never".to_owned(),
            input: json!(null),
            timestamp: Timestamp::now(),
        };
        let raw = rusqlite::Connection::open(&self.path).unwrap();
        raw.execute(
            "INSERT INTO harvest_events (exec_id, seq, event_json) \
             SELECT ?1, COALESCE(MAX(seq), -1) + 1, ?2 FROM harvest_events WHERE exec_id = ?1",
            rusqlite::params![exec.to_string(), serde_json::to_string(&event).unwrap()],
        )
        .unwrap();
    }

    /// The runs of `sm_hold`, oldest first.
    fn hold_runs(&self) -> Vec<ExecutionSummary> {
        let mut rows = self
            .rt
            .list_executions(&ExecutionFilter::new().workflow_name("sm_hold"))
            .unwrap()
            .executions;
        rows.reverse();
        rows
    }
}

fn state(row: &ExecutionSummary) -> String {
    match &row.state {
        Stored::Value(state) => state.clone(),
        other => panic!("no state: {other:?}"),
    }
}

fn terminal(name: &str, status: WorkflowStatus) -> Call {
    Call::Terminal(name.to_owned(), "default".to_owned(), status)
}

fn unfinished(name: &str) -> Call {
    Call::Unfinished(name.to_owned(), "update".to_owned(), 1)
}

fn every_minute(policy: OverlapPolicy) -> WorkflowSchedule {
    WorkflowSchedule::new("sm_hold", Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!(5))
        .with_overlap_policy(policy)
}

/// Twin of the Postgres
/// `overlap_terminate_other_records_the_terminated_terminal`.
///
/// `TerminateOther` seals the oldest run `TERMINATED` outside a cycle. The
/// fire records the `terminated` terminal once and no duration. It reports
/// the update that the run left unfinished.
#[tokio::test]
async fn overlap_terminate_other_records_the_terminated_terminal() {
    let mut f = Fixture::new();
    f.rt.upsert_schedule(&every_minute(OverlapPolicy::TerminateOther))
        .unwrap();
    f.poll_at(T0 + MINUTE).await;
    let first = f.hold_runs()[0].execution_id().unwrap();
    f.admit_unfinished_update(first);
    f.spy.clear();

    f.poll_at(T0 + 2 * MINUTE).await;

    let states: Vec<String> = f.hold_runs().iter().map(state).collect();
    assert_eq!(states, vec!["TERMINATED", "RUNNING"]);
    let calls = f.spy.calls();
    let closes: Vec<&Call> = calls
        .iter()
        .filter(|c| !matches!(c, Call::Started(..)))
        .collect();
    assert_eq!(
        closes,
        vec![
            &terminal("sm_hold", WorkflowStatus::Terminated),
            &unfinished("sm_hold"),
        ],
        "{calls:?}"
    );
}

/// Twin of the Postgres
/// `overlap_cancel_other_records_the_cancelled_terminal`, for a paused run.
///
/// A paused run runs no cycle, so `CancelOther` seals it `CANCELLED` at the
/// fire. The fire records the `cancelled` terminal once and no duration. It
/// reports the update that the run left unfinished.
#[tokio::test]
async fn overlap_cancel_other_of_a_paused_run_records_the_cancelled_terminal() {
    let mut f = Fixture::new();
    f.rt.upsert_schedule(&every_minute(OverlapPolicy::CancelOther))
        .unwrap();
    f.poll_at(T0 + MINUTE).await;
    let first = f.hold_runs()[0].execution_id().unwrap();
    f.rt.pause_workflow(first, None, "test").unwrap();
    f.admit_unfinished_update(first);
    f.spy.clear();

    f.poll_at(T0 + 2 * MINUTE).await;

    let states: Vec<String> = f.hold_runs().iter().map(state).collect();
    assert_eq!(states, vec!["CANCELLED", "RUNNING"]);
    let calls = f.spy.calls();
    let closes: Vec<&Call> = calls
        .iter()
        .filter(|c| !matches!(c, Call::Started(..)))
        .collect();
    assert_eq!(
        closes,
        vec![
            &terminal("sm_hold", WorkflowStatus::Cancelled),
            &unfinished("sm_hold"),
        ],
        "{calls:?}"
    );
}

/// Twin of the Postgres
/// `overlap_cancel_other_records_the_cancelled_terminal`, for a running run.
///
/// `CancelOther` asks a running run to cancel. Its next cycle ends it and
/// records the `cancelled` terminal once and no duration. It reports the
/// update that the run left unfinished. Postgres seals it at the fire, with
/// the same metrics.
#[tokio::test]
async fn overlap_cancel_other_of_a_running_run_records_the_cancelled_terminal() {
    let mut f = Fixture::new();
    f.rt.upsert_schedule(&every_minute(OverlapPolicy::CancelOther))
        .unwrap();
    f.poll_at(T0 + MINUTE).await;
    let first = f.hold_runs()[0].execution_id().unwrap();
    f.admit_unfinished_update(first);
    f.spy.clear();

    f.poll_at(T0 + 2 * MINUTE).await;
    f.rt.run_until_idle().await.unwrap();

    let states: Vec<String> = f.hold_runs().iter().map(state).collect();
    assert_eq!(states, vec!["CANCELLED", "RUNNING"]);
    let calls = f.spy.calls();
    let closes: Vec<&Call> = calls
        .iter()
        .filter(|c| !matches!(c, Call::Started(..)))
        .collect();
    assert_eq!(
        closes,
        vec![
            &terminal("sm_hold", WorkflowStatus::Cancelled),
            &unfinished("sm_hold"),
        ],
        "{calls:?}"
    );
}

/// Twin of the Postgres
/// `history_ceiling_records_the_failed_terminal_and_no_duration`.
///
/// An update that would reach the event cap ends the run `FAILED` outside a
/// cycle. The call records the `failed` terminal once. It records no
/// duration and no history size, as the Postgres ceiling scan records none.
#[tokio::test]
async fn an_update_at_the_cap_records_the_failed_terminal() {
    let mut f = Fixture::new();
    let exec = f.parked_hold().await;
    f.admit_unfinished_update(exec);
    let len = u64::try_from(f.rt.load_history(exec).unwrap().len()).unwrap();
    f.rt.set_history_event_hard_cap(Some(len + 2));
    f.spy.clear();

    let err = f.rt.update(exec, "bump", json!(5)).await.unwrap_err();

    assert!(
        matches!(err, SqliteError::UpdateHistoryCapReached { .. }),
        "{err:?}"
    );
    assert_eq!(
        f.spy.calls(),
        vec![
            terminal("sm_hold", WorkflowStatus::Failed),
            unfinished("sm_hold"),
        ]
    );
}

/// An update at the cap under a pending cancel ends the run `CANCELLED`.
/// The call records the `cancelled` terminal once and no duration.
#[tokio::test]
async fn an_update_at_the_cap_under_a_pending_cancel_records_the_cancelled_terminal() {
    let mut f = Fixture::new();
    let exec = f.parked_hold().await;
    let len = u64::try_from(f.rt.load_history(exec).unwrap().len()).unwrap();
    f.rt.set_history_event_hard_cap(Some(len + 2));
    f.rt.cancel(exec, "stop").unwrap();
    f.spy.clear();

    let err = f.rt.update(exec, "bump", json!(5)).await.unwrap_err();

    assert!(
        matches!(err, SqliteError::UpdateHistoryCapReached { .. }),
        "{err:?}"
    );
    assert_eq!(
        f.spy.calls(),
        vec![terminal("sm_hold", WorkflowStatus::Cancelled)]
    );
}

/// Twin of the Postgres
/// `terminate_if_running_records_the_cancelled_terminal_of_its_prior`.
///
/// A start under `TerminateIfRunning` ends its live prior. The start records
/// the `cancelled` terminal of the prior once, and no supersede.
#[tokio::test]
async fn terminate_if_running_records_the_cancelled_terminal_of_its_prior() {
    let mut f = Fixture::new();
    let options = || {
        StartOptions::new()
            .workflow_id("key")
            .reuse_policy(WorkflowIdReusePolicy::TerminateIfRunning)
    };
    let prior =
        f.rt.start_workflow_with_options("sm_hold", json!(1), options())
            .unwrap()
            .exec_id;
    f.rt.run_until_blocked_as_of(prior, f.now()).await.unwrap();
    f.admit_unfinished_update(prior);
    f.spy.clear();

    let fresh =
        f.rt.start_workflow_with_options("sm_hold", json!(2), options())
            .unwrap()
            .exec_id;

    assert_ne!(fresh, prior);
    assert_eq!(
        f.spy.calls(),
        vec![
            terminal("sm_hold", WorkflowStatus::Cancelled),
            unfinished("sm_hold"),
        ]
    );
}

/// Twin of the Postgres
/// `terminate_reports_the_unfinished_update_handlers`.
///
/// A terminate records the `terminated` terminal and reports the update that
/// the run left unfinished.
#[tokio::test]
async fn terminate_reports_the_unfinished_update_handlers() {
    let mut f = Fixture::new();
    let exec = f.parked_hold().await;
    f.admit_unfinished_update(exec);
    f.spy.clear();

    f.rt.terminate(exec, "stop").unwrap();

    assert_eq!(
        f.spy.calls(),
        vec![
            terminal("sm_hold", WorkflowStatus::Terminated),
            unfinished("sm_hold"),
        ]
    );
}

/// Twin of the Postgres
/// `cancel_reports_the_unfinished_update_handlers`.
///
/// A cancel of a paused run seals it at once. The call records the
/// `cancelled` terminal and reports the update that the run left unfinished.
#[tokio::test]
async fn a_cancel_of_a_paused_run_reports_the_unfinished_update_handlers() {
    let mut f = Fixture::new();
    let exec = f.parked_hold().await;
    f.rt.pause_workflow(exec, None, "test").unwrap();
    f.admit_unfinished_update(exec);
    f.spy.clear();

    f.rt.cancel(exec, "stop").unwrap();

    assert_eq!(
        f.spy.calls(),
        vec![
            terminal("sm_hold", WorkflowStatus::Cancelled),
            unfinished("sm_hold"),
        ]
    );
}

/// Twin of the Postgres
/// `timeout_scan_reports_the_unfinished_update_handlers`.
///
/// A late signal seals an overdue run outside a cycle. The seal records the
/// timeout counter and the `timed_out` terminal. It reports the update that
/// the run left unfinished.
#[tokio::test]
async fn an_overdue_seal_reports_the_unfinished_update_handlers() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("sm_bounded", json!(1)).unwrap();
    f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    f.admit_unfinished_update(exec);
    f.spy.clear();
    f.advance(2_000);

    assert!(f.rt.send_signal(exec, "go", json!(null)).is_err());

    assert_eq!(
        f.spy.calls(),
        vec![
            Call::Timeout("sm_bounded".into(), "default".into()),
            terminal("sm_bounded", WorkflowStatus::TimedOut),
            unfinished("sm_bounded"),
        ]
    );
}

/// Twin of the Postgres
/// `cancel_reports_the_unfinished_update_handlers`, for a run that no drive
/// can advance.
///
/// A pending cancel ends such a run after its failed cycle. No cycle ends
/// it, so the seal records the `cancelled` terminal once and no duration.
#[tokio::test]
async fn a_cancel_of_a_run_that_no_drive_can_advance_records_the_cancelled_terminal() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("sm_stuck_cleanup", json!(1)).unwrap();
    f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    f.rt.cancel(exec, "stop").unwrap();
    f.spy.clear();

    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await;

    assert!(
        matches!(&done, Ok(RunState::Cancelled(reason)) if reason == "stop"),
        "{done:?}"
    );
    assert_eq!(
        f.spy.calls(),
        vec![terminal("sm_stuck_cleanup", WorkflowStatus::Cancelled)]
    );
}

/// Start `sm_parent` with `terminate`, park its detached child with an
/// unfinished update, then complete the parent. Return the recorded calls
/// of the child.
async fn cascade_calls(terminate: bool) -> Vec<Call> {
    let mut f = Fixture::new();
    let parent = f.rt.start_workflow("sm_parent", json!(terminate)).unwrap();
    let parked = f.rt.run_until_blocked_as_of(parent, f.now()).await;
    assert!(
        matches!(parked, Ok(RunState::WaitingSignal(_))),
        "{parked:?}"
    );
    let child = f.hold_runs()[0].execution_id().unwrap();
    let held = f.rt.run_until_blocked_as_of(child, f.now()).await;
    assert!(matches!(held, Ok(RunState::WaitingSignal(_))), "{held:?}");
    f.admit_unfinished_update(child);
    f.spy.clear();

    f.rt.send_signal(parent, "go", json!(null)).unwrap();
    let done = f.rt.run_until_blocked_as_of(parent, f.now()).await;
    assert!(matches!(done, Ok(RunState::Completed(_))), "{done:?}");
    let expected = if terminate { "FAILED" } else { "CANCELLED" };
    assert_eq!(state(&f.hold_runs()[0]), expected);
    f.spy
        .calls()
        .into_iter()
        .filter(|c| match c {
            Call::Terminal(name, ..) | Call::Unfinished(name, ..) | Call::Duration(name, ..) => {
                name == "sm_hold"
            }
            _ => false,
        })
        .collect()
}

/// Twin of the Postgres cross-shard cascade, which records the child
/// `cancelled`.
///
/// A `request_cancel` parent-close cascade seals the detached child in the
/// close of its parent. The close records the `cancelled` terminal of the
/// child once and no duration. It reports the update that the child left
/// unfinished.
#[tokio::test]
async fn a_request_cancel_cascade_records_the_cancelled_terminal_of_its_child() {
    assert_eq!(
        cascade_calls(false).await,
        vec![
            terminal("sm_hold", WorkflowStatus::Cancelled),
            unfinished("sm_hold"),
        ]
    );
}

/// A `terminate` parent-close cascade records the `terminated` terminal of
/// the child once, as the Postgres cascade does. It reports the update that
/// the child left unfinished.
#[tokio::test]
async fn a_terminate_cascade_records_the_terminated_terminal_of_its_child() {
    assert_eq!(
        cascade_calls(true).await,
        vec![
            terminal("sm_hold", WorkflowStatus::Terminated),
            unfinished("sm_hold"),
        ]
    );
}
