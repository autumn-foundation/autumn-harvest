//! The `queue` label of each engine metric on a run of a named queue.
//!
//! Postgres labels each workflow metric with the queue of its run. It labels
//! each activity metric with the queue of its task, and a local activity
//! with the queue of its run. This runtime records the same labels. Each run
//! here starts on [`RUN_QUEUE`]. Each activity task runs on [`TASK_QUEUE`].
//! So no call may name the `default` queue.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` or `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{ActivityStatus, MetricsRecorder, ResidentOutcome, WorkflowStatus};
use autumn_harvest_sqlite::{Admission, RunState, SqliteRuntime, StartOptions};
use jiff::Timestamp;
use serde_json::{Value, json};

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;

/// The queue of each run in this file.
const RUN_QUEUE: &str = "bulk";

/// The queue of each activity task in this file.
const TASK_QUEUE: &str = "bulk-io";

#[activity(queue = "bulk-io")]
async fn ql_ping(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

#[activity(queue = "bulk-io")]
async fn ql_pong(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 2)
}

/// An activity that panics on each of its two attempts.
#[activity(queue = "bulk-io", retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn ql_boom(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    panic!("the activity panics")
}

/// A local activity that panics on each of its two attempts.
#[activity(local = true, retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn ql_local_boom(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    panic!("the local activity panics")
}

/// Runs `ql_ping`, registers the `add` update, then waits for `go`.
#[workflow]
async fn ql_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    let next: i64 = ctx
        .execute_activity(&ql_ping_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(next)
}

/// Waits for `go`.
#[workflow]
async fn ql_waiter(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Runs `ql_boom` and reports its failure as a result.
#[workflow]
async fn ql_boom_flow(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&ql_boom_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// Runs `ql_local_boom` and reports its failure as a result.
#[workflow]
async fn ql_local_flow(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_local_activity::<_, i64>(&ql_local_boom_info(), n)
        .await
    {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// A workflow body that panics on each cycle.
#[workflow]
async fn ql_panics(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    panic!("the workflow panics")
}

/// Always fails. The run retries once, ten seconds later.
#[workflow(retry = RetryPolicy {
    max_attempts: 2,
    initial_interval: Duration::from_secs(10),
    backoff_coefficient: 1.0,
    max_interval: Duration::from_secs(10),
    non_retryable_errors: Vec::new(),
    jitter: JitterPolicy::None,
})]
async fn ql_retried(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    let _ = ctx;
    Err("broken".to_owned())
}

/// Waits for `go` and has a one-second execution timeout.
#[workflow(execution_timeout = "1s")]
async fn ql_bounded(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Waits for `go` and has a one-second SLA.
#[workflow(sla = "1s")]
async fn ql_sla(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// A start that a two-second debounce holds.
#[workflow(debounce(key = "input.k", window = "2s"))]
async fn ql_debounced(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Races `ql_ping` against `ql_pong`. Branch 0 is enqueued first, so
/// `ql_ping` wins on this backend and `ql_pong` loses.
#[workflow]
async fn ql_hedged(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let winner = ctx
        .race()
        .activity_raw("ql_ping", json!(n), TASK_QUEUE)
        .activity_raw("ql_pong", json!(n), TASK_QUEUE)
        .run()
        .await
        .map_err(|e| e.to_string())?;
    winner.decode().map_err(|e| e.to_string())
}

/// Races `ql_waiter` as a child against a one-minute deadline.
#[workflow]
async fn ql_parent_deadline(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let out = ctx
        .spawn_child_workflow_timeout("ql_waiter", json!(n), Duration::from_secs(60))
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "child": out }))
}

/// One run of the key. A new run cancels the running one.
#[workflow(concurrency(key = "input.k", limit = 1, on_conflict = "cancel_running"))]
async fn ql_latest(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// One recorded call: the metric, the workflow or activity name, the queue
/// label and the status, if the call has one.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Call {
    metric: &'static str,
    name: String,
    queue: String,
    status: Option<String>,
}

/// Records each call that carries a `queue` label.
#[derive(Default)]
struct Spy(Mutex<Vec<Call>>);

impl Spy {
    fn push(&self, metric: &'static str, name: &str, queue: &str, status: Option<String>) {
        self.0.lock().unwrap().push(Call {
            metric,
            name: name.to_owned(),
            queue: queue.to_owned(),
            status,
        });
    }

    fn calls(&self) -> Vec<Call> {
        self.0.lock().unwrap().clone()
    }

    /// The queue labels of each call of `metric`.
    fn queues(&self, metric: &str) -> Vec<String> {
        self.calls()
            .into_iter()
            .filter(|c| c.metric == metric)
            .map(|c| c.queue)
            .collect()
    }

    /// The calls of `metric`, as `(name, queue, status)`.
    fn of(&self, metric: &str) -> Vec<(String, String, Option<String>)> {
        self.calls()
            .into_iter()
            .filter(|c| c.metric == metric)
            .map(|c| (c.name, c.queue, c.status))
            .collect()
    }

    /// Assert that no call names the `default` queue.
    fn assert_no_default(&self) {
        let stray: Vec<Call> = self
            .calls()
            .into_iter()
            .filter(|c| c.queue == "default" || c.queue.is_empty())
            .collect();
        assert_eq!(stray, Vec::<Call>::new(), "a call names no real queue");
    }
}

/// The text of a workflow status.
fn wf(status: WorkflowStatus) -> String {
    format!("{status:?}")
}

/// The text of an activity status.
fn act(status: ActivityStatus) -> String {
    format!("{status:?}")
}

impl MetricsRecorder for Spy {
    fn record_workflow_started(&self, workflow_name: &str, queue: &str) {
        self.push("started", workflow_name, queue, None);
    }

    fn record_workflow_completed(
        &self,
        workflow_name: &str,
        queue: &str,
        _duration_secs: f64,
        status: WorkflowStatus,
    ) {
        self.push("duration", workflow_name, queue, Some(wf(status)));
    }

    fn record_workflow_terminal(&self, workflow_name: &str, queue: &str, outcome: WorkflowStatus) {
        self.push("terminal", workflow_name, queue, Some(wf(outcome)));
    }

    fn record_workflow_timeout(&self, workflow_name: &str, queue: &str) {
        self.push("timeout", workflow_name, queue, None);
    }

    fn record_workflow_chain_timeout(&self, workflow_name: &str, queue: &str) {
        self.push("chain_timeout", workflow_name, queue, None);
    }

    fn record_workflow_sla_breach(&self, workflow_name: &str, queue: &str) {
        self.push("sla_breach", workflow_name, queue, None);
    }

    fn record_workflow_retry(&self, workflow_name: &str, queue: &str) {
        self.push("workflow_retry", workflow_name, queue, None);
    }

    fn record_workflow_panic(&self, workflow_name: &str, queue: &str) {
        self.push("workflow_panic", workflow_name, queue, None);
    }

    fn record_workflow_paused(&self, workflow_name: &str, queue: &str) {
        self.push("paused", workflow_name, queue, None);
    }

    fn record_workflow_pause_duration(&self, workflow_name: &str, queue: &str, _secs: f64) {
        self.push("pause_duration", workflow_name, queue, None);
    }

    fn record_workflow_resident(&self, workflow_name: &str, queue: &str, outcome: ResidentOutcome) {
        self.push(
            "resident",
            workflow_name,
            queue,
            Some(format!("{outcome:?}")),
        );
    }

    fn record_signal_received(&self, workflow_name: &str, queue: &str) {
        self.push("signal_received", workflow_name, queue, None);
    }

    fn record_update_admitted(&self, workflow_name: &str, queue: &str) {
        self.push("update_admitted", workflow_name, queue, None);
    }

    fn record_update_completed(&self, workflow_name: &str, _update_name: &str, queue: &str) {
        self.push("update_completed", workflow_name, queue, None);
    }

    fn record_debounce_fired(&self, workflow_name: &str, queue: &str) {
        self.push("debounce_fired", workflow_name, queue, None);
    }

    fn record_activity_completed(
        &self,
        activity_name: &str,
        queue: &str,
        _duration_secs: f64,
        status: ActivityStatus,
    ) {
        self.push("activity_duration", activity_name, queue, Some(act(status)));
    }

    fn record_activity_attempt(&self, activity_name: &str, queue: &str, outcome: ActivityStatus) {
        self.push("activity_attempt", activity_name, queue, Some(act(outcome)));
    }

    fn record_activity_retried(&self, activity_name: &str, queue: &str) {
        self.push("activity_retried", activity_name, queue, None);
    }

    fn record_activity_panic(&self, activity_name: &str, queue: &str) {
        self.push("activity_panic", activity_name, queue, None);
    }
}

/// A runtime on a file, with its clock in epoch milliseconds.
struct Fixture {
    _dir: tempfile::TempDir,
    clock: Arc<AtomicI64>,
    spy: Arc<Spy>,
    rt: SqliteRuntime,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = SqliteRuntime::open(dir.path().join("q.db")).unwrap();
        for info in [
            ql_flow_info(),
            ql_waiter_info(),
            ql_boom_flow_info(),
            ql_local_flow_info(),
            ql_panics_info(),
            ql_retried_info(),
            ql_bounded_info(),
            ql_sla_info(),
            ql_debounced_info(),
            ql_hedged_info(),
            ql_parent_deadline_info(),
            ql_latest_info(),
        ] {
            rt.register_workflow(&info);
        }
        rt.register_activity(&ql_ping_info());
        rt.register_activity(&ql_pong_info());
        rt.register_activity(&ql_boom_info());
        rt.register_activity(&ql_local_boom_info());
        let clock = Arc::new(AtomicI64::new(T0));
        let ticks = clock.clone();
        rt.set_clock(move || Timestamp::from_millisecond(ticks.load(Ordering::SeqCst)).unwrap());
        let spy = Arc::new(Spy::default());
        rt.set_metrics(spy.clone());
        Self {
            _dir: dir,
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

    /// Start `workflow_name` on [`RUN_QUEUE`].
    fn start(&mut self, workflow_name: &str, input: Value) -> ExecutionId {
        self.start_keyed(workflow_name, input, StartOptions::new())
    }

    fn start_keyed(
        &mut self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> ExecutionId {
        self.rt
            .start_workflow_with_options(workflow_name, input, options.queue(RUN_QUEUE))
            .unwrap()
            .exec_id
    }

    async fn drive(&mut self, exec: ExecutionId) -> RunState {
        let now = self.now();
        self.rt.run_until_blocked_as_of(exec, now).await.unwrap()
    }
}

fn run_q() -> String {
    RUN_QUEUE.to_owned()
}

fn task_q() -> String {
    TASK_QUEUE.to_owned()
}

/// Each metric of one run names a real queue. The start, the signal, the
/// update, the duration and the terminal name the queue of the run. The
/// activity names the queue of its task.
#[tokio::test]
async fn a_run_and_its_activity_name_their_queues() {
    let mut f = Fixture::new();
    let exec = f.start("ql_flow", json!(1));
    let parked = f.drive(exec).await;
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.rt.update(exec, "add", json!(2)).await.unwrap();
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let done = f.drive(exec).await;
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");

    assert_eq!(f.spy.queues("started"), [run_q()]);
    assert_eq!(f.spy.queues("signal_received"), [run_q()]);
    assert_eq!(f.spy.queues("update_admitted"), [run_q()]);
    assert_eq!(f.spy.queues("update_completed"), [run_q()]);
    assert_eq!(
        f.spy.of("duration"),
        [(
            "ql_flow".into(),
            run_q(),
            Some(wf(WorkflowStatus::Completed))
        )]
    );
    assert_eq!(
        f.spy.of("terminal"),
        [(
            "ql_flow".into(),
            run_q(),
            Some(wf(WorkflowStatus::Completed))
        )]
    );
    assert_eq!(
        f.spy.of("activity_duration"),
        [(
            "ql_ping".into(),
            task_q(),
            Some(act(ActivityStatus::Completed))
        )]
    );
    assert_eq!(f.spy.queues("activity_attempt"), [task_q()]);
    f.spy.assert_no_default();
}

/// A panicking activity counts each panic and its retry on the queue of its
/// task, as the Postgres worker does.
#[tokio::test]
async fn an_activity_panic_and_its_retry_name_the_task_queue() {
    let mut f = Fixture::new();
    let exec = f.start("ql_boom_flow", json!(1));
    f.rt.run_until_idle().await.unwrap();
    let done = f.drive(exec).await;
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");

    assert_eq!(f.spy.queues("activity_panic"), [task_q(), task_q()]);
    assert_eq!(f.spy.queues("activity_retried"), [task_q()]);
    assert_eq!(f.spy.queues("activity_attempt"), [task_q(), task_q()]);
    f.spy.assert_no_default();
}

/// A local activity runs on the workflow task of its run. Postgres labels
/// its panic with the queue of that task, so the run queue.
#[tokio::test]
async fn a_local_activity_panic_names_the_run_queue() {
    let mut f = Fixture::new();
    let exec = f.start("ql_local_flow", json!(1));
    f.rt.run_until_idle().await.unwrap();
    let done = f.drive(exec).await;
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");

    assert_eq!(f.spy.queues("activity_panic"), [run_q(), run_q()]);
    f.spy.assert_no_default();
}

/// A workflow panic counts on the queue of its run.
#[tokio::test]
async fn a_workflow_panic_names_the_run_queue() {
    let mut f = Fixture::new();
    let exec = f.start("ql_panics", json!(1));
    // The drive reports the contained panic as an error.
    let now = f.now();
    let _ = f.rt.run_until_blocked_as_of(exec, now).await;

    assert_ne!(f.spy.queues("workflow_panic"), [] as [String; 0]);
    assert!(
        f.spy
            .queues("workflow_panic")
            .iter()
            .all(|q| q == RUN_QUEUE),
        "{:?}",
        f.spy.calls()
    );
    f.spy.assert_no_default();
}

/// A scheduled workflow retry counts on the queue of its run.
#[tokio::test]
async fn a_workflow_retry_names_the_run_queue() {
    let mut f = Fixture::new();
    let exec = f.start("ql_retried", json!(1));
    let failed = f.drive(exec).await;
    assert!(matches!(failed, RunState::Failed(_)), "{failed:?}");

    assert_eq!(f.spy.queues("workflow_retry"), [run_q()]);
    f.spy.assert_no_default();
}

/// A run timeout counts its counter and its terminal on the queue of its
/// run, at a gate seal and at a late signal.
#[tokio::test]
async fn a_run_timeout_names_the_run_queue() {
    let mut f = Fixture::new();
    let gated = f.start("ql_bounded", json!(1));
    let sealed = f.start("ql_bounded", json!(2));
    f.advance(2_000);
    let done = f.drive(gated).await;
    assert!(matches!(done, RunState::TimedOut(_)), "{done:?}");
    assert!(f.rt.send_signal(sealed, "go", json!(null)).is_err());

    assert_eq!(f.spy.queues("timeout"), [run_q(), run_q()]);
    assert_eq!(f.spy.queues("terminal"), [run_q(), run_q()]);
    assert_eq!(f.spy.queues("started"), [run_q(), run_q()]);
    f.spy.assert_no_default();
}

/// A pause and a resume count on the queue of the run.
#[tokio::test]
async fn a_pause_and_a_resume_name_the_run_queue() {
    let mut f = Fixture::new();
    let exec = f.start("ql_waiter", json!(1));
    let parked = f.drive(exec).await;
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    f.rt.resume_workflow(exec, "ops").unwrap();

    assert_eq!(f.spy.queues("paused"), [run_q()]);
    assert_eq!(f.spy.queues("pause_duration"), [run_q()]);
    f.spy.assert_no_default();
}

/// An SLA breach counts on the queue of the run.
#[tokio::test]
async fn an_sla_breach_names_the_run_queue() {
    let mut f = Fixture::new();
    let exec = f.start("ql_sla", json!(1));
    let parked = f.drive(exec).await;
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.advance(2_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();

    assert_eq!(f.spy.queues("sla_breach"), [run_q()]);
    f.spy.assert_no_default();
}

/// A debounce fire counts on the queue of the held start, as the Postgres
/// scanner labels it with the queue of its row.
#[tokio::test]
async fn a_debounce_fire_names_the_queue_of_the_held_start() {
    let mut f = Fixture::new();
    let admission =
        f.rt.admit_start(
            "ql_debounced",
            json!({ "k": "a" }),
            StartOptions::new().queue(RUN_QUEUE),
        )
        .unwrap();
    assert!(
        matches!(admission, Admission::Debounced(_)),
        "{admission:?}"
    );
    f.advance(3_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();

    assert_eq!(f.spy.queues("debounce_fired"), [run_q()]);
    f.spy.assert_no_default();
}

/// A race loser activity counts its failed attempt on the queue of its
/// task. A loser child counts its terminal on the queue of its run.
#[tokio::test]
async fn race_losers_name_their_queues() {
    let mut f = Fixture::new();
    let hedged = f.start("ql_hedged", json!(1));
    f.rt.run_until_idle().await.unwrap();
    let done = f.drive(hedged).await;
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    assert!(
        f.spy.of("activity_attempt").contains(&(
            "ql_pong".into(),
            task_q(),
            Some(act(ActivityStatus::Failed))
        )),
        "{:?}",
        f.spy.calls()
    );

    let parent = f.start("ql_parent_deadline", json!(1));
    let waiting = f.drive(parent).await;
    assert!(
        matches!(waiting, RunState::WaitingWorkflow(_)),
        "{waiting:?}"
    );
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    f.advance(61_000);
    let done = f.drive(parent).await;
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    assert!(
        f.spy.of("terminal").contains(&(
            "ql_waiter".into(),
            run_q(),
            Some(wf(WorkflowStatus::Cancelled))
        )),
        "{:?}",
        f.spy.calls()
    );
    f.spy.assert_no_default();
}

/// A start that supersedes a run counts the cancelled terminal of that run
/// on the queue of the run.
#[tokio::test]
async fn a_superseded_run_names_its_queue() {
    let mut f = Fixture::new();
    let first = f.start("ql_latest", json!({ "k": "a" }));
    let parked = f.drive(first).await;
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.rt.pause_workflow(first, None, "ops").unwrap();
    let _second = f.start("ql_latest", json!({ "k": "a" }));

    assert_eq!(
        f.spy.of("terminal"),
        [(
            "ql_latest".into(),
            run_q(),
            Some(wf(WorkflowStatus::Cancelled))
        )]
    );
    f.spy.assert_no_default();
}

/// The resident sample of a decision counts on the queue of its run.
#[tokio::test]
async fn a_resident_sample_names_the_run_queue() {
    let mut f = Fixture::new();
    f.rt.set_resident_workflows(true);
    let exec = f.start("ql_waiter", json!(1));
    let parked = f.drive(exec).await;
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let done = f.drive(exec).await;
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");

    assert!(!f.spy.queues("resident").is_empty(), "{:?}", f.spy.calls());
    f.spy.assert_no_default();
}
