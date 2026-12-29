//! The catalogue metrics that the `SQLite` runtime records.
//!
//! The Postgres worker records `harvest.workflow.started` once for each run.
//! It records the duration of each workflow and activity, and each timer
//! that it arms. It also records each schedule slot that starts a run. This
//! runtime records the same calls on the recorder of `set_metrics`, with the
//! same labels. Each history here replays on the core `WorkflowReplayer`.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` or `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use std::path::{Path, PathBuf};

use autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX;
use autumn_harvest::dlq_model::RedriveOutcome;
use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetPoint, ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::telemetry::{ActivityStatus, MetricsRecorder, WorkflowStatus};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{UpdateId, WorkflowIdReusePolicy, WorkflowInfo};
use autumn_harvest_sqlite::{
    Admission, RunState, SignalWithStart, SqliteRerunRequest, SqliteRuntime, StartOptions,
    UpdateWithStart,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;

#[activity]
async fn em_ping(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

#[activity]
async fn em_pong(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 2)
}

#[activity]
async fn em_broken(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Err("broken".to_owned())
}

/// Runs one activity, then waits on a one-second timer.
#[workflow]
async fn em_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let next: i64 = ctx
        .execute_activity(&em_ping_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    ctx.timer("nap", 1).await.map_err(|e| e.to_string())?;
    Ok(next)
}

/// Waits for `go`.
#[workflow]
async fn em_waiter(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Phase 0 continues as new at once. Phase 1 completes.
#[workflow]
async fn em_looper(ctx: &WorkflowContext, phase: i64) -> Result<i64, String> {
    if phase == 0 {
        ctx.continue_as_new(json!(1))
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(phase)
}

/// Runs an activity that always fails, and fails with its error.
#[workflow]
async fn em_failing(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&em_broken_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Completes at once.
#[workflow]
async fn em_tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Registers the `add` update, then waits for `go`.
#[workflow]
async fn em_cart(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Starts `em_tick` as a child and returns its result.
#[workflow]
async fn em_parent(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("em_tick", json!(n))
        .await
        .map_err(|e| e.to_string())
}

/// Races `em_ping` against `em_pong`. Branch 0 is enqueued first, so
/// `em_ping` wins on this backend and `em_pong` loses.
#[workflow]
async fn em_hedged(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let winner = ctx
        .race()
        .activity_raw("em_ping", json!(n), "default")
        .activity_raw("em_pong", json!(n), "default")
        .run()
        .await
        .map_err(|e| e.to_string())?;
    winner.decode().map_err(|e| e.to_string())
}

/// Races `em_waiter` as a child against a one-minute deadline.
#[workflow]
async fn em_parent_deadline(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let out = ctx
        .spawn_child_workflow_timeout("em_waiter", json!(n), Duration::from_secs(60))
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "child": out }))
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
async fn em_retried(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    let _ = ctx;
    Err("broken".to_owned())
}

/// Waits for `go` and has a one-second execution timeout.
#[workflow(execution_timeout = "1s")]
async fn em_bounded(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// A start that a two-second debounce holds.
#[workflow(debounce(key = "input.k", window = "2s"))]
async fn em_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[activity]
async fn em_seed(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!(1))
}

/// One node.
#[dag]
fn em_dag(dag: &mut DagBuilder) {
    let _seed = dag.activity(em_seed);
}

/// The name of a canary probe run.
const CANARY: &str = "__harvest_canary_probe__default";

/// A canary probe that completes at once.
fn em_canary_info() -> WorkflowInfo {
    WorkflowInfo {
        name: CANARY,
        ..em_tick_info()
    }
}

/// The probe of the `email` queue. It runs an activity, then a timer, as
/// the probe of the plugin does.
const PROBE_EMAIL: &str = "__harvest_canary_probe__email";

fn em_probe_email_info() -> WorkflowInfo {
    WorkflowInfo {
        name: PROBE_EMAIL,
        ..em_flow_info()
    }
}

/// The probe of the `slow` queue. It waits for `go` and times out after
/// one second.
const PROBE_SLOW: &str = "__harvest_canary_probe__slow";

fn em_probe_slow_info() -> WorkflowInfo {
    WorkflowInfo {
        name: PROBE_SLOW,
        ..em_bounded_info()
    }
}

/// The probe of the `broken` queue. Its activity fails.
const PROBE_BROKEN: &str = "__harvest_canary_probe__broken";

fn em_probe_broken_info() -> WorkflowInfo {
    WorkflowInfo {
        name: PROBE_BROKEN,
        ..em_failing_info()
    }
}

/// The probe of the `parked` queue. It waits for `go` with no timeout.
const PROBE_PARKED: &str = "__harvest_canary_probe__parked";

fn em_probe_parked_info() -> WorkflowInfo {
    WorkflowInfo {
        name: PROBE_PARKED,
        ..em_waiter_info()
    }
}

/// One recorded call, in a form that a test compares.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    Started(String, String),
    Duration(String, String, WorkflowStatus),
    Terminal(String, String, WorkflowStatus),
    Activity(String, String, ActivityStatus),
    Timer(f64),
    ScheduleRun(String, String),
    Timeout(String, String),
    CanarySuccess(String, u16),
    CanaryFailure(String, u16),
    CanaryRoundtrip(String, u16, f64),
    Failed(String, String, bool),
    Attempt(String, String, ActivityStatus),
    ContinueAsNew(String),
    Retry(String, String),
}

/// Records each catalogue call.
#[derive(Default)]
struct Spy(Mutex<Vec<Call>>);

impl Spy {
    fn push(&self, call: Call) {
        self.0.lock().unwrap().push(call);
    }

    fn calls(&self) -> Vec<Call> {
        self.0.lock().unwrap().clone()
    }

    fn started(&self) -> Vec<Call> {
        self.select(|c| matches!(c, Call::Started(..)))
    }

    fn durations(&self) -> Vec<Call> {
        self.select(|c| matches!(c, Call::Duration(..)))
    }

    fn terminals(&self) -> Vec<Call> {
        self.select(|c| matches!(c, Call::Terminal(..)))
    }

    fn activities(&self) -> Vec<Call> {
        self.select(|c| matches!(c, Call::Activity(..)))
    }

    fn failed(&self) -> Vec<Call> {
        self.select(|c| matches!(c, Call::Failed(..)))
    }

    fn attempts(&self) -> Vec<Call> {
        self.select(|c| matches!(c, Call::Attempt(..)))
    }

    fn timers(&self) -> Vec<Call> {
        self.select(|c| matches!(c, Call::Timer(..)))
    }

    fn timeouts(&self) -> Vec<Call> {
        self.select(|c| matches!(c, Call::Timeout(..)))
    }

    fn canary(&self) -> Vec<Call> {
        self.select(|c| {
            matches!(
                c,
                Call::CanarySuccess(..) | Call::CanaryFailure(..) | Call::CanaryRoundtrip(..)
            )
        })
    }

    fn select(&self, keep: impl Fn(&Call) -> bool) -> Vec<Call> {
        self.calls().into_iter().filter(|c| keep(c)).collect()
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

    fn record_activity_completed(
        &self,
        activity_name: &str,
        queue: &str,
        _duration_secs: f64,
        status: ActivityStatus,
    ) {
        self.push(Call::Activity(
            activity_name.to_owned(),
            queue.to_owned(),
            status,
        ));
    }

    fn record_activity_failed(
        &self,
        activity_name: &str,
        _workflow_type: &str,
        error_type: &str,
        non_retryable: bool,
    ) {
        self.push(Call::Failed(
            activity_name.to_owned(),
            error_type.to_owned(),
            non_retryable,
        ));
    }

    fn record_activity_attempt(&self, activity_name: &str, queue: &str, outcome: ActivityStatus) {
        self.push(Call::Attempt(
            activity_name.to_owned(),
            queue.to_owned(),
            outcome,
        ));
    }

    fn record_workflow_continue_as_new(&self, workflow_name: &str) {
        self.push(Call::ContinueAsNew(workflow_name.to_owned()));
    }

    fn record_workflow_retry(&self, workflow_name: &str, queue: &str) {
        self.push(Call::Retry(workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_timer_started(&self, duration_secs: f64) {
        self.push(Call::Timer(duration_secs));
    }

    fn record_schedule_run(&self, kind: &str, name: &str) {
        self.push(Call::ScheduleRun(kind.to_owned(), name.to_owned()));
    }

    fn record_workflow_timeout(&self, workflow_name: &str, queue: &str) {
        self.push(Call::Timeout(workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_canary_success(&self, queue: &str, shard: u16) {
        self.push(Call::CanarySuccess(queue.to_owned(), shard));
    }

    fn record_canary_failure(&self, queue: &str, shard: u16) {
        self.push(Call::CanaryFailure(queue.to_owned(), shard));
    }

    fn record_canary_roundtrip(&self, queue: &str, shard: u16, duration_secs: f64) {
        self.push(Call::CanaryRoundtrip(
            queue.to_owned(),
            shard,
            duration_secs,
        ));
    }
}

/// A runtime on a file, with its clock in epoch milliseconds.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    clock: Arc<AtomicI64>,
    spy: Arc<Spy>,
    rt: SqliteRuntime,
}

/// A runtime on `path` with each test type registered, the clock of
/// `clock` and the recorder `spy`.
fn runtime_at(path: &Path, clock: &Arc<AtomicI64>, spy: &Arc<Spy>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in [
        em_flow_info(),
        em_waiter_info(),
        em_looper_info(),
        em_failing_info(),
        em_tick_info(),
        em_cart_info(),
        em_parent_info(),
        em_hedged_info(),
        em_parent_deadline_info(),
        em_retried_info(),
        em_bounded_info(),
        em_debounced_info(),
        em_canary_info(),
        em_probe_email_info(),
        em_probe_slow_info(),
        em_probe_broken_info(),
        em_probe_parked_info(),
    ] {
        rt.register_workflow(&info);
    }
    rt.register_activity(&em_ping_info());
    rt.register_activity(&em_pong_info());
    rt.register_activity(&em_broken_info());
    rt.register_activity(&em_seed_info());
    rt.register_dag(&__autumn_dag_info_em_dag());
    let ticks = clock.clone();
    rt.set_clock(move || Timestamp::from_millisecond(ticks.load(Ordering::SeqCst)).unwrap());
    rt.set_metrics(spy.clone());
    rt
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db");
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

    /// Close the runtime, then open the same file with a fresh recorder.
    fn reopen(&mut self) {
        // The file has one writer, so the old runtime closes first.
        self.rt = SqliteRuntime::open_in_memory().unwrap();
        self.spy = Arc::new(Spy::default());
        self.rt = runtime_at(&self.path, &self.clock, &self.spy);
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_millisecond(self.clock.load(Ordering::SeqCst)).unwrap()
    }

    fn advance(&self, ms: i64) {
        self.clock.fetch_add(ms, Ordering::SeqCst);
    }

    /// The stored `start_pending` marker of `exec`.
    fn start_pending(&self, exec: ExecutionId) -> i64 {
        let raw = rusqlite::Connection::open(&self.path).unwrap();
        raw.query_row(
            "SELECT start_pending FROM harvest_executions WHERE exec_id = ?1",
            [exec.to_string()],
            |row| row.get(0),
        )
        .unwrap()
    }
}

async fn assert_replays(history: Vec<WorkflowEvent>, info: &WorkflowInfo) {
    let report = WorkflowReplayer::new()
        .register_fn(info.name, info.handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{:?}",
        report.status
    );
}

fn started(name: &str) -> Call {
    Call::Started(name.to_owned(), "default".to_owned())
}

/// One run with an activity and a timer records each catalogue call once,
/// with the `default` queue of the run. The `queue_labels` suite covers a
/// run on another queue.
#[tokio::test]
async fn one_run_records_each_catalogue_call_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_flow", json!(1)).unwrap();
    let blocked = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingTimer), "{blocked:?}");
    f.advance(2_000);
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");

    assert_eq!(f.spy.started(), vec![started("em_flow")]);
    assert_eq!(
        f.spy.activities(),
        vec![Call::Activity(
            "em_ping".into(),
            "default".into(),
            ActivityStatus::Completed
        )]
    );
    assert_eq!(f.spy.timers(), vec![Call::Timer(1.0)]);
    assert_eq!(
        f.spy.durations(),
        vec![Call::Duration(
            "em_flow".into(),
            "default".into(),
            WorkflowStatus::Completed
        )]
    );
    assert_eq!(
        f.spy.terminals(),
        vec![Call::Terminal(
            "em_flow".into(),
            "default".into(),
            WorkflowStatus::Completed
        )]
    );
    assert_replays(f.rt.load_history(exec).unwrap(), &em_flow_info()).await;
}

/// A run that waits across many drive passes records its start once. A
/// later signal does not record it again.
#[tokio::test]
async fn a_waiting_run_records_its_start_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_waiter", json!(2)).unwrap();
    for _ in 0..4 {
        f.rt.poll_once_as_of(f.now()).await.unwrap();
        f.advance(1_000);
    }
    assert_eq!(f.spy.started(), vec![started("em_waiter")]);
    assert!(
        f.spy.durations().is_empty(),
        "a waiting run is not terminal"
    );

    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    assert_eq!(f.spy.started(), vec![started("em_waiter")]);
    assert_eq!(f.spy.terminals().len(), 1);
    assert_replays(f.rt.load_history(exec).unwrap(), &em_waiter_info()).await;
}

/// A continue-as-new ends one run and starts the next, so each run records
/// its own start and its own terminal outcome.
#[tokio::test]
async fn a_successor_records_its_own_start() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_looper", json!(0)).unwrap();
    f.rt.run_until_idle().await.unwrap();

    assert_eq!(
        f.spy.started(),
        vec![started("em_looper"), started("em_looper")]
    );
    assert_eq!(
        f.spy.terminals(),
        vec![
            Call::Terminal(
                "em_looper".into(),
                "default".into(),
                WorkflowStatus::ContinuedAsNew
            ),
            Call::Terminal(
                "em_looper".into(),
                "default".into(),
                WorkflowStatus::Completed
            ),
        ]
    );
    assert_replays(f.rt.load_history(exec).unwrap(), &em_looper_info()).await;
}

/// A failed attempt records a `failed` activity duration. The failed run
/// records a `failed` terminal outcome.
#[tokio::test]
async fn a_failed_activity_and_run_record_failed() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_failing", json!(3)).unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Failed(_)), "{done:?}");

    let activities = f.spy.activities();
    assert_ne!(activities, Vec::new());
    assert!(
        activities
            .iter()
            .all(|c| *c
                == Call::Activity("em_broken".into(), "default".into(), ActivityStatus::Failed)),
        "{activities:?}"
    );
    assert_eq!(
        f.spy.terminals(),
        vec![Call::Terminal(
            "em_failing".into(),
            "default".into(),
            WorkflowStatus::Failed
        )]
    );
    assert_replays(f.rt.load_history(exec).unwrap(), &em_failing_info()).await;
}

/// Each failed attempt also records `harvest.activity.failed`, as the
/// Postgres `AttemptMetrics` does. The labels come from the failure payload.
/// A plain error string is a retryable `Error`.
#[tokio::test]
async fn a_failed_attempt_records_the_failed_counter() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_failing", json!(3)).unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Failed(_)), "{done:?}");

    let failed = f.spy.failed();
    assert_eq!(
        failed.len(),
        f.spy.activities().len(),
        "one record for each failed attempt"
    );
    assert!(
        failed
            .iter()
            .all(|c| *c == Call::Failed("em_broken".into(), "Error".into(), false)),
        "{failed:?}"
    );
}

/// A schedule slot that starts a run records one schedule run, with the
/// `workflow` kind and the schedule name, as the Postgres tick does.
#[tokio::test]
async fn a_fired_schedule_records_a_schedule_run() {
    let mut f = Fixture::new();
    f.rt.upsert_schedule(&WorkflowSchedule::new(
        "em_tick",
        Schedule::Interval(Duration::from_secs(60)),
    ))
    .unwrap();
    f.advance(61_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();

    let runs: Vec<Call> = f
        .spy
        .calls()
        .into_iter()
        .filter(|c| matches!(c, Call::ScheduleRun(..)))
        .collect();
    assert_eq!(
        runs,
        vec![Call::ScheduleRun("workflow".into(), "em_tick".into())]
    );
    assert_eq!(f.spy.started(), vec![started("em_tick")]);
}

/// The index of the `ActivityCompleted` event of `exec`.
fn completed_activity_at(rt: &SqliteRuntime, exec: ExecutionId) -> i64 {
    let at = rt
        .load_history(exec)
        .unwrap()
        .iter()
        .position(|event| matches!(event, WorkflowEvent::ActivityCompleted { .. }))
        .expect("the run completed its activity");
    i64::try_from(at).unwrap()
}

/// Drives `exec`, a run of `em_flow`, past its timer to its end.
async fn finish_flow(f: &mut Fixture, exec: ExecutionId) {
    let blocked = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingTimer), "{blocked:?}");
    f.advance(2_000);
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
}

/// Signals `go` to `exec` and drives it to its end.
async fn release(f: &mut Fixture, exec: ExecutionId) {
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
}

/// An update-with-start writes the update events before the first drive.
/// The run still records its start once.
#[tokio::test]
async fn an_update_with_start_records_its_start_once() {
    let mut f = Fixture::new();
    let outcome =
        f.rt.update_with_start(UpdateWithStart {
            workflow_name: "em_cart",
            workflow_id: "cart-1",
            input: json!(1),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            update_name: "add",
            update_input: json!(2),
            update_id: UpdateId::new(),
            idempotency_key: None,
            tenant: None,
            queue: None,
            load_shed: false,
        })
        .await
        .unwrap();
    assert!(outcome.started_fresh);
    for _ in 0..2 {
        f.rt.poll_once_as_of(f.now()).await.unwrap();
        f.advance(1_000);
    }
    release(&mut f, outcome.exec_id).await;

    assert_eq!(f.spy.started(), vec![started("em_cart")]);
    assert_eq!(f.spy.terminals().len(), 1);
}

/// An update of a fresh run before its first drive grows its history. The
/// first drive still records the start once.
#[tokio::test]
async fn an_update_before_the_first_drive_records_its_start_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_cart", json!(1)).unwrap();
    f.rt.update(exec, "add", json!(2)).await.unwrap();
    for _ in 0..2 {
        f.rt.poll_once_as_of(f.now()).await.unwrap();
        f.advance(1_000);
    }
    release(&mut f, exec).await;

    assert_eq!(f.spy.started(), vec![started("em_cart")]);
    assert_eq!(f.spy.terminals().len(), 1);
}

/// A fork carries a prefix of its source, so its first drive loads many
/// events. The fork records its own start once.
#[tokio::test]
async fn a_fork_records_its_start_once() {
    let mut f = Fixture::new();
    let source = f.rt.start_workflow("em_flow", json!(1)).unwrap();
    finish_flow(&mut f, source).await;
    let at = completed_activity_at(&f.rt, source);

    let fork =
        f.rt.fork(
            source,
            WorkflowForkRequest {
                fork_point: Some(ResetPoint::EventId { event_id: at }),
                reason: "what-if".to_owned(),
                operator_id: "tester".to_owned(),
                effects: ForkEffects::Recorded,
                ..WorkflowForkRequest::default()
            },
        )
        .unwrap()
        .new_exec_id;
    finish_flow(&mut f, fork).await;

    assert_eq!(
        f.spy.started(),
        vec![started("em_flow"), started("em_flow")],
        "the source and the fork each record one start"
    );
    assert_eq!(f.spy.terminals().len(), 2);
}

/// A reset carries a prefix of its source. The new run records its own
/// start once.
#[tokio::test]
async fn a_reset_records_its_start_once() {
    let mut f = Fixture::new();
    let source = f.rt.start_workflow("em_flow", json!(1)).unwrap();
    let blocked = f.rt.run_until_blocked_as_of(source, f.now()).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingTimer), "{blocked:?}");
    let at = completed_activity_at(&f.rt, source);

    let reset =
        f.rt.reset(
            source,
            WorkflowResetRequest {
                reset_to_event_id: Some(at),
                reset_point: None,
                reason: "bad deploy".to_owned(),
                operator_id: "oncall".to_owned(),
                signal_reapply: ResetSignalReapplyPolicy::Drop,
                allow_terminal_source: false,
            },
        )
        .unwrap()
        .new_exec_id;
    finish_flow(&mut f, reset).await;

    assert_eq!(
        f.spy.started(),
        vec![started("em_flow"), started("em_flow")],
        "the source and the reset run each record one start"
    );
}

/// A reset of a fork carries two markers. The reset run still records its
/// own start once.
#[tokio::test]
async fn a_reset_of_a_fork_records_its_start_once() {
    let mut f = Fixture::new();
    let source = f.rt.start_workflow("em_flow", json!(1)).unwrap();
    finish_flow(&mut f, source).await;
    let at = completed_activity_at(&f.rt, source);

    let fork =
        f.rt.fork(
            source,
            WorkflowForkRequest {
                fork_point: Some(ResetPoint::EventId { event_id: at }),
                reason: "what-if".to_owned(),
                operator_id: "tester".to_owned(),
                effects: ForkEffects::Recorded,
                ..WorkflowForkRequest::default()
            },
        )
        .unwrap()
        .new_exec_id;
    let blocked = f.rt.run_until_blocked_as_of(fork, f.now()).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingTimer), "{blocked:?}");

    let reset =
        f.rt.reset(
            fork,
            WorkflowResetRequest {
                reset_to_event_id: Some(at),
                reset_point: None,
                reason: "bad deploy".to_owned(),
                operator_id: "oncall".to_owned(),
                signal_reapply: ResetSignalReapplyPolicy::Drop,
                allow_terminal_source: false,
            },
        )
        .unwrap()
        .new_exec_id;
    finish_flow(&mut f, reset).await;

    assert_eq!(
        f.spy.started(),
        vec![started("em_flow"), started("em_flow"), started("em_flow")],
        "the source, the fork and the reset run each record one start"
    );
}

/// A signal-with-start records the start of the run it creates. A second
/// call attaches to that run and records no start.
#[tokio::test]
async fn a_signal_with_start_records_its_start_once() {
    let mut f = Fixture::new();
    let request = || SignalWithStart {
        workflow_name: "em_waiter",
        workflow_id: "waiter-1",
        input: json!(1),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        signal_name: "go",
        signal_payload: json!(null),
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: false,
    };
    let first = f.rt.signal_with_start(request()).unwrap();
    assert!(first.started_fresh);
    let second = f.rt.signal_with_start(request()).unwrap();
    assert!(!second.started_fresh, "the second call attaches");
    assert_eq!(second.exec_id, first.exec_id);
    let done =
        f.rt.run_until_blocked_as_of(first.exec_id, f.now())
            .await
            .unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");

    assert_eq!(f.spy.started(), vec![started("em_waiter")]);
    assert_eq!(f.spy.terminals().len(), 1);
}

/// A retry successor waits for its backoff. It records its start at its
/// first drive after the backoff, and only then.
#[tokio::test]
async fn a_retry_successor_records_its_start_after_its_backoff() {
    let mut f = Fixture::new();
    let first = f.rt.start_workflow("em_retried", json!(1)).unwrap();
    let failed = f.rt.run_until_blocked_as_of(first, f.now()).await.unwrap();
    assert!(matches!(failed, RunState::Failed(_)), "{failed:?}");
    let second = f.rt.successor(first).unwrap().expect("a retry");
    f.advance(5_000);
    let waiting = f.rt.run_until_blocked_as_of(second, f.now()).await.unwrap();
    assert!(matches!(waiting, RunState::WaitingTimer), "{waiting:?}");
    assert_eq!(
        f.spy.started(),
        vec![started("em_retried")],
        "the successor records no start before its backoff"
    );

    f.advance(5_000);
    let done = f.rt.run_until_blocked_as_of(second, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Failed(_)), "{done:?}");
    assert_eq!(
        f.spy.started(),
        vec![started("em_retried"), started("em_retried")]
    );
}

/// A cancel ends a retry successor inside its backoff. The seal ends a run
/// that no cycle drove, so the seal records its start too. Each run records
/// one start and one terminal.
#[tokio::test]
async fn a_retry_successor_cancelled_in_its_backoff_records_its_start_once() {
    let mut f = Fixture::new();
    let first = f.rt.start_workflow("em_retried", json!(1)).unwrap();
    let failed = f.rt.run_until_blocked_as_of(first, f.now()).await.unwrap();
    assert!(matches!(failed, RunState::Failed(_)), "{failed:?}");
    let second = f.rt.successor(first).unwrap().expect("a retry");
    f.rt.cancel(second, "stop").unwrap();
    let done = f.rt.run_until_blocked_as_of(second, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Cancelled(_)), "{done:?}");

    assert_eq!(
        f.spy.started(),
        vec![started("em_retried"), started("em_retried")]
    );
    assert_eq!(f.spy.terminals().len(), 2);
    assert_eq!(f.start_pending(second), 0, "the seal takes the marker");
}

/// A run first driven after its deadline ends `TIMED_OUT` with no cycle.
/// It still records one start and one terminal.
#[tokio::test]
async fn a_run_first_driven_after_its_deadline_records_its_start_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_bounded", json!(1)).unwrap();
    f.advance(2_000);
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::TimedOut(_)), "{done:?}");

    assert_eq!(f.spy.started(), vec![started("em_bounded")]);
    assert_eq!(f.spy.terminals().len(), 1);
    assert_eq!(f.start_pending(exec), 0, "the seal takes the marker");
}

/// A late signal seals an overdue run that no cycle drove. The seal records
/// the start, the run timeout counter and the `timed_out` terminal once. It
/// records no duration, because the Postgres scan records none. A later
/// drive reads the stored outcome and records nothing.
#[tokio::test]
async fn an_overdue_run_sealed_by_a_signal_records_its_terminal_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_bounded", json!(1)).unwrap();
    f.advance(2_000);
    assert!(f.rt.send_signal(exec, "go", json!(null)).is_err());

    let expected = [
        started("em_bounded"),
        Call::Timeout("em_bounded".into(), "default".into()),
        Call::Terminal(
            "em_bounded".into(),
            "default".into(),
            WorkflowStatus::TimedOut,
        ),
    ];
    assert_eq!(f.spy.calls(), expected, "the seal records each call once");
    assert_eq!(f.start_pending(exec), 0, "the seal takes the marker");

    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::TimedOut(_)), "{done:?}");
    assert_eq!(f.spy.calls(), expected, "the drive records nothing again");
    assert_replays(f.rt.load_history(exec).unwrap(), &em_bounded_info()).await;
}

/// A cancel seals an overdue run that a cycle drove. The seal records the
/// timeout counter and the `timed_out` terminal once. The start stays the
/// one that the first cycle recorded.
#[tokio::test]
async fn an_overdue_run_sealed_by_a_cancel_records_its_terminal_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_bounded", json!(1)).unwrap();
    let parked = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.advance(2_000);
    assert!(f.rt.cancel(exec, "late").is_err());

    let expected = [
        started("em_bounded"),
        Call::Timeout("em_bounded".into(), "default".into()),
        Call::Terminal(
            "em_bounded".into(),
            "default".into(),
            WorkflowStatus::TimedOut,
        ),
    ];
    assert_eq!(f.spy.calls(), expected, "the seal records each call once");
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::TimedOut(_)), "{done:?}");
    assert_eq!(f.spy.calls(), expected, "the drive records nothing again");
}

/// A debounce holds a start. The run records its start once, when the
/// window ends and the drive starts it.
#[tokio::test]
async fn a_debounced_start_records_its_start_once_on_release() {
    let mut f = Fixture::new();
    let admission =
        f.rt.admit_start("em_debounced", json!({ "k": "a" }), StartOptions::new())
            .unwrap();
    assert!(
        matches!(admission, Admission::Debounced(_)),
        "{admission:?}"
    );
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(f.spy.started(), Vec::new(), "the window holds the start");

    f.advance(2_000);
    f.rt.run_until_idle().await.unwrap();
    assert_eq!(f.spy.started(), vec![started("em_debounced")]);
    assert_eq!(f.spy.terminals().len(), 1);
}

/// A child records its own start, apart from its parent.
#[tokio::test]
async fn a_child_records_its_own_start() {
    let mut f = Fixture::new();
    let parent = f.rt.start_workflow("em_parent", json!(1)).unwrap();
    f.rt.run_until_idle().await.unwrap();
    assert!(matches!(
        f.rt.run_until_blocked_as_of(parent, f.now()).await.unwrap(),
        RunState::Completed(_)
    ));

    let mut names: Vec<Call> = f.spy.started();
    names.sort_by_key(|call| format!("{call:?}"));
    assert_eq!(names, vec![started("em_parent"), started("em_tick")]);
}

/// A rerun starts a new run, which records its own start once.
#[tokio::test]
async fn a_rerun_records_its_start_once() {
    let mut f = Fixture::new();
    let source = f.rt.start_workflow("em_flow", json!(1)).unwrap();
    finish_flow(&mut f, source).await;

    let rerun =
        f.rt.rerun(source, SqliteRerunRequest::default())
            .unwrap()
            .exec_id;
    finish_flow(&mut f, rerun).await;

    assert_eq!(
        f.spy.started(),
        vec![started("em_flow"), started("em_flow")]
    );
}

/// A triggered DAG run records one start, with the name of the DAG.
#[tokio::test]
async fn a_triggered_dag_records_its_start_once() {
    let mut f = Fixture::new();
    let exec = f.rt.trigger_dag("em_dag", None).unwrap();
    f.rt.run_until_idle().await.unwrap();
    assert!(matches!(
        f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap(),
        RunState::Completed(_)
    ));

    assert_eq!(f.spy.started(), vec![started("em_dag")]);
}

/// A reopened runtime does not count a run that the closed one counted.
#[tokio::test]
async fn a_reopened_runtime_does_not_count_a_counted_run_again() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_waiter", json!(1)).unwrap();
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(f.spy.started(), vec![started("em_waiter")]);

    f.reopen();
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    release(&mut f, exec).await;

    assert_eq!(f.spy.started(), Vec::new(), "the run counted before");
    assert_eq!(f.spy.terminals().len(), 1);
}

/// A reopened runtime counts a run that the closed one never drove.
#[tokio::test]
async fn a_reopened_runtime_counts_a_run_that_never_ran() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_waiter", json!(1)).unwrap();

    f.reopen();
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    release(&mut f, exec).await;

    assert_eq!(f.spy.started(), vec![started("em_waiter")]);
    assert_eq!(f.spy.terminals().len(), 1);
}

/// A redrive of a run that failed at a history cap on its first drive records
/// no second start.
///
/// The twin of the Postgres test in `fork_start_metric_tests.rs`. The cap
/// fails the run before it schedules any work, and the cap writes one dead
/// letter. The redrive reopens the run, and its next drive completes it.
#[tokio::test]
async fn a_redrive_of_a_dead_lettered_first_drive_records_no_second_start() {
    let mut f = Fixture::new();
    f.rt.set_history_event_hard_cap(Some(1));
    let exec = f.rt.start_workflow("em_tick", json!(1)).unwrap();
    let failed = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(failed, RunState::Failed(_)), "{failed:?}");
    assert_eq!(f.spy.started(), vec![started("em_tick")]);
    f.rt.set_history_event_hard_cap(None);

    let rows = f.rt.list_dead_letters(10, None).unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    let outcome = f.rt.redrive_dead_letter(rows[0].id, Some("fixed")).unwrap();
    assert!(
        matches!(outcome, RedriveOutcome::Redriven(_)),
        "{outcome:?}"
    );
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");

    assert_eq!(
        f.spy.started(),
        vec![started("em_tick")],
        "the redriven run records no second start"
    );
}

/// A canary probe records no catalogue call. Its first drive still takes
/// the start marker.
#[tokio::test]
async fn a_canary_run_records_no_start() {
    assert!(CANARY.starts_with(CANARY_WORKFLOW_NAME_PREFIX));
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow(CANARY, json!(1)).unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");

    assert_eq!(f.spy.started(), Vec::new());
    assert_eq!(f.spy.durations(), Vec::new());
    assert_eq!(f.spy.terminals(), Vec::new());
    assert_eq!(f.start_pending(exec), 0, "the first drive takes the marker");
}

/// Mirrors `canary_probe_completion_emits_only_canary_metrics`. A probe
/// that completes records its success and its round trip, on its probe
/// queue and shard `0`. It records no business counter.
#[tokio::test]
async fn canary_probe_completion_emits_only_canary_metrics() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow(PROBE_EMAIL, json!(1)).unwrap();
    let blocked = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingTimer), "{blocked:?}");
    f.advance(2_000);
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");

    assert_eq!(
        f.spy.canary(),
        vec![
            Call::CanarySuccess("email".into(), 0),
            Call::CanaryRoundtrip("email".into(), 0, 2.0),
        ]
    );
    assert_eq!(f.spy.started(), Vec::new());
    assert_eq!(f.spy.durations(), Vec::new());
    assert_eq!(f.spy.terminals(), Vec::new());
    assert_replays(f.rt.load_history(exec).unwrap(), &em_probe_email_info()).await;
}

/// Mirrors `canary_execution_timeout_emits_failure_not_terminal`. A probe
/// past its deadline records one failure. It records no timeout counter
/// and no terminal counter.
#[tokio::test]
async fn canary_execution_timeout_emits_failure_not_terminal() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow(PROBE_SLOW, json!(1)).unwrap();
    let parked = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.advance(2_000);
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::TimedOut(_)), "{done:?}");

    assert_eq!(f.spy.canary(), vec![Call::CanaryFailure("slow".into(), 0)]);
    assert_eq!(f.spy.timeouts(), Vec::new());
    assert_eq!(f.spy.terminals(), Vec::new());
    assert_eq!(f.spy.durations(), Vec::new());
    assert_replays(f.rt.load_history(exec).unwrap(), &em_probe_slow_info()).await;
}

/// A late signal seals an overdue probe outside its cycle. The seal
/// records the one failure, as the Postgres scan does.
#[tokio::test]
async fn an_overdue_probe_sealed_by_a_signal_records_one_failure() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow(PROBE_SLOW, json!(1)).unwrap();
    f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    f.advance(2_000);
    f.rt.seal_if_overdue(exec).unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::TimedOut(_)), "{done:?}");

    assert_eq!(f.spy.canary(), vec![Call::CanaryFailure("slow".into(), 0)]);
    assert_eq!(f.spy.timeouts(), Vec::new());
    assert_replays(f.rt.load_history(exec).unwrap(), &em_probe_slow_info()).await;
}

/// A probe that fails records one failure, as the Postgres outcome does.
#[tokio::test]
async fn a_failed_probe_records_one_failure() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow(PROBE_BROKEN, json!(1)).unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Failed(_)), "{done:?}");

    assert_eq!(
        f.spy.canary(),
        vec![Call::CanaryFailure("broken".into(), 0)]
    );
    assert_eq!(f.spy.terminals(), Vec::new());
    assert_eq!(f.spy.durations(), Vec::new());
    assert_replays(f.rt.load_history(exec).unwrap(), &em_probe_broken_info()).await;
}

/// A cancelled or terminated probe records no canary metric, as on
/// Postgres.
#[tokio::test]
async fn a_cancelled_or_terminated_probe_records_no_canary_metric() {
    let mut f = Fixture::new();
    let cancelled = f.rt.start_workflow(PROBE_PARKED, json!(1)).unwrap();
    let terminated = f.rt.start_workflow(PROBE_PARKED, json!(2)).unwrap();
    for exec in [cancelled, terminated] {
        f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    }
    f.rt.cancel(cancelled, "stop").unwrap();
    f.rt.terminate(terminated, "stop").unwrap();
    for exec in [cancelled, terminated] {
        f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    }

    assert_eq!(f.spy.canary(), Vec::new());
    assert_eq!(f.spy.terminals(), Vec::new());
    assert_replays(
        f.rt.load_history(cancelled).unwrap(),
        &em_probe_parked_info(),
    )
    .await;
}

/// Mirrors `normal_workflow_still_records_terminal`. An ordinary run
/// records its terminal once and no canary metric.
#[tokio::test]
async fn normal_workflow_still_records_terminal() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_tick", json!(1)).unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");

    assert_eq!(
        f.spy.terminals(),
        vec![Call::Terminal(
            "em_tick".into(),
            "default".into(),
            WorkflowStatus::Completed
        )]
    );
    assert_eq!(f.spy.canary(), Vec::new());
    assert_replays(f.rt.load_history(exec).unwrap(), &em_tick_info()).await;
}

/// An activity that loses a race records one failed attempt, as the Postgres
/// `emit_race_loser_metrics` does. The attempt has the error type `Error`,
/// and `harvest.activity.failed` counts it as non-retryable. The loser body
/// never runs. The winner records its own completed attempt.
#[tokio::test]
async fn a_race_loser_activity_records_a_failed_attempt() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_hedged", json!(1)).unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(
        matches!(done, RunState::Completed(ref v) if *v == json!(2)),
        "em_ping wins: {done:?}"
    );

    assert_eq!(
        f.spy.activities(),
        vec![
            Call::Activity(
                "em_ping".into(),
                "default".into(),
                ActivityStatus::Completed
            ),
            Call::Activity("em_pong".into(), "default".into(), ActivityStatus::Failed),
        ]
    );
    assert_eq!(
        f.spy.attempts(),
        vec![
            Call::Attempt(
                "em_ping".into(),
                "default".into(),
                ActivityStatus::Completed
            ),
            Call::Attempt("em_pong".into(), "default".into(), ActivityStatus::Failed),
        ]
    );
    assert_eq!(
        f.spy.failed(),
        vec![Call::Failed("em_pong".into(), "Error".into(), true)]
    );
    assert_replays(f.rt.load_history(exec).unwrap(), &em_hedged_info()).await;
}

/// A child that loses a race to a deadline records its `cancelled`
/// terminal once, as the Postgres race-loser cancel does. A later pass
/// records nothing again.
#[tokio::test]
async fn a_race_loser_child_records_its_cancelled_terminal() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_parent_deadline", json!(1)).unwrap();
    let waiting = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(
        matches!(waiting, RunState::WaitingWorkflow(_)),
        "{waiting:?}"
    );
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    f.advance(61_000);
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(
        matches!(done, RunState::Completed(ref v) if *v == json!({ "child": null })),
        "the deadline wins: {done:?}"
    );
    f.rt.poll_once_as_of(f.now()).await.unwrap();

    assert_eq!(
        f.spy.terminals(),
        vec![
            Call::Terminal(
                "em_waiter".into(),
                "default".into(),
                WorkflowStatus::Cancelled
            ),
            Call::Terminal(
                "em_parent_deadline".into(),
                "default".into(),
                WorkflowStatus::Completed
            ),
        ]
    );
    assert_replays(f.rt.load_history(exec).unwrap(), &em_parent_deadline_info()).await;
}

/// A continue-as-new records `harvest.workflow.continue_as_new` once, as the
/// Postgres worker does. The successor that completes records none.
#[tokio::test]
async fn a_continue_as_new_records_its_counter_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_looper", json!(0)).unwrap();
    f.rt.run_until_idle().await.unwrap();

    let counted: Vec<Call> = f.spy.select(|c| matches!(c, Call::ContinueAsNew(..)));
    assert_eq!(counted, vec![Call::ContinueAsNew("em_looper".into())]);
    assert_replays(f.rt.load_history(exec).unwrap(), &em_looper_info()).await;
}

/// A failed run that schedules a retry records `harvest.workflow.retries`
/// once, as the Postgres terminal persist does. The successor that fails
/// for the last time schedules no retry, so it records none.
#[tokio::test]
async fn a_scheduled_workflow_retry_records_its_counter_once() {
    let mut f = Fixture::new();
    let first = f.rt.start_workflow("em_retried", json!(1)).unwrap();
    let failed = f.rt.run_until_blocked_as_of(first, f.now()).await.unwrap();
    assert!(matches!(failed, RunState::Failed(_)), "{failed:?}");
    let retries = || f.spy.select(|c| matches!(c, Call::Retry(..)));
    assert_eq!(
        retries(),
        vec![Call::Retry("em_retried".into(), "default".into())]
    );

    let second = f.rt.successor(first).unwrap().expect("a retry");
    f.advance(10_000);
    let done = f.rt.run_until_blocked_as_of(second, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Failed(_)), "{done:?}");
    assert_eq!(
        retries(),
        vec![Call::Retry("em_retried".into(), "default".into())],
        "the last attempt schedules no retry"
    );
}

/// The calls of the close of a run that no decision ends.
///
/// The Postgres timeout scan, cancel route and terminate route record the
/// terminal counter and no duration. A decision ends no such run, so the
/// worker records no `harvest.workflow.duration` for it.
fn seal_calls(spy: &Spy) -> (Vec<Call>, Vec<Call>) {
    (spy.durations(), spy.terminals())
}

/// A run first driven after its deadline ends at the gate of its cycle. The
/// close records the timeout counter and the terminal, and no duration.
#[tokio::test]
async fn a_gate_deadline_seal_records_no_duration() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_bounded", json!(1)).unwrap();
    f.advance(2_000);
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::TimedOut(_)), "{done:?}");

    let (durations, terminals) = seal_calls(&f.spy);
    assert_eq!(
        durations,
        Vec::<Call>::new(),
        "the seal records no duration"
    );
    assert_eq!(
        terminals,
        [Call::Terminal(
            "em_bounded".into(),
            "default".into(),
            WorkflowStatus::TimedOut
        )]
    );
    assert_eq!(f.spy.timeouts().len(), 1);
}

/// A cancel ends a retry in its backoff at the gate of its cycle. The close
/// records the `cancelled` terminal and no duration. The first attempt
/// keeps the duration of its failed decision.
#[tokio::test]
async fn a_cancel_in_the_retry_backoff_records_no_duration() {
    let mut f = Fixture::new();
    let first = f.rt.start_workflow("em_retried", json!(1)).unwrap();
    let failed = f.rt.run_until_blocked_as_of(first, f.now()).await.unwrap();
    assert!(matches!(failed, RunState::Failed(_)), "{failed:?}");
    let second = f.rt.successor(first).unwrap().expect("a retry");
    f.rt.cancel(second, "stop").unwrap();
    let done = f.rt.run_until_blocked_as_of(second, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Cancelled(_)), "{done:?}");

    let (durations, terminals) = seal_calls(&f.spy);
    assert_eq!(
        durations,
        [Call::Duration(
            "em_retried".into(),
            "default".into(),
            WorkflowStatus::Failed
        )],
        "only the failed decision records a duration"
    );
    assert_eq!(
        terminals,
        [
            Call::Terminal(
                "em_retried".into(),
                "default".into(),
                WorkflowStatus::Failed
            ),
            Call::Terminal(
                "em_retried".into(),
                "default".into(),
                WorkflowStatus::Cancelled
            ),
        ]
    );
}

/// A cancel of a waiting run seals it in its next cycle. The close records
/// the `cancelled` terminal once and no duration.
#[tokio::test]
async fn an_in_cycle_cancel_seal_records_no_duration() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_waiter", json!(1)).unwrap();
    let parked = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.rt.cancel(exec, "stop").unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Cancelled(_)), "{done:?}");

    let (durations, terminals) = seal_calls(&f.spy);
    assert_eq!(
        durations,
        Vec::<Call>::new(),
        "the seal records no duration"
    );
    assert_eq!(
        terminals,
        [Call::Terminal(
            "em_waiter".into(),
            "default".into(),
            WorkflowStatus::Cancelled
        )]
    );
}

/// A terminate records the `terminated` terminal once, as the Postgres
/// terminate route does. A later drive records nothing again.
#[tokio::test]
async fn a_terminate_records_its_terminal_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_waiter", json!(1)).unwrap();
    let parked = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.rt.terminate(exec, "stop").unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Terminated(_)), "{done:?}");

    let (durations, terminals) = seal_calls(&f.spy);
    assert_eq!(
        durations,
        Vec::<Call>::new(),
        "the seal records no duration"
    );
    assert_eq!(
        terminals,
        [Call::Terminal(
            "em_waiter".into(),
            "default".into(),
            WorkflowStatus::Terminated
        )]
    );
}

/// A terminate of a run that no cycle drove records its start once, then
/// its terminal once. A later drive records neither again.
#[tokio::test]
async fn a_terminate_before_the_first_drive_records_its_start_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_waiter", json!(1)).unwrap();
    f.rt.terminate(exec, "stop").unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Terminated(_)), "{done:?}");

    assert_eq!(f.spy.started(), [started("em_waiter")]);
    let (durations, terminals) = seal_calls(&f.spy);
    assert_eq!(
        durations,
        Vec::<Call>::new(),
        "the seal records no duration"
    );
    assert_eq!(
        terminals,
        [Call::Terminal(
            "em_waiter".into(),
            "default".into(),
            WorkflowStatus::Terminated
        )]
    );
}

/// A cancel of a paused run seals it at once. The close records the
/// `cancelled` terminal once, as the Postgres cancel route does.
#[tokio::test]
async fn a_cancel_of_a_paused_run_records_its_terminal_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("em_waiter", json!(1)).unwrap();
    let parked = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    f.rt.cancel(exec, "stop").unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Cancelled(_)), "{done:?}");

    let (durations, terminals) = seal_calls(&f.spy);
    assert_eq!(
        durations,
        Vec::<Call>::new(),
        "the seal records no duration"
    );
    assert_eq!(
        terminals,
        [Call::Terminal(
            "em_waiter".into(),
            "default".into(),
            WorkflowStatus::Cancelled
        )]
    );
}
