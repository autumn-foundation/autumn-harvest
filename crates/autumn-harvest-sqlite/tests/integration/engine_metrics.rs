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

use autumn_harvest::WorkflowInfo;
use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{ActivityStatus, MetricsRecorder, WorkflowStatus};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use jiff::Timestamp;
use serde_json::json;

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;

#[activity]
async fn em_ping(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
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

/// One recorded call, in a form that a test compares.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    Started(String, String),
    Duration(String, String, WorkflowStatus),
    Terminal(String, String, WorkflowStatus),
    Activity(String, String, ActivityStatus),
    Timer(f64),
    ScheduleRun(String, String),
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

    fn timers(&self) -> Vec<Call> {
        self.select(|c| matches!(c, Call::Timer(..)))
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

    fn record_timer_started(&self, duration_secs: f64) {
        self.push(Call::Timer(duration_secs));
    }

    fn record_schedule_run(&self, kind: &str, name: &str) {
        self.push(Call::ScheduleRun(kind.to_owned(), name.to_owned()));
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
        let mut rt = SqliteRuntime::open(dir.path().join("m.db")).unwrap();
        for info in [
            em_flow_info(),
            em_waiter_info(),
            em_looper_info(),
            em_failing_info(),
            em_tick_info(),
        ] {
            rt.register_workflow(&info);
        }
        rt.register_activity(&em_ping_info());
        rt.register_activity(&em_broken_info());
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
/// with the `default` queue that each run of this backend has.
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
