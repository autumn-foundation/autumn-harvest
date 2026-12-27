//! The metrics of a remote decision and of a remote start.
//!
//! A run of a queue that the driver does not serve gets its cycles from a
//! serving process. The driver settles each verdict, so it records what an
//! inline cycle records. Each delivered signal records
//! `harvest.signal.received`. Each committed update result records the
//! update result counters and duration. A remote start that finds no rate
//! token records `harvest.rate_limit.throttled{activity}`, as an inline
//! claim does. So does a market publish that defers a task for a missing
//! bucket. The labels are those of the inline drive.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` or `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::sync::{Arc, Mutex};

use autumn_harvest::UpdateId;
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest_sqlite::{RemoteAdmit, RemoteDecision, RunState, SqliteRuntime, StartOptions};
use serde_json::{Value, json};

/// The queue that only the decider serves.
const FAR: &str = "far";

/// The update that a test admits before the first drive.
const PRE_ADMITTED: &str = "06840000-0000-7001-8000-0000000000f2";

/// Waits for `go`.
#[workflow]
async fn rm_waiter(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Runs the update that a test admitted before the first drive, then waits
/// for `done`. So the update result leaves on a suspending cycle.
#[workflow]
async fn rm_pre_admitted(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    ctx.register_update_handler_no_validator("set_val", |input: Value| async move {
        Ok(json!({ "applied": input }))
    });
    let _ = ctx
        .execute_admitted_update(PRE_ADMITTED.parse().unwrap(), "set_val", json!({ "v": 7 }))
        .await;
    ctx.wait_for_signal("done")
        .await
        .map_err(|e| e.to_string())?;
    Ok(1)
}

/// A rate-limited activity of the `far` queue. Its bucket holds one token
/// and refills one token in 4 s. The bucket key is not the activity name,
/// so a test can tell the two apart.
#[activity(
    queue = "far",
    rate_limit_rps = 0.25,
    rate_limit_burst = 1.0,
    rate_limit_key = "rm_paced_bucket"
)]
async fn rm_paced(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`rm_paced`] once, on the `default` queue.
#[workflow]
async fn rm_paced_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&rm_paced_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// One recorded call, in a form that a test compares.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    Signal(String, String),
    Completed(String, String, String),
    UpdateDuration(String, String, String, String),
    RateThrottled(String),
}

/// Records each call of this slice.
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
    fn record_signal_received(&self, workflow_name: &str, queue: &str) {
        self.push(Call::Signal(workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_update_completed(&self, workflow_name: &str, update_name: &str, queue: &str) {
        self.push(Call::Completed(
            workflow_name.to_owned(),
            update_name.to_owned(),
            queue.to_owned(),
        ));
    }

    fn record_update_duration(
        &self,
        workflow_name: &str,
        update_name: &str,
        queue: &str,
        outcome: &str,
        duration_secs: f64,
    ) {
        assert!(duration_secs >= 0.0, "a negative update duration");
        self.push(Call::UpdateDuration(
            workflow_name.to_owned(),
            update_name.to_owned(),
            queue.to_owned(),
            outcome.to_owned(),
        ));
    }

    fn record_rate_limit_throttled(&self, activity: &str) {
        self.push(Call::RateThrottled(activity.to_owned()));
    }
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&rm_waiter_info());
    rt.register_workflow(&rm_pre_admitted_info());
    rt.register_workflow(&rm_paced_flow_info());
}

/// The driver of the file at `path`. It serves `default`, with the decision
/// market, and records on `spy`.
fn driver_at(path: &Path, spy: &Arc<Spy>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    register(&mut rt);
    rt.register_activity(&rm_paced_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt.set_metrics(spy.clone());
    rt
}

/// A serving process with no file of its own.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.set_worker_id("decider");
    rt
}

/// The driver of the file at `path`, as [`driver_at`] makes it, but of a
/// build that does not register [`rm_paced`].
fn driver_without_paced(path: &Path, spy: &Arc<Spy>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt.set_metrics(spy.clone());
    rt
}

/// A serving process with no file of its own, which registers
/// [`rm_paced`].
fn decider_with_paced() -> SqliteRuntime {
    let mut rt = decider();
    rt.register_activity(&rm_paced_info());
    rt
}

/// Drive `exec` until it waits for a decision, and take that decision.
async fn published(rt: &mut SqliteRuntime, exec: ExecutionId) -> RemoteDecision {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "a run of an unserved queue waits for its decision: {state:?}"
    );
    let mut decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    decisions.remove(0)
}

/// Decide the next decision of `exec` on `far` and settle it.
async fn decide_once(rt: &mut SqliteRuntime, far: &mut SqliteRuntime, exec: ExecutionId) {
    let decision = published(rt, exec).await;
    let verdict = far.decide_remote(&decision).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
}

/// A signal that a remote verdict delivers records `harvest.signal.received`
/// once, with the `workflow` and `queue` labels of the run. Inline twin:
/// `handler_metrics::each_delivered_signal_records_signal_received_once`.
#[tokio::test]
async fn a_remote_verdict_records_each_signal_that_it_delivers() {
    let dir = tempfile::tempdir().unwrap();
    let spy = Arc::new(Spy::default());
    let mut rt = driver_at(&dir.path().join("s.db"), &spy);
    let mut far = decider();
    let exec = rt
        .start_workflow_with_options("rm_waiter", json!(1), StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id;
    decide_once(&mut rt, &mut far, exec).await;
    assert_eq!(spy.calls(), Vec::<Call>::new(), "no signal yet");

    rt.send_signal(exec, "go", json!(null)).unwrap();
    decide_once(&mut rt, &mut far, exec).await;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(
        spy.calls(),
        vec![Call::Signal("rm_waiter".into(), FAR.into())]
    );
}

/// An update result that a remote verdict commits records the completed
/// counter and the duration, with the labels of the inline drive. Inline
/// twin: `handler_metrics::update_completed_metric_fires_on_the_suspend_path`.
/// Postgres twin: `metrics_integration::update_completed_metric_fires_on_the_suspend_path`.
#[tokio::test]
async fn a_remote_verdict_records_its_update_results() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("u.db");
    let spy = Arc::new(Spy::default());
    let mut rt = driver_at(&path, &spy);
    let mut far = decider();
    let exec = rt
        .start_workflow_with_options("rm_pre_admitted", json!(1), StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id;
    let update_id: UpdateId = PRE_ADMITTED.parse().unwrap();
    let admitted = WorkflowEvent::UpdateAdmitted {
        update_id,
        name: "set_val".to_owned(),
        input: json!({ "v": 7 }),
        timestamp: jiff::Timestamp::now(),
    };
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute(
        "INSERT INTO harvest_events (exec_id, seq, event_json) \
         SELECT ?1, COALESCE(MAX(seq), -1) + 1, ?2 FROM harvest_events WHERE exec_id = ?1",
        rusqlite::params![exec.to_string(), serde_json::to_string(&admitted).unwrap()],
    )
    .unwrap();
    spy.clear();

    decide_once(&mut rt, &mut far, exec).await;
    assert_eq!(
        spy.calls(),
        vec![
            Call::Completed("rm_pre_admitted".into(), "set_val".into(), FAR.into()),
            Call::UpdateDuration(
                "rm_pre_admitted".into(),
                "set_val".into(),
                FAR.into(),
                "completed".into()
            ),
        ]
    );
}

/// A remote start that finds no rate token records
/// `harvest.rate_limit.throttled` with the activity name, as an inline
/// claim does. Inline twin:
/// `control_metrics::a_task_with_no_rate_token_records_a_throttle`.
#[tokio::test]
async fn a_remote_start_with_no_rate_token_records_a_throttle() {
    let dir = tempfile::tempdir().unwrap();
    let spy = Arc::new(Spy::default());
    let mut rt = driver_at(&dir.path().join("r.db"), &spy);
    let first = rt.start_workflow("rm_paced_flow", json!(1)).unwrap();
    let second = rt.start_workflow("rm_paced_flow", json!(2)).unwrap();
    for exec in [first, second] {
        rt.run_until_blocked(exec).await.unwrap();
    }
    let tasks = rt.publish_remote_tasks(8).unwrap();
    assert_eq!(tasks.len(), 2, "{tasks:?}");
    assert!(matches!(
        rt.admit_remote_start(&tasks[0].key(), "").unwrap(),
        RemoteAdmit::Admitted(_)
    ));
    assert_eq!(
        spy.calls(),
        Vec::<Call>::new(),
        "the first start takes the token"
    );

    assert_eq!(
        rt.admit_remote_start(&tasks[1].key(), "").unwrap(),
        RemoteAdmit::Withdrawn
    );
    assert_eq!(spy.calls(), vec![Call::RateThrottled("rm_paced".into())]);
}

/// A market publish that defers a task records
/// `harvest.rate_limit.throttled` once, with the activity name. The driver
/// does not register the activity, so it knows no declared rate. The bucket
/// of the frozen key is missing, so the task waits for a later check of the
/// bucket. Inline twin:
/// `control_metrics::a_task_with_no_rate_token_records_a_throttle`.
#[tokio::test]
async fn a_market_publish_that_defers_a_task_records_a_throttle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("p.db");
    let spy = Arc::new(Spy::default());
    let mut rt = driver_without_paced(&path, &spy);
    let mut far = decider_with_paced();
    let exec = rt
        .start_workflow_with_options("rm_paced_flow", json!(1), StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id;
    decide_once(&mut rt, &mut far, exec).await;
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute("DELETE FROM harvest_rate_limit_buckets", [])
        .unwrap();
    spy.clear();

    let tasks = rt.publish_remote_tasks(8).unwrap();
    assert_eq!(tasks.len(), 0, "the task waits: {tasks:?}");
    assert_eq!(spy.calls(), vec![Call::RateThrottled("rm_paced".into())]);

    let tasks = rt.publish_remote_tasks(8).unwrap();
    assert_eq!(tasks.len(), 0, "{tasks:?}");
    assert_eq!(
        spy.calls(),
        vec![Call::RateThrottled("rm_paced".into())],
        "a deferred task is not due again before its next check"
    );
}
