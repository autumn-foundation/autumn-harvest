//! A remote local activity runs its body only after the driver admits it.
//!
//! An inline cycle checks the history caps of its batch and commits the
//! `LocalActivityScheduled` event before the body runs. Each attempt then
//! commits before the next attempt runs. So a batch or an attempt at a cap
//! fails the run before the next body runs.
//!
//! The market keeps both rules. Each test runs one workflow inline and on
//! the market, with the same caps. Both runs end in the same state, with
//! the same terminal event, error, dead letter and terminal metric. The
//! market run runs no body that the inline run does not run. Each history
//! replays on the core.
//!
//! An update can use the room of the caps while the decider runs an
//! admitted body. The next attempt then runs no body, as the next inline
//! attempt runs none.
//!
//! The Postgres twins are in
//! `crates/autumn-harvest/tests/integration/metrics_integration.rs`:
//! `child_hard_cap_dlq_notifies_parent_and_stops_inline_growth` for a
//! local schedule at the cap, and
//! `local_activity_retries_stop_when_hard_cap_is_reached` for an attempt
//! at the cap.
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{MetricsRecorder, WorkflowStatus};
use autumn_harvest_sqlite::{
    ExecutionOutcome, RemoteDecision, RemoteVerdict, RunState, SqliteRuntime, StartOptions,
};
use jiff::Timestamp;
use serde_json::{Value, json};
use tokio::sync::oneshot;

use super::dispatch_support::assert_replays;

/// The queue of each run. Only the decider of a market run serves it.
const FAR: &str = "far";

/// The count of the local bodies that ran, by the key of each run.
static BODIES: Mutex<Option<HashMap<String, u32>>> = Mutex::new(None);

/// Count one body of `key`, and return the new count.
fn count_body(key: &str) -> u32 {
    let mut guard = BODIES.lock().unwrap();
    let count = guard
        .get_or_insert_with(HashMap::new)
        .entry(key.to_owned())
        .or_default();
    *count += 1;
    let now = *count;
    drop(guard);
    now
}

/// The count of the local bodies of `key` that ran.
fn bodies(key: &str) -> u32 {
    let guard = BODIES.lock().unwrap();
    guard
        .as_ref()
        .and_then(|counts| counts.get(key).copied())
        .unwrap_or(0)
}

/// A local activity that counts each body.
#[activity(local = true)]
async fn caps_local(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    count_body(&key);
    Ok(format!("ran:{key}"))
}

/// A local activity that fails its first attempt and passes the next one.
/// The retry has no backoff, so the next attempt runs at once.
#[activity(local = true, retry = RetryPolicy::fixed(3, Duration::ZERO))]
async fn caps_flaky_local(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    if count_body(&key) == 1 {
        return Err("not yet".to_owned());
    }
    Ok(format!("ran:{key}"))
}

/// The gate of the first attempt of [`caps_gated_local`], once a test sets
/// it. The attempt reports its start, then waits for the release.
static GATE: Mutex<Option<Gate>> = Mutex::new(None);

/// The two ends of [`GATE`] that the attempt holds.
struct Gate {
    /// The attempt sends on it when its body starts.
    started: oneshot::Sender<()>,
    /// The attempt waits on it before it ends.
    release: oneshot::Receiver<()>,
}

/// As [`caps_flaky_local`]. The first attempt waits at [`GATE`] when a
/// test sets it.
#[activity(local = true, retry = RetryPolicy::fixed(3, Duration::ZERO))]
async fn caps_gated_local(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    if count_body(&key) == 1 {
        let gate = GATE.lock().unwrap().take();
        if let Some(Gate { started, release }) = gate {
            started.send(()).unwrap();
            release.await.unwrap();
        }
        return Err("not yet".to_owned());
    }
    Ok(format!("ran:{key}"))
}

/// Runs [`caps_local`] for `key`.
#[workflow]
async fn caps_once_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.execute_local_activity(&caps_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// Waits for the signal `go`, then runs [`caps_local`] for `key`.
#[workflow]
async fn caps_signal_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.execute_local_activity(&caps_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`caps_flaky_local`] for `key`.
#[workflow]
async fn caps_flaky_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.execute_local_activity(&caps_flaky_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// Takes the update `bump`, waits for the signal `go`, then runs
/// [`caps_gated_local`] for `key`.
#[workflow]
async fn caps_update_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.register_update_handler_no_validator("bump", |input: Value| async move {
        Ok(json!({ "bumped": input }))
    });
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.execute_local_activity(&caps_gated_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// A recorder of the metrics that a run end writes, without durations.
#[derive(Default)]
struct Terminals(Mutex<Vec<String>>);

impl Terminals {
    /// Record one call.
    fn push(&self, call: String) {
        self.0.lock().unwrap().push(call);
    }
}

impl MetricsRecorder for Terminals {
    fn record_workflow_terminal(&self, workflow_name: &str, _queue: &str, outcome: WorkflowStatus) {
        self.push(format!("terminal {workflow_name} {}", outcome.as_str()));
    }

    fn record_workflow_completed(
        &self,
        workflow_name: &str,
        _queue: &str,
        _duration_secs: f64,
        status: WorkflowStatus,
    ) {
        self.push(format!("completed {workflow_name} {}", status.as_str()));
    }

    fn record_workflow_history_oversized(&self, workflow_name: &str, count: u64) {
        self.push(format!("oversized {workflow_name} {count}"));
    }
}

/// Register the workflow types of this suite on `rt`.
fn register_workflows(rt: &mut SqliteRuntime) {
    rt.register_workflow(&caps_once_flow_info());
    rt.register_workflow(&caps_signal_flow_info());
    rt.register_workflow(&caps_flaky_flow_info());
    rt.register_workflow(&caps_update_flow_info());
}

/// Register the local activities of this suite on `rt`.
fn register_activities(rt: &mut SqliteRuntime) {
    rt.register_activity(&caps_local_info());
    rt.register_activity(&caps_flaky_local_info());
    rt.register_activity(&caps_gated_local_info());
}

/// What one run of a test shows once it ends.
#[derive(Debug, PartialEq)]
struct Ended {
    /// The end state of the run.
    state: String,
    /// The last stored event, as JSON.
    last_event: Value,
    /// The stored outcome.
    outcome: String,
    /// The count of the dead letters of the file.
    dead_letters: i64,
    /// The terminal metrics of the run.
    terminals: Vec<String>,
    /// The count of the bodies that ran.
    bodies: u32,
}

/// The caps of one test, set once the run starts. Each cap is relative to
/// the stored event count at the start.
#[derive(Clone, Copy)]
enum Caps {
    /// The event cap is this many events above the stored count.
    Events(usize),
    /// The byte cap is this many bytes.
    Bytes(u64),
}

/// One test run: the workflow, its key and the payload of an optional
/// signal `go`.
///
/// With `update`, the run takes the update `bump`. An inline run takes it
/// before the signal. A market run takes it while the decider runs the
/// first attempt of the admitted body. Both histories then hold the same
/// count of events at each attempt.
struct Case<'a> {
    workflow: WorkflowInfo,
    key: &'a str,
    signal: Option<Value>,
    caps: Caps,
    update: bool,
}

/// The wall clock with each millisecond value ending in 1. A stored
/// timestamp then always prints three fraction digits, so the byte count
/// of a history does not depend on the time of the run.
fn even_clock() -> Timestamp {
    let ms = Timestamp::now().as_millisecond();
    Timestamp::from_millisecond(ms - ms.rem_euclid(10) + 1).unwrap()
}

/// The drive of one run, inline or on the market.
struct Drive {
    rt: SqliteRuntime,
    far: Option<SqliteRuntime>,
    terminals: Arc<Terminals>,
}

impl Drive {
    /// A process that serves the queue of the run.
    fn inline() -> Self {
        let terminals = Arc::new(Terminals::default());
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        rt.set_clock(even_clock);
        register_workflows(&mut rt);
        register_activities(&mut rt);
        rt.set_metrics(terminals.clone());
        Self {
            rt,
            far: None,
            terminals,
        }
    }

    /// A driver that serves only `default`, and a decider of `far`. Only
    /// the decider registers the local activities.
    fn market() -> Self {
        let terminals = Arc::new(Terminals::default());
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        rt.set_clock(even_clock);
        register_workflows(&mut rt);
        rt.set_served_queues(Some(vec!["default".to_owned()]));
        rt.set_decision_market(true);
        rt.set_metrics(terminals.clone());
        let mut far = SqliteRuntime::open_in_memory().unwrap();
        far.set_clock(even_clock);
        register_workflows(&mut far);
        register_activities(&mut far);
        far.set_worker_id("decider");
        Self {
            rt,
            far: Some(far),
            terminals,
        }
    }

    /// Drive `exec` until it blocks or ends. A market run decides each
    /// published decision on the decider. With `update`, the driver takes
    /// the update `bump` while the decider runs an admitted body.
    async fn until_blocked(&mut self, exec: ExecutionId, update: bool) -> RunState {
        for _ in 0..16 {
            let state = self.rt.run_until_blocked(exec).await.unwrap();
            if self.far.is_none() {
                return state;
            }
            let decisions = self.rt.take_remote_decisions();
            if !matches!(state, RunState::WaitingDelivery) || decisions.is_empty() {
                return state;
            }
            for decision in decisions {
                let verdict = if update && decision.admitted_local.is_some() {
                    self.decide_with_update(exec, decision).await
                } else {
                    let far = self.far.as_mut().unwrap();
                    far.decide_remote(&decision).await
                };
                self.rt.apply_remote_decision(verdict).await.unwrap();
            }
        }
        panic!("the run did not block");
    }

    /// Decide `decision` on the decider. The driver takes the update `bump`
    /// while the first attempt of the admitted body waits at [`GATE`].
    async fn decide_with_update(
        &mut self,
        exec: ExecutionId,
        decision: RemoteDecision,
    ) -> RemoteVerdict {
        let (started_tx, started) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        *GATE.lock().unwrap() = Some(Gate {
            started: started_tx,
            release: release_rx,
        });
        let mut far = self.far.take().unwrap();
        let decide = tokio::spawn(async move {
            let verdict = far.decide_remote(&decision).await;
            (far, verdict)
        });
        started.await.unwrap();
        self.rt.update(exec, "bump", json!(1)).await.unwrap();
        release.send(()).unwrap();
        let (far, verdict) = decide.await.unwrap();
        self.far = Some(far);
        verdict
    }

    /// Run `case` to its end, and return what the run shows.
    async fn run(mut self, case: &Case<'_>) -> Ended {
        let exec = self
            .rt
            .start_workflow_with_options(case.workflow.name, json!(case.key), {
                StartOptions::new().queue(FAR)
            })
            .unwrap()
            .exec_id;
        let stored = self.rt.load_history(exec).unwrap().len();
        match case.caps {
            Caps::Events(above) => {
                let cap = u64::try_from(stored + above).unwrap();
                self.rt.set_history_event_hard_cap(Some(cap));
            }
            Caps::Bytes(cap) => self.rt.set_history_byte_hard_cap(Some(cap)),
        }
        let mut state = self.until_blocked(exec, false).await;
        if case.update && self.far.is_none() {
            self.rt.update(exec, "bump", json!(1)).await.unwrap();
        }
        if let Some(payload) = &case.signal {
            assert!(
                matches!(
                    state,
                    RunState::WaitingSignal(_) | RunState::WaitingDelivery
                ),
                "{state:?}"
            );
            self.rt.send_signal(exec, "go", payload.clone()).unwrap();
            state = self.until_blocked(exec, case.update).await;
        }
        let history = self.rt.load_history(exec).unwrap();
        assert_replays(case.workflow.name, case.workflow.handler, history.clone()).await;
        let outcome = match self.rt.outcome(exec).unwrap() {
            ExecutionOutcome::Failed(error) => format!("failed: {error}"),
            other => format!("{other:?}"),
        };
        let terminals = self.terminals.0.lock().unwrap().clone();
        Ended {
            state: format!("{state:?}"),
            last_event: serde_json::to_value(history.last().unwrap()).unwrap(),
            outcome,
            dead_letters: self.rt.dead_letter_count().unwrap(),
            terminals,
            bodies: bodies(case.key),
        }
    }
}

/// Run `case` inline and on the market under the keys `inline` and
/// `market`, and return both ends.
async fn both(case: &Case<'_>, inline: &str, market: &str) -> (Ended, Ended) {
    let with_key = |key| Case {
        workflow: case.workflow.clone(),
        key,
        signal: case.signal.clone(),
        caps: case.caps,
        update: case.update,
    };
    let (inline_case, market_case) = (with_key(inline), with_key(market));
    let inline = Box::pin(Drive::inline().run(&inline_case)).await;
    let market = Box::pin(Drive::market().run(&market_case)).await;
    (inline, market)
}

/// The JSON of the `WorkflowFailed` event of a cap failure of `reason`.
fn cap_failure(ended: &Ended, reason: &str) {
    assert_eq!(
        ended.last_event["type"],
        json!("WorkflowFailed"),
        "{ended:?}"
    );
    assert!(ended.outcome.contains(reason), "{ended:?}");
    assert_eq!(ended.dead_letters, 1, "{ended:?}");
}

// The schedule of the local activity reaches the event cap. The inline
// batch rolls back and fails the run before the body runs. The market run
// fails the same way, and the decider runs no body.
#[tokio::test]
async fn a_local_schedule_at_the_event_cap_runs_no_body() {
    let case = Case {
        workflow: caps_once_flow_info(),
        key: "",
        signal: None,
        caps: Caps::Events(1),
        update: false,
    };
    let (inline, market) = Box::pin(both(&case, "event-inline", "event-market")).await;
    cap_failure(&inline, "HistoryCapExceeded");
    assert_eq!(inline.bodies, 0, "{inline:?}");
    assert_eq!(market.bodies, 0, "the decider runs no body: {market:?}");
    assert_eq!(
        Ended {
            bodies: inline.bodies,
            ..market
        },
        inline
    );
}

// The planned signal of the cycle reaches the byte cap. The inline batch
// rolls back and fails the run before the body runs. The market run fails
// the same way, and the decider runs no body.
#[tokio::test]
async fn a_local_batch_at_the_byte_cap_runs_no_body() {
    let case = Case {
        workflow: caps_signal_flow_info(),
        key: "",
        signal: Some(json!("x".repeat(4_000))),
        caps: Caps::Bytes(3_000),
        update: false,
    };
    let (inline, market) = Box::pin(both(&case, "bytes-inline", "bytes-market")).await;
    cap_failure(&inline, "HistoryBytesCapExceeded");
    assert_eq!(inline.bodies, 0, "{inline:?}");
    assert_eq!(market.bodies, 0, "the decider runs no body: {market:?}");
    assert_eq!(
        Ended {
            bodies: inline.bodies,
            ..market
        },
        inline
    );
}

// The failure of the first attempt reaches the event cap. The inline run
// keeps that failure and ends at the cap, so the second attempt never
// runs. The decider stops at the same attempt.
#[tokio::test]
async fn an_attempt_at_the_event_cap_runs_no_next_attempt() {
    let case = Case {
        workflow: caps_flaky_flow_info(),
        key: "",
        signal: None,
        caps: Caps::Events(2),
        update: false,
    };
    let (inline, market) = Box::pin(both(&case, "attempt-inline", "attempt-market")).await;
    cap_failure(&inline, "HistoryCapExceeded");
    assert_eq!(inline.bodies, 1, "{inline:?}");
    assert_eq!(market.bodies, 1, "the decider stops at the cap: {market:?}");
    assert_eq!(
        Ended {
            bodies: inline.bodies,
            ..market
        },
        inline
    );
}

// With room under the caps, the market run completes as the inline run
// does, and each body runs once.
#[tokio::test]
async fn a_local_under_the_caps_runs_once_on_both_paths() {
    let case = Case {
        workflow: caps_flaky_flow_info(),
        key: "",
        signal: None,
        caps: Caps::Events(64),
        update: false,
    };
    let (inline, market) = Box::pin(both(&case, "room-inline", "room-market")).await;
    assert_eq!(
        inline.state,
        format!("{:?}", RunState::Completed(json!("ran:room-inline")))
    );
    assert_eq!(inline.bodies, 2);
    assert_eq!(market.bodies, 2);
    assert_eq!(
        market.state,
        format!("{:?}", RunState::Completed(json!("ran:room-market")))
    );
}

// An update uses the room of the caps while the decider runs the first
// attempt of an admitted body. The failure of that attempt then reaches the
// event cap. The inline run takes the same update before its batch, keeps
// that failure and ends at the cap, so its second attempt never runs. The
// decider runs no second attempt either, and no attempt that ran is lost.
#[tokio::test]
async fn an_update_that_uses_the_room_stops_the_next_attempt() {
    let case = Case {
        workflow: caps_update_flow_info(),
        key: "",
        signal: Some(json!("go")),
        caps: Caps::Events(5),
        update: true,
    };
    let (inline, market) = Box::pin(both(&case, "update-inline", "update-market")).await;
    cap_failure(&inline, "HistoryCapExceeded");
    assert_eq!(inline.bodies, 1, "{inline:?}");
    assert_eq!(
        market.bodies, 1,
        "the decider runs no attempt past the room: {market:?}"
    );
    assert_eq!(
        Ended {
            bodies: inline.bodies,
            ..market
        },
        inline
    );
}
