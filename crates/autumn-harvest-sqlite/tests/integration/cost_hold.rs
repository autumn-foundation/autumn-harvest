//! The cost hold on the SQLite runtime (autumn#1720).
//!
//! These tests mirror the Postgres test
//! `a_high_signal_holds_a_deferrable_activity_until_it_falls`. A switch
//! stands in for the cost signal:
//!
//! - While the signal is high, the runtime claims no task of a held type.
//!   The task stays `PENDING` and spends no attempt.
//! - An activity that the hold does not name runs as usual.
//! - When the signal falls, the next drive claims the held task. It runs at
//!   attempt 1, and its run completes.
//! - The runtime sets the `harvest_cost_hold` gauge at each change.
//! - A held task wakes a host at the recheck time, not at once.

#![allow(clippy::unused_async)]

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::cost_hold::CostHold;
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::MetricsRecorder;
use serde_json::json;

use super::dispatch_support::{
    T0, TestClock, assert_completed, assert_replays, assert_waiting, count, file_runtime,
    task_column, task_states,
};

/// The attempts of the held activity that ran, and the last attempt number.
static HELD_RUNS: AtomicU32 = AtomicU32::new(0);
static HELD_ATTEMPT: AtomicU32 = AtomicU32::new(0);

#[activity]
async fn rebuild_index(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    HELD_RUNS.fetch_add(1, Ordering::SeqCst);
    HELD_ATTEMPT.store(ctx.info().attempt, Ordering::SeqCst);
    Ok(n * 2)
}

#[activity]
async fn charge_card(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

/// A second held type, so the wake test shares no counter with the hold
/// test.
#[activity]
async fn train_model(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n * 2)
}

#[workflow]
async fn train_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&train_model_info(), n)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn rebuild_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&rebuild_index_info(), n)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn charge_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&charge_card_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Records each value of the `harvest_cost_hold` gauge.
#[derive(Debug, Default)]
struct HoldGauge(Mutex<Vec<bool>>);

impl HoldGauge {
    fn changes(&self) -> Vec<bool> {
        self.0.lock().unwrap().clone()
    }
}

impl MetricsRecorder for HoldGauge {
    fn record_cost_hold(&self, held: bool) {
        self.0.lock().unwrap().push(held);
    }
}

/// A switch for the signal, and a hold on `activity` that reads it.
fn switch_hold(activity: &str) -> (Arc<AtomicBool>, CostHold) {
    let high = Arc::new(AtomicBool::new(true));
    let read = Arc::clone(&high);
    let hold = CostHold::new(move || read.load(Ordering::SeqCst), [activity]);
    (high, hold)
}

/// A high signal holds the named type and lets the other type run. When the
/// signal falls, the held task runs at attempt 1.
#[tokio::test]
async fn a_high_signal_holds_a_deferrable_activity_until_it_falls() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    TestClock::install(&mut rt, T0);
    let gauge = Arc::new(HoldGauge::default());
    rt.set_metrics(gauge.clone());
    rt.register_workflow(&rebuild_wf_info());
    rt.register_workflow(&charge_wf_info());
    rt.register_activity(&rebuild_index_info());
    rt.register_activity(&charge_card_info());
    let (high, cost_hold) = switch_hold("rebuild_index");
    rt.set_cost_hold(Some(cost_hold));
    let held = rt.start_workflow("rebuild_wf", json!(21)).unwrap();
    let free = rt.start_workflow("charge_wf", json!(1)).unwrap();

    // The free run completes while the signal is high.
    assert_completed(&rt.run_until_blocked(free).await.unwrap(), &json!(2), "");
    // The held task stays PENDING over many drives, with no attempt spent.
    for _ in 0..3 {
        let state = rt.run_until_blocked(held).await.unwrap();
        assert_waiting(&state, "the held task waits for the signal");
    }
    assert_eq!(
        HELD_RUNS.load(Ordering::SeqCst),
        0,
        "a held type must not run"
    );
    assert_eq!(task_states(&path, held), ["PENDING"]);
    assert_eq!(
        task_column(&path, held, "attempt"),
        [Some("0".to_owned())],
        "a held task spends no attempt"
    );
    let history = rt.load_history(held).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::ActivityCompleted { .. } | WorkflowEvent::ActivityFailed { .. }
        )),
        0,
        "no event records a held task:\n{history:?}"
    );
    assert_eq!(gauge.changes(), [true]);

    // The signal falls: the next drive claims the held task.
    high.store(false, Ordering::SeqCst);
    assert_completed(&rt.run_until_blocked(held).await.unwrap(), &json!(42), "");
    assert_eq!(HELD_RUNS.load(Ordering::SeqCst), 1);
    assert_eq!(
        HELD_ATTEMPT.load(Ordering::SeqCst),
        1,
        "the hold must not use an attempt"
    );
    assert_eq!(gauge.changes(), [true, false]);
    assert_replays(
        "rebuild_wf",
        rebuild_wf_info().handler,
        rt.load_history(held).unwrap(),
    )
    .await;
}

/// A held task is due work, but not at once. The wake is the recheck time
/// of the hold, so a host neither spins nor sleeps past a fall.
#[tokio::test]
async fn a_held_task_wakes_at_the_recheck_not_now() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&train_wf_info());
    rt.register_activity(&train_model_info());
    let (high, hold) = switch_hold("train_model");
    rt.set_cost_hold(Some(hold.with_recheck(Duration::from_secs(7))));
    let exec = rt.start_workflow("train_wf", json!(1)).unwrap();
    assert_waiting(&rt.run_until_blocked(exec).await.unwrap(), "held");

    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 7_000));
    assert_eq!(rt.next_wake_after(T0).unwrap(), Some(T0 + 7_000));
    clock.advance(3_000);
    assert_eq!(
        rt.next_wake_at().unwrap(),
        Some(T0 + 10_000),
        "the recheck counts from the read"
    );

    // A low signal holds nothing. The drive runs the task, and no wake is
    // left.
    high.store(false, Ordering::SeqCst);
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(2), "");
    assert_eq!(rt.next_wake_at().unwrap(), None);
}

/// A runtime with no hold runs every type, and the gauge stays unset.
#[tokio::test]
async fn no_hold_runs_every_type() {
    let mut rt = autumn_harvest_sqlite::SqliteRuntime::open_in_memory().unwrap();
    let gauge = Arc::new(HoldGauge::default());
    rt.set_metrics(gauge.clone());
    rt.register_workflow(&charge_wf_info());
    rt.register_activity(&charge_card_info());
    let (_high, hold) = switch_hold("charge_card");
    rt.set_cost_hold(Some(hold));
    rt.set_cost_hold(None);
    assert!(rt.cost_hold().is_none());
    let exec = rt.start_workflow("charge_wf", json!(4)).unwrap();
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(5), "");
    assert_eq!(gauge.changes(), Vec::<bool>::new());
}
