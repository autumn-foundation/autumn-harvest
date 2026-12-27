//! The workflow task timeout of a decision that the task market runs.
//!
//! These tests mirror `workflow_task_timeout.rs` on the remote path. The
//! driver publishes its effective budget with each decision. The decider
//! bounds the poll of the body with it, on its own clock. So the time in
//! the market and on the network never counts. A cut verdict holds no
//! command. The driver settles it with the rule of an inline cut. The cut
//! adds one strike and records `harvest.workflow.task_timeout` with the
//! queue of the run. At the threshold the run fails with a typed dead
//! letter.
//!
//! A driver also cuts a claim that shows no sign of life for twice the
//! budget. A decider that blocks its thread then cannot hold a run for
//! ever. A decider that beats is never cut, however slow its verdict is.
//!
//! The Tokio clock is paused. A body that advances it past the budget in
//! its first poll models a decision that runs long before it waits.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::dlq_model::DeadLetterReason;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{MetricsRecorder, WorkflowStatus};
use autumn_harvest_sqlite::{
    RemoteDecision, RemoteVerdict, RunState, SqliteError, SqliteRuntime, StartOptions,
};
use jiff::Timestamp;
use serde_json::{Value, json};

use super::dispatch_support::{fail_inserts_of, heal};

/// The queue that only the decider serves.
const FAR: &str = "far";

/// The local activity cap, which is also the floor of the budget.
const BUDGET: Duration = Duration::from_secs(60);

/// A time past the budget.
const PAST_BUDGET: Duration = Duration::from_secs(61);

/// The window with no sign of life after which a driver cuts a claim.
const STALL: Duration = Duration::from_secs(120);

/// The name of a canary probe of the queue `far`.
const PROBE: &str = "__harvest_canary_probe__far";

/// Moves the paused clock by `by` in one poll, then yields once more. The
/// timer of the budget fires in the yield, before the body returns.
async fn run_for(by: Duration) {
    tokio::time::advance(by).await;
    tokio::task::yield_now().await;
}

/// Runs past the budget in its first poll, then completes.
#[workflow]
async fn rtt_slow(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    run_for(PAST_BUDGET).await;
    Ok(1)
}

/// Runs for half of the budget in its first poll, then completes.
#[workflow]
async fn rtt_half(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    run_for(BUDGET / 2).await;
    Ok(2)
}

/// Runs for 75 seconds in its first poll, then completes.
#[workflow]
async fn rtt_long(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    run_for(Duration::from_secs(75)).await;
    Ok(3)
}

/// The drives of `rtt_flaky`.
static FLAKY_DRIVES: AtomicU32 = AtomicU32::new(0);

/// Runs past the budget in its first two drives. The third drive waits for
/// `go`. Each drive after the signal runs past the budget again.
#[workflow]
async fn rtt_flaky(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    if FLAKY_DRIVES.fetch_add(1, Ordering::SeqCst) < 2 {
        run_for(PAST_BUDGET).await;
    }
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    run_for(PAST_BUDGET).await;
    Ok(go)
}

/// Completes at once.
#[workflow]
async fn rtt_quick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// A local activity that panics on each of its two attempts.
#[activity(local = true, retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn rtt_local_boom(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    panic!("the remote local activity panics")
}

/// Runs `rtt_local_boom` and reports its failure as a result.
#[workflow]
async fn rtt_local_flow(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    Ok(ctx
        .execute_local_activity::<_, i64>(&rtt_local_boom_info(), n)
        .await
        .map_or_else(|error| error.to_string(), |out| out.to_string()))
}

/// A canary probe that runs past the budget.
fn probe_info() -> WorkflowInfo {
    WorkflowInfo {
        name: PROBE,
        ..rtt_slow_info()
    }
}

/// One recorded call.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    TaskTimeout(String, String),
    Terminal(String, String, WorkflowStatus),
    Completed(String, String, WorkflowStatus),
    CanaryFailure(String, u16),
    ActivityPanic(String, String),
}

/// Records each call of this suite.
#[derive(Debug, Default)]
struct Spy {
    calls: Mutex<Vec<Call>>,
}

impl Spy {
    fn push(&self, call: Call) {
        self.calls.lock().unwrap().push(call);
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    fn task_timeouts(&self) -> usize {
        self.calls()
            .iter()
            .filter(|call| matches!(call, Call::TaskTimeout(..)))
            .count()
    }
}

impl MetricsRecorder for Spy {
    fn record_workflow_task_timeout(&self, workflow_name: &str, queue: &str) {
        self.push(Call::TaskTimeout(
            workflow_name.to_owned(),
            queue.to_owned(),
        ));
    }

    fn record_workflow_terminal(&self, workflow_name: &str, queue: &str, outcome: WorkflowStatus) {
        self.push(Call::Terminal(
            workflow_name.to_owned(),
            queue.to_owned(),
            outcome,
        ));
    }

    fn record_workflow_completed(
        &self,
        workflow_name: &str,
        queue: &str,
        _duration_secs: f64,
        status: WorkflowStatus,
    ) {
        self.push(Call::Completed(
            workflow_name.to_owned(),
            queue.to_owned(),
            status,
        ));
    }

    fn record_canary_failure(&self, queue: &str, shard: u16) {
        self.push(Call::CanaryFailure(queue.to_owned(), shard));
    }

    fn record_activity_panic(&self, activity_name: &str, queue: &str) {
        self.push(Call::ActivityPanic(
            activity_name.to_owned(),
            queue.to_owned(),
        ));
    }
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&rtt_slow_info());
    rt.register_workflow(&rtt_half_info());
    rt.register_workflow(&rtt_long_info());
    rt.register_workflow(&rtt_flaky_info());
    rt.register_workflow(&rtt_quick_info());
    rt.register_workflow(&rtt_local_flow_info());
    rt.register_workflow(&probe_info());
}

/// The driver of a file in memory: it serves `default`, with the decision
/// market and a spy recorder.
fn driver() -> (SqliteRuntime, Arc<Spy>) {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let spy = Arc::new(Spy::default());
    rt.set_metrics(Arc::clone(&spy) as Arc<dyn MetricsRecorder>);
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    (rt, spy)
}

/// The driver of [`driver`] on the file `path`.
fn file_driver(path: &std::path::Path) -> (SqliteRuntime, Arc<Spy>) {
    let mut rt = SqliteRuntime::open(path).unwrap();
    let spy = Arc::new(Spy::default());
    rt.set_metrics(Arc::clone(&spy) as Arc<dyn MetricsRecorder>);
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    (rt, spy)
}

/// A serving process with no file of its own, and a spy recorder.
fn decider() -> (SqliteRuntime, Arc<Spy>) {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let spy = Arc::new(Spy::default());
    rt.set_metrics(Arc::clone(&spy) as Arc<dyn MetricsRecorder>);
    register(&mut rt);
    rt.register_activity(&rtt_local_boom_info());
    rt.set_worker_id("decider");
    (rt, spy)
}

/// A clock that a test moves, installed on `rt`. It starts at `at`.
fn clock_on(rt: &mut SqliteRuntime, at: i64) -> Arc<AtomicI64> {
    let clock = Arc::new(AtomicI64::new(at));
    let read = Arc::clone(&clock);
    rt.set_clock(move || Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
    clock
}

/// Move `clock` by `by`.
fn advance(clock: &AtomicI64, by: Duration) {
    clock.fetch_add(i64::try_from(by.as_millis()).unwrap(), Ordering::SeqCst);
}

/// Start `workflow` on the `far` queue.
fn start_far(rt: &mut SqliteRuntime, workflow: &str) -> ExecutionId {
    rt.start_workflow_with_options(workflow, json!(0), StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id
}

/// Drive `exec` until it waits for a decision, and take that decision.
async fn published(rt: &mut SqliteRuntime, exec: ExecutionId) -> RemoteDecision {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let mut decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    decisions.remove(0)
}

/// The strikes and the budget of a cut that `result` reports for `exec`.
fn strikes_of<T: std::fmt::Debug>(result: Result<T, SqliteError>, exec: ExecutionId) -> (i32, u64) {
    match result {
        Err(SqliteError::WorkflowTaskTimedOut {
            execution_id,
            strikes,
            timeout_secs,
        }) => {
            assert_eq!(execution_id, exec);
            (strikes, timeout_secs)
        }
        other => panic!("expected a cut decision, got {other:?}"),
    }
}

/// Publish one decision of `exec`, decide it on `far`, and settle it.
async fn decide_once(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
) -> Result<bool, SqliteError> {
    let decision = published(rt, exec).await;
    let verdict = far.decide_remote(&decision).await;
    rt.apply_remote_decision(verdict).await
}

/// The state column of `exec`.
fn state_of(rt: &SqliteRuntime, exec: ExecutionId) -> String {
    rt.describe(exec)
        .unwrap()
        .summary
        .state
        .value()
        .cloned()
        .unwrap_or_default()
}

/// A decision carries the effective budget of its driver: the floor of the
/// local activity cap, or zero when the driver turns the budget off.
#[tokio::test(start_paused = true)]
async fn a_decision_carries_the_budget_of_its_driver() {
    let (mut rt, _spy) = driver();
    let exec = start_far(&mut rt, "rtt_quick");
    assert_eq!(published(&mut rt, exec).await.task_budget_ms, Some(60_000));

    let (mut rt, _spy) = driver();
    rt.set_workflow_task_timeout(Duration::from_secs(90));
    let exec = start_far(&mut rt, "rtt_quick");
    assert_eq!(published(&mut rt, exec).await.task_budget_ms, Some(90_000));

    let (mut rt, _spy) = driver();
    rt.set_workflow_task_timeout(Duration::ZERO);
    let exec = start_far(&mut rt, "rtt_quick");
    assert_eq!(published(&mut rt, exec).await.task_budget_ms, Some(0));
}

/// Twin of `a_cut_decision_leaves_the_run_running`. The decider cuts the
/// body, and the driver writes nothing. The run stays `RUNNING`, the cut
/// counts with the queue of the run, and the next drive decides again.
#[tokio::test(start_paused = true)]
async fn a_cut_remote_decision_leaves_the_run_running() {
    let (mut rt, spy) = driver();
    let (mut far, far_spy) = decider();
    let exec = start_far(&mut rt, "rtt_slow");
    let before = rt.load_history(exec).unwrap().len();

    let decision = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&decision).await;
    assert_eq!(verdict.cycle.cut_budget(), Some(BUDGET), "{verdict:?}");
    let (strikes, timeout_secs) = strikes_of(rt.apply_remote_decision(verdict).await, exec);

    assert_eq!((strikes, timeout_secs), (1, BUDGET.as_secs()));
    assert_eq!(state_of(&rt, exec), "RUNNING");
    assert_eq!(
        rt.load_history(exec).unwrap().len(),
        before,
        "a cut writes no event"
    );
    assert_eq!(rt.dead_letter_count().unwrap(), 0);
    assert_eq!(
        spy.calls(),
        vec![Call::TaskTimeout("rtt_slow".into(), FAR.into())]
    );
    assert_eq!(far_spy.task_timeouts(), 0, "the driver counts the cut once");
    let again = published(&mut rt, exec).await;
    assert_ne!(again.decision_id, decision.decision_id, "a fresh decision");
}

/// Twin of `the_threshold_cut_fails_the_run_with_a_typed_dead_letter`.
#[tokio::test(start_paused = true)]
async fn the_threshold_remote_cut_fails_the_run_with_a_typed_dead_letter() {
    let (mut rt, spy) = driver();
    let (mut far, _far_spy) = decider();
    let exec = start_far(&mut rt, "rtt_slow");
    assert_eq!(
        strikes_of(decide_once(&mut rt, &mut far, exec).await, exec).0,
        1
    );
    assert_eq!(
        strikes_of(decide_once(&mut rt, &mut far, exec).await, exec).0,
        2
    );

    assert!(decide_once(&mut rt, &mut far, exec).await.unwrap());

    let reason = DeadLetterReason::WorkflowTaskTimeout {
        task_timeout_strikes: 3,
        timeout_secs: BUDGET.as_secs(),
    };
    assert_eq!(state_of(&rt, exec), "FAILED");
    let letters = rt.list_dead_letters(10, None).unwrap();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].task_type, "workflow");
    let stored: DeadLetterReason = serde_json::from_str(&letters[0].error).unwrap();
    assert_eq!(stored, reason);
    let last = rt.load_history(exec).unwrap().pop().unwrap();
    assert!(
        matches!(&last, WorkflowEvent::WorkflowFailed { error, .. } if *error == reason.to_string()),
        "{last:?}"
    );
    let calls = spy.calls();
    assert_eq!(spy.task_timeouts(), 3, "{calls:?}");
    assert!(
        calls.contains(&Call::Terminal(
            "rtt_slow".into(),
            FAR.into(),
            WorkflowStatus::Failed
        )),
        "{calls:?}"
    );
    assert!(
        !calls.iter().any(|call| matches!(call, Call::Completed(..))),
        "a quarantine records no duration: {calls:?}"
    );
}

/// The seal of a threshold cut fails once, and the driver keeps the
/// decision. The market then gives the same verdict again. The retry seals
/// the run with the strikes of the first try. One cut records one
/// `harvest.workflow.task_timeout`, as on Postgres, where each count is one
/// timeout of a decision.
#[tokio::test(start_paused = true)]
async fn a_failed_threshold_seal_counts_the_remote_cut_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cut.db");
    let (mut rt, spy) = file_driver(&path);
    let (mut far, _far_spy) = decider();
    let exec = start_far(&mut rt, "rtt_slow");
    for strike in 1..=2 {
        let result = decide_once(&mut rt, &mut far, exec).await;
        assert_eq!(strikes_of(result, exec).0, strike);
    }
    let decision = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&decision).await;

    fail_inserts_of(&path, "WorkflowFailed");
    let failed = rt.apply_remote_decision(verdict.clone()).await;
    assert!(
        matches!(&failed, Err(error) if !matches!(error, SqliteError::WorkflowTaskTimedOut { .. })),
        "the fault fails the seal: {failed:?}"
    );
    assert!(rt.remote_decision_waits(&verdict.decision_id));
    heal(&path);
    assert!(rt.apply_remote_decision(verdict).await.unwrap());

    assert_eq!(state_of(&rt, exec), "FAILED");
    let letters = rt.list_dead_letters(10, None).unwrap();
    assert_eq!(letters.len(), 1, "{letters:?}");
    let stored: DeadLetterReason = serde_json::from_str(&letters[0].error).unwrap();
    assert_eq!(
        stored,
        DeadLetterReason::WorkflowTaskTimeout {
            task_timeout_strikes: 3,
            timeout_secs: BUDGET.as_secs(),
        }
    );
    assert_eq!(spy.task_timeouts(), 3, "{:?}", spy.calls());
}

/// A threshold of zero never fails the run, as on Postgres.
#[tokio::test(start_paused = true)]
async fn a_threshold_of_zero_never_fails_a_remote_run() {
    let (mut rt, _spy) = driver();
    let (mut far, _far_spy) = decider();
    rt.set_poison_pill_threshold(0);
    let exec = start_far(&mut rt, "rtt_slow");
    for strike in 1..=4 {
        let result = decide_once(&mut rt, &mut far, exec).await;
        assert_eq!(strikes_of(result, exec).0, strike);
    }
    assert_eq!(state_of(&rt, exec), "RUNNING");
    assert_eq!(rt.dead_letter_count().unwrap(), 0);
}

/// Twin of `a_zero_timeout_turns_the_budget_off`. The zero of the driver
/// governs a decider that keeps its default budget.
#[tokio::test(start_paused = true)]
async fn a_zero_timeout_of_the_driver_turns_the_remote_budget_off() {
    let (mut rt, spy) = driver();
    let (mut far, _far_spy) = decider();
    rt.set_workflow_task_timeout(Duration::ZERO);
    let exec = start_far(&mut rt, "rtt_slow");

    let decision = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&decision).await;

    assert_eq!(verdict.cycle.cut_budget(), None, "{verdict:?}");
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(state_of(&rt, exec), "COMPLETED");
    assert_eq!(spy.task_timeouts(), 0);
}

/// Twin of `the_budget_never_drops_below_the_local_activity_cap`.
#[tokio::test(start_paused = true)]
async fn the_remote_budget_never_drops_below_the_local_activity_cap() {
    let (mut rt, spy) = driver();
    let (mut far, _far_spy) = decider();
    rt.set_workflow_task_timeout(Duration::from_secs(1));
    let exec = start_far(&mut rt, "rtt_half");

    assert!(decide_once(&mut rt, &mut far, exec).await.unwrap());

    assert_eq!(state_of(&rt, exec), "COMPLETED");
    assert_eq!(spy.task_timeouts(), 0);
}

/// The budget of the driver governs the decider, both ways. A longer
/// budget of the driver keeps a body that the decider would cut. A shorter
/// one cuts a body that the decider would keep.
#[tokio::test(start_paused = true)]
async fn the_budget_of_the_driver_governs_the_decider() {
    let (mut rt, _spy) = driver();
    let (mut far, _far_spy) = decider();
    rt.set_workflow_task_timeout(Duration::from_secs(90));
    let exec = start_far(&mut rt, "rtt_long");
    assert!(decide_once(&mut rt, &mut far, exec).await.unwrap());
    assert_eq!(state_of(&rt, exec), "COMPLETED");

    let (mut rt, spy) = driver();
    let (mut far, _far_spy) = decider();
    far.set_workflow_task_timeout(Duration::from_secs(90));
    let exec = start_far(&mut rt, "rtt_long");
    let result = decide_once(&mut rt, &mut far, exec).await;
    assert_eq!(strikes_of(result, exec), (1, BUDGET.as_secs()));
    assert_eq!(spy.task_timeouts(), 1);
}

/// A decision of an older driver carries no budget. The decider then
/// bounds the body with its own budget.
#[tokio::test(start_paused = true)]
async fn a_decision_of_an_older_driver_takes_the_budget_of_the_decider() {
    let (mut rt, spy) = driver();
    let (mut far, _far_spy) = decider();
    let exec = start_far(&mut rt, "rtt_slow");
    let mut decision = published(&mut rt, exec).await;
    let mut wire = serde_json::to_value(&decision).unwrap();
    wire.as_object_mut().unwrap().remove("task_budget_ms");
    decision = serde_json::from_value(wire).unwrap();
    assert_eq!(decision.task_budget_ms, None);

    let verdict = far.decide_remote(&decision).await;

    assert_eq!(verdict.cycle.cut_budget(), Some(BUDGET), "{verdict:?}");
    assert_eq!(
        strikes_of(rt.apply_remote_decision(verdict).await, exec).0,
        1
    );
    assert_eq!(spy.task_timeouts(), 1);
}

/// Twin of `a_decision_within_the_budget_clears_the_strikes`.
#[tokio::test(start_paused = true)]
async fn a_remote_decision_within_the_budget_clears_the_strikes() {
    let (mut rt, _spy) = driver();
    let (mut far, _far_spy) = decider();
    let exec = start_far(&mut rt, "rtt_flaky");
    assert_eq!(
        strikes_of(decide_once(&mut rt, &mut far, exec).await, exec).0,
        1
    );
    assert_eq!(
        strikes_of(decide_once(&mut rt, &mut far, exec).await, exec).0,
        2
    );

    assert!(decide_once(&mut rt, &mut far, exec).await.unwrap());
    rt.send_signal(exec, "go", json!("ok")).unwrap();

    let result = decide_once(&mut rt, &mut far, exec).await;
    assert_eq!(strikes_of(result, exec).0, 1, "the strikes start again");
    assert_eq!(state_of(&rt, exec), "RUNNING");
}

/// Twin of `a_failed_probe_records_a_canary_failure`.
#[tokio::test(start_paused = true)]
async fn a_failed_remote_probe_records_a_canary_failure() {
    let (mut rt, spy) = driver();
    let (mut far, _far_spy) = decider();
    rt.set_poison_pill_threshold(1);
    let exec = start_far(&mut rt, PROBE);

    assert!(decide_once(&mut rt, &mut far, exec).await.unwrap());

    assert_eq!(state_of(&rt, exec), "FAILED");
    let calls = spy.calls();
    assert!(
        calls.contains(&Call::CanaryFailure(FAR.into(), 0)),
        "{calls:?}"
    );
    assert!(
        !calls.iter().any(|call| matches!(call, Call::Terminal(..))),
        "a probe records no business terminal: {calls:?}"
    );
}

/// A claim with no sign of life for twice the budget is cut, on the clock
/// of the driver. The cut counts as an inline cut does, and the late
/// verdict of the claim changes nothing.
#[tokio::test(start_paused = true)]
async fn a_stalled_remote_claim_is_cut_after_twice_the_budget() {
    let (mut rt, spy) = driver();
    let (mut far, _far_spy) = decider();
    let clock = clock_on(&mut rt, 1_000_000);
    let exec = start_far(&mut rt, "rtt_quick");
    let decision = published(&mut rt, exec).await;
    let key = decision.key();
    let beat = 5;

    assert!(
        !rt.remote_decision_stalled(&key, beat),
        "the first sighting"
    );
    advance(&clock, STALL);
    assert!(!rt.remote_decision_stalled(&key, beat), "at the window");
    advance(&clock, Duration::from_millis(1));
    assert!(rt.remote_decision_stalled(&key, beat), "past the window");

    let (strikes, timeout_secs) = strikes_of(rt.cut_stalled_remote_decision(&key), exec);
    assert_eq!((strikes, timeout_secs), (1, BUDGET.as_secs()));
    assert_eq!(
        spy.calls(),
        vec![Call::TaskTimeout("rtt_quick".into(), FAR.into())]
    );
    assert_eq!(state_of(&rt, exec), "RUNNING");

    let late: RemoteVerdict = far.decide_remote(&decision).await;
    assert!(
        !rt.apply_remote_decision(late).await.unwrap(),
        "a late verdict"
    );
    assert!(!rt.cut_stalled_remote_decision(&key).unwrap(), "one cut");
    let again = published(&mut rt, exec).await;
    assert_ne!(again.decision_id, decision.decision_id, "a fresh decision");
}

/// Each new beat of the claimant starts the window again. So a decider
/// that beats is never cut, and its late verdict settles with no strike.
/// A slow network then strikes no healthy run.
#[tokio::test(start_paused = true)]
async fn a_beating_remote_claim_is_never_cut() {
    let (mut rt, spy) = driver();
    let (mut far, _far_spy) = decider();
    let clock = clock_on(&mut rt, 1_000_000);
    let exec = start_far(&mut rt, "rtt_quick");
    let decision = published(&mut rt, exec).await;
    let key = decision.key();

    for beat in 0..10 {
        assert!(!rt.remote_decision_stalled(&key, beat), "beat {beat}");
        advance(&clock, Duration::from_secs(100));
    }

    let verdict = far.decide_remote(&decision).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(state_of(&rt, exec), "COMPLETED");
    assert_eq!(spy.task_timeouts(), 0);
}

/// A driver with the budget off never cuts a claim.
#[tokio::test(start_paused = true)]
async fn a_driver_with_the_budget_off_never_cuts_a_claim() {
    let (mut rt, _spy) = driver();
    rt.set_workflow_task_timeout(Duration::ZERO);
    let clock = clock_on(&mut rt, 1_000_000);
    let exec = start_far(&mut rt, "rtt_quick");
    let key = published(&mut rt, exec).await.key();

    assert!(!rt.remote_decision_stalled(&key, 1));
    advance(&clock, Duration::from_secs(3_600));
    assert!(!rt.remote_decision_stalled(&key, 1));
}

/// The stall cut at the threshold fails the run with its dead letter.
#[tokio::test(start_paused = true)]
async fn the_threshold_stall_cut_fails_the_run() {
    let (mut rt, spy) = driver();
    rt.set_poison_pill_threshold(1);
    let clock = clock_on(&mut rt, 1_000_000);
    let exec = start_far(&mut rt, "rtt_quick");
    let key = published(&mut rt, exec).await.key();
    assert!(!rt.remote_decision_stalled(&key, 1));
    advance(&clock, STALL + Duration::from_secs(1));
    assert!(rt.remote_decision_stalled(&key, 1));

    assert!(rt.cut_stalled_remote_decision(&key).unwrap());

    assert_eq!(state_of(&rt, exec), "FAILED");
    assert_eq!(rt.dead_letter_count().unwrap(), 1);
    assert!(spy.calls().contains(&Call::Terminal(
        "rtt_quick".into(),
        FAR.into(),
        WorkflowStatus::Failed
    )));
}

/// A local activity of a remote decision names the queue of its run on
/// the recorder of the decider, as an inline local activity does.
#[tokio::test]
async fn a_remote_local_activity_panic_names_the_queue_of_its_run() {
    let (mut rt, _spy) = driver();
    let (mut far, far_spy) = decider();
    let exec = start_far(&mut rt, "rtt_local_flow");

    // The first verdict commits the schedule, and the driver admits the
    // body. Each next decision runs one attempt of it.
    let decision = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&decision).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    for _ in 0..2 {
        let decision = published(&mut rt, exec).await;
        assert!(decision.admitted_local.is_some(), "{decision:?}");
        let verdict = far.decide_remote(&decision).await;
        assert!(rt.apply_remote_decision(verdict).await.unwrap());
    }

    let panics: Vec<Call> = far_spy
        .calls()
        .into_iter()
        .filter(|call| matches!(call, Call::ActivityPanic(..)))
        .collect();
    assert_eq!(
        panics,
        vec![
            Call::ActivityPanic("rtt_local_boom".into(), FAR.into()),
            Call::ActivityPanic("rtt_local_boom".into(), FAR.into()),
        ]
    );
}
