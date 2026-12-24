//! The workflow task timeout on the `SQLite` runtime.
//!
//! These tests are the twins of `workflow_task_timeout_tests.rs` and of the
//! budget tests of the Postgres worker. A decision gets the budget of
//! `WorkerConfig::workflow_task_timeout`, which rises to at least the cap of
//! one local activity attempt. A decision past the budget is cut off. The
//! run stays `RUNNING`, and the cut records `harvest.workflow.task_timeout`.
//! At `poison_pill_threshold` strikes the run fails, and its dead letter
//! holds `WorkflowTaskTimeout`.
//!
//! The Tokio clock is paused. A body that advances it past the budget in
//! its first poll models a decision that runs long before it waits. The
//! deadlock clock of the executor starts only at that wait.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::dlq_model::DeadLetterReason;
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{MetricsRecorder, WorkflowStatus};
use autumn_harvest_sqlite::{RunState, SqliteError, SqliteRuntime};
use serde_json::{Value, json};

/// The local activity cap of this runtime, which is also the floor of the
/// budget.
const BUDGET: Duration = Duration::from_secs(60);

/// A time past the budget.
const PAST_BUDGET: Duration = Duration::from_secs(61);

/// The name of a canary probe of the queue `default`.
const PROBE: &str = "__harvest_canary_probe__default";

/// Moves the paused clock by `by` in one poll, then yields once more. The
/// timer of the budget fires in the yield, before the body returns.
async fn run_for(by: Duration) {
    tokio::time::advance(by).await;
    tokio::task::yield_now().await;
}

/// Runs past the budget in its first poll, then completes.
#[workflow]
async fn wtt_slow(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    run_for(PAST_BUDGET).await;
    Ok(1)
}

/// Runs for half of the budget in its first poll, then completes.
#[workflow]
async fn wtt_half(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    run_for(BUDGET / 2).await;
    Ok(2)
}

/// The drives of `wtt_flaky`.
static FLAKY_DRIVES: AtomicU32 = AtomicU32::new(0);

/// Runs past the budget in its first two drives. The third drive waits for
/// `go`. Each drive after the signal runs past the budget again.
#[workflow]
async fn wtt_flaky(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    if FLAKY_DRIVES.fetch_add(1, Ordering::SeqCst) < 2 {
        run_for(PAST_BUDGET).await;
    }
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    run_for(PAST_BUDGET).await;
    Ok(go)
}

/// A canary probe that runs past the budget.
fn probe_info() -> WorkflowInfo {
    WorkflowInfo {
        name: PROBE,
        ..wtt_slow_info()
    }
}

/// One recorded call.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    TaskTimeout(String, String),
    Terminal(String, String, WorkflowStatus),
    Completed(String, String, WorkflowStatus),
    HistorySize(String),
    CanaryFailure(String, u16),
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

    fn record_workflow_history_size(&self, workflow_name: &str, _event_count: u64) {
        self.push(Call::HistorySize(workflow_name.to_owned()));
    }

    fn record_canary_failure(&self, queue: &str, shard: u16) {
        self.push(Call::CanaryFailure(queue.to_owned(), shard));
    }
}

/// A runtime with each workflow of this suite and a spy recorder.
fn runtime() -> (SqliteRuntime, Arc<Spy>) {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let spy = Arc::new(Spy::default());
    rt.set_metrics(Arc::clone(&spy) as Arc<dyn MetricsRecorder>);
    rt.register_workflow(&wtt_slow_info());
    rt.register_workflow(&wtt_half_info());
    rt.register_workflow(&wtt_flaky_info());
    rt.register_workflow(&probe_info());
    (rt, spy)
}

/// Drive `exec` once, and return the strikes of the cut.
async fn cut(rt: &mut SqliteRuntime, exec: ExecutionId) -> (i32, u64) {
    match rt.run_until_blocked(exec).await {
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

/// The defaults are the defaults of `WorkerConfig`.
#[test]
fn the_defaults_match_the_worker_config() {
    let rt = SqliteRuntime::open_in_memory().unwrap();
    let config = WorkerConfig::default();
    assert_eq!(rt.workflow_task_timeout(), config.workflow_task_timeout);
    assert_eq!(rt.poison_pill_threshold(), config.poison_pill_threshold);
}

/// Twin of `reset_reverts_running_task_to_pending`. A cut decision writes
/// nothing. The run stays `RUNNING` for the next drive, and the cut counts.
#[tokio::test(start_paused = true)]
async fn a_cut_decision_leaves_the_run_running() {
    let (mut rt, spy) = runtime();
    let exec = rt.start_workflow("wtt_slow", json!(0)).unwrap();
    let before = rt.load_history(exec).unwrap().len();

    let (strikes, timeout_secs) = cut(&mut rt, exec).await;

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
        vec![Call::TaskTimeout("wtt_slow".into(), "default".into())]
    );
}

/// Twin of `quarantine_writes_dlq_and_fails_execution` and of
/// `quarantine_writes_typed_dlq_reason`. The third cut fails the run and
/// writes one dead letter with the typed reason.
#[tokio::test(start_paused = true)]
async fn the_threshold_cut_fails_the_run_with_a_typed_dead_letter() {
    let (mut rt, spy) = runtime();
    let exec = rt.start_workflow("wtt_slow", json!(0)).unwrap();
    assert_eq!(cut(&mut rt, exec).await.0, 1);
    assert_eq!(cut(&mut rt, exec).await.0, 2);

    let state = rt.run_until_blocked(exec).await.unwrap();

    let reason = DeadLetterReason::WorkflowTaskTimeout {
        task_timeout_strikes: 3,
        timeout_secs: BUDGET.as_secs(),
    };
    assert!(
        matches!(&state, RunState::Failed(error) if *error == reason.to_string()),
        "{state:?}"
    );
    assert_eq!(state_of(&rt, exec), "FAILED");
    let letters = rt.list_dead_letters(10, None).unwrap();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].task_type, "workflow");
    assert_eq!(letters[0].workflow_exec_id, Some(exec.as_uuid()));
    let stored: DeadLetterReason = serde_json::from_str(&letters[0].error).unwrap();
    assert_eq!(stored, reason);
    let last = rt.load_history(exec).unwrap().pop().unwrap();
    assert!(
        matches!(&last, WorkflowEvent::WorkflowFailed { error, .. } if *error == reason.to_string()),
        "{last:?}"
    );
    // Postgres records the terminal of a quarantine, and no duration.
    let calls = spy.calls();
    assert_eq!(spy.task_timeouts(), 3, "{calls:?}");
    assert!(
        calls.contains(&Call::Terminal(
            "wtt_slow".into(),
            "default".into(),
            WorkflowStatus::Failed
        )),
        "{calls:?}"
    );
    assert!(
        !calls
            .iter()
            .any(|call| matches!(call, Call::Completed(..) | Call::HistorySize(..))),
        "{calls:?}"
    );
}

/// A threshold of zero never fails the run, as on Postgres.
#[tokio::test(start_paused = true)]
async fn a_threshold_of_zero_never_fails_the_run() {
    let (mut rt, _spy) = runtime();
    rt.set_poison_pill_threshold(0);
    let exec = rt.start_workflow("wtt_slow", json!(0)).unwrap();
    for strike in 1..=4 {
        assert_eq!(cut(&mut rt, exec).await.0, strike);
    }
    assert_eq!(state_of(&rt, exec), "RUNNING");
    assert_eq!(rt.dead_letter_count().unwrap(), 0);
}

/// Twin of `worker_config_workflow_task_timeout_zero_disables`. A zero
/// timeout turns the budget off.
#[tokio::test(start_paused = true)]
async fn a_zero_timeout_turns_the_budget_off() {
    let (mut rt, spy) = runtime();
    rt.set_workflow_task_timeout(Duration::ZERO);
    let exec = rt.start_workflow("wtt_slow", json!(0)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(&state, RunState::Completed(out) if *out == json!(1)),
        "{state:?}"
    );
    assert_eq!(spy.task_timeouts(), 0);
}

/// Twin of the floor of `effective_workflow_task_timeout`. A timeout below
/// the local activity cap rises to the cap.
#[tokio::test(start_paused = true)]
async fn the_budget_never_drops_below_the_local_activity_cap() {
    let (mut rt, spy) = runtime();
    rt.set_workflow_task_timeout(Duration::from_secs(1));
    let exec = rt.start_workflow("wtt_half", json!(0)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(&state, RunState::Completed(out) if *out == json!(2)),
        "{state:?}"
    );
    assert_eq!(spy.task_timeouts(), 0);
}

/// A timeout above the cap is the budget.
#[tokio::test(start_paused = true)]
async fn a_timeout_above_the_cap_is_the_budget() {
    let (mut rt, _spy) = runtime();
    rt.set_workflow_task_timeout(Duration::from_secs(90));
    let exec = rt.start_workflow("wtt_slow", json!(0)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(&state, RunState::Completed(out) if *out == json!(1)),
        "{state:?}"
    );
}

/// A decision within the budget clears the strikes, as a completed dispatch
/// clears them on Postgres. So a later cut starts again at one.
#[tokio::test(start_paused = true)]
async fn a_decision_within_the_budget_clears_the_strikes() {
    let (mut rt, _spy) = runtime();
    let exec = rt.start_workflow("wtt_flaky", json!(0)).unwrap();
    assert_eq!(cut(&mut rt, exec).await.0, 1);
    assert_eq!(cut(&mut rt, exec).await.0, 2);

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    rt.send_signal(exec, "go", json!("ok")).unwrap();

    assert_eq!(cut(&mut rt, exec).await.0, 1, "the strikes start again");
    assert_eq!(state_of(&rt, exec), "RUNNING");
}

/// Twin of `quarantine_of_a_canary_probe_records_a_canary_failure`. A
/// failed probe records a canary failure and no business terminal.
#[tokio::test(start_paused = true)]
async fn a_failed_probe_records_a_canary_failure() {
    let (mut rt, spy) = runtime();
    rt.set_poison_pill_threshold(1);
    let exec = rt.start_workflow(PROBE, json!(0)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let calls = spy.calls();
    assert!(
        calls.contains(&Call::CanaryFailure("default".into(), 0)),
        "{calls:?}"
    );
    assert!(
        !calls.iter().any(|call| matches!(call, Call::Terminal(..))),
        "a probe records no business terminal: {calls:?}"
    );
}

/// A cut run keeps no stale history. The next drive replays the stored
/// history, and a later decision can still complete the run.
#[tokio::test(start_paused = true)]
async fn a_run_completes_after_a_cut() {
    let (mut rt, _spy) = runtime();
    let exec = rt.start_workflow("wtt_slow", json!(0)).unwrap();
    assert_eq!(cut(&mut rt, exec).await.0, 1);

    rt.set_workflow_task_timeout(Duration::ZERO);
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(&state, RunState::Completed(out) if *out == json!(1)),
        "{state:?}"
    );
}
