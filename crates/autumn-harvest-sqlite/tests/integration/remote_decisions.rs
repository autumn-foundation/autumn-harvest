//! Decision cycles of a queue that this process does not serve.
//!
//! A Postgres worker claims only the workflow tasks of the queues that it
//! polls. A `SQLite` driver with a served queue list and the decision
//! market decides only the runs of those queues. A drive of another run
//! publishes a decision with its history and its tail seq. A serving
//! process runs the cycle with the core executor and posts the verdict.
//! The driver settles the verdict only on the tail that the decision read.
//! The write fence guards each commit of that settle.
//!
//! Each history replays with `ReplaySucceeded` on the core.
#![allow(
    clippy::used_underscore_binding,
    reason = "the workflow macro reads the unused input of a body"
)]
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering};
use std::time::Duration;

use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::fence::WriteFence;
use autumn_harvest_sqlite::{
    DecisionAdmit, RemoteDecision, RemoteResult, RemoteRunning, RemoteVerdict, RunState,
    SqliteError, SqliteRuntime, StartOptions,
};
use jiff::Timestamp;
use serde_json::{Value, json};

use super::dispatch_support::assert_replays;

/// The queue that only the decider serves.
const FAR: &str = "far";

/// Adds one on the `default` queue.
#[activity]
async fn bump(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

/// Runs [`bump`] twice and returns the sum.
#[workflow]
async fn bumped_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let once = ctx
        .execute_activity::<_, i64>(&bump_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    ctx.execute_activity::<_, i64>(&bump_info(), once)
        .await
        .map_err(|e| e.to_string())
}

/// Reports whether `go` had arrived when its one cycle ran.
#[workflow]
async fn tail_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    let go = ctx.try_wait_for_signal("go").map_err(|e| e.to_string())?;
    Ok(if go.is_some() {
        "signalled"
    } else {
        "unsignalled"
    }
    .to_owned())
}

/// The count of the bodies of [`triple`] that ran.
static TRIPLES: AtomicU32 = AtomicU32::new(0);

/// A local activity that only the decider registers.
#[activity(local = true)]
async fn triple(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    TRIPLES.fetch_add(1, Ordering::SeqCst);
    Ok(n * 3)
}

/// Runs [`triple`] as a local activity.
#[workflow]
async fn local_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&triple_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The count of the bodies of [`quad_signal`] that ran.
static QUADS_SIGNAL: AtomicU32 = AtomicU32::new(0);

/// A local activity that only the decider registers. Its own counter keeps
/// the parallel tests apart.
#[activity(local = true)]
async fn quad_signal(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    QUADS_SIGNAL.fetch_add(1, Ordering::SeqCst);
    Ok(n * 4)
}

/// Runs [`quad_signal`], then waits for `go`. Returns both results.
#[workflow]
async fn local_then_go_flow(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let quad: i64 = ctx
        .execute_local_activity(&quad_signal_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!([quad, go]))
}

/// The count of the bodies of [`quad_pause`] that ran.
static QUADS_PAUSE: AtomicU32 = AtomicU32::new(0);

/// A local activity that only the decider registers, with its own counter.
#[activity(local = true)]
async fn quad_pause(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    QUADS_PAUSE.fetch_add(1, Ordering::SeqCst);
    Ok(n * 4)
}

/// Runs [`quad_pause`] as a local activity.
#[workflow]
async fn local_pause_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&quad_pause_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The count of the bodies of [`quad_hold`] that ran.
static QUADS_HOLD: AtomicU32 = AtomicU32::new(0);

/// A local activity that only the decider registers, with its own counter.
#[activity(local = true)]
async fn quad_hold(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    QUADS_HOLD.fetch_add(1, Ordering::SeqCst);
    Ok(n * 4)
}

/// Runs [`quad_hold`] as a local activity.
#[workflow]
async fn local_hold_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&quad_hold_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The count of the bodies of [`quad_gate`] that ran.
static QUADS_GATE: AtomicU32 = AtomicU32::new(0);

/// A local activity that only the decider registers, with its own counter.
#[activity(local = true)]
async fn quad_gate(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    QUADS_GATE.fetch_add(1, Ordering::SeqCst);
    Ok(n * 4)
}

/// Runs [`quad_gate`] as a local activity.
#[workflow]
async fn local_gate_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&quad_gate_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The count of the bodies of [`quad_older`] that ran.
static QUADS_OLDER: AtomicU32 = AtomicU32::new(0);

/// A local activity with one attempt that only the decider registers, with
/// its own counter.
#[activity(local = true, retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn quad_older(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    QUADS_OLDER.fetch_add(1, Ordering::SeqCst);
    Ok(n * 4)
}

/// Runs [`quad_older`] as a local activity.
#[workflow]
async fn local_older_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&quad_older_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// An activity of the `far` queue that only the decider registers.
#[activity(queue = "far", retry = RetryPolicy::fixed(4, Duration::ZERO), start_to_close = "7s")]
async fn far_bump(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 10)
}

/// Runs [`far_bump`] once.
#[workflow]
async fn far_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&far_bump_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A rate-limited activity of the `far` queue that only the decider
/// registers. Its bucket holds one token and refills one token in 4 s.
#[activity(queue = "far", rate_limit_rps = 0.25, rate_limit_burst = 1.0)]
async fn far_paced(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`far_paced`] once.
#[workflow]
async fn far_paced_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&far_paced_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// An activity of the `far` queue that only the decider registers. It
/// raises its result cap over the 2 MiB default.
#[activity(queue = "far", max_result_bytes = "8MiB")]
async fn far_big(_ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    Ok(String::new())
}

/// Runs [`far_big`] once and returns the length of its result.
#[workflow]
async fn far_big_flow(ctx: &WorkflowContext, n: i64) -> Result<usize, String> {
    let text = ctx
        .execute_activity::<_, String>(&far_big_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    Ok(text.len())
}

/// Waits for `go` and returns its payload.
#[workflow]
async fn idle_flow(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Sleeps ten seconds.
#[workflow]
async fn nap_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    ctx.timer("nap", 10).await.map_err(|e| e.to_string())?;
    Ok("woke".to_owned())
}

/// A fence that a test closes.
struct Switch(AtomicBool);

impl WriteFence for Switch {
    fn admits(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    fn epoch(&self) -> Option<u64> {
        None
    }
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&bumped_flow_info());
    rt.register_workflow(&tail_flow_info());
    rt.register_workflow(&local_flow_info());
    rt.register_workflow(&far_flow_info());
    rt.register_workflow(&idle_flow_info());
    rt.register_workflow(&nap_flow_info());
    rt.register_workflow(&local_then_go_flow_info());
    rt.register_workflow(&local_pause_flow_info());
    rt.register_workflow(&local_hold_flow_info());
    rt.register_workflow(&local_gate_flow_info());
    rt.register_workflow(&local_older_flow_info());
    rt.register_workflow(&far_paced_flow_info());
    rt.register_workflow(&far_big_flow_info());
    rt.register_activity(&bump_info());
}

/// The driver of a file: it serves `default`, with the decision market.
fn driver_on(mut rt: SqliteRuntime) -> SqliteRuntime {
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A serving process with no file of its own. It registers the types of
/// a newer build, which the driver does not register.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.register_activity(&triple_info());
    rt.register_activity(&far_bump_info());
    rt.register_activity(&quad_signal_info());
    rt.register_activity(&quad_pause_info());
    rt.register_activity(&quad_hold_info());
    rt.register_activity(&quad_gate_info());
    rt.register_activity(&quad_older_info());
    rt.register_activity(&far_paced_info());
    rt.register_activity(&far_big_info());
    rt.set_worker_id("decider");
    rt
}

/// A clock that a test moves, installed on `rt`. It starts at `at`.
fn clock_on(rt: &mut SqliteRuntime, at: i64) -> Arc<AtomicI64> {
    let clock = Arc::new(AtomicI64::new(at));
    let read = Arc::clone(&clock);
    rt.set_clock(move || Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
    clock
}

/// Start `workflow` on the `far` queue.
fn start_far(rt: &mut SqliteRuntime, workflow: &str, input: Value) -> ExecutionId {
    rt.start_workflow_with_options(workflow, input, StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id
}

/// The count of stored events of `exec`, read on a raw connection.
fn stored(path: &Path, exec: ExecutionId) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT count(*) FROM harvest_events WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
}

/// The stored state of `exec`, read on a raw connection.
fn run_state(path: &Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT state FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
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
    let decision = decisions.remove(0);
    assert_eq!(decision.exec_id, exec);
    assert_eq!(decision.queue, FAR);
    decision
}

/// Settle the decision of `exec` that schedules its local activity, and
/// take the next decision, which admits the body. The first decider runs
/// no body: the driver commits the batch under the caps first.
async fn admitted(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
) -> RemoteDecision {
    let scheduling = published(rt, exec).await;
    let verdict = far.decide_remote(&scheduling).await;
    assert!(!verdict.cycle.ran_a_local_body(), "{verdict:?}");
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let decision = published(rt, exec).await;
    assert!(decision.admitted_local.is_some(), "{decision:?}");
    decision
}

/// Decide each published decision of `exec` on `far`, until the run ends.
async fn decide_to_the_end(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
) -> RunState {
    for _ in 0..16 {
        let state = rt.run_until_blocked(exec).await.unwrap();
        if !matches!(state, RunState::WaitingDelivery) {
            return state;
        }
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            assert!(rt.apply_remote_decision(verdict).await.unwrap());
        }
    }
    panic!("the run did not end");
}

// The driver decides no run of `far`. The decider runs each cycle and the
// driver runs the `default` activities inline. Twin of a Postgres worker
// that claims only the workflow tasks of its queues.
#[tokio::test]
async fn a_run_of_an_unserved_queue_is_decided_by_the_serving_process() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "bumped_flow", json!(1));

    let first = published(&mut rt, exec).await;
    assert_eq!(
        first.tail_seq,
        stored(&path, exec) - 1,
        "MAX(seq) of the run"
    );
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    assert!(
        rt.take_remote_decisions().is_empty(),
        "one decision per tail"
    );
    let verdict = far.decide_remote(&first).await;
    assert_eq!(verdict.worker_id, "decider");
    assert!(rt.apply_remote_decision(verdict).await.unwrap());

    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(3)),
        "{state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("bumped_flow", bumped_flow_info().handler, history).await;
}

// A signal reaches the driver while the decision is out. The verdict read
// another tail, so the driver discards it and publishes a fresh decision.
// The run then sees the signal. A replay of a verdict after its apply is
// discarded too: the tail moved.
#[tokio::test]
async fn a_remote_decision_on_a_stale_tail_is_discarded_and_runs_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "tail_flow", Value::Null);

    let stale = published(&mut rt, exec).await;
    let late = far.decide_remote(&stale).await;
    rt.send_signal(exec, "go", json!(1)).unwrap();
    let before = stored(&path, exec);
    assert!(
        !rt.apply_remote_decision(late).await.unwrap(),
        "a verdict on a stale tail changes nothing"
    );
    assert_eq!(stored(&path, exec), before);
    assert_eq!(run_state(&path, exec), "RUNNING");

    let fresh = published(&mut rt, exec).await;
    assert_ne!(fresh.decision_id, stale.decision_id);
    assert_eq!(fresh.ingest.len(), 1, "the signal is in the fresh decision");
    let verdict: RemoteVerdict = far.decide_remote(&fresh).await;
    let again = verdict.clone();
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let outcome = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(outcome, RunState::Completed(ref v) if v == &json!("signalled")),
        "{outcome:?}"
    );
    let after = stored(&path, exec);
    assert!(
        !rt.apply_remote_decision(again).await.unwrap(),
        "an applied verdict never applies twice"
    );
    assert_eq!(stored(&path, exec), after);
    let history = rt.load_history(exec).unwrap();
    assert_replays("tail_flow", tail_flow_info().handler, history).await;
}

// The slot moves while the decision is out. The settle of the verdict
// meets the commit hook, so nothing lands and the runtime stays fenced.
#[tokio::test]
async fn a_remote_decision_is_fenced_by_the_commit_hook_after_a_lost_slot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.db");
    let fence = Arc::new(Switch(AtomicBool::new(true)));
    let opened =
        SqliteRuntime::open_fenced(&path, Arc::clone(&fence) as Arc<dyn WriteFence>).unwrap();
    let mut rt = driver_on(opened);
    let mut far = decider();
    let exec = start_far(&mut rt, "tail_flow", Value::Null);
    let decision = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&decision).await;
    let before = stored(&path, exec);

    fence.0.store(false, Ordering::Release);
    let error = rt.apply_remote_decision(verdict).await.unwrap_err();
    assert!(matches!(error, SqliteError::Fenced { .. }), "{error}");
    assert!(rt.is_fenced());
    assert_eq!(stored(&path, exec), before, "no event lands");
    assert_eq!(run_state(&path, exec), "RUNNING");
}

// A run of a served queue never goes to the market, and a runtime with no
// decision market decides each run, as before.
#[tokio::test]
async fn a_served_run_and_a_runtime_with_no_market_decide_inline() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = driver_on(SqliteRuntime::open(dir.path().join("s.db")).unwrap());
    let served = rt.start_workflow("tail_flow", Value::Null).unwrap();
    let state = rt.run_until_blocked(served).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert!(rt.take_remote_decisions().is_empty());

    let mut plain = SqliteRuntime::open_in_memory().unwrap();
    register(&mut plain);
    let exec = start_far(&mut plain, "tail_flow", Value::Null);
    let state = plain.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
}

// A terminate closes the run while its decision is out. The driver stops
// advertising the decision, so the market sync deletes its row with the
// input and the history. The late verdict changes nothing. Twin of the
// Postgres terminate, which fails the open workflow task of the run.
#[tokio::test]
async fn a_closed_run_forgets_its_outstanding_decision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "tail_flow", Value::Null);
    let decision = published(&mut rt, exec).await;
    assert_eq!(rt.remote_decisions_running().unwrap().len(), 1);
    let verdict = far.decide_remote(&decision).await;

    rt.terminate(exec, "stop").unwrap();
    assert!(
        rt.remote_decisions_running().unwrap().is_empty(),
        "a closed run advertises no decision"
    );
    assert!(rt.take_remote_decisions().is_empty());
    assert!(
        !rt.return_remote_decision(&decision.key()),
        "a returned claim of a closed run publishes nothing"
    );
    let before = stored(&path, exec);
    assert!(!rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(stored(&path, exec), before);
    assert_eq!(run_state(&path, exec), "TERMINATED");
}

// The driver does not register the local activity of the run. The decider
// runs its body, as a Postgres worker of a compatible build runs a local
// activity inline. The driver appends the recorded outcome and never needs
// the type.
#[tokio::test]
async fn a_remote_local_activity_runs_on_the_decider_and_its_outcome_settles() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("l.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "local_flow", json!(2));
    let before = TRIPLES.load(Ordering::SeqCst);

    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(6)),
        "{state:?}"
    );
    assert_eq!(TRIPLES.load(Ordering::SeqCst), before + 1, "one body ran");
    let history = rt.load_history(exec).unwrap();
    assert!(
        history.iter().any(
            |event| matches!(event, WorkflowEvent::LocalActivityCompleted { output, .. }
                if output == &json!(6))
        ),
        "{history:?}"
    );
    assert_replays("local_flow", local_flow_info().handler, history).await;
}

// The driver does not register the activity of the run. The verdict
// carries the defaults that the decider resolves, so the task is frozen at
// its schedule and the market gets it. Twin of a Postgres worker that
// resolves the defaults from its own registry.
#[tokio::test]
async fn an_activity_only_the_decider_registers_is_published_and_runs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "far_flow", json!(1));

    let first = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&first).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let tasks = rt.publish_remote_tasks(8).unwrap();
    assert_eq!(tasks.len(), 1, "the frozen task goes to the market");
    let task = &tasks[0];
    assert_eq!(task.name, "far_bump");
    assert_eq!(task.queue, FAR);
    assert_eq!(
        task.max_attempts, 4,
        "the declared retry policy of the decider"
    );
    assert_eq!(task.start_to_close_ms, Some(7_000));
    let result = RemoteResult {
        task_id: task.task_id.clone(),
        attempt: task.attempt,
        reclaims: task.reclaims,
        worker_id: "decider".to_owned(),
        outcome: Ok(json!(11)),
        heartbeat: None,
        elapsed_ms: 1,
        silent: false,
        llm_calls: Vec::new(),
        short_circuit: false,
        deferred_until: None,
        staged_writes: Vec::new(),
        result_cap: None,
        past_publish_close: false,
        served_build: String::new(),
    };
    assert!(rt.apply_remote_result(&result).await.unwrap());

    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(11)),
        "{state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("far_flow", far_flow_info().handler, history).await;
}

// A run that waits for a signal gets one decision. The settle appends
// nothing, so the driver parks the run and publishes nothing more until a
// signal arrives. A Postgres run that waits creates no workflow task until
// a new event arrives.
#[tokio::test]
async fn an_idle_remote_decided_workflow_publishes_at_most_one_decision_until_a_signal_arrives() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("i.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "idle_flow", Value::Null);

    let first = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&first).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let parked = stored(&path, exec);
    for _ in 0..3 {
        rt.run_until_blocked(exec).await.unwrap();
        assert!(
            rt.take_remote_decisions().is_empty(),
            "a parked run publishes no decision"
        );
    }
    assert_eq!(stored(&path, exec), parked);

    rt.send_signal(exec, "go", json!("hi")).unwrap();
    let woken = published(&mut rt, exec).await;
    assert_eq!(woken.ingest.len(), 1, "the signal is in the decision");
    let verdict = far.decide_remote(&woken).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!("hi")),
        "{state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("idle_flow", idle_flow_info().handler, history).await;
}

// The decision waits five seconds in the market. The timer counts from
// the settle, so it fires after its full ten seconds. A Postgres commit
// anchors a timer at `NOW()` too.
#[tokio::test]
async fn a_timer_scheduled_after_a_queue_wait_fires_at_its_full_duration() {
    const T0: i64 = 1_700_000_000_000;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("n.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let clock = clock_on(&mut rt, T0);
    let mut far = decider();
    let exec = start_far(&mut rt, "nap_flow", Value::Null);

    let decision = published(&mut rt, exec).await;
    clock.store(T0 + 5_000, Ordering::SeqCst);
    let verdict = far.decide_remote(&decision).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let raw = rusqlite::Connection::open(&path).unwrap();
    let fire_at: i64 = raw
        .query_row(
            "SELECT fire_at FROM harvest_timers WHERE exec_id = ?1",
            [exec.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(fire_at, T0 + 15_000, "ten seconds after the settle");

    clock.store(T0 + 12_000, Ordering::SeqCst);
    for _ in 0..4 {
        rt.run_until_blocked(exec).await.unwrap();
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            rt.apply_remote_decision(verdict).await.unwrap();
        }
    }
    assert_eq!(run_state(&path, exec), "RUNNING", "the timer is not due");
    clock.store(T0 + 15_000, Ordering::SeqCst);
    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!("woke")),
        "{state:?}"
    );
}

// A signal reaches the driver while a decision that runs a local activity
// is out. The driver publishes no second decision, so no second process
// runs the body at the same time. The verdict settles with the attempts,
// and the signal waits for the next decision. A Postgres worker also holds
// one workflow task per run, and a signal that arrives during it goes to
// the next task.
#[tokio::test]
async fn a_signal_while_a_local_decision_is_out_neither_supersedes_it_nor_runs_the_body_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ls.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "local_then_go_flow", json!(2));
    let before = QUADS_SIGNAL.load(Ordering::SeqCst);

    let out = admitted(&mut rt, &mut far, exec).await;
    rt.send_signal(exec, "go", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    assert!(
        rt.take_remote_decisions().is_empty(),
        "an outstanding decision is never superseded"
    );
    assert_eq!(rt.remote_decisions_running().unwrap().len(), 1);
    let verdict = far.decide_remote(&out).await;
    assert!(
        rt.apply_remote_decision(verdict).await.unwrap(),
        "the attempts of the local activity settle"
    );

    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!([8, 1])),
        "{state:?}"
    );
    assert_eq!(
        QUADS_SIGNAL.load(Ordering::SeqCst),
        before + 1,
        "one body ran"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays(
        "local_then_go_flow",
        local_then_go_flow_info().handler,
        history,
    )
    .await;
}

// An operator pauses the run while a decision that runs a local activity
// is out. The verdict waits for the resume, then settles with its
// attempts. The decision keeps waiting in the pause, so the market gives
// the same verdict again. The body runs once. A Postgres worker keeps the
// local activity of a paused task too, and replay skips the pause events.
#[tokio::test]
async fn a_pause_while_a_local_decision_is_out_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lp.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "local_pause_flow", json!(2));
    let before = QUADS_PAUSE.load(Ordering::SeqCst);

    let out = admitted(&mut rt, &mut far, exec).await;
    let verdict = far.decide_remote(&out).await;
    rt.pause_workflow(exec, None, "oncall").unwrap();
    let paused = stored(&path, exec);
    assert!(
        !rt.apply_remote_decision(verdict.clone()).await.unwrap(),
        "a paused run settles nothing"
    );
    assert!(rt.remote_decision_waits(&verdict.decision_id));
    assert_eq!(stored(&path, exec), paused, "no event lands in the pause");
    assert_eq!(run_state(&path, exec), "PAUSED");
    rt.resume_workflow(exec, "oncall").unwrap();
    assert!(
        rt.apply_remote_decision(verdict).await.unwrap(),
        "the verdict settles after the resume"
    );

    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(8)),
        "{state:?}"
    );
    assert_eq!(
        QUADS_PAUSE.load(Ordering::SeqCst),
        before + 1,
        "one body ran"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("local_pause_flow", local_pause_flow_info().handler, history).await;
}

// An operator holds the queue of the run while a decision that runs a
// local activity is out. A hold holds the decision cycles of the run, so
// the verdict waits for the resume, as the verdict of a paused run waits.
// The body runs once. A Postgres hold holds the workflow task of the run.
#[tokio::test]
async fn a_queue_hold_while_a_local_decision_is_out_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lh.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "local_hold_flow", json!(2));
    let before = QUADS_HOLD.load(Ordering::SeqCst);

    let out = admitted(&mut rt, &mut far, exec).await;
    let verdict = far.decide_remote(&out).await;
    rt.pause_queue(FAR, "decider outage", "oncall").unwrap();
    let held = stored(&path, exec);
    assert!(
        !rt.apply_remote_decision(verdict.clone()).await.unwrap(),
        "a run on a held queue settles nothing"
    );
    assert!(rt.remote_decision_waits(&verdict.decision_id));
    assert_eq!(stored(&path, exec), held, "no event lands in the hold");
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::QueueHeld(queue) if queue == FAR),
        "{state:?}"
    );
    assert!(
        rt.take_remote_decisions().is_empty(),
        "a held run publishes nothing"
    );
    rt.resume_queue(FAR, "oncall").unwrap();
    assert!(
        rt.apply_remote_decision(verdict).await.unwrap(),
        "the verdict settles after the resume"
    );

    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(8)),
        "{state:?}"
    );
    assert_eq!(
        QUADS_HOLD.load(Ordering::SeqCst),
        before + 1,
        "one body ran"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("local_hold_flow", local_hold_flow_info().handler, history).await;
}

// A decider claims the decision of an unkeyed run that carries an admitted
// local body. Then an operator holds the queue of the run. Such a claim
// waits for its admission, and the driver grants none in the hold. So no
// body runs in the hold. The driver keeps the decision until the claim goes
// back to `PENDING` and the market withdraws its row. After the resume the
// run publishes again, and the body runs once. Postgres twin:
// `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.
#[tokio::test]
async fn a_queue_hold_refuses_the_admission_of_a_claimed_body_decision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lg.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "local_gate_flow", json!(3));
    let before = QUADS_GATE.load(Ordering::SeqCst);

    let claimed = admitted(&mut rt, &mut far, exec).await;
    rt.pause_queue(FAR, "decider outage", "oncall").unwrap();
    assert_eq!(
        rt.admit_remote_decision(&claimed.key()).unwrap(),
        DecisionAdmit::Held,
        "a hold grants no admission to a body"
    );
    assert!(
        rt.remote_decision_waits(&claimed.decision_id),
        "a claim that may have run its body keeps its decision"
    );
    assert!(
        rt.withdraw_held_decision(&claimed.key()),
        "the market withdraws the row once the claim goes back"
    );
    assert!(!rt.remote_decision_waits(&claimed.decision_id));
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::QueueHeld(queue) if queue == FAR),
        "{state:?}"
    );
    assert!(
        rt.take_remote_decisions().is_empty(),
        "a held run publishes nothing"
    );
    assert_eq!(QUADS_GATE.load(Ordering::SeqCst), before, "no body ran");

    rt.resume_queue(FAR, "oncall").unwrap();
    let again = published(&mut rt, exec).await;
    assert_eq!(again.admitted_local, claimed.admitted_local);
    assert_eq!(
        rt.admit_remote_decision(&again.key()).unwrap(),
        DecisionAdmit::Admitted
    );
    let verdict = far.decide_remote(&again).await;
    assert!(verdict.cycle.ran_a_local_body(), "{verdict:?}");
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(12)),
        "{state:?}"
    );
    assert_eq!(
        QUADS_GATE.load(Ordering::SeqCst),
        before + 1,
        "one body ran"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("local_gate_flow", local_gate_flow_info().handler, history).await;
}

// A drive publishes a decision, and an operator holds the queue of its run
// before the market takes it. No decider can hold that decision, so the
// hold withdraws it. After the resume the run publishes again. Postgres
// twin: `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.
#[tokio::test]
async fn a_queue_hold_withdraws_an_unpublished_decision() {
    let mut rt = driver_on(SqliteRuntime::open_in_memory().unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "bumped_flow", json!(1));
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");

    rt.pause_queue(FAR, "decider outage", "oncall").unwrap();
    assert!(
        rt.take_remote_decisions().is_empty(),
        "the hold withdraws the unpublished decision"
    );
    assert_eq!(
        rt.remote_decisions_running().unwrap(),
        [] as [RemoteRunning; 0],
        "no decision waits"
    );

    rt.resume_queue(FAR, "oncall").unwrap();
    let again = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&again).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(3)),
        "{state:?}"
    );
}

/// The count of the bodies of [`fork_probe`] that ran.
static FORK_PROBES: AtomicU32 = AtomicU32::new(0);

/// A local activity that only the decider registers, with its own counter.
#[activity(local = true)]
async fn fork_probe(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    FORK_PROBES.fetch_add(1, Ordering::SeqCst);
    Ok(n)
}

/// Runs [`fork_probe`] only when the input asks for it.
#[workflow]
async fn fork_probe_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["local"] == json!(true) {
        let _: i64 = ctx
            .execute_local_activity(&fork_probe_info(), 1)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(json!("done"))
}

/// A local activity that never returns. Its own budget of three seconds
/// ends it, past the one second chain cap of its flows.
#[activity(local = true, start_to_close = "3s")]
async fn hung_locally(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    std::future::pending::<()>().await;
    Ok(0)
}

/// Awaits a hung local activity under a one-second chain cap and no run
/// timeout.
#[workflow(chain_execution_timeout = "1s")]
async fn chain_hung_local_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&hung_locally_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Awaits a hung local activity. The chain cap ends before the run timeout.
#[workflow(execution_timeout = "1h", chain_execution_timeout = "1s")]
async fn chain_first_local_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&hung_locally_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The runs of [`late_locally`]. Only one test runs it.
static LATE_LOCAL_RUNS: AtomicU32 = AtomicU32::new(0);

/// A local activity that answers at once, and counts its runs.
#[activity(local = true)]
async fn late_locally(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    LATE_LOCAL_RUNS.fetch_add(1, Ordering::SeqCst);
    Ok(n)
}

/// Awaits [`late_locally`] under a one-second chain cap and no run timeout.
#[workflow(chain_execution_timeout = "1s")]
async fn chain_late_local_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&late_locally_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The stored error of `exec`, read on a raw connection.
fn run_error(path: &Path, exec: ExecutionId) -> Option<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT error FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
}

// A recorded fork that takes a new local-activity branch fails before the
// body runs, also when another process decides it. The decider applies the
// refusal to the history of the decision. Twin of
// `recorded_fork_fails_before_a_local_activity`.
#[tokio::test]
async fn a_remote_recorded_fork_fails_before_its_local_activity_runs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rf.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    rt.register_workflow(&fork_probe_flow_info());
    let mut far = decider();
    far.register_workflow(&fork_probe_flow_info());
    far.register_activity(&fork_probe_info());
    let source = rt
        .start_workflow("fork_probe_flow", json!({ "local": false }))
        .unwrap();
    let state = rt.run_until_blocked(source).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    // The fork runs on `far`, so the driver publishes its decision.
    let request = autumn_harvest::fork_plan::WorkflowForkRequest {
        reason: "what-if".to_owned(),
        operator_id: "tester".to_owned(),
        effects: autumn_harvest::event::ForkEffects::Recorded,
        input: Some(json!({ "local": true })),
        ..autumn_harvest::fork_plan::WorkflowForkRequest::default()
    };
    let forked = rt.fork(source, request).unwrap().new_exec_id;
    rt.set_served_queues(Some(vec!["elsewhere".to_owned()]));
    let before = FORK_PROBES.load(Ordering::SeqCst);
    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let mut decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    let verdict = far.decide_remote(&decisions.remove(0)).await;
    assert_eq!(
        FORK_PROBES.load(Ordering::SeqCst),
        before,
        "the decider never runs the body"
    );
    assert!(
        verdict
            .cycle
            .local
            .as_ref()
            .is_none_or(|local| local.attempts.is_empty()),
        "the verdict records no attempt: {:?}",
        verdict.cycle.local
    );
    rt.apply_remote_decision(verdict).await.unwrap();

    let state = rt.run_until_blocked(forked).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(FORK_PROBES.load(Ordering::SeqCst), before);
    assert_eq!(
        run_error(&path, forked).as_deref(),
        Some(
            "invalid configuration: recorded fork refused RunLocalActivity: recorded mode \
             cannot serve it, so fork with effects = live to run it"
        )
    );
    let history = rt.load_history(forked).unwrap();
    assert!(
        !history.iter().any(|event| matches!(
            event,
            WorkflowEvent::LocalActivityScheduled { .. }
                | WorkflowEvent::LocalActivityCompleted { .. }
                | WorkflowEvent::LocalActivityFailed { .. }
        )),
        "{history:?}"
    );
    assert_replays("fork_probe_flow", fork_probe_flow_info().handler, history).await;
}

// A decider of an older build claims the decision of an unkeyed run that
// carries an admitted local body. It reads no body admission, so it runs the
// body at once. Then an operator holds the queue of the run. The driver
// cannot tell that claim from one that waits, so it keeps the decision and
// grants no admission. The verdict of the older decider then waits for the
// release, as the verdict of a paused run waits, and the body runs once. Postgres twin:
// `a_queue_pause_holds_the_workflow_tasks_of_the_queue`. A workflow task
// claimed before the pause completes there too.
#[tokio::test]
async fn a_queue_hold_keeps_the_body_claim_of_an_older_decider() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("older-decider.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "local_older_flow", json!(5));
    let before = QUADS_OLDER.load(Ordering::SeqCst);

    let claimed = admitted(&mut rt, &mut far, exec).await;
    assert!(claimed.needs_admission(), "{claimed:?}");
    let verdict = far.decide_remote(&claimed).await;
    assert!(verdict.cycle.ran_a_local_body(), "{verdict:?}");
    assert_eq!(QUADS_OLDER.load(Ordering::SeqCst), before + 1);

    rt.pause_queue(FAR, "decider outage", "oncall").unwrap();
    assert_eq!(
        rt.admit_remote_decision(&claimed.key()).unwrap(),
        DecisionAdmit::Held,
        "the driver keeps a claim that may have run its body"
    );
    assert!(rt.remote_decision_waits(&claimed.decision_id));
    assert!(
        !rt.apply_remote_decision(verdict.clone()).await.unwrap(),
        "a verdict whose body ran waits for the release"
    );
    assert!(
        rt.remote_decision_waits(&claimed.decision_id),
        "the held verdict keeps its decision"
    );

    rt.resume_queue(FAR, "oncall").unwrap();
    assert!(
        rt.apply_remote_decision(verdict).await.unwrap(),
        "the verdict of the older decider settles after the release"
    );
    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(20)),
        "{state:?}"
    );
    assert_eq!(
        QUADS_OLDER.load(Ordering::SeqCst),
        before + 1,
        "the body runs once"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("local_older_flow", local_older_flow_info().handler, history).await;
}

/// Drive `info` on `far` on the real clock. The chain deadline is the
/// first deadline of the run, and it passes while the local body runs.
///
/// The decider cannot see a pause, so the deadline that the decision froze
/// does not bound the body. The own attempt budget of the activity ends
/// it, as a Postgres worker bounds a local body. Assert that the decider
/// keeps the attempt. Assert that the driver ends the run as a chain
/// timeout at the settle, and that no result of the attempt lands.
///
/// The test bound is shorter than the local cap. So a decider that ignores
/// the own attempt budget fails here and does not hang.
async fn assert_the_chain_deadline_ends_a_run_past_the_remote_attempt(info: &WorkflowInfo) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ch.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    rt.register_workflow(info);
    let mut far = decider();
    far.register_workflow(info);
    far.register_activity(&hung_locally_info());
    let exec = start_far(&mut rt, info.name, json!(1));

    let decision = admitted(&mut rt, &mut far, exec).await;
    let deadline = decision.attempt_deadline().expect("the chain deadline");
    let verdict = tokio::time::timeout(Duration::from_secs(10), far.decide_remote(&decision))
        .await
        .expect("the own attempt budget must end the remote attempt");
    assert!(
        Timestamp::now().as_millisecond() > deadline,
        "the body outlives the chain deadline"
    );
    let local = verdict.cycle.local.as_ref().expect("the local activity");
    let own_budget = Err("local activity 'hung_locally' timed out after 3s".to_owned());
    assert!(
        matches!(
            local.attempts.as_slice(),
            [ended] if ended.attempt == 1 && ended.result == own_budget && !ended.deadline_cut
        ),
        "the own attempt budget ends the body: {local:?}"
    );
    assert!(verdict.cycle.ran_a_local_body(), "{verdict:?}");
    rt.apply_remote_decision(verdict).await.unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    let expected = autumn_harvest::HarvestError::Timeout {
        timeout_type: autumn_harvest::TimeoutType::WorkflowChain,
        task_name: info.name.to_owned(),
    }
    .to_string();
    assert!(
        matches!(state, RunState::TimedOut(ref error) if error == &expected),
        "expected the timeout {expected:?}, got {state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert!(
        !history.iter().any(|event| matches!(
            event,
            WorkflowEvent::LocalActivityFailed { .. }
                | WorkflowEvent::LocalActivityCompleted { .. }
        )),
        "a late attempt records no result:\n{history:?}"
    );
    assert_replays(info.name, info.handler, history).await;
}

// The chain deadline ends a run with no run timeout past its remote local
// attempt. The inline twin, which cuts the body at the deadline, is
// `the_chain_deadline_bounds_a_local_activity_attempt`.
#[tokio::test]
async fn the_chain_deadline_ends_a_run_past_a_remote_local_attempt() {
    assert_the_chain_deadline_ends_a_run_past_the_remote_attempt(&chain_hung_local_flow_info())
        .await;
}

// An earlier chain deadline ends a run past its remote local attempt, not
// the later run deadline. The inline twin is
// `an_earlier_chain_deadline_bounds_a_local_attempt`.
#[tokio::test]
async fn an_earlier_chain_deadline_ends_a_run_past_a_remote_local_attempt() {
    assert_the_chain_deadline_ends_a_run_past_the_remote_attempt(&chain_first_local_flow_info())
        .await;
}

// A decider can read the admission of its claim after the first deadline
// of the run. Its local body then never starts, as no inline attempt
// starts past that deadline. The driver ends the run as a chain timeout.
// Twin of `claim_run_deadline_tests::chain_deadline_also_stops_the_claim`.
#[tokio::test]
async fn a_decision_decided_past_the_chain_deadline_starts_no_local_body() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    rt.register_workflow(&chain_late_local_flow_info());
    let mut far = decider();
    far.register_workflow(&chain_late_local_flow_info());
    far.register_activity(&late_locally_info());
    let exec = start_far(&mut rt, "chain_late_local_flow", json!(1));

    let decision = admitted(&mut rt, &mut far, exec).await;
    let deadline = decision.attempt_deadline().expect("the chain deadline");
    while Timestamp::now().as_millisecond() <= deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let verdict = far.decide_remote(&decision).await;
    assert_eq!(LATE_LOCAL_RUNS.load(Ordering::SeqCst), 0, "no body ran");
    assert!(
        verdict
            .cycle
            .local
            .as_ref()
            .is_some_and(|local| local.attempts.is_empty()),
        "a late decision records no attempt: {:?}",
        verdict.cycle.local
    );
    rt.apply_remote_decision(verdict).await.unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    let expected = autumn_harvest::HarvestError::Timeout {
        timeout_type: autumn_harvest::TimeoutType::WorkflowChain,
        task_name: "chain_late_local_flow".to_owned(),
    }
    .to_string();
    assert!(
        matches!(state, RunState::TimedOut(ref error) if error == &expected),
        "expected the timeout {expected:?}, got {state:?}"
    );
    assert_eq!(LATE_LOCAL_RUNS.load(Ordering::SeqCst), 0, "no body ran");
}

/// The result of a remote attempt of `task` with `outcome`.
fn remote_result(task: &autumn_harvest_sqlite::RemoteTask, outcome: Value) -> RemoteResult {
    RemoteResult {
        task_id: task.task_id.clone(),
        attempt: task.attempt,
        reclaims: task.reclaims,
        worker_id: "decider".to_owned(),
        outcome: Ok(outcome),
        heartbeat: None,
        elapsed_ms: 1,
        silent: false,
        llm_calls: Vec::new(),
        short_circuit: false,
        deferred_until: None,
        staged_writes: Vec::new(),
        result_cap: None,
        past_publish_close: false,
        served_build: String::new(),
    }
}

// The driver does not register the rate-limited activity. The verdict
// carries the rate and the burst that the decider declares. So the
// schedule adds the bucket with them, and the admission of each remote
// start takes a token from it. Twin of a Postgres worker that registers
// the bucket of each activity that it registers.
#[tokio::test]
async fn a_rate_limit_only_the_decider_declares_bounds_the_remote_starts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let _clock = clock_on(&mut rt, 1_000_000);
    let mut far = decider();
    let first = start_far(&mut rt, "far_paced_flow", json!(1));
    let second = start_far(&mut rt, "far_paced_flow", json!(2));
    for exec in [first, second] {
        let decision = published(&mut rt, exec).await;
        let verdict = far.decide_remote(&decision).await;
        assert!(rt.apply_remote_decision(verdict).await.unwrap());
    }

    let raw = rusqlite::Connection::open(&path).unwrap();
    let bucket: (f64, f64, f64) = raw
        .query_row(
            "SELECT refill_rate, burst, tokens FROM harvest_rate_limit_buckets \
             WHERE bucket_key = 'far_paced'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("the schedule adds the bucket of the decider");
    assert_eq!(
        bucket,
        (0.25, 1.0, 1.0),
        "the rate and burst of the decider"
    );

    let tasks = rt.publish_remote_tasks(8).unwrap();
    assert_eq!(tasks.len(), 2, "the publish takes no token: {tasks:?}");
    assert!(
        matches!(
            rt.admit_remote_start(&tasks[0].key(), "").unwrap(),
            autumn_harvest_sqlite::RemoteAdmit::Admitted(_)
        ),
        "the first start takes the one token"
    );
    assert_eq!(
        rt.admit_remote_start(&tasks[1].key(), "").unwrap(),
        autumn_harvest_sqlite::RemoteAdmit::Withdrawn,
        "no token is left for the second start"
    );
}

/// The text of the doc at `path`, from the root of the repository, with its
/// whitespace collapsed.
fn repo_doc(path: &str) -> String {
    let full = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path);
    let doc = std::fs::read_to_string(&full)
        .unwrap_or_else(|err| panic!("read {}: {err}", full.display()));
    doc.split_whitespace().collect::<Vec<_>>().join(" ")
}

// The verdict carries the rate of the decider, so the gap lists must not
// say that only a registered activity adds its bucket. A verdict of an
// older decider carries no rate, and its start fails closed. Each SQLite
// page states that rule, and none says that the start takes no token.
#[test]
fn the_docs_state_that_a_start_of_an_older_decider_fails_closed() {
    for path in ["docs/sqlite-plugin.md", "docs/sqlite-backend.md"] {
        let flat = repo_doc(path)
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        for stale in [
            "Only an activity that the driver registers adds its rate limit bucket",
            "so each remote start of it takes no token",
            "a child start of a remote cycle still reads the registry",
        ] {
            assert!(!flat.contains(stale), "{path} still says: {stale}");
        }
        for needle in [
            "A verdict of an older decider carries no rate.",
            "A start whose bucket is missing and whose rate is unknown fails closed, as on \
             Postgres.",
        ] {
            assert!(flat.contains(needle), "{path} does not say: {needle}");
        }
    }
}

// The driver does not register the activity, which raises its result cap
// to 8 MiB. The verdict carries the cap, and the task row stores it. So a
// 3 MiB result completes after a reopen of the driver. Twin of
// `dispatch_payload_caps`, where the registered cap raises the default.
#[tokio::test]
async fn a_result_cap_only_the_decider_declares_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("b.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "far_big_flow", json!(1));
    let first = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&first).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    drop(rt);

    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let tasks = rt.publish_remote_tasks(8).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    assert!(matches!(
        rt.admit_remote_start(&tasks[0].key(), "").unwrap(),
        autumn_harvest_sqlite::RemoteAdmit::Admitted(_)
    ));
    let big = "x".repeat(3 * 1024 * 1024);
    assert!(
        rt.apply_remote_result(&remote_result(&tasks[0], json!(big)))
            .await
            .unwrap()
    );

    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(3 * 1024 * 1024)),
        "the declared cap of the decider admits the result: {state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("far_big_flow", far_big_flow_info().handler, history).await;
}

// A decider of an older build sends frozen defaults with no rate and no
// result cap. Its verdict still parses, so a rolling upgrade settles it.
#[tokio::test]
async fn a_verdict_of_an_older_decider_still_parses() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = driver_on(SqliteRuntime::open(dir.path().join("o.db")).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "far_paced_flow", json!(1));
    let decision = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&decision).await;
    let frozen = &verdict.cycle.frozen[0];
    assert!(frozen.rate_limit.is_some(), "{frozen:?}");

    let mut old = serde_json::to_value(&verdict).unwrap();
    for entry in old["cycle"]["frozen"].as_array_mut().unwrap() {
        let entry = entry.as_object_mut().unwrap();
        entry.remove("rate_limit");
        entry.remove("max_result_bytes");
    }
    let old: RemoteVerdict = serde_json::from_value(old).unwrap();
    assert_eq!(old.cycle.frozen[0].rate_limit, None);
    assert_eq!(old.cycle.frozen[0].max_result_bytes, None);
    assert!(rt.apply_remote_decision(old).await.unwrap());
}
