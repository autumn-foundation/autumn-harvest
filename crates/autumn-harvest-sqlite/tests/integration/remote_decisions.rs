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
    RemoteDecision, RemoteResult, RemoteVerdict, RunState, SqliteError, SqliteRuntime, StartOptions,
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

    let out = published(&mut rt, exec).await;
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
// attempts. The body runs once. A Postgres worker keeps the local activity
// of a paused task too, and replay skips the pause events.
#[tokio::test]
async fn a_pause_while_a_local_decision_is_out_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lp.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "local_pause_flow", json!(2));
    let before = QUADS_PAUSE.load(Ordering::SeqCst);

    let out = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&out).await;
    rt.pause_workflow(exec, None, "oncall").unwrap();
    let paused = stored(&path, exec);
    assert!(
        !rt.apply_remote_decision(verdict).await.unwrap(),
        "a paused run settles nothing"
    );
    assert_eq!(stored(&path, exec), paused, "no event lands in the pause");
    assert_eq!(run_state(&path, exec), "PAUSED");
    rt.resume_workflow(exec, "oncall").unwrap();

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
