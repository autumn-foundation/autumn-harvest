//! A foreign event that lands while a decision with a local activity is out.
//!
//! A decision of a run of an unserved queue reads the stored history. The
//! driver commits the batch, and the serving process of the next decision
//! runs the body of the local activity. Meanwhile another writer can append
//! to the run: an update, a remote activity result, a child result, an
//! external outcome, an operator action. The verdict then reports a body
//! that ran on a tail that moved.
//!
//! Each test makes one such writer append before the verdict settles. The
//! local body must run exactly once, and the history must replay with
//! `ReplaySucceeded` on the core.
//!
//! A local activity never shares a batch with a durable await, as on
//! Postgres. An external activity must be alone in its batch. So an await
//! outcome or an external completion cannot land while a local decision is
//! out. The activity and child cases race. The settle of the scheduling
//! batch cancels the race losers before the body runs, as an inline cycle
//! does. So a result of a loser lands nothing.
#![allow(
    clippy::used_underscore_binding,
    reason = "the workflow macro reads the unused input of a body"
)]
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{
    FleetOccupancy, RemoteAdmit, RemoteDecision, RemoteResult, RunState, SlotFileOccupancy,
    SqliteError, SqliteRuntime, StartOptions,
};
use jiff::Timestamp;
use serde_json::{Value, json};

use super::dispatch_support::assert_replays;

/// The queue that only the decider serves.
const FAR: &str = "far";

/// The count of the local bodies that ran, by the key of each test.
static BODIES: Mutex<Option<HashMap<String, u32>>> = Mutex::new(None);

/// The count of the local bodies of `key` that ran.
fn bodies(key: &str) -> u32 {
    let guard = BODIES.lock().unwrap();
    guard
        .as_ref()
        .and_then(|counts| counts.get(key).copied())
        .unwrap_or(0)
}

/// A local activity that only the decider registers. It counts each body
/// that runs for `key`.
#[activity(local = true)]
async fn tally(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    *BODIES
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .entry(key.clone())
        .or_default() += 1;
    Ok(format!("ran:{key}"))
}

/// An activity of the `far` queue that only the decider registers.
#[activity(queue = "far")]
async fn far_echo(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`tally`] for `key`.
async fn tally_now(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.execute_local_activity(&tally_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// Waits for `go`, then runs [`tally`].
async fn go_then_tally(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    tally_now(ctx, key).await
}

/// Registers two update handlers, then waits for `go` and runs [`tally`].
#[workflow]
async fn update_tail_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.register_update_handler_no_validator("echo", |input: Value| async move { Ok(input) });
    ctx.register_update_handler_no_validator("refuse", |_input: Value| async move {
        Err::<Value, _>("refused".to_owned())
    });
    go_then_tally(ctx, key).await
}

/// Counts each `bump` update, waits for `go` and runs [`tally`]. A count
/// above zero then sleeps one second, so the branch shows in the commands.
#[workflow]
async fn bump_tail_flow(ctx: &WorkflowContext, key: String) -> Result<Value, String> {
    let bumps = Arc::new(AtomicI64::new(0));
    let seen = Arc::clone(&bumps);
    ctx.register_update_handler_no_validator("bump", move |_input: Value| {
        let seen = Arc::clone(&seen);
        async move { Ok(json!(seen.fetch_add(1, Ordering::SeqCst) + 1)) }
    });
    let ran = go_then_tally(ctx, key).await?;
    let count = bumps.load(Ordering::SeqCst);
    if count > 0 {
        ctx.timer("bumped", 1).await.map_err(|e| e.to_string())?;
    }
    Ok(json!([ran, count]))
}

/// Waits for `go`, runs [`tally`], then waits for `more`.
#[workflow]
async fn signal_tail_flow(ctx: &WorkflowContext, key: String) -> Result<Value, String> {
    let ran = go_then_tally(ctx, key).await?;
    let more: Value = ctx
        .wait_for_signal("more")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!([ran, more]))
}

/// Races [`far_echo`] against `go`, then runs [`tally`]. A local activity
/// never shares a batch with a durable await. So only a race leaves the
/// activity open while the local activity runs.
#[workflow]
async fn activity_tail_flow(ctx: &WorkflowContext, key: String) -> Result<Value, String> {
    let winner = ctx
        .race()
        .activity_raw("far_echo", json!(7), FAR)
        .signal("go")
        .run()
        .await
        .map_err(|e| e.to_string())?;
    let ran = tally_now(ctx, key).await?;
    Ok(json!([winner.index, ran]))
}

/// Races a five second timer against `go`, then runs [`tally`].
#[workflow]
async fn timer_tail_flow(ctx: &WorkflowContext, key: String) -> Result<Value, String> {
    let winner = ctx
        .race()
        .timer(Duration::from_secs(5))
        .signal("go")
        .run()
        .await
        .map_err(|e| e.to_string())?;
    let ran = tally_now(ctx, key).await?;
    Ok(json!([winner.index, ran]))
}

/// Waits for `done` and returns its payload.
#[workflow]
async fn done_flow(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("done").await.map_err(|e| e.to_string())
}

/// Races a [`done_flow`] child against `go`, then runs [`tally`].
#[workflow]
async fn child_tail_flow(ctx: &WorkflowContext, key: String) -> Result<Value, String> {
    let winner = ctx
        .race()
        .child_workflow_raw("done_flow", json!(null))
        .signal("go")
        .run()
        .await
        .map_err(|e| e.to_string())?;
    let ran = tally_now(ctx, key).await?;
    Ok(json!([winner.index, ran]))
}

/// Waits for `go`, runs [`tally`], then waits for `never`. A cancel ends it.
#[workflow]
async fn cancel_tail_flow(ctx: &WorkflowContext, key: String) -> Result<Value, String> {
    go_then_tally(ctx, key).await?;
    ctx.wait_for_signal("never")
        .await
        .map_err(|e| e.to_string())
}

/// Signals the run `input.target` beside the `go` branch of `input.key`.
/// A failed signal reads as its error.
#[workflow]
async fn outbox_tail_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let target: ExecutionId = serde_json::from_value(input["target"].clone()).unwrap();
    let key = input["key"].as_str().unwrap_or_default().to_owned();
    let (sent, ran) = tokio::join!(
        ctx.signal_external_workflow(target, "go", json!(1)),
        go_then_tally(ctx, key),
    );
    let sent = sent.map_or_else(|e| e.to_string(), |()| "sent".to_owned());
    Ok(json!([sent, ran?]))
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&update_tail_flow_info());
    rt.register_workflow(&bump_tail_flow_info());
    rt.register_workflow(&signal_tail_flow_info());
    rt.register_workflow(&activity_tail_flow_info());
    rt.register_workflow(&timer_tail_flow_info());
    rt.register_workflow(&done_flow_info());
    rt.register_workflow(&child_tail_flow_info());
    rt.register_workflow(&cancel_tail_flow_info());
    rt.register_workflow(&outbox_tail_flow_info());
}

/// Serve `default` with the decision market on.
fn as_driver(mut rt: SqliteRuntime) -> SqliteRuntime {
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A serving process with no file of its own. Only it registers the
/// activities.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.register_activity(&tally_info());
    rt.register_activity(&far_echo_info());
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
    decision
}

/// Decide and settle the first decision of `exec`, which parks on `go`.
async fn park_on_go(rt: &mut SqliteRuntime, far: &mut SqliteRuntime, exec: ExecutionId) {
    let first = published(rt, exec).await;
    let verdict = far.decide_remote(&first).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
}

/// Send `go`, settle the decision that schedules the local activity, then
/// decide the next decision, which runs the body. The body runs here,
/// once. The verdict waits for its settle.
async fn decided_with_go(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
    key: &str,
) -> autumn_harvest_sqlite::RemoteVerdict {
    rt.send_signal(exec, "go", json!(1)).unwrap();
    // The first decision schedules the local activity, and no body runs.
    // The driver admits the body, and the next decision runs it.
    let scheduling = published(rt, exec).await;
    let verdict = far.decide_remote(&scheduling).await;
    assert_eq!(bodies(key), 0, "the batch commits first: {verdict:?}");
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let out = published(rt, exec).await;
    assert!(out.admitted_local.is_some(), "{out:?}");
    let verdict = far.decide_remote(&out).await;
    assert_eq!(bodies(key), 1, "the decider ran the body: {verdict:?}");
    assert!(verdict.cycle.ran_a_local_body(), "{verdict:?}");
    verdict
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

/// Settle `verdict` after the foreign event, then end the run. The body
/// ran once, and the history replays.
async fn settle_once_and_replay(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
    verdict: autumn_harvest_sqlite::RemoteVerdict,
    key: &str,
    workflow: WorkflowInfo,
) -> RunState {
    assert!(
        rt.apply_remote_decision(verdict).await.unwrap(),
        "the verdict keeps the attempts of the body that ran"
    );
    let state = decide_to_the_end(rt, far, exec).await;
    assert_eq!(bodies(key), 1, "one body ran: {state:?}");
    let history = rt.load_history(exec).unwrap();
    let completed = history
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::LocalActivityCompleted { .. }))
        .count();
    assert_eq!(completed, 1, "one local result: {history:#?}");
    assert_replays(workflow.name, workflow.handler, history).await;
    state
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

/// The one remote task of the file, admitted.
fn admitted_task(rt: &mut SqliteRuntime) -> autumn_harvest_sqlite::RemoteTask {
    let mut tasks = rt.publish_remote_tasks(8).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    let task = tasks.remove(0);
    assert!(
        matches!(
            rt.admit_remote_start(&task.key(), "").unwrap(),
            RemoteAdmit::Admitted(_)
        ),
        "the start is admitted"
    );
    task
}

// The driver admits an update and its result while the decision is out,
// and a second update that fails. The verdict settles after both. A
// Postgres update writes no event while a workflow task holds the run.
#[tokio::test]
async fn an_update_while_a_local_decision_is_out_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = as_driver(SqliteRuntime::open(dir.path().join("u.db")).unwrap());
    let mut far = decider();
    let key = "update";
    let exec = start_far(&mut rt, "update_tail_flow", json!(key));
    park_on_go(&mut rt, &mut far, exec).await;
    let verdict = decided_with_go(&mut rt, &mut far, exec, key).await;

    assert_eq!(rt.update(exec, "echo", json!(5)).await.unwrap(), json!(5));
    assert!(rt.update(exec, "refuse", json!(0)).await.is_err());
    let state = settle_once_and_replay(
        &mut rt,
        &mut far,
        exec,
        verdict,
        key,
        update_tail_flow_info(),
    )
    .await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!("ran:update")),
        "{state:?}"
    );
}

// The handler of an update changes the state that the body reads after
// `go`. The decision read no update, so its branch must hold on replay.
#[tokio::test]
async fn a_state_update_while_a_local_decision_is_out_replays_the_same_branch() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = as_driver(SqliteRuntime::open(dir.path().join("b.db")).unwrap());
    let mut far = decider();
    let key = "bump";
    let exec = start_far(&mut rt, "bump_tail_flow", json!(key));
    park_on_go(&mut rt, &mut far, exec).await;
    let verdict = decided_with_go(&mut rt, &mut far, exec, key).await;

    assert_eq!(
        rt.update(exec, "bump", json!(null)).await.unwrap(),
        json!(1)
    );
    let state =
        settle_once_and_replay(&mut rt, &mut far, exec, verdict, key, bump_tail_flow_info()).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(["ran:bump", 0])),
        "{state:?}"
    );
}

// A second signal arrives after the body ran. It waits for the next
// decision, as a Postgres signal waits for the next workflow task.
#[tokio::test]
async fn a_signal_after_the_body_ran_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = as_driver(SqliteRuntime::open(dir.path().join("s.db")).unwrap());
    let mut far = decider();
    let key = "signal";
    let exec = start_far(&mut rt, "signal_tail_flow", json!(key));
    park_on_go(&mut rt, &mut far, exec).await;
    let verdict = decided_with_go(&mut rt, &mut far, exec, key).await;

    rt.send_signal(exec, "more", json!(2)).unwrap();
    let state = settle_once_and_replay(
        &mut rt,
        &mut far,
        exec,
        verdict,
        key,
        signal_tail_flow_info(),
    )
    .await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(["ran:signal", 2])),
        "{state:?}"
    );
}

// A remote activity of the run completes while the decision is out. The
// settle of the scheduling batch cancelled that race loser before the body
// ran, as an inline cycle cancels it. So its result lands nothing, and the
// verdict of the body still settles once.
#[tokio::test]
async fn a_remote_activity_result_while_a_local_decision_is_out_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = as_driver(SqliteRuntime::open(dir.path().join("a.db")).unwrap());
    let mut far = decider();
    let key = "activity";
    let exec = start_far(&mut rt, "activity_tail_flow", json!(key));
    park_on_go(&mut rt, &mut far, exec).await;
    let task = admitted_task(&mut rt);
    let verdict = decided_with_go(&mut rt, &mut far, exec, key).await;

    assert!(
        !rt.apply_remote_result(&remote_result(&task, json!(7)))
            .await
            .unwrap(),
        "the loser was cancelled before the body ran"
    );
    let state = settle_once_and_replay(
        &mut rt,
        &mut far,
        exec,
        verdict,
        key,
        activity_tail_flow_info(),
    )
    .await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!([1, "ran:activity"])),
        "{state:?}"
    );
}

// An operator fails the remote activity while the decision is out. The
// settle of the scheduling batch cancelled that race loser before the body
// ran, as an inline cycle cancels it. So the failure is refused, and the
// verdict of the body still settles once.
#[tokio::test]
async fn an_operator_activity_failure_while_a_local_decision_is_out_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = as_driver(SqliteRuntime::open(dir.path().join("o.db")).unwrap());
    let mut far = decider();
    let key = "operator";
    let exec = start_far(&mut rt, "activity_tail_flow", json!(key));
    park_on_go(&mut rt, &mut far, exec).await;
    let task = admitted_task(&mut rt);
    let verdict = decided_with_go(&mut rt, &mut far, exec, key).await;

    let task_id: uuid::Uuid = task.task_id.parse().unwrap();
    let refused = rt
        .fail_activity_now(exec, task_id, Some("oncall"))
        .unwrap_err();
    assert!(
        matches!(&refused, SqliteError::ActivityTaskConflict(message) if message.contains("CANCELLED")),
        "{refused}"
    );
    let state = settle_once_and_replay(
        &mut rt,
        &mut far,
        exec,
        verdict,
        key,
        activity_tail_flow_info(),
    )
    .await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!([1, "ran:operator"])),
        "{state:?}"
    );
}

// A timer of the run comes due while the decision is out. It fires after
// the settle, as a Postgres timer wakes the next workflow task.
#[tokio::test]
async fn a_due_timer_while_a_local_decision_is_out_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = as_driver(SqliteRuntime::open(dir.path().join("t.db")).unwrap());
    let clock = clock_on(&mut rt, 1_000_000);
    let mut far = decider();
    let key = "timer";
    let exec = start_far(&mut rt, "timer_tail_flow", json!(key));
    park_on_go(&mut rt, &mut far, exec).await;
    let verdict = decided_with_go(&mut rt, &mut far, exec, key).await;

    clock.store(1_010_000, Ordering::SeqCst);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let state = settle_once_and_replay(
        &mut rt,
        &mut far,
        exec,
        verdict,
        key,
        timer_tail_flow_info(),
    )
    .await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!([1, "ran:timer"])),
        "{state:?}"
    );
}

// The child of the run lost its race, and the decision of the body is
// out. The settle of the scheduling batch cancelled the child before the
// body ran, as an inline cycle cancels it. So the child takes no signal,
// and the verdict of the body still settles once.
#[tokio::test]
async fn a_child_result_while_a_local_decision_is_out_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = as_driver(SqliteRuntime::open(dir.path().join("c.db")).unwrap());
    let mut far = decider();
    let key = "child";
    let exec = start_far(&mut rt, "child_tail_flow", json!(key));
    park_on_go(&mut rt, &mut far, exec).await;
    let child = rt
        .load_history(exec)
        .unwrap()
        .into_iter()
        .find_map(|event| match event {
            WorkflowEvent::ChildWorkflowStarted { child_id, .. } => Some(child_id),
            _ => None,
        })
        .expect("the first decision starts the child");
    let verdict = decided_with_go(&mut rt, &mut far, exec, key).await;

    let refused = rt.send_signal(child, "done", json!(3)).unwrap_err();
    assert!(
        matches!(&refused, SqliteError::WorkflowNotRunning { state, .. } if state == "CANCELLED"),
        "{refused}"
    );
    let state = settle_once_and_replay(
        &mut rt,
        &mut far,
        exec,
        verdict,
        key,
        child_tail_flow_info(),
    )
    .await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!([1, "ran:child"])),
        "{state:?}"
    );
}

// An operator asks to cancel the run while the decision is out. The
// verdict settles, and the next decision reads the cancel.
#[tokio::test]
async fn a_cancel_request_while_a_local_decision_is_out_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = as_driver(SqliteRuntime::open(dir.path().join("x.db")).unwrap());
    let mut far = decider();
    let key = "cancel";
    let exec = start_far(&mut rt, "cancel_tail_flow", json!(key));
    park_on_go(&mut rt, &mut far, exec).await;
    let verdict = decided_with_go(&mut rt, &mut far, exec, key).await;

    rt.cancel(exec, "stop").unwrap();
    let state = settle_once_and_replay(
        &mut rt,
        &mut far,
        exec,
        verdict,
        key,
        cancel_tail_flow_info(),
    )
    .await;
    assert!(matches!(state, RunState::Cancelled(_)), "{state:?}");
}

/// The shard of the driver file.
const OWN: ShardId = ShardId::new(0);
/// The shard of the other file.
const OTHER: ShardId = ShardId::new(8192);

fn router() -> ShardRouter {
    let slots = vec![OWN, OTHER];
    ShardRouter::new(slots.clone(), slots, OWN)
}

/// A runtime on the file of `slot`, in slot mode beside the other file.
fn slot_runtime(path: &PathBuf, slot: ShardId, files: Vec<(ShardId, PathBuf)>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    register(&mut rt);
    rt.claim_shard(slot, &format!("slot-{:05}", slot.as_i32()))
        .unwrap();
    rt.set_shard_router(Some(router()));
    let probe = SlotFileOccupancy::new(router(), files, |_| true);
    rt.set_fleet_occupancy(Some(Arc::new(probe) as Arc<dyn FleetOccupancy>));
    rt
}

// The relay records the outcome of a signal to a run of another slot file
// while the decision is out. The verdict settles after the outcome.
#[tokio::test]
async fn an_outbox_outcome_while_a_local_decision_is_out_keeps_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let own_path = dir.path().join("own.db");
    let other_path = dir.path().join("other.db");
    let files = vec![(OWN, own_path.clone()), (OTHER, other_path.clone())];
    let mut rt = as_driver(slot_runtime(&own_path, OWN, files.clone()));
    let mut other = slot_runtime(&other_path, OTHER, files);
    let mut far = decider();
    let key = "outbox";
    let target = other.start_workflow("done_flow", json!(null)).unwrap();
    let exec = start_far(
        &mut rt,
        "outbox_tail_flow",
        json!({ "target": target, "key": key }),
    );
    park_on_go(&mut rt, &mut far, exec).await;
    let requests = rt.external_requests(8).unwrap();
    assert_eq!(requests.len(), 1, "the signal waits in the outbox");
    let verdict = decided_with_go(&mut rt, &mut far, exec, key).await;

    assert!(
        rt.fail_unknown_target(&requests[0], Duration::ZERO)
            .unwrap()
    );
    let state = settle_once_and_replay(
        &mut rt,
        &mut far,
        exec,
        verdict,
        key,
        outbox_tail_flow_info(),
    )
    .await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
}

/// The text of a repository doc, with its whitespace folded.
fn repo_doc(path: &str) -> String {
    let full = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path);
    let doc = std::fs::read_to_string(&full)
        .unwrap_or_else(|err| panic!("read {}: {err}", full.display()));
    doc.split_whitespace().collect::<Vec<_>>().join(" ")
}

// A foreign event no longer discards a verdict that ran a local body. Each
// SQLite page says so, and states that Postgres appends the attempt after
// the foreign events too.
#[test]
fn the_docs_state_that_a_foreign_event_keeps_the_attempts() {
    for path in ["docs/sqlite-plugin.md", "docs/sqlite-backend.md"] {
        let doc = repo_doc(path);
        assert!(
            !doc.contains("Only a tail that moved for another reason discards it."),
            "{path} still says that a moved tail discards the verdict"
        );
        assert!(
            !doc.contains("the re-drive runs the body again"),
            "{path} still states the Postgres re-drive gap"
        );
        for needle in ["So no foreign event runs", "after the foreign events"] {
            assert!(doc.contains(needle), "{path} does not say: {needle}");
        }
    }
}
