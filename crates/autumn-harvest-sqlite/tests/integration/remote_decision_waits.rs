//! The waits of a remotely decided run that resolve with no new event.
//!
//! A remote verdict that appends nothing parks its run on its decision
//! key. The driver then publishes no decision until the key changes. Some
//! waits resolve with no new event of the run. A mutex that another run
//! releases is one. A child start that a quota refused is another. So is
//! an await of a run that then ends. So is an activity task that waits for
//! its backoff, a rate limit token or an operator resume. An inline cycle
//! tries such a wait again on each pass. A parked run must publish again
//! when its wait can resolve, or it waits for ever.
//!
//! Each history replays with `ReplaySucceeded` on the core.
#![allow(
    clippy::used_underscore_binding,
    reason = "the workflow macro reads the unused input of a body"
)]
// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RunState, SqliteRuntime, StartOptions};
use jiff::Timestamp;
use serde_json::{Value, json};

use super::dispatch_support::assert_replays;

/// The queue that only the decider serves.
const FAR: &str = "far";

/// Takes the lock `k`, holds it until `release` arrives, and returns the
/// fencing token of its grant.
#[workflow]
async fn holds_k(ctx: &WorkflowContext, _input: Value) -> Result<i64, String> {
    let guard = ctx.mutex("k").acquire().await.map_err(|e| e.to_string())?;
    let seq = guard.lock_seq();
    let _: Value = ctx
        .wait_for_signal("release")
        .await
        .map_err(|e| e.to_string())?;
    guard.release();
    Ok(seq)
}

/// The child type of [`quota_parent`]. One active run per tenant.
#[workflow(quota(key = "input.tenant", max_active_executions = 1))]
async fn quota_kid(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["wait"] == json!(true) {
        let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    }
    Ok(input)
}

/// Starts one [`quota_kid`] and awaits it.
#[workflow]
async fn quota_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("quota_kid", json!({ "tenant": input["tenant"] }))
        .await
        .map_err(|e| e.to_string())
}

/// Waits for `go`, then returns its input.
#[workflow]
async fn awaited(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Awaits the result of the run `target`.
#[workflow]
async fn awaits_target(ctx: &WorkflowContext, target: ExecutionId) -> Result<Value, String> {
    ctx.await_external_workflow_value(target)
        .await
        .map_err(|e| e.to_string())
}

/// Fails its first attempt. A retry comes after a backoff of 30 s. The
/// activity runs on the `default` queue, so the driver runs it.
#[activity(retry = RetryPolicy::fixed(3, Duration::from_secs(30)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
async fn flaky(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if ctx.attempt() == 1 {
        return Err("the first attempt fails".to_owned());
    }
    Ok(n + 1)
}

/// Runs [`flaky`] once.
#[workflow]
async fn flaky_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&flaky_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A rate-limited activity of the `default` queue. Its bucket holds one
/// token and refills one token in 4 s.
#[activity(rate_limit_rps = 0.25, rate_limit_burst = 1.0)]
async fn paced(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`paced`] once.
#[workflow]
async fn paced_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&paced_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// One slot of the `busy` key on the served `default` queue.
#[activity(max_concurrent = 1, concurrency_key = "busy")]
async fn capped(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// One slot of the `busy` key on the `elsewhere` queue, which the driver
/// does not serve. Its admitted task holds the slot.
#[activity(queue = "elsewhere", max_concurrent = 1, concurrency_key = "busy")]
async fn capped_far(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`capped`] once.
#[workflow]
async fn capped_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&capped_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`capped_far`] once.
#[workflow]
async fn holds_busy(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&capped_far_info(), n)
        .await
        .map_err(|e| e.to_string())
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&capped_flow_info());
    rt.register_workflow(&holds_busy_info());
    rt.register_activity(&capped_info());
    rt.register_activity(&capped_far_info());
    rt.register_workflow(&holds_k_info());
    rt.register_workflow(&quota_kid_info());
    rt.register_workflow(&quota_parent_info());
    rt.register_workflow(&awaited_info());
    rt.register_workflow(&awaits_target_info());
    rt.register_workflow(&flaky_flow_info());
    rt.register_workflow(&paced_flow_info());
    rt.register_activity(&flaky_info());
    rt.register_activity(&paced_info());
}

/// The driver of an in-memory file: it serves `default`, with the decision
/// market. Its clock starts at `T0`.
fn driver() -> (SqliteRuntime, Arc<AtomicI64>) {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    let clock = Arc::new(AtomicI64::new(T0));
    let read = Arc::clone(&clock);
    rt.set_clock(move || Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
    (rt, clock)
}

/// The start of the driver clock, in epoch milliseconds.
const T0: i64 = 1_700_000_000_000;

/// A serving process of `far` with no file of its own.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.set_worker_id("decider");
    rt
}

/// Start `workflow` on `queue`.
fn start_on(rt: &mut SqliteRuntime, workflow: &str, input: Value, queue: &str) -> ExecutionId {
    rt.start_workflow_with_options(workflow, input, StartOptions::new().queue(queue))
        .unwrap()
        .exec_id
}

/// Drive `exec`, then decide each decision that the drive publishes, until
/// a drive publishes none. Returns the state of the last drive.
async fn settle(rt: &mut SqliteRuntime, far: &mut SqliteRuntime, exec: ExecutionId) -> RunState {
    for _ in 0..16 {
        let state = rt.run_until_blocked(exec).await.unwrap();
        let decisions = rt.take_remote_decisions();
        if decisions.is_empty() {
            return state;
        }
        for decision in decisions {
            let verdict = far.decide_remote(&decision).await;
            assert!(rt.apply_remote_decision(verdict).await.unwrap());
        }
    }
    panic!("the run never stopped publishing");
}

/// Run fleet passes and decide each published decision, until a pass
/// publishes none.
///
/// A verdict of one pass can move the tail of another run of that pass.
/// A child result moves the tail of its parent, for example. So a pass
/// needs only one verdict that settles.
async fn settle_fleet(rt: &mut SqliteRuntime, far: &mut SqliteRuntime) {
    for _ in 0..16 {
        rt.poll_once().await.unwrap();
        let decisions = rt.take_remote_decisions();
        if decisions.is_empty() {
            return;
        }
        let mut settled = false;
        for decision in decisions {
            let verdict = far.decide_remote(&decision).await;
            settled |= rt.apply_remote_decision(verdict).await.unwrap();
        }
        assert!(settled, "each pass settles a verdict");
    }
    panic!("the fleet never stopped publishing");
}

/// Drive `exec` and assert that the drive publishes no decision.
async fn publishes_nothing(rt: &mut SqliteRuntime, exec: ExecutionId, why: &str) {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "{why}: {state:?}"
    );
    assert!(rt.take_remote_decisions().is_empty(), "{why}");
}

/// Whether the history of `exec` holds a grant of the lock.
fn granted(rt: &SqliteRuntime, exec: ExecutionId) -> bool {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .any(|event| matches!(event, WorkflowEvent::MutexGranted { .. }))
}

/// The token of a completed [`holds_k`] run.
fn token(state: &RunState) -> i64 {
    match state {
        RunState::Completed(value) => value.as_i64().unwrap(),
        other => panic!("the run did not complete: {other:?}"),
    }
}

/// The stored history of each run in `execs`.
fn histories(rt: &SqliteRuntime, execs: &[ExecutionId]) -> Vec<Vec<WorkflowEvent>> {
    execs
        .iter()
        .map(|exec| rt.load_history(*exec).unwrap())
        .collect()
}

/// Assert that each history in `histories` replays on the core.
async fn assert_all_replay(name: &str, histories: Vec<Vec<WorkflowEvent>>) {
    let info = match name {
        "holds_k" => holds_k_info(),
        "quota_kid" => quota_kid_info(),
        "awaited" => awaited_info(),
        "awaits_target" => awaits_target_info(),
        "flaky_flow" => flaky_flow_info(),
        "paced_flow" => paced_flow_info(),
        "capped_flow" => capped_flow_info(),
        _ => quota_parent_info(),
    };
    for history in histories {
        assert_replays(name, info.handler, history).await;
    }
}

// An inline run holds the lock. A remote run asks for it, gets no grant,
// and parks. The holder releases the lock. The remote run then publishes
// again and gets the lock. A Postgres release wakes the next waiter too.
#[tokio::test]
async fn a_remote_waiter_gets_the_lock_after_the_holder_releases_it() {
    let (mut rt, _clock) = driver();
    let mut far = decider();
    let holder = start_on(&mut rt, "holds_k", Value::Null, "default");
    let state = rt.run_until_blocked(holder).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");

    let waiter = start_on(&mut rt, "holds_k", Value::Null, FAR);
    let state = settle(&mut rt, &mut far, waiter).await;
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    publishes_nothing(&mut rt, waiter, "the lock is still held").await;

    rt.send_signal(holder, "release", Value::Null).unwrap();
    let first = rt.run_until_blocked(holder).await.unwrap();
    let state = settle(&mut rt, &mut far, waiter).await;
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    assert!(granted(&rt, waiter), "the release wakes the remote waiter");
    rt.send_signal(waiter, "release", Value::Null).unwrap();
    let second = settle(&mut rt, &mut far, waiter).await;
    assert!(token(&second) > token(&first), "the waiter got the lock");
    assert_all_replay("holds_k", histories(&rt, &[holder, waiter])).await;
}

// Two remote waiters and an inline waiter queue in the order remote,
// inline, remote. Each one gets the lock in that order. A remote waiter
// that is not first in the queue publishes no decision. The FIFO queue of
// Postgres grants in arrival order too.
#[tokio::test]
async fn remote_and_inline_waiters_get_the_lock_in_arrival_order() {
    let (mut rt, _clock) = driver();
    let mut far = decider();
    let holder = start_on(&mut rt, "holds_k", Value::Null, "default");
    rt.run_until_blocked(holder).await.unwrap();

    let first = start_on(&mut rt, "holds_k", Value::Null, FAR);
    settle(&mut rt, &mut far, first).await;
    let inline = start_on(&mut rt, "holds_k", Value::Null, "default");
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(matches!(state, RunState::WaitingMutex(_)), "{state:?}");
    let last = start_on(&mut rt, "holds_k", Value::Null, FAR);
    settle(&mut rt, &mut far, last).await;

    rt.send_signal(holder, "release", Value::Null).unwrap();
    let held = token(&rt.run_until_blocked(holder).await.unwrap());
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingMutex(_)),
        "the first remote waiter is ahead: {state:?}"
    );
    publishes_nothing(&mut rt, last, "the last waiter is not first").await;

    settle(&mut rt, &mut far, first).await;
    assert!(granted(&rt, first), "the first remote waiter gets the lock");
    assert!(!granted(&rt, last));
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(matches!(state, RunState::WaitingMutex(_)), "{state:?}");
    rt.send_signal(first, "release", Value::Null).unwrap();
    let first_seq = token(&settle(&mut rt, &mut far, first).await);

    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingSignal(_)),
        "the inline waiter is next: {state:?}"
    );
    publishes_nothing(&mut rt, last, "the inline waiter holds the lock").await;
    rt.send_signal(inline, "release", Value::Null).unwrap();
    let inline_seq = token(&rt.run_until_blocked(inline).await.unwrap());

    settle(&mut rt, &mut far, last).await;
    assert!(granted(&rt, last), "the last waiter gets the lock");
    rt.send_signal(last, "release", Value::Null).unwrap();
    let last_seq = token(&settle(&mut rt, &mut far, last).await);
    assert!(
        held < first_seq && first_seq < inline_seq && inline_seq < last_seq,
        "arrival order: {held} {first_seq} {inline_seq} {last_seq}"
    );
    assert_all_replay("holds_k", histories(&rt, &[holder, first, inline, last])).await;
}

// The holder ends with a terminate while it holds the lock. The close
// releases each lock of the run, and the remote waiter then gets the lock.
// A Postgres close releases the locks of the run and wakes the next waiter.
#[tokio::test]
async fn a_release_all_on_a_run_close_wakes_the_remote_waiter() {
    let (mut rt, _clock) = driver();
    let mut far = decider();
    let holder = start_on(&mut rt, "holds_k", Value::Null, "default");
    rt.run_until_blocked(holder).await.unwrap();
    let waiter = start_on(&mut rt, "holds_k", Value::Null, FAR);
    settle(&mut rt, &mut far, waiter).await;
    publishes_nothing(&mut rt, waiter, "the lock is still held").await;

    rt.terminate(holder, "oncall").unwrap();
    settle(&mut rt, &mut far, waiter).await;
    assert!(granted(&rt, waiter), "the close wakes the remote waiter");
    rt.send_signal(waiter, "release", Value::Null).unwrap();
    let state = settle(&mut rt, &mut far, waiter).await;
    assert!(token(&state) > 0, "the waiter got the lock");
    assert_all_replay("holds_k", histories(&rt, &[waiter])).await;
}

// A remote parent starts a child over its quota. The settle rolls back,
// and the parent waits for its backoff. After the backoff the parent must
// publish again, as an inline parent runs its cycle again. A Postgres
// parent retries the cycle after the same backoff.
#[tokio::test]
async fn a_remote_parent_whose_child_is_over_its_quota_retries_after_the_backoff() {
    let (mut rt, clock) = driver();
    let mut far = decider();
    let occupant = start_on(
        &mut rt,
        "quota_kid",
        json!({ "tenant": "acme", "wait": true }),
        "default",
    );
    rt.run_until_blocked(occupant).await.unwrap();
    let parent = start_on(&mut rt, "quota_parent", json!({ "tenant": "acme" }), FAR);
    let state = settle(&mut rt, &mut far, parent).await;
    assert!(
        matches!(state, RunState::WaitingTimer),
        "the parent waits for its backoff: {state:?}"
    );

    rt.send_signal(occupant, "go", Value::Null).unwrap();
    let state = rt.run_until_blocked(occupant).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    clock.fetch_add(60_000, Ordering::SeqCst);
    settle_fleet(&mut rt, &mut far).await;
    let state = rt.run_until_blocked(parent).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v["tenant"] == json!("acme")),
        "the parent retries its child after the backoff: {state:?}"
    );
    assert_all_replay("quota_parent", histories(&rt, &[parent])).await;
    assert_all_replay("quota_kid", histories(&rt, &[occupant])).await;
}

// A remote run awaits an inline run that still runs. The await stays open,
// and the remote run parks. The target then completes. Its close appends
// no event to the waiter, so the waiter must publish again and read the
// result. A Postgres target close wakes each run that awaits it.
#[tokio::test]
async fn a_remote_await_reads_the_result_after_its_target_completes() {
    let (mut rt, _clock) = driver();
    let mut far = decider();
    let target = start_on(&mut rt, "awaited", json!("done"), "default");
    rt.run_until_blocked(target).await.unwrap();
    let waiter = start_on(&mut rt, "awaits_target", json!(target), FAR);
    let state = settle(&mut rt, &mut far, waiter).await;
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    publishes_nothing(&mut rt, waiter, "the target still runs").await;

    rt.send_signal(target, "go", Value::Null).unwrap();
    let state = rt.run_until_blocked(target).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let state = settle(&mut rt, &mut far, waiter).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if *v == json!("done")),
        "the waiter reads the result of its target: {state:?}"
    );
    assert_all_replay("awaits_target", histories(&rt, &[waiter])).await;
}

// A remote run calls an activity of a served queue. The first attempt
// fails, and the retry waits for a backoff of 30 s. The run parks. After
// the backoff the driver must run the retry, as an inline drain does. A
// Postgres worker claims the retry once its backoff ends.
#[tokio::test]
async fn a_remote_run_retries_its_activity_after_the_backoff() {
    let (mut rt, clock) = driver();
    let mut far = decider();
    let exec = start_on(&mut rt, "flaky_flow", json!(1), FAR);
    let state = settle(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::WaitingDelivery | RunState::WaitingTimer),
        "the retry waits for its backoff: {state:?}"
    );
    clock.fetch_add(31_000, Ordering::SeqCst);
    let state = settle(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if *v == json!(2)),
        "the retry runs after the backoff: {state:?}"
    );
    assert_all_replay("flaky_flow", histories(&rt, &[exec])).await;
}

// Two remote runs call an activity whose bucket holds one token. The first
// takes it. The second waits for the next token, and its run parks. After
// the refill the driver must run the second task. A Postgres worker
// claims it once the bucket has a token again.
#[tokio::test]
async fn a_remote_run_runs_its_rate_limited_activity_after_the_refill() {
    let (mut rt, clock) = driver();
    let mut far = decider();
    let first = start_on(&mut rt, "paced_flow", json!(1), FAR);
    let state = settle(&mut rt, &mut far, first).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let second = start_on(&mut rt, "paced_flow", json!(2), FAR);
    let state = settle(&mut rt, &mut far, second).await;
    assert!(
        !matches!(state, RunState::Completed(_)),
        "the second task waits for a token: {state:?}"
    );
    clock.fetch_add(5_000, Ordering::SeqCst);
    let state = settle(&mut rt, &mut far, second).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if *v == json!(2)),
        "the second task runs after the refill: {state:?}"
    );
    assert_all_replay("paced_flow", histories(&rt, &[first, second])).await;
}

// An operator pauses an activity, and a remote run calls it. The hold
// keeps the task, and the run parks. The resume appends no event to the
// run, so the driver must run the task after the resume. A Postgres worker
// claims the task once the hold ends.
#[tokio::test]
async fn a_remote_run_runs_its_held_activity_after_the_resume() {
    let (mut rt, _clock) = driver();
    let mut far = decider();
    rt.pause_activity("paced", "maintenance", "oncall").unwrap();
    let exec = start_on(&mut rt, "paced_flow", json!(3), FAR);
    let state = settle(&mut rt, &mut far, exec).await;
    assert!(
        !matches!(state, RunState::Completed(_)),
        "the hold keeps the task: {state:?}"
    );
    publishes_nothing(&mut rt, exec, "the task is still held").await;
    rt.resume_activity("paced").unwrap();
    let state = settle(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if *v == json!(3)),
        "the task runs after the resume: {state:?}"
    );
    assert_all_replay("paced_flow", histories(&rt, &[exec])).await;
}

// A remote run calls an activity whose concurrency key is full. The claim
// skips the task, and the run parks. A full key appends no event, and it
// does not end the wait, so the driver publishes no decision on each pass.
// A Postgres task of a full key gets no claim, and its run gets no workflow
// task. Once the key frees, the driver runs the task.
#[tokio::test]
async fn a_remote_run_of_a_full_key_publishes_nothing_until_the_key_frees() {
    let (mut rt, _clock) = driver();
    let mut far = decider();
    let holder = rt.start_workflow("holds_busy", json!(0)).unwrap();
    rt.run_until_blocked(holder).await.unwrap();
    let held = rt.publish_remote_tasks(16).unwrap().remove(0);
    let admitted = rt.admit_remote_start(&held.key(), "").unwrap();
    assert!(
        matches!(admitted, autumn_harvest_sqlite::RemoteAdmit::Admitted(_)),
        "{admitted:?}"
    );

    let exec = start_on(&mut rt, "capped_flow", json!(4), FAR);
    let state = settle(&mut rt, &mut far, exec).await;
    assert!(
        !matches!(state, RunState::Completed(_)),
        "the full key skips the task: {state:?}"
    );
    publishes_nothing(&mut rt, exec, "the key is still full").await;
    publishes_nothing(&mut rt, exec, "a second pass publishes nothing").await;

    assert!(rt.return_remote_task(&held.key()).unwrap());
    let state = settle(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if *v == json!(4)),
        "the task runs once the key frees: {state:?}"
    );
    assert_all_replay("capped_flow", histories(&rt, &[exec])).await;
}
