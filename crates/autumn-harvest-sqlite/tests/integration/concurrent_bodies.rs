//! How many activity bodies one drive runs at once.
//!
//! `SqliteRuntime::set_max_concurrent_activities` is the twin of the Postgres
//! `WorkerConfig::max_concurrent_activities`. Bodies of one fan-out and
//! bodies of different runs overlap while they await. A test that needs an
//! overlap uses a rendezvous: each body waits for the other one. A serial
//! drive then never ends, and the test times out.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]
// The macros read their input param through expansion.
#![allow(clippy::used_underscore_binding)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{ActivitySpec, ExecutionOutcome, RunState, SqliteRuntime};
use serde_json::{Value, json};

use super::dispatch_support::{
    T0, TestClock, assert_completed, assert_replays, count, file_runtime, task_states,
};

/// A hang is a failure, not a stuck suite.
const LIMIT: Duration = Duration::from_secs(20);

/// What the bodies of one runtime share.
#[derive(Clone)]
struct Meter {
    /// The bodies that run now.
    now: Arc<AtomicUsize>,
    /// The most bodies that ran at once.
    most: Arc<AtomicUsize>,
    /// The input of each body, in start order.
    order: Arc<Mutex<Vec<i64>>>,
    /// The bodies that `meet` waits for.
    party: usize,
    /// The clock that `overrun` moves.
    clock: Arc<Mutex<Option<TestClock>>>,
    /// The arrivals of each group of `group` bodies.
    groups: Arc<Mutex<HashMap<i64, usize>>>,
}

impl Meter {
    fn install(rt: &mut SqliteRuntime, party: usize) -> Self {
        let meter = Self {
            now: Arc::default(),
            most: Arc::default(),
            order: Arc::default(),
            party,
            clock: Arc::default(),
            groups: Arc::default(),
        };
        assert!(rt.insert_shared_state(meter.clone()).is_ok());
        rt.register_activity(&meet_info());
        rt.register_activity(&breathe_info());
        rt.register_activity(&keyed_info());
        rt.register_activity(&overrun_info());
        rt.register_activity(&fails_info());
        rt.register_activity(&group_info());
        rt.register_activity(&trio_info());
        rt.register_activity(&answers_info());
        rt.register_activity(&beats_info());
        rt.register_activity(&prompt_info());
        rt.register_activity(&slow_local_info());
        rt.register_workflow(&single_info());
        rt.register_workflow(&wide_info());
        rt.register_workflow(&race_info());
        rt.register_workflow(&bounded_info());
        rt.register_workflow(&steps_info());
        rt.register_workflow(&each_info());
        rt.register_workflow(&local_info());
        rt.register_workflow(&groups_info());
        meter
    }

    fn enter(&self, n: i64) -> Running<'_> {
        self.order.lock().unwrap().push(n);
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        Running(self)
    }

    fn most(&self) -> usize {
        self.most.load(Ordering::SeqCst)
    }

    fn order(&self) -> Vec<i64> {
        self.order.lock().unwrap().clone()
    }
}

struct Running<'a>(&'a Meter);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.now.fetch_sub(1, Ordering::SeqCst);
    }
}

fn meter(ctx: &ActivityContext) -> Result<&Meter, String> {
    ctx.state::<Meter>().ok_or_else(|| "no meter".to_owned())
}

/// Ends only when every member of the party is in its body.
#[activity]
async fn meet(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let meter = meter(ctx)?;
    let _running = meter.enter(n);
    // A dropped body leaves the party, so a later party is complete only with
    // its own members.
    while meter.most() < meter.party {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok(n)
}

/// Awaits a few turns, so another body can start if the drive allows it.
#[activity]
async fn breathe(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let _running = meter(ctx)?.enter(n);
    tokio::time::sleep(Duration::from_millis(3)).await;
    Ok(n)
}

/// As `breathe`, with a cap of one per key.
#[activity(max_concurrent = 1, concurrency_key = "stripe")]
async fn keyed(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let _running = meter(ctx)?.enter(n);
    tokio::time::sleep(Duration::from_millis(3)).await;
    Ok(n)
}

/// Moves the clock past the run deadline, then ends.
#[activity]
async fn overrun(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let meter = meter(ctx)?;
    let _running = meter.enter(n);
    if let Some(clock) = &*meter.clock.lock().unwrap() {
        clock.advance(60_000);
    }
    Ok(n)
}

#[activity]
async fn fails(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let _running = meter(ctx)?.enter(n);
    tokio::task::yield_now().await;
    Err(format!("fails {n}"))
}

/// Shares the key of `keyed` and fails for good.
#[activity(max_concurrent = 1, concurrency_key = "stripe", retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn lost(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Err("lost".to_owned())
}

/// A short body that shares the key of `group`.
#[activity(max_concurrent = 3, concurrency_key = "trio")]
async fn trio(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let _running = meter(ctx)?.enter(n);
    tokio::time::sleep(Duration::from_millis(3)).await;
    Ok(n)
}

/// Ends only when three bodies of its group `n / 10` arrived. Three bodies
/// share the key.
#[activity(max_concurrent = 3, concurrency_key = "trio")]
async fn group(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let meter = meter(ctx)?;
    let _running = meter.enter(n);
    *meter.groups.lock().unwrap().entry(n / 10).or_default() += 1;
    while meter.groups.lock().unwrap()[&(n / 10)] < 3 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok(n)
}

/// A short call with a budget for one attempt.
#[activity(start_to_close = "1s")]
async fn answers(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let _running = meter(ctx)?.enter(n);
    tokio::time::sleep(Duration::from_millis(1)).await;
    Ok(n)
}

/// A short call that must send a heartbeat.
#[activity(heartbeat_timeout = "1s")]
async fn beats(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let _running = meter(ctx)?.enter(n);
    tokio::time::sleep(Duration::from_millis(1)).await;
    Ok(n)
}

/// Must start soon after its decision.
#[activity(schedule_to_start = "1s")]
async fn prompt(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let _running = meter(ctx)?.enter(n);
    Ok(n)
}

#[activity(local = true)]
async fn slow_local(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    let _running = meter(ctx)?.enter(n);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    Ok(n)
}

/// Runs `slow_local` in its decision.
#[workflow]
async fn local(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&slow_local_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Runs `group` for each input at once.
#[workflow]
async fn groups(ctx: &WorkflowContext, inputs: Vec<i64>) -> Result<Value, String> {
    let calls = inputs
        .iter()
        .map(|n| ctx.execute_activity_raw("group", json!(n), "default"));
    let results = futures::future::join_all(calls)
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    Ok(Value::Array(results))
}

/// Runs each activity that `names` lists at once.
#[workflow]
async fn each(ctx: &WorkflowContext, names: Vec<String>) -> Result<Value, String> {
    let calls = (0_i64..)
        .zip(&names)
        .map(|(n, name)| ctx.execute_activity_raw(name, json!(n), "default"));
    let results = futures::future::join_all(calls)
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    Ok(Value::Array(results))
}

/// Runs the activity `input.name` once with `input.n`.
#[workflow]
async fn single(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity_raw(
        input["name"].as_str().unwrap_or_default(),
        input["n"].clone(),
        "default",
    )
    .await
    .map_err(|e| e.to_string())
}

/// Runs the activity `input.name` `input.n` times at once.
#[workflow]
async fn wide(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let name = input["name"].as_str().unwrap_or_default();
    let calls = (0..input["n"].as_i64().unwrap_or(0))
        .map(|n| ctx.execute_activity_raw(name, json!(n), "default"));
    let results = futures::future::join_all(calls)
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    Ok(Value::Array(results))
}

/// Races two calls of `breathe`.
#[workflow]
async fn race(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.race()
        .activity_raw("breathe", json!(1), "default")
        .activity_raw("breathe", json!(2), "default")
        .run()
        .await
        .map_err(|e| e.to_string())?
        .decode()
        .map_err(|e| e.to_string())
}

/// Runs `overrun` under a run deadline.
#[workflow(execution_timeout = "30s")]
async fn bounded(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("overrun", json!(n), "default")
        .await
        .map_err(|e| e.to_string())
}

/// Runs three `breathe` steps in sequence.
#[workflow]
async fn steps(ctx: &WorkflowContext, base: i64) -> Result<i64, String> {
    let mut sum = 0;
    for step in 0..3 {
        let out = ctx
            .execute_activity_raw("breathe", json!(base + step), "default")
            .await
            .map_err(|e| e.to_string())?;
        sum += out.as_i64().unwrap_or(0);
    }
    Ok(sum)
}

fn input(name: &str, n: i64) -> Value {
    json!({"name": name, "n": n})
}

/// Drive the fleet to idle, and fail on a hang.
async fn idle(rt: &mut SqliteRuntime) {
    tokio::time::timeout(LIMIT, rt.run_until_idle())
        .await
        .expect("the drive hangs")
        .expect("the drive fails");
}

fn assert_output(rt: &SqliteRuntime, exec: ExecutionId, want: &Value) {
    match rt.outcome(exec).unwrap() {
        ExecutionOutcome::Completed(got) => assert_eq!(&got, want),
        other => panic!("{other:?}"),
    }
}

// ── The overlap ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn the_bodies_of_two_runs_overlap() {
    for eager in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, _path) = file_runtime(&dir);
        let meter = Meter::install(&mut rt, 2);
        rt.set_eager_activity_start(eager);
        rt.set_max_concurrent_activities(2);
        let a = rt.start_workflow("single", input("meet", 1)).unwrap();
        let b = rt.start_workflow("single", input("meet", 2)).unwrap();
        idle(&mut rt).await;
        assert_eq!(meter.most(), 2);
        assert_output(&rt, a, &json!(1));
        assert_output(&rt, b, &json!(2));
    }
}

#[tokio::test]
async fn the_bodies_of_a_fan_out_overlap_in_a_drive_of_one_run() {
    for eager in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, _path) = file_runtime(&dir);
        let meter = Meter::install(&mut rt, 3);
        rt.set_eager_activity_start(eager);
        rt.set_max_concurrent_activities(3);
        let exec = rt.start_workflow("wide", input("meet", 3)).unwrap();
        let state = tokio::time::timeout(LIMIT, rt.run_until_blocked(exec))
            .await
            .expect("the drive hangs")
            .unwrap();
        assert_completed(&state, &json!([0, 1, 2]), "each branch returns its value");
        assert_eq!(meter.most(), 3);
        assert_replays("wide", wide_info().handler, rt.load_history(exec).unwrap()).await;
    }
}

/// The default is one body at a time, in schedule order.
#[tokio::test]
async fn a_runtime_runs_one_body_at_a_time_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    assert_eq!(rt.max_concurrent_activities(), 1);
    rt.start_workflow("wide", input("breathe", 4)).unwrap();
    idle(&mut rt).await;
    assert_eq!(meter.most(), 1);
    assert_eq!(meter.order(), [0, 1, 2, 3]);
}

/// A cap of zero would run nothing, so it counts as one.
#[test]
fn a_cap_of_zero_counts_as_one() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.set_max_concurrent_activities(0);
    assert_eq!(rt.max_concurrent_activities(), 1);
    rt.set_max_concurrent_activities(7);
    assert_eq!(rt.max_concurrent_activities(), 7);
}

/// The cap covers the fan-outs of all runs together.
#[tokio::test]
async fn no_more_bodies_run_than_the_cap_allows() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(3);
    let execs = (0..5)
        .map(|_| rt.start_workflow("wide", input("breathe", 4)).unwrap())
        .collect::<Vec<_>>();
    idle(&mut rt).await;
    assert_eq!(meter.most(), 3, "the cap is used in full and never passed");
    assert_eq!(meter.order().len(), 20, "each body runs once");
    for exec in execs {
        assert_output(&rt, exec, &json!([0, 1, 2, 3]));
    }
}

/// More runs than slots: each run ends with its own steps in order.
#[tokio::test]
async fn sequential_runs_keep_their_order_in_a_concurrent_pass() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(4);
    let execs = (0..9)
        .map(|n| {
            let base = n * 100;
            (base, rt.start_workflow("steps", json!(base)).unwrap())
        })
        .collect::<Vec<_>>();
    idle(&mut rt).await;
    assert_eq!(meter.most(), 4);
    let order = meter.order();
    for (base, exec) in execs {
        assert_output(&rt, exec, &json!(3 * base + 3));
        let own = order
            .iter()
            .filter(|n| (base..base + 100).contains(*n))
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(own, [base, base + 1, base + 2]);
        assert_replays(
            "steps",
            steps_info().handler,
            rt.load_history(exec).unwrap(),
        )
        .await;
    }
}

// ── The cases that stay serial ───────────────────────────────────────────────

/// Only the winner of a race runs, whatever the cap is.
#[tokio::test]
async fn a_race_runs_its_winner_only() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(8);
    let a = rt.start_workflow("race", json!(null)).unwrap();
    let b = rt.start_workflow("race", json!(null)).unwrap();
    idle(&mut rt).await;
    assert_output(&rt, a, &json!(1));
    assert_output(&rt, b, &json!(1));
    assert_eq!(meter.order(), [1, 1], "no loser runs");
}

/// A concurrency key holds across the lanes and across the runs, and no run
/// starves behind it.
#[tokio::test]
async fn a_concurrency_key_holds_over_concurrent_bodies() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(8);
    let execs = (0..3)
        .map(|_| rt.start_workflow("wide", input("keyed", 3)).unwrap())
        .collect::<Vec<_>>();
    let progressed = tokio::time::timeout(LIMIT, rt.poll_once())
        .await
        .expect("the pass hangs")
        .unwrap();
    assert!(progressed);
    assert_eq!(meter.most(), 1, "one body holds the key");
    assert_eq!(meter.order().len(), 9, "one pass runs each ready body");
    idle(&mut rt).await;
    for exec in execs {
        assert_output(&rt, exec, &json!([0, 1, 2]));
    }
}

/// Three short bodies of other runs share the key with a fan-out of three.
/// The bodies of the fan-out end only when all of them run. So the fan-out
/// must use each place that the short bodies leave, in any order of the runs.
#[tokio::test]
async fn a_freed_key_starts_as_many_bodies_as_it_has_room() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(8);
    for n in 0..3 {
        rt.start_workflow("single", input("trio", n)).unwrap();
    }
    let calls = json!([10, 11, 12]);
    let exec = rt.start_workflow("groups", calls.clone()).unwrap();
    idle(&mut rt).await;
    assert_output(&rt, exec, &calls);
}

/// A body of a keyed fan-out fails for good. Each lane that waits for the
/// key still ends, and so does the pass.
#[tokio::test]
async fn a_failed_keyed_body_strands_no_lane() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(8);
    let names = ["keyed", "lost", "keyed", "keyed", "keyed"];
    rt.register_activity(&lost_info());
    let exec = rt.start_workflow("each", json!(names)).unwrap();
    let other = rt.start_workflow("wide", input("keyed", 4)).unwrap();
    idle(&mut rt).await;
    assert!(matches!(
        rt.outcome(exec).unwrap(),
        ExecutionOutcome::Failed { .. }
    ));
    assert_output(&rt, other, &json!([0, 1, 2, 3]));
    assert_eq!(meter.most(), 1);
}

/// Most lanes of a wide fan-out on one key have nothing to claim. The end of
/// a body must not make each of them read each waiting task again.
#[tokio::test]
async fn a_wide_keyed_fan_out_claims_in_linear_work() {
    const WIDTH: usize = 120;
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(50);
    let statements = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&statements);
    rt.observe_statements(move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    let width = i64::try_from(WIDTH).unwrap();
    let exec = rt.start_workflow("wide", input("keyed", width)).unwrap();
    idle(&mut rt).await;
    assert_output(&rt, exec, &json!((0..width).collect::<Vec<_>>()));
    assert_eq!(meter.most(), 1);
    let each = statements.load(Ordering::SeqCst) / WIDTH;
    assert!(each < 60, "{each} statements for each body");
}

// ── A body pays only for its own time ────────────────────────────────────────

/// Bodies that block the thread hold the other bodies of the drain. A body
/// that had its answer in time must not time out and run again.
#[tokio::test]
async fn a_blocking_body_spends_no_budget_of_another_body() {
    for name in ["answers", "beats"] {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, _path) = file_runtime(&dir);
        let meter = Meter::install(&mut rt, 1);
        rt.set_max_concurrent_activities(8);
        rt.register_activity_raw(
            "blocks",
            ActivitySpec::new(1, |input| {
                std::thread::sleep(Duration::from_millis(500));
                Ok(input)
            }),
        );
        let names = [name, "blocks", "blocks", "blocks"];
        let exec = rt.start_workflow("each", json!(names)).unwrap();
        idle(&mut rt).await;
        assert_output(&rt, exec, &json!([0, 1, 2, 3]));
        assert_eq!(meter.order(), [0], "{name} ran once");
    }
}

/// A commit that waits for another writer holds the other bodies too. It
/// spends no budget of a body that had its answer in time.
#[tokio::test]
async fn a_blocked_commit_spends_no_budget_of_another_body() {
    for name in ["answers", "beats"] {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, path) = file_runtime(&dir);
        let meter = Meter::install(&mut rt, 1);
        rt.set_max_concurrent_activities(8);
        rt.register_activity_raw(
            "locks",
            ActivitySpec::new(1, move |input| {
                let other = rusqlite::Connection::open(&path).map_err(|e| e.to_string())?;
                other
                    .execute_batch("BEGIN IMMEDIATE")
                    .map_err(|e| e.to_string())?;
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(1_500));
                    other.execute_batch("ROLLBACK").unwrap();
                });
                Ok(input)
            }),
        );
        let exec = rt.start_workflow("each", json!([name, "locks"])).unwrap();
        idle(&mut rt).await;
        assert_output(&rt, exec, &json!([0, 1]));
        assert_eq!(meter.order(), [0], "{name} ran once");
    }
}

/// A local activity runs inside its decision. The tasks of the runs that
/// decided before it must not wait for it, or they pass their start deadline.
#[tokio::test]
async fn a_local_activity_delays_no_earlier_run() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(8);
    let mut execs = Vec::new();
    for _ in 0..2 {
        execs.push((rt.start_workflow("single", input("prompt", 1)), json!(1)));
        execs.push((rt.start_workflow("local", json!(2)), json!(2)));
    }
    idle(&mut rt).await;
    for (exec, want) in execs {
        assert_output(&rt, exec.unwrap(), &want);
    }
    assert_eq!(meter.order().len(), 4, "each body ran once");
}

/// A simulation must give the same history each time. So an `_as_of` drive
/// runs the bodies of a fan-out one by one.
#[tokio::test]
async fn an_as_of_drive_runs_one_body_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(8);
    let now = jiff::Timestamp::now();
    let one = rt.start_workflow("wide", input("breathe", 4)).unwrap();
    rt.run_until_blocked_as_of(one, now).await.unwrap();
    rt.start_workflow("wide", input("breathe", 4)).unwrap();
    rt.start_workflow("wide", input("breathe", 4)).unwrap();
    while rt.poll_once_as_of(now).await.unwrap() {}
    assert_eq!(meter.most(), 1);
    assert_eq!(meter.order().len(), 12);
}

/// "No limit" is a valid cap.
#[tokio::test]
async fn the_largest_cap_drives() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    Meter::install(&mut rt, 2);
    rt.set_max_concurrent_activities(usize::MAX);
    let exec = rt.start_workflow("wide", input("meet", 2)).unwrap();
    idle(&mut rt).await;
    assert_output(&rt, exec, &json!([0, 1]));
}

// ── One run does not disturb another one ─────────────────────────────────────

/// The run deadline passes inside one body. That run times out, and the
/// other run of the pass goes on.
#[tokio::test]
async fn a_deadline_ends_only_its_own_run() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(4);
    let clock = TestClock::install(&mut rt, T0);
    *meter.clock.lock().unwrap() = Some(clock);
    let bounded = rt.start_workflow("bounded", json!(1)).unwrap();
    let free = rt.start_workflow("single", input("breathe", 5)).unwrap();
    idle(&mut rt).await;
    assert!(
        matches!(rt.outcome(bounded).unwrap(), ExecutionOutcome::Terminated(ref s) if s == "TIMED_OUT"),
        "{:?}",
        rt.outcome(bounded).unwrap()
    );
    let timed_out =
        |event: &WorkflowEvent| matches!(event, WorkflowEvent::WorkflowExecutionTimedOut { .. });
    assert_eq!(count(&rt.load_history(bounded).unwrap(), timed_out), 1);
    assert!(!task_states(&path, bounded).contains(&"RUNNING".to_owned()));
    assert_output(&rt, free, &json!(5));
}

/// A failed body ends its own run only.
#[tokio::test]
async fn a_failed_body_fails_only_its_own_run() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(4);
    let bad = rt.start_workflow("single", input("fails", 1)).unwrap();
    let good = rt.start_workflow("steps", json!(10)).unwrap();
    idle(&mut rt).await;
    assert!(matches!(
        rt.outcome(bad).unwrap(),
        ExecutionOutcome::Failed(_)
    ));
    assert_output(&rt, good, &json!(33));
    assert!(meter.order().contains(&1));
}

/// A run whose activity has no body errors, and the pass reports it. The
/// other runs of the pass end as they do in a serial pass.
#[tokio::test]
async fn an_unregistered_activity_stops_only_its_own_run() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(4);
    let broken = rt.start_workflow("single", input("nobody", 1)).unwrap();
    let good = (0..3)
        .map(|n| rt.start_workflow("steps", json!(n * 10)).unwrap())
        .collect::<Vec<_>>();
    let error = tokio::time::timeout(LIMIT, rt.run_until_idle())
        .await
        .expect("the drive hangs")
        .expect_err("the broken run is reported");
    assert!(error.to_string().contains("nobody"), "{error}");
    assert!(matches!(
        rt.outcome(broken).unwrap(),
        ExecutionOutcome::Running
    ));
    for (n, exec) in (0..).zip(good) {
        assert_output(&rt, exec, &json!(30 * n + 3));
    }
}

// ── A dropped drive ──────────────────────────────────────────────────────────

/// A dropped pass drops each body. The next drive runs each one again, so no
/// task stays `RUNNING`.
#[tokio::test]
async fn a_dropped_pass_strands_no_body() {
    for eager in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, path) = file_runtime(&dir);
        // Two bodies of a party of three: both wait.
        let meter = Meter::install(&mut rt, 3);
        rt.set_eager_activity_start(eager);
        rt.set_max_concurrent_activities(4);
        let a = rt.start_workflow("single", input("meet", 1)).unwrap();
        let b = rt.start_workflow("single", input("meet", 2)).unwrap();
        tokio::time::timeout(Duration::from_millis(200), rt.run_until_idle())
            .await
            .expect_err("both bodies wait");
        assert_eq!(meter.now.load(Ordering::SeqCst), 0, "each body is dropped");
        assert_eq!(task_states(&path, a), ["RUNNING"]);
        assert_eq!(task_states(&path, b), ["RUNNING"]);
        // The third member arrives, so the party is complete.
        let c = rt.start_workflow("single", input("meet", 3)).unwrap();
        idle(&mut rt).await;
        for (exec, n) in [(a, 1), (b, 2), (c, 3)] {
            assert_output(&rt, exec, &json!(n));
            assert_eq!(task_states(&path, exec), ["DONE"]);
        }
    }
}

/// A drive of one run leaves the bodies of each other run alone.
#[tokio::test]
async fn a_drive_of_one_run_runs_only_its_own_bodies() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let meter = Meter::install(&mut rt, 1);
    rt.set_max_concurrent_activities(4);
    let other = rt.start_workflow("single", input("breathe", 9)).unwrap();
    let exec = rt.start_workflow("single", input("breathe", 1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(meter.order(), [1]);
    assert_eq!(task_states(&path, other), Vec::<String>::new());
}
