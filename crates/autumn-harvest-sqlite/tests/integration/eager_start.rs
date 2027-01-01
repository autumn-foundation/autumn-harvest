//! The eager activity start of the inline drain.
//!
//! A cycle starts the first task that it schedules in its own transaction.
//! The drain then runs the body with no claim and no start transaction. Each
//! workflow here offers a progress chunk before it schedules. The runtime
//! hands that chunk to the sink after the commit and before the drain. So a
//! hook in the sink sees the file, and can change it, between the two.
//!
//! The Postgres twins are the tests of the eager start on the worker.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]
// The `#[activity]` macro reads its input param through expansion.
#![allow(clippy::used_underscore_binding)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::activity_progress::{
    ActivityProgress, ActivityProgressSink, WorkflowProgressSink,
};
use autumn_harvest::cost_hold::CostHold;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{
    ActivitySpec, ProgressSink, RunState, SqliteError, SqliteRuntime, StartOptions,
};
use rusqlite::Connection;
use serde_json::{Value, json};

use super::dispatch_support::{
    T0, TestClock, assert_completed, assert_replays, count, fail_inserts_of, file_runtime, heal,
    task_column, task_states,
};

// ── The hook between the commit and the drain ────────────────────────────────

/// What a test does between a commit and its drain.
type Hook = Box<dyn FnMut(&Path, ExecutionId) + Send>;

/// Calls the hook with the path of the file for each chunk of a cycle.
struct AtCommit {
    path: PathBuf,
    hook: Mutex<Hook>,
}

impl WorkflowProgressSink for AtCommit {
    fn publish_workflow(&self, exec: ExecutionId, _seq: u64, _chunk: Value) {
        (self.hook.lock().unwrap())(&self.path, exec);
    }
}

impl ActivityProgressSink for AtCommit {
    fn publish(&self, _progress: ActivityProgress) {}
}

impl ProgressSink for AtCommit {
    fn wake_durable(&self, _exec: ExecutionId) {}
}

/// Call `hook` after each commit of a cycle that offers a chunk.
fn at_commit(
    rt: &mut SqliteRuntime,
    path: &Path,
    hook: impl FnMut(&Path, ExecutionId) + Send + 'static,
) {
    rt.set_progress_sink(Some(Arc::new(AtCommit {
        path: path.to_owned(),
        hook: Mutex::new(Box::new(hook)),
    })));
}

/// The task states that each commit left.
type Commits = Arc<Mutex<Vec<Vec<String>>>>;

/// Record the task states of the run after each commit.
fn record_commits(rt: &mut SqliteRuntime, path: &Path) -> Commits {
    let commits = Commits::default();
    let sink = Arc::clone(&commits);
    at_commit(rt, path, move |path, exec| {
        sink.lock().unwrap().push(task_states(path, exec));
    });
    commits
}

/// Take what [`record_commits`] recorded so far.
fn taken(commits: &Commits) -> Vec<Vec<String>> {
    std::mem::take(&mut *commits.lock().unwrap())
}

// ── Workflows and activities ─────────────────────────────────────────────────

/// Offers a chunk, so that the hook runs after this cycle commits.
fn mark(ctx: &WorkflowContext) -> Result<(), String> {
    ctx.publish_progress(json!("commit"))
        .map_err(|e| e.to_string())
}

/// Runs the raw activity `input.name` with `input.n`, on `input.queue`.
#[workflow]
async fn eager_one(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    mark(ctx)?;
    ctx.execute_activity_raw(
        input["name"].as_str().unwrap_or_default(),
        input["n"].clone(),
        input["queue"].as_str().unwrap_or_default(),
    )
    .await
    .map_err(|e| e.to_string())
}

/// Runs `n` steps in sequence.
#[workflow]
async fn eager_steps(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let mut last = 0;
    for step in 0..n {
        mark(ctx)?;
        let out = ctx
            .execute_activity_raw("step", json!(step), "default")
            .await
            .map_err(|e| e.to_string())?;
        last = out.as_i64().unwrap_or(-1);
    }
    Ok(last)
}

/// Runs three steps at once, then one more.
#[workflow]
async fn eager_fan_out(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    mark(ctx)?;
    let (a, b, c) = tokio::join!(
        ctx.execute_activity_raw("step", json!(n), "default"),
        ctx.execute_activity_raw("step", json!(n + 1), "default"),
        ctx.execute_activity_raw("step", json!(n + 2), "default"),
    );
    mark(ctx)?;
    let last = ctx
        .execute_activity_raw("step", json!(n + 3), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!([
        last,
        a.map_err(|e| e.to_string())?,
        b.map_err(|e| e.to_string())?,
        c.map_err(|e| e.to_string())?,
    ]))
}

/// Arms a timer beside a step, so the cycle writes an event after the
/// schedule.
#[workflow]
async fn eager_step_and_timer(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    mark(ctx)?;
    let (step, timer) = tokio::join!(
        ctx.execute_activity_raw("step", json!(n), "default"),
        ctx.timer("nap", 5),
    );
    timer.map_err(|e| e.to_string())?;
    step.map_err(|e| e.to_string())
}

/// Hedges two steps and takes the first result.
#[workflow]
async fn eager_race(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    mark(ctx)?;
    let winner = ctx
        .race()
        .activity_raw("step", json!(n), "default")
        .activity_raw("step", json!(n + 1), "default")
        .run()
        .await
        .map_err(|e| e.to_string())?;
    winner.decode().map_err(|e| e.to_string())
}

/// Runs `hold_me` beside a step, a signal and a second step.
#[workflow]
async fn eager_after_older(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    mark(ctx)?;
    let (held, tail) = tokio::join!(
        ctx.execute_activity_raw("hold_me", json!(n), "default"),
        async {
            ctx.execute_activity_raw("step", json!(n + 1), "default")
                .await
                .map_err(|e| e.to_string())?;
            ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
            mark(ctx)?;
            ctx.execute_activity_raw("step", json!(n + 2), "default")
                .await
                .map_err(|e| e.to_string())
        },
    );
    Ok(json!([held.map_err(|e| e.to_string())?, tail?]))
}

/// Runs `eager_backs_off` beside a signal and a step.
#[workflow]
async fn eager_beside_backoff(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let (slow, step) = tokio::join!(
        ctx.execute_activity_raw("eager_backs_off", json!(n), "default"),
        async {
            ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
            ctx.execute_activity_raw("step", json!(n + 1), "default")
                .await
                .map_err(|e| e.to_string())
        },
    );
    Ok(json!([slow.map_err(|e| e.to_string())?, step?]))
}

/// Opens a session and runs one member on it.
#[workflow]
async fn eager_session(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    mark(ctx)?;
    let session = ctx
        .create_session(SessionOptions::new("default"))
        .await
        .map_err(|e| e.to_string())?;
    mark(ctx)?;
    let out = session
        .execute_activity(&eager_plain_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    session.complete().await.map_err(|e| e.to_string())?;
    Ok(out)
}

#[activity]
async fn eager_plain(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity(start_to_close = "30s", heartbeat_timeout = "10s")]
async fn eager_timed(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity(max_concurrent = 4)]
async fn eager_capped(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity(rate_limit_rps = 1000.0)]
async fn eager_limited(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity(requires = "gpu = true")]
async fn eager_requires(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity(circuit_breaker = autumn_harvest::policy::CircuitBreakerPolicy::new(
    5,
    Duration::from_secs(60),
    Duration::from_secs(60),
))]
async fn eager_breaker(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity]
async fn eager_short(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity]
async fn eager_short_beat(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Fails twice, and reports its attempt and its earlier starts.
#[activity(retry = RetryPolicy::fixed(3, Duration::ZERO))]
async fn eager_flaky(ctx: &ActivityContext, _n: i64) -> Result<Value, String> {
    let attempt = ctx.info().attempt;
    if attempt < 3 {
        return Err(format!("attempt {attempt}"));
    }
    Ok(json!([attempt, ctx.earlier_starts()]))
}

/// Fails once, and waits a minute for its second attempt.
#[activity(retry = RetryPolicy::fixed(2, Duration::from_secs(60)))]
async fn eager_backs_off(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if ctx.info().attempt < 2 {
        return Err("the first attempt".to_owned());
    }
    Ok(n)
}

/// Reports its attempt and its earlier starts.
#[activity]
async fn eager_starts(ctx: &ActivityContext, _n: i64) -> Result<Value, String> {
    Ok(json!([ctx.info().attempt, ctx.earlier_starts()]))
}

#[activity(schedule_to_close = "10s")]
async fn eager_closes(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity(schedule_to_start = "10s")]
async fn eager_starts_by(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Register each definition of this file. `step` returns its input and
/// records it in the returned list.
fn register(rt: &mut SqliteRuntime) -> Arc<Mutex<Vec<i64>>> {
    rt.set_worker_id("worker-1");
    rt.register_workflow(&eager_one_info());
    rt.register_workflow(&eager_steps_info());
    rt.register_workflow(&eager_fan_out_info());
    rt.register_workflow(&eager_step_and_timer_info());
    rt.register_workflow(&eager_race_info());
    rt.register_workflow(&eager_after_older_info());
    rt.register_workflow(&eager_session_info());
    rt.register_workflow(&eager_beside_backoff_info());
    rt.register_activity(&eager_plain_info());
    rt.register_activity(&eager_timed_info());
    rt.register_activity(&eager_capped_info());
    rt.register_activity(&eager_limited_info());
    rt.register_activity(&eager_requires_info());
    rt.register_activity(&eager_breaker_info());
    // The attribute takes whole seconds only.
    let short = Some(Duration::from_millis(900));
    let mut info = eager_short_info();
    info.default_start_to_close = short;
    rt.register_activity(&info);
    let mut info = eager_short_beat_info();
    info.default_heartbeat_timeout = short;
    rt.register_activity(&info);
    rt.register_activity(&eager_flaky_info());
    rt.register_activity(&eager_starts_info());
    rt.register_activity(&eager_backs_off_info());
    rt.register_activity(&eager_closes_info());
    rt.register_activity(&eager_starts_by_info());
    let runs: Arc<Mutex<Vec<i64>>> = Arc::default();
    for name in ["step", "hold_me"] {
        let runs = Arc::clone(&runs);
        rt.register_activity_raw(
            name,
            ActivitySpec::new(1, move |input: Value| {
                runs.lock()
                    .unwrap()
                    .push(input.as_i64().unwrap_or_default());
                Ok(input)
            }),
        );
    }
    runs
}

/// The input of [`eager_one`] for the activity `name`.
fn one(name: &str) -> Value {
    json!({ "name": name, "n": 7, "queue": "" })
}

// ── Reads ────────────────────────────────────────────────────────────────────

const fn is_start(event: &WorkflowEvent) -> bool {
    matches!(event, WorkflowEvent::ActivityStarted { .. })
}

/// The count of the starts in the history of `exec`.
fn starts(rt: &SqliteRuntime, exec: ExecutionId) -> usize {
    count(&rt.load_history(exec).unwrap(), is_start)
}

/// The history of `exec` with each id replaced by the order of its first
/// use, and with no timestamp. Two runs of one shape then compare equal.
fn shape(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<Value> {
    fn strip(value: &mut Value, ids: &mut BTreeMap<String, usize>) {
        match value {
            Value::Object(map) => map.values_mut().for_each(|value| strip(value, ids)),
            Value::Array(items) => items.iter_mut().for_each(|value| strip(value, ids)),
            Value::String(text) => {
                if text.parse::<uuid::Uuid>().is_ok() {
                    let next = ids.len();
                    let id = *ids.entry(text.clone()).or_insert(next);
                    *text = format!("id-{id}");
                } else if text.parse::<jiff::Timestamp>().is_ok() {
                    "time".clone_into(text);
                }
            }
            _ => {}
        }
    }
    let mut ids = BTreeMap::new();
    rt.load_history(exec)
        .unwrap()
        .iter()
        .map(|event| {
            let mut value = serde_json::to_value(event).unwrap();
            strip(&mut value, &mut ids);
            value
        })
        .collect()
}

/// Run `statement` on a second connection to the file.
fn execute(path: &Path, statement: &str, exec: ExecutionId) {
    let changed = Connection::open(path)
        .unwrap()
        .execute(statement, [exec.to_string()])
        .unwrap();
    assert_eq!(changed, 1, "{statement}");
}

// ── The happy path ───────────────────────────────────────────────────────────

/// The write transactions and the sync changes of a run of `n` steps.
async fn run_cost(eager: bool, n: i64) -> (usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    register(&mut rt);
    rt.set_eager_activity_start(eager);
    let begins = Arc::new(AtomicUsize::new(0));
    let pragmas = Arc::new(AtomicUsize::new(0));
    let exec = rt.start_workflow("eager_steps", json!(n)).unwrap();
    let (seen_begins, seen_pragmas) = (Arc::clone(&begins), Arc::clone(&pragmas));
    rt.observe_statements(move |trace| {
        if trace.sql.starts_with("BEGIN") {
            seen_begins.fetch_add(1, Ordering::SeqCst);
        } else if trace.sql.starts_with("PRAGMA synchronous") {
            seen_pragmas.fetch_add(1, Ordering::SeqCst);
        }
    })
    .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!(n - 1), "the run completes");
    (
        begins.load(Ordering::SeqCst),
        pragmas.load(Ordering::SeqCst),
    )
}

/// Each step of a sequential run drops its claim, its start transaction and
/// the last claim that finds nothing. No commit changes its sync level.
#[tokio::test]
async fn a_sequential_run_opens_no_claim_and_no_start_transaction() {
    let (queued, queued_pragmas) = run_cost(false, 5).await;
    let (eager, eager_pragmas) = run_cost(true, 5).await;
    assert_eq!(queued - eager, 3 * 5, "queued {queued}, eager {eager}");
    // Two transactions for each step, and one for the end of the run.
    assert_eq!(eager, 2 * 5 + 1);
    assert_eq!(eager_pragmas, 0);
    assert!(queued_pragmas > 0);
}

/// The switch is on by default. Off, the cycle leaves the task `PENDING`.
#[tokio::test]
async fn the_switch_is_on_by_default_and_turns_the_start_off() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    register(&mut rt);
    let commits = record_commits(&mut rt, &path);
    assert!(rt.eager_activity_start());
    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(7), "on");
    assert_eq!(taken(&commits), [["RUNNING"]]);

    rt.set_eager_activity_start(false);
    assert!(!rt.eager_activity_start());
    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(7), "off");
    assert_eq!(taken(&commits), [["PENDING"]]);
}

/// Each shape of a run writes the same history with the switch on and off,
/// and that history replays.
#[tokio::test]
async fn the_history_is_the_same_with_the_switch_on_and_off() {
    let shapes: [(&str, Value, autumn_harvest::WorkflowHandlerFn); 6] = [
        ("eager_steps", json!(3), eager_steps_info().handler),
        ("eager_fan_out", json!(1), eager_fan_out_info().handler),
        (
            "eager_step_and_timer",
            json!(1),
            eager_step_and_timer_info().handler,
        ),
        ("eager_race", json!(1), eager_race_info().handler),
        ("eager_one", one("eager_flaky"), eager_one_info().handler),
        ("eager_session", json!(1), eager_session_info().handler),
    ];
    for (name, input, handler) in shapes {
        let mut seen = Vec::new();
        for eager in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (mut rt, path) = file_runtime(&dir);
            register(&mut rt);
            rt.set_eager_activity_start(eager);
            let commits = record_commits(&mut rt, &path);
            let exec = rt.start_workflow(name, input.clone()).unwrap();
            let at = |ms| jiff::Timestamp::from_millisecond(T0 + ms).unwrap();
            let mut state = rt.run_until_blocked_as_of(exec, at(0)).await.unwrap();
            if matches!(state, RunState::WaitingTimer) {
                state = rt.run_until_blocked_as_of(exec, at(6_000)).await.unwrap();
            }
            assert!(matches!(state, RunState::Completed(_)), "{name}: {state:?}");
            let started = taken(&commits)
                .iter()
                .any(|states| states.contains(&"RUNNING".to_owned()));
            assert_eq!(started, eager && name != "eager_session", "{name}");
            assert_replays(name, handler, rt.load_history(exec).unwrap()).await;
            seen.push(shape(&rt, exec));
        }
        assert_eq!(seen[0], seen[1], "{name}");
    }
}

/// The outcome of each row of a cycle, in order.
#[derive(Default, Clone)]
struct Outcomes(Arc<Mutex<Vec<&'static str>>>);

impl autumn_harvest::telemetry::MetricsRecorder for Outcomes {
    fn record_activity_eager_start(&self, outcome: &'static str) {
        self.0.lock().unwrap().push(outcome);
    }
}

/// Each row of a cycle counts once, with its outcome. With the switch off,
/// nothing counts, as on Postgres.
#[tokio::test]
async fn each_row_counts_its_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    register(&mut rt);
    let outcomes = Outcomes::default();
    rt.set_metrics(Arc::new(outcomes.clone()));
    let exec = rt.start_workflow("eager_fan_out", json!(10)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let exec = rt.start_workflow("eager_one", one("eager_capped")).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let counted = std::mem::take(&mut *outcomes.0.lock().unwrap());
    assert_eq!(
        counted,
        [
            "started",
            "no_capacity",
            "no_capacity",
            "started",
            "concurrency_key"
        ]
    );

    rt.set_eager_activity_start(false);
    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert!(outcomes.0.lock().unwrap().is_empty());
}

/// With fair claims on, no cycle starts a task, and no row counts, as a
/// Postgres worker with fairness keys starts none. The claim then charges
/// the key of the run.
#[tokio::test]
async fn fair_claims_turn_the_eager_start_off() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    register(&mut rt);
    rt.set_fairness_keys(true);
    let outcomes = Outcomes::default();
    rt.set_metrics(Arc::new(outcomes.clone()));
    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert!(outcomes.0.lock().unwrap().is_empty());
    assert_eq!(starts(&rt, exec), 1, "the claim starts the task");
}

/// A hold and an unserved queue count by their own reason, also when the
/// runtime has a list of served queues.
#[tokio::test]
async fn a_hold_and_an_unserved_queue_count_by_their_own_reason() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    register(&mut rt);
    let outcomes = Outcomes::default();
    rt.set_metrics(Arc::new(outcomes.clone()));
    rt.set_served_queues(Some(vec!["default".to_owned()]));

    rt.pause_activity("step", "outage", "ops").unwrap();
    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.resume_activity("step").unwrap();
    let input = json!({ "name": "step", "n": 8, "queue": "other" });
    let exec = rt.start_workflow("eager_one", input).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(*outcomes.0.lock().unwrap(), ["held", "other_queue"]);
}

/// A row close to its total deadline goes to the queue, as on Postgres.
#[tokio::test]
async fn a_short_total_deadline_goes_to_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    register(&mut rt);
    // A frozen clock, so that a slow disk cannot use up the deadline.
    let _clock = TestClock::install(&mut rt, T0);
    let mut info = eager_closes_info();
    info.name = "eager_closes_soon";
    info.default_schedule_to_close = Some(Duration::from_millis(900));
    rt.register_activity(&info);
    let outcomes = Outcomes::default();
    rt.set_metrics(Arc::new(outcomes.clone()));
    let commits = record_commits(&mut rt, &path);
    for (name, state) in [
        ("eager_closes_soon", "PENDING"),
        ("eager_closes", "RUNNING"),
    ] {
        let exec = rt.start_workflow("eager_one", one(name)).unwrap();
        assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(7), name);
        assert_eq!(taken(&commits), [[state]], "{name}");
    }
    assert_eq!(*outcomes.0.lock().unwrap(), ["short_timeout", "started"]);
}

/// A fan-out starts its first branch and queues the rest. The bodies run in
/// their schedule order.
#[tokio::test]
async fn a_fan_out_starts_its_first_branch_only() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let runs = register(&mut rt);
    let commits = record_commits(&mut rt, &path);
    let exec = rt.start_workflow("eager_fan_out", json!(10)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!([13, 10, 11, 12]), "the fan-out completes");
    let commits = taken(&commits);
    assert_eq!(commits[0], ["RUNNING", "PENDING", "PENDING"]);
    assert_eq!(
        commits.last().unwrap(),
        &["DONE", "DONE", "DONE", "RUNNING"]
    );
    assert_eq!(*runs.lock().unwrap(), [10, 11, 12, 13]);
    assert_eq!(starts(&rt, exec), 4);
}

/// The winner of a race starts eagerly. The loser never starts, and its body
/// never runs.
#[tokio::test]
async fn a_race_starts_the_winner_and_never_the_loser() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let runs = register(&mut rt);
    let commits = record_commits(&mut rt, &path);
    let exec = rt.start_workflow("eager_race", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!(1), "the first branch wins");
    assert_eq!(taken(&commits)[0], ["RUNNING", "PENDING"]);
    assert_eq!(*runs.lock().unwrap(), [1]);
    assert_eq!(starts(&rt, exec), 1);
    assert_eq!(task_states(&path, exec), ["DONE", "CANCELLED"]);
}

/// A failed eager attempt goes through the queue for its retries. Each
/// attempt has one start.
#[tokio::test]
async fn a_failed_eager_attempt_retries_with_one_start_for_each_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    register(&mut rt);
    let commits = record_commits(&mut rt, &path);
    let exec = rt.start_workflow("eager_one", one("eager_flaky")).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!([3, 2]), "the third attempt succeeds");
    assert_eq!(taken(&commits), [["RUNNING"]]);
    assert_eq!(starts(&rt, exec), 3);
}

/// The start event of an open activity is in history when the run issues its
/// next command. That command is new, and it is not drift.
#[tokio::test]
async fn a_new_step_beside_a_started_activity_runs_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _) = file_runtime(&dir);
    let runs = register(&mut rt);
    let clock = TestClock::install(&mut rt, T0);
    let exec = rt.start_workflow("eager_beside_backoff", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(starts(&rt, exec), 1, "the first attempt started");

    rt.send_signal(exec, "go", json!(null)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(*runs.lock().unwrap(), [2], "the step waits for no retry");

    clock.advance(61_000);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!([1, 2]), "both ran");
    let handler = eager_beside_backoff_info().handler;
    let history = rt.load_history(exec).unwrap();
    assert_replays("eager_beside_backoff", handler, history).await;
}

// ── The refusals ─────────────────────────────────────────────────────────────

/// Each activity that needs a gate of the claim goes to the queue, and still
/// runs. A plain one and one with long timeouts start at once.
#[tokio::test]
async fn a_task_that_needs_a_gate_goes_to_the_queue() {
    for (name, state_at_commit) in [
        ("eager_plain", "RUNNING"),
        ("eager_timed", "RUNNING"),
        ("eager_capped", "PENDING"),
        ("eager_limited", "PENDING"),
        ("eager_requires", "PENDING"),
        ("eager_breaker", "PENDING"),
        ("eager_short", "PENDING"),
        ("eager_short_beat", "PENDING"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, path) = file_runtime(&dir);
        register(&mut rt);
        rt.set_worker_labels([("gpu", "true")]).unwrap();
        let commits = record_commits(&mut rt, &path);
        let exec = rt.start_workflow("eager_one", one(name)).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert_completed(&state, &json!(7), name);
        assert_eq!(taken(&commits), [[state_at_commit]], "{name}");
        assert_eq!(starts(&rt, exec), 1, "{name}");
    }
}

/// A run with a fairness key keeps each of its tasks on the queue.
#[tokio::test]
async fn a_run_with_a_fairness_key_goes_to_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    register(&mut rt);
    let commits = record_commits(&mut rt, &path);
    let exec = rt
        .start_workflow_with_options(
            "eager_one",
            one("step"),
            StartOptions::new().fairness_key("acme"),
        )
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!(7), "the claim runs it");
    assert_eq!(taken(&commits), [["PENDING"]]);
}

/// A session acquire and a session member go to the queue.
#[tokio::test]
async fn a_session_task_goes_to_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    register(&mut rt);
    let commits = record_commits(&mut rt, &path);
    let exec = rt.start_workflow("eager_session", json!(3)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!(3), "the session runs");
    for states in taken(&commits) {
        assert_eq!(states.last().unwrap(), "PENDING", "{states:?}");
    }
}

/// A held activity type, a held queue and a cost hold keep the task on the
/// queue. The next free task of the cycle starts in its place.
#[tokio::test]
async fn a_hold_keeps_the_task_on_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let runs = register(&mut rt);
    let commits = record_commits(&mut rt, &path);

    rt.pause_activity("step", "outage", "ops").unwrap();
    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    assert_eq!(taken(&commits), [["PENDING"]]);
    assert_eq!(starts(&rt, exec), 0);
    rt.resume_activity("step").unwrap();
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(7), "");
    assert_eq!(starts(&rt, exec), 1);

    rt.pause_queue("other", "outage", "ops").unwrap();
    let input = json!({ "name": "step", "n": 8, "queue": "other" });
    let exec = rt.start_workflow("eager_one", input).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    assert_eq!(taken(&commits), [["PENDING"]]);
    rt.resume_queue("other", "ops").unwrap();
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(8), "");

    let high = Arc::new(AtomicBool::new(true));
    let read = Arc::clone(&high);
    rt.set_cost_hold(Some(CostHold::new(
        move || read.load(Ordering::SeqCst),
        ["step"],
    )));
    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(taken(&commits), [["PENDING"]]);
    assert_eq!(starts(&rt, exec), 0);
    high.store(false, Ordering::SeqCst);
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(7), "");
    assert_eq!(*runs.lock().unwrap(), [7, 8, 7]);
}

/// An older ready task of the run starts first. A new task never passes it.
#[tokio::test]
async fn a_new_task_never_passes_an_older_ready_task() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let runs = register(&mut rt);
    let commits = record_commits(&mut rt, &path);
    rt.pause_activity("hold_me", "outage", "ops").unwrap();
    let exec = rt.start_workflow("eager_after_older", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    // The claim skips the held task too, so the second task starts at once.
    assert_eq!(taken(&commits), [["PENDING", "RUNNING"]]);
    assert_eq!(*runs.lock().unwrap(), [2]);

    rt.resume_activity("hold_me").unwrap();
    rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!([1, 3]), "both ran");
    assert_eq!(taken(&commits), [["PENDING", "DONE", "PENDING"]]);
    assert_eq!(*runs.lock().unwrap(), [2, 1, 3]);
}

/// A task of a queue that this runtime does not serve stays for the market.
#[tokio::test]
async fn a_task_of_an_unserved_queue_is_published_and_not_started() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let runs = register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    let commits = record_commits(&mut rt, &path);
    let input = json!({ "name": "step", "n": 7, "queue": "far" });
    let exec = rt.start_workflow("eager_one", input).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(taken(&commits), [["PENDING"]]);
    assert_eq!(starts(&rt, exec), 0);
    assert_eq!(rt.publish_remote_tasks(8).unwrap().len(), 1);
    assert!(runs.lock().unwrap().is_empty());

    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(7), "");
    assert_eq!(taken(&commits), [["RUNNING"]]);
}

/// A task with no registered body stays on the queue. Its first claim after
/// the registration freezes its defaults.
#[tokio::test]
async fn a_late_registration_goes_to_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    register(&mut rt);
    let commits = record_commits(&mut rt, &path);
    let exec = rt.start_workflow("eager_one", one("late")).unwrap();
    let error = rt.run_until_blocked(exec).await.unwrap_err();
    assert!(
        matches!(error, SqliteError::UnregisteredActivity(_)),
        "{error:?}"
    );
    assert_eq!(taken(&commits), [["PENDING"]]);
    assert_eq!(starts(&rt, exec), 0);
    rt.register_activity_raw("late", ActivitySpec::new(1, |input: Value| Ok(input)));
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(7), "");
    assert_eq!(starts(&rt, exec), 1);
}

/// A cycle that rolls back starts nothing. The next drive starts the task
/// once.
#[tokio::test]
async fn a_rolled_back_cycle_leaves_no_start() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let runs = register(&mut rt);
    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    fail_inserts_of(&path, "ActivityStarted");
    rt.run_until_blocked(exec).await.unwrap_err();
    assert_eq!(task_states(&path, exec), Vec::<String>::new());
    assert_eq!(rt.load_history(exec).unwrap().len(), 1);
    assert!(runs.lock().unwrap().is_empty());
    heal(&path);
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(7), "");
    assert_eq!(starts(&rt, exec), 1);
}

/// A cycle that ends at a history cap starts nothing. The start counts
/// toward the cap of the next cycle only, as a start of the claim does.
#[tokio::test]
async fn a_history_cap_reads_the_same_events_with_the_switch_on_and_off() {
    for cap in 1..=8 {
        let mut seen = Vec::new();
        for eager in [true, false] {
            let mut rt = SqliteRuntime::open_in_memory().unwrap();
            register(&mut rt);
            rt.set_eager_activity_start(eager);
            rt.set_history_event_hard_cap(Some(cap));
            let exec = rt.start_workflow("eager_steps", json!(2)).unwrap();
            let state = rt.run_until_blocked(exec).await.unwrap();
            seen.push((format!("{state:?}"), shape(&rt, exec)));
        }
        assert_eq!(seen[0], seen[1], "cap {cap}");
    }
}

// ── Between the commit and the body ──────────────────────────────────────────

/// A crash after the commit and before the body. The next open puts the task
/// back, and the body runs with a start of its own.
#[tokio::test]
async fn a_crash_before_the_body_runs_it_again_after_the_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    register(&mut rt);
    let crashed = dir.path().join("crashed.db");
    let image = crashed.clone();
    // The files at this instant are what a crash of the process leaves.
    at_commit(&mut rt, &path, move |path, _exec| {
        for suffix in ["", "-wal"] {
            let of = |path: &Path| PathBuf::from(format!("{}{suffix}", path.display()));
            std::fs::copy(of(path), of(&image)).unwrap();
        }
    });
    let exec = rt.start_workflow("eager_one", one("eager_starts")).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!([1, 0]), "no crash, no earlier start");
    drop(rt);

    assert_eq!(task_states(&crashed, exec), ["RUNNING"]);
    let mut rt = SqliteRuntime::open(&crashed).unwrap();
    register(&mut rt);
    assert_eq!(task_states(&crashed, exec), ["PENDING"]);
    assert_eq!(starts(&rt, exec), 1);
    let state = rt.run_until_blocked(exec).await.unwrap();
    // A reclaim spends no attempt. It counts as an earlier start.
    assert_completed(&state, &json!([1, 1]), "the body runs after the reopen");
    assert_eq!(starts(&rt, exec), 2);
    assert_eq!(
        task_column(&crashed, exec, "reclaims"),
        [Some("1".to_owned())]
    );
}

/// Hangs in its first run. Each later run reports its earlier starts.
fn hangs_once(rt: &mut SqliteRuntime) -> Arc<tokio::sync::Notify> {
    let entered = Arc::new(tokio::sync::Notify::new());
    let state = HangOnce {
        entered: Arc::clone(&entered),
        hung: AtomicBool::new(false),
    };
    assert!(rt.insert_shared_state(state).is_ok());
    rt.register_activity(&eager_hangs_once_info());
    entered
}

struct HangOnce {
    entered: Arc<tokio::sync::Notify>,
    hung: AtomicBool,
}

#[activity]
async fn eager_hangs_once(ctx: &ActivityContext, _n: i64) -> Result<u32, String> {
    let state = ctx.state::<HangOnce>().ok_or("no state")?;
    if !state.hung.swap(true, Ordering::SeqCst) {
        state.entered.notify_one();
        std::future::pending::<()>().await;
    }
    Ok(ctx.earlier_starts())
}

/// A dropped drive leaves the eager task to the next drive of the runtime.
#[tokio::test]
async fn a_dropped_drive_strands_no_eager_task() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    register(&mut rt);
    let entered = hangs_once(&mut rt);
    let exec = rt
        .start_workflow("eager_one", one("eager_hangs_once"))
        .unwrap();
    tokio::select! {
        state = rt.run_until_blocked(exec) => panic!("the body must hang: {state:?}"),
        () = entered.notified() => {}
    }
    assert_eq!(task_states(&path, exec), ["RUNNING"]);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!(1), "the next drive runs the body");
    assert_eq!(starts(&rt, exec), 2);
}

/// Another writer can end the task before its body. The claim is then not
/// current, and the body never runs.
#[tokio::test]
async fn a_lost_claim_runs_no_body() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let runs = register(&mut rt);
    at_commit(&mut rt, &path, |path, exec| {
        execute(
            path,
            "UPDATE harvest_tasks SET state = 'FAILED' WHERE exec_id = ?1 AND state = 'RUNNING'",
            exec,
        );
    });
    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    // The hook writes no terminal event, so the run stays open.
    let state = rt.run_until_blocked(exec).await;
    assert!(!matches!(state, Ok(RunState::Completed(_))), "{state:?}");
    assert!(runs.lock().unwrap().is_empty(), "no body runs");
    assert_eq!(task_states(&path, exec), ["FAILED"]);
    assert_eq!(starts(&rt, exec), 1);
}

/// Another writer pauses the run before the drain. The task goes back to the
/// queue at once, and it runs after the resume.
#[tokio::test]
async fn a_run_that_stops_before_the_drain_gives_the_task_back() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let runs = register(&mut rt);
    at_commit(&mut rt, &path, |path, exec| {
        execute(
            path,
            "UPDATE harvest_executions SET state = 'PAUSED' WHERE exec_id = ?1",
            exec,
        );
    });
    let exec = rt.start_workflow("eager_one", one("step")).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(!matches!(state, RunState::Completed(_)), "{state:?}");
    assert!(runs.lock().unwrap().is_empty());
    assert_eq!(task_states(&path, exec), ["PENDING"]);
    rt.set_progress_sink(None);
    execute(
        &path,
        "UPDATE harvest_executions SET state = 'RUNNING' WHERE exec_id = ?1",
        exec,
    );
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(7), "");
    assert_eq!(*runs.lock().unwrap(), [7]);
}

/// The total deadline can pass between the commit and the body. The task
/// then times out and runs no body.
#[tokio::test]
async fn a_total_deadline_that_passes_before_the_body_times_the_task_out() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    register(&mut rt);
    let clock = TestClock::install(&mut rt, T0);
    let moved = clock.clone();
    at_commit(&mut rt, &path, move |_path, _exec| moved.advance(11_000));
    let exec = rt.start_workflow("eager_one", one("eager_closes")).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let history = rt.load_history(exec).unwrap();
    let timed_out = |event: &WorkflowEvent| {
        matches!(
            event,
            WorkflowEvent::ActivityTimedOut {
                timeout_type: autumn_harvest::TimeoutType::ScheduleToClose,
                ..
            }
        )
    };
    assert_eq!(count(&history, timed_out), 1, "{history:?}");
}

/// The start budget ends at the commit, because the task started there.
#[tokio::test]
async fn a_start_budget_that_passes_after_the_commit_does_not_matter() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    register(&mut rt);
    let clock = TestClock::install(&mut rt, T0);
    let moved = clock.clone();
    at_commit(&mut rt, &path, move |path, exec| {
        assert_eq!(task_states(path, exec), ["RUNNING"]);
        moved.advance(11_000);
    });
    let exec = rt
        .start_workflow("eager_one", one("eager_starts_by"))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!(7), "the task started in its budget");
}
