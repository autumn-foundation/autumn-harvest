//! Tests of resident workflows on the `SQLite` runtime.
//!
//! A warm decision resumes the parked handler future with the new events. It
//! does not run the body from the top. Each workflow here counts the runs of
//! its body under its input, so a test can tell a resume from a replay.

// The `#[workflow]` macro references the input param through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use autumn_harvest::WorkflowEvent;
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{MetricsRecorder, ResidentOutcome};
use jiff::Timestamp;
use serde_json::{Value, json};

use crate::runtime::{ActivitySpec, RunState, SqliteRuntime};

/// The body runs of each workflow input.
static BODY_RUNS: Mutex<BTreeMap<i64, usize>> = Mutex::new(BTreeMap::new());

fn count_run(n: i64) {
    *BODY_RUNS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .entry(n)
        .or_default() += 1;
}

fn body_runs(n: i64) -> usize {
    BODY_RUNS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&n)
        .copied()
        .unwrap_or_default()
}

/// Four activities in sequence, then a signal wait.
#[workflow]
async fn steps(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    count_run(n);
    let mut out = Vec::new();
    for step in 0..4 {
        let result = ctx
            .execute_activity_raw("act", json!({"n": n, "step": step}), "default")
            .await
            .map_err(|e| e.to_string())?;
        out.push(result);
    }
    let signal: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    out.push(signal);
    Ok(json!(out))
}

/// A join of three activities, then one more activity.
#[workflow]
async fn fan_out(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    count_run(n);
    let calls = (0..3).map(|i| ctx.execute_activity_raw("act", json!({"n": n, "i": i}), "default"));
    let joined = futures::future::try_join_all(calls)
        .await
        .map_err(|e| e.to_string())?;
    let tail = ctx
        .execute_activity_raw("act", json!({"n": n, "tail": true}), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!([joined, tail]))
}

/// A signal wait, then a recorded clock read.
#[workflow]
async fn clock_after_signal(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    count_run(n);
    let _go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!(ctx.system_now().as_millisecond()))
}

/// One activity, then a signal wait, then one more activity.
#[workflow]
async fn act_wait_act(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    count_run(n);
    let first = ctx
        .execute_activity_raw("act", json!({"n": n, "step": 1}), "default")
        .await
        .map_err(|e| e.to_string())?;
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    let last = ctx
        .execute_activity_raw("act", json!({"n": n, "step": 2}), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!([first, go, last]))
}

fn runtime(dir: &tempfile::TempDir, name: &str) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(dir.path().join(name)).unwrap();
    rt.register_workflow(&steps_info());
    rt.register_workflow(&fan_out_info());
    rt.register_workflow(&clock_after_signal_info());
    rt.register_workflow(&act_wait_act_info());
    rt.register_activity_raw("act", ActivitySpec::new(1, Ok));
    rt
}

/// The stored form of each event, with the ids and the times that differ
/// between two runs taken out.
fn stored_form(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<Value> {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .map(|event| {
            let mut value = serde_json::to_value(event).unwrap();
            strip_volatile(&mut value);
            value
        })
        .collect()
}

fn strip_volatile(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for key in [
                "activity_id",
                "worker_id",
                "timer_id",
                "fire_at",
                "fires_at",
                "started_at",
                "scheduled_at",
                "completed_at",
                "received_at",
                "timestamp",
                "workflow_id",
                "execution_id",
                "attempt_started_at",
                "update_id",
            ] {
                map.remove(key);
            }
            map.values_mut().for_each(strip_volatile);
        }
        Value::Array(items) => items.iter_mut().for_each(strip_volatile),
        _ => {}
    }
}

/// Drive `steps` to its signal wait, signal it, and drive it to its end.
async fn drive_steps(rt: &mut SqliteRuntime, n: i64) -> (ExecutionId, Value) {
    let exec = rt.start_workflow("steps", json!(n)).unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
    rt.send_signal(exec, "go", json!("now")).unwrap();
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Completed(output) => (exec, output),
        other => panic!("the run must complete: {other:?}"),
    }
}

/// A recorder that keeps each resident outcome.
#[derive(Default)]
struct Outcomes(Mutex<Vec<ResidentOutcome>>);

impl MetricsRecorder for Outcomes {
    fn record_workflow_resident(&self, _workflow: &str, _queue: &str, outcome: ResidentOutcome) {
        self.0.lock().unwrap().push(outcome);
    }
}

/// The switch is on by default.
#[test]
fn resident_workflows_are_on_by_default() {
    let rt = SqliteRuntime::open_in_memory().unwrap();
    assert!(rt.resident_workflows());
}

/// A warm decision resumes the parked body. The body runs once for the
/// whole run, not once for each decision.
#[tokio::test]
async fn a_warm_decision_does_not_run_the_body_again() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "warm.db");
    drive_steps(&mut rt, 101).await;
    assert_eq!(body_runs(101), 1, "each decision after the first resumed");
}

/// With the switch off, each decision runs the body from the top.
#[tokio::test]
async fn the_switch_off_replays_each_decision() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "off.db");
    rt.set_resident_workflows(false);
    assert!(!rt.resident_workflows());
    drive_steps(&mut rt, 102).await;
    assert_eq!(body_runs(102), 6, "one run for each of the six decisions");
}

/// A resident run writes the history and returns the result of a run with
/// the switch off.
#[tokio::test]
async fn a_resident_run_matches_a_cold_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut warm = runtime(&dir, "warm.db");
    let mut cold = runtime(&dir, "cold.db");
    cold.set_resident_workflows(false);

    let (warm_exec, warm_output) = drive_steps(&mut warm, 103).await;
    let (cold_exec, cold_output) = drive_steps(&mut cold, 103).await;

    assert_eq!(warm_output, cold_output);
    assert_eq!(stored_form(&warm, warm_exec), stored_form(&cold, cold_exec));
}

/// A join resumes branch by branch, and the history matches a cold run.
#[tokio::test]
async fn a_join_resumes_and_matches_a_cold_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut warm = runtime(&dir, "warm.db");
    let mut cold = runtime(&dir, "cold.db");
    cold.set_resident_workflows(false);

    let warm_exec = warm.start_workflow("fan_out", json!(104)).unwrap();
    let warm_done = warm.run_until_blocked(warm_exec).await.unwrap();
    assert_eq!(body_runs(104), 1, "the join and the tail resumed");
    let cold_exec = cold.start_workflow("fan_out", json!(104)).unwrap();
    let cold_done = cold.run_until_blocked(cold_exec).await.unwrap();

    let (RunState::Completed(warm_output), RunState::Completed(cold_output)) =
        (&warm_done, &cold_done)
    else {
        panic!("both runs must complete: {warm_done:?} {cold_done:?}");
    };
    assert_eq!(warm_output, cold_output);
    assert_eq!(stored_form(&warm, warm_exec), stored_form(&cold, cold_exec));
}

/// The runtime records one resident outcome for each decision.
#[tokio::test]
async fn each_decision_records_a_resident_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "metrics.db");
    let outcomes = Arc::new(Outcomes::default());
    rt.set_metrics(outcomes.clone());
    drive_steps(&mut rt, 105).await;
    let seen = outcomes.0.lock().unwrap().clone();
    assert_eq!(seen.first(), Some(&ResidentOutcome::Cold), "{seen:?}");
    assert_eq!(seen.len(), 6, "{seen:?}");
    assert!(
        seen[1..]
            .iter()
            .all(|outcome| *outcome == ResidentOutcome::Hit),
        "{seen:?}"
    );
}

/// A resumed body reads the clock of its own cycle, not the clock of the
/// cycle that parked it.
#[tokio::test]
async fn a_resumed_body_reads_the_clock_of_its_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "clock.db");
    let exec = rt.start_workflow("clock_after_signal", json!(106)).unwrap();
    let parked_at = Timestamp::from_second(5_000_000).unwrap();
    let blocked = rt.run_until_blocked_as_of(exec, parked_at).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");

    let resumed_at = parked_at + jiff::SignedDuration::from_secs(60);
    rt.send_signal(exec, "go", json!(1)).unwrap();
    let done = rt.run_until_blocked_as_of(exec, resumed_at).await.unwrap();

    assert_eq!(body_runs(106), 1, "the decision resumed");
    let RunState::Completed(output) = done else {
        panic!("the run must complete: {done:?}");
    };
    assert_eq!(output, json!(resumed_at.as_millisecond()));
}

/// A drive with nothing new keeps a run that waits for a signal in memory.
/// It writes nothing and does not run the body again. The signal then
/// resumes the same body, and the run ends as a cold run ends.
#[tokio::test]
async fn an_idle_drive_keeps_a_signal_wait_resident() {
    let dir = tempfile::tempdir().unwrap();
    let mut warm = runtime(&dir, "warm.db");
    let mut cold = runtime(&dir, "cold.db");
    cold.set_resident_workflows(false);
    let outcomes = Arc::new(Outcomes::default());
    warm.set_metrics(outcomes.clone());
    let mut ends = Vec::new();
    for rt in [&mut warm, &mut cold] {
        let exec = rt.start_workflow("act_wait_act", json!(139)).unwrap();
        rt.run_until_idle().await.unwrap();
        let parked = stored_form(rt, exec);
        for _ in 0..3 {
            let blocked = rt.run_until_blocked(exec).await.unwrap();
            assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
        }
        assert_eq!(
            stored_form(rt, exec),
            parked,
            "an idle drive writes nothing"
        );
        if ends.is_empty() {
            assert_eq!(body_runs(139), 1, "an idle drive resumed");
        }
        rt.send_signal(exec, "go", json!("now")).unwrap();
        ends.push((exec, rt.run_until_blocked(exec).await.unwrap()));
        if ends.len() == 1 {
            assert_eq!(body_runs(139), 1, "the signal resumed the same body");
        }
    }
    let seen = outcomes.0.lock().unwrap().clone();
    assert!(!seen.contains(&ResidentOutcome::Declined), "{seen:?}");
    assert!(matches!(ends[0].1, RunState::Completed(_)), "{ends:?}");
    assert_eq!(format!("{:?}", ends[0].1), format!("{:?}", ends[1].1));
    assert_eq!(stored_form(&warm, ends[0].0), stored_form(&cold, ends[1].0));
}

/// A cancel after the park reaches the body. The body sees the cancel only
/// in a cold replay, so the decision replays.
#[tokio::test]
async fn a_cancel_after_the_park_replays_cold() {
    let dir = tempfile::tempdir().unwrap();
    let mut warm = runtime(&dir, "warm.db");
    let mut cold = runtime(&dir, "cold.db");
    cold.set_resident_workflows(false);
    let mut ends = Vec::new();
    for rt in [&mut warm, &mut cold] {
        let exec = rt.start_workflow("act_wait_act", json!(107)).unwrap();
        let blocked = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
        rt.cancel(exec, "stop").unwrap();
        ends.push((exec, rt.run_until_blocked(exec).await.unwrap()));
    }
    assert!(matches!(ends[0].1, RunState::Cancelled(_)), "{ends:?}");
    assert_eq!(format!("{:?}", ends[0].1), format!("{:?}", ends[1].1));
    assert_eq!(stored_form(&warm, ends[0].0), stored_form(&cold, ends[1].0));
}

/// A write of another connection drops the resident. The next decision
/// replays the stored history, so it reads the rewritten row.
#[tokio::test]
async fn a_write_of_another_connection_drops_the_resident() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "other.db");
    let exec = rt.start_workflow("act_wait_act", json!(108)).unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");

    let mut raw = rusqlite::Connection::open(dir.path().join("other.db")).unwrap();
    let changed = crate::append_only::with_guard_off(&mut raw, |tx| {
        tx.execute(
            "UPDATE harvest_events \
             SET event_json = replace(event_json, '\"step\":1', '\"step\":41') \
             WHERE exec_id = ?1 AND event_json LIKE '%ActivityCompleted%'",
            [exec.to_string()],
        )
    })
    .unwrap();
    assert_eq!(changed, 1, "one stored result changed");

    rt.send_signal(exec, "go", json!("now")).unwrap();
    let done = rt.run_until_blocked(exec).await.unwrap();
    let RunState::Completed(output) = done else {
        panic!("the run must complete: {done:?}");
    };
    assert_eq!(output[0], json!({"n": 108, "step": 41}));
    assert_eq!(body_runs(108), 2, "the second decision replayed");
}

/// A zero cache budget keeps no resident.
#[tokio::test]
async fn a_zero_budget_keeps_no_resident() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "zero.db");
    rt.set_history_cache_bytes(0);
    drive_steps(&mut rt, 109).await;
    assert_eq!(body_runs(109), 6);
}

/// A budget that holds the history but not the resident allowance keeps
/// the history alone.
#[tokio::test]
async fn a_budget_under_the_allowance_keeps_the_history_alone() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "small.db");
    rt.set_history_cache_bytes(4 * 1024);
    let exec = rt.start_workflow("steps", json!(110)).unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
    assert!(rt.history_cache.holds(exec), "the history fits");
    assert!(
        !rt.history_cache.holds_resident(exec),
        "the resident does not"
    );
    assert_eq!(body_runs(110), 5);
}

/// A parked run holds its resident. A run that ends leaves none.
#[tokio::test]
async fn an_ended_run_leaves_no_resident() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "ended.db");
    let exec = rt.start_workflow("act_wait_act", json!(111)).unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
    assert!(
        rt.history_cache.holds_resident(exec),
        "the parked run is resident"
    );
    rt.send_signal(exec, "go", json!("now")).unwrap();
    let done = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    assert!(!rt.history_cache.holds(exec));
    assert!(!rt.history_cache.holds_resident(exec));
}

/// A change of the shared state drops every resident, because a parked
/// context holds the old state.
#[tokio::test]
async fn a_new_shared_state_drops_the_residents() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "state.db");
    let exec = rt.start_workflow("act_wait_act", json!(112)).unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
    assert!(rt.history_cache.holds_resident(exec));
    rt.set_shared_state(autumn_harvest::context::SharedState::default());
    assert!(!rt.history_cache.holds_resident(exec));
    assert!(rt.history_cache.holds(exec), "the history stays warm");
}

/// An update after the park writes its events to history. The resume rules
/// decline that delta, so the decision replays, and the run ends as a cold
/// run ends.
#[tokio::test]
async fn an_update_after_the_park_replays_cold() {
    let dir = tempfile::tempdir().unwrap();
    let mut warm = runtime(&dir, "warm.db");
    let mut cold = runtime(&dir, "cold.db");
    cold.set_resident_workflows(false);
    let mut ends = Vec::new();
    for rt in [&mut warm, &mut cold] {
        rt.register_update(&peek_info());
        let exec = rt.start_workflow("act_wait_act", json!(113)).unwrap();
        let blocked = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
        let answer = rt.update(exec, "peek", json!(5)).await.unwrap();
        assert_eq!(answer, json!(6));
        rt.send_signal(exec, "go", json!("now")).unwrap();
        ends.push((exec, rt.run_until_blocked(exec).await.unwrap()));
    }
    assert!(matches!(ends[0].1, RunState::Completed(_)), "{ends:?}");
    assert_eq!(format!("{:?}", ends[0].1), format!("{:?}", ends[1].1));
    assert_eq!(stored_form(&warm, ends[0].0), stored_form(&cold, ends[1].0));
}

/// An update of `act_wait_act` that adds one to its input.
#[update(workflow = "act_wait_act")]
#[allow(clippy::unused_async)] // The update macro takes an async fn.
async fn peek(_ctx: &WorkflowContext, value: i64) -> Result<i64, String> {
    Ok(value + 1)
}

/// A stored event type, for a test that reads one event.
fn type_of(event: &WorkflowEvent) -> String {
    serde_json::to_value(event).unwrap()["type"]
        .as_str()
        .unwrap()
        .to_string()
}

/// The history of a resident run holds no event that a cold run lacks.
#[tokio::test]
async fn a_resident_run_adds_no_event() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "types.db");
    let (exec, _) = drive_steps(&mut rt, 114).await;
    let types: Vec<String> = rt.load_history(exec).unwrap().iter().map(type_of).collect();
    assert_eq!(types.first().map(String::as_str), Some("WorkflowStarted"));
    assert_eq!(types.last().map(String::as_str), Some("WorkflowCompleted"));
    assert_eq!(
        types.iter().filter(|t| *t == "ActivityCompleted").count(),
        4,
        "{types:?}"
    );
}

/// A cycle whose commit fails keeps no resident. The next decision replays
/// cold, and the run then resumes as usual.
#[tokio::test]
async fn a_failed_commit_keeps_no_resident() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "failed.db");
    let exec = rt.start_workflow("act_wait_act", json!(115)).unwrap();

    let raw = rusqlite::Connection::open(dir.path().join("failed.db")).unwrap();
    raw.execute_batch(
        "CREATE TRIGGER refuse_insert BEFORE INSERT ON harvest_events \
         BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .unwrap();
    assert!(
        rt.run_until_blocked(exec).await.is_err(),
        "the commit fails"
    );
    assert!(!rt.history_cache.holds_resident(exec));

    raw.execute_batch("DROP TRIGGER refuse_insert;").unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
    assert!(rt.history_cache.holds_resident(exec));
    rt.send_signal(exec, "go", json!("now")).unwrap();
    let done = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    assert_eq!(
        body_runs(115),
        2,
        "the retry replayed, then each cycle resumed"
    );
}

/// A terminate ends the run outside its cycle. The parked workflow and the
/// cached history go at once.
#[tokio::test]
async fn a_terminate_drops_the_resident() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "terminate.db");
    let exec = rt.start_workflow("act_wait_act", json!(116)).unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
    assert!(rt.history_cache.holds_resident(exec));
    rt.terminate(exec, "stop").unwrap();
    assert!(!rt.history_cache.holds_resident(exec));
    assert!(!rt.history_cache.holds(exec));
}

/// A seal that a cascade writes on the connection drops the resident at the
/// next sweep, as a cancel of another run does.
#[tokio::test]
async fn a_seal_on_the_connection_drops_the_resident() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "cascade.db");
    let exec = rt.start_workflow("act_wait_act", json!(117)).unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
    assert!(rt.history_cache.holds_resident(exec));
    crate::composition::cancel_execution(
        &rt.conn,
        exec,
        "parent closed",
        0,
        crate::runtime::Fire::Off,
    )
    .unwrap();
    assert!(rt.history_cache.holds_resident(exec), "no sweep ran yet");
    rt.forget_sealed_strikes().unwrap();
    assert!(!rt.history_cache.holds_resident(exec));
}

/// A seal that rolls back leaves the resident in place.
#[tokio::test]
async fn a_rolled_back_seal_keeps_the_resident() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "rollback.db");
    let exec = rt.start_workflow("act_wait_act", json!(118)).unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
    {
        let tx = rt.conn.transaction().unwrap();
        crate::composition::cancel_execution(&tx, exec, "undone", 0, crate::runtime::Fire::Off)
            .unwrap();
        drop(tx);
    }
    rt.forget_sealed_strikes().unwrap();
    assert!(rt.history_cache.holds_resident(exec));
    rt.send_signal(exec, "go", json!("now")).unwrap();
    let done = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    assert_eq!(body_runs(118), 1, "the run resumed after the rollback");
}

/// An activity for the cap tests. The tests read only its info.
#[activity]
#[allow(clippy::unused_async)]
async fn capped(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// A new activity input cap drops every resident, because a parked context
/// holds the caps that it was built with. The same cap keeps the residents.
#[tokio::test]
async fn a_new_activity_cap_drops_the_residents() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir, "cap.db");
    rt.register_activity(&capped_info());
    let exec = rt.start_workflow("act_wait_act", json!(113)).unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
    assert!(rt.history_cache.holds_resident(exec));
    rt.register_activity(&capped_info());
    assert!(rt.history_cache.holds_resident(exec), "the same cap");
    rt.register_activity(&autumn_harvest::ActivityInfo {
        max_input_bytes: Some(8 * 1024 * 1024),
        ..capped_info()
    });
    assert!(!rt.history_cache.holds_resident(exec));
    assert!(rt.history_cache.holds(exec), "the history stays warm");
}
