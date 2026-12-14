//! Each operator override field that Postgres honors, on the `SQLite` backend.
//!
//! An override is a [`WorkflowSchedulePatch`] that wins over the code value of
//! a schedule. Each test mirrors a Postgres override or update test. Only
//! `queue_name` stays refused. The tests use a settable clock, so no test
//! sleeps.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::policy::{
    CatchupPolicy, JitterPolicy, OverlapPolicy, RetryPolicy, Schedule, SkipPolicy,
    WorkflowSchedule, compute_jitter_offset,
};
use autumn_harvest::prelude::*;
use autumn_harvest::schedule_patch::WorkflowSchedulePatch;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ExecutionFilter, ExecutionSummary, ScheduleDecision, ScheduleSummary, SqliteError,
    SqliteRuntime, Stored, schedule_id,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// Returns its input, so a run shows the input that the fire gave it.
#[workflow]
async fn echo(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Waits for `go`, so the run stays active.
#[workflow]
async fn hold(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Fails every time. It has no retry of its own.
#[workflow]
async fn boom(_ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    Err("boom".to_string())
}

/// 2026-01-01T00:00:00Z in epoch milliseconds. It is a US federal holiday.
const T0: i64 = 1_767_225_600_000;
const MINUTE: i64 = 60_000;
const DAY: i64 = 24 * 60 * MINUTE;

/// A runtime whose clock reads `clock`, with every test workflow registered.
fn runtime_at(path: &std::path::Path, clock: &Arc<AtomicI64>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    let clock = clock.clone();
    rt.set_clock(move || Timestamp::from_millisecond(clock.load(Ordering::SeqCst)).unwrap());
    rt.register_workflow(&echo_info());
    rt.register_workflow(&hold_info());
    rt.register_workflow(&boom_info());
    rt
}

fn every_minute(workflow: &str) -> WorkflowSchedule {
    WorkflowSchedule::new(workflow, Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!({"env": "A"}))
}

/// Set `patch` as the override of `workflow`, as an operator.
fn set(rt: &mut SqliteRuntime, workflow: &str, patch: &WorkflowSchedulePatch) {
    rt.set_schedule_override(workflow, patch, "ops", Some("incident"))
        .unwrap_or_else(|e| panic!("the override is honored: {e}"));
}

/// The runs of `workflow`, oldest first.
fn runs(rt: &SqliteRuntime, workflow: &str) -> Vec<ExecutionSummary> {
    let mut rows = rt
        .list_executions(&ExecutionFilter::new().workflow_name(workflow))
        .unwrap()
        .executions;
    rows.reverse();
    rows
}

fn state(row: &ExecutionSummary) -> String {
    match &row.state {
        Stored::Value(state) => state.clone(),
        other => panic!("no state: {other:?}"),
    }
}

fn input(rt: &SqliteRuntime, row: &ExecutionSummary) -> Value {
    match rt.describe(row.execution_id().unwrap()).unwrap().input_json {
        Stored::Value(json) => serde_json::from_str(&json).unwrap(),
        other => panic!("no input: {other:?}"),
    }
}

fn summary(rt: &SqliteRuntime, workflow: &str) -> ScheduleSummary {
    rt.list_schedules()
        .unwrap()
        .into_iter()
        .find(|s| s.workflow_name == workflow)
        .expect("the schedule exists")
}

/// The decision of `name` with `reason`, newest first.
fn decision(rt: &SqliteRuntime, name: &str, reason: &str) -> ScheduleDecision {
    let rows = rt.schedule_decisions(Some(name)).unwrap();
    let codes: Vec<String> = rows.iter().map(|d| d.reason_code.clone()).collect();
    rows.into_iter()
        .find(|d| d.reason_code == reason)
        .unwrap_or_else(|| panic!("no {reason} decision: {codes:?}"))
}

/// Set the clock to `at` and run one pass.
async fn poll_at(rt: &mut SqliteRuntime, clock: &Arc<AtomicI64>, at: i64) {
    clock.store(at, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
}

/// The history of `row`.
fn history(rt: &SqliteRuntime, row: &ExecutionSummary) -> Vec<WorkflowEvent> {
    rt.load_history(row.execution_id().unwrap()).unwrap()
}

/// Replay `history` of the workflow `name` on the core engine.
async fn assert_replays(history: Vec<WorkflowEvent>, name: &str) {
    let handler = match name {
        "echo" => echo_info().handler,
        "hold" => hold_info().handler,
        other => panic!("no handler for {other}"),
    };
    let report = WorkflowReplayer::new()
        .register_fn(name, handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

const fn retry_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 2,
        initial_interval: Duration::from_secs(600),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_secs(600),
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

// Each field that Postgres honors is stored, read back and applied. Only
// `queue_name` is refused, by name, and the refusal writes nothing.
#[tokio::test]
async fn each_honored_override_field_is_stored_and_applied() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&echo_info());
    rt.upsert_schedule(&every_minute("echo")).unwrap();
    let end_at = Timestamp::from_millisecond(T0 + 30 * DAY).unwrap();
    let patch = WorkflowSchedulePatch {
        input: Some(json!({"env": "B"})),
        catchup: Some(true),
        jitter: Some(Duration::from_secs(20)),
        overlap_policy: Some(OverlapPolicy::BufferAll),
        buffer_all_max: Some(7),
        calendar: Some(Some("us-federal-holidays".to_string())),
        skip_policy: Some(SkipPolicy::RunNextBusinessDay),
        consecutive_failure_limit: Some(Some(4)),
        end_at: Some(Some(end_at)),
        max_runs: Some(Some(9)),
        catchup_policy: Some(Some(CatchupPolicy::MostRecent)),
        retry_policy: Some(Some(retry_policy())),
        ..WorkflowSchedulePatch::default()
    };
    let effective = rt
        .set_schedule_override("echo", &patch, "ops", None)
        .expect("Postgres honors every field");
    assert_eq!(effective.input, json!({"env": "B"}));
    assert_eq!(effective.buffer_all_max, 7);

    let stored = rt
        .schedule_override("echo")
        .unwrap()
        .expect("an override")
        .fields;
    assert_eq!(stored.input, Some(json!({"env": "B"})));
    assert_eq!(stored.catchup, Some(true));
    assert_eq!(stored.jitter, Some(Duration::from_secs(20)));
    assert_eq!(stored.overlap_policy, Some(OverlapPolicy::BufferAll));
    assert_eq!(stored.buffer_all_max, Some(7));
    assert_eq!(
        stored.calendar,
        Some(Some("us-federal-holidays".to_string()))
    );
    assert_eq!(stored.skip_policy, Some(SkipPolicy::RunNextBusinessDay));
    assert_eq!(stored.consecutive_failure_limit, Some(Some(4)));
    assert_eq!(stored.end_at, Some(Some(end_at)));
    assert_eq!(stored.max_runs, Some(Some(9)));
    assert_eq!(stored.catchup_policy, Some(Some(CatchupPolicy::MostRecent)));
    assert_eq!(
        stored
            .retry_policy
            .and_then(|p| p.map(|p| p.initial_interval)),
        Some(Duration::from_secs(600))
    );

    let row = summary(&rt, "echo");
    assert_eq!(row.input, json!({"env": "B"}));
    assert!(row.catchup);
    assert_eq!(row.catchup_policy, CatchupPolicy::MostRecent);
    assert_eq!(row.jitter, Duration::from_secs(20));
    assert_eq!(row.overlap_policy, OverlapPolicy::BufferAll);
    assert_eq!(row.buffer_all_max, 7);
    assert_eq!(row.calendar.as_deref(), Some("us-federal-holidays"));
    assert_eq!(row.skip_policy, SkipPolicy::RunNextBusinessDay);
    assert_eq!(row.consecutive_failure_limit, Some(4));
    assert_eq!(row.end_at, Some(end_at));
    assert_eq!(row.max_runs, Some(9));
    assert_eq!(row.retry_policy.map(|p| p.max_attempts), Some(2));

    let queue = WorkflowSchedulePatch {
        queue_name: Some("other".to_string()),
        ..WorkflowSchedulePatch::default()
    };
    let err = rt
        .set_schedule_override("echo", &queue, "ops", None)
        .unwrap_err();
    assert!(
        matches!(&err, SqliteError::Unsupported(m) if m.starts_with("WorkflowSchedulePatch.queue_name ")),
        "{err}"
    );
    assert_eq!(
        rt.schedule_override("echo")
            .unwrap()
            .unwrap()
            .fields
            .max_runs,
        Some(Some(9)),
        "the refusal writes nothing"
    );
}

// A JSON null clears a code value. The stored override keeps the null, and
// it survives a reopen that upserts the code value again.
#[tokio::test]
async fn a_null_override_clears_a_code_value_across_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("null.db");
    let clock = Arc::new(AtomicI64::new(T0));
    let code = every_minute("echo")
        .with_calendar(Some("weekends-off".to_string()))
        .with_consecutive_failure_limit(3)
        .with_end_at(Timestamp::from_millisecond(T0 + 30 * DAY).unwrap())
        .with_max_runs(5)
        .with_catchup_policy(CatchupPolicy::MostRecent)
        .with_retry_policy(retry_policy());
    let mut rt = runtime_at(&path, &clock);
    rt.upsert_schedule(&code).unwrap();
    let clear = WorkflowSchedulePatch {
        calendar: Some(None),
        consecutive_failure_limit: Some(None),
        end_at: Some(None),
        max_runs: Some(None),
        catchup_policy: Some(None),
        retry_policy: Some(None),
        ..WorkflowSchedulePatch::default()
    };
    set(&mut rt, "echo", &clear);
    drop(rt);

    let mut rt = runtime_at(&path, &clock);
    rt.upsert_schedule(&code).unwrap();
    let stored = rt.schedule_override("echo").unwrap().unwrap().fields;
    assert_eq!(stored.calendar, Some(None), "a JSON null is kept");
    assert_eq!(stored.consecutive_failure_limit, Some(None));
    assert_eq!(stored.end_at, Some(None));
    assert_eq!(stored.max_runs, Some(None));
    assert_eq!(stored.catchup_policy, Some(None));
    assert!(matches!(stored.retry_policy, Some(None)));
    let row = summary(&rt, "echo");
    assert_eq!(row.calendar, None);
    assert_eq!(row.consecutive_failure_limit, None);
    assert_eq!(row.end_at, None);
    assert_eq!(row.max_runs, None);
    assert_eq!(row.catchup_policy, CatchupPolicy::SkipAll);
    assert!(row.retry_policy.is_none());
}

// The next fire takes the override input. A patch of another field keeps
// it, a redeploy does not change it, and a clear restores the code input.
#[tokio::test]
async fn the_next_fire_takes_the_overridden_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.db");
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&path, &clock);
    rt.upsert_schedule(&every_minute("echo")).unwrap();
    set(
        &mut rt,
        "echo",
        &WorkflowSchedulePatch {
            input: Some(json!({"env": "B"})),
            ..WorkflowSchedulePatch::default()
        },
    );
    set(
        &mut rt,
        "echo",
        &WorkflowSchedulePatch {
            max_active_runs: Some(2),
            ..WorkflowSchedulePatch::default()
        },
    );
    drop(rt);
    let mut rt = runtime_at(&path, &clock);
    rt.upsert_schedule(&every_minute("echo").with_input(json!({"env": "C"})))
        .unwrap();
    assert_eq!(summary(&rt, "echo").input, json!({"env": "B"}));

    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    rt.run_until_idle().await.unwrap();
    assert!(rt.clear_schedule_override("echo").unwrap());
    assert_eq!(summary(&rt, "echo").input, json!({"env": "C"}));
    poll_at(&mut rt, &clock, T0 + 2 * MINUTE).await;
    rt.run_until_idle().await.unwrap();

    let rows = runs(&rt, "echo");
    let inputs: Vec<Value> = rows.iter().map(|row| input(&rt, row)).collect();
    assert_eq!(inputs, vec![json!({"env": "B"}), json!({"env": "C"})]);
    for row in &rows {
        assert_eq!(state(row), "COMPLETED");
        assert_replays(history(&rt, row), "echo").await;
    }
}

// A `max_runs` override bounds the dispatches. A null override removes
// the bound and reopens the schedule, as a Postgres update does.
#[tokio::test]
async fn a_max_runs_override_exhausts_then_a_null_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("max.db"), &clock);
    rt.upsert_schedule(&every_minute("echo")).unwrap();
    set(
        &mut rt,
        "echo",
        &WorkflowSchedulePatch {
            max_runs: Some(Some(1)),
            ..WorkflowSchedulePatch::default()
        },
    );
    for k in 1..=3 {
        poll_at(&mut rt, &clock, T0 + k * MINUTE).await;
    }
    assert_eq!(runs(&rt, "echo").len(), 1);
    let row = summary(&rt, "echo");
    assert_eq!(row.exhausted_reason.as_deref(), Some("max_runs_exhausted"));
    assert_eq!(row.next_run_at, None);

    set(
        &mut rt,
        "echo",
        &WorkflowSchedulePatch {
            max_runs: Some(None),
            ..WorkflowSchedulePatch::default()
        },
    );
    let row = summary(&rt, "echo");
    assert_eq!(row.exhausted_at, None, "no bound is left");
    poll_at(&mut rt, &clock, T0 + 4 * MINUTE).await;
    assert_eq!(runs(&rt, "echo").len(), 2);
}

// An `end_at` override that is already past ends the schedule at once.
#[tokio::test]
async fn a_past_end_at_override_exhausts_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0 + 10 * MINUTE));
    let mut rt = runtime_at(&dir.path().join("end.db"), &clock);
    rt.upsert_schedule(&every_minute("echo")).unwrap();
    set(
        &mut rt,
        "echo",
        &WorkflowSchedulePatch {
            end_at: Some(Some(Timestamp::from_millisecond(T0).unwrap())),
            ..WorkflowSchedulePatch::default()
        },
    );
    let row = summary(&rt, "echo");
    assert_eq!(row.exhausted_reason.as_deref(), Some("end_at_reached"));
    poll_at(&mut rt, &clock, T0 + 20 * MINUTE).await;
    assert!(
        runs(&rt, "echo").is_empty(),
        "an ended schedule fires no run"
    );
}

// A jitter override moves the fire to the jittered time of its slot.
#[tokio::test]
async fn a_jitter_override_waits_for_its_offset() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("jitter.db"), &clock);
    rt.upsert_schedule(&every_minute("echo")).unwrap();
    let jitter = Duration::from_secs(30);
    set(
        &mut rt,
        "echo",
        &WorkflowSchedulePatch {
            jitter: Some(jitter),
            ..WorkflowSchedulePatch::default()
        },
    );
    let slot = T0 + MINUTE;
    let offset = compute_jitter_offset(
        schedule_id("echo"),
        Timestamp::from_millisecond(slot).unwrap(),
        jitter,
    );
    let due = slot + i64::try_from(offset.as_nanos().div_ceil(1_000_000)).unwrap();
    assert!(due > slot, "the seed gives a non-zero offset");
    assert_eq!(rt.next_wake_at().unwrap(), Some(due));
    poll_at(&mut rt, &clock, slot).await;
    assert!(runs(&rt, "echo").is_empty(), "the slot waits");
    poll_at(&mut rt, &clock, due).await;
    assert_eq!(runs(&rt, "echo").len(), 1);
}

// The stored jitter is whole seconds, as in the Postgres `jitter_secs`
// column of an override.
#[tokio::test]
async fn a_jitter_override_is_stored_in_whole_seconds() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&echo_info());
    rt.upsert_schedule(&every_minute("echo")).unwrap();
    set(
        &mut rt,
        "echo",
        &WorkflowSchedulePatch {
            jitter: Some(Duration::from_millis(2_500)),
            ..WorkflowSchedulePatch::default()
        },
    );
    let stored = rt.schedule_override("echo").unwrap().unwrap().fields;
    assert_eq!(stored.jitter, Some(Duration::from_secs(2)));
    assert_eq!(summary(&rt, "echo").jitter, Duration::from_secs(2));
}

// A catch-up override fires every missed slot. The legacy flag mirrors the
// policy, as the Postgres `catchup` column does.
#[tokio::test]
async fn a_catchup_policy_override_fires_the_missed_slots() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("catchup.db"), &clock);
    rt.upsert_schedule(&every_minute("echo")).unwrap();
    set(
        &mut rt,
        "echo",
        &WorkflowSchedulePatch {
            catchup_policy: Some(Some(CatchupPolicy::Unbounded)),
            overlap_policy: Some(OverlapPolicy::AllowAll),
            ..WorkflowSchedulePatch::default()
        },
    );
    let row = summary(&rt, "echo");
    assert!(row.catchup, "the legacy flag mirrors the policy");
    assert_eq!(row.catchup_policy, CatchupPolicy::Unbounded);
    poll_at(&mut rt, &clock, T0 + 5 * MINUTE + 30_000).await;
    assert_eq!(runs(&rt, "echo").len(), 5);
}

// A calendar override suppresses a slot on an excluded day.
#[tokio::test]
async fn a_calendar_override_skips_an_excluded_day() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("calendar.db"), &clock);
    rt.upsert_schedule(&every_minute("echo")).unwrap();
    set(
        &mut rt,
        "echo",
        &WorkflowSchedulePatch {
            calendar: Some(Some("us-federal-holidays".to_string())),
            skip_policy: Some(SkipPolicy::Skip),
            ..WorkflowSchedulePatch::default()
        },
    );
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    assert!(runs(&rt, "echo").is_empty(), "new year's day is excluded");
    assert_eq!(decision(&rt, "echo", "calendar").decision, "skipped");
}

// A failure limit override pauses the schedule at the limit.
#[tokio::test]
async fn a_failure_limit_override_auto_pauses() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("auto.db"), &clock);
    rt.upsert_schedule(&every_minute("boom").with_input(json!(1)))
        .unwrap();
    set(
        &mut rt,
        "boom",
        &WorkflowSchedulePatch {
            consecutive_failure_limit: Some(Some(1)),
            ..WorkflowSchedulePatch::default()
        },
    );
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    rt.run_until_idle().await.unwrap();
    assert!(summary(&rt, "boom").auto_paused_at.is_some());
    poll_at(&mut rt, &clock, T0 + 2 * MINUTE).await;
    assert_eq!(runs(&rt, "boom").len(), 1, "the schedule is paused");
}

// A retry policy override wins over the type policy.
#[tokio::test]
async fn a_retry_policy_override_wins() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("retry.db"), &clock);
    rt.upsert_schedule(&every_minute("boom").with_input(json!(1)))
        .unwrap();
    set(
        &mut rt,
        "boom",
        &WorkflowSchedulePatch {
            retry_policy: Some(Some(retry_policy())),
            ..WorkflowSchedulePatch::default()
        },
    );
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    rt.run_until_idle().await.unwrap();
    let states: Vec<String> = runs(&rt, "boom").iter().map(state).collect();
    assert_eq!(states, vec!["FAILED", "RUNNING"], "the retry waits");
}

// A lower `buffer_all_max` trims the buffer to the oldest slots. A policy
// that does not buffer clears it. Both are the Postgres update rules.
#[tokio::test]
async fn an_overlap_override_trims_then_clears_the_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("buffer.db"), &clock);
    rt.upsert_schedule(
        &WorkflowSchedule::new("hold", Schedule::Interval(Duration::from_secs(60)))
            .with_input(json!(1))
            .with_overlap_policy(OverlapPolicy::BufferAll)
            .with_buffer_all_max(5),
    )
    .unwrap();
    for k in 1..=4 {
        poll_at(&mut rt, &clock, T0 + k * MINUTE).await;
    }
    let buffered = |rt: &SqliteRuntime| -> Vec<i64> {
        summary(rt, "hold")
            .buffered_runs
            .iter()
            .map(|t| t.as_millisecond())
            .collect()
    };
    assert_eq!(
        buffered(&rt),
        vec![T0 + 2 * MINUTE, T0 + 3 * MINUTE, T0 + 4 * MINUTE]
    );

    set(
        &mut rt,
        "hold",
        &WorkflowSchedulePatch {
            buffer_all_max: Some(1),
            ..WorkflowSchedulePatch::default()
        },
    );
    assert_eq!(buffered(&rt), vec![T0 + 2 * MINUTE], "the oldest stays");

    set(
        &mut rt,
        "hold",
        &WorkflowSchedulePatch {
            overlap_policy: Some(OverlapPolicy::Skip),
            ..WorkflowSchedulePatch::default()
        },
    );
    assert!(buffered(&rt).is_empty(), "skip keeps no buffer");

    let first = runs(&rt, "hold")[0].execution_id().unwrap();
    rt.send_signal(first, "go", json!(null)).unwrap();
    rt.run_until_idle().await.unwrap();
    poll_at(&mut rt, &clock, T0 + 4 * MINUTE + 1_000).await;
    let rows = runs(&rt, "hold");
    assert_eq!(rows.len(), 1, "no buffered slot drains");
    assert_replays(history(&rt, &rows[0]), "hold").await;
}
