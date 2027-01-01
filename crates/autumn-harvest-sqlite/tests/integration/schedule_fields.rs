//! The schedule fields that Postgres honors, on the `SQLite` backend.
//!
//! Each test mirrors a Postgres scheduler test. The tests cover catch-up,
//! the overlap policies, the run bounds, the failure limit and jitter. They
//! also cover calendars, the schedule retry policy and the DAG gate. The tests use a settable clock,
//! so no test sleeps.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::policy::{
    CatchupPolicy, JitterPolicy, OverlapPolicy, RetryPolicy, Schedule, SkipPolicy,
    WorkflowSchedule, compute_jitter_offset,
};
use autumn_harvest::prelude::*;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{
    ExecutionFilter, ExecutionSummary, ScheduleDecision, ScheduleSummary, ScheduleTrigger,
    SqliteRuntime, Stored, schedule_id, schedule_id_on,
};
use jiff::Timestamp;
use serde_json::json;

#[workflow]
async fn tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Waits for `go`, so the run stays active. It checks for a cancel before
/// the wait, so a cancelled or terminated history replays.
#[workflow]
async fn hold(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    if ctx.is_cancelled() {
        return Ok(());
    }
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Fails while [`FAIL`] is set. It has no retry.
#[workflow]
async fn flaky(_ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    if FAIL.load(Ordering::SeqCst) {
        return Err("boom".to_string());
    }
    Ok(())
}

static FAIL: AtomicBool = AtomicBool::new(true);

/// Fails every time. It has no retry of its own.
#[workflow]
async fn boom(_ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    Err("boom".to_string())
}

/// Fails every time. Its start throttle allows one start an hour.
#[workflow(throttle(rate = "1/h", burst = 1))]
async fn paced_boom(_ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    Err("boom".to_string())
}

/// Waits for `go` with a 30-second execution timeout.
#[workflow(execution_timeout = "30s")]
async fn short_lived(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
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
    rt.register_workflow(&tick_info());
    rt.register_workflow(&hold_info());
    rt.register_workflow(&flaky_info());
    rt.register_workflow(&boom_info());
    rt.register_workflow(&short_lived_info());
    rt.register_workflow(&paced_boom_info());
    rt
}

fn every_minute(workflow: &str) -> WorkflowSchedule {
    WorkflowSchedule::new(workflow, Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!(5))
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

fn workflow_id(row: &ExecutionSummary) -> String {
    match &row.workflow_id {
        Stored::Value(id) => id.clone(),
        other => panic!("no workflow id: {other:?}"),
    }
}

fn summary(rt: &SqliteRuntime, workflow: &str) -> ScheduleSummary {
    rt.list_schedules()
        .unwrap()
        .into_iter()
        .find(|s| s.workflow_name == workflow)
        .expect("the schedule exists")
}

fn next_run_at(rt: &SqliteRuntime, workflow: &str) -> Option<i64> {
    summary(rt, workflow)
        .next_run_at
        .map(Timestamp::as_millisecond)
}

/// The reason codes of the decisions of `name`, oldest first.
fn reasons(rt: &SqliteRuntime, name: &str) -> Vec<String> {
    let mut rows: Vec<ScheduleDecision> = rt.schedule_decisions(Some(name)).unwrap();
    rows.reverse();
    rows.into_iter().map(|d| d.reason_code).collect()
}

/// The decision of `name` with `reason`, newest first.
fn decision(rt: &SqliteRuntime, name: &str, reason: &str) -> ScheduleDecision {
    rt.schedule_decisions(Some(name))
        .unwrap()
        .into_iter()
        .find(|d| d.reason_code == reason)
        .unwrap_or_else(|| panic!("no {reason} decision: {:?}", reasons(rt, name)))
}

/// Set the clock to `at` and run one pass.
async fn poll_at(rt: &mut SqliteRuntime, clock: &Arc<AtomicI64>, at: i64) {
    clock.store(at, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
}

/// The slot id of `workflow` at `slot` epoch milliseconds.
fn slot_id(workflow: &str, slot: i64) -> String {
    format!("sched:{workflow}:{}", slot / 1000)
}

/// The history of `row`.
fn history(rt: &SqliteRuntime, row: &ExecutionSummary) -> Vec<WorkflowEvent> {
    rt.load_history(row.execution_id().unwrap()).unwrap()
}

/// Replay `history` of the workflow `name` on the core engine.
async fn assert_replays(history: Vec<WorkflowEvent>, name: &str) {
    let handler = match name {
        "tick" => tick_info().handler,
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

// Each field that Postgres accepts is stored and reported, the queue
// included.
#[tokio::test]
async fn every_field_that_postgres_accepts_is_stored() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&tick_info());
    let end_at = Timestamp::from_millisecond(T0 + DAY).unwrap();
    let schedule = every_minute("tick")
        .with_catchup_policy(CatchupPolicy::MostRecent)
        .with_overlap_policy(OverlapPolicy::BufferAll)
        .with_buffer_all_max(7)
        .with_calendar(Some("us-federal-holidays".to_string()))
        .with_skip_policy(SkipPolicy::RunNextBusinessDay)
        .with_end_at(end_at)
        .with_max_runs(9)
        .with_consecutive_failure_limit(4)
        .with_retry_policy(RetryPolicy::fixed(3, Duration::from_secs(5)))
        .with_jitter(Duration::from_secs(20))
        .with_execution_timeout(Duration::from_secs(5))
        .with_chain_execution_timeout(Duration::from_secs(9));
    rt.upsert_schedule(&schedule).expect("Postgres accepts it");
    let row = summary(&rt, "tick");
    assert_eq!(row.catchup_policy, CatchupPolicy::MostRecent);
    assert_eq!(row.overlap_policy, OverlapPolicy::BufferAll);
    assert_eq!(row.buffer_all_max, 7);
    assert_eq!(row.calendar.as_deref(), Some("us-federal-holidays"));
    assert_eq!(row.skip_policy, SkipPolicy::RunNextBusinessDay);
    assert_eq!(row.end_at, Some(end_at));
    assert_eq!(row.max_runs, Some(9));
    assert_eq!(row.consecutive_failure_limit, Some(4));
    assert_eq!(row.jitter, Duration::from_secs(20));
    assert_eq!(row.retry_policy.map(|p| p.max_attempts), Some(3));
    assert_eq!(row.runs_started, 0);

    rt.upsert_schedule(&every_minute("tick").with_queue_name("other"))
        .expect("a schedule queue is honored");
    assert_eq!(summary(&rt, "tick").config.queue_name, "other");
    rt.upsert_schedule(&every_minute("tick").with_all_writable_shards())
        .expect("all_writable_shards is honored");
}

// One file is one writable shard. So an `all_writable_shards` schedule fires
// once, as on a Postgres deployment with one shard. The history replays.
#[tokio::test]
async fn all_writable_shards_fires_once_on_one_file() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("h.db"), &clock);
    rt.upsert_schedule(&every_minute("tick").with_all_writable_shards())
        .unwrap();
    poll_at(&mut rt, &clock, T0 + MINUTE).await;

    let rows = runs(&rt, "tick");
    assert_eq!(rows.len(), 1, "one run for the one file");
    assert_eq!(workflow_id(&rows[0]), slot_id("tick", T0 + MINUTE));
    assert!(rows[0].execution_id().unwrap().shard().is_unencoded());
    assert_replays(history(&rt, &rows[0]), "tick").await;
}

/// The router of the slot set `{0, 8192}`.
fn two_slot_router() -> ShardRouter {
    let slots = vec![ShardId::new(0), ShardId::new(8192)];
    ShardRouter::new(slots.clone(), slots, ShardId::new(0))
}

/// A runtime at `clock` on a file claimed as `slot` of [`two_slot_router`].
fn slot_runtime_at(path: &std::path::Path, clock: &Arc<AtomicI64>, slot: i32) -> SqliteRuntime {
    let mut rt = runtime_at(path, clock);
    rt.claim_shard(ShardId::new(slot), &format!("slot-{slot:05}"))
        .unwrap();
    rt.set_shard_router(Some(two_slot_router()));
    rt
}

// Each slot file holds its own row of an `all_writable_shards` schedule.
// A fire mints an id of its slot. Off the default slot, the schedule key
// names the slot, so two slots never share a workflow id. Each history
// replays.
#[tokio::test]
async fn each_slot_fires_its_own_row_under_a_key_of_its_slot() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    for (slot, key) in [(0, "tick".to_string()), (8192, "tick@8192".to_string())] {
        let path = dir.path().join(format!("slot-{slot}.db"));
        let mut rt = slot_runtime_at(&path, &clock, slot);
        clock.store(T0, Ordering::SeqCst);
        rt.upsert_schedule(&every_minute("tick").with_all_writable_shards())
            .unwrap();
        poll_at(&mut rt, &clock, T0 + MINUTE).await;

        let rows = runs(&rt, "tick");
        assert_eq!(rows.len(), 1, "slot {slot}");
        assert_eq!(workflow_id(&rows[0]), slot_id(&key, T0 + MINUTE));
        let exec = rows[0].execution_id().unwrap();
        assert_eq!(exec.shard(), ShardId::new(slot), "slot {slot}");
        assert_replays(history(&rt, &rows[0]), "tick").await;
    }
}

// The schedule id of a row names its slot off the default slot, as the
// workflow ids of its fires do. On the default slot and on a file with no
// slot it is the id of the name.
#[test]
fn a_schedule_id_names_its_slot_off_the_default_slot() {
    assert_eq!(schedule_id_on("tick", None), schedule_id("tick"));
    let off = schedule_id_on("tick", Some(ShardId::new(8192)));
    assert_ne!(off, schedule_id("tick"));
    assert_eq!(off, schedule_id_on("tick", Some(ShardId::new(8192))));
    assert_ne!(off, schedule_id_on("tick", Some(ShardId::new(4096))));
    assert_eq!(off.get_version_num(), 5);
}

// `catchup = true` fires every missed slot, as Postgres `Unbounded` does.
// Each run takes the id of its own slot.
#[tokio::test]
async fn catchup_fires_every_missed_slot() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("all.db"), &clock);
    rt.upsert_schedule(
        &every_minute("tick")
            .with_catchup(true)
            .with_overlap_policy(OverlapPolicy::AllowAll),
    )
    .unwrap();
    poll_at(&mut rt, &clock, T0 + 5 * MINUTE + 30_000).await;
    let ids: Vec<String> = runs(&rt, "tick").iter().map(workflow_id).collect();
    let want: Vec<String> = (1..=5).map(|k| slot_id("tick", T0 + k * MINUTE)).collect();
    assert_eq!(ids, want);
    assert_eq!(next_run_at(&rt, "tick"), Some(T0 + 6 * MINUTE));
    rt.run_until_idle().await.unwrap();
    assert_replays(history(&rt, &runs(&rt, "tick")[0]), "tick").await;
}

// `MostRecent` fires the newest missed slot and records the drops.
#[tokio::test]
async fn most_recent_fires_one_and_records_drops() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("recent.db"), &clock);
    rt.upsert_schedule(&every_minute("tick").with_catchup_policy(CatchupPolicy::MostRecent))
        .unwrap();
    poll_at(&mut rt, &clock, T0 + 5 * MINUTE + 30_000).await;
    let ids: Vec<String> = runs(&rt, "tick").iter().map(workflow_id).collect();
    assert_eq!(ids, vec![slot_id("tick", T0 + 5 * MINUTE)]);
    let row = summary(&rt, "tick");
    assert_eq!(row.last_catchup_dropped, 4);
    assert!(row.last_catchup_at.is_some());
    let dropped = decision(&rt, "tick", "catchup_window_exceeded");
    assert_eq!(dropped.decision, "skipped");
    assert_eq!(dropped.detail.unwrap()["dropped"], json!(4));
    assert_eq!(decision(&rt, "tick", "fired_ok").decision, "fired");
}

// `Window` fires only the slots inside the window.
#[tokio::test]
async fn window_fires_only_in_window_slots() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("window.db"), &clock);
    rt.upsert_schedule(
        &every_minute("tick")
            .with_catchup_policy(CatchupPolicy::Window(Duration::from_secs(150)))
            .with_overlap_policy(OverlapPolicy::AllowAll),
    )
    .unwrap();
    poll_at(&mut rt, &clock, T0 + 5 * MINUTE + 30_000).await;
    let ids: Vec<String> = runs(&rt, "tick").iter().map(workflow_id).collect();
    let want: Vec<String> = (3..=5).map(|k| slot_id("tick", T0 + k * MINUTE)).collect();
    assert_eq!(ids, want);
    assert_eq!(summary(&rt, "tick").last_catchup_dropped, 2);
}

// `BufferOne` keeps one slot while the run is active, drops the next, and
// starts the kept slot once the run ends.
#[tokio::test]
async fn buffer_one_buffers_then_drains_when_the_run_ends() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("one.db"), &clock);
    rt.upsert_schedule(&every_minute("hold").with_overlap_policy(OverlapPolicy::BufferOne))
        .unwrap();
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    poll_at(&mut rt, &clock, T0 + 2 * MINUTE).await;
    let buffered: Vec<i64> = summary(&rt, "hold")
        .buffered_runs
        .iter()
        .map(|t| t.as_millisecond())
        .collect();
    assert_eq!(buffered, vec![T0 + 2 * MINUTE]);
    poll_at(&mut rt, &clock, T0 + 3 * MINUTE).await;
    assert_eq!(
        reasons(&rt, "hold"),
        vec!["fired_ok", "overlap_buffered", "buffered_slot_full"]
    );
    assert_eq!(runs(&rt, "hold").len(), 1);

    let first = runs(&rt, "hold")[0].execution_id().unwrap();
    rt.send_signal(first, "go", json!(null)).unwrap();
    rt.run_until_idle().await.unwrap();
    poll_at(&mut rt, &clock, T0 + 3 * MINUTE + 1_000).await;
    let rows = runs(&rt, "hold");
    assert_eq!(rows.len(), 2);
    assert_eq!(workflow_id(&rows[1]), slot_id("hold", T0 + 2 * MINUTE));
    assert!(
        summary(&rt, "hold").buffered_runs.is_empty(),
        "the drain empties the buffer"
    );
    assert_replays(history(&rt, &rows[0]), "hold").await;
}

// `BufferAll` keeps up to `buffer_all_max` slots, then drops.
#[tokio::test]
async fn buffer_all_caps_at_buffer_all_max() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("all_max.db"), &clock);
    rt.upsert_schedule(
        &every_minute("hold")
            .with_overlap_policy(OverlapPolicy::BufferAll)
            .with_buffer_all_max(2),
    )
    .unwrap();
    for k in 1..=4 {
        poll_at(&mut rt, &clock, T0 + k * MINUTE).await;
    }
    assert_eq!(summary(&rt, "hold").buffered_runs.len(), 2);
    assert_eq!(
        reasons(&rt, "hold"),
        vec![
            "fired_ok",
            "overlap_buffered",
            "overlap_buffered",
            "buffer_full"
        ]
    );
}

// `CancelOther` cancels the oldest run and starts the new slot.
#[tokio::test]
async fn cancel_other_cancels_the_oldest_and_starts_the_slot() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("cancel.db"), &clock);
    rt.upsert_schedule(&every_minute("hold").with_overlap_policy(OverlapPolicy::CancelOther))
        .unwrap();
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    poll_at(&mut rt, &clock, T0 + 2 * MINUTE).await;
    rt.run_until_idle().await.unwrap();
    let rows = runs(&rt, "hold");
    let states: Vec<String> = rows.iter().map(state).collect();
    assert_eq!(states, vec!["CANCELLED", "RUNNING"]);
    assert_replays(history(&rt, &rows[0]), "hold").await;
}

// `TerminateOther` ends the oldest run `TERMINATED` and starts the slot.
// The terminated history replays.
#[tokio::test]
async fn terminate_other_terminates_the_oldest_and_starts_the_slot() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("terminate.db"), &clock);
    rt.upsert_schedule(&every_minute("hold").with_overlap_policy(OverlapPolicy::TerminateOther))
        .unwrap();
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    poll_at(&mut rt, &clock, T0 + 2 * MINUTE).await;
    let rows = runs(&rt, "hold");
    let states: Vec<String> = rows.iter().map(state).collect();
    assert_eq!(states, vec!["TERMINATED", "RUNNING"]);
    assert_replays(history(&rt, &rows[0]), "hold").await;
}

// A manual trigger waits only under `Skip`, as on Postgres. So a trigger of
// a buffer schedule at its run limit starts its run.
#[tokio::test]
async fn a_trigger_of_a_buffer_schedule_at_its_limit_fires() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("trigger.db"), &clock);
    rt.upsert_schedule(&every_minute("hold").with_overlap_policy(OverlapPolicy::BufferOne))
        .unwrap();
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    let fired = rt.trigger_schedule("hold", false, None);
    assert!(
        matches!(fired, Ok(ScheduleTrigger::Fired { .. })),
        "{fired:?}"
    );
    let states: Vec<String> = runs(&rt, "hold").iter().map(state).collect();
    assert_eq!(states, vec!["RUNNING", "RUNNING"]);
}

// A manual trigger run is not an overlap target, as on Postgres. The slot
// waits for capacity instead.
#[tokio::test]
async fn a_manual_trigger_run_is_not_an_overlap_target() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("manual.db"), &clock);
    rt.upsert_schedule(&every_minute("hold").with_overlap_policy(OverlapPolicy::TerminateOther))
        .unwrap();
    let ScheduleTrigger::Fired { .. } = rt.trigger_schedule("hold", false, None).unwrap() else {
        panic!("the trigger starts a run");
    };
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    let states: Vec<String> = runs(&rt, "hold").iter().map(state).collect();
    assert_eq!(states, vec!["RUNNING"]);
    assert_eq!(
        decision(&rt, "hold", "max_active_runs_reached").decision,
        "skipped"
    );
}

// A slot at or past `end_at` exhausts the schedule. It fires no run.
#[tokio::test]
async fn end_at_exhausts_the_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("end.db"), &clock);
    let end_at = Timestamp::from_millisecond(T0 + MINUTE + 30_000).unwrap();
    rt.upsert_schedule(&every_minute("tick").with_end_at(end_at))
        .unwrap();
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    assert_eq!(runs(&rt, "tick").len(), 1, "a slot before end_at fires");
    let row = summary(&rt, "tick");
    assert_eq!(row.exhausted_reason.as_deref(), Some("end_at_reached"));
    assert!(row.exhausted_at.is_some());
    assert_eq!(row.next_run_at, None);
    assert_eq!(decision(&rt, "tick", "end_at_reached").decision, "skipped");
    poll_at(&mut rt, &clock, T0 + 10 * MINUTE).await;
    assert_eq!(
        runs(&rt, "tick").len(),
        1,
        "an exhausted schedule stays put"
    );
}

// `max_runs` bounds the dispatches. A wider limit reopens the schedule.
#[tokio::test]
async fn max_runs_exhausts_then_a_wider_limit_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("max.db"), &clock);
    rt.upsert_schedule(&every_minute("tick").with_max_runs(2))
        .unwrap();
    for k in 1..=4 {
        poll_at(&mut rt, &clock, T0 + k * MINUTE).await;
    }
    assert_eq!(runs(&rt, "tick").len(), 2);
    let row = summary(&rt, "tick");
    assert_eq!(row.runs_started, 2);
    assert_eq!(row.exhausted_reason.as_deref(), Some("max_runs_exhausted"));
    assert_eq!(row.next_run_at, None);

    rt.upsert_schedule(&every_minute("tick").with_max_runs(3))
        .unwrap();
    let row = summary(&rt, "tick");
    assert_eq!(
        row.exhausted_at, None,
        "a wider limit clears the exhaustion"
    );
    assert_eq!(
        row.next_run_at.map(Timestamp::as_millisecond),
        Some(T0 + 5 * MINUTE)
    );
    poll_at(&mut rt, &clock, T0 + 5 * MINUTE).await;
    assert_eq!(runs(&rt, "tick").len(), 3);
}

// A paused schedule consumes no budget.
#[tokio::test]
async fn a_paused_schedule_consumes_no_budget() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("paused.db"), &clock);
    rt.upsert_schedule(&every_minute("tick").with_max_runs(1))
        .unwrap();
    rt.pause_schedule("tick").unwrap();
    poll_at(&mut rt, &clock, T0 + 3 * MINUTE).await;
    assert_eq!(summary(&rt, "tick").runs_started, 0);
    rt.resume_schedule("tick").unwrap();
    poll_at(&mut rt, &clock, T0 + 4 * MINUTE).await;
    assert_eq!(runs(&rt, "tick").len(), 1);
}

// Consecutive failures of scheduled runs pause the schedule at the limit.
// A resume clears the pause and the count.
#[tokio::test]
async fn consecutive_failures_auto_pause_the_schedule() {
    FAIL.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("auto.db"), &clock);
    rt.upsert_schedule(&every_minute("boom").with_consecutive_failure_limit(2))
        .unwrap();
    for k in 1..=2 {
        poll_at(&mut rt, &clock, T0 + k * MINUTE).await;
        rt.run_until_idle().await.unwrap();
    }
    let row = summary(&rt, "boom");
    assert_eq!(row.consecutive_failure_count, 2);
    assert!(row.auto_paused_at.is_some());
    poll_at(&mut rt, &clock, T0 + 3 * MINUTE).await;
    assert_eq!(
        runs(&rt, "boom").len(),
        2,
        "an auto-paused schedule does not fire"
    );

    rt.resume_schedule("boom").unwrap();
    let row = summary(&rt, "boom");
    assert_eq!(row.consecutive_failure_count, 0);
    assert_eq!(row.auto_paused_at, None);
    poll_at(&mut rt, &clock, T0 + 4 * MINUTE).await;
    assert_eq!(runs(&rt, "boom").len(), 3);
}

// A completed run resets the count. A failed trigger run does not count.
#[tokio::test]
async fn a_completed_run_resets_the_failure_count() {
    FAIL.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("reset.db"), &clock);
    rt.upsert_schedule(&every_minute("flaky").with_consecutive_failure_limit(3))
        .unwrap();
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    rt.run_until_idle().await.unwrap();
    rt.trigger_schedule("flaky", false, None).unwrap();
    rt.run_until_idle().await.unwrap();
    assert_eq!(summary(&rt, "flaky").consecutive_failure_count, 1);
    FAIL.store(false, Ordering::SeqCst);
    poll_at(&mut rt, &clock, T0 + 2 * MINUTE).await;
    rt.run_until_idle().await.unwrap();
    assert_eq!(summary(&rt, "flaky").consecutive_failure_count, 0);
}

// A jittered slot fires at its deterministic offset. The run keeps the id
// of the slot, and the wake time is the jittered time.
#[tokio::test]
async fn a_jittered_slot_waits_for_its_offset() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("jitter.db"), &clock);
    let jitter = Duration::from_secs(30);
    rt.upsert_schedule(&every_minute("tick").with_jitter(jitter))
        .unwrap();
    let slot = T0 + MINUTE;
    let offset = compute_jitter_offset(
        schedule_id("tick"),
        Timestamp::from_millisecond(slot).unwrap(),
        jitter,
    );
    let due = slot + i64::try_from(offset.as_nanos().div_ceil(1_000_000)).unwrap();
    assert!(due > slot, "the seed gives a non-zero offset");
    assert_eq!(rt.next_wake_at().unwrap(), Some(due));

    poll_at(&mut rt, &clock, slot).await;
    assert!(
        runs(&rt, "tick").is_empty(),
        "the slot waits for its offset"
    );
    assert_eq!(next_run_at(&rt, "tick"), Some(slot));
    poll_at(&mut rt, &clock, due).await;
    let rows = runs(&rt, "tick");
    assert_eq!(rows.len(), 1);
    assert_eq!(workflow_id(&rows[0]), slot_id("tick", slot));
}

// A calendar suppresses a slot on an excluded day under `Skip`.
#[tokio::test]
async fn a_calendar_skips_an_excluded_day() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("skip_day.db"), &clock);
    let nine = 9 * 60 * MINUTE;
    rt.upsert_schedule(
        &WorkflowSchedule::new("tick", Schedule::Cron("0 9 * * *".to_string()))
            .with_jitter(Duration::ZERO)
            .with_calendar(Some("us-federal-holidays".to_string())),
    )
    .unwrap();
    poll_at(&mut rt, &clock, T0 + nine).await;
    assert!(runs(&rt, "tick").is_empty(), "new year's day is excluded");
    assert_eq!(decision(&rt, "tick", "calendar").decision, "skipped");
    assert_eq!(next_run_at(&rt, "tick"), Some(T0 + DAY + nine));
    poll_at(&mut rt, &clock, T0 + DAY + nine).await;
    assert_eq!(runs(&rt, "tick").len(), 1);
}

// `RunNextBusinessDay` moves the slot to the next business day. The run
// keeps the id of its original slot. `weekends-off` skips Saturday.
#[tokio::test]
async fn run_next_business_day_defers_and_keeps_the_slot_id() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0 + 2 * DAY));
    let mut rt = runtime_at(&dir.path().join("defer.db"), &clock);
    let nine = 9 * 60 * MINUTE;
    rt.upsert_schedule(
        &WorkflowSchedule::new("tick", Schedule::Cron("0 9 * * *".to_string()))
            .with_jitter(Duration::ZERO)
            .with_calendar(Some("weekends-off".to_string()))
            .with_skip_policy(SkipPolicy::RunNextBusinessDay),
    )
    .unwrap();
    let saturday = T0 + 2 * DAY + nine;
    let monday = T0 + 4 * DAY + nine;
    poll_at(&mut rt, &clock, saturday).await;
    assert!(runs(&rt, "tick").is_empty(), "the run waits for monday");
    poll_at(&mut rt, &clock, monday).await;
    let ids: Vec<String> = runs(&rt, "tick").iter().map(workflow_id).collect();
    assert_eq!(ids, vec![slot_id("tick", saturday)]);
}

// The retry policy of the schedule wins over the type policy.
#[tokio::test]
async fn the_schedule_retry_policy_wins() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("retry.db"), &clock);
    let retry = RetryPolicy {
        max_attempts: 2,
        initial_interval: Duration::from_secs(600),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_secs(600),
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    };
    rt.upsert_schedule(&every_minute("boom").with_retry_policy(retry))
        .unwrap();
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    rt.run_until_idle().await.unwrap();
    let states: Vec<String> = runs(&rt, "boom").iter().map(state).collect();
    assert_eq!(
        states,
        vec!["FAILED", "RUNNING"],
        "the retry waits its backoff"
    );
}

// A schedule gated on an unregistered DAG never fires, as on Postgres.
#[tokio::test]
async fn a_schedule_of_an_unregistered_dag_is_parked() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("dag.db"), &clock);
    let mut schedule = every_minute("tick");
    schedule.dag_name = Some("ghost".to_string());
    rt.upsert_schedule(&schedule).unwrap();
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    assert!(runs(&rt, "tick").is_empty(), "the slot starts no run");
    assert_eq!(next_run_at(&rt, "tick"), None);
    let parked = decision(&rt, "ghost", "dag_not_registered");
    assert_eq!(parked.target_kind, "dag");
}

// `execution_timeout` on a schedule is inert, as on Postgres. The run takes
// the deadline of its type.
#[tokio::test]
async fn a_schedule_execution_timeout_is_inert() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("timeout.db"), &clock);
    rt.upsert_schedule(
        &every_minute("short_lived")
            .with_execution_timeout(Duration::from_secs(5))
            .with_chain_execution_timeout(Duration::from_secs(5)),
    )
    .unwrap();
    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    clock.store(T0 + MINUTE + 10_000, Ordering::SeqCst);
    rt.run_until_idle().await.unwrap();
    assert_eq!(state(&runs(&rt, "short_lived")[0]), "RUNNING");
    clock.store(T0 + MINUTE + 31_000, Ordering::SeqCst);
    rt.run_until_idle().await.unwrap();
    assert_eq!(state(&runs(&rt, "short_lived")[0]), "TIMED_OUT");
}

/// A retry policy of two attempts with a ten-minute backoff.
const fn two_attempts() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 2,
        initial_interval: Duration::from_secs(600),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_secs(600),
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

// A manual trigger takes the retry policy of the schedule, as a slot does.
// The type has no retry, so only the schedule policy gives the retry.
#[tokio::test]
async fn a_manual_trigger_takes_the_schedule_retry_policy() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("trigger_retry.db"), &clock);
    rt.upsert_schedule(&every_minute("boom").with_retry_policy(two_attempts()))
        .unwrap();
    let fired = rt.trigger_schedule("boom", false, None).unwrap();
    assert!(matches!(fired, ScheduleTrigger::Fired { .. }), "{fired:?}");
    rt.run_until_idle().await.unwrap();
    let states: Vec<String> = runs(&rt, "boom").iter().map(state).collect();
    assert_eq!(
        states,
        vec!["FAILED", "RUNNING"],
        "the retry waits its backoff"
    );
}

// A trigger that the start throttle holds keeps the retry policy of the
// schedule. It also spends a slot of the run budget, as on Postgres.
#[tokio::test]
async fn a_held_trigger_keeps_the_retry_policy_and_spends_the_budget() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("held_retry.db"), &clock);
    rt.upsert_schedule(
        &every_minute("paced_boom")
            .with_overlap_policy(OverlapPolicy::AllowAll)
            .with_retry_policy(two_attempts())
            .with_max_runs(2),
    )
    .unwrap();
    let first = rt.trigger_schedule("paced_boom", false, None).unwrap();
    assert!(matches!(first, ScheduleTrigger::Fired { .. }), "{first:?}");
    let ScheduleTrigger::Deferred { workflow_id: held } =
        rt.trigger_schedule("paced_boom", false, None).unwrap()
    else {
        panic!("an empty bucket holds the trigger");
    };
    assert_eq!(summary(&rt, "paced_boom").runs_started, 2);
    let third = rt.trigger_schedule("paced_boom", false, None).unwrap();
    assert!(matches!(third, ScheduleTrigger::Exhausted), "{third:?}");

    clock.store(T0 + 60 * MINUTE, Ordering::SeqCst);
    rt.run_until_idle().await.unwrap();
    let rows = runs(&rt, "paced_boom");
    assert!(
        rows.iter().any(|row| workflow_id(row) == held),
        "the held run starts"
    );
    let mut states: Vec<String> = rows.iter().map(state).collect();
    states.sort();
    // A retry is a new run with a new id. So each failed run of the two
    // triggers has one retry that waits its backoff.
    assert_eq!(states, vec!["FAILED", "FAILED", "RUNNING", "RUNNING"]);
}

// A manual trigger spends a slot of `max_runs`. At the limit the trigger
// starts no run, as on Postgres.
#[tokio::test]
async fn a_manual_trigger_spends_the_run_budget() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("trigger_budget.db"), &clock);
    rt.upsert_schedule(
        &every_minute("tick")
            .with_overlap_policy(OverlapPolicy::AllowAll)
            .with_max_runs(1),
    )
    .unwrap();
    let fired = rt.trigger_schedule("tick", false, None).unwrap();
    assert!(matches!(fired, ScheduleTrigger::Fired { .. }), "{fired:?}");
    assert_eq!(summary(&rt, "tick").runs_started, 1);
    let again = rt.trigger_schedule("tick", true, None).unwrap();
    assert!(matches!(again, ScheduleTrigger::Exhausted), "{again:?}");
    assert_eq!(runs(&rt, "tick").len(), 1, "the limit starts no run");
    assert_eq!(summary(&rt, "tick").runs_started, 1);

    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    assert_eq!(runs(&rt, "tick").len(), 1, "a slot starts no run either");
    rt.run_until_idle().await.unwrap();
    assert_replays(history(&rt, &runs(&rt, "tick")[0]), "tick").await;
}

// A manual trigger at or past `end_at` starts no run, even before a tick
// marks the schedule exhausted.
#[tokio::test]
async fn a_manual_trigger_past_end_at_starts_no_run() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("trigger_end.db"), &clock);
    let end_at = Timestamp::from_millisecond(T0 + MINUTE).unwrap();
    rt.upsert_schedule(&every_minute("tick").with_end_at(end_at))
        .unwrap();
    clock.store(T0 + MINUTE, Ordering::SeqCst);
    let refused = rt.trigger_schedule("tick", false, None).unwrap();
    assert!(matches!(refused, ScheduleTrigger::Exhausted), "{refused:?}");
    assert!(runs(&rt, "tick").is_empty(), "the trigger starts no run");
    assert_eq!(summary(&rt, "tick").runs_started, 0);
}

/// A canary probe schedule is a wake deadline, unless the runtime leaves
/// the probes out. A tenant file leaves them out, so a probe never opens a
/// closed tenant. A drive still fires the due probe.
#[tokio::test]
async fn a_tenant_wake_skips_the_canary_probe() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&dir.path().join("canary.db"), &clock);
    let name: &'static str = Box::leak(
        format!("{}__q", autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX).into_boxed_str(),
    );
    let mut probe = tick_info();
    probe.name = name;
    rt.register_workflow(&probe);
    rt.upsert_schedule(&every_minute(name)).unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + MINUTE));

    rt.set_wake_skips_canary(true);
    assert_eq!(rt.next_wake_at().unwrap(), None, "the probe is no deadline");
    rt.upsert_schedule(&every_minute("tick")).unwrap();
    assert_eq!(
        rt.next_wake_at().unwrap(),
        Some(T0 + MINUTE),
        "another schedule still counts"
    );

    poll_at(&mut rt, &clock, T0 + MINUTE).await;
    rt.run_until_idle().await.unwrap();
    assert_eq!(runs(&rt, name).len(), 1, "a drive still fires the probe");
}
