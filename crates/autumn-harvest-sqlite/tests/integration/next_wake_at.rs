//! `SqliteRuntime::next_wake_at`: the earliest time at which a drive has due
//! work.
//!
//! A fleet host opens a closed tenant at this time. The tests use a settable
//! clock, so no test sleeps.

// The `#[workflow]` and `#[activity]` macros read the unused input through
// their expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::policy::{JitterPolicy, RetryPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::SqliteRuntime;
use jiff::Timestamp;
use serde_json::json;

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const SECOND: i64 = 1_000;
const MINUTE: i64 = 60 * SECOND;

/// Sleeps on a durable timer of `secs` seconds.
#[workflow]
async fn napper(ctx: &WorkflowContext, secs: u64) -> Result<(), String> {
    ctx.timer("nap", secs).await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Waits for `go`, so the run stays active with no deadline.
#[workflow]
async fn waiter(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Each attempt fails. A retry waits one minute.
#[activity(retry = RetryPolicy::fixed(3, Duration::from_secs(60)).with_jitter(JitterPolicy::None))]
async fn always_fails(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Err("transient".to_owned())
}

#[workflow]
async fn retrier(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&always_fails_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Fails at once. Its workflow retry waits ten minutes.
#[workflow(retry = RetryPolicy {
    max_attempts: 2,
    initial_interval: Duration::from_secs(600),
    backoff_coefficient: 1.0,
    max_interval: Duration::from_secs(600),
    non_retryable_errors: Vec::new(),
    jitter: autumn_harvest::policy::JitterPolicy::None,
})]
async fn flaky_run(_ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    Err("boom".to_owned())
}

/// Waits for `go` with a 30-second execution timeout.
#[workflow(execution_timeout = "30s")]
async fn bounded(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Waits for `go` with a 45-second chain cap and no run timeout.
#[workflow(chain_execution_timeout = "45s")]
async fn chain_bound(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Waits for `go` with a two-hour SLA.
#[workflow(sla = "2h")]
async fn sla_bound(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// A runtime whose clock reads `clock`, with each test workflow registered.
fn runtime_at(path: &std::path::Path, clock: &Arc<AtomicI64>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    let clock = clock.clone();
    rt.set_clock(move || Timestamp::from_millisecond(clock.load(Ordering::SeqCst)).unwrap());
    rt.register_workflow(&napper_info());
    rt.register_workflow(&waiter_info());
    rt.register_workflow(&retrier_info());
    rt.register_workflow(&bounded_info());
    rt.register_workflow(&flaky_run_info());
    rt.register_workflow(&sla_bound_info());
    rt.register_workflow(&chain_bound_info());
    rt.register_activity(&always_fails_info());
    rt
}

fn fixture() -> (tempfile::TempDir, Arc<AtomicI64>, SqliteRuntime) {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let rt = runtime_at(&dir.path().join("h.db"), &clock);
    (dir, clock, rt)
}

fn every_minute(workflow: &str) -> WorkflowSchedule {
    WorkflowSchedule::new(workflow, Schedule::Interval(Duration::from_secs(60)))
}

/// A file with no run and no schedule has no deadline.
#[tokio::test]
async fn an_empty_file_has_no_deadline() {
    let (_dir, _clock, rt) = fixture();
    assert_eq!(rt.next_wake_at().unwrap(), None);
}

/// A run that waits only for a signal has no deadline.
#[tokio::test]
async fn a_signal_wait_has_no_deadline() {
    let (_dir, _clock, mut rt) = fixture();
    rt.start_workflow("waiter", json!(0)).unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), None);
}

/// An unfired timer gives its `fire_at`. The earliest of two wins.
#[tokio::test]
async fn an_unfired_timer_gives_its_deadline() {
    let (_dir, clock, mut rt) = fixture();
    rt.start_workflow("napper", json!(5)).unwrap();
    rt.start_workflow("napper", json!(90)).unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 5 * SECOND));

    // The first timer fires. The second is next.
    clock.store(T0 + 5 * SECOND, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 90 * SECOND));

    // Both fired. No deadline is left.
    clock.store(T0 + 90 * SECOND, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), None);
}

/// A timer of a run that is no longer running is not a deadline.
#[tokio::test]
async fn a_timer_of_a_terminated_run_is_not_a_deadline() {
    let (_dir, _clock, mut rt) = fixture();
    let exec = rt.start_workflow("napper", json!(5)).unwrap();
    rt.poll_once().await.unwrap();
    rt.terminate(exec, "operator").unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), None);
}

/// An unpaused schedule gives its next slot.
#[tokio::test]
async fn a_schedule_gives_its_next_slot() {
    let (_dir, _clock, mut rt) = fixture();
    rt.upsert_schedule(&every_minute("waiter")).unwrap();
    let slot = rt.list_schedules().unwrap()[0]
        .next_run_at
        .expect("a slot")
        .as_millisecond();
    assert!(slot > T0 && slot <= T0 + MINUTE, "{slot}");
    assert_eq!(rt.next_wake_at().unwrap(), Some(slot));
}

/// A paused schedule gives no deadline. A resume gives it back.
#[tokio::test]
async fn a_paused_schedule_gives_no_deadline() {
    let (_dir, _clock, mut rt) = fixture();
    rt.upsert_schedule(&every_minute("waiter")).unwrap();
    rt.pause_schedule("waiter").unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), None);
    rt.resume_schedule("waiter").unwrap();
    assert!(rt.next_wake_at().unwrap().is_some());
}

/// A disabled scheduler fires no slot, so a slot is no deadline.
#[tokio::test]
async fn a_disabled_scheduler_gives_no_schedule_deadline() {
    let (_dir, _clock, mut rt) = fixture();
    rt.upsert_schedule(&every_minute("waiter")).unwrap();
    rt.set_schedules_enabled(false);
    assert_eq!(rt.next_wake_at().unwrap(), None);
}

/// The earliest of a timer and a schedule slot wins.
#[tokio::test]
async fn the_earliest_source_wins() {
    let (_dir, _clock, mut rt) = fixture();
    rt.upsert_schedule(&every_minute("waiter")).unwrap();
    rt.start_workflow("napper", json!(5)).unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 5 * SECOND));
}

/// An activity retry backoff is a deadline.
#[tokio::test]
async fn an_activity_retry_backoff_is_a_deadline() {
    let (_dir, _clock, mut rt) = fixture();
    rt.start_workflow("retrier", json!(1)).unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + MINUTE));
}

/// A run deadline is a deadline: the drive at that time ends the run.
#[tokio::test]
async fn an_execution_timeout_is_a_deadline() {
    let (_dir, clock, mut rt) = fixture();
    rt.start_workflow("bounded", json!(0)).unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 30 * SECOND));

    clock.store(T0 + 30 * SECOND, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), None, "the run timed out");
}

/// A chain deadline is a deadline. A closed fleet tenant opens at it, and
/// the drive at that time ends the run.
#[tokio::test]
async fn a_chain_deadline_is_a_deadline() {
    let (_dir, clock, mut rt) = fixture();
    let exec = rt.start_workflow("chain_bound", json!(0)).unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 45 * SECOND));

    clock.store(T0 + 45 * SECOND, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    assert!(
        rt.load_history(exec)
            .unwrap()
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowExecutionTimedOut { .. })),
        "the run timed out at its chain deadline"
    );
    assert_eq!(rt.next_wake_at().unwrap(), None);
}

/// An SLA that has not breached is a deadline. A run breaches strictly
/// after its SLA deadline, so the wake is one millisecond later.
#[tokio::test]
async fn an_unbreached_sla_is_a_deadline() {
    let (_dir, clock, mut rt) = fixture();
    rt.start_workflow("sla_bound", json!(0)).unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 120 * MINUTE + 1));

    clock.store(T0 + 120 * MINUTE + 1, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), None, "the run breached");
}

/// `next_wake_after` skips each deadline at or before its bound. A stuck
/// deadline then never hides a later one.
#[tokio::test]
async fn next_wake_after_skips_the_earlier_deadlines() {
    let (_dir, _clock, mut rt) = fixture();
    rt.start_workflow("napper", json!(5)).unwrap();
    rt.start_workflow("napper", json!(90)).unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_after(i64::MIN).unwrap(), Some(T0 + 5 * SECOND));
    assert_eq!(
        rt.next_wake_after(T0 + 5 * SECOND).unwrap(),
        Some(T0 + 90 * SECOND)
    );
    assert_eq!(rt.next_wake_after(T0 + 90 * SECOND).unwrap(), None);
}

/// A run backoff in the past is no deadline: the run has started.
#[tokio::test]
async fn a_past_run_backoff_is_not_a_deadline() {
    let (_dir, clock, mut rt) = fixture();
    rt.start_workflow("retrier", json!(1)).unwrap();
    rt.poll_once().await.unwrap();
    // Each attempt fails. The retries pass, and the run fails for good.
    for minute in 1..=3 {
        clock.store(T0 + minute * MINUTE, Ordering::SeqCst);
        rt.poll_once().await.unwrap();
    }
    assert_eq!(rt.next_wake_at().unwrap(), None, "nothing is left to drive");
}

/// A run backoff that expired after the last pass still counts. No pass
/// started the run yet, so a stop must keep the deadline.
#[tokio::test]
async fn an_unconsumed_run_backoff_counts_since_the_last_pass() {
    let (_dir, clock, mut rt) = fixture();
    rt.start_workflow("flaky_run", json!(0)).unwrap();
    rt.poll_once().await.unwrap();
    let retry_at = T0 + 10 * MINUTE;
    assert_eq!(rt.next_wake_at().unwrap(), Some(retry_at));

    // The backoff passes, and no pass runs.
    clock.store(retry_at + MINUTE, Ordering::SeqCst);
    assert_eq!(
        rt.next_wake_at().unwrap(),
        None,
        "as of now: consumed or not"
    );
    assert_eq!(rt.next_wake_since(T0).unwrap(), Some(retry_at));

    // A pass after the backoff starts the retry. It fails for good.
    rt.poll_once().await.unwrap();
    assert_eq!(rt.next_wake_since(retry_at + MINUTE).unwrap(), None);
}

/// Write one completion trigger outbox row with the backoff `next`.
fn outbox_row(path: &std::path::Path, next: Option<i64>, created_ms: i64) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute(
        "INSERT INTO harvest_completion_trigger_outbox (id, source_exec_id, trigger_id, \
           target_shard, target_workflow_name, target_workflow_id, target_input, priority, \
           max_workflow_input_bytes, created_at_us, next_attempt_at) \
         VALUES (?1, ?2, ?3, 0, 'waiter', ?4, '0', '\"normal\"', 0, ?5, ?6)",
        rusqlite::params![
            uuid::Uuid::new_v4().to_string(),
            ExecutionId::new().to_string(),
            uuid::Uuid::new_v4().to_string(),
            format!("outbox-{}", uuid::Uuid::new_v4().simple()),
            created_ms * 1000,
            next
        ],
    )
    .unwrap();
}

/// A closed fleet tenant wakes for a deferred trigger start. A row in its
/// backoff gives the end of the backoff.
#[tokio::test]
async fn an_outbox_row_in_its_backoff_gives_its_retry_time() {
    let (dir, _clock, rt) = fixture();
    outbox_row(&dir.path().join("h.db"), Some(T0 + 7 * SECOND), T0 - MINUTE);
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 7 * SECOND));
    assert_eq!(rt.next_wake_after(T0).unwrap(), Some(T0 + 7 * SECOND));
}

/// A row that no relay tried yet is due at once. A read after the last
/// drive still finds it, so the host comes back for it.
#[tokio::test]
async fn a_fresh_outbox_row_is_due_at_once() {
    let (dir, _clock, rt) = fixture();
    outbox_row(&dir.path().join("h.db"), None, T0 - MINUTE);
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 - MINUTE));
    assert_eq!(rt.next_wake_after(T0).unwrap(), Some(T0 + 1));
}
