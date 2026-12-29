//! `#[activity(schedule_to_start = ..)]` on the SQLite runtime.
//!
//! These tests mirror the Postgres tests
//! `schedule_to_start_timeout_stays_terminal` and
//! `timeout_enforcement_fails_pending_activity_and_wakes_workflow`. A task
//! that does not start within its budget records
//! `ActivityTimedOut { ScheduleToStart }`. The timeout is terminal, so the
//! retry policy does not apply. A retry starts a new budget at its due time.

#![allow(clippy::unused_async)]

use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::{HarvestError, TimeoutType};
use autumn_harvest_sqlite::SqliteRuntime;
use serde_json::json;

use super::dispatch_support::{
    T0, TestClock, assert_completed, assert_replays, assert_waiting, count, file_runtime,
    task_states,
};

#[activity(
    schedule_to_start = "1s",
    requires = "gpu = true",
    retry = RetryPolicy::fixed(3, Duration::from_millis(10)).with_jitter(autumn_harvest::policy::JitterPolicy::None)
)]
async fn gpu_job(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn gpu_job_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&gpu_job_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// A task that no worker starts within its budget times out, once, despite
/// three attempts in its retry policy.
#[tokio::test]
async fn a_task_not_started_in_its_budget_times_out_terminally() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&gpu_job_wf_info());
    rt.register_activity(&gpu_job_info());
    let exec = rt.start_workflow("gpu_job_wf", json!(3)).unwrap();

    assert_waiting(&rt.run_until_blocked(exec).await.unwrap(), "");
    assert_eq!(
        rt.next_wake_at().unwrap(),
        Some(T0 + 1_000),
        "the start deadline is the next wake"
    );

    clock.advance(999);
    assert_waiting(
        &rt.run_until_blocked(exec).await.unwrap(),
        "the deadline has not passed yet",
    );

    clock.advance(1);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(
        &state,
        &json!("timed out ScheduleToStart"),
        "the workflow sees the start timeout",
    );
    assert_eq!(task_states(&path, exec), ["DONE"]);
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::ActivityTimedOut {
                timeout_type: TimeoutType::ScheduleToStart,
                ..
            }
        )),
        1,
        "{history:?}"
    );
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::ActivityFailed { .. }
        )),
        0,
        "a start timeout is not retried:\n{history:?}"
    );
    assert_replays("gpu_job_wf", gpu_job_wf_info().handler, history).await;
}

/// A task that starts within its budget completes.
#[tokio::test]
async fn a_task_started_in_its_budget_completes() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    TestClock::install(&mut rt, T0);
    rt.register_workflow(&gpu_job_wf_info());
    rt.register_activity(&gpu_job_info());
    rt.set_worker_labels([("gpu", "true")]).unwrap();
    let exec = rt.start_workflow("gpu_job_wf", json!(3)).unwrap();
    assert_completed(
        &rt.run_until_blocked(exec).await.unwrap(),
        &json!("completed 3"),
        "",
    );
}

#[activity(
    schedule_to_start = "1s",
    retry = RetryPolicy::fixed(2, Duration::from_secs(5)).with_jitter(autumn_harvest::policy::JitterPolicy::None)
)]
async fn flaky(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn flaky_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&flaky_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// A retry gets a new start budget from its due time, as on Postgres. Its
/// due time is 5s after the first schedule, past the first 1s budget.
#[tokio::test]
async fn a_retry_starts_a_new_budget_at_its_due_time() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&flaky_wf_info());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let seen = std::sync::Arc::clone(&calls);
    rt.register_activity_with_body(&flaky_info(), move |input| {
        if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            Err("transient".to_owned())
        } else {
            Ok(input)
        }
    });
    let exec = rt.start_workflow("flaky_wf", json!(9)).unwrap();
    assert_waiting(&rt.run_until_blocked(exec).await.unwrap(), "");
    clock.advance(5_000);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!("completed 9"), "");
    assert_replays(
        "flaky_wf",
        flaky_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

#[activity(
    schedule_to_start = "1s",
    retry = RetryPolicy::fixed(2, Duration::from_millis(0))
)]
async fn slow_fail(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn slow_fail_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&slow_fail_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// An immediate retry counts its new start budget from the failure, not
/// from the start of the cycle. A first attempt that runs longer than the
/// budget then still gets its retry.
#[tokio::test]
async fn an_immediate_retry_counts_its_start_budget_from_the_failure() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&slow_fail_wf_info());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let seen = std::sync::Arc::clone(&calls);
    let moved = clock.clone();
    rt.register_activity_with_body(&slow_fail_info(), move |input| {
        if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            moved.advance(2_000);
            Err("transient".to_owned())
        } else {
            Ok(input)
        }
    });
    let exec = rt.start_workflow("slow_fail_wf", json!(4)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!("completed 4"), "");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_replays(
        "slow_fail_wf",
        slow_fail_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

#[activity(
    schedule_to_start = "1s",
    schedule_to_close = "2s",
    requires = "gpu = true"
)]
async fn both_bounds(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn both_bounds_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&both_bounds_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// When both deadlines have passed, the start deadline wins, as in the
/// Postgres timeout scan.
#[tokio::test]
async fn the_start_deadline_wins_when_both_deadlines_passed() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&both_bounds_wf_info());
    rt.register_activity(&both_bounds_info());
    let exec = rt.start_workflow("both_bounds_wf", json!(1)).unwrap();
    assert_waiting(&rt.run_until_blocked(exec).await.unwrap(), "");
    clock.advance(3_000);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!("timed out ScheduleToStart"), "");
    assert_replays(
        "both_bounds_wf",
        both_bounds_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}
