//! `#[activity(heartbeat_timeout = ..)]` on the SQLite runtime.
//!
//! These tests mirror the Postgres tests
//! `heartbeat_timeout_retries_and_keeps_heartbeat_details`,
//! `heartbeat_after_the_scan_cancels_the_timeout`,
//! `auto_heartbeat_prevents_spurious_heartbeat_reclaim` and
//! `fresh_heartbeat_does_not_defeat_start_to_close`.
//!
//! An attempt that sends no heartbeat within the timeout times out. The
//! clock counts from the last heartbeat, or from the claim. The timeout
//! retries per the retry policy, and the next attempt keeps the checkpoint.
//! The last attempt records `ActivityTimedOut { Heartbeat }`.
//!
//! A duration string of `#[activity]` takes whole seconds. So each test sets
//! its millisecond timeouts on the `ActivityInfo`. The workflow schedules the
//! same info that the runtime registers.

#![allow(clippy::unused_async)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::{HarvestError, TimeoutType};
use autumn_harvest_sqlite::SqliteRuntime;
use serde_json::{Value, json};

use super::dispatch_support::{assert_completed, assert_replays, count};

#[activity(retry = RetryPolicy::fixed(2, Duration::from_millis(0)))]
async fn beating(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// `info` with a heartbeat timeout of `ms` milliseconds.
fn with_heartbeat(info: ActivityInfo, ms: u64) -> ActivityInfo {
    ActivityInfo {
        default_heartbeat_timeout: Some(Duration::from_millis(ms)),
        ..info
    }
}

/// `beating` with a heartbeat timeout of 500 ms.
///
/// The keep-alive tests beat at a quarter of it or less, so a slow host does
/// not time them out.
fn beating_spec() -> ActivityInfo {
    with_heartbeat(beating_info(), 500)
}

#[workflow]
async fn beating_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&beating_spec(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// What one attempt saw at its start.
#[derive(Debug, Clone, PartialEq)]
struct Seen {
    attempt: u32,
    details: Option<Value>,
    previous: Option<String>,
}

/// A silent attempt times out and retries. The retry keeps the checkpoint
/// and sees the timeout as its previous failure. The last silent attempt
/// records `ActivityTimedOut { Heartbeat }`.
#[tokio::test]
async fn a_silent_attempt_retries_and_keeps_its_heartbeat_details() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&beating_wf_info());
    let seen = Arc::new(Mutex::new(Vec::<Seen>::new()));
    let log = Arc::clone(&seen);
    rt.register_activity_with_context(&beating_spec(), move |ctx, _input| {
        let log = Arc::clone(&log);
        Box::pin(async move {
            log.lock().unwrap().push(Seen {
                attempt: ctx.attempt(),
                details: ctx.heartbeat_details::<Value>().unwrap(),
                previous: ctx.previous_failure().map(str::to_owned),
            });
            ctx.heartbeat(json!({ "step": 1 })).await.unwrap();
            tokio::time::sleep(Duration::from_millis(1200)).await;
            Ok(json!(0))
        })
    });
    let exec = rt.start_workflow("beating_wf", json!(1)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!("timed out Heartbeat"), "");

    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 2, "one retry: {seen:?}");
    assert_eq!(seen[0].attempt, 1);
    assert_eq!(seen[0].details, None);
    assert_eq!(seen[1].attempt, 2);
    assert_eq!(
        seen[1].details,
        Some(json!({ "step": 1 })),
        "the retry keeps the checkpoint"
    );
    assert_eq!(
        seen[1].previous.as_deref(),
        Some("timeout: Heartbeat for beating"),
        "the retry sees the timeout, as on Postgres"
    );

    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::ActivityTimedOut {
                timeout_type: TimeoutType::Heartbeat,
                ..
            }
        )),
        1,
        "only the last attempt reaches the history:\n{history:?}"
    );
    assert_eq!(rt.activity_attempts(exec, "beating").unwrap().len(), 2);
    assert_replays("beating_wf", beating_wf_info().handler, history).await;
}

/// An attempt that heartbeats more often than its timeout completes, though
/// it runs longer than the timeout.
#[tokio::test]
async fn regular_heartbeats_keep_a_long_attempt_alive() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&beating_wf_info());
    rt.register_activity_with_context(&beating_spec(), |ctx, _input| {
        Box::pin(async move {
            for step in 0..10 {
                ctx.heartbeat(json!({ "step": step })).await.unwrap();
                tokio::time::sleep(Duration::from_millis(120)).await;
            }
            Ok(json!(7))
        })
    });
    let exec = rt.start_workflow("beating_wf", json!(1)).unwrap();
    assert_completed(
        &rt.run_until_blocked(exec).await.unwrap(),
        &json!("completed 7"),
        "",
    );
}

/// The auto heartbeat keeps a long, quiet body alive.
#[tokio::test]
async fn the_auto_heartbeat_keeps_a_quiet_body_alive() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&beating_wf_info());
    rt.register_activity_with_context(&beating_spec(), |ctx, _input| {
        Box::pin(async move {
            let _guard = ctx
                .start_auto_heartbeat(Duration::from_millis(100))
                .map_err(|e| e.to_string())?;
            tokio::time::sleep(Duration::from_millis(1200)).await;
            Ok(json!(8))
        })
    });
    let exec = rt.start_workflow("beating_wf", json!(1)).unwrap();
    assert_completed(
        &rt.run_until_blocked(exec).await.unwrap(),
        &json!("completed 8"),
        "",
    );
}

/// A synchronous body cannot heartbeat. One that runs past the timeout
/// times out when it returns.
#[tokio::test]
async fn a_synchronous_body_past_the_timeout_times_out() {
    #[activity]
    async fn blocking(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    fn blocking_spec() -> ActivityInfo {
        with_heartbeat(blocking_info(), 50)
    }

    #[workflow]
    async fn blocking_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
        match ctx.execute_activity::<_, i64>(&blocking_spec(), n).await {
            Ok(v) => Ok(format!("completed {v}")),
            Err(HarvestError::Timeout { timeout_type, .. }) => {
                Ok(format!("timed out {timeout_type}"))
            }
            Err(other) => Err(other.to_string()),
        }
    }

    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&blocking_wf_info());
    rt.register_activity_with_body(&blocking_spec(), |input| {
        std::thread::sleep(Duration::from_millis(150));
        Ok(input)
    });
    let exec = rt.start_workflow("blocking_wf", json!(1)).unwrap();
    assert_completed(
        &rt.run_until_blocked(exec).await.unwrap(),
        &json!("timed out Heartbeat"),
        "",
    );
    assert_replays(
        "blocking_wf",
        blocking_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A fresh heartbeat does not defeat a start-to-close budget.
#[tokio::test]
async fn a_fresh_heartbeat_does_not_defeat_start_to_close() {
    #[activity(heartbeat_timeout = "1s")]
    async fn bounded(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    fn bounded_spec() -> ActivityInfo {
        ActivityInfo {
            default_start_to_close: Some(Duration::from_millis(100)),
            ..bounded_info()
        }
    }

    #[workflow]
    async fn bounded_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
        match ctx.execute_activity::<_, i64>(&bounded_spec(), n).await {
            Ok(v) => Ok(format!("completed {v}")),
            Err(HarvestError::Timeout { timeout_type, .. }) => {
                Ok(format!("timed out {timeout_type}"))
            }
            Err(other) => Err(other.to_string()),
        }
    }

    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&bounded_wf_info());
    rt.register_activity_with_context(&bounded_spec(), |ctx, _input| {
        Box::pin(async move {
            for _ in 0..10 {
                ctx.heartbeat(json!(null)).await.unwrap();
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            Ok(json!(1))
        })
    });
    let exec = rt.start_workflow("bounded_wf", json!(1)).unwrap();
    assert_completed(
        &rt.run_until_blocked(exec).await.unwrap(),
        &json!("timed out StartToClose"),
        "",
    );
}

#[activity(
    schedule_to_close = "2s",
    retry = RetryPolicy::fixed(3, Duration::from_secs(5)).with_jitter(autumn_harvest::policy::JitterPolicy::None)
)]
async fn bounded_beat(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// `bounded_beat` with a heartbeat timeout of 50 ms.
fn bounded_beat_spec() -> ActivityInfo {
    with_heartbeat(bounded_beat_info(), 50)
}

#[workflow]
async fn bounded_beat_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity::<_, i64>(&bounded_beat_spec(), n)
        .await
    {
        Ok(v) => Ok(format!("completed {v}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// A heartbeat timeout whose retry would land past the total deadline
/// records `Heartbeat`, as on Postgres. The type names the timeout that
/// failed the attempt.
#[tokio::test]
async fn a_heartbeat_retry_past_the_total_deadline_records_heartbeat() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&bounded_beat_wf_info());
    rt.register_activity_with_body(&bounded_beat_spec(), |input| {
        std::thread::sleep(Duration::from_millis(150));
        Ok(input)
    });
    let exec = rt.start_workflow("bounded_beat_wf", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!("timed out Heartbeat"), "");
    assert_eq!(rt.activity_attempts(exec, "bounded_beat").unwrap().len(), 1);
    assert_replays(
        "bounded_beat_wf",
        bounded_beat_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

#[activity]
async fn stalled(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// `stalled` with a heartbeat timeout of 50 ms.
fn stalled_spec() -> ActivityInfo {
    with_heartbeat(stalled_info(), 50)
}

#[workflow]
async fn stalled_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&stalled_spec(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// Run `stalled_wf` with a body that beats and blocks in one poll.
///
/// `beat_first` sends the heartbeat before the block. Else the body sends it
/// after the block.
async fn run_stalled(beat_first: bool) -> String {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&stalled_wf_info());
    rt.register_activity_with_context(&stalled_spec(), move |ctx, _input| {
        Box::pin(async move {
            if beat_first {
                ctx.heartbeat(json!("before")).await.unwrap();
            }
            std::thread::sleep(Duration::from_millis(150));
            if !beat_first {
                ctx.heartbeat(json!("after")).await.unwrap();
            }
            Ok(json!(1))
        })
    });
    let exec = rt.start_workflow("stalled_wf", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_replays(
        "stalled_wf",
        stalled_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
    match state {
        autumn_harvest_sqlite::RunState::Completed(output) => {
            output.as_str().unwrap_or_default().to_owned()
        }
        other => panic!("the run ends: {other:?}"),
    }
}

/// A heartbeat that a blocking poll delivers late keeps its send time. So a
/// silent span after the heartbeat still times out the attempt.
#[tokio::test]
async fn a_heartbeat_before_a_block_does_not_hide_the_silent_span() {
    assert_eq!(run_stalled(true).await, "timed out Heartbeat");
}

/// A silent span before a heartbeat times out the attempt too.
#[tokio::test]
async fn a_heartbeat_after_a_block_does_not_hide_the_silent_span() {
    assert_eq!(run_stalled(false).await, "timed out Heartbeat");
}

/// A body that goes silent, then beats again, stops at once. Its later
/// heartbeats do not keep the timed-out attempt alive.
#[tokio::test]
async fn a_silent_span_stops_a_body_that_beats_again() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&stalled_wf_info());
    rt.register_activity_with_context(&stalled_spec(), |ctx, _input| {
        Box::pin(async move {
            std::thread::sleep(Duration::from_millis(150));
            loop {
                ctx.heartbeat(json!("alive")).await.unwrap();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
    });
    let exec = rt.start_workflow("stalled_wf", json!(1)).unwrap();
    let state = tokio::time::timeout(Duration::from_secs(10), rt.run_until_blocked(exec))
        .await
        .expect("the silent attempt stops")
        .unwrap();
    assert_completed(&state, &json!("timed out Heartbeat"), "");
}
