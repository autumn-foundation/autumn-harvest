//! `#[activity(rate_limit_* ..)]` on the SQLite runtime.
//!
//! These tests mirror the Postgres tests in `rate_limit_key_tests.rs`:
//! `ac3_static_rate_limit_still_buckets_under_static_key`,
//! `lazy_registration_creates_composite_bucket_row`,
//! `ac2_dynamic_per_key_cross_tenant_isolation`,
//! `ac6_dynamic_defer_not_fail`,
//! `worker_resolves_dynamic_key_from_workflow_input_not_activity_input`,
//! `success_metric_cross_key_burst_fairness` and the `worker_startup_rejects_*`
//! validation tests.
//!
//! A task with no token waits. It spends no attempt and records no event.
//! The runtime defers it to its next token, so `next_wake_at` reports it.

#![allow(clippy::unused_async)]
#![allow(clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;
use autumn_harvest::{ActivityInfo, HarvestError, TimeoutType};
use autumn_harvest_sqlite::SqliteRuntime;
use serde_json::json;

use super::dispatch_support::{
    T0, TestClock, assert_completed, assert_replays, assert_waiting, count, file_runtime,
    task_column, task_states,
};

#[activity(rate_limit_rps = 1.0)]
async fn send_email(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn email_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&send_email_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The second task waits for the next token, then runs. The wait spends no
/// attempt and records no event.
#[tokio::test]
async fn a_task_with_no_token_waits_for_the_next_token() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&email_wf_info());
    rt.register_activity(&send_email_info());

    let first = rt.start_workflow("email_wf", json!(1)).unwrap();
    assert_completed(&rt.run_until_blocked(first).await.unwrap(), &json!(1), "");

    let second = rt.start_workflow("email_wf", json!(2)).unwrap();
    assert_waiting(
        &rt.run_until_blocked(second).await.unwrap(),
        "the bucket is empty",
    );
    assert_eq!(task_states(&path, second), ["PENDING"]);
    assert_eq!(
        task_column(&path, second, "attempt"),
        [Some("0".to_owned())]
    );
    assert_eq!(
        task_column(&path, second, "rate_limit_key"),
        [Some("send_email".to_owned())],
        "a static key is the activity name"
    );
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 1_000));
    let history = rt.load_history(second).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::ActivityFailed { .. }
        )),
        0,
        "a rate limit defers, it never fails"
    );

    clock.advance(1_000);
    assert_completed(&rt.run_until_blocked(second).await.unwrap(), &json!(2), "");
    assert_replays(
        "email_wf",
        email_wf_info().handler,
        rt.load_history(second).unwrap(),
    )
    .await;
}

#[activity(
    rate_limit_rps = 7.0,
    rate_limit_burst = 4.0,
    rate_limit_key = "billing.charge"
)]
async fn charge(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn charge_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&charge_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The first schedule creates the bucket full, with its rate and burst. The
/// claim then takes one token.
#[tokio::test]
async fn the_first_schedule_creates_a_full_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    TestClock::install(&mut rt, T0);
    rt.register_workflow(&charge_wf_info());
    rt.register_activity(&charge_info());
    let exec = rt.start_workflow("charge_wf", json!(1)).unwrap();
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(1), "");
    let raw = rusqlite::Connection::open(&path).unwrap();
    let (rate, burst, tokens): (f64, f64, f64) = raw
        .query_row(
            "SELECT refill_rate, burst, tokens FROM harvest_rate_limit_buckets \
             WHERE bucket_key = 'billing.charge'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert!((rate - 7.0).abs() < 1e-9, "{rate}");
    assert!((burst - 4.0).abs() < 1e-9, "{burst}");
    assert!((tokens - 3.0).abs() < 1e-9, "one token is spent: {tokens}");
}

#[activity(
    rate_limit_rps = 0.001,
    rate_limit_burst = 4.0,
    rate_limit_key = "four"
)]
async fn bursty(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn bursty_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&bursty_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A full bucket admits a burst of tasks at one instant. The task after the
/// burst waits for the next token.
#[tokio::test]
async fn a_burst_of_four_runs_four_tasks_and_holds_the_fifth() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    TestClock::install(&mut rt, T0);
    rt.register_workflow(&bursty_wf_info());
    rt.register_activity(&bursty_info());

    for n in 1..=4 {
        let exec = rt.start_workflow("bursty_wf", json!(n)).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert_completed(&state, &json!(n), "the burst admits it");
        assert_replays(
            "bursty_wf",
            bursty_wf_info().handler,
            rt.load_history(exec).unwrap(),
        )
        .await;
    }
    let fifth = rt.start_workflow("bursty_wf", json!(5)).unwrap();
    assert_waiting(
        &rt.run_until_blocked(fifth).await.unwrap(),
        "the burst is spent",
    );
    assert_eq!(task_states(&path, fifth), ["PENDING"]);
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 1_000_000));
}

#[activity(rate_limit(key = "input.tenant_id", rps = 1, burst = 1))]
async fn tenant_call(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn tenant_wf(ctx: &WorkflowContext, _input: serde_json::Value) -> Result<i64, String> {
    ctx.execute_activity(&tenant_call_info(), 1_i64)
        .await
        .map_err(|e| e.to_string())
}

/// Each tenant has its own bucket. The key comes from the workflow input,
/// not from the activity input.
#[tokio::test]
async fn each_tenant_has_its_own_bucket_from_the_workflow_input() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&tenant_wf_info());
    rt.register_activity(&tenant_call_info());

    let a1 = rt
        .start_workflow("tenant_wf", json!({ "tenant_id": "acme" }))
        .unwrap();
    assert_completed(&rt.run_until_blocked(a1).await.unwrap(), &json!(1), "");
    assert_eq!(
        task_column(&path, a1, "rate_limit_key"),
        [Some("dyn-rate:L9:tenant_id:L4:acme".to_owned())]
    );

    let a2 = rt
        .start_workflow("tenant_wf", json!({ "tenant_id": "acme" }))
        .unwrap();
    assert_waiting(
        &rt.run_until_blocked(a2).await.unwrap(),
        "acme spent its token",
    );

    let b1 = rt
        .start_workflow("tenant_wf", json!({ "tenant_id": "beta" }))
        .unwrap();
    assert_completed(
        &rt.run_until_blocked(b1).await.unwrap(),
        &json!(1),
        "beta has its own bucket",
    );

    let unkeyed = rt.start_workflow("tenant_wf", json!({})).unwrap();
    assert_completed(&rt.run_until_blocked(unkeyed).await.unwrap(), &json!(1), "");
    assert_eq!(
        task_column(&path, unkeyed, "rate_limit_key"),
        [Some("dyn-rate:L9:tenant_id:U".to_owned())],
        "an unresolved key shares one fallback bucket"
    );

    clock.advance(1_000);
    assert_completed(&rt.run_until_blocked(a2).await.unwrap(), &json!(1), "");
    assert_replays(
        "tenant_wf",
        tenant_wf_info().handler,
        rt.load_history(a2).unwrap(),
    )
    .await;
}

#[activity]
async fn unlimited(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn lanes_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let (slow_info, fast_info) = (send_email_info(), unlimited_info());
    let slow = ctx.execute_activity::<_, i64>(&slow_info, n);
    let fast = ctx.execute_activity::<_, i64>(&fast_info, n);
    let (a, b) = tokio::join!(slow, fast);
    Ok(a.map_err(|e| e.to_string())? + b.map_err(|e| e.to_string())?)
}

/// A task with no token does not block a task behind it.
#[tokio::test]
async fn a_waiting_task_does_not_block_the_task_behind_it() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    TestClock::install(&mut rt, T0);
    rt.register_workflow(&email_wf_info());
    rt.register_workflow(&lanes_wf_info());
    rt.register_activity(&send_email_info());
    rt.register_activity(&unlimited_info());
    let drain = rt.start_workflow("email_wf", json!(1)).unwrap();
    rt.run_until_blocked(drain).await.unwrap();

    let exec = rt.start_workflow("lanes_wf", json!(3)).unwrap();
    assert_waiting(&rt.run_until_blocked(exec).await.unwrap(), "");
    assert_eq!(task_states(&path, exec), ["PENDING", "DONE"]);
}

#[activity(
    schedule_to_start = "2s",
    rate_limit_rps = 0.001,
    rate_limit_burst = 1.0,
    rate_limit_key = "slow"
)]
async fn rare(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn rare_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&rare_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// A deferral never moves a task past its start deadline.
#[tokio::test]
async fn a_rate_limit_wait_never_passes_the_start_deadline() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&rare_wf_info());
    rt.register_activity(&rare_info());
    let first = rt.start_workflow("rare_wf", json!(1)).unwrap();
    rt.run_until_blocked(first).await.unwrap();

    let second = rt.start_workflow("rare_wf", json!(2)).unwrap();
    assert_waiting(&rt.run_until_blocked(second).await.unwrap(), "");
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 2_000));
    clock.advance(2_000);
    assert_completed(
        &rt.run_until_blocked(second).await.unwrap(),
        &json!("timed out ScheduleToStart"),
        "",
    );
    let history = rt.load_history(second).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::ActivityTimedOut {
                timeout_type: TimeoutType::ScheduleToStart,
                ..
            }
        )),
        1
    );
    assert_replays("rare_wf", rare_wf_info().handler, history).await;
}

#[activity(rate_limit_rps = 1.0, rate_limit_key = "stamp")]
async fn stamped(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity]
async fn long_call(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn stamp_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let (long_info, stamped_info) = (long_call_info(), stamped_info());
    let long = ctx.execute_activity::<_, i64>(&long_info, n);
    let stamped = ctx.execute_activity::<_, i64>(&stamped_info, n);
    let (a, b) = tokio::join!(long, stamped);
    Ok(a.map_err(|e| e.to_string())? + b.map_err(|e| e.to_string())?)
}

/// A claim takes its token at the clock of the claim, not at the start of
/// the cycle. A token stamped too early would refill the bucket too soon.
#[tokio::test]
async fn a_token_is_taken_at_the_time_of_the_claim() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&stamp_wf_info());
    rt.register_activity(&stamped_info());
    let moved = clock.clone();
    rt.register_activity_with_body(&long_call_info(), move |input| {
        moved.advance(5_000);
        Ok(input)
    });
    let exec = rt.start_workflow("stamp_wf", json!(1)).unwrap();
    assert_completed(&rt.run_until_blocked(exec).await.unwrap(), &json!(2), "");

    let raw = rusqlite::Connection::open(&path).unwrap();
    let (tokens, stamped_at): (f64, i64) = raw
        .query_row(
            "SELECT tokens, last_refilled_at FROM harvest_rate_limit_buckets \
             WHERE bucket_key = 'stamp'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(stamped_at, T0 + 5_000, "the debit reads the claim clock");
    assert!(
        tokens.abs() < 1e-9,
        "the claim took the one token: {tokens}"
    );
    assert_replays(
        "stamp_wf",
        stamp_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// Register `info` and return the panic message, if any.
fn registration_panic(infos: Vec<ActivityInfo>) -> Option<String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        for info in &infos {
            rt.register_activity(info);
        }
    }))
    .err()
    .map(autumn_harvest::error::panic_message)
}

/// Assert that each case panics at registration with its needle.
fn assert_each_refused(cases: Vec<(&str, Vec<ActivityInfo>, &str)>) {
    for (case, infos, needle) in cases {
        let message = registration_panic(infos).unwrap_or_else(|| panic!("{case}: no panic"));
        assert!(message.contains(needle), "{case}: {message}");
    }
}

/// Registration refuses each rate limit that the Postgres worker refuses at
/// start.
#[test]
fn registration_refuses_an_invalid_rate_limit() {
    let base = unlimited_info;
    let cases: Vec<(&str, Vec<ActivityInfo>, &str)> = vec![
        (
            "a key expression on a local activity",
            vec![ActivityInfo {
                is_local: true,
                rate_limit_rps: Some(5.0),
                rate_limit_key_expr: Some("input.tenant_id"),
                ..base()
            }],
            "local",
        ),
        (
            "a key expression with no rate",
            vec![ActivityInfo {
                rate_limit_key_expr: Some("input.tenant_id"),
                ..base()
            }],
            "rps",
        ),
        (
            "a static key with no rate",
            vec![ActivityInfo {
                rate_limit_key: Some("bucket"),
                ..base()
            }],
            "rps",
        ),
        (
            "a burst with no rate",
            vec![ActivityInfo {
                rate_limit_burst: Some(3.0),
                ..base()
            }],
            "rps",
        ),
        (
            "a reserved key prefix",
            vec![ActivityInfo {
                rate_limit_rps: Some(5.0),
                rate_limit_key: Some("dyn-rate:mine"),
                ..base()
            }],
            "dyn-rate:",
        ),
        (
            "a rate of zero",
            vec![ActivityInfo {
                rate_limit_rps: Some(0.0),
                ..base()
            }],
            "rps",
        ),
        (
            "a sub-unit rate with no burst",
            vec![ActivityInfo {
                rate_limit_rps: Some(0.5),
                ..base()
            }],
            "one token",
        ),
        (
            "a burst below one token",
            vec![ActivityInfo {
                rate_limit_rps: Some(5.0),
                rate_limit_burst: Some(0.5),
                ..base()
            }],
            "one token",
        ),
        (
            "a rate that is not finite",
            vec![ActivityInfo {
                rate_limit_rps: Some(f64::NAN),
                ..base()
            }],
            "rps",
        ),
    ];
    assert_each_refused(cases);
}

/// Registration refuses two activities that share a key with different
/// rates, as the Postgres worker does at start.
#[test]
fn registration_refuses_two_rates_for_one_key() {
    let base = unlimited_info;
    let cases: Vec<(&str, Vec<ActivityInfo>, &str)> = vec![
        (
            "two rates for one key expression",
            vec![
                ActivityInfo {
                    name: "a",
                    rate_limit_rps: Some(50.0),
                    rate_limit_key_expr: Some("input.tenant_id"),
                    ..base()
                },
                ActivityInfo {
                    name: "b",
                    rate_limit_rps: Some(100.0),
                    rate_limit_key_expr: Some("tenant_id"),
                    ..base()
                },
            ],
            "tenant_id",
        ),
        (
            "two rates for one static key",
            vec![
                ActivityInfo {
                    name: "a",
                    rate_limit_rps: Some(5.0),
                    rate_limit_key: Some("shared"),
                    ..base()
                },
                ActivityInfo {
                    name: "b",
                    rate_limit_rps: Some(6.0),
                    rate_limit_key: Some("shared"),
                    ..base()
                },
            ],
            "shared",
        ),
    ];
    assert_each_refused(cases);
    assert_eq!(
        registration_panic(vec![ActivityInfo {
            name: "a",
            rate_limit_rps: Some(5.0),
            rate_limit_key_expr: Some("input.tenant_id"),
            ..base()
        }]),
        None,
        "a valid key expression registers"
    );
}
