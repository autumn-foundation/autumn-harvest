//! `#[activity(circuit_breaker = ..)]` on the SQLite runtime.
//!
//! These tests mirror the Postgres tests
//! `declared_breaker_trips_and_short_circuits`,
//! `untracked_activity_never_short_circuits`,
//! `local_activity_circuit_breaker_is_not_tracked` and the breaker unit
//! tests `non_retryable_failures_never_trip_the_breaker` and
//! `half_open_admits_single_probe_then_closes_on_success`.
//!
//! The breaker is in memory, one for each runtime, as Postgres keeps one for
//! each worker. An open breaker in `Defer` mode puts the claimed task back
//! and spends no attempt. In `FailFast` mode it records the non-retryable
//! `CircuitOpen` failure. The body does not run in either mode.

#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use autumn_harvest::failure::{ActivityFailure, IntoActivityErrorString};
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::json;

use super::dispatch_support::{
    T0, TestClock, assert_completed, assert_replays, assert_waiting, count, end_breaker_cooldown,
    file_runtime, task_column, task_states,
};

#[activity(circuit_breaker = CircuitBreakerPolicy::new(
    2,
    Duration::from_secs(30),
    Duration::from_secs(60)
))]
async fn charge(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity(circuit_breaker = CircuitBreakerPolicy::new(
    2,
    Duration::from_secs(30),
    Duration::from_secs(60)
).with_open_mode(CircuitOpenMode::FailFast))]
async fn charge_fast(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn charge_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&charge_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

#[workflow]
async fn charge_fast_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&charge_fast_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// A body that fails while `failing` is set, and counts its calls.
fn switchable(
    failing: &Arc<AtomicBool>,
    calls: &Arc<AtomicU32>,
) -> impl Fn(serde_json::Value) -> Result<serde_json::Value, String> + Send + Sync + 'static {
    let failing = Arc::clone(failing);
    let calls = Arc::clone(calls);
    move |input| {
        calls.fetch_add(1, Ordering::SeqCst);
        if failing.load(Ordering::SeqCst) {
            Err("downstream is down".to_owned())
        } else {
            Ok(input)
        }
    }
}

/// Two retryable failures trip the breaker. The next task waits, and its
/// body does not run. After the cooldown, one probe runs. Its success closes
/// the breaker.
#[tokio::test]
async fn a_tripped_breaker_defers_the_next_task_until_a_probe_closes_it() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&charge_wf_info());
    let failing = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_body(&charge_info(), switchable(&failing, &calls));

    for n in 0..2 {
        let exec = rt.start_workflow("charge_wf", json!(n)).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(
            matches!(state, RunState::Completed(ref v) if v.as_str().unwrap().starts_with("failed")),
            "{state:?}"
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let exec = rt.start_workflow("charge_wf", json!(5)).unwrap();
    assert_waiting(
        &rt.run_until_blocked(exec).await.unwrap(),
        "an open breaker defers the task",
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the body did not run");
    assert_eq!(task_states(&path, exec), ["PENDING"]);
    assert_eq!(
        task_column(&path, exec, "attempt"),
        [Some("0".to_owned())],
        "a deferral spends no attempt"
    );
    assert!(rt.activity_attempts(exec, "charge").unwrap().is_empty());
    let wake = rt
        .next_wake_at()
        .unwrap()
        .expect("a deferred task is a wake");
    assert!(wake > clock.now(), "the deferral is in the future");

    failing.store(false, Ordering::SeqCst);
    end_breaker_cooldown(&rt, "charge");
    clock.advance(wake - clock.now());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!("completed 5"), "");
    assert_replays(
        "charge_wf",
        charge_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;

    let next = rt.start_workflow("charge_wf", json!(6)).unwrap();
    assert_completed(
        &rt.run_until_blocked(next).await.unwrap(),
        &json!("completed 6"),
        "the probe closed the breaker",
    );
}

/// In `FailFast` mode an open breaker fails the task at once, with the
/// non-retryable `CircuitOpen` error. The body does not run.
#[tokio::test]
async fn a_fail_fast_breaker_fails_the_task_with_circuit_open() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&charge_fast_wf_info());
    let failing = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_body(&charge_fast_info(), switchable(&failing, &calls));
    for n in 0..2 {
        let exec = rt.start_workflow("charge_fast_wf", json!(n)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
    }

    let exec = rt.start_workflow("charge_fast_wf", json!(9)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v.as_str().unwrap().contains("circuit breaker open")),
        "{state:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the body did not run");
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::ActivityFailed { error_type, non_retryable: true, .. }
                if error_type == "CircuitOpen"
        )),
        1,
        "{history:?}"
    );
    assert_replays("charge_fast_wf", charge_fast_wf_info().handler, history).await;
}

/// The number of `ActivityStarted` events in `history`.
fn starts(history: &[WorkflowEvent]) -> usize {
    count(history, |e| {
        matches!(e, WorkflowEvent::ActivityStarted { .. })
    })
}

/// A `FailFast` short circuit appends one `ActivityStarted`, then the
/// `CircuitOpen` failure, as Postgres does. Each tripping attempt also
/// appends one start, because its body ran.
#[tokio::test]
async fn a_fail_fast_short_circuit_appends_a_start_before_circuit_open() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&charge_fast_wf_info());
    let failing = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_body(&charge_fast_info(), switchable(&failing, &calls));
    for n in 0..2 {
        let exec = rt.start_workflow("charge_fast_wf", json!(n)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
        let history = rt.load_history(exec).unwrap();
        assert_eq!(starts(&history), 1, "the body ran once: {history:?}");
    }

    let exec = rt.start_workflow("charge_fast_wf", json!(9)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the body did not run");
    let history = rt.load_history(exec).unwrap();
    assert_eq!(starts(&history), 1, "{history:?}");
    let started = history
        .iter()
        .position(|e| matches!(e, WorkflowEvent::ActivityStarted { .. }))
        .expect("one ActivityStarted");
    let failed = history
        .iter()
        .position(|e| {
            matches!(e, WorkflowEvent::ActivityFailed { error_type, .. }
                if error_type == "CircuitOpen")
        })
        .expect("one CircuitOpen failure");
    assert!(started < failed, "the start comes first: {history:?}");
    assert_replays("charge_fast_wf", charge_fast_wf_info().handler, history).await;
}

/// A `Defer` breaker puts the task back before the body runs. So it appends
/// no `ActivityStarted`, as Postgres does.
#[tokio::test]
async fn a_deferred_breaker_appends_no_start() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&charge_wf_info());
    let failing = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_body(&charge_info(), switchable(&failing, &calls));
    for n in 0..2 {
        let exec = rt.start_workflow("charge_wf", json!(n)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
    }

    let exec = rt.start_workflow("charge_wf", json!(5)).unwrap();
    assert_waiting(
        &rt.run_until_blocked(exec).await.unwrap(),
        "an open breaker defers the task",
    );
    let history = rt.load_history(exec).unwrap();
    assert_eq!(starts(&history), 0, "{history:?}");
}

/// A non-retryable failure is not evidence of a sick downstream. It never
/// trips the breaker.
#[tokio::test]
async fn non_retryable_failures_never_trip_the_breaker() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&charge_wf_info());
    let calls = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&calls);
    rt.register_activity_with_body(&charge_info(), move |_input| {
        seen.fetch_add(1, Ordering::SeqCst);
        Err(
            ActivityFailure::non_retryable("BadInput", "the card number is wrong")
                .into_error_payload(),
        )
    });
    for n in 0..5 {
        let exec = rt.start_workflow("charge_wf", json!(n)).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 5, "every body ran");
}

/// A retry policy with `Validation` on its non-retryable list.
fn validation_policy() -> RetryPolicy {
    RetryPolicy {
        non_retryable_errors: vec!["Validation".to_owned()],
        ..RetryPolicy::fixed(3, Duration::ZERO)
    }
}

#[activity(
    retry = validation_policy(),
    circuit_breaker = CircuitBreakerPolicy::new(
        2,
        Duration::from_secs(30),
        Duration::from_secs(60)
    )
)]
async fn validate(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn validate_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&validate_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// A failure that the retry policy lists ends the task, as a typed
/// non-retryable failure does. So it never trips the breaker either.
#[tokio::test]
async fn a_policy_listed_failure_never_trips_the_breaker() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&validate_wf_info());
    let calls = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&calls);
    rt.register_activity_with_body(&validate_info(), move |_input| {
        seen.fetch_add(1, Ordering::SeqCst);
        Err(
            ActivityFailure::retryable("Validation", "the card number is wrong")
                .into_error_payload(),
        )
    });
    for n in 0..5 {
        let exec = rt.start_workflow("validate_wf", json!(n)).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 5, "every body ran once");
}

#[activity]
async fn untracked(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn untracked_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&untracked_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// An activity with no breaker never short-circuits.
#[tokio::test]
async fn an_activity_without_a_breaker_never_short_circuits() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&untracked_wf_info());
    let failing = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_body(&untracked_info(), switchable(&failing, &calls));
    for n in 0..6 {
        let exec = rt.start_workflow("untracked_wf", json!(n)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 6);
}

/// A breaker on a local activity is not tracked, as on Postgres. The macro
/// refuses it, so the test builds the `ActivityInfo` by hand.
#[tokio::test]
async fn a_local_activity_breaker_is_not_tracked() {
    #[activity(local = true)]
    async fn local_charge(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    #[workflow]
    async fn local_charge_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
        let mut info = local_charge_info();
        info.circuit_breaker = Some(CircuitBreakerPolicy::new(
            1,
            Duration::from_secs(30),
            Duration::from_secs(60),
        ));
        match ctx.execute_local_activity::<_, i64>(&info, n).await {
            Ok(v) => Ok(format!("completed {v}")),
            Err(e) => Ok(format!("failed: {e}")),
        }
    }

    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&local_charge_wf_info());
    let mut info = local_charge_info();
    info.circuit_breaker = Some(CircuitBreakerPolicy::new(
        1,
        Duration::from_secs(30),
        Duration::from_secs(60),
    ));
    let failing = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_body(&info, switchable(&failing, &calls));
    for n in 0..3 {
        let exec = rt.start_workflow("local_charge_wf", json!(n)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3, "a local body always runs");
}

#[activity(
    circuit_breaker = CircuitBreakerPolicy::new(
        2,
        Duration::from_secs(30),
        Duration::from_secs(60)
    ).with_open_mode(CircuitOpenMode::FailFast),
    rate_limit_rps = 0.001,
    rate_limit_burst = 3.0,
    rate_limit_key = "metered"
)]
async fn metered(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn metered_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&metered_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// The token balance of the `metered` bucket.
fn metered_tokens(path: &std::path::Path) -> f64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT tokens FROM harvest_rate_limit_buckets WHERE bucket_key = 'metered'",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

/// An activity with a breaker takes its token only when the breaker allows
/// the call, as on Postgres. A short circuit spends no token.
#[tokio::test]
async fn a_short_circuit_spends_no_rate_limit_token() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    TestClock::install(&mut rt, T0);
    rt.register_workflow(&metered_wf_info());
    let failing = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_body(&metered_info(), switchable(&failing, &calls));
    for n in 0..2 {
        let exec = rt.start_workflow("metered_wf", json!(n)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
    }
    assert!(
        (metered_tokens(&path) - 1.0).abs() < 1e-9,
        "two calls took two tokens"
    );

    for n in 2..5 {
        let exec = rt.start_workflow("metered_wf", json!(n)).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(
            matches!(state, RunState::Completed(ref v) if v.as_str().unwrap().starts_with("failed")),
            "{state:?}"
        );
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the open breaker ran no body"
    );
    assert!(
        (metered_tokens(&path) - 1.0).abs() < 1e-9,
        "a short circuit takes no token: {}",
        metered_tokens(&path)
    );
}

/// A second registration with the same policy keeps the state of the
/// breaker. An open breaker stays open.
#[tokio::test]
async fn a_registration_with_the_same_policy_keeps_an_open_breaker() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&charge_fast_wf_info());
    let failing = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_body(&charge_fast_info(), switchable(&failing, &calls));
    for n in 0..2 {
        let exec = rt.start_workflow("charge_fast_wf", json!(n)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
    }
    failing.store(false, Ordering::SeqCst);
    rt.register_activity_with_body(&charge_fast_info(), switchable(&failing, &calls));
    rt.register_workflow(&charge_wf_info());

    let exec = rt.start_workflow("charge_fast_wf", json!(9)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v.as_str().unwrap().contains("circuit")),
        "the breaker is still open: {state:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the body did not run");
}

/// An operator force holds dispatch at the next claim, and a force close
/// lets the next claim run. Mirrors the Postgres test
/// `force_open_and_close_through_shared_registry`.
#[tokio::test]
async fn a_forced_open_breaker_holds_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&charge_wf_info());
    let failing = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_body(&charge_info(), switchable(&failing, &calls));
    assert!(rt.circuit_breakers().has_policy("charge"));
    assert!(!rt.circuit_breakers().has_policy("untracked"));
    assert!(
        rt.force_circuit("untracked", true).is_none(),
        "an activity with no breaker has nothing to force"
    );

    let opened = rt
        .force_circuit("charge", true)
        .expect("a declared breaker");
    assert!(opened.forced_open);
    assert_eq!(opened.state, "open");
    let exec = rt.start_workflow("charge_wf", json!(3)).unwrap();
    assert_waiting(
        &rt.run_until_blocked(exec).await.unwrap(),
        "a forced breaker defers the task",
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the body did not run");
    assert_eq!(task_states(&path, exec), ["PENDING"]);

    let closed = rt
        .force_circuit("charge", false)
        .expect("a declared breaker");
    assert!(!closed.forced_open);
    assert_eq!(closed.state, "closed");
    let snapshot = rt
        .circuit_breakers()
        .snapshot("charge", std::time::Instant::now())
        .unwrap();
    assert_eq!(snapshot.state, "closed", "the registry holds the force");
    // The deferral of a forced breaker has no probe time. So it waits the
    // cooldown of 60 s, capped at 30 s.
    clock.advance(30_000);
    assert_completed(
        &rt.run_until_blocked(exec).await.unwrap(),
        &json!("completed 3"),
        "a force close lets the task run",
    );
    assert_replays(
        "charge_wf",
        charge_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// Two runtimes that share one registry hold one force. The second file
/// opens after the force and still defers the task. A Postgres worker
/// process shares one registry over each shard that it polls.
#[tokio::test]
async fn runtimes_that_share_breakers_hold_one_force() {
    let dir = tempfile::tempdir().unwrap();
    let shared = std::sync::OnceLock::new();
    let first_path = dir.path().join("first.db");
    let mut first = SqliteRuntime::open(&first_path).unwrap();
    first.register_activity(&charge_info());
    assert!(
        first.share_circuit_breakers(&shared),
        "the first one seeds it"
    );
    first
        .force_circuit("charge", true)
        .expect("a declared breaker");

    let second_path = dir.path().join("second.db");
    let mut second = SqliteRuntime::open(&second_path).unwrap();
    TestClock::install(&mut second, T0);
    second.register_workflow(&charge_wf_info());
    let failing = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicU32::new(0));
    second.register_activity_with_body(&charge_info(), switchable(&failing, &calls));
    assert!(second.share_circuit_breakers(&shared), "the same policies");
    assert!(Arc::ptr_eq(
        &first.circuit_breakers(),
        &second.circuit_breakers()
    ));
    let exec = second.start_workflow("charge_wf", json!(4)).unwrap();
    assert_waiting(
        &second.run_until_blocked(exec).await.unwrap(),
        "the force of the first runtime defers the task",
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the body did not run");
    assert_eq!(task_states(&second_path, exec), ["PENDING"]);

    let closed = second
        .force_circuit("charge", false)
        .expect("a declared breaker");
    assert!(!closed.forced_open);
    let seen = first
        .circuit_breakers()
        .snapshot("charge", std::time::Instant::now())
        .unwrap();
    assert!(!seen.forced_open, "the first runtime sees the close");
}

/// A runtime with other breaker policies keeps its own registry. One
/// registry cannot hold two policies for one activity.
#[tokio::test]
async fn a_runtime_with_other_policies_keeps_its_own_breakers() {
    let dir = tempfile::tempdir().unwrap();
    let shared = std::sync::OnceLock::new();
    let mut first = SqliteRuntime::open(dir.path().join("first.db")).unwrap();
    first.register_activity(&charge_info());
    assert!(first.share_circuit_breakers(&shared));

    let mut other = SqliteRuntime::open(dir.path().join("other.db")).unwrap();
    other.register_activity(&charge_fast_info());
    assert!(!other.share_circuit_breakers(&shared), "other policies");
    assert!(!Arc::ptr_eq(
        &first.circuit_breakers(),
        &other.circuit_breakers()
    ));
    assert!(other.circuit_breakers().has_policy("charge_fast"));
}
