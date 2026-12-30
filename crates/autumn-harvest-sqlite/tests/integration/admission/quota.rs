//! Per-tenant quotas. Mirrors `quota_enforcement_tests.rs` of the core crate.

#![allow(clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;
use autumn_harvest::quota::QuotaResource;
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionFilter, ExecutionOutcome, RunState, SqliteError, SqliteRuntime,
};
use serde_json::{Value, json};

use super::{Rejected, assert_replays, rejected, runtime};

/// Waits for `go`, so it stays active.
#[workflow(quota(key = "input.tenant", max_active_executions = 2))]
async fn capped(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// The same cap on another type.
#[workflow(quota(key = "input.tenant", max_active_executions = 2))]
async fn capped_peer(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

#[workflow(quota(key = "input.tenant", max_history_bytes = "1KiB"))]
async fn history_capped(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

#[workflow(quota(key = "input.tenant"))]
async fn no_caps(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Runs `step` forever, so a history cap ends it with a dead letter.
#[workflow(quota(key = "input.tenant", max_dead_letters = 1))]
async fn dead_letter_capped(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    loop {
        ctx.execute_activity_raw("step", json!(null), "default")
            .await
            .map_err(|e| e.to_string())?;
    }
}

/// Fails its first attempt, then completes.
#[workflow(
    quota(key = "input.tenant", max_active_executions = 1),
    retry = RetryPolicy::fixed(2, std::time::Duration::from_millis(1))
)]
async fn flaky(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let attempt = ctx
        .execute_activity_raw("count_attempt", json!(null), "default")
        .await
        .map_err(|e| e.to_string())?;
    if attempt == json!(1) {
        return Err("first attempt fails".to_string());
    }
    Ok(input)
}

/// Continues as new once, then waits for `go`.
#[workflow(quota(key = "input.tenant", max_active_executions = 1))]
async fn continues(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["round"] == json!(0) {
        ctx.continue_as_new(json!({ "tenant": input["tenant"], "round": 1 }))
            .await
            .map_err(|e| e.to_string())?;
    }
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// The child type of `parent`. One active run per tenant.
#[workflow(quota(key = "input.tenant", max_active_executions = 1))]
async fn quota_child(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["wait"] == json!(true) {
        let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    }
    Ok(input)
}

/// Starts one `quota_child` and awaits it.
#[workflow]
async fn parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("quota_child", json!({ "tenant": input["tenant"] }))
        .await
        .map_err(|e| e.to_string())
}

fn start(
    rt: &mut SqliteRuntime,
    name: &str,
    tenant: &str,
) -> Result<autumn_harvest::ExecutionId, SqliteError> {
    rt.start_workflow(name, json!({ "tenant": tenant }))
}

fn assert_quota_exceeded(
    err: &SqliteError,
    workflow: &str,
    key: &str,
    resource: QuotaResource,
    limit: u64,
) {
    let SqliteError::QuotaExceeded {
        workflow_name,
        key: got_key,
        resource: got,
        limit: got_limit,
        current,
    } = err
    else {
        panic!("expected QuotaExceeded, got {err:?}");
    };
    assert_eq!(workflow_name, workflow);
    assert_eq!(got_key, key);
    assert_eq!(*got, resource);
    assert_eq!(*got_limit, limit);
    assert!(
        *current >= limit,
        "current {current} must reach the limit {limit}"
    );
}

fn run_count(rt: &SqliteRuntime) -> usize {
    rt.list_executions(&ExecutionFilter::default())
        .unwrap()
        .executions
        .len()
}

#[tokio::test]
async fn the_active_executions_cap_admits_exactly_n_then_rejects_the_next() {
    let (mut rt, _clock) = runtime(&[capped_info()]);
    let first = start(&mut rt, "capped", "acme").unwrap();
    start(&mut rt, "capped", "acme").unwrap();
    let err = start(&mut rt, "capped", "acme").unwrap_err();
    assert_quota_exceeded(&err, "capped", "acme", QuotaResource::ActiveExecutions, 2);
    let SqliteError::QuotaExceeded { current, .. } = err else {
        unreachable!()
    };
    assert_eq!(current, 2, "current is the usage before this admission");
    assert_eq!(run_count(&rt), 2, "a rejected start writes no run");

    rt.run_until_blocked(first).await.unwrap();
    rt.send_signal(first, "go", json!(null)).unwrap();
    rt.run_until_blocked(first).await.unwrap();
    assert_replays(&rt, first, &[capped_info()]).await;
}

#[tokio::test]
async fn the_cap_isolates_per_key_and_per_workflow_type() {
    let (mut rt, _clock) = runtime(&[capped_info(), capped_peer_info()]);
    start(&mut rt, "capped", "acme").unwrap();
    start(&mut rt, "capped", "acme").unwrap();
    start(&mut rt, "capped", "globex").unwrap();
    start(&mut rt, "capped_peer", "acme").unwrap();
}

#[tokio::test]
async fn the_cap_frees_up_when_a_run_completes() {
    let (mut rt, _clock) = runtime(&[capped_info()]);
    let first = start(&mut rt, "capped", "acme").unwrap();
    start(&mut rt, "capped", "acme").unwrap();
    assert!(start(&mut rt, "capped", "acme").is_err());
    rt.send_signal(first, "go", json!(null)).unwrap();
    rt.run_until_blocked(first).await.unwrap();
    start(&mut rt, "capped", "acme").unwrap();
}

#[tokio::test]
async fn a_cancelled_run_frees_its_slot() {
    let (mut rt, _clock) = runtime(&[capped_info()]);
    let first = start(&mut rt, "capped", "acme").unwrap();
    start(&mut rt, "capped", "acme").unwrap();
    rt.cancel(first, "make room").unwrap();
    start(&mut rt, "capped", "acme").unwrap();
}

#[tokio::test]
async fn no_caps_and_an_unresolvable_key_are_noops() {
    let (mut rt, _clock) = runtime(&[no_caps_info(), capped_info()]);
    for _ in 0..5 {
        start(&mut rt, "no_caps", "acme").unwrap();
        rt.start_workflow("capped", json!({ "other": 1 })).unwrap();
    }
}

#[tokio::test]
async fn the_history_bytes_cap_rejects_once_exceeded() {
    let (mut rt, _clock) = runtime(&[history_capped_info()]);
    rt.start_workflow(
        "history_capped",
        json!({ "tenant": "acme", "pad": "x".repeat(2_048) }),
    )
    .unwrap();
    let err = start(&mut rt, "history_capped", "acme").unwrap_err();
    assert_quota_exceeded(
        &err,
        "history_capped",
        "acme",
        QuotaResource::HistoryBytes,
        1_024,
    );
    start(&mut rt, "history_capped", "globex").unwrap();
}

/// Mirrors `dead_letters_cap_rejects_once_reached`. The history cap writes
/// the dead letter of the run, with its quota key.
#[tokio::test]
async fn dead_letters_cap_rejects_once_reached() {
    let (mut rt, _clock) = runtime(&[dead_letter_capped_info()]);
    rt.register_activity_raw("step", ActivitySpec::new(1, |_: Value| Ok(json!(null))));
    rt.set_history_event_hard_cap(Some(10));
    let exec = start(&mut rt, "dead_letter_capped", "acme").unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let rows = rt.list_dead_letters(10, None).unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].quota_key.as_deref(), Some("acme"));
    assert_replays(&rt, exec, &[dead_letter_capped_info()]).await;

    let err = start(&mut rt, "dead_letter_capped", "acme").unwrap_err();
    assert_quota_exceeded(
        &err,
        "dead_letter_capped",
        "acme",
        QuotaResource::DeadLetters,
        1,
    );
    // Another key has no dead letter, so it starts.
    start(&mut rt, "dead_letter_capped", "globex").unwrap();
    assert_eq!(run_count(&rt), 2);
}

#[tokio::test]
async fn an_oversized_quota_key_is_rejected_before_any_write() {
    let (mut rt, _clock) = runtime(&[capped_info()]);
    let err = start(&mut rt, "capped", &"k".repeat(257)).unwrap_err();
    assert!(
        matches!(
            err,
            SqliteError::PayloadTooLarge {
                kind: "quota_key",
                observed_bytes: 257,
                cap_bytes: 256
            }
        ),
        "{err:?}"
    );
    assert_eq!(run_count(&rt), 0);
    start(&mut rt, "capped", &"k".repeat(256)).unwrap();
}

#[tokio::test]
async fn a_workflow_retry_is_not_blocked_by_the_cap() {
    let (mut rt, clock) = runtime(&[flaky_info()]);
    let attempts = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let seen = attempts.clone();
    rt.register_activity_raw(
        "count_attempt",
        ActivitySpec::new(1, move |_| {
            Ok(json!(
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1
            ))
        }),
    );
    let first = start(&mut rt, "flaky", "acme").unwrap();
    rt.run_until_blocked(first).await.unwrap();
    let retry = rt
        .successor(first)
        .unwrap()
        .expect("the failure schedules a retry");
    clock.set(10);
    let state = rt.run_until_blocked(retry).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(&rt, retry, &[flaky_info()]).await;
}

#[tokio::test]
async fn a_continue_as_new_successor_keeps_the_quota_key() {
    let (mut rt, _clock) = runtime(&[continues_info()]);
    let first = rt
        .start_workflow("continues", json!({ "tenant": "acme", "round": 0 }))
        .unwrap();
    let RunState::ContinuedAsNew(next) = rt.run_until_blocked(first).await.unwrap() else {
        panic!("the run continues as new");
    };
    rt.run_until_blocked(next).await.unwrap();
    let err = rt
        .start_workflow("continues", json!({ "tenant": "acme", "round": 1 }))
        .unwrap_err();
    assert_quota_exceeded(
        &err,
        "continues",
        "acme",
        QuotaResource::ActiveExecutions,
        1,
    );
    rt.send_signal(next, "go", json!(null)).unwrap();
    let state = rt.run_until_blocked(next).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(&rt, first, &[continues_info()]).await;
    assert_replays(&rt, next, &[continues_info()]).await;
}

#[tokio::test]
async fn a_child_over_its_quota_parks_the_parent_then_succeeds() {
    let infos = [parent_info(), quota_child_info()];
    let (mut rt, clock) = runtime(&infos);
    let occupant = rt
        .start_workflow("quota_child", json!({ "tenant": "acme", "wait": true }))
        .unwrap();
    let parent = start(&mut rt, "parent", "acme").unwrap();
    let state = rt.run_until_blocked(parent).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingTimer),
        "the parent waits: {state:?}"
    );
    assert!(matches!(
        rt.outcome(parent).unwrap(),
        ExecutionOutcome::Running
    ));
    assert!(
        rt.next_wake_at().unwrap().is_some(),
        "the backoff is a wake deadline"
    );

    rt.send_signal(occupant, "go", json!(null)).unwrap();
    rt.run_until_blocked(occupant).await.unwrap();
    clock.set(60_000);
    let state = rt.run_until_blocked(parent).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(&rt, parent, &infos).await;
    assert_replays(&rt, occupant, &infos).await;
    let children = rt
        .list_executions(&ExecutionFilter {
            workflow_name: Some("quota_child".to_string()),
            ..ExecutionFilter::default()
        })
        .unwrap();
    assert_eq!(children.executions.len(), 2, "the occupant and the child");
    for run in &children.executions {
        let exec: autumn_harvest::ExecutionId = run.exec_id.value().unwrap().parse().unwrap();
        assert_replays(&rt, exec, &infos).await;
    }
}

/// Each refused start counts once on `harvest.quota.rejected`, under the
/// type and the exhausted resource, as on Postgres. An admitted start counts
/// nothing.
#[tokio::test]
async fn a_refused_start_counts_on_the_quota_metric() {
    let (mut rt, _clock) = runtime(&[capped_info(), history_capped_info()]);
    let metrics = Rejected::install(&mut rt);
    start(&mut rt, "capped", "acme").unwrap();
    start(&mut rt, "capped", "acme").unwrap();
    assert_eq!(
        metrics.take(),
        Vec::new(),
        "an admitted start counts nothing"
    );

    start(&mut rt, "capped", "acme").unwrap_err();
    assert_eq!(metrics.take(), rejected("capped", "active_executions"));
    start(&mut rt, "capped", "acme").unwrap_err();
    assert_eq!(
        metrics.take(),
        rejected("capped", "active_executions"),
        "each refusal counts once"
    );

    rt.start_workflow(
        "history_capped",
        json!({ "tenant": "acme", "pad": "x".repeat(2_048) }),
    )
    .unwrap();
    start(&mut rt, "history_capped", "acme").unwrap_err();
    assert_eq!(metrics.take(), rejected("history_capped", "history_bytes"));
}

/// A child over its quota counts under the child type at each refused
/// cycle. The admitted child counts nothing.
#[tokio::test]
async fn a_refused_child_counts_on_the_quota_metric() {
    let infos = [parent_info(), quota_child_info()];
    let (mut rt, clock) = runtime(&infos);
    let metrics = Rejected::install(&mut rt);
    let occupant = rt
        .start_workflow("quota_child", json!({ "tenant": "acme", "wait": true }))
        .unwrap();
    let parent = start(&mut rt, "parent", "acme").unwrap();
    rt.run_until_blocked(parent).await.unwrap();
    assert_eq!(metrics.take(), rejected("quota_child", "active_executions"));

    rt.send_signal(occupant, "go", json!(null)).unwrap();
    rt.run_until_blocked(occupant).await.unwrap();
    clock.set(60_000);
    let state = rt.run_until_blocked(parent).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(
        metrics.take(),
        Vec::new(),
        "the admitted child counts nothing"
    );
}

/// A continue-as-new successor and a workflow retry are exempt from the
/// quota, so neither counts.
#[tokio::test]
async fn an_exempt_successor_does_not_count_on_the_quota_metric() {
    let (mut rt, _clock) = runtime(&[continues_info()]);
    let metrics = Rejected::install(&mut rt);
    let first = rt
        .start_workflow("continues", json!({ "tenant": "acme", "round": 0 }))
        .unwrap();
    let RunState::ContinuedAsNew(next) = rt.run_until_blocked(first).await.unwrap() else {
        panic!("the run continues as new");
    };
    rt.run_until_blocked(next).await.unwrap();
    assert_eq!(metrics.take(), Vec::new());
}

/// Runs a child in a non-cancellable block, then waits for `go`.
#[workflow]
async fn shields_a_child(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.non_cancellable(
        ctx.spawn_child_workflow_raw("quota_child", json!({ "tenant": input["tenant"] })),
    )
    .await
    .map_err(|e| e.to_string())?
    .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Runs a cleanup child in a non-cancellable block once it is cancelled.
#[workflow]
async fn shields_a_cleanup_child(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if !ctx.is_cancelled() {
        return ctx.wait_for_signal("go").await.map_err(|e| e.to_string());
    }
    ctx.non_cancellable(
        ctx.spawn_child_workflow_raw("quota_child", json!({ "tenant": input["tenant"] })),
    )
    .await
    .map_err(|e| e.to_string())?
    .map_err(|e| e.to_string())
}

/// Waits for `go` in a non-cancellable block, then starts a child after it.
#[workflow]
async fn shields_then_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx
        .non_cancellable(ctx.wait_for_signal("go"))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
    ctx.spawn_child_workflow_raw("quota_child", json!({ "tenant": input["tenant"] }))
        .await
        .map_err(|e| e.to_string())
}

/// Starts a detached `quota_child` after a closed block, next to an inline
/// local activity.
#[workflow]
async fn shields_then_detaches(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx
        .non_cancellable(ctx.wait_for_signal("go"))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
    ctx.spawn_child_workflow_detached_raw(
        "quota_child",
        json!({ "tenant": input["tenant"] }),
        autumn_harvest::ParentClosePolicy::Abandon,
    )
    .map_err(|e| e.to_string())?;
    ctx.execute_local_activity_raw("local_noop", json!(null), None, None)
        .await
        .map_err(|e| e.to_string())?;
    Ok(input)
}

/// Starts a detached `quota_child`, then returns.
#[workflow]
async fn detaches_then_returns(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw(
        "quota_child",
        json!({ "tenant": input["tenant"] }),
        autumn_harvest::ParentClosePolicy::Abandon,
    )
    .map_err(|e| e.to_string())?;
    Ok(input)
}

/// Starts a `quota_child` for `acme` that waits, so the quota is full.
fn occupy(rt: &mut SqliteRuntime) -> autumn_harvest::ExecutionId {
    rt.start_workflow("quota_child", json!({ "tenant": "acme", "wait": true }))
        .unwrap()
}

/// The number of `quota_child` runs.
fn quota_children(rt: &SqliteRuntime) -> usize {
    rt.list_executions(&ExecutionFilter {
        workflow_name: Some("quota_child".to_string()),
        ..ExecutionFilter::default()
    })
    .unwrap()
    .executions
    .len()
}

/// Asserts that the last drive ended `exec` with `stop` as its last event.
fn assert_cancelled(rt: &SqliteRuntime, exec: autumn_harvest::ExecutionId, state: &RunState) {
    assert!(
        matches!(state, RunState::Cancelled(reason) if reason == "stop"),
        "the cancel ends the run: {state:?}"
    );
    assert!(matches!(
        rt.outcome(exec).unwrap(),
        ExecutionOutcome::Terminated(state) if state == "CANCELLED"
    ));
    let history = rt.load_history(exec).unwrap();
    assert!(
        matches!(history.last(), Some(WorkflowEvent::WorkflowCancelled { reason }) if reason == "stop"),
        "{history:?}"
    );
}

/// A cancel ends a parent whose child start waits for a quota (issue #3098).
/// The quota stays full. The Postgres twin is
/// `a_cancel_ends_a_parent_blocked_on_a_child_quota`.
#[tokio::test]
async fn a_cancel_ends_a_parent_blocked_on_a_child_quota() {
    for name in ["parent", "detaches_then_returns"] {
        let infos = [
            parent_info(),
            detaches_then_returns_info(),
            quota_child_info(),
        ];
        let (mut rt, _clock) = runtime(&infos);
        let occupant = occupy(&mut rt);
        let blocked = start(&mut rt, name, "acme").unwrap();
        let state = rt.run_until_blocked(blocked).await.unwrap();
        assert!(matches!(state, RunState::WaitingTimer), "{name}: {state:?}");

        rt.send_signal(blocked, "stray", json!(1)).unwrap();
        rt.cancel(blocked, "stop").unwrap();
        let state = rt.run_until_blocked(blocked).await.unwrap();

        assert_cancelled(&rt, blocked, &state);
        assert_eq!(quota_children(&rt), 1, "{name}: only the occupant");
        assert!(matches!(
            rt.outcome(occupant).unwrap(),
            ExecutionOutcome::Running
        ));
        assert_replays(&rt, blocked, &infos).await;
    }
}

/// Cancels a run of `name` and asserts that its shielded child start waits
/// for the quota. Then frees the quota and drives the run to its end.
async fn cancel_a_shielded_child_start(
    name: &str,
    infos: &[WorkflowInfo],
) -> (SqliteRuntime, autumn_harvest::ExecutionId) {
    let (mut rt, clock) = runtime(infos);
    let occupant = occupy(&mut rt);
    let parent = start(&mut rt, name, "acme").unwrap();
    rt.run_until_blocked(parent).await.unwrap();
    rt.cancel(parent, "stop").unwrap();
    for pass in 1..=5 {
        clock.set(pass * 60_000);
        let state = rt.run_until_blocked(parent).await.unwrap();
        assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    }
    assert_eq!(quota_children(&rt), 1, "only the occupant");

    rt.send_signal(occupant, "go", json!(null)).unwrap();
    rt.run_until_blocked(occupant).await.unwrap();
    clock.set(600_000);
    let state = rt.run_until_blocked(parent).await.unwrap();
    assert_cancelled(&rt, parent, &state);
    assert_eq!(quota_children(&rt), 2, "the shielded child starts");
    (rt, parent)
}

/// A child start in a non-cancellable block waits for its quota, also under
/// a pending cancel (issue #3098).
#[tokio::test]
async fn a_shielded_child_start_waits_for_its_quota_under_a_cancel() {
    let infos = [shields_a_child_info(), quota_child_info()];
    let (rt, parent) = cancel_a_shielded_child_start("shields_a_child", &infos).await;
    let history = rt.load_history(parent).unwrap();
    assert!(
        history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ChildWorkflowCompleted { .. })),
        "the child completes before the seal: {history:?}"
    );
    assert_replays(&rt, parent, &infos).await;
}

/// The same for a block that the cancel cleanup itself opens.
#[tokio::test]
async fn a_shielded_cleanup_child_start_waits_for_its_quota() {
    let infos = [shields_a_cleanup_child_info(), quota_child_info()];
    cancel_a_shielded_child_start("shields_a_cleanup_child", &infos).await;
}

/// A refused cycle rolls back the close of its block too. The stored block
/// looks open, but its work is done, so the cancel ends the run (issue
/// #3098).
#[tokio::test]
async fn a_cancel_ends_a_parent_whose_refused_cycle_closed_its_block() {
    for name in ["shields_then_parent", "shields_then_detaches"] {
        let infos = [
            shields_then_parent_info(),
            shields_then_detaches_info(),
            quota_child_info(),
        ];
        let (mut rt, _clock) = runtime(&infos);
        rt.register_activity_raw(
            "local_noop",
            ActivitySpec::new(1, |_: Value| Ok(json!(null))),
        );
        occupy(&mut rt);
        let parent = start(&mut rt, name, "acme").unwrap();
        let state = rt.run_until_blocked(parent).await.unwrap();
        assert!(
            matches!(state, RunState::WaitingSignal(_)),
            "{name}: {state:?}"
        );
        rt.send_signal(parent, "go", json!(1)).unwrap();
        let state = rt.run_until_blocked(parent).await.unwrap();
        assert!(matches!(state, RunState::WaitingTimer), "{name}: {state:?}");

        rt.cancel(parent, "stop").unwrap();
        let state = rt.run_until_blocked(parent).await.unwrap();

        assert_cancelled(&rt, parent, &state);
        assert_eq!(quota_children(&rt), 1, "{name}: only the occupant");
        assert_replays(&rt, parent, &infos).await;
    }
}
