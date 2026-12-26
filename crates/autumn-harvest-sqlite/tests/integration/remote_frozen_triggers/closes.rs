//! The frozen target of a close that differs from the outcome of the body.
//!
//! The settle of a remote verdict can seal another state than the body
//! returned. A pending cancel seals `CANCELLED` over a body that completed
//! or failed in its cleanup. A run deadline that passed during the decision
//! seals `TIMED_OUT`. A result past the depth cap seals `FAILED`. The
//! decider freezes the target of each trigger for the close that the settle
//! seals. So a target type that only the decider registers keeps its quota
//! key, its concurrency limit and its run timeout, as an inline fire does.
//!
//! A Postgres worker writes the terminal of the run that it decides, so it
//! freezes no target. Its cancel seal and its timeout scan fire each
//! trigger with the registry of the worker. The twin is the Postgres
//! `run_defaults_start_paths_tests::a_cancel_trigger_target_start_takes_the_declared_values`.

use std::path::Path;

use autumn_harvest::completion_trigger::{CompletionTrigger, InputMapping, TerminalState};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{SqliteRuntime, StartOptions};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{FAR, assert_replays, driver, run_state, tf_failing_info, tf_source_info};

/// The run timeout of the close target type of the decider.
const CLOSE_TIMEOUT_MS: i64 = 3_600_000;

/// The concurrency limit of the close target type of the decider.
const CLOSE_LIMIT: i64 = 3;

/// The target type of the decider. It waits for `go`, so a target stays
/// open.
#[workflow(
    execution_timeout = "1h",
    quota(key = "input.tenant", max_active_executions = 5),
    concurrency(key = "input.tenant", limit = 3)
)]
async fn tf_close_target(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// A source type with a run timeout of ten seconds. It returns its input.
#[workflow(execution_timeout = "10s")]
async fn tf_timed_source(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// A source type whose result wraps its input past the depth cap.
#[workflow]
async fn tf_deep_source(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let mut value = input;
    for _ in 0..=autumn_harvest::payload_depth::MAX_PAYLOAD_DEPTH {
        value = json!([value]);
    }
    Ok(value)
}

/// A local activity of [`tf_fork_source`]. A recorded fork refuses it, so
/// it never runs here.
#[activity(local = true)]
async fn tf_fork_probe(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// A source type that runs [`tf_fork_probe`] only when its input asks for
/// it. It returns its input.
#[workflow]
async fn tf_fork_source(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["local"] == json!(true) {
        let _: i64 = ctx
            .execute_local_activity(&tf_fork_probe_info(), 1)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(input)
}

/// A serving process of the newer build that registers `sources` and the
/// close target type.
fn close_decider(sources: &[WorkflowInfo]) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    for source in sources {
        rt.register_workflow(source);
    }
    rt.register_workflow(&tf_close_target_info());
    rt.set_worker_id("decider");
    rt
}

/// Store a trigger from `source` to the close target type on the driver,
/// for the close `state`. The input names tenant `a`.
fn close_trigger(rt: &mut SqliteRuntime, source: &str, state: TerminalState) -> Uuid {
    let mut trigger =
        CompletionTrigger::new(source, "tf_close_target").with_terminal_states(vec![state]);
    trigger.input_mapping = InputMapping::Static(json!({ "tenant": "a" }));
    trigger.queue_name = Some(FAR.to_owned());
    rt.put_completion_trigger(&trigger).unwrap();
    trigger.id
}

/// The stored admission facts of one close target run.
#[derive(Debug, PartialEq, Eq)]
struct Admitted {
    timeout_ms: Option<i64>,
    quota_key: Option<String>,
    concurrency_key: Option<String>,
    concurrency_limit: Option<i64>,
}

/// The admission facts that the decider freezes for tenant `a`.
fn frozen_facts() -> Admitted {
    Admitted {
        timeout_ms: Some(CLOSE_TIMEOUT_MS),
        quota_key: Some("a".to_owned()),
        concurrency_key: Some("a".to_owned()),
        concurrency_limit: Some(CLOSE_LIMIT),
    }
}

/// The admission facts of the target of the pair `(trigger, source)`.
fn admitted(path: &Path, trigger: Uuid, source: ExecutionId) -> Option<Admitted> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let workflow_id = format!("completion-trigger-{trigger}-{source}");
    let mut stmt = raw
        .prepare(
            "SELECT execution_timeout_ms, quota_key, concurrency_key, concurrency_limit \
             FROM harvest_executions WHERE workflow_id = ?1",
        )
        .unwrap();
    let rows: Vec<Admitted> = stmt
        .query_map([&workflow_id], |r| {
            Ok(Admitted {
                timeout_ms: r.get(0)?,
                quota_key: r.get(1)?,
                concurrency_key: r.get(2)?,
                concurrency_limit: r.get(3)?,
            })
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(rows.len() <= 1, "one target for each pair: {rows:?}");
    rows.into_iter().next()
}

/// Start a run of `source` with `input` on the `far` queue.
fn start_on_far(rt: &mut SqliteRuntime, source: &str, input: Value) -> ExecutionId {
    rt.start_workflow_with_options(source, input, StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id
}

// A pending cancel seals `CANCELLED` over a cleanup that completes. The
// decider freezes the cancel target. So a target type that only the decider
// registers keeps its quota key, its concurrency limit and its run timeout.
// Twin of the Postgres
// `run_defaults_start_paths_tests::a_cancel_trigger_target_start_takes_the_declared_values`.
#[tokio::test]
async fn a_cancel_target_of_a_cleanup_that_completes_takes_the_frozen_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cancel_ok.db");
    let (mut rt, _clock) = driver(&path);
    let mut far = close_decider(&[tf_source_info()]);
    let id = close_trigger(&mut rt, "tf_source", TerminalState::Cancelled);
    let source = start_on_far(&mut rt, "tf_source", json!({ "tenant": "a" }));
    rt.cancel(source, "stop").unwrap();
    super::drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "CANCELLED");
    assert_eq!(admitted(&path, id, source), Some(frozen_facts()));
    let history = rt.load_history(source).unwrap();
    assert_replays("tf_source", tf_source_info().handler, history).await;
}

// A pending cancel seals `CANCELLED` over a cleanup that fails, as the
// inline settle does. Twin of the Postgres
// `run_defaults_start_paths_tests::a_cancel_trigger_target_start_takes_the_declared_values`.
#[tokio::test]
async fn a_cancel_target_of_a_cleanup_that_fails_takes_the_frozen_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cancel_err.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&tf_failing_info());
    let mut far = close_decider(&[tf_failing_info()]);
    let id = close_trigger(&mut rt, "tf_failing", TerminalState::Cancelled);
    let source = start_on_far(&mut rt, "tf_failing", json!({}));
    rt.cancel(source, "stop").unwrap();
    super::drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "CANCELLED");
    assert_eq!(admitted(&path, id, source), Some(frozen_facts()));
}

// A decider that does not register the source type fails the task. Under a
// pending cancel the settle seals `CANCELLED` all the same. The failed
// verdict still freezes the cancel target. Twin of the Postgres
// `run_defaults_start_paths_tests::a_cancel_trigger_target_start_takes_the_declared_values`.
#[tokio::test]
async fn a_cancel_target_of_a_failed_task_takes_the_frozen_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cancel_task.db");
    let (mut rt, _clock) = driver(&path);
    let mut far = close_decider(&[]);
    let id = close_trigger(&mut rt, "tf_source", TerminalState::Cancelled);
    let source = start_on_far(&mut rt, "tf_source", json!({ "tenant": "a" }));
    rt.cancel(source, "stop").unwrap();
    super::drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "CANCELLED");
    assert_eq!(admitted(&path, id, source), Some(frozen_facts()));
}

// The run deadline passes while the decider decides. The settle seals
// `TIMED_OUT` over a completed body. The decider freezes the timeout
// target, so the target keeps the frozen admission. Twin of the Postgres
// `run_defaults_start_paths_tests::an_inline_target_start_takes_the_declared_values`.
#[tokio::test]
async fn a_timeout_target_of_a_deadline_passed_in_the_decision_takes_the_frozen_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("timed_out.db");
    let (mut rt, clock) = driver(&path);
    rt.register_workflow(&tf_timed_source_info());
    let mut far = close_decider(&[tf_timed_source_info()]);
    let id = close_trigger(&mut rt, "tf_timed_source", TerminalState::TimedOut);
    let source = start_on_far(&mut rt, "tf_timed_source", json!({ "tenant": "a" }));
    super::drive_until_closed_with(&mut rt, &mut far, &path, source, |verdict| {
        clock.advance(20_000);
        verdict
    })
    .await;

    assert_eq!(run_state(&path, source), "TIMED_OUT");
    assert_eq!(admitted(&path, id, source), Some(frozen_facts()));
}

// A result past the depth cap fails the run on the driver. The decider
// freezes the failure target of that close. Twin of the Postgres
// `run_defaults_start_paths_tests::an_inline_target_start_takes_the_declared_values`.
#[tokio::test]
async fn a_failure_target_of_a_result_past_the_depth_cap_takes_the_frozen_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("deep.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&tf_deep_source_info());
    let mut far = close_decider(&[tf_deep_source_info()]);
    let id = close_trigger(&mut rt, "tf_deep_source", TerminalState::Failed);
    let source = start_on_far(&mut rt, "tf_deep_source", json!({}));
    super::drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "FAILED");
    assert_eq!(admitted(&path, id, source), Some(frozen_facts()));
}

// A recorded fork that takes a new local-activity branch fails on the
// driver with the refusal of the record. A recorded fork fires no
// completion trigger, so that close needs no frozen target, and no target
// starts. Twin of the Postgres
// `fork_tests::only_a_recorded_fork_suppresses_completion_notifications`.
#[tokio::test]
async fn a_refused_recorded_fork_starts_no_failure_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fork_refused.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&tf_fork_source_info());
    let mut far = close_decider(&[tf_fork_source_info()]);
    far.register_activity(&tf_fork_probe_info());
    let id = close_trigger(&mut rt, "tf_fork_source", TerminalState::Failed);
    let source = start_on_far(&mut rt, "tf_fork_source", json!({ "local": false }));
    super::drive_until_closed(&mut rt, &mut far, &path, source).await;
    assert_eq!(run_state(&path, source), "COMPLETED");

    let request = autumn_harvest::fork_plan::WorkflowForkRequest {
        reason: "what-if".to_owned(),
        operator_id: "tester".to_owned(),
        effects: autumn_harvest::event::ForkEffects::Recorded,
        input: Some(json!({ "local": true })),
        ..autumn_harvest::fork_plan::WorkflowForkRequest::default()
    };
    let forked = rt.fork(source, request).unwrap().new_exec_id;
    super::drive_until_closed(&mut rt, &mut far, &path, forked).await;

    assert_eq!(run_state(&path, forked), "FAILED");
    assert_eq!(admitted(&path, id, forked), None);
    let history = rt.load_history(forked).unwrap();
    assert_replays("tf_fork_source", tf_fork_source_info().handler, history).await;
}
