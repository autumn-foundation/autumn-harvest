//! A failed workflow task of a remote decision keeps the frozen policy of
//! each target type.
//!
//! A remote verdict can fail its task in three more ways. The body can pass
//! the workflow task budget. A payload of the verdict can fail to seal. A
//! local body can run, and its result can fail to seal. Each settle can
//! still close the run. A cut at the strike threshold fails the run. A
//! pending cancel seals `CANCELLED` over a failed task. A run whose local
//! body ran fails. So each such verdict carries the policy of each target
//! type that the decider registers. A target type that only the decider
//! registers then keeps its quota key, its concurrency limit and its run
//! timeout.
//!
//! A Postgres worker writes the terminal of the run that it decides, so it
//! reads its own registry. The twins are the Postgres
//! `run_defaults_start_paths_tests::a_cancel_trigger_target_start_takes_the_declared_values`
//! and `an_inline_target_start_takes_the_declared_values`.
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::completion_trigger::{CompletionTrigger, InputMapping, TerminalState};
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{SqliteRuntime, StartOptions};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{FAR, driver, run_state};

/// The run timeout of the target type of the decider.
const FAILED_TIMEOUT_MS: i64 = 3_600_000;

/// The concurrency limit of the target type of the decider.
const FAILED_LIMIT: i64 = 3;

/// The text that the codec of this suite refuses to encode.
const MARKER: &str = "unsealable-value";

/// A time past the default workflow task budget of sixty seconds.
const PAST_BUDGET: Duration = Duration::from_secs(61);

/// The target type of the decider. It waits for `go`, so a target stays
/// open.
#[workflow(
    execution_timeout = "1h",
    quota(key = "input.tenant", max_active_executions = 5),
    concurrency(key = "input.tenant", limit = 3)
)]
async fn tf_failed_target(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// A source type that runs past the budget in its first poll.
#[workflow]
async fn tf_slow_source(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    tokio::time::advance(PAST_BUDGET).await;
    tokio::task::yield_now().await;
    Ok(input)
}

/// A source type that waits for `go`, so its second decision can stall.
#[workflow]
async fn tf_waiting_source(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// A source type whose result does not encode.
#[workflow]
async fn tf_unsealable_source(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(json!({ "marker": MARKER, "input": input }))
}

/// A local activity whose output does not encode.
#[activity(local = true, retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn tf_unsealable_local(_ctx: &ActivityContext, n: i64) -> Result<String, String> {
    Ok(format!("{MARKER}:{n}"))
}

/// A source type that runs [`tf_unsealable_local`].
#[workflow]
async fn tf_local_source(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let out: String = ctx
        .execute_local_activity(&tf_unsealable_local_info(), 1)
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "out": out, "input": input }))
}

/// A codec that refuses each value with [`MARKER`]. It reverses the bytes
/// of each other value.
#[derive(Debug)]
struct Refusing;

impl PayloadCodec for Refusing {
    fn codec_id(&self) -> &'static str {
        "refusing"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let needle = MARKER.as_bytes();
        if raw.windows(needle.len()).any(|window| window == needle) {
            return Err(CodecError("the key service refuses this value".to_owned()));
        }
        Ok(raw.iter().rev().copied().collect())
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.iter().rev().copied().collect())
    }
}

/// The codecs of the suites that refuse [`MARKER`].
fn refusing() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(Refusing));
    codecs
}

/// A serving process of the newer build that registers `source` and the
/// target type of this suite.
fn failed_decider(source: &WorkflowInfo) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(source);
    rt.register_workflow(&tf_failed_target_info());
    rt.register_activity(&tf_unsealable_local_info());
    rt.set_worker_id("decider");
    rt
}

/// Store a trigger from `source` to the target type of this suite on the
/// driver, for the close `state`. The input names tenant `a`.
fn failed_trigger(rt: &mut SqliteRuntime, source: &str, state: TerminalState) -> Uuid {
    let mut trigger =
        CompletionTrigger::new(source, "tf_failed_target").with_terminal_states(vec![state]);
    trigger.input_mapping = InputMapping::Static(json!({ "tenant": "a" }));
    trigger.queue_name = Some(FAR.to_owned());
    rt.put_completion_trigger(&trigger).unwrap();
    trigger.id
}

/// The stored admission facts of one target run.
#[derive(Debug, PartialEq, Eq)]
struct Admitted {
    timeout_ms: Option<i64>,
    quota_key: Option<String>,
    concurrency_key: Option<String>,
    concurrency_limit: Option<i64>,
}

/// The admission facts of the declared policy of the decider for tenant
/// `a`.
fn declared_facts() -> Admitted {
    Admitted {
        timeout_ms: Some(FAILED_TIMEOUT_MS),
        quota_key: Some("a".to_owned()),
        concurrency_key: Some("a".to_owned()),
        concurrency_limit: Some(FAILED_LIMIT),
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

/// Start a run of `source` on the `far` queue.
fn start_on_far(rt: &mut SqliteRuntime, source: &str) -> ExecutionId {
    rt.start_workflow_with_options(source, json!({}), StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id
}

/// Drive the file and decide each decision on `far` until `exec` leaves
/// `RUNNING`. A cut under the strike threshold returns an error, so the
/// settle result is not checked.
async fn drive_through_failures(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    path: &Path,
    exec: ExecutionId,
) {
    for _ in 0..32 {
        rt.poll_once().await.unwrap();
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            let _settled = rt.apply_remote_decision(verdict).await;
        }
        if run_state(path, exec) != "RUNNING" {
            return;
        }
    }
    panic!("the run did not close: {}", run_state(path, exec));
}

// A body that passes the budget at the strike threshold fails the run. The
// cut verdict carries the frozen policy, so the target of the failure keeps
// the declared values of the decider. Twin of the Postgres
// `run_defaults_start_paths_tests::an_inline_target_start_takes_the_declared_values`.
#[tokio::test(start_paused = true)]
async fn a_threshold_cut_starts_the_target_with_the_declared_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cut.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&tf_slow_source_info());
    rt.set_poison_pill_threshold(1);
    let mut far = failed_decider(&tf_slow_source_info());
    let id = failed_trigger(&mut rt, "tf_slow_source", TerminalState::Failed);
    let source = start_on_far(&mut rt, "tf_slow_source");
    drive_through_failures(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "FAILED");
    assert_eq!(admitted(&path, id, source), Some(declared_facts()));
}

// A claim that stalls at the strike threshold fails the run. The stall cut
// has no verdict. It reads the frozen policy of the last verdict of the run,
// so the target of the failure keeps the declared values of the decider.
#[tokio::test]
async fn a_stall_cut_starts_the_target_with_the_policy_of_the_last_verdict() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stall.db");
    let (mut rt, clock) = driver(&path);
    rt.register_workflow(&tf_waiting_source_info());
    rt.set_poison_pill_threshold(1);
    let mut far = failed_decider(&tf_waiting_source_info());
    let id = failed_trigger(&mut rt, "tf_waiting_source", TerminalState::Failed);
    let source = start_on_far(&mut rt, "tf_waiting_source");

    // The first verdict settles, and the run waits for `go`.
    rt.poll_once().await.unwrap();
    let decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    let verdict = far.decide_remote(&decisions[0]).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(run_state(&path, source), "RUNNING");

    // The next decision goes to a claimant that stalls.
    rt.send_signal(source, "go", json!(null)).unwrap();
    rt.poll_once().await.unwrap();
    let decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    let key = decisions[0].key();
    assert!(!rt.remote_decision_stalled(&key, 1));
    clock.advance(121_000);
    assert!(rt.remote_decision_stalled(&key, 1));
    assert!(rt.cut_stalled_remote_decision(&key).unwrap());

    assert_eq!(run_state(&path, source), "FAILED");
    assert_eq!(admitted(&path, id, source), Some(declared_facts()));
}

// A result that does not seal fails the task. Under a pending cancel the
// settle seals `CANCELLED` all the same. The failed verdict keeps the frozen
// policy, so the cancel target keeps the declared values of the decider.
// Twin of the Postgres
// `run_defaults_start_paths_tests::a_cancel_trigger_target_start_takes_the_declared_values`.
#[tokio::test]
async fn an_unsealed_result_under_a_cancel_starts_the_target_with_the_declared_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unsealed_cancel.db");
    let (mut rt, _clock) = driver(&path);
    rt.set_payload_codecs(refusing()).unwrap();
    rt.register_workflow(&tf_unsealable_source_info());
    let mut far = failed_decider(&tf_unsealable_source_info());
    far.set_payload_codecs(refusing()).unwrap();
    let id = failed_trigger(&mut rt, "tf_unsealable_source", TerminalState::Cancelled);
    let source = start_on_far(&mut rt, "tf_unsealable_source");
    rt.cancel(source, "stop").unwrap();
    drive_through_failures(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "CANCELLED");
    assert_eq!(admitted(&path, id, source), Some(declared_facts()));
}

// A local body that ran, with a result that does not seal, fails the run.
// The verdict keeps the frozen policy, so the target of the failure keeps
// the declared values of the decider. Twin of the Postgres
// `run_defaults_start_paths_tests::an_inline_target_start_takes_the_declared_values`.
#[tokio::test]
async fn an_unsealed_local_body_starts_the_target_with_the_declared_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unsealed_local.db");
    let (mut rt, _clock) = driver(&path);
    rt.set_payload_codecs(refusing()).unwrap();
    rt.register_workflow(&tf_local_source_info());
    let mut far = failed_decider(&tf_local_source_info());
    far.set_payload_codecs(refusing()).unwrap();
    let id = failed_trigger(&mut rt, "tf_local_source", TerminalState::Failed);
    let source = start_on_far(&mut rt, "tf_local_source");
    drive_through_failures(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "FAILED");
    assert_eq!(admitted(&path, id, source), Some(declared_facts()));
}
