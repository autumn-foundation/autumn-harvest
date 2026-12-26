//! A trigger target that the decider never froze, on a driver that does not
//! register the type.
//!
//! The driver publishes the triggers of the source type with a decision.
//! The settle reads the triggers again, so an operator can add a trigger or
//! change its target type between the publish and the settle. The decider
//! then froze nothing for that target. A driver of an older build can lack
//! the type, so its registry has no quota key, no concurrency limit and no
//! run timeout either. The fire never starts such a target with no limits.
//! It waits in the outbox, and the relay starts it once the driver
//! registers the type. Its input must then meet the schema of that
//! registration. The wait has a bound. After it, the relay starts the
//! target with no declared values and no schema, as a Postgres worker does.
//!
//! The decider can also plan one close, and the settle seals another, such
//! as a history cap failure. No frozen target then matches the fire. The
//! verdict also carries the policy of each target type that the decider
//! registers, with no state. So such a fire starts at once with the
//! declared values of the decider, and never waits.
//!
//! A trigger that the decision held, with a target type that neither
//! process registers, starts at once with no declared values. The Postgres
//! worker that writes the terminal does the same with a type that it does
//! not register. The twin is the Postgres
//! `run_defaults_start_paths_tests::an_inline_target_of_a_type_the_worker_does_not_register_takes_no_declared_values`.
//!
//! A Postgres worker reads the triggers and writes the terminal in the
//! transaction of its decision. So it has no window between a publish and a
//! settle, and the deferral has no Postgres twin. Each history replays on
//! the core.

use std::path::Path;

use autumn_harvest::completion_trigger::{CompletionTrigger, InputMapping};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{SqliteRuntime, StartOptions};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    FAR, assert_replays, drive_until_closed, drive_until_closed_changing, driver, outbox_rows,
    relay_until_empty, run_error, run_state, start_source, tf_error_target_info, tf_failing_info,
    tf_source_info, tf_target_info,
};

/// The run timeout of the late target type.
const LATE_TIMEOUT_MS: i64 = 3_600_000;

/// The concurrency limit of the late target type.
const LATE_LIMIT: i64 = 3;

/// The longest wait of a start for its target type, in milliseconds. The
/// relay starts the target without the type after it.
const AWAITS_TYPE_GRACE_MS: i64 = 600_000;

/// A target type that only the decider registers at first. It waits for
/// `go`, so a target stays open.
#[workflow(
    execution_timeout = "1h",
    quota(key = "input.tenant", max_active_executions = 5),
    concurrency(key = "input.tenant", limit = 3)
)]
async fn tf_late_target(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// A serving process of the newer build. It registers the source type,
/// `tf_target` and the late target type.
fn late_decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&tf_source_info());
    rt.register_workflow(&tf_target_info());
    rt.register_workflow(&tf_late_target_info());
    rt.set_worker_id("decider");
    rt
}

/// The trigger `id` from `tf_source` to `target`, with the input of tenant
/// `a`, on the `far` queue.
fn late_trigger(id: Uuid, target: &str) -> CompletionTrigger {
    let mut trigger = CompletionTrigger::new("tf_source", target);
    trigger.id = id;
    trigger.input_mapping = InputMapping::Static(json!({ "tenant": "a" }));
    trigger.queue_name = Some(FAR.to_owned());
    trigger
}

/// The stored facts of the target run of one pair.
#[derive(Debug, PartialEq, Eq)]
struct Started {
    workflow_name: String,
    timeout_ms: Option<i64>,
    quota_key: Option<String>,
    concurrency_key: Option<String>,
    concurrency_limit: Option<i64>,
}

/// The facts that the late target type declares for tenant `a`.
fn declared_facts() -> Started {
    Started {
        workflow_name: "tf_late_target".to_owned(),
        timeout_ms: Some(LATE_TIMEOUT_MS),
        quota_key: Some("a".to_owned()),
        concurrency_key: Some("a".to_owned()),
        concurrency_limit: Some(LATE_LIMIT),
    }
}

/// The facts of a target of the type `name` that no process registers.
fn unregistered_facts(name: &str) -> Started {
    Started {
        workflow_name: name.to_owned(),
        timeout_ms: None,
        quota_key: None,
        concurrency_key: None,
        concurrency_limit: None,
    }
}

/// The target run of the pair `(trigger, source)`, if one started.
fn started(path: &Path, trigger: Uuid, source: ExecutionId) -> Option<Started> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let workflow_id = format!("completion-trigger-{trigger}-{source}");
    let mut stmt = raw
        .prepare(
            "SELECT workflow_name, execution_timeout_ms, quota_key, concurrency_key, \
             concurrency_limit FROM harvest_executions WHERE workflow_id = ?1",
        )
        .unwrap();
    let rows: Vec<Started> = stmt
        .query_map([&workflow_id], |r| {
            Ok(Started {
                workflow_name: r.get(0)?,
                timeout_ms: r.get(1)?,
                quota_key: r.get(2)?,
                concurrency_key: r.get(3)?,
                concurrency_limit: r.get(4)?,
            })
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(rows.len() <= 1, "one target for each pair: {rows:?}");
    rows.into_iter().next()
}

/// Assert that the fire of `(trigger, source)` waits in the outbox, and
/// that a relay of the driver without the type keeps it there.
async fn assert_waits_for_the_type(
    rt: &mut SqliteRuntime,
    clock: &super::TestClock,
    path: &Path,
    (trigger, source): (Uuid, ExecutionId),
) {
    assert_eq!(
        started(path, trigger, source),
        None,
        "the target never starts with no quota key, no concurrency limit and no run timeout"
    );
    assert!(
        rt.completion_trigger_fire(source, trigger)
            .unwrap()
            .is_some(),
        "the fire resolves the pair once"
    );
    assert_eq!(outbox_rows(path), 1, "the fire waits in the outbox");
    clock.advance(10_000);
    rt.poll_once().await.unwrap();
    assert_eq!(started(path, trigger, source), None, "the relay waits too");
    assert_eq!(outbox_rows(path), 1, "the driver still lacks the type");
}

// An operator adds a trigger between the publish and the settle. The
// decision never held it, so the decider froze nothing for it. The target
// waits until the driver registers the type, then starts with its declared
// values.
#[tokio::test]
async fn a_trigger_added_after_the_publish_waits_for_the_target_type() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late_added.db");
    let (mut rt, clock) = driver(&path);
    let mut far = late_decider();
    let id = Uuid::new_v4();
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed_changing(&mut rt, &mut far, &path, source, |rt| {
        rt.put_completion_trigger(&late_trigger(id, "tf_late_target"))
            .unwrap();
    })
    .await;
    assert_eq!(run_state(&path, source), "COMPLETED");
    assert_waits_for_the_type(&mut rt, &clock, &path, (id, source)).await;

    rt.register_workflow(&tf_late_target_info());
    relay_until_empty(&mut rt, &clock, &path).await;
    assert_eq!(started(&path, id, source), Some(declared_facts()));
    let history = rt.load_history(source).unwrap();
    assert_replays("tf_source", tf_source_info().handler, history).await;
}

// An operator changes the target type of a trigger between the publish
// and the settle. The decider froze the old type only. The new target
// waits until the driver registers its type. The old type never starts.
#[tokio::test]
async fn a_trigger_retargeted_after_the_publish_waits_for_the_target_type() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late_retargeted.db");
    let (mut rt, clock) = driver(&path);
    let mut far = late_decider();
    let id = Uuid::new_v4();
    rt.put_completion_trigger(&late_trigger(id, "tf_target"))
        .unwrap();
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed_changing(&mut rt, &mut far, &path, source, |rt| {
        rt.put_completion_trigger(&late_trigger(id, "tf_late_target"))
            .unwrap();
    })
    .await;
    assert_eq!(run_state(&path, source), "COMPLETED");
    assert_waits_for_the_type(&mut rt, &clock, &path, (id, source)).await;

    rt.register_workflow(&tf_late_target_info());
    relay_until_empty(&mut rt, &clock, &path).await;
    assert_eq!(started(&path, id, source), Some(declared_facts()));
}

// A history cap failure is a close that the decider did not plan, so it
// froze no run for it. The decider registers the target type, so the
// verdict carries the policy of that type with no state. The fire starts
// the target at once, though the driver lacks the type. Its quota key
// comes from the key expression of the decider and the error that the run
// stores.
#[tokio::test]
async fn a_history_cap_failure_starts_a_type_that_only_the_decider_registers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late_capped.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&tf_failing_info());
    let mut far = late_decider();
    far.register_workflow(&tf_failing_info());
    far.register_workflow(&tf_error_target_info());
    let id = super::error_trigger(&mut rt);
    let source = rt
        .start_workflow_with_options("tf_failing", json!({}), StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id;
    rt.set_history_event_hard_cap(Some(1));
    drive_until_closed(&mut rt, &mut far, &path, source).await;
    assert_eq!(run_state(&path, source), "FAILED");
    assert_eq!(outbox_rows(&path), 0, "nothing waits");
    let error = run_error(&path, source).expect("the run stores its error");
    let target = super::target_of(&path, id, source).expect("the fire starts the target");
    assert_eq!(
        target.quota_key.as_deref(),
        Some(error.as_str()),
        "the target never starts with no quota key: {target:?}"
    );
}

// A trigger that fires on `FAILED` only, on a source whose body completes.
// The decider plans the `COMPLETED` close, so it freezes no target of the
// trigger. The driver then reaches its history cap and seals `FAILED`. The
// verdict also carries the policy of each target type that the decider
// registers, with no state. So the fire starts the target at once with the
// declared quota key, concurrency limit and run timeout, though the driver
// lacks the type.
//
// A Postgres worker reads the triggers and writes the terminal in the
// transaction of its decision, with its own registry. So it has no such
// window, and this test has no Postgres twin.
#[tokio::test]
async fn a_history_cap_failure_of_a_completed_body_starts_the_target_with_the_declared_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late_capped_completed.db");
    let (mut rt, _clock) = driver(&path);
    let mut far = late_decider();
    let id = Uuid::new_v4();
    let trigger = late_trigger(id, "tf_late_target").with_terminal_states(vec![
        autumn_harvest::completion_trigger::TerminalState::Failed,
    ]);
    rt.put_completion_trigger(&trigger).unwrap();
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    rt.set_history_event_hard_cap(Some(1));
    drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "FAILED");
    assert_eq!(outbox_rows(&path), 0, "nothing waits");
    assert_eq!(
        started(&path, id, source),
        Some(declared_facts()),
        "the target never starts with no quota key, no concurrency limit and no run timeout"
    );
}

// An operator adds a trigger to a type that neither process registers.
// The wait gives a driver of an older build time to register the type. No
// registration comes, so the relay starts the target after the grace with
// no declared values, as a Postgres worker does.
#[tokio::test]
async fn a_late_target_that_no_process_registers_starts_after_the_grace() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late_grace.db");
    let (mut rt, clock) = driver(&path);
    let mut far = late_decider();
    let id = Uuid::new_v4();
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed_changing(&mut rt, &mut far, &path, source, |rt| {
        rt.put_completion_trigger(&late_trigger(id, "tf_nowhere"))
            .unwrap();
    })
    .await;
    assert_eq!(run_state(&path, source), "COMPLETED");
    assert_waits_for_the_type(&mut rt, &clock, &path, (id, source)).await;

    clock.advance(AWAITS_TYPE_GRACE_MS);
    relay_until_empty(&mut rt, &clock, &path).await;
    assert_eq!(
        started(&path, id, source),
        Some(unregistered_facts("tf_nowhere"))
    );
}

// The decision held the trigger, and neither process registers its target
// type. No process has limits for it, so the fire starts it at once with
// no declared values, as the Postgres worker does. Twin of the Postgres
// `run_defaults_start_paths_tests::an_inline_target_of_a_type_the_worker_does_not_register_takes_no_declared_values`.
#[tokio::test]
async fn a_held_trigger_of_a_type_that_no_process_registers_starts_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late_nowhere.db");
    let (mut rt, _clock) = driver(&path);
    let mut far = late_decider();
    let id = Uuid::new_v4();
    rt.put_completion_trigger(&late_trigger(id, "tf_nowhere"))
        .unwrap();
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert_eq!(outbox_rows(&path), 0, "nothing waits");
    let target = started(&path, id, source).expect("the target starts at once");
    assert_eq!(target, unregistered_facts("tf_nowhere"));
}

// The same fire of an inline cycle starts the target at once with no
// declared values. The driver runs the body, so its registry applies, as
// on Postgres. Twin of the Postgres
// `run_defaults_start_paths_tests::an_inline_target_of_a_type_the_worker_does_not_register_takes_no_declared_values`.
#[tokio::test]
async fn an_inline_trigger_of_a_type_the_driver_does_not_register_starts_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late_inline.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.register_workflow(&tf_source_info());
    let id = Uuid::new_v4();
    let mut trigger = late_trigger(id, "tf_late_target");
    trigger.queue_name = None;
    rt.put_completion_trigger(&trigger).unwrap();
    let source = rt
        .start_workflow("tf_source", json!({ "tenant": "a" }))
        .unwrap();
    for _ in 0..8 {
        rt.poll_once().await.unwrap();
        if run_state(&path, source) != "RUNNING" {
            break;
        }
    }
    assert_eq!(run_state(&path, source), "COMPLETED");
    assert_eq!(outbox_rows(&path), 0, "nothing waits");
    let target = started(&path, id, source).expect("the target starts at once");
    assert_eq!(target.timeout_ms, None, "{target:?}");
    assert_eq!(target.quota_key, None, "{target:?}");
}

/// The input schema of the late target type in the schema tests. It needs
/// a `tenant` string.
fn tenant_schema() -> Value {
    json!({
        "type": "object",
        "required": ["tenant"],
        "properties": { "tenant": { "type": "string" } }
    })
}

/// The late target type with the input schema [`tenant_schema`].
fn schema_late_target_info() -> WorkflowInfo {
    let mut info = tf_late_target_info();
    info.input_schema = Some(tenant_schema);
    info
}

/// A recorder that keeps each fire metric of a trigger.
#[derive(Default)]
struct Fires(std::sync::Mutex<Vec<(String, String)>>);

impl Fires {
    fn take(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

impl autumn_harvest::telemetry::MetricsRecorder for Fires {
    fn record_completion_trigger_fired(&self, trigger_id: &str, outcome: &str) {
        self.0
            .lock()
            .unwrap()
            .push((trigger_id.to_owned(), outcome.to_owned()));
    }
}

/// Settle a source run whose trigger `trigger` an operator stores after
/// the publish. The decider registers `decider_type`. Returns the source
/// run, after the fire waits in the outbox for its target type.
async fn settle_late_trigger(
    rt: &mut SqliteRuntime,
    clock: &super::TestClock,
    path: &Path,
    trigger: &CompletionTrigger,
    decider_type: &WorkflowInfo,
) -> ExecutionId {
    let mut far = late_decider();
    far.register_workflow(decider_type);
    let source = start_source(rt, json!({ "tenant": "a" }));
    drive_until_closed_changing(rt, &mut far, path, source, |rt| {
        rt.put_completion_trigger(trigger).unwrap();
    })
    .await;
    assert_eq!(run_state(path, source), "COMPLETED");
    assert_waits_for_the_type(rt, clock, path, (trigger.id, source)).await;
    source
}

// The driver registers the target type after the fire. The input breaks
// the schema of that registration. So the relay skips the start as the
// fire plan does. The pair keeps no fires row, and the fire counts
// `validation_failed`. Twin of the Postgres
// `completion_triggers_integration::test_trigger_evaluations_schema_validation`.
#[tokio::test]
async fn a_late_target_whose_input_breaks_the_registered_schema_starts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late_schema_invalid.db");
    let (mut rt, clock) = driver(&path);
    let fires = std::sync::Arc::new(Fires::default());
    rt.set_metrics(fires.clone());
    let id = Uuid::new_v4();
    let mut trigger = late_trigger(id, "tf_late_target");
    trigger.input_mapping = InputMapping::Static(json!({ "tenant": 7 }));
    let source =
        settle_late_trigger(&mut rt, &clock, &path, &trigger, &schema_late_target_info()).await;
    fires.take();

    rt.register_workflow(&schema_late_target_info());
    relay_until_empty(&mut rt, &clock, &path).await;
    assert_eq!(started(&path, id, source), None, "the relay starts nothing");
    assert!(
        rt.completion_trigger_fire(source, id).unwrap().is_none(),
        "the skip leaves no fires row, as the fire plan does"
    );
    assert_eq!(
        fires.take(),
        vec![(id.to_string(), "validation_failed".to_owned())]
    );
}

// The same late target with an input that meets the registered schema
// starts with the limits of that registration.
#[tokio::test]
async fn a_late_target_whose_input_meets_the_registered_schema_starts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late_schema_valid.db");
    let (mut rt, clock) = driver(&path);
    let id = Uuid::new_v4();
    let trigger = late_trigger(id, "tf_late_target");
    let source =
        settle_late_trigger(&mut rt, &clock, &path, &trigger, &schema_late_target_info()).await;

    rt.register_workflow(&schema_late_target_info());
    relay_until_empty(&mut rt, &clock, &path).await;
    assert_eq!(started(&path, id, source), Some(declared_facts()));
}

// No registration comes within the grace, so the driver has no schema of
// the type. The relay then starts the target with no check of its input,
// even an input that the schema of the decider refuses. A Postgres worker
// starts a type that it does not register the same way. Twin of the
// Postgres
// `run_defaults_start_paths_tests::an_inline_target_of_a_type_the_worker_does_not_register_takes_no_declared_values`.
#[tokio::test]
async fn a_late_target_released_after_the_grace_has_no_schema_to_check() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late_schema_grace.db");
    let (mut rt, clock) = driver(&path);
    let id = Uuid::new_v4();
    let mut trigger = late_trigger(id, "tf_late_target");
    trigger.input_mapping = InputMapping::Static(json!({ "tenant": 7 }));
    let source =
        settle_late_trigger(&mut rt, &clock, &path, &trigger, &schema_late_target_info()).await;

    clock.advance(AWAITS_TYPE_GRACE_MS);
    relay_until_empty(&mut rt, &clock, &path).await;
    assert_eq!(
        started(&path, id, source),
        Some(unregistered_facts("tf_late_target"))
    );
}
