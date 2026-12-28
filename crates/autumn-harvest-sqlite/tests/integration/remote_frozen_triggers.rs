//! A completion trigger of a run that a remote verdict closes keeps the
//! target type of the decider.
//!
//! The driver publishes the triggers of the source type with each decision.
//! The decider plans each fire with its own schema, and freezes the type of
//! each target that it registers. The settle and the outbox relay read the
//! frozen type first. Only a fire with no frozen type reads the registry of
//! the driver. A decider of an older build freezes none.
//!
//! A Postgres worker writes the terminal of the run that it decides. So the
//! target start reads the registry of the deciding worker. The twins are
//! named on each test. Each history replays on the core.
// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::time::Duration;

use autumn_harvest::admission_gate::GateScope;
use autumn_harvest::completion_trigger::{CompletionTrigger, InputMapping, TerminalState};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RemoteVerdict, SqliteRuntime, StartOptions};
use serde_json::{Value, json};
use uuid::Uuid;

use super::dispatch_support::{T0, TestClock, assert_replays};

/// The queue that only the decider serves.
const FAR: &str = "far";

/// The run timeout of the target type of the decider.
const DECIDER_TIMEOUT_MS: i64 = 3_600_000;

/// The run timeout of the older target type of the driver.
const DRIVER_TIMEOUT_MS: i64 = 7_200_000;

/// The source type. Both builds register it. It returns its input.
#[workflow]
async fn tf_source(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The target type of the newer build. It waits for `go`, so a target
/// stays open. One open run for each tenant.
#[workflow(
    execution_timeout = "1h",
    owner = "payments",
    quota(key = "input.tenant", max_active_executions = 1)
)]
async fn tf_target(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// A source type that fails with the `error` of its input, else `boom`.
#[workflow]
async fn tf_failing(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Err(input
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or("boom")
        .to_owned())
}

/// A target type whose quota key is the error of its source. It waits for
/// `go`, so a target stays open.
#[workflow(quota(key = "input.error", max_active_executions = 100))]
async fn tf_error_target(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// `tf_error_target` of an older build: no quota.
fn older_error_target() -> WorkflowInfo {
    let mut info = tf_error_target_info();
    info.quota = None;
    info
}

/// Store a trigger from `tf_failing` to `tf_error_target` on the driver.
/// The input of the target is the outcome envelope of the source, so it
/// holds the error.
fn error_trigger(rt: &mut SqliteRuntime) -> Uuid {
    let mut trigger = CompletionTrigger::new("tf_failing", "tf_error_target")
        .with_terminal_states(vec![TerminalState::Failed]);
    trigger.input_mapping = InputMapping::Outcome { projection: None };
    trigger.queue_name = Some(FAR.to_owned());
    rt.put_completion_trigger(&trigger).unwrap();
    trigger.id
}

/// The stored error of `exec`.
fn run_error(path: &Path, exec: ExecutionId) -> Option<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT error FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// The schema of [`tf_target`] on the decider: an input needs `tenant`.
fn tenant_schema() -> Value {
    json!({
        "type": "object",
        "required": ["tenant"],
        "properties": { "tenant": { "type": "string" } }
    })
}

/// The target type of the decider, with its input schema.
fn decider_target() -> WorkflowInfo {
    let mut info = tf_target_info();
    info.input_schema = Some(tenant_schema);
    info
}

/// The target type of an older build: a longer timeout, no quota, no
/// owner and no schema.
fn older_target() -> WorkflowInfo {
    let mut info = tf_target_info();
    info.execution_timeout = Some(Duration::from_secs(7200));
    info.quota = None;
    info.owner = None;
    info
}

/// The driver of a file. It serves `default` with the decision market,
/// and registers the source type only.
fn driver(path: &Path) -> (SqliteRuntime, TestClock) {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&tf_source_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    let clock = TestClock::install(&mut rt, T0);
    (rt, clock)
}

/// A serving process of the newer build, with no file of its own.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&tf_source_info());
    rt.register_workflow(&decider_target());
    rt.set_worker_id("decider");
    rt
}

/// Store the trigger from `tf_source` to `tf_target` on the driver. The
/// target runs on the `far` queue.
fn trigger(rt: &mut SqliteRuntime) -> Uuid {
    let mut trigger = CompletionTrigger::new("tf_source", "tf_target");
    trigger.input_mapping = InputMapping::Passthrough;
    trigger.queue_name = Some(FAR.to_owned());
    rt.put_completion_trigger(&trigger).unwrap();
    trigger.id
}

/// Start a source run with `input` on the `far` queue.
fn start_source(rt: &mut SqliteRuntime, input: Value) -> ExecutionId {
    rt.start_workflow_with_options("tf_source", input, StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id
}

/// The stored facts of one target run.
#[derive(Debug)]
struct Target {
    exec: ExecutionId,
    state: String,
    timeout_ms: Option<i64>,
    quota_key: Option<String>,
}

/// The target run of the pair `(trigger, source)`, if one started.
fn target_of(path: &Path, trigger: Uuid, source: ExecutionId) -> Option<Target> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let workflow_id = format!("completion-trigger-{trigger}-{source}");
    let mut stmt = raw
        .prepare(
            "SELECT exec_id, state, execution_timeout_ms, quota_key FROM harvest_executions \
             WHERE workflow_id = ?1",
        )
        .unwrap();
    let rows: Vec<Target> = stmt
        .query_map([&workflow_id], |r| {
            Ok(Target {
                exec: r.get::<_, String>(0)?.parse().unwrap(),
                state: r.get(1)?,
                timeout_ms: r.get(2)?,
                quota_key: r.get(3)?,
            })
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(rows.len() <= 1, "one target for each pair: {rows:?}");
    rows.into_iter().next()
}

/// The stored state of `exec`.
fn run_state(path: &Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT state FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// The count of the waiting outbox rows of the file.
fn outbox_rows(path: &Path) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT count(*) FROM harvest_completion_trigger_outbox",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

/// Drive the file and decide each published decision on `far`, with the
/// verdict that `shape` gives, until `exec` leaves `RUNNING`.
async fn drive_until_closed_with(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    path: &Path,
    exec: ExecutionId,
    shape: impl Fn(RemoteVerdict) -> RemoteVerdict + Send + Sync,
) {
    for _ in 0..32 {
        rt.poll_once().await.unwrap();
        for decision in rt.take_remote_decisions() {
            let verdict = shape(far.decide_remote(&decision).await);
            rt.apply_remote_decision(verdict).await.unwrap();
        }
        if run_state(path, exec) != "RUNNING" {
            return;
        }
    }
    panic!(
        "the run did not close: {}: {:?}",
        run_state(path, exec),
        rt.load_history(exec).unwrap()
    );
}

/// As [`drive_until_closed_with`], with the verdict of the decider.
async fn drive_until_closed(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    path: &Path,
    exec: ExecutionId,
) {
    drive_until_closed_with(rt, far, path, exec, |verdict| verdict).await;
}

/// The verdict of a decider of an older build: it freezes no target and no
/// target type.
fn older_decider(verdict: RemoteVerdict) -> RemoteVerdict {
    let mut wire = serde_json::to_value(verdict).unwrap();
    let cycle = wire["cycle"].as_object_mut().unwrap();
    cycle
        .remove("targets")
        .expect("the newer decider freezes the targets");
    cycle
        .remove("target_types")
        .expect("the newer decider freezes the target types");
    serde_json::from_value(wire).unwrap()
}

// A target type that only the decider registers starts with the run
// timeout and the quota key of the decider. Twin of the Postgres
// `an_inline_target_start_takes_the_declared_values`, which reads the
// registry of the worker that writes the terminal. The inline twin has the
// same name in `completion_trigger`.
#[tokio::test]
async fn a_target_of_a_type_only_the_decider_registers_takes_its_timeout_and_quota_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("target.db");
    let (mut rt, _clock) = driver(&path);
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "COMPLETED");
    let target = target_of(&path, id, source).expect("the target started");
    assert_eq!(target.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{target:?}");
    assert_eq!(target.quota_key.as_deref(), Some("a"), "{target:?}");
    assert_eq!(target.state, "RUNNING");
    let history = rt.load_history(source).unwrap();
    assert_replays("tf_source", tf_source_info().handler, history).await;
}

// An input that breaks the schema of the decider starts no target, as an
// inline fire refuses it. The skip writes no fires row. Twin of the
// Postgres `test_trigger_evaluations_schema_validation`. The inline twin
// is `an_input_that_breaks_the_target_schema_starts_nothing`.
#[tokio::test]
async fn an_input_that_breaks_the_schema_of_the_decider_starts_no_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("schema.db");
    let (mut rt, _clock) = driver(&path);
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "name": "no tenant" }));
    drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "COMPLETED");
    assert!(
        target_of(&path, id, source).is_none(),
        "the schema of the decider refuses the input"
    );
    assert!(
        rt.completion_trigger_fire(source, id).unwrap().is_none(),
        "the skip writes no row"
    );
}

// The quota of the decider holds one open target for each tenant. So the
// second fire waits in the outbox. The row keeps the frozen type, and the
// relay starts the target with it once the first target ends. Twin of the
// Postgres `completion_trigger_defers_to_outbox_when_target_quota_exceeded`.
// The inline twin is `a_full_target_quota_defers_the_start_to_the_outbox`.
#[tokio::test]
async fn a_deferred_fire_keeps_the_frozen_target_through_the_outbox() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outbox.db");
    let (mut rt, clock) = driver(&path);
    let mut far = decider();
    let id = trigger(&mut rt);
    let first = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed(&mut rt, &mut far, &path, first).await;
    let open = target_of(&path, id, first).expect("the first target started");
    assert_eq!(open.state, "RUNNING");

    let second = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed(&mut rt, &mut far, &path, second).await;
    assert!(
        target_of(&path, id, second).is_none(),
        "the frozen quota of the decider holds the second target"
    );
    assert_eq!(outbox_rows(&path), 1, "the fire waits in the outbox");

    rt.send_signal(open.exec, "go", json!(null)).unwrap();
    drive_until_closed(&mut rt, &mut far, &path, open.exec).await;
    assert_eq!(run_state(&path, open.exec), "COMPLETED");
    for _ in 0..4 {
        clock.advance(10_000);
        rt.poll_once().await.unwrap();
        if outbox_rows(&path) == 0 {
            break;
        }
    }
    assert_eq!(outbox_rows(&path), 0, "the relay delivers the row");
    let relayed = target_of(&path, id, second).expect("the relay starts the target");
    assert_eq!(relayed.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{relayed:?}");
    assert_eq!(relayed.quota_key.as_deref(), Some("a"), "{relayed:?}");
}

// An owner gate of the driver blocks a target whose type the decider owns.
// The fires row records `admission_blocked`. Twin of the Postgres
// `admission_gate_authoritative_tests::completion_trigger_owner_gate_matches_the_owner_of_the_target`,
// with the owner of the registry of the worker that writes the terminal.
// The inline twins are in `completion_trigger::admission`.
#[tokio::test]
async fn an_owner_gate_blocks_a_target_that_the_decider_owns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owner.db");
    let (mut rt, _clock) = driver(&path);
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    rt.create_admission_gate(
        &GateScope::Owner("payments".to_owned()),
        "freeze",
        None,
        "ops",
        None,
    )
    .unwrap();
    drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert!(target_of(&path, id, source).is_none(), "the gate blocks it");
    let fire = rt
        .completion_trigger_fire(source, id)
        .unwrap()
        .expect("the block resolves the pair");
    assert_eq!(fire.outcome.as_deref(), Some("admission_blocked"));
}

// The driver registers an older target type with a longer timeout. The
// frozen type of the decider wins over it. Twin of the Postgres
// `an_inline_target_start_takes_the_declared_values`.
#[tokio::test]
async fn a_frozen_target_wins_over_an_older_driver_registration() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wins.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&older_target());
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed(&mut rt, &mut far, &path, source).await;

    let target = target_of(&path, id, source).expect("the target started");
    assert_eq!(target.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{target:?}");
}

// A decider of an older build freezes no target. The fire then reads the
// registry of the driver, as an inline fire does. Twin of the Postgres
// `an_inline_target_start_takes_the_declared_values`.
#[tokio::test]
async fn an_older_decider_with_no_frozen_target_falls_back_to_the_driver() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("older.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&older_target());
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "name": "no tenant" }));
    drive_until_closed_with(&mut rt, &mut far, &path, source, older_decider).await;

    let target = target_of(&path, id, source).expect("the driver has no schema");
    assert_eq!(target.timeout_ms, Some(DRIVER_TIMEOUT_MS), "{target:?}");
    assert_eq!(target.quota_key, None, "the driver has no quota");
}

// A remote cycle that fails starts its target with the keys that the
// decider froze from the planned error. Twin of the Postgres
// `an_inline_target_start_takes_the_declared_values`, which reads the
// registry of the worker that writes the terminal.
#[tokio::test]
async fn a_failed_remote_cycle_starts_its_target_with_the_frozen_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("failed.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&tf_failing_info());
    rt.register_workflow(&older_error_target());
    let mut far = decider();
    far.register_workflow(&tf_failing_info());
    far.register_workflow(&tf_error_target_info());
    let id = error_trigger(&mut rt);
    let source = rt
        .start_workflow_with_options("tf_failing", json!({}), StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id;
    drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "FAILED");
    let target = target_of(&path, id, source).expect("the target started");
    assert_eq!(target.quota_key.as_deref(), Some("boom"), "{target:?}");
}

// A remote cycle that fails with `boom` reaches the history cap on the
// driver. The run fails for the cap, so the fire plans another error. The
// frozen keys of `boom` never apply to that input: the target takes the
// key of the error that the run stores. Twin of the Postgres
// `quota_enforcement_tests::a_failed_source_starts_its_target_with_the_key_of_its_stored_error`.
#[tokio::test]
async fn a_history_cap_failure_of_a_failed_remote_cycle_reads_no_frozen_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("capped.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&tf_failing_info());
    rt.register_workflow(&tf_error_target_info());
    let mut far = decider();
    far.register_workflow(&tf_failing_info());
    far.register_workflow(&tf_error_target_info());
    let id = error_trigger(&mut rt);
    let source = rt
        .start_workflow_with_options("tf_failing", json!({}), StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id;
    rt.set_history_event_hard_cap(Some(1));
    drive_until_closed(&mut rt, &mut far, &path, source).await;

    assert_eq!(run_state(&path, source), "FAILED");
    let error = run_error(&path, source).expect("the run stores its error");
    assert!(error.contains("HistoryCapExceeded"), "{error}");
    let target = target_of(&path, id, source).expect("the target started");
    assert_eq!(
        target.quota_key.as_deref(),
        Some(error.as_str()),
        "the key comes from the stored error, not from the frozen `boom`: {target:?}"
    );
}

/// Drive the file as [`drive_until_closed`] does. Before each settle,
/// `change` runs on the driver. So a trigger can change between the
/// publish and the settle of a decision.
async fn drive_until_closed_changing(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    path: &Path,
    exec: ExecutionId,
    change: impl Fn(&mut SqliteRuntime),
) {
    for _ in 0..32 {
        rt.poll_once().await.unwrap();
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            change(rt);
            rt.apply_remote_decision(verdict).await.unwrap();
        }
        if run_state(path, exec) != "RUNNING" {
            return;
        }
    }
    panic!("the run did not close: {}", run_state(path, exec));
}

/// Store the trigger `id` again, with `mapping` and the same target type.
fn re_put_trigger(rt: &mut SqliteRuntime, id: Uuid, mapping: InputMapping) {
    let mut trigger = CompletionTrigger::new("tf_source", "tf_target");
    trigger.id = id;
    trigger.input_mapping = mapping;
    trigger.queue_name = Some(FAR.to_owned());
    rt.put_completion_trigger(&trigger).unwrap();
}

/// Relay the outbox of the file until it is empty.
async fn relay_until_empty(rt: &mut SqliteRuntime, clock: &TestClock, path: &Path) {
    for _ in 0..4 {
        clock.advance(10_000);
        rt.poll_once().await.unwrap();
        if outbox_rows(path) == 0 {
            break;
        }
    }
    assert_eq!(outbox_rows(path), 0, "the relay delivers the row");
}

/// The stored input of the target run `exec`.
fn run_input(path: &Path, exec: ExecutionId) -> Value {
    let raw = rusqlite::Connection::open(path).unwrap();
    let text: String = raw
        .query_row(
            "SELECT input_json FROM harvest_executions WHERE exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

// An operator changes the mapping of a trigger between the publish and the
// settle. The trigger keeps its id and its target type. The fire plans the
// new input, so the frozen keys of the old input never apply. The quota of
// the new key binds the start, and the relay starts it with that key. The
// Postgres fire reads the stored trigger and resolves the keys of its
// planned input in one evaluation, see the Postgres
// `quota_enforcement_tests::a_failed_source_starts_its_target_with_the_key_of_its_stored_error`.
#[tokio::test]
async fn a_mapping_change_before_the_settle_resolves_the_keys_of_the_new_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remapped.db");
    let (mut rt, clock) = driver(&path);
    rt.register_workflow(&decider_target());
    let mut far = decider();
    let id = trigger(&mut rt);
    let open_b = rt
        .start_workflow_with_options(
            "tf_target",
            json!({ "tenant": "b" }),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id;
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed_changing(&mut rt, &mut far, &path, source, |rt| {
        re_put_trigger(rt, id, InputMapping::Static(json!({ "tenant": "b" })));
    })
    .await;

    assert_eq!(run_state(&path, source), "COMPLETED");
    assert!(
        target_of(&path, id, source).is_none(),
        "the quota of tenant b holds the target, not the free quota of the frozen tenant a"
    );
    assert_eq!(outbox_rows(&path), 1, "the fire waits in the outbox");

    rt.send_signal(open_b, "go", json!(null)).unwrap();
    drive_until_closed(&mut rt, &mut far, &path, open_b).await;
    relay_until_empty(&mut rt, &clock, &path).await;
    let relayed = target_of(&path, id, source).expect("the relay starts the target");
    assert_eq!(relayed.quota_key.as_deref(), Some("b"), "{relayed:?}");
    assert_eq!(run_input(&path, relayed.exec), json!({ "tenant": "b" }));
}

// A trigger stored again with the same mapping plans the same input. So
// the frozen type of the decider still wins over an older registration of
// the driver. Twin of the Postgres
// `an_inline_target_start_takes_the_declared_values`.
#[tokio::test]
async fn an_unchanged_mapping_keeps_the_frozen_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unchanged.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&older_target());
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed_changing(&mut rt, &mut far, &path, source, |rt| {
        re_put_trigger(rt, id, InputMapping::Passthrough);
    })
    .await;

    let target = target_of(&path, id, source).expect("the target started");
    assert_eq!(target.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{target:?}");
    assert_eq!(target.quota_key.as_deref(), Some("a"), "{target:?}");
}

// An outbox row holds an input that differs from the input of its frozen
// type. A fire of a changed mapping defers such a pair, and the test
// writes one directly. The relay then resolves the keys of the input that
// it relays, with the key expression of the driver. Twin of the Postgres
// `completion_trigger_defers_to_outbox_when_target_quota_exceeded`, whose
// relay resolves the keys of the stored input.
#[tokio::test]
async fn a_relayed_input_that_differs_from_the_frozen_input_resolves_fresh_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("relayed.db");
    let (mut rt, clock) = driver(&path);
    rt.register_workflow(&decider_target());
    let mut far = decider();
    let id = trigger(&mut rt);
    let first = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed(&mut rt, &mut far, &path, first).await;
    let open = target_of(&path, id, first).expect("the first target started");
    let second = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed(&mut rt, &mut far, &path, second).await;
    assert_eq!(outbox_rows(&path), 1, "the fire waits in the outbox");

    let raw = rusqlite::Connection::open(&path).unwrap();
    let stored: String = raw
        .query_row(
            "SELECT target_input FROM harvest_completion_trigger_outbox",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&stored).unwrap(),
        json!({ "tenant": "a" })
    );
    raw.execute(
        "UPDATE harvest_completion_trigger_outbox SET target_input = ?1",
        [json!({ "tenant": "b" }).to_string()],
    )
    .unwrap();

    rt.send_signal(open.exec, "go", json!(null)).unwrap();
    drive_until_closed(&mut rt, &mut far, &path, open.exec).await;
    relay_until_empty(&mut rt, &clock, &path).await;
    let relayed = target_of(&path, id, second).expect("the relay starts the target");
    assert_eq!(
        relayed.quota_key.as_deref(),
        Some("b"),
        "the key comes from the relayed input, not from the frozen tenant a: {relayed:?}"
    );
}

/// `tf_target` of an older build that keeps the quota of the decider: a
/// longer timeout, no owner and no schema.
fn keyed_older_target() -> WorkflowInfo {
    let mut info = tf_target_info();
    info.execution_timeout = Some(Duration::from_secs(7200));
    info.owner = None;
    info
}

// A changed mapping plans another input. Only the frozen keys depend on
// the input, so the other frozen values still apply. The fire takes the
// frozen run timeout, and resolves the key of the new input with the key
// expression of the driver. Twin of the Postgres
// `an_inline_target_start_takes_the_declared_values`, whose fire reads the
// declared values and the key of its planned input.
#[tokio::test]
async fn a_mapping_change_keeps_the_frozen_values_that_do_not_depend_on_the_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rekeyed.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&keyed_older_target());
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed_changing(&mut rt, &mut far, &path, source, |rt| {
        re_put_trigger(rt, id, InputMapping::Static(json!({ "tenant": "b" })));
    })
    .await;

    let target = target_of(&path, id, source).expect("the target started");
    assert_eq!(target.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{target:?}");
    assert_eq!(target.quota_key.as_deref(), Some("b"), "{target:?}");
}

// The driver does not register the target type, so it has no key
// expression for the new input of a changed mapping. The fire never starts
// the target unkeyed. It waits in the outbox, and the relay starts it once
// the driver registers the type. Twin of the Postgres
// `completion_trigger_defers_to_outbox_when_target_quota_exceeded`, whose
// relay resolves the keys of the stored input.
#[tokio::test]
async fn a_mapping_change_on_a_driver_without_the_type_waits_in_the_outbox() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unkeyed.db");
    let (mut rt, clock) = driver(&path);
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed_changing(&mut rt, &mut far, &path, source, |rt| {
        re_put_trigger(rt, id, InputMapping::Static(json!({ "tenant": "b" })));
    })
    .await;

    assert_eq!(run_state(&path, source), "COMPLETED");
    assert!(
        target_of(&path, id, source).is_none(),
        "no key expression resolves tenant b, so the target does not start unkeyed"
    );
    assert_eq!(outbox_rows(&path), 1, "the fire waits in the outbox");
    clock.advance(10_000);
    rt.poll_once().await.unwrap();
    assert_eq!(
        outbox_rows(&path),
        1,
        "the relay still has no key expression"
    );

    rt.register_workflow(&keyed_older_target());
    relay_until_empty(&mut rt, &clock, &path).await;
    let relayed = target_of(&path, id, source).expect("the relay starts the target");
    assert_eq!(relayed.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{relayed:?}");
    assert_eq!(relayed.quota_key.as_deref(), Some("b"), "{relayed:?}");
}

// The owner of the frozen type does not depend on the input. So an owner
// gate still blocks the target of a changed mapping on a driver that does
// not register the type. Twin of the Postgres
// `admission_gate_authoritative_tests::completion_trigger_owner_gate_matches_the_owner_of_the_target`.
#[tokio::test]
async fn an_owner_gate_blocks_the_target_of_a_changed_mapping() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owner_remapped.db");
    let (mut rt, _clock) = driver(&path);
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    rt.create_admission_gate(
        &GateScope::Owner("payments".to_owned()),
        "freeze",
        None,
        "ops",
        None,
    )
    .unwrap();
    drive_until_closed_changing(&mut rt, &mut far, &path, source, |rt| {
        re_put_trigger(rt, id, InputMapping::Static(json!({ "tenant": "b" })));
    })
    .await;

    assert!(target_of(&path, id, source).is_none(), "the gate blocks it");
    assert_eq!(outbox_rows(&path), 0, "a blocked fire waits nowhere");
    let fire = rt
        .completion_trigger_fire(source, id)
        .unwrap()
        .expect("the block resolves the pair");
    assert_eq!(fire.outcome.as_deref(), Some("admission_blocked"));
}

/// The verdict of a decider of the build before the input digest: each
/// frozen target run holds no digest.
fn digestless_decider(verdict: RemoteVerdict) -> RemoteVerdict {
    let mut wire = serde_json::to_value(verdict).unwrap();
    let targets = wire["cycle"]["targets"].as_array_mut().unwrap();
    for target in targets {
        if let Some(run) = target["run"].as_object_mut() {
            run.remove("input_digest");
        }
    }
    serde_json::from_value(wire).unwrap()
}

// A decider of the build before the input digest freezes no digest. An
// operator changes the mapping before the settle. No input matches a run
// with no digest, so the frozen key of tenant `a` never admits the new
// input. The fire resolves the key of tenant `b` with the key expression
// of the driver, and keeps the other frozen values. Twin of the Postgres
// `quota_enforcement_tests::a_failed_source_starts_its_target_with_the_key_of_its_stored_error`,
// which resolves the keys of the planned input.
#[tokio::test]
async fn a_frozen_target_with_no_input_digest_never_keys_a_changed_mapping() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("digestless.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&keyed_older_target());
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    for _ in 0..32 {
        rt.poll_once().await.unwrap();
        for decision in rt.take_remote_decisions() {
            let verdict = digestless_decider(far.decide_remote(&decision).await);
            re_put_trigger(&mut rt, id, InputMapping::Static(json!({ "tenant": "b" })));
            rt.apply_remote_decision(verdict).await.unwrap();
        }
        if run_state(&path, source) != "RUNNING" {
            break;
        }
    }

    assert_eq!(run_state(&path, source), "COMPLETED");
    let target = target_of(&path, id, source).expect("the target started");
    assert_eq!(target.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{target:?}");
    assert_eq!(target.quota_key.as_deref(), Some("b"), "{target:?}");
    assert_eq!(run_input(&path, target.exec), json!({ "tenant": "b" }));
}

// A decider of the build before the input digest freezes no digest, and
// the mapping does not change. The driver still resolves the key with its
// own key expression, which gives the same key here.
#[tokio::test]
async fn a_frozen_target_with_no_input_digest_resolves_its_key_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("digestless-same.db");
    let (mut rt, _clock) = driver(&path);
    rt.register_workflow(&keyed_older_target());
    let mut far = decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed_with(&mut rt, &mut far, &path, source, digestless_decider).await;

    let target = target_of(&path, id, source).expect("the target started");
    assert_eq!(target.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{target:?}");
    assert_eq!(target.quota_key.as_deref(), Some("a"), "{target:?}");
}

mod closes;
mod failed;
mod late;
mod sealed;
