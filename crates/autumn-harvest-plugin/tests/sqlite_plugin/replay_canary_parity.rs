//! `POST /admin/workflows/replay-canary` on the SQLite plugin.
//!
//! Each test mirrors a Postgres test of `replay_canary_integration.rs` or
//! `crates/autumn-harvest/tests/integration/replay_canary_tests.rs`. The
//! runs come from real workflows. A divergent run is a copy of a real run
//! with another activity name, written straight to the file. The backend
//! cannot make such a run. Only an `UPDATE` of a stored event is refused, so
//! the copy inserts new rows.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

use super::wire_contract;

/// Returns its input.
#[activity]
async fn canary_step(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Returns its input. The branch of [`canary_input_branch`] that the stored
/// envelope takes.
#[activity]
async fn canary_other_step(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Waits for `go`, then returns its input.
#[workflow]
async fn canary_hello(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Runs `canary_step`, then waits for `go`.
#[workflow]
async fn canary_activity(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx
        .execute_activity(&canary_step_info(), input)
        .await
        .map_err(|e| e.to_string())?;
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

/// Runs `canary_step` only for the plain [`lookalike`] input, then waits
/// for `go`. A replay of the stored history without the codecs sees the
/// identity envelope as the input, and diverges.
#[workflow]
async fn canary_input_branch(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let step = if input == lookalike() {
        canary_step_info()
    } else {
        canary_other_step_info()
    };
    let _: Value = ctx
        .execute_activity(&step, input)
        .await
        .map_err(|e| e.to_string())?;
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

/// Runs `canary_step` when `ctx.should_continue_as_new()` fires, else
/// `canary_other_step`, then waits for `go`.
#[workflow]
async fn canary_policy_branch(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let step = if ctx.should_continue_as_new() {
        canary_step_info()
    } else {
        canary_other_step_info()
    };
    let _: Value = ctx
        .execute_activity(&step, input)
        .await
        .map_err(|e| e.to_string())?;
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

/// Set once [`canary_hold`] runs.
static HOLD_ENTERED: AtomicBool = AtomicBool::new(false);

/// Lets [`canary_hold`] return.
static HOLD_RELEASED: AtomicBool = AtomicBool::new(false);

/// Returns once [`HOLD_RELEASED`] is set, or after 15 s.
#[activity]
async fn canary_hold(_ctx: &ActivityContext) -> Result<Value, String> {
    HOLD_ENTERED.store(true, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(15);
    while !HOLD_RELEASED.load(Ordering::SeqCst) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(json!(1))
}

/// A classic DAG of one held activity. This app has no workflow handler of
/// its name.
#[dag]
fn canary_dag(dag: &mut DagBuilder) {
    let _hold = dag.activity(canary_hold);
}

/// A payload of the app that has the shape of a codec envelope. The
/// identity codec stores it in an identity envelope.
fn lookalike() -> Value {
    json!({
        "_harvest_codec_envelope": 1,
        "codec_id": "plain-vendor",
        "data": "cGxhaW4=",
    })
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![
            canary_hello,
            canary_activity,
            canary_input_branch,
            canary_policy_branch
        ])
        .activities(activities![canary_step, canary_other_step, canary_hold])
        .dags(dags![canary_dag])
        .api("/harvest")
}

fn app(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

/// One answer: the status and the JSON body.
#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

fn answer(response: &TestResponse) -> Answer {
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn get(client: &TestClient, path: &str) -> Answer {
    answer(&client.get(&format!("/harvest{path}")).send().await)
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Answer {
    answer(
        &client
            .post(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await,
    )
}

async fn canary(client: &TestClient, body: &Value) -> Answer {
    let reply = post(client, "/admin/workflows/replay-canary", body).await;
    if reply.status == 200 {
        wire_contract::replay_canary_report_shape(&reply.body);
    }
    reply
}

/// The newest `workflow.replay_canary` audit row.
async fn canary_audit_row(client: &TestClient) -> Value {
    let rows = get(client, "/admin/audit?operation=workflow.replay_canary").await;
    assert_eq!(rows.status, 200, "{rows:?}");
    rows.body
        .as_array()
        .and_then(|rows| rows.first())
        .cloned()
        .expect("one canary audit row")
}

/// Start `workflow` with `input` and return the execution id.
async fn start(client: &TestClient, workflow: &str, input: &Value) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "input": input }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// Poll the history of `exec` until it holds `needle`, or fail after 10 s.
async fn wait_history(client: &TestClient, exec: &str, needle: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let history = get(client, &format!("/workflows/{exec}/history")).await;
        if history.body.to_string().contains(needle) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out on {exec}: {history:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Poll `exec` until its state is `state`, or fail after 10 s.
async fn wait_state(client: &TestClient, exec: &str, state: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let described = get(client, &format!("/workflows/{exec}")).await;
        if described.body["execution"]["state"] == state {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out on {exec}: {described:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Start `canary_hello` and wait until it parks on its signal.
async fn parked_hello(client: &TestClient) -> String {
    let exec = start(client, "canary_hello", &json!("hi")).await;
    wait_history(client, &exec, "WorkflowStarted").await;
    exec
}

/// Start `workflow`, and wait until its activity completes and it parks.
async fn parked_after_step(client: &TestClient, workflow: &str, input: &Value) -> String {
    let exec = start(client, workflow, input).await;
    wait_history(client, &exec, "ActivityCompleted").await;
    exec
}

/// Send `go` to `exec`, wait until it completes, and replay its history on
/// the core with `info`.
async fn release(client: &TestClient, exec: &str, info: WorkflowInfo) {
    let go = post(client, &format!("/workflows/{exec}/signal/go"), &json!(1)).await;
    assert_eq!(go.status, 202, "{go:?}");
    wait_state(client, exec, "COMPLETED").await;
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let events = handle
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let report = WorkflowReplayer::new()
        .register(vec![info])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

fn raw(dir: &Path) -> rusqlite::Connection {
    let raw = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    raw
}

/// Copy the run `exec` to a new run, and return its id. `rewrite` maps the
/// JSON text of each event.
fn copy_run(raw: &rusqlite::Connection, exec: &str, rewrite: (&str, &str)) -> String {
    let copy = uuid::Uuid::new_v4().to_string();
    raw.execute_batch(
        "DROP TABLE IF EXISTS temp.run_copy; \
         CREATE TEMP TABLE run_copy AS SELECT * FROM harvest_executions WHERE 0",
    )
    .unwrap();
    raw.execute(
        "INSERT INTO temp.run_copy SELECT * FROM harvest_executions WHERE exec_id = ?1",
        [exec],
    )
    .unwrap();
    raw.execute(
        "UPDATE temp.run_copy SET exec_id = ?1, workflow_id = ?1",
        [copy.as_str()],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO harvest_executions SELECT * FROM temp.run_copy",
        [],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
         SELECT ?1, seq, replace(event_json, ?3, ?4), recorded_at \
           FROM harvest_events WHERE exec_id = ?2",
        rusqlite::params![copy, exec, rewrite.0, rewrite.1],
    )
    .unwrap();
    copy
}

// ── replay_canary_tests.rs ──────────────────────────────────────────────────

/// Mirrors `test_replay_canary_simple_pass`.
#[tokio::test(flavor = "multi_thread")]
async fn test_replay_canary_simple_pass() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = parked_hello(&client).await;

    let report = canary(&client, &json!({ "sample_size": 10 })).await;

    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["verdict"], "pass", "{report:?}");
    assert_eq!(report.body["sampled"], 1);
    assert_eq!(report.body["replay_succeeded"], 1);
    assert_eq!(report.body["replay_failed"], 0);
    assert_eq!(report.body["details"], json!([]));
    release(&client, &exec, canary_hello_info()).await;
}

/// Mirrors `test_replay_canary_suspended_workflow`: a run parked after an
/// activity passes.
#[tokio::test(flavor = "multi_thread")]
async fn test_replay_canary_suspended_workflow() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = parked_after_step(&client, "canary_activity", &json!("hi")).await;

    let report = canary(&client, &json!({ "sample_size": 10 })).await;

    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["verdict"], "pass", "{report:?}");
    assert_eq!(report.body["sampled"], 1);
    assert_eq!(report.body["replay_succeeded"], 1);
    assert_eq!(report.body["replay_failed"], 0);
    release(&client, &exec, canary_activity_info()).await;
}

/// Mirrors `test_replay_canary_divergent_workflow`.
#[tokio::test(flavor = "multi_thread")]
async fn test_replay_canary_divergent_workflow() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let parked = parked_after_step(&client, "canary_activity", &json!("hi")).await;
    let copy = copy_run(
        &raw(dir.path()),
        &parked,
        ("\"canary_step\"", "\"different_activity\""),
    );

    let report = canary(&client, &json!({ "sample_size": 10 })).await;

    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["verdict"], "fail", "{report:?}");
    assert_eq!(report.body["sampled"], 2);
    assert_eq!(report.body["replay_succeeded"], 1);
    assert_eq!(report.body["replay_failed"], 1);
    assert_eq!(
        report.body["summary_by_type"]["canary_activity"]["sampled"],
        2
    );
    let details = report.body["details"].as_array().unwrap();
    assert_eq!(details.len(), 1);
    assert_eq!(details[0]["execution_id"], copy.as_str());
    assert_eq!(details[0]["kind"], "ActivityScheduleMismatch");
    let error = details[0]["error"].as_str().unwrap();
    assert!(
        error.contains("expected") && error.contains("got"),
        "{error}"
    );
    release(&client, &parked, canary_activity_info()).await;
}

// ── replay_canary_integration.rs ────────────────────────────────────────────

/// Mirrors `test_replay_canary_api_endpoint`.
#[tokio::test(flavor = "multi_thread")]
async fn test_replay_canary_api_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let report = canary(&client, &json!({ "sample_size": 10 })).await;

    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["verdict"], "pass");
    assert_eq!(report.body["sampled"], 0);
    assert_eq!(report.body["replay_succeeded"], 0);
    assert_eq!(report.body["replay_failed"], 0);
    assert_eq!(report.body["truncated"], false);
    wire_contract::replay_canary_audit_row(&canary_audit_row(&client).await, &report.body);
}

/// Mirrors `test_replay_canary_api_endpoint_fails_on_divergence`.
#[tokio::test(flavor = "multi_thread")]
async fn test_replay_canary_api_endpoint_fails_on_divergence() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let parked = parked_after_step(&client, "canary_activity", &json!("hi")).await;
    let raw = raw(dir.path());
    copy_run(&raw, &parked, ("\"canary_step\"", "\"different_activity\""));
    release(&client, &parked, canary_activity_info()).await;

    let report = canary(&client, &json!({ "sample_size": 10 })).await;

    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["verdict"], "fail", "{report:?}");
    assert_eq!(report.body["sampled"], 1);
    assert_eq!(report.body["replay_succeeded"], 0);
    assert_eq!(report.body["replay_failed"], 1);
    assert_eq!(report.body["details"].as_array().unwrap().len(), 1);
    let error = report.body["details"][0]["error"].as_str().unwrap();
    assert!(
        error.contains("expected") && error.contains("got"),
        "{error}"
    );
    wire_contract::replay_canary_audit_row(&canary_audit_row(&client).await, &report.body);
}

/// Mirrors `a_run_under_the_registry_codec_passes`. The canary decodes the
/// history with the codecs of the runtime. The stored history holds an
/// identity envelope, so an undecoded replay takes the other branch.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_under_the_runtime_codecs_passes() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = parked_after_step(&client, "canary_input_branch", &lookalike()).await;

    let report = canary(&client, &json!({})).await;

    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["verdict"], "pass", "{report:?}");
    assert_eq!(report.body["sampled"], 1);
    release(&client, &exec, canary_input_branch_info()).await;
}

/// Mirrors `a_run_that_reads_the_history_policy_passes`. The replay uses
/// the history policy of the runtime, as the drive does.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_reads_the_history_policy_passes() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = parked_after_step(&client, "canary_policy_branch", &json!("hi")).await;

    let report = canary(&client, &json!({})).await;

    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["verdict"], "pass", "{report:?}");
    assert_eq!(report.body["sampled"], 1);
    release(&client, &exec, canary_policy_branch_info()).await;
}

/// Mirrors `a_running_classic_dag_run_does_not_fail_the_verdict`.
///
/// This backend runs each DAG as a unified DAG, with a shadow workflow. So
/// the canary replays the run on that handler, and the run passes. On
/// Postgres a classic DAG run has no handler, so the canary skips it.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_classic_dag_run_does_not_fail_the_verdict() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let triggered = post(&client, "/dags/canary_dag/trigger", &json!({})).await;
    assert_eq!(triggered.status, 201, "{triggered:?}");
    let exec = triggered.body["execution_id"].as_str().unwrap().to_owned();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !HOLD_ENTERED.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "the DAG activity never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let report = canary(&client, &json!({})).await;

    HOLD_RELEASED.store(true, Ordering::SeqCst);
    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["verdict"], "pass", "{report:?}");
    assert_eq!(report.body["sampled"], 1, "{report:?}");
    assert_eq!(report.body["replay_failed"], 0, "{report:?}");
    assert_eq!(
        report.body["summary_by_type"]["canary_dag"]["replay_succeeded"], 1,
        "{report:?}"
    );
    wait_state(&client, &exec, "COMPLETED").await;
}

/// Mirrors `the_sample_size_and_the_workflow_name_narrow_the_sample`.
#[tokio::test(flavor = "multi_thread")]
async fn the_sample_size_and_the_workflow_name_narrow_the_sample() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let mut runs = Vec::new();
    for _ in 0..3 {
        runs.push(parked_hello(&client).await);
    }

    let report = canary(&client, &json!({ "sample_size": 2 })).await;
    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["sampled"], 2, "{report:?}");
    assert_eq!(report.body["truncated"], true, "{report:?}");

    let other = canary(&client, &json!({ "workflow_name": "other_wf" })).await;
    assert_eq!(other.body["sampled"], 0, "{other:?}");
    let named = canary(&client, &json!({ "workflow_name": "canary_hello" })).await;
    assert_eq!(named.body["sampled"], 3, "{named:?}");
    assert_eq!(named.body["truncated"], false, "{named:?}");
    for exec in &runs {
        release(&client, exec, canary_hello_info()).await;
    }
}

/// Mirrors `the_sample_size_clamps_to_the_cap`.
#[tokio::test(flavor = "multi_thread")]
async fn the_sample_size_clamps_to_the_cap() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let parked = parked_hello(&client).await;
    let mut raw = raw(dir.path());
    let tx = raw.transaction().unwrap();
    for _ in 0..1000 {
        copy_run(&tx, &parked, ("", ""));
    }
    tx.commit().unwrap();

    let report = canary(&client, &json!({ "sample_size": 5000 })).await;

    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["sampled"], 1000);
    assert_eq!(report.body["truncated"], true);
    assert_eq!(report.body["verdict"], "pass");
}

/// Mirrors `the_queue_name_filter_samples_one_queue`. Each run keeps the
/// queue of its start, so `queue_name` samples the runs of that queue only.
#[tokio::test(flavor = "multi_thread")]
async fn the_queue_name_filter_samples_one_queue() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = parked_hello(&client).await;
    let started = post(
        &client,
        "/workflows/canary_hello/start",
        &json!({ "input": "hi", "queue": "billing" }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    let billing = started.body["execution_id"].as_str().unwrap().to_owned();
    wait_history(&client, &billing, "WorkflowStarted").await;

    let default = canary(&client, &json!({ "queue_name": "default" })).await;
    assert_eq!(default.status, 200, "{default:?}");
    assert_eq!(default.body["sampled"], 1, "{default:?}");
    let other = canary(&client, &json!({ "queue_name": "billing" })).await;
    assert_eq!(other.status, 200, "{other:?}");
    assert_eq!(other.body["sampled"], 1, "{other:?}");
    let none = canary(&client, &json!({ "queue_name": "email" })).await;
    assert_eq!(none.status, 200, "{none:?}");
    assert_eq!(none.body["sampled"], 0, "{none:?}");
    let all = canary(&client, &json!({})).await;
    assert_eq!(all.body["sampled"], 2, "{all:?}");
    release(&client, &exec, canary_hello_info()).await;
}

/// Mirrors `the_canary_requires_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn the_canary_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");
    let refused = post(&client, "/admin/workflows/replay-canary", &json!({})).await;
    assert_eq!(refused.status, 401, "{refused:?}");
}
