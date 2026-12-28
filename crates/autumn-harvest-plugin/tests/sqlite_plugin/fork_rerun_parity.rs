//! The fork and rerun routes on the SQLite plugin.
//!
//! Each test mirrors a test of the Postgres `workflow_fork_integration.rs` or
//! `workflow_rerun_integration.rs`. Each route keeps the Postgres path,
//! status codes, body and audit row. Each new history replays on the core
//! `WorkflowReplayer`.

use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::rerun_plan;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

use super::wire_contract::Reply;

/// The actor of each request. The audit rows name it.
const ACTOR: &str = "bob@ops";

const OP_WORKFLOW_FORK: &str = "workflow.fork";
const OP_WORKFLOW_RERUN: &str = "workflow.rerun";

/// Completes with its input, or fails when the input sets `"fail": true`.
#[workflow]
async fn rr_route_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["fail"] == json!(true) {
        return Err("boom".to_string());
    }
    Ok(input)
}

/// Waits for `go`.
#[workflow]
async fn rr_waits(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let go = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!({ "go": go, "input": input }))
}

/// Takes a string input. The test gives it a string schema.
#[workflow]
async fn rr_schema_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Debounces on `tenant`. The test sets the policy.
#[workflow]
async fn rr_debounced_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Completes with its input. The oversized override test reruns it.
#[workflow]
async fn rr_small_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[activity]
async fn rr_dag_step(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!(1))
}

#[dag]
fn rr_dag(dag: &mut DagBuilder) {
    let _step = dag.activity(rr_dag_step);
}

fn string_schema() -> Value {
    json!({ "type": "string" })
}

fn plugin() -> HarvestPlugin {
    let mut schema = rr_schema_wf_info();
    schema.input_schema = Some(string_schema);
    let mut debounced = rr_debounced_wf_info();
    debounced.debounce = Some(autumn_harvest::debounce::DebouncePolicy {
        key_expr: "tenant",
        window: Duration::from_secs(30),
        max_wait: None,
    });
    HarvestPlugin::new()
        .workflows(vec![
            rr_route_wf_info(),
            rr_waits_info(),
            schema,
            debounced,
            rr_small_wf_info(),
        ])
        .dags(dags![rr_dag])
        .activities(activities![rr_dag_step])
        .api("/harvest")
}

fn app_in(dir: &std::path::Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

fn app(dir: &std::path::Path) -> TestClient {
    app_in(dir, "dev")
}

fn reply(response: &TestResponse) -> Reply {
    let header = |name: &str| response.header(name).map(str::to_owned);
    Reply {
        status: response.status.as_u16(),
        retry_after: header("retry-after"),
        execution_id: header(super::wire_contract::EXECUTION_ID_HEADER),
        body: if response.body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&response.body).unwrap_or(Value::Null)
        },
    }
}

async fn get(client: &TestClient, path: &str) -> Reply {
    reply(
        &client
            .get(&format!("/harvest{path}"))
            .header("x-harvest-actor", ACTOR)
            .send()
            .await,
    )
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Reply {
    reply(
        &client
            .post(&format!("/harvest{path}"))
            .header("x-harvest-actor", ACTOR)
            .json(body)
            .send()
            .await,
    )
}

/// Start `workflow` under `workflow_id` with `input`, and return the
/// execution id.
async fn start(client: &TestClient, workflow: &str, workflow_id: &str, input: Value) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "workflow_id": workflow_id, "input": input }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// Poll the describe body of `exec` until `done` accepts it, or fail after
/// 10 s.
async fn wait_describe(client: &TestClient, exec: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let answer = get(client, &format!("/workflows/{exec}")).await;
        if done(&answer.body["execution"]) {
            return answer.body["execution"].clone();
        }
        assert!(Instant::now() < deadline, "timed out on {exec}: {answer:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_state(client: &TestClient, exec: &str, state: &str) -> Value {
    wait_describe(client, exec, |execution| execution["state"] == state).await
}

/// Start `workflow` under `workflow_id` and wait for `state`.
async fn finished(
    client: &TestClient,
    workflow: &str,
    workflow_id: &str,
    input: Value,
    state: &str,
) -> String {
    let exec = start(client, workflow, workflow_id, input).await;
    wait_state(client, &exec, state).await;
    exec
}

/// The audit rows of `operation` on `target`, oldest first.
async fn audit_rows(client: &TestClient, operation: &str, target: &str) -> Vec<Value> {
    let rows = get(client, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    let mut rows: Vec<Value> = rows
        .body
        .as_array()
        .cloned()
        .expect("audit rows")
        .into_iter()
        .filter(|row| row["target_id"] == target)
        .collect();
    rows.reverse();
    rows
}

/// The runs of `workflow` under the key `workflow_id`.
async fn runs_of(client: &TestClient, workflow: &str, workflow_id: &str) -> usize {
    let listed = get(
        client,
        &format!("/workflows?workflow_name={workflow}&workflow_id={workflow_id}"),
    )
    .await;
    assert_eq!(listed.status, 200, "{listed:?}");
    listed.body.as_array().expect("a bare array").len()
}

/// Sets one column of the run `exec` in the Harvest file. Only
/// `harvest_events` is append-only.
fn set(dir: &std::path::Path, exec: &str, column: &str, value: &str) {
    let raw = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    raw.execute(
        &format!("UPDATE harvest_executions SET {column} = ?1 WHERE exec_id = ?2"),
        [value, exec],
    )
    .unwrap();
}

/// The history of `exec` replays on the core.
async fn assert_replays(client: &TestClient, exec: &str, info: WorkflowInfo) {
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

fn rerun_path(exec: &str) -> String {
    format!("/workflows/{exec}/rerun")
}

fn fork_path(exec: &str) -> String {
    format!("/workflows/{exec}/fork")
}

// ── POST /workflows/{id}/fork ────────────────────────────────────────────────

/// Mirrors `fork_route_creates_a_recorded_fork_and_leaves_the_source`.
#[tokio::test(flavor = "multi_thread")]
async fn fork_route_creates_a_recorded_fork_and_leaves_the_source() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(
        &client,
        "rr_route_wf",
        "f-1",
        json!({ "n": 1 }),
        "COMPLETED",
    )
    .await;
    let before = get(&client, &format!("/workflows/{source}")).await;

    let forked = post(
        &client,
        &fork_path(&source),
        &json!({ "reason": "what-if" }),
    )
    .await;
    assert_eq!(forked.status, 201, "{forked:?}");
    super::wire_contract::fork_shape(&forked.body);
    for field in [
        "new_exec_id",
        "workflow_id",
        "forked_from_exec_id",
        "fork_event_id",
        "events_carried_over",
        "effects",
    ] {
        assert!(
            forked.body.get(field).is_some(),
            "missing {field}: {forked:?}"
        );
    }
    assert_eq!(
        forked.body["effects"], "recorded",
        "recorded is the default"
    );
    assert_eq!(forked.body["forked_from_exec_id"], json!(source));
    assert_eq!(forked.body["fork_event_id"], 0);
    let new_exec = forked.body["new_exec_id"].as_str().unwrap().to_owned();

    let fork = wait_state(&client, &new_exec, "COMPLETED").await;
    assert_eq!(fork["start_source"], "fork");
    assert_eq!(fork["start_source_ref"], json!(source));
    assert_ne!(fork["workflow_id"], before.body["execution"]["workflow_id"]);

    let after = get(&client, &format!("/workflows/{source}")).await;
    assert_eq!(after.body["execution"]["state"], "COMPLETED");
    assert_eq!(
        after.body["execution"]["output"],
        before.body["execution"]["output"]
    );
    assert_eq!(
        after.body["execution"]["completed_at"],
        before.body["execution"]["completed_at"]
    );
    let rows = audit_rows(&client, OP_WORKFLOW_FORK, &source).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(rows[0]["actor"], ACTOR);
    assert_replays(&client, &new_exec, rr_route_wf_info()).await;
}

/// Mirrors `fork_route_is_admin_only`. Outside `dev`, no admin boundary is
/// open.
#[tokio::test(flavor = "multi_thread")]
async fn fork_route_is_admin_only() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "test");
    let unknown = autumn_harvest::ExecutionId::new().to_string();
    let refused = post(&client, &fork_path(&unknown), &json!({})).await;
    assert_eq!(refused.status, 401, "{refused:?}");
}

/// Mirrors `fork_route_maps_refusals`.
#[tokio::test(flavor = "multi_thread")]
async fn fork_route_maps_refusals() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(
        &client,
        "rr_route_wf",
        "f-2",
        json!({ "n": 1 }),
        "COMPLETED",
    )
    .await;

    // The terminal event is event 1, so fork point 1 carries it.
    let at_terminal = json!({ "fork_point": { "type": "event_id", "event_id": 1 } });
    let refused = post(&client, &fork_path(&source), &at_terminal).await;
    assert_eq!(refused.status, 400, "{refused:?}");

    let bad_override = json!({
        "activity_overrides": [{ "activity_name": "charge", "occurrence": 0, "output": 1 }]
    });
    let refused = post(&client, &fork_path(&source), &bad_override).await;
    assert_eq!(refused.status, 400, "{refused:?}");

    let unknown = autumn_harvest::ExecutionId::new().to_string();
    let missing = post(&client, &fork_path(&unknown), &json!({})).await;
    assert_eq!(missing.status, 404, "{missing:?}");
    assert!(missing.body.to_string().contains(&unknown), "{missing:?}");

    for id in ["", "   "] {
        let refused = post(&client, &fork_path(&source), &json!({ "workflow_id": id })).await;
        assert_eq!(refused.status, 400, "id {id:?}: {refused:?}");
    }

    for body in [json!({ "effects": "LIVE" }), json!({ "effect": "live" })] {
        let refused = post(&client, &fork_path(&source), &body).await;
        assert_eq!(refused.status, 422, "{refused:?}");
    }

    set(
        dir.path(),
        &source,
        "input_json",
        r#"{"_harvest_erased":true}"#,
    );
    let erased = post(&client, &fork_path(&source), &json!({ "effects": "live" })).await;
    assert_eq!(erased.status, 409, "{erased:?}");
    assert!(
        erased.body["message"]
            .as_str()
            .unwrap_or_default()
            .contains("erased"),
        "{erased:?}"
    );
}

/// Mirrors `a_rejected_fork_body_is_audited`.
#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_fork_body_is_audited() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(
        &client,
        "rr_route_wf",
        "f-3",
        json!({ "n": 1 }),
        "COMPLETED",
    )
    .await;
    for body in [json!({ "effects": "LIVE" }), json!({ "effect": "live" })] {
        let refused = post(&client, &fork_path(&source), &body).await;
        assert_eq!(refused.status, 422, "{refused:?}");
    }
    let rows = audit_rows(&client, OP_WORKFLOW_FORK, &source).await;
    assert_eq!(rows.len(), 2, "one row per refusal: {rows:?}");
    assert!(rows.iter().all(|row| row["status"] == "failed"), "{rows:?}");
}

// ── POST /workflows/{id}/rerun ───────────────────────────────────────────────

/// Mirrors `rerun_completed_source_creates_new_execution`,
/// `rerun_writes_audit_row` and
/// `rerun_success_audit_records_source_prior_state`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_completed_source_creates_new_execution() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(
        &client,
        "rr_route_wf",
        "r-1",
        json!({ "n": 1 }),
        "COMPLETED",
    )
    .await;

    let rerun = post(&client, &rerun_path(&source), &json!({})).await;
    assert_eq!(rerun.status, 201, "{rerun:?}");
    super::wire_contract::rerun_shape(&rerun.body);
    let new_exec = rerun.body["execution_id"].as_str().unwrap().to_owned();
    assert_ne!(new_exec, source, "a rerun makes a new run");
    assert_eq!(rerun.body["ok"], true);
    assert_eq!(rerun.body["reran_from"], json!(source));
    assert_eq!(rerun.body["source_prior_state"], "COMPLETED");
    assert_eq!(rerun.body["workflow_name"], "rr_route_wf");
    assert_eq!(rerun.body["workflow_id"], "r-1");
    assert_eq!(rerun.body["state"], "RUNNING");
    assert!(
        rerun.body.get("input").is_none(),
        "no input echo: {rerun:?}"
    );

    wait_state(&client, &new_exec, "COMPLETED").await;
    assert_eq!(
        get(&client, &format!("/workflows/{source}")).await.body["execution"]["state"],
        "CONTINUED_AS_NEW"
    );
    let rows = audit_rows(&client, OP_WORKFLOW_RERUN, &source).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(rows[0]["actor"], ACTOR);
    assert_eq!(rows[0]["error_summary"], "reran from state COMPLETED");
    assert_replays(&client, &new_exec, rr_route_wf_info()).await;
}

/// Mirrors `rerun_describe_surface_shows_provenance`. This backend stores no
/// `started_by`, so the test reads the two provenance fields.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_describe_surface_shows_provenance() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(
        &client,
        "rr_route_wf",
        "r-2",
        json!({ "fail": true }),
        "FAILED",
    )
    .await;
    let rerun = post(&client, &rerun_path(&source), &json!({})).await;
    assert_eq!(rerun.status, 201, "{rerun:?}");
    let new_exec = rerun.body["execution_id"].as_str().unwrap().to_owned();
    let described = get(&client, &format!("/workflows/{new_exec}")).await;
    assert_eq!(described.body["execution"]["start_source"], "rerun");
    assert_eq!(
        described.body["execution"]["start_source_ref"],
        json!(source)
    );
    let plain = get(&client, &format!("/workflows/{source}")).await;
    assert_ne!(plain.body["execution"]["start_source"], "rerun");
}

/// Mirrors `rerun_input_override_accepts_json_null`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_input_override_accepts_json_null() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(
        &client,
        "rr_route_wf",
        "r-3",
        json!({ "clone_me": true }),
        "COMPLETED",
    )
    .await;
    let rerun = post(&client, &rerun_path(&source), &json!({ "input": null })).await;
    assert_eq!(rerun.status, 201, "{rerun:?}");
    let new_exec = rerun.body["execution_id"].as_str().unwrap().to_owned();
    let described = wait_state(&client, &new_exec, "COMPLETED").await;
    assert_eq!(described["input"], Value::Null);
}

/// Mirrors `rerun_with_empty_body_clones_input`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_with_empty_body_clones_input() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(
        &client,
        "rr_route_wf",
        "r-4",
        json!({ "kept": "verbatim" }),
        "COMPLETED",
    )
    .await;
    let response = client
        .post(&format!("/harvest{}", rerun_path(&source)))
        .header("x-harvest-actor", ACTOR)
        .header("content-type", "application/json")
        .send()
        .await;
    let rerun = reply(&response);
    assert_eq!(rerun.status, 201, "{rerun:?}");
    let new_exec = rerun.body["execution_id"].as_str().unwrap().to_owned();
    let described = wait_state(&client, &new_exec, "COMPLETED").await;
    assert_eq!(described["input"], json!({ "kept": "verbatim" }));
}

/// Mirrors `rerun_rejects_running_source` and
/// `rerun_twice_is_rejected_the_second_time`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_refuses_a_live_source_and_a_second_rerun() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let live = start(&client, "rr_waits", "r-5", Value::Null).await;
    let refused = post(&client, &rerun_path(&live), &json!({})).await;
    assert_eq!(refused.status, 409, "{refused:?}");
    let exec = live.parse().unwrap();
    assert_eq!(
        refused.body["detail"],
        json!(rerun_plan::state_refusal(exec, "RUNNING"))
    );
    assert_eq!(runs_of(&client, "rr_waits", "r-5").await, 1);

    let source = finished(
        &client,
        "rr_route_wf",
        "r-6",
        json!({ "n": 1 }),
        "COMPLETED",
    )
    .await;
    let first = post(&client, &rerun_path(&source), &json!({})).await;
    assert_eq!(first.status, 201, "{first:?}");
    let second = post(&client, &rerun_path(&source), &json!({})).await;
    assert_eq!(second.status, 409, "{second:?}");
    assert_eq!(runs_of(&client, "rr_route_wf", "r-6").await, 2);
    let rows = audit_rows(&client, OP_WORKFLOW_RERUN, &source).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[1]["status"], "failed");
}

/// Mirrors `rerun_workflow_id_override_onto_occupied_key_is_rejected`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_workflow_id_override_onto_occupied_key_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(
        &client,
        "rr_route_wf",
        "r-7",
        json!({ "n": 1 }),
        "COMPLETED",
    )
    .await;
    // A completed run still holds its key.
    let taken = finished(
        &client,
        "rr_route_wf",
        "r-7-held",
        json!({ "n": 2 }),
        "COMPLETED",
    )
    .await;

    let refused = post(
        &client,
        &rerun_path(&source),
        &json!({ "workflow_id": "r-7-held" }),
    )
    .await;
    assert_eq!(refused.status, 409, "{refused:?}");
    assert_eq!(refused.body["existing_execution_id"], json!(taken));
    assert_eq!(refused.body["existing_state"], "COMPLETED");
    assert_eq!(runs_of(&client, "rr_route_wf", "r-7-held").await, 1);
    assert_eq!(
        get(&client, &format!("/workflows/{source}")).await.body["execution"]["state"],
        "COMPLETED"
    );
    let rows = audit_rows(&client, OP_WORKFLOW_RERUN, &source).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
}

/// Mirrors `rerun_requires_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "test");
    let unknown = autumn_harvest::ExecutionId::new().to_string();
    let refused = post(&client, &rerun_path(&unknown), &json!({})).await;
    assert_eq!(refused.status, 401, "{refused:?}");
}

/// Mirrors `rerun_unknown_execution_returns_404`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_unknown_execution_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let missing = autumn_harvest::ExecutionId::new().to_string();
    let refused = post(&client, &rerun_path(&missing), &json!({})).await;
    assert_eq!(refused.status, 404, "{refused:?}");
    assert!(refused.body.to_string().contains(&missing), "{refused:?}");
    let rows = audit_rows(&client, OP_WORKFLOW_RERUN, &missing).await;
    assert_eq!(rows.len(), 1, "the handler audits the refusal: {rows:?}");
    assert_eq!(rows[0]["status"], "failed");
}

/// Mirrors `rerun_malformed_id_returns_400_and_audits_failure` and
/// `rerun_malformed_body_returns_400_and_audits_failure`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_malformed_id_returns_400_and_audits_failure() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let refused = post(&client, &rerun_path("not-a-uuid"), &json!({})).await;
    assert_eq!(refused.status, 400, "{refused:?}");
    let rows = audit_rows(&client, OP_WORKFLOW_RERUN, "not-a-uuid").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");

    let source = finished(
        &client,
        "rr_route_wf",
        "r-8",
        json!({ "n": 1 }),
        "COMPLETED",
    )
    .await;
    let response = client
        .post(&format!("/harvest{}", rerun_path(&source)))
        .header("x-harvest-actor", ACTOR)
        .header("content-type", "application/json")
        .body("{not json")
        .send()
        .await;
    let malformed = reply(&response);
    assert_eq!(malformed.status, 400, "{malformed:?}");
    assert_eq!(runs_of(&client, "rr_route_wf", "r-8").await, 1);
    let rows = audit_rows(&client, OP_WORKFLOW_RERUN, &source).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["error_summary"], "malformed JSON body");
}

/// Mirrors `rerun_with_empty_workflow_id_override_is_rejected_400`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_with_empty_workflow_id_override_is_rejected_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(
        &client,
        "rr_route_wf",
        "r-9",
        json!({ "n": 1 }),
        "COMPLETED",
    )
    .await;
    let refused = post(&client, &rerun_path(&source), &json!({ "workflow_id": "" })).await;
    assert_eq!(refused.status, 400, "{refused:?}");
    assert_eq!(refused.body["error"], "workflow_id must not be empty");
    assert_eq!(
        get(&client, &format!("/workflows/{source}")).await.body["execution"]["state"],
        "COMPLETED"
    );
}

/// Mirrors `rerun_rejects_debounced_workflow`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_rejects_debounced_workflow() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    // No `tenant` key, so the debounce does not hold the source start.
    let source = finished(
        &client,
        "rr_debounced_wf",
        "r-10",
        json!({ "n": 1 }),
        "COMPLETED",
    )
    .await;
    let refused = post(
        &client,
        &rerun_path(&source),
        &json!({ "input": { "tenant": "acme" } }),
    )
    .await;
    assert_eq!(refused.status, 400, "{refused:?}");
    assert!(
        refused.body["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("carries a debounce policy"),
        "{refused:?}"
    );
    assert_eq!(runs_of(&client, "rr_debounced_wf", "r-10").await, 1);
}

/// Mirrors `rerun_input_override_nested_past_the_depth_cap_is_rejected`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_input_override_nested_past_the_depth_cap_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(&client, "rr_route_wf", "r-deep", json!(1), "COMPLETED").await;
    let mut deep = json!(1);
    for _ in 0..110 {
        deep = json!([deep]);
    }
    let refused = post(&client, &rerun_path(&source), &json!({ "input": deep })).await;
    assert_eq!(refused.status, 400, "{refused:?}");
    assert_eq!(
        runs_of(&client, "rr_route_wf", "r-deep").await,
        1,
        "no new run"
    );
}

/// Mirrors `rerun_input_override_violating_schema_is_rejected`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_input_override_violating_schema_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(&client, "rr_schema_wf", "r-11", json!("ok"), "COMPLETED").await;
    let refused = post(&client, &rerun_path(&source), &json!({ "input": 42 })).await;
    assert_eq!(refused.status, 400, "{refused:?}");
    assert_eq!(refused.body["error"], "input validation failed");
    assert!(
        refused.body["violations"]
            .as_array()
            .is_some_and(|v| !v.is_empty()),
        "{refused:?}"
    );
    assert_eq!(runs_of(&client, "rr_schema_wf", "r-11").await, 1);
    let rows = audit_rows(&client, OP_WORKFLOW_RERUN, &source).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["error_summary"], "input validation failed");
}

/// Mirrors `rerun_rejects_registered_dag`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_rejects_registered_dag() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let triggered = post(&client, "/dags/rr_dag/trigger", &json!({})).await;
    assert_eq!(triggered.status, 201, "{triggered:?}");
    let run = triggered.body["execution_id"].as_str().unwrap().to_owned();
    wait_state(&client, &run, "COMPLETED").await;
    let refused = post(&client, &rerun_path(&run), &json!({})).await;
    assert_eq!(refused.status, 400, "{refused:?}");
    assert!(refused.body.to_string().contains("DAG"), "{refused:?}");
    let rows = audit_rows(&client, OP_WORKFLOW_RERUN, &run).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
}

/// Mirrors `rerun_oversized_input_override_returns_413`. This backend has no
/// setting that lowers the global cap of 2 MiB. The body limit of the route
/// is the same size, so the limit refuses the body before the runtime reads
/// it. `tests/integration/rerun.rs` of the SQLite crate covers the runtime cap.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_oversized_input_override_returns_413() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = finished(
        &client,
        "rr_small_wf",
        "r-12",
        json!({ "n": 1 }),
        "COMPLETED",
    )
    .await;
    let big = "x".repeat(
        usize::try_from(autumn_harvest::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES).unwrap(),
    );
    let refused = post(
        &client,
        &rerun_path(&source),
        &json!({ "input": { "blob": big } }),
    )
    .await;
    assert_eq!(refused.status, 413, "{refused:?}");
    assert_eq!(runs_of(&client, "rr_small_wf", "r-12").await, 1);
    assert_eq!(
        get(&client, &format!("/workflows/{source}")).await.body["execution"]["state"],
        "COMPLETED"
    );
}
