//! Completion triggers in code on the SQLite plugin.
//!
//! `HarvestPlugin::completion_triggers` puts each trigger on the builder.
//! The SQLite driver syncs them into each Harvest file at open, as the
//! Postgres runner syncs them into each shard. The terminal commit of a
//! source run then starts its target. The build refuses a trigger with an
//! unknown workflow, as `try_build` refuses it on Postgres.
//!
//! `GET` and `POST /admin/completion-triggers` list and store triggers in
//! the Harvest file, with the Postgres status codes and body. The tests
//! mirror `completion_triggers_integration.rs`. Each history here replays
//! on the core `WorkflowReplayer`.

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::completion_trigger::CompletionTrigger;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{HarvestSqlite, StartOptions};
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// The source type. It returns its input.
#[workflow]
async fn ctp_order(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The target type. It wraps its input.
#[workflow]
async fn ctp_receipt(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(json!({ "receipt": input }))
}

fn plugin(triggers: Vec<CompletionTrigger>) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![ctp_order, ctp_receipt])
        .completion_triggers(triggers)
        .api("/harvest")
}

fn app(dir: &Path, triggers: Vec<CompletionTrigger>) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .plugin(plugin(triggers))
        .build()
}

fn app_in(dir: &Path, profile: &str, triggers: Vec<CompletionTrigger>) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin(triggers))
        .build()
}

/// The path of the trigger routes.
const TRIGGERS: &str = "/harvest/admin/completion-triggers";

/// One answer: its status and its JSON body, or `null`.
async fn answer(response: autumn_web::test::TestResponse) -> (u16, Value) {
    (
        response.status.as_u16(),
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

async fn list(client: &TestClient) -> (u16, Value) {
    answer(client.get(TRIGGERS).send().await).await
}

async fn create(client: &TestClient, body: &Value) -> (u16, Value) {
    answer(client.post(TRIGGERS).json(body).send().await).await
}

fn handle(client: &TestClient) -> std::sync::Arc<HarvestSqlite> {
    client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle")
}

/// The run of `(workflow_name, workflow_id)`, once it exists.
async fn wait_run(handle: &HarvestSqlite, workflow_name: &str, workflow_id: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(exec) = handle.resolve_by_id(workflow_name, workflow_id).await {
            return exec.to_string();
        }
        assert!(
            Instant::now() < deadline,
            "no run of {workflow_name}/{workflow_id}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn assert_replays(handle: &HarvestSqlite, exec: &str, info: WorkflowInfo) {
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
        "the history must replay on the core engine:\n{report}"
    );
}

/// Mirrors `test_completion_trigger_via_worker_run` and
/// `test_static_trigger_sync_and_cleanup`. A code trigger is a static row
/// of the file, and the drive loop starts and runs its target.
#[tokio::test(flavor = "multi_thread")]
async fn a_code_trigger_starts_its_target_when_the_source_completes() {
    let dir = tempfile::tempdir().unwrap();
    let trigger = CompletionTrigger::new("ctp_order", "ctp_receipt");
    let client = app(dir.path(), vec![trigger.clone()]);
    let handle = handle(&client);

    let source = handle
        .start("ctp_order", json!({ "order": 7 }), StartOptions::default())
        .await
        .unwrap()
        .exec_id;
    super::wait_completed(&client, &source.to_string()).await;
    let workflow_id = format!("completion-trigger-{}-{source}", trigger.id);
    let target = wait_run(&handle, "ctp_receipt", &workflow_id).await;
    let execution = super::wait_completed(&client, &target).await;
    assert_eq!(execution["output"], json!({ "receipt": { "order": 7 } }));

    let conn = rusqlite::Connection::open(handle.path()).unwrap();
    let is_static: i64 = conn
        .query_row(
            "SELECT is_static FROM harvest_completion_triggers WHERE id = ?1",
            [trigger.id.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(is_static, 1, "a code trigger is static");
    let (source_kind, source_ref): (String, String) = conn
        .query_row(
            "SELECT start_source, start_source_ref FROM harvest_executions WHERE exec_id = ?1",
            [&target],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(source_kind, "completion_trigger");
    assert_eq!(source_ref, source.to_string());

    assert_replays(&handle, &source.to_string(), ctp_order_info()).await;
    assert_replays(&handle, &target, ctp_receipt_info()).await;
}

/// A code trigger with an unknown target fails the build, as `try_build`
/// fails it on Postgres.
#[test]
fn a_code_trigger_with_an_unknown_target_fails_the_build() {
    let dir = tempfile::tempdir().unwrap();
    let trigger = CompletionTrigger::new("ctp_order", "ctp_missing");
    let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        TestApp::new()
            .config(super::config(dir.path()))
            .plugin(plugin(vec![trigger]))
    }));
    let payload = built.err().expect("the build refuses the trigger");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();
    assert!(message.contains("ctp_missing"), "{message}");
}

/// Mirrors `test_completion_triggers_crud_api`. Each row has the Postgres
/// shape.
#[tokio::test(flavor = "multi_thread")]
async fn the_trigger_routes_list_and_create() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev", Vec::new());

    let (status, rows) = list(&client).await;
    assert_eq!(status, 200, "{rows}");
    assert_eq!(rows, json!([]));

    let trigger_id = uuid::Uuid::new_v4();
    let (status, created) = create(
        &client,
        &json!({
            "id": trigger_id,
            "source_workflow_name": "ctp_order",
            "terminal_states": ["Completed"],
            "target_workflow_name": "ctp_receipt",
            "input_mapping": {"type": "Passthrough"}
        }),
    )
    .await;
    assert_eq!(status, 201, "{created}");
    assert_eq!(created["id"], trigger_id.to_string());
    assert_eq!(created["source_workflow_name"], "ctp_order");
    assert_eq!(created["target_workflow_name"], "ctp_receipt");
    assert_eq!(created["terminal_states"], json!(["Completed"]));
    assert_eq!(created["input_mapping"], json!({"type": "Passthrough"}));
    assert_eq!(created["is_static"], false);
    super::wire_contract::completion_trigger_view_shape(&created);

    let (status, rows) = list(&client).await;
    assert_eq!(status, 200, "{rows}");
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0]["id"], trigger_id.to_string());
    super::wire_contract::completion_trigger_view_shape(&rows[0]);
}

/// Mirrors `test_condition_registration_rejects_invalid_with_400`. A
/// re-POST of an id with no condition replaces the whole row, so the guard
/// goes.
#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_condition_is_a_400_and_a_re_post_replaces_the_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev", Vec::new());
    let mut over_deep = json!({"type": "Exists", "data": {"path": "a"}});
    for _ in 0..autumn_harvest::MAX_CONDITION_DEPTH {
        over_deep = json!({"type": "All", "data": [over_deep]});
    }
    for condition in [
        json!({"type": "Regex", "data": {"path": "a", "value": ".*"}}),
        over_deep,
        json!({"type": "Exists", "data": {"path": "a..b"}}),
    ] {
        let (status, body) = create(
            &client,
            &json!({
                "source_workflow_name": "ctp_order",
                "target_workflow_name": "ctp_receipt",
                "condition": condition
            }),
        )
        .await;
        assert_eq!(status, 400, "{body}");
        assert!(
            body.to_string().contains("invalid trigger condition"),
            "{body}"
        );
    }
    assert_eq!(list(&client).await.1, json!([]));

    let (status, created) = create(
        &client,
        &json!({
            "source_workflow_name": "ctp_order",
            "target_workflow_name": "ctp_receipt",
            "condition": {"type": "In", "data": {"path": "region", "values": ["EU", "UK"]}}
        }),
    )
    .await;
    assert_eq!(status, 201, "{created}");
    assert_eq!(created["condition"]["type"], "In");
    let (_, rows) = list(&client).await;
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0]["condition"]["data"]["path"], "region");

    let (status, replaced) = create(
        &client,
        &json!({
            "id": created["id"],
            "source_workflow_name": "ctp_order",
            "target_workflow_name": "ctp_receipt",
        }),
    )
    .await;
    assert_eq!(status, 201, "{replaced}");
    assert_eq!(replaced["condition"], Value::Null);
    assert_eq!(replaced["created_at"], created["created_at"]);
    let (_, rows) = list(&client).await;
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0]["condition"], Value::Null);
}

/// Mirrors `test_create_trigger_with_outcome_mapping_round_trips`.
#[tokio::test(flavor = "multi_thread")]
async fn an_outcome_mapping_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev", Vec::new());
    let mapping = json!({"type": "Outcome", "data": {"projection": "error"}});
    let (status, created) = create(
        &client,
        &json!({
            "source_workflow_name": "ctp_order",
            "terminal_states": ["Failed", "TimedOut"],
            "target_workflow_name": "ctp_receipt",
            "input_mapping": mapping
        }),
    )
    .await;
    assert_eq!(status, 201, "{created}");
    assert_eq!(created["input_mapping"], mapping);
    assert_eq!(created["terminal_states"], json!(["Failed", "TimedOut"]));
    let (_, rows) = list(&client).await;
    assert_eq!(rows[0]["input_mapping"], mapping);
}

/// Mirrors `test_create_refusals_answer_403_and_404`. A reserved target is a
/// `403` before the guard check. An unknown source or target is a `404`.
#[tokio::test(flavor = "multi_thread")]
async fn the_create_refusals_answer_403_and_404() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev", Vec::new());
    let (status, body) = create(
        &client,
        &json!({
            "source_workflow_name": "ctp_order",
            "target_workflow_name": "agent_compensation",
            "condition": {"type": "Regex", "data": {}}
        }),
    )
    .await;
    assert_eq!(status, 403, "{body}");
    assert_eq!(body["error_code"], "reserved_workflow_type", "{body}");

    for (source, target, missing) in [
        ("missing_source", "ctp_receipt", "missing_source"),
        ("ctp_order", "missing_target", "missing_target"),
    ] {
        let (status, body) = create(
            &client,
            &json!({ "source_workflow_name": source, "target_workflow_name": target }),
        )
        .await;
        assert_eq!(status, 404, "{body}");
        assert!(body.to_string().contains(missing), "{body}");
    }
    assert_eq!(list(&client).await.1, json!([]));
}

/// Mirrors `test_create_with_a_static_trigger_id_is_refused_with_409`. A
/// code trigger belongs to the builder, so a create with its id is a `409`
/// and the row stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_create_with_the_id_of_a_static_trigger_is_a_409() {
    let dir = tempfile::tempdir().unwrap();
    let trigger = CompletionTrigger::new("ctp_order", "ctp_receipt");
    let client = app_in(dir.path(), "dev", vec![trigger.clone()]);
    let (_, before) = list(&client).await;
    assert_eq!(before[0]["is_static"], true, "{before}");

    let (status, body) = create(
        &client,
        &json!({
            "id": trigger.id,
            "source_workflow_name": "ctp_order",
            "terminal_states": ["Failed"],
            "target_workflow_name": "ctp_receipt",
        }),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert!(body.to_string().contains("static"), "{body}");
    let (_, after) = list(&client).await;
    assert_eq!(after, before, "a refused create changes nothing");
}

/// The list has no admin layer on Postgres, and a create does. Outside the
/// `dev` profile an anonymous list passes and an anonymous create is a
/// `401`.
#[tokio::test(flavor = "multi_thread")]
async fn the_list_needs_no_admin_and_a_create_does() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "test", Vec::new());
    let (status, rows) = list(&client).await;
    assert_eq!(status, 200, "{rows}");
    let (status, body) = create(
        &client,
        &json!({ "source_workflow_name": "ctp_order", "target_workflow_name": "ctp_receipt" }),
    )
    .await;
    assert_eq!(status, 401, "{body}");
}

/// A trigger that the route stores fires at the terminal of its source, as
/// `test_trigger_evaluations_same_shard` shows on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_trigger_created_through_the_route_fires_on_a_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev", Vec::new());
    let handle = handle(&client);
    let (status, created) = create(
        &client,
        &json!({
            "source_workflow_name": "ctp_order",
            "target_workflow_name": "ctp_receipt",
            "input_mapping": {"type": "Projection", "data": "order"}
        }),
    )
    .await;
    assert_eq!(status, 201, "{created}");
    let trigger_id = created["id"].as_str().unwrap().to_owned();

    let source = handle
        .start("ctp_order", json!({ "order": 9 }), StartOptions::default())
        .await
        .unwrap()
        .exec_id;
    super::wait_completed(&client, &source.to_string()).await;
    let workflow_id = format!("completion-trigger-{trigger_id}-{source}");
    let target = wait_run(&handle, "ctp_receipt", &workflow_id).await;
    let execution = super::wait_completed(&client, &target).await;
    assert_eq!(execution["output"], json!({ "receipt": 9 }));

    assert_replays(&handle, &source.to_string(), ctp_order_info()).await;
    assert_replays(&handle, &target, ctp_receipt_info()).await;
}
