//! Issue #2934: `HarvestPlugin::dags` on SQLite.
//!
//! The build accepts a `#[dag]`, the driver registers it, and the `/dags`
//! routes answer the Postgres shapes. The MCP `start_{dag}` tool triggers it
//! under the same rules as `POST /dags/{dag_name}/trigger`.

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[activity]
async fn dag_fetch(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!([2, 3]))
}

#[activity]
async fn dag_total(_ctx: &ActivityContext, rows: Value) -> Result<Value, String> {
    let total: i64 = rows
        .as_array()
        .ok_or("expected rows")?
        .iter()
        .filter_map(Value::as_i64)
        .sum();
    Ok(json!(total))
}

/// `fetch → total`, run on demand, and exposed as MCP tools.
#[dag(mcp)]
fn plugin_etl(dag: &mut DagBuilder) {
    let fetch = dag.activity(dag_fetch);
    let _total = dag.activity(dag_total).input_from(&fetch);
}

/// A DAG on a cron schedule. Its code schedule is upserted at boot.
#[dag(schedule = "0 0 3 * * *", jitter = "0s")]
fn plugin_nightly(dag: &mut DagBuilder) {
    let _fetch = dag.activity(dag_fetch);
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .dags(dags![plugin_etl, plugin_nightly])
        .activities(activities![dag_fetch, dag_total])
        .api("/harvest")
}

fn app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(plugin())
        .build()
}

async fn trigger(client: &TestClient, dag: &str, body: &Value) -> String {
    let response = client
        .post(&format!("/harvest/dags/{dag}/trigger"))
        .json(body)
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    assert_eq!(body["workflow_name"], dag);
    assert!(
        body["workflow_id"]
            .as_str()
            .is_some_and(|id| id.starts_with(&format!("{dag}-"))),
        "{body}"
    );
    body["execution_id"].as_str().unwrap().to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_dags_list_names_each_dag_and_its_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let response = client.get("/harvest/dags").send().await;

    response.assert_ok();
    let dags: Value = response.json();
    assert_eq!(dags[0]["name"], "plugin_etl");
    assert_eq!(dags[0]["task_count"], 2);
    assert_eq!(dags[0]["schedule_expr"], Value::Null);
    assert_eq!(dags[1]["name"], "plugin_nightly");
    assert_eq!(dags[1]["schedule_expr"], "cron:0 0 3 * * *");
    assert!(dags[1]["next_run_at"].is_string(), "{dags}");
    assert_eq!(dags[1]["is_paused"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_triggered_dag_runs_and_shows_its_graph() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let exec = trigger(&client, "plugin_etl", &json!({ "conf": { "day": 1 } })).await;
    let run = super::wait_completed(&client, &exec).await;
    assert_eq!(run["workflow_name"], "plugin_etl");
    assert_eq!(run["input"], json!({ "day": 1 }));

    let runs: Value = client
        .get("/harvest/dags/plugin_etl/runs")
        .send()
        .await
        .json();
    assert_eq!(runs.as_array().map(Vec::len), Some(1), "{runs}");
    assert_eq!(runs[0]["id"], exec.as_str());

    let response = client
        .get(&format!("/harvest/dags/plugin_etl/runs/{exec}"))
        .send()
        .await;
    response.assert_ok();
    let graph: Value = response.json();
    assert_eq!(graph["state"], "COMPLETED");
    let nodes = graph["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 2, "{graph}");
    assert!(
        nodes.iter().all(|node| node["status"] == "succeeded"),
        "{graph}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_of_another_dag_or_an_unknown_dag_is_a_404() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = trigger(&client, "plugin_etl", &json!({})).await;

    client
        .get(&format!("/harvest/dags/plugin_nightly/runs/{exec}"))
        .send()
        .await
        .assert_status(404);
    client
        .post("/harvest/dags/nope/trigger")
        .json(&json!({}))
        .send()
        .await
        .assert_status(404);
    client
        .get("/harvest/dags/nope/runs")
        .send()
        .await
        .assert_status(404);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paused_dag_schedule_refuses_a_trigger_with_409() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let schedules: Value = client.get("/harvest/admin/schedules").send().await.json();
    let id = schedules
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == "plugin_nightly")
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .expect("the DAG schedule is upserted at boot");
    client
        .post(&format!("/harvest/admin/schedules/{id}/pause"))
        .json(&json!({ "reason": "maintenance" }))
        .send()
        .await
        .assert_ok();

    let response = client
        .post("/harvest/dags/plugin_nightly/trigger")
        .json(&json!({}))
        .send()
        .await;

    response.assert_status(409);
    response.assert_body_contains("paused");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_unported_dag_routes_answer_501_and_name_their_issues() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = trigger(&client, "plugin_etl", &json!({})).await;

    let patch = client
        .patch("/harvest/dags/plugin_etl")
        .json(&json!({ "paused": true }))
        .send()
        .await;
    patch.assert_status(501);
    patch.assert_body_contains("issues/2940");

    let retry = client
        .post(&format!("/harvest/dags/plugin_etl/runs/{exec}/retry"))
        .json(&json!({ "from_node": "dag_total" }))
        .send()
        .await;
    retry.assert_status(501);
    retry.assert_body_contains("issues/2939");
}

/// The run graph is an admin read on Postgres, so an anonymous read outside
/// `dev` is refused here too.
#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_run_graph_read_outside_dev_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("test")
        .plugin(plugin())
        .build();

    client
        .get(&format!(
            "/harvest/dags/plugin_etl/runs/{}",
            autumn_harvest::ExecutionId::new()
        ))
        .send()
        .await
        .assert_status(401);
}

#[cfg(feature = "mcp")]
#[tokio::test(flavor = "multi_thread")]
async fn the_mcp_start_tool_triggers_the_dag() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(plugin().mcp_tools())
        .build();

    let started = client
        .post("/harvest/mcp/workflows/plugin_etl/start")
        .json(&json!({ "day": 2 }))
        .send()
        .await;

    started.assert_status(201);
    let body: Value = started.json();
    assert!(
        body["workflow_id"]
            .as_str()
            .is_some_and(|id| id.starts_with("plugin_etl-")),
        "the tool uses the DAG trigger, not a plain start: {body}"
    );
    let exec = body["execution_id"].as_str().unwrap();
    let run = super::wait_completed(&client, exec).await;
    assert_eq!(run["input"], json!({ "day": 2 }));
}
