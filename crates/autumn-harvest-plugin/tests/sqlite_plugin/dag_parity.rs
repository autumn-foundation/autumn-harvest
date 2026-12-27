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

/// Twin of `dag_trigger_records_schedule_source_referencing_schedule_id`. A
/// DAG trigger reads `schedule`. The reference is the id of the DAG
/// schedule, as the Postgres trigger records it.
#[tokio::test(flavor = "multi_thread")]
async fn a_dag_trigger_reads_the_schedule_source() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let exec = trigger(&client, "plugin_etl", &json!({})).await;

    let detail: Value = client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await
        .json();
    let schedule_id = autumn_harvest_sqlite::schedule_id("plugin_etl").to_string();
    assert_eq!(detail["execution"]["start_source"], "schedule", "{detail}");
    assert_eq!(
        detail["execution"]["start_source_ref"],
        json!(schedule_id),
        "{detail}"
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

/// `PATCH /dags/{dag_name}` with `body`, as status and JSON body.
async fn patch_dag(client: &TestClient, dag: &str, body: &Value) -> (u16, Value) {
    let response = client
        .patch(&format!("/harvest/dags/{dag}"))
        .json(body)
        .send()
        .await;
    let status = response.status.as_u16();
    (
        status,
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

/// The schedule entry of `name` in `GET /admin/schedules`.
async fn schedule_entry(client: &TestClient, name: &str) -> Value {
    let rows: Value = client.get("/harvest/admin/schedules").send().await.json();
    rows.as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .cloned()
        .unwrap_or_else(|| panic!("no schedule entry for {name}: {rows}"))
}

/// The `dag.patch` audit rows of `dag`, newest first.
async fn dag_patch_audit(client: &TestClient, dag: &str) -> Vec<Value> {
    let rows: Value = client
        .get("/harvest/admin/audit?operation=dag.patch")
        .send()
        .await
        .json();
    rows.as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|row| row["target_id"] == dag)
        .collect()
}

/// `PATCH /dags/{dag_name}` sets and clears a schedule override, as
/// `harvest_api_patch_dag_sets_and_clears_a_schedule_override` does on
/// Postgres. The override wins over the code value, a pause keeps it, and a
/// bad value writes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_dag_patch_sets_and_clears_a_schedule_override() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let (status, body) = patch_dag(
        &client,
        "plugin_nightly",
        &json!({ "schedule_expr": "interval:60", "reason": "incident" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["schedule_expr"], "interval:60");
    assert_eq!(body["dag_name"], "plugin_nightly");
    assert!(body["next_run_at"].is_string(), "{body}");

    for bad in [
        json!({ "schedule_expr": "interval:0" }),
        json!({ "schedle_expr": "interval:30" }),
        json!({}),
        json!({ "timezone": "UTC" }),
        json!({ "overlap_policy": "sometimes" }),
        json!({ "clear_override": true, "catchup": true }),
    ] {
        let (status, body) = patch_dag(&client, "plugin_nightly", &bad).await;
        assert_eq!(status, 400, "{bad} -> {body}");
    }
    assert_eq!(
        schedule_entry(&client, "plugin_nightly").await["schedule_expr"],
        "interval:60",
        "a rejected patch must leave the override in force"
    );

    let (status, body) = patch_dag(&client, "plugin_nightly", &json!({ "paused": true })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["is_paused"], true);
    assert_eq!(
        body["schedule_expr"], "interval:60",
        "a pause keeps the override"
    );

    let (status, body) = patch_dag(
        &client,
        "plugin_nightly",
        &json!({ "clear_override": true }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["schedule_expr"], "cron:0 0 3 * * *");
    assert_eq!(
        body["is_paused"], true,
        "clearing the override keeps the pause"
    );

    let (status, body) = patch_dag(
        &client,
        "not_registered",
        &json!({ "schedule_expr": "interval:60" }),
    )
    .await;
    assert_eq!(status, 404, "{body}");

    // Each outcome writes one audit row, as on Postgres.
    let rows = dag_patch_audit(&client, "plugin_nightly").await;
    assert_eq!(rows.len(), 9, "{rows:?}");
    let failed = rows.iter().filter(|row| row["status"] == "failed").count();
    assert_eq!(failed, 6, "{rows:?}");
    let missing = dag_patch_audit(&client, "not_registered").await;
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert_eq!(missing[0]["status"], "failed");
}

/// A trigger of an on-demand DAG keeps its override. The trigger writes the
/// `Manual` row of the DAG, and that write must not drop the override.
#[tokio::test(flavor = "multi_thread")]
async fn a_trigger_keeps_the_override_of_an_on_demand_dag() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let first = trigger(&client, "plugin_etl", &json!({})).await;
    super::wait_completed(&client, &first).await;

    let (status, body) = patch_dag(&client, "plugin_etl", &json!({ "max_active_runs": 7 })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["max_active_runs"], 7);

    let second = trigger(&client, "plugin_etl", &json!({})).await;
    super::wait_completed(&client, &second).await;

    assert_eq!(
        schedule_entry(&client, "plugin_etl").await["max_active_runs"],
        7
    );
}

/// A DAG schedule reports `kind: "dag"` and the DAG name, in the list and in
/// the read by id, as the Postgres schedule routes do.
#[tokio::test(flavor = "multi_thread")]
async fn a_dag_schedule_entry_reports_kind_dag() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let entry = schedule_entry(&client, "plugin_nightly").await;
    assert_eq!(entry["kind"], "dag", "{entry}");
    assert_eq!(entry["name"], "plugin_nightly", "{entry}");

    let id = entry["id"].as_str().unwrap();
    let one: Value = client
        .get(&format!("/harvest/admin/schedules/{id}"))
        .send()
        .await
        .json();
    assert_eq!(one["kind"], "dag", "{one}");
    assert_eq!(one["name"], "plugin_nightly", "{one}");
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
    // The tool shares the trigger, so it records the source of a trigger.
    let schedule_id = autumn_harvest_sqlite::schedule_id("plugin_etl").to_string();
    assert_eq!(run["start_source"], "schedule", "{run}");
    assert_eq!(run["start_source_ref"], json!(schedule_id), "{run}");
}

/// A DAG starts through its trigger route only. The workflow start routes
/// answer the Postgres `400` and write one failed row each, as
/// `start_workflow`, `signal_with_start_workflow` and
/// `update_with_start_workflow` do.
#[tokio::test(flavor = "multi_thread")]
async fn a_workflow_route_refuses_a_dag_and_audits_it() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let calls = [
        (
            "start",
            "workflow.start",
            json!({}),
            "registered DAG cannot be started via workflow route",
        ),
        (
            "signal-with-start",
            "workflow.signal_with_start",
            json!({ "workflow_id": "w", "signal_name": "go" }),
            "registered DAG cannot receive signal-with-start via workflow route",
        ),
        (
            "update-with-start",
            "workflow.update_with_start",
            json!({ "workflow_id": "w", "update_name": "go" }),
            "registered DAG cannot receive update-with-start via workflow route",
        ),
    ];
    for (verb, operation, body, summary) in calls {
        let response = client
            .post(&format!("/harvest/workflows/plugin_etl/{verb}"))
            .json(&body)
            .send()
            .await;
        response.assert_status(400);
        let answer: Value = response.json();
        assert!(
            answer.to_string().contains("is a registered DAG"),
            "{verb}: {answer}"
        );
        let rows: Value = client
            .get(&format!("/harvest/admin/audit?operation={operation}"))
            .send()
            .await
            .json();
        let rows = rows.as_array().cloned().unwrap_or_default();
        assert_eq!(rows.len(), 1, "{verb}: {rows:?}");
        assert_eq!(rows[0]["status"], "failed");
        assert_eq!(rows[0]["target_id"], "plugin_etl");
        assert_eq!(rows[0]["error_summary"], summary);
    }
}
