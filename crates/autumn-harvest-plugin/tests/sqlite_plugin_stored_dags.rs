//! Stored DAGs on a SQLite app, end to end over HTTP (issue #3269).
//!
//! Each test boots a real app through `TestApp`, with the Harvest file in a
//! temp directory. The plugin registers the trampoline workflow and the
//! resolve activity, and opens the store on the control file. A publish
//! and an activation over HTTP then let a start of
//! `harvest_stored_dag@<name>` run the active version, with no restart.
//!
//! Run it with `cargo test -p autumn-harvest-plugin --features
//! sqlite,stored-dags --test sqlite_plugin_stored_dags`.

#![cfg(all(feature = "sqlite", feature = "stored-dags"))]
// The `#[activity]` macro needs an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::config::AutumnConfig;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// The first version of the sweep.
#[activity]
async fn sweep_v1(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(json!({ "swept_by": "v1", "input": input }))
}

/// The second version of the sweep.
#[activity]
async fn sweep_v2(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(json!({ "swept_by": "v2", "input": input }))
}

fn config(dir: &Path) -> AutumnConfig {
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", dir.join("app.db").display()));
    config
}

fn app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .activities(activities![sweep_v1, sweep_v2])
                .api("/harvest"),
        )
        .build()
}

/// A document of the DAG `sweep` whose one node runs `activity`.
fn sweep(activity: &str) -> Value {
    json!({
        "harvest_dag": 1,
        "name": "sweep",
        "default_queue": "default",
        "tasks": [{ "id": "sweep", "activity": activity }]
    })
}

async fn post(client: &TestClient, path: &str, body: &Value) -> (u16, Value) {
    let response = client.post(path).json(body).send().await;
    let status = response.status.as_u16();
    (status, response.json())
}

async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(path).send().await;
    let status = response.status.as_u16();
    (status, response.json())
}

/// Start `harvest_stored_dag@sweep` with no pinned version, and return its
/// execution id.
async fn start_by_name(client: &TestClient, workflow_id: &str) -> String {
    let (status, body) = post(
        client,
        "/harvest/workflows/harvest_stored_dag@sweep/start",
        &json!({ "input": {}, "workflow_id": workflow_id }),
    )
    .await;
    assert_eq!(status, 201, "{body}");
    body["execution_id"]
        .as_str()
        .expect("execution id")
        .to_owned()
}

/// Poll the run until it is `COMPLETED`, and return its history. The
/// history holds the result of each node.
async fn wait_output(client: &TestClient, exec: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (status, body) = get(client, &format!("/harvest/workflows/{exec}")).await;
        if status == 200 && body["execution"]["state"] == "COMPLETED" {
            let (status, history) =
                get(client, &format!("/harvest/workflows/{exec}/history")).await;
            assert_eq!(status, 200, "{history}");
            return history;
        }
        assert_ne!(body["execution"]["state"], "FAILED", "{body}");
        assert!(Instant::now() < deadline, "timed out: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// AC: publish and activate over HTTP, then a start by name runs the
/// active version. A new activation changes the next run, with no restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_published_dag_runs_by_name_and_a_new_activation_changes_the_next_run() {
    let dir = tempfile::tempdir().expect("temp dir");
    let client = app(dir.path());

    let (status, body) = post(
        &client,
        "/harvest/stored-dags",
        &json!({ "document": sweep("sweep_v1"), "activate": true, "expected_active": null }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let v1 = body["hash"].as_str().expect("hash").to_owned();

    let exec = start_by_name(&client, "sweep-1").await;
    let output = wait_output(&client, &exec).await;
    assert!(output.to_string().contains("v1"), "{output}");

    let (status, body) = post(
        &client,
        "/harvest/stored-dags",
        &json!({ "document": sweep("sweep_v2"), "activate": true, "expected_active": v1 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let v2 = body["hash"].as_str().expect("hash").to_owned();
    assert_eq!(body["activation"]["from"], json!(v1));

    let exec = start_by_name(&client, "sweep-2").await;
    let output = wait_output(&client, &exec).await;
    assert!(output.to_string().contains("v2"), "{output}");

    let (status, body) = post(&client, "/harvest/stored-dags/sweep/rollback", &json!({})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["from"], json!(v2));
    assert_eq!(body["to"], json!(v1));

    let (status, body) = get(&client, "/harvest/stored-dags").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["dags"][0]["hash"], json!(v1));
    let (status, body) = get(&client, "/harvest/stored-dags/sweep/activations").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["activations"].as_array().map(Vec::len), Some(3));
}

/// AC: an upload may use each registered activity, and nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_may_use_only_registered_activities() {
    let dir = tempfile::tempdir().expect("temp dir");
    let client = app(dir.path());

    let (status, body) = post(&client, "/harvest/stored-dags/check", &sweep("sweep_v1")).await;
    assert_eq!(status, 200, "{body}");
    let (status, body) = post(&client, "/harvest/stored-dags/check", &sweep("not_here")).await;
    assert_eq!(status, 422, "{body}");
    let (status, body) = get(&client, "/harvest/stored-dags/sweep").await;
    assert_eq!(status, 404, "{body}");
}

/// AC: the run-default routes accept a stored DAG type. The override stays
/// keyed by the requested name, not by the trampoline.
#[tokio::test(flavor = "multi_thread")]
async fn the_run_default_routes_accept_a_stored_dag_type() {
    let dir = tempfile::tempdir().expect("temp dir");
    let client = app(dir.path());
    let route = "/harvest/admin/workflow-types/harvest_stored_dag@sweep/run-defaults";

    let (status, body) = get(&client, route).await;
    assert_eq!(status, 200, "{body}");
    let response = client
        .patch(route)
        .json(&json!({ "sla_secs": 300, "reason": "nightly sweep" }))
        .send()
        .await;
    let status = response.status.as_u16();
    let body: Value = response.json();
    assert_eq!(status, 200, "{body}");

    let (_, trampoline) = get(
        &client,
        "/harvest/admin/workflow-types/harvest_stored_dag/run-defaults",
    )
    .await;
    assert_ne!(
        trampoline, body,
        "the override must not move to the trampoline"
    );
    let (status, _) = get(
        &client,
        "/harvest/admin/workflow-types/not_registered@sweep/run-defaults",
    )
    .await;
    assert_eq!(status, 404);
}

/// A same-origin form post, as a browser sends it. Returns the status, the
/// `Location` and the page text.
async fn post_form(client: &TestClient, path: &str, body: &str) -> (u16, String, String) {
    let response = client.post(path).form(body).send().await;
    let location = response.header("location").unwrap_or_default().to_owned();
    (response.status.as_u16(), location, response.text())
}

/// AC (issue #3286): Vantage on SQLite checks, publishes, activates and
/// rolls back a stored DAG, and the next run by name follows each move.
#[tokio::test(flavor = "multi_thread")]
async fn vantage_publishes_and_activates_on_sqlite() {
    let dir = tempfile::tempdir().expect("temp dir");
    let client = app(dir.path());

    let page = client.get("/harvest/ui/stored-dags").send().await;
    assert_eq!(page.status.as_u16(), 200, "{}", page.text());
    assert!(page.text().contains("No stored DAG has an active version."));

    let yaml = "harvest_dag: 1\nname: sweep\ndefault_queue: default\ntasks:\n  - id: sweep\n    activity: sweep_v1\n";
    let encoded = |text: &str| {
        text.bytes()
            .map(|byte| {
                if byte.is_ascii_alphanumeric() {
                    (byte as char).to_string()
                } else {
                    format!("%{byte:02X}")
                }
            })
            .collect::<String>()
    };
    let (status, _, text) = post_form(
        &client,
        "/harvest/ui/stored-dags/check",
        &format!("document={}", encoded(yaml)),
    )
    .await;
    assert_eq!(status, 200, "{text}");
    assert!(
        text.contains("<svg") && text.contains("1 nodes in 1 levels"),
        "{text}"
    );

    let (status, location, text) = post_form(
        &client,
        "/harvest/ui/stored-dags/publish",
        &format!("document={}&activate=on&expected=", encoded(yaml)),
    )
    .await;
    assert_eq!(status, 303, "{text}");
    assert!(location.starts_with("dag/sweep?flash="), "{location}");
    let exec = start_by_name(&client, "ui-v1").await;
    assert!(
        wait_output(&client, &exec)
            .await
            .to_string()
            .contains("\"v1\"")
    );

    let (status, body) = post(
        &client,
        "/harvest/stored-dags",
        &json!({ "document": sweep("sweep_v2") }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let v2 = body["hash"].as_str().expect("hash").to_owned();
    let (_, versions) = get(&client, "/harvest/stored-dags/sweep").await;
    let v1 = versions["active"].as_str().expect("active").to_owned();

    let page = client.get("/harvest/ui/stored-dags/dag/sweep").send().await;
    assert_eq!(page.status.as_u16(), 200);
    assert!(page.text().contains(&v2) && page.text().contains("ACTIVE"));

    let (status, _, text) = post_form(
        &client,
        "/harvest/ui/stored-dags/dag/sweep/activate",
        &format!("hash={v2}&expected={v1}"),
    )
    .await;
    assert_eq!(status, 303, "{text}");
    let exec = start_by_name(&client, "ui-v2").await;
    assert!(
        wait_output(&client, &exec)
            .await
            .to_string()
            .contains("\"v2\"")
    );

    let (status, _, text) =
        post_form(&client, "/harvest/ui/stored-dags/dag/sweep/rollback", "").await;
    assert_eq!(status, 303, "{text}");
    let (_, versions) = get(&client, "/harvest/stored-dags/sweep").await;
    assert_eq!(versions["active"], json!(v1));

    // The tenant routes do not serve the global store.
    let page = client
        .get("/harvest/tenants/acme/ui/stored-dags")
        .send()
        .await;
    assert_ne!(page.status.as_u16(), 200, "{}", page.text());
}

/// AC (issue #3290): the schedule form of the Vantage page creates a
/// schedule of `harvest_stored_dag@<name>` on SQLite.
#[tokio::test(flavor = "multi_thread")]
async fn vantage_schedules_a_stored_dag_on_sqlite() {
    let dir = tempfile::tempdir().expect("temp dir");
    let client = app(dir.path());
    let (status, body) = post(
        &client,
        "/harvest/stored-dags",
        &json!({ "document": sweep("sweep_v1"), "activate": true, "expected_active": null }),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    let (status, _, text) = post_form(
        &client,
        "/harvest/ui/stored-dags/dag/sweep/schedule",
        "schedule_expr=not+a+cron&timezone=UTC&input=",
    )
    .await;
    assert_eq!(status, 400, "{text}");

    let (status, location, text) = post_form(
        &client,
        "/harvest/ui/stored-dags/dag/sweep/schedule",
        "schedule_expr=0+3+*+*+*&timezone=UTC&input=%7B%22days%22%3A30%7D",
    )
    .await;
    assert_eq!(status, 303, "{text}");
    assert!(
        location.starts_with("../sweep?flash=Scheduled"),
        "{location}"
    );

    let (status, schedules) = get(&client, "/harvest/admin/schedules").await;
    assert_eq!(status, 200, "{schedules}");
    assert!(
        schedules.to_string().contains("harvest_stored_dag@sweep"),
        "{schedules}"
    );
}

/// AC: on SQLite, a publish with activation sets the schedule of the
/// document, and a rollback restores the settings of the earlier version.
#[tokio::test(flavor = "multi_thread")]
async fn activation_sets_the_schedule_of_the_document_on_sqlite() {
    let dir = tempfile::tempdir().expect("temp dir");
    let client = app(dir.path());
    let mut v1 = sweep("sweep_v1");
    v1["schedule"] = json!({"cron": "0 3 * * *", "input": {"days": 30}});
    let (status, body) = post(
        &client,
        "/harvest/stored-dags",
        &json!({ "document": v1, "activate": true, "expected_active": null }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["schedule"]["name"], "harvest_stored_dag@sweep",
        "{body}"
    );
    let v1_hash = body["hash"].as_str().expect("hash").to_owned();
    let (_, list) = get(&client, "/harvest/admin/schedules").await;
    assert!(list.to_string().contains("0 3 * * *"), "{list}");

    let mut v2 = sweep("sweep_v2");
    v2["schedule"] = json!({"cron": "interval:600"});
    let (status, body) = post(
        &client,
        "/harvest/stored-dags",
        &json!({ "document": v2, "activate": true, "expected_active": v1_hash }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let (_, list) = get(&client, "/harvest/admin/schedules").await;
    assert!(list.to_string().contains("interval:600"), "{list}");

    let (status, body) = post(&client, "/harvest/stored-dags/sweep/rollback", &json!({})).await;
    assert_eq!(status, 200, "{body}");
    let (_, list) = get(&client, "/harvest/admin/schedules").await;
    let text = list.to_string();
    assert!(
        text.contains("0 3 * * *") && !text.contains("interval:600"),
        "{list}"
    );
}
