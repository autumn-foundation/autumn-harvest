//! The ambient context headers of a run on the SQLite plugin.
//!
//! Each test mirrors a Postgres test. The start tests mirror
//! `context_headers_and_priority_round_trip_on_immediate_start` and
//! `context_headers_and_priority_round_trip_on_deferred_start`. This
//! backend refuses `priority`, so the twins send headers only. The export
//! tests mirror `exported_fixture_carries_context_headers_for_replay`. A
//! workflow here reads its headers, so each test checks what the run saw.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{HistorySnapshot, ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// Returns its input.
#[activity]
async fn hdr_gold_step(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Returns its input.
#[activity]
async fn hdr_plain_step(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Returns the `tier` header that it sees.
#[workflow]
async fn hdr_echo(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Ok(json!({ "tier": ctx.header("tier") }))
}

/// A debounced start on `input.k` that returns its `tier` header.
#[workflow(debounce(key = "input.k", window = "1s"))]
async fn hdr_debounced(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Ok(json!({ "tier": ctx.header("tier") }))
}

/// Runs `hdr_gold_step` when the `tier` header is `gold`, else
/// `hdr_plain_step`. Then it waits for `go`. A replay with no headers takes
/// the other step and diverges.
#[workflow]
async fn hdr_branch(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let step = if ctx.header("tier") == Some("gold") {
        hdr_gold_step_info()
    } else {
        hdr_plain_step_info()
    };
    let _: Value = ctx
        .execute_activity(&step, input)
        .await
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Answers the `tier` query with its `tier` header, then waits for `go`.
#[workflow]
async fn hdr_query(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let tier = ctx.header("tier").map(str::to_owned);
    ctx.register_query("tier", move || json!(tier));
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

fn app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![hdr_echo, hdr_debounced, hdr_branch, hdr_query])
                .activities(activities![hdr_gold_step, hdr_plain_step])
                .api("/harvest"),
        )
        .build()
}

/// One answer: the status and the JSON body.
#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

async fn get(client: &TestClient, path: &str) -> Answer {
    let response = client.get(&format!("/harvest{path}")).send().await;
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Answer {
    let response = client
        .post(&format!("/harvest{path}"))
        .header("x-harvest-actor", "ops@example.com")
        .json(body)
        .send()
        .await;
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

fn handle(client: &TestClient) -> HarvestSqlite {
    client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle")
        .as_ref()
        .clone()
}

/// The `tier: gold` header map of each start.
fn gold() -> Value {
    json!({ "tier": "gold" })
}

/// Start `workflow` with the gold headers, and return the execution id.
async fn start_gold(client: &TestClient, workflow: &str) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "input": {}, "context_headers": gold() }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// Wait until `exec` completes, and return its output.
async fn output(client: &TestClient, exec: &str) -> Value {
    let handle = handle(client);
    let id = exec.parse().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let result = handle.result(id).await.unwrap();
        if let Some(output) = result.output {
            return output;
        }
        assert!(Instant::now() < deadline, "timed out: {result:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Start `hdr_branch` with the gold headers, and wait until it parks on
/// `go` after its step.
async fn parked_gold(client: &TestClient) -> String {
    let exec = start_gold(client, "hdr_branch").await;
    let handle = handle(client);
    let id = exec.parse().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let events = handle.history(id).await.unwrap();
        let text = serde_json::to_string(&events).unwrap();
        if text.contains("ActivityCompleted") {
            return exec;
        }
        assert!(Instant::now() < deadline, "timed out: {text}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Send `go` to `exec`, and wait until it completes.
async fn release(client: &TestClient, exec: &str) {
    let go = post(client, &format!("/workflows/{exec}/signal/go"), &json!(1)).await;
    assert_eq!(go.status, 202, "{go:?}");
    output(client, exec).await;
}

/// The `tier` header of an export document.
fn exported_tier(document: &Value) -> &Value {
    &document["context_headers"]["tier"]
}

/// Replay an exported document of a parked run on the core, as the
/// determinism gate does. The run waits for `go`, so the replay takes the
/// in-flight path of the canary.
async fn assert_document_replays(document: &Value) {
    let snapshot: HistorySnapshot =
        serde_json::from_value(document.clone()).expect("the document parses as a snapshot");
    assert_eq!(
        snapshot
            .context_headers
            .as_ref()
            .and_then(|headers| headers.get("tier"))
            .map(String::as_str),
        Some("gold"),
        "a header branch replays against an empty map otherwise"
    );
    let report = WorkflowReplayer::new()
        .register(vec![hdr_branch_info()])
        .replay_canary_snapshot(snapshot)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Mirrors `context_headers_and_priority_round_trip_on_immediate_start`.
#[tokio::test(flavor = "multi_thread")]
async fn context_headers_round_trip_on_immediate_start() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let exec = start_gold(&client, "hdr_echo").await;

    assert_eq!(output(&client, &exec).await, json!({ "tier": "gold" }));
}

/// Mirrors `context_headers_and_priority_round_trip_on_deferred_start`. A
/// debounce holds the start, so the headers wait in the held row.
#[tokio::test(flavor = "multi_thread")]
async fn context_headers_round_trip_on_deferred_start() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let held = post(
        &client,
        "/workflows/hdr_debounced/start",
        &json!({ "input": { "k": "a" }, "context_headers": gold() }),
    )
    .await;
    assert_eq!(held.status, 202, "{held:?}");
    let workflow_id = held.body["workflow_id"].as_str().unwrap().to_owned();

    let handle = handle(&client);
    let deadline = Instant::now() + Duration::from_secs(10);
    let exec = loop {
        if let Ok(exec) = handle.resolve_by_id("hdr_debounced", &workflow_id).await {
            break exec;
        }
        assert!(Instant::now() < deadline, "the debounce never fired");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(
        output(&client, &exec.to_string()).await,
        json!({ "tier": "gold" }),
        "the headers survive the hold and the fire"
    );
}

/// Mirrors the `context_headers` item field of the Postgres batch start.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_start_item_keeps_its_context_headers() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let started = post(
        &client,
        "/workflows/batch_start",
        &json!({
            "atomic": false,
            "items": [{
                "workflow_name": "hdr_echo",
                "workflow_id": "b-1",
                "input": {},
                "context_headers": gold(),
            }],
        }),
    )
    .await;
    assert_eq!(started.status, 200, "{started:?}");
    let results = started.body["results"].as_array().unwrap();
    assert_eq!(results[0]["status"], "started", "{started:?}");
    let exec = results[0]["execution_id"].as_str().unwrap();

    assert_eq!(output(&client, exec).await, json!({ "tier": "gold" }));
}

/// The single-run export carries the headers, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_history_export_carries_the_context_headers() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = parked_gold(&client).await;

    let export = get(
        &client,
        &format!("/workflows/{exec}/history/export?payload_policy=full"),
    )
    .await;
    assert_eq!(export.status, 200, "{export:?}");
    assert_eq!(exported_tier(&export.body), "gold", "{export:?}");
    assert_document_replays(&export.body).await;

    let batch = get(
        &client,
        "/admin/history/exports?workflow_name=hdr_branch&payload_policy=full",
    )
    .await;
    assert_eq!(batch.status, 200, "{batch:?}");
    let document = &batch.body["exports"][0];
    assert_eq!(exported_tier(document), "gold", "{batch:?}");
    assert_document_replays(document).await;
    release(&client, &exec).await;
}

/// Mirrors `exported_fixture_carries_context_headers_for_replay`.
#[tokio::test(flavor = "multi_thread")]
async fn exported_fixture_carries_context_headers_for_replay() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = parked_gold(&client).await;

    let sample = get(&client, "/admin/history/export-sample?payload_policy=full").await;
    assert_eq!(sample.status, 200, "{sample:?}");
    let export = &sample.body["exports"].as_array().expect("exports")[0];
    assert_eq!(
        exported_tier(export),
        "gold",
        "the fixture carries the headers the live run saw: {export}"
    );
    assert_document_replays(export).await;
    release(&client, &exec).await;
}

/// The replay canary replays a run with its headers, as on Postgres. A
/// replay with no headers takes the other step and fails.
#[tokio::test(flavor = "multi_thread")]
async fn the_replay_canary_replays_with_the_context_headers() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = parked_gold(&client).await;

    let report = post(
        &client,
        "/admin/workflows/replay-canary",
        &json!({ "sample_size": 10 }),
    )
    .await;
    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["verdict"], "pass", "{report:?}");
    assert_eq!(report.body["replay_succeeded"], 1, "{report:?}");
    release(&client, &exec).await;
}

/// The replay diagnosis replays a run with its headers, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_replay_diagnosis_replays_with_the_context_headers() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = parked_gold(&client).await;

    let diagnosis = post(
        &client,
        &format!("/workflows/{exec}/replay-diagnosis"),
        &json!({}),
    )
    .await;
    assert_eq!(diagnosis.status, 200, "{diagnosis:?}");
    assert_eq!(diagnosis.body["diagnosis"], "clean", "{diagnosis:?}");
    release(&client, &exec).await;
}

/// The awaitables report replays a run with its headers, as on Postgres. A
/// replay with no headers takes the other step and degrades the report.
#[tokio::test(flavor = "multi_thread")]
async fn the_awaitables_replay_reads_the_context_headers() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = parked_gold(&client).await;

    let report = get(&client, &format!("/workflows/{exec}/awaitables")).await;
    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["wait_set"], "replayed", "{report:?}");
    assert_eq!(report.body["awaitables"][0]["kind"], "signal", "{report:?}");
    assert_eq!(report.body["awaitables"][0]["name"], "go", "{report:?}");
    release(&client, &exec).await;
}

/// A query replays the run with its headers, as on Postgres. The handler
/// reads its header.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_replays_with_the_context_headers() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start_gold(&client, "hdr_query").await;

    let deadline = Instant::now() + Duration::from_secs(10);
    let answer = loop {
        let answer = get(&client, &format!("/workflows/{exec}/query/tier")).await;
        if answer.status == 200 {
            break answer;
        }
        assert!(Instant::now() < deadline, "timed out: {answer:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(answer.body, json!("gold"), "{answer:?}");
    release(&client, &exec).await;
}
