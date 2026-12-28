//! The queue of a run started through the plugin on SQLite.
//!
//! Each Postgres start surface takes a queue: the start route, the
//! signal-with-start route, the update-with-start route, a webhook and a
//! connector binding. The SQLite build takes each one, and the run reports
//! it from `ctx.queue_name()`. A request with no queue runs on `default`.

// The `#[webhook]` macro fixes the mapper signature: an owned event and a
// `Result`, as in `webhook_receiver_integration.rs`.
#![allow(clippy::needless_pass_by_value, clippy::unnecessary_wraps)]
// The `#[workflow]` and `#[update]` macros read the unused input through
// their expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::connector::{
    IdempotencyMode, MappedMessage, MappingError, MessageCtx, MockSource, SourceBinding,
};
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::security::hmac_sha256_hex;
use autumn_web::test::{TestApp, TestClient};
use autumn_web::webhook::{WebhookConfig, WebhookEndpointConfig};
use serde_json::{Value, json};

const SECRET: &str = "test-webhook-secret-at-least-16-bytes";

/// Returns the queue of its run.
#[workflow]
async fn queue_report(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    Ok(ctx.queue_name().to_owned())
}

/// Waits for `go`, then returns the queue of its run.
#[workflow]
async fn queue_wait(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(ctx.queue_name().to_owned())
}

/// Accepts an update, so a run of `queue_wait` can start through
/// update-with-start.
#[update(workflow = "queue_wait")]
async fn poke(_ctx: &WorkflowContext, _req: Value) -> Result<bool, String> {
    Ok(true)
}

#[derive(serde::Deserialize)]
struct OrderEvent {
    order_id: String,
}

#[webhook(path = "/hooks/queued", starts = "queue_report", queue = "fast")]
fn map_queued(_ctx: &WebhookCtx, evt: OrderEvent) -> Result<WorkflowId, String> {
    Ok(WorkflowId::new(evt.order_id))
}

fn base() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![queue_report, queue_wait])
        .updates(updates![poke])
        .api("/harvest")
}

fn app(dir: &Path, plugin: HarvestPlugin) -> TestClient {
    let mut config = super::config(dir);
    config.security.webhooks = WebhookConfig {
        endpoints: vec![
            WebhookEndpointConfig::generic("queued", "/hooks/queued", SECRET)
                .without_replay_protection(),
        ],
        ..Default::default()
    };
    TestApp::new()
        .config(config)
        .profile("dev")
        .plugin(plugin)
        .build()
}

/// Poll the run `exec` until it completes, and return its output.
async fn output_of(client: &TestClient, exec: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let body: Value = client
            .get(&format!("/harvest/workflows/{exec}"))
            .send()
            .await
            .json();
        if body["execution"]["state"] == "COMPLETED" {
            return body["execution"]["output"].clone();
        }
        assert!(Instant::now() < deadline, "{exec} never completes: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Replay the history of `exec` on the core `WorkflowReplayer`.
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
        .updates(updates![poke])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// The only run of `workflow`, once it exists.
async fn only_run(client: &TestClient, workflow: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let body: Value = client
            .get(&format!("/harvest/workflows?workflow_name={workflow}"))
            .send()
            .await
            .json();
        if let Some(id) = body
            .as_array()
            .and_then(|runs| runs.first())
            .map(|r| &r["id"])
        {
            return id.as_str().unwrap().to_owned();
        }
        assert!(Instant::now() < deadline, "no run of {workflow}: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn order_mapper(ctx: &MessageCtx) -> Result<MappedMessage, MappingError> {
    let payload: Value = serde_json::from_slice(&ctx.raw_body)
        .map_err(|e| MappingError::Deserialize(e.to_string()))?;
    let order_id = payload
        .get("order_id")
        .and_then(Value::as_str)
        .ok_or_else(|| MappingError::Rejected("missing order_id".to_string()))?
        .to_owned();
    Ok(MappedMessage {
        workflow_id: WorkflowId::new(order_id.clone()),
        payload: Value::String(order_id),
    })
}

/// A webhook queue and a connector queue reach the run they start, as the
/// Postgres receiver and dispatcher put them in the start request.
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_queue_and_a_connector_queue_reach_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let source = Arc::new(MockSource::new("orders"));
    let binding = SourceBinding::starts("orders", "orders", "queue_wait")
        .map_raw(order_mapper)
        .idempotency_mode(IdempotencyMode::WorkflowId)
        .queue("ingest");
    let client = app(
        dir.path(),
        base()
            .webhooks(webhooks![map_queued])
            .connector(binding, Arc::clone(&source) as _),
    );

    let bytes = serde_json::to_vec(&json!({ "order_id": "o-1" })).unwrap();
    let signature = format!("sha256={}", hmac_sha256_hex(SECRET.as_bytes(), &bytes));
    let response = client
        .post("/hooks/queued")
        .header("X-Webhook-Signature", &signature)
        .header("X-Webhook-Delivery", "dlv-1")
        .body(bytes)
        .send()
        .await;
    response.assert_status(202);
    let accepted: Value = response.json();
    let exec = accepted["workflow_exec_id"].as_str().unwrap().to_owned();
    assert_eq!(output_of(&client, &exec).await, json!("fast"));
    assert_replays(&client, &exec, queue_report_info()).await;

    source.push_kafka(0, 1, br#"{"order_id":"o-2"}"#);
    let exec = only_run(&client, "queue_wait").await;
    client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&json!({}))
        .send()
        .await
        .assert_success();
    assert_eq!(output_of(&client, &exec).await, json!("ingest"));
    assert_replays(&client, &exec, queue_wait_info()).await;
}

/// The start route stores the queue of its body. A body with no queue
/// runs on `default`, as on Postgres with no worker queue.
#[tokio::test(flavor = "multi_thread")]
async fn the_start_route_takes_a_queue() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), base());
    for (body, want) in [
        (json!({ "input": {}, "queue": "fast" }), "fast"),
        (json!({ "input": {} }), "default"),
    ] {
        let response = client
            .post("/harvest/workflows/queue_report/start")
            .json(&body)
            .send()
            .await;
        response.assert_status(201);
        let started: Value = response.json();
        let exec = started["execution_id"].as_str().unwrap().to_owned();
        assert_eq!(output_of(&client, &exec).await, json!(want), "{body}");
        assert_replays(&client, &exec, queue_report_info()).await;
    }
}

/// The signal-with-start and update-with-start routes store the queue of a
/// fresh run.
#[tokio::test(flavor = "multi_thread")]
async fn the_with_start_routes_take_a_queue() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), base());

    let response = client
        .post("/harvest/workflows/queue_wait/update-with-start")
        .json(&json!({
            "workflow_id": "uws-1",
            "update_name": "poke",
            "update_args": {},
            "queue": "bulk",
        }))
        .send()
        .await;
    response.assert_status(201);
    let answer: Value = response.json();
    let exec = answer["execution_id"].as_str().unwrap().to_owned();
    client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&json!({}))
        .send()
        .await
        .assert_success();
    assert_eq!(output_of(&client, &exec).await, json!("bulk"));
    assert_replays(&client, &exec, queue_wait_info()).await;

    let response = client
        .post("/harvest/workflows/queue_wait/signal-with-start")
        .json(&json!({
            "workflow_id": "sws-1",
            "signal_name": "go",
            "signal_payload": {},
            "queue": "rush",
        }))
        .send()
        .await;
    response.assert_success();
    let answer: Value = response.json();
    let exec = answer["execution_id"].as_str().unwrap().to_owned();
    assert_eq!(output_of(&client, &exec).await, json!("rush"));
    assert_replays(&client, &exec, queue_wait_info()).await;
}
