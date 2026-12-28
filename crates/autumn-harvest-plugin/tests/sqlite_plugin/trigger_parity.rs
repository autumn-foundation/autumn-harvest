//! MCP tools and tasks, webhooks and connectors on SQLite (issue #2471).
//!
//! Each surface starts its runs through the `HarvestSqlite` handle. Each
//! test boots a real app on a temp directory, with no Postgres.

// The `#[webhook]` macro fixes the mapper signature: an owned event and a
// `Result`, as in `webhook_receiver_integration.rs`.
#![allow(clippy::needless_pass_by_value, clippy::unnecessary_wraps)]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::connector::{
    IdempotencyMode, MappedMessage, MappingError, MessageCtx, MockSource, SourceBinding,
};
use autumn_harvest_plugin::mcp_tasks::{
    CLIENT_CAPABILITIES_META, PAYLOAD_FIELD, START_KEY_META, TASKS_EXTENSION,
};
use autumn_web::security::hmac_sha256_hex;
use autumn_web::test::{TestApp, TestClient};
use autumn_web::webhook::{WebhookConfig, WebhookEndpointConfig};
use serde_json::{Value, json};

const SECRET: &str = "test-webhook-secret-at-least-16-bytes";

/// The text of `value`: a string, or the `field` of an event object. A
/// webhook passes the whole event as the input, as on Postgres.
fn text_of(value: &Value, field: &str) -> String {
    value
        .as_str()
        .or_else(|| value[field].as_str())
        .unwrap_or_default()
        .to_owned()
}

#[workflow(mcp, description = "Echoes an order id")]
async fn order_flow(_ctx: &WorkflowContext, order: Value) -> Result<String, String> {
    Ok(text_of(&order, "order_id"))
}

#[workflow(mcp, description = "Waits for one approval")]
async fn approval_flow(ctx: &WorkflowContext, request: Value) -> Result<String, String> {
    let approval: Value = ctx
        .wait_for_signal("approval")
        .await
        .map_err(|e| e.to_string())?;
    Ok(format!(
        "{}:{}",
        text_of(&request, "id"),
        text_of(&approval, "decision")
    ))
}

/// The name of the agent approval wait of `reserved_wait_flow`.
const RESERVED_WAIT: &str = "tool_approval:0:0:c1";

/// Parks on a wait in a reserved signal namespace, as a gated agent call
/// does (issue #2972).
#[workflow(mcp)]
async fn reserved_wait_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx.wait_for_signal(RESERVED_WAIT).await;
    Ok(input)
}

#[derive(serde::Deserialize, serde::Serialize)]
struct Bump {
    by: i64,
}

#[update(workflow = "approval_flow", mcp)]
async fn bump(_ctx: &WorkflowContext, req: Bump) -> Result<i64, String> {
    Ok(req.by + 1)
}

#[derive(serde::Deserialize)]
struct OrderEvent {
    order_id: String,
}

#[webhook(path = "/hooks/orders", starts = "order_flow")]
fn map_order(_ctx: &WebhookCtx, evt: OrderEvent) -> Result<WorkflowId, String> {
    Ok(WorkflowId::new(format!("order-{}", evt.order_id)))
}

#[webhook(
    path = "/hooks/approvals",
    signals = "approval_flow",
    signal_name = "approval"
)]
fn map_approval(_ctx: &WebhookCtx, _evt: Value) -> Result<WorkflowId, String> {
    Ok(WorkflowId::new("approval-shared"))
}

fn sign(body: &[u8]) -> String {
    format!("sha256={}", hmac_sha256_hex(SECRET.as_bytes(), body))
}

fn hook_config(dir: &Path) -> autumn_web::config::AutumnConfig {
    let mut config = super::config(dir);
    config.security.webhooks = WebhookConfig {
        endpoints: vec![
            WebhookEndpointConfig::generic("orders", "/hooks/orders", SECRET)
                .without_replay_protection(),
            WebhookEndpointConfig::generic("approvals", "/hooks/approvals", SECRET)
                .without_replay_protection(),
        ],
        ..Default::default()
    };
    config
}

fn base() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![order_flow, approval_flow, reserved_wait_flow])
        .updates(updates![bump])
        .api("/harvest")
}

/// Poll `path` until `done` accepts the body, or fail after 15 s.
async fn eventually(client: &TestClient, path: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let response = client.get(path).send().await;
        let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        if response.status.is_success() && done(&body) {
            return body;
        }
        assert!(Instant::now() < deadline, "timed out on {path}: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn runs_of(client: &TestClient, workflow: &str) -> Vec<Value> {
    let body: Value = client
        .get(&format!("/harvest/workflows?workflow_name={workflow}"))
        .send()
        .await
        .json();
    body.as_array().cloned().unwrap_or_default()
}

async fn post_hook(client: &TestClient, path: &str, delivery: &str, body: &Value) -> TestResponse {
    let bytes = serde_json::to_vec(body).unwrap();
    client
        .post(path)
        .header("X-Webhook-Signature", &sign(&bytes))
        .header("X-Webhook-Delivery", delivery)
        .body(bytes)
        .send()
        .await
}

type TestResponse = autumn_web::test::TestResponse;

// ── Webhooks ─────────────────────────────────────────────────────────────────

/// A webhook start goes through the handle. A redelivery attaches to the
/// same run, and each dispatch writes one audit row to the Harvest file.
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_starts_a_run_once_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(hook_config(dir.path()))
        .profile("dev")
        .plugin(base().webhooks(webhooks![map_order, map_approval]))
        .build();

    let event = json!({ "id": "dlv-1", "order_id": "o-42" });
    let first = post_hook(&client, "/hooks/orders", "dlv-1", &event).await;
    first.assert_status(202);
    let first: Value = first.json();
    assert_eq!(first["status"], "accepted");
    assert_eq!(first["workflow_id"], "order-o-42");
    let exec = first["workflow_exec_id"].as_str().unwrap().to_owned();

    let done = eventually(&client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await;
    assert_eq!(done["execution"]["output"], "o-42");

    // `allow_duplicate` returns the run of the key in any state, as on
    // Postgres. So a redelivery after the end starts no second run.
    let again = post_hook(&client, "/hooks/orders", "dlv-1", &event).await;
    again.assert_status(200);
    let again: Value = again.json();
    assert_eq!(again["status"], "idempotent_replay");
    assert_eq!(again["workflow_exec_id"], exec);
    assert_eq!(runs_of(&client, "order_flow").await.len(), 1);

    let audit: Value = client.get("/harvest/admin/audit").send().await.json();
    let rows = audit.as_array().map_or(0, |rows| {
        rows.iter()
            .filter(|row| row["operation"] == "webhook.trigger")
            .count()
    });
    assert_eq!(rows, 2, "each dispatch writes one audit row: {audit}");
}

/// A signal-with-start webhook dedupes a redelivery on its delivery id.
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_signal_with_start_dedupes_a_redelivery() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(hook_config(dir.path()))
        .profile("dev")
        .plugin(base().webhooks(webhooks![map_order, map_approval]))
        .build();

    let event = json!({ "id": "dlv-a", "decision": "yes" });
    let first = post_hook(&client, "/hooks/approvals", "dlv-a", &event).await;
    first.assert_status(202);
    let first: Value = first.json();
    let exec = first["workflow_exec_id"].as_str().unwrap().to_owned();
    let again = post_hook(&client, "/hooks/approvals", "dlv-a", &event).await;
    again.assert_status(200);
    let again: Value = again.json();
    assert_eq!(again["status"], "idempotent_replay");
    assert_eq!(again["workflow_exec_id"], exec);

    let done = eventually(&client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await;
    assert!(
        done["execution"]["output"]
            .as_str()
            .is_some_and(|out| out == "dlv-a:yes"),
        "{done}"
    );
    assert_eq!(runs_of(&client, "approval_flow").await.len(), 1);
}

// ── Connectors ───────────────────────────────────────────────────────────────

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

/// A connector start goes through the handle. A redelivery starts no
/// second run. A poison message lands in the Harvest file and is acked.
#[tokio::test(flavor = "multi_thread")]
async fn a_connector_starts_runs_and_dead_letters_a_poison_message() {
    let dir = tempfile::tempdir().unwrap();
    let source = Arc::new(MockSource::new("orders"));
    let binding = SourceBinding::starts("orders", "orders", "order_flow")
        .map_raw(order_mapper)
        .idempotency_mode(IdempotencyMode::WorkflowId)
        .poison_threshold(1);
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(base().connector(binding, Arc::clone(&source) as _))
        .build();

    source.push_kafka(0, 1, br#"{"order_id":"o-1"}"#);
    let deadline = Instant::now() + Duration::from_secs(15);
    while source.acked().is_empty() {
        assert!(Instant::now() < deadline, "the message is never acked");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    eventually(
        &client,
        "/harvest/workflows?workflow_name=order_flow",
        |body| {
            body.as_array()
                .is_some_and(|runs| runs.len() == 1 && runs[0]["state"] == "COMPLETED")
        },
    )
    .await;
    // A redelivery of a finished run starts no second run.
    source.push_kafka(0, 1, br#"{"order_id":"o-1"}"#);
    let deadline = Instant::now() + Duration::from_secs(15);
    while source.acked().len() < 2 {
        assert!(Instant::now() < deadline, "the redelivery is never acked");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(runs_of(&client, "order_flow").await.len(), 1);

    source.push_kafka(0, 2, b"not json");
    let deadline = Instant::now() + Duration::from_secs(15);
    while source.acked().len() < 3 {
        assert!(
            Instant::now() < deadline,
            "the poison message is never acked"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let store =
        autumn_harvest_sqlite::SqliteAuthStore::open(dir.path().join("app.harvest.db")).unwrap();
    let keys = store.dead_letter_keys().unwrap();
    assert_eq!(keys.len(), 1, "{keys:?}");
    assert_eq!(runs_of(&client, "order_flow").await.len(), 1);
}

/// A signal-with-start binding signals one run, and dedupes a redelivery.
#[tokio::test(flavor = "multi_thread")]
async fn a_connector_signal_with_start_dedupes_a_redelivery() {
    let dir = tempfile::tempdir().unwrap();
    let source = Arc::new(MockSource::new("approvals"));
    let binding =
        SourceBinding::signals_with_start("approvals", "approvals", "approval_flow", "approval")
            .map_raw(|ctx: &MessageCtx| {
                let payload: Value = serde_json::from_slice(&ctx.raw_body)
                    .map_err(|e| MappingError::Deserialize(e.to_string()))?;
                Ok(MappedMessage {
                    workflow_id: WorkflowId::new("approval-1"),
                    payload,
                })
            });
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(base().connector(binding, Arc::clone(&source) as _))
        .build();

    for _ in 0..2 {
        source.push_kafka(0, 7, br#"{"decision":"go"}"#);
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    while source.acked().len() < 2 {
        assert!(Instant::now() < deadline, "the messages are never acked");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let runs = eventually(
        &client,
        "/harvest/workflows?workflow_name=approval_flow",
        |body| {
            body.as_array()
                .is_some_and(|runs| runs.len() == 1 && runs[0]["state"] == "COMPLETED")
        },
    )
    .await;
    let exec = runs[0]["id"].as_str().unwrap().to_owned();
    let history: Value = client
        .get(&format!("/harvest/workflows/{exec}/history"))
        .send()
        .await
        .json();
    let signals = history.to_string().matches("SignalReceived").count();
    assert_eq!(signals, 1, "one signal for two deliveries: {history}");
}

// ── Audit rows of the delegated routes ───────────────────────────────────────
//
// On Postgres a webhook or connector calls the start or the
// signal-with-start route, and that route writes its own row. These tests
// check the same rows on SQLite: the action, status, target, route, shard
// and key, and the actor of the trigger.

/// The route of a start row.
const START_ROUTE: &str = "POST /workflows/{workflow_name}/start";

/// The route of a signal-with-start row.
const SWS_ROUTE: &str = "POST /workflows/{workflow_name}/signal-with-start";

/// The audit rows of `operation`, oldest first.
async fn rows_of(client: &TestClient, operation: &str) -> Vec<Value> {
    let response = client
        .get(&format!("/harvest/admin/audit?operation={operation}"))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    let mut rows = body.as_array().cloned().expect("audit rows");
    rows.reverse();
    rows
}

/// Check that `row` is a succeeded row of `route` on `exec`, on shard 0,
/// with `key`.
fn check_delegated(row: &Value, route: &str, exec: &str, key: Option<&str>) {
    assert_eq!(row["status"], "succeeded", "{row}");
    assert_eq!(row["route_or_command"], route, "{row}");
    assert_eq!(row["target_type"], "workflow", "{row}");
    assert_eq!(row["target_id"], exec, "{row}");
    assert_eq!(row["shard_id"], 0, "{row}");
    assert_eq!(row["idempotency_key"], json!(key), "{row}");
    assert_eq!(row["error_summary"], Value::Null, "{row}");
    assert_eq!(row["source"], "api", "{row}");
}

/// A webhook start writes the row of the start route on its run, with the
/// actor of the dispatch row. A redelivery attaches and writes another.
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_start_writes_the_start_route_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(hook_config(dir.path()))
        .profile("dev")
        .plugin(base().webhooks(webhooks![map_order, map_approval]))
        .build();

    let event = json!({ "id": "dlv-audit", "order_id": "o-audit" });
    let first = post_hook(&client, "/hooks/orders", "dlv-audit", &event).await;
    first.assert_status(202);
    let first: Value = first.json();
    let exec = first["workflow_exec_id"].as_str().unwrap().to_owned();
    let again = post_hook(&client, "/hooks/orders", "dlv-audit", &event).await;
    again.assert_status(200);

    let rows = rows_of(&client, "workflow.start").await;
    assert_eq!(rows.len(), 2, "one row for each dispatch: {rows:?}");
    for row in &rows {
        check_delegated(row, START_ROUTE, &exec, None);
    }
    let dispatch = rows_of(&client, "webhook.trigger").await;
    assert_eq!(rows[0]["actor"], dispatch[0]["actor"], "{dispatch:?}");
}

/// A webhook signal-with-start writes the row of its route, with the
/// namespaced delivery key.
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_signal_with_start_writes_its_route_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(hook_config(dir.path()))
        .profile("dev")
        .plugin(base().webhooks(webhooks![map_order, map_approval]))
        .build();

    let event = json!({ "id": "dlv-sws", "decision": "yes" });
    let first = post_hook(&client, "/hooks/approvals", "dlv-sws", &event).await;
    first.assert_status(202);
    let first: Value = first.json();
    let exec = first["workflow_exec_id"].as_str().unwrap().to_owned();

    let rows = rows_of(&client, "workflow.signal_with_start").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    check_delegated(
        &rows[0],
        SWS_ROUTE,
        &exec,
        Some("/hooks/approvals:approval:dlv-sws"),
    );
}

/// A connector start and a connector signal-with-start each write the row
/// of their route.
#[tokio::test(flavor = "multi_thread")]
async fn a_connector_call_writes_its_route_row() {
    let dir = tempfile::tempdir().unwrap();
    let orders = Arc::new(MockSource::new("orders"));
    let approvals = Arc::new(MockSource::new("approvals"));
    let starts = SourceBinding::starts("orders", "orders", "order_flow")
        .map_raw(order_mapper)
        .idempotency_mode(IdempotencyMode::WorkflowId);
    let signals =
        SourceBinding::signals_with_start("approvals", "approvals", "approval_flow", "approval")
            .map_raw(|ctx: &MessageCtx| {
                let payload: Value = serde_json::from_slice(&ctx.raw_body)
                    .map_err(|e| MappingError::Deserialize(e.to_string()))?;
                Ok(MappedMessage {
                    workflow_id: WorkflowId::new("approval-audit"),
                    payload,
                })
            });
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(
            base()
                .connector(starts, Arc::clone(&orders) as _)
                .connector(signals, Arc::clone(&approvals) as _),
        )
        .build();

    orders.push_kafka(0, 5, br#"{"order_id":"o-conn"}"#);
    let exec = the_run_after_acks(&client, &orders, "order_flow", 1).await;
    let rows = rows_of(&client, "workflow.start").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    check_delegated(&rows[0], START_ROUTE, &exec, None);

    approvals.push_kafka(1, 9, br#"{"decision":"go"}"#);
    let exec = the_run_after_acks(&client, &approvals, "approval_flow", 1).await;
    let rows = rows_of(&client, "workflow.signal_with_start").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let key = rows[0]["idempotency_key"].as_str().map(str::to_owned);
    assert!(key.is_some(), "the row keeps the derived key: {rows:?}");
    check_delegated(&rows[0], SWS_ROUTE, &exec, key.as_deref());
}

/// A webhook start whose start row fails answers `503`, as the Postgres
/// start route does. The run exists, and the dispatch row records the
/// failure.
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_start_whose_start_row_fails_answers_503() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(hook_config(dir.path()))
        .profile("dev")
        .plugin(base().webhooks(webhooks![map_order, map_approval]))
        .build();
    // The boot makes the audit table. A first delivery waits for the boot.
    let warm = json!({ "id": "dlv-warm", "order_id": "o-warm" });
    post_hook(&client, "/hooks/orders", "dlv-warm", &warm)
        .await
        .assert_status(202);
    let conn = rusqlite::Connection::open(dir.path().join("app.harvest.db")).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER refuse_start BEFORE INSERT ON harvest_audit_log \
         WHEN NEW.operation = 'workflow.start' AND NEW.status = 'succeeded' \
         BEGIN SELECT RAISE(ABORT, 'the audit insert is refused'); END;",
    )
    .unwrap();

    let event = json!({ "id": "dlv-503", "order_id": "o-503" });
    let refused = post_hook(&client, "/hooks/orders", "dlv-503", &event).await;
    refused.assert_status(503);
    let runs = runs_of(&client, "order_flow").await;
    assert!(
        runs.iter().any(|run| run["workflow_id"] == "order-o-503"),
        "the start took effect: {runs:?}"
    );
    let dispatch = rows_of(&client, "webhook.trigger").await;
    let last = dispatch.last().expect("a dispatch row");
    assert_eq!(last["status"], "failed", "{last}");
}

// ── Start provenance ─────────────────────────────────────────────────────────

/// The `start_source` and the `start_source_ref` of the run `exec`, as the
/// run describe reads them. A run with no reference has no ref field.
async fn provenance(client: &TestClient, exec: &str) -> (Value, Value) {
    let body: Value = client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await
        .json();
    let execution = &body["execution"];
    (
        execution["start_source"].clone(),
        execution
            .get("start_source_ref")
            .cloned()
            .unwrap_or(Value::Null),
    )
}

/// The one run of `workflow`, after `count` acked messages.
async fn the_run_after_acks(
    client: &TestClient,
    source: &MockSource,
    workflow: &str,
    count: usize,
) -> String {
    let deadline = Instant::now() + Duration::from_secs(15);
    while source.acked().len() < count {
        assert!(Instant::now() < deadline, "the message is never acked");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let runs = eventually(
        client,
        &format!("/harvest/workflows?workflow_name={workflow}"),
        |body| body.as_array().is_some_and(|runs| runs.len() == 1),
    )
    .await;
    runs[0]["id"].as_str().unwrap().to_owned()
}

/// Twin of `webhook_start_records_webhook_source`. A webhook start reads
/// `webhook`, with no reference, as the Postgres start of the receiver.
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_start_reads_the_webhook_source() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(hook_config(dir.path()))
        .profile("dev")
        .plugin(base().webhooks(webhooks![map_order, map_approval]))
        .build();

    let event = json!({ "id": "dlv-src", "order_id": "o-src" });
    let started = post_hook(&client, "/hooks/orders", "dlv-src", &event).await;
    started.assert_status(202);
    let exec = started.json::<Value>()["workflow_exec_id"]
        .as_str()
        .unwrap()
        .to_owned();

    assert_eq!(
        provenance(&client, &exec).await,
        (json!("webhook"), Value::Null)
    );
}

/// Twin of `webhook_signal_with_start_records_webhook_source`. A webhook
/// signal-with-start reads `webhook`. The reference is the namespaced
/// delivery key, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_signal_with_start_reads_the_webhook_source() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(hook_config(dir.path()))
        .profile("dev")
        .plugin(base().webhooks(webhooks![map_order, map_approval]))
        .build();

    let event = json!({ "id": "dlv-sws", "decision": "yes" });
    let started = post_hook(&client, "/hooks/approvals", "dlv-sws", &event).await;
    started.assert_status(202);
    let exec = started.json::<Value>()["workflow_exec_id"]
        .as_str()
        .unwrap()
        .to_owned();

    assert_eq!(
        provenance(&client, &exec).await,
        (json!("webhook"), json!("/hooks/approvals:approval:dlv-sws"))
    );
}

/// Twin of `a_broker_started_execution_records_broker_provenance`. A
/// connector start reads `broker`, and the reference is the rendered
/// coordinates of the message.
#[tokio::test(flavor = "multi_thread")]
async fn a_connector_start_reads_the_broker_source() {
    let dir = tempfile::tempdir().unwrap();
    let source = Arc::new(MockSource::new("orders"));
    let binding = SourceBinding::starts("orders", "orders", "order_flow")
        .map_raw(order_mapper)
        .idempotency_mode(IdempotencyMode::WorkflowId);
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(base().connector(binding, Arc::clone(&source) as _))
        .build();

    source.push_kafka(3, 91, br#"{"order_id":"o-src"}"#);
    let exec = the_run_after_acks(&client, &source, "order_flow", 1).await;

    assert_eq!(
        provenance(&client, &exec).await,
        (json!("broker"), json!("orders:3:91"))
    );
}

/// Twin of `a_broker_signal_with_start_records_broker_provenance`. A
/// connector signal-with-start reads `broker`. The reference is the
/// rendered coordinates, not the derived key, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_connector_signal_with_start_reads_the_broker_source() {
    let dir = tempfile::tempdir().unwrap();
    let source = Arc::new(MockSource::new("approvals"));
    let binding =
        SourceBinding::signals_with_start("approvals", "approvals", "approval_flow", "approval")
            .map_raw(|ctx: &MessageCtx| {
                let payload: Value = serde_json::from_slice(&ctx.raw_body)
                    .map_err(|e| MappingError::Deserialize(e.to_string()))?;
                Ok(MappedMessage {
                    workflow_id: WorkflowId::new("approval-src"),
                    payload,
                })
            });
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(base().connector(binding, Arc::clone(&source) as _))
        .build();

    source.push_kafka(2, 17, br#"{"decision":"go"}"#);
    let exec = the_run_after_acks(&client, &source, "approval_flow", 1).await;

    assert_eq!(
        provenance(&client, &exec).await,
        (json!("broker"), json!("approvals:2:17"))
    );
}

/// A mapper whose `workflow_id` differs on each call, as in
/// `connector_integration.rs`.
fn drifting_id_mapper(ctx: &MessageCtx) -> Result<MappedMessage, MappingError> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let payload: Value = serde_json::from_slice(&ctx.raw_body)
        .map_err(|e| MappingError::Deserialize(e.to_string()))?;
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    Ok(MappedMessage {
        workflow_id: WorkflowId::new(format!("drift-{n}")),
        payload,
    })
}

/// Twin of `broker_coordinate_dedupe_survives_a_mapper_whose_workflow_id_drifts`.
/// A `Starts` binding in `BrokerCoordinates` mode, the default, keys each
/// start on the broker coordinates. Three deliveries of one message start
/// one run, although the mapper gives three workflow ids.
#[tokio::test(flavor = "multi_thread")]
async fn a_coordinate_dedupe_survives_a_mapper_whose_workflow_id_drifts() {
    let dir = tempfile::tempdir().unwrap();
    let source = Arc::new(MockSource::new("orders"));
    let binding =
        SourceBinding::starts("orders", "orders", "order_flow").map_raw(drifting_id_mapper);
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(base().connector(binding, Arc::clone(&source) as _))
        .build();

    for acks in 1..=3 {
        source.push_kafka(0, 404, br#"{"order_id":"o-drift"}"#);
        let deadline = Instant::now() + Duration::from_secs(15);
        while source.acked().len() < acks {
            assert!(Instant::now() < deadline, "delivery {acks} is never acked");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    assert_eq!(
        runs_of(&client, "order_flow").await.len(),
        1,
        "the broker coordinates dedupe all three deliveries"
    );
}

// ── MCP tools ────────────────────────────────────────────────────────────────

fn mcp_app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(base().mcp_tools().mcp_tasks())
        .build()
}

const TOOLS: &str = "/harvest/mcp/workflows";

/// `start_`, `status`, `signal_`, `update_` and `watch` all reach the
/// SQLite file, with the Postgres bodies.
#[tokio::test(flavor = "multi_thread")]
async fn the_mcp_tools_drive_a_run_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let client = mcp_app(dir.path());

    let started = client
        .post(&format!("{TOOLS}/approval_flow/start"))
        .json(&json!("req-1"))
        .send()
        .await;
    started.assert_status(201);
    let exec = started.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let status = eventually(
        &client,
        &format!("{TOOLS}/approval_flow/{exec}/status"),
        |body| body["state"] == "RUNNING",
    )
    .await;
    assert_eq!(status["is_terminal"], false);
    assert_eq!(status["workflow_name"], "approval_flow");

    // Another workflow's tool cannot read this run.
    client
        .get(&format!("{TOOLS}/order_flow/{exec}/status"))
        .send()
        .await
        .assert_status(404);

    let updated = client
        .post(&format!("{TOOLS}/approval_flow/{exec}/update/bump"))
        .json(&json!({ "by": 2 }))
        .send()
        .await;
    updated.assert_ok();
    assert_eq!(updated.json::<Value>()["output"], 3);

    let signalled = client
        .post(&format!("{TOOLS}/approval_flow/{exec}/signal/approval"))
        .json(&json!({ "decision": "ok" }))
        .send()
        .await;
    signalled.assert_status(202);
    assert_eq!(signalled.json::<Value>()["signal_delivered"], true);

    let status = eventually(
        &client,
        &format!("{TOOLS}/approval_flow/{exec}/status"),
        |body| body["state"] == "COMPLETED",
    )
    .await;
    assert_eq!(status["output"], "req-1:ok");

    let watch = client
        .get(&format!("{TOOLS}/approval_flow/{exec}/watch"))
        .send()
        .await;
    watch.assert_ok();
    let text = String::from_utf8_lossy(&watch.body).into_owned();
    assert!(text.contains("event: result"), "{text}");
    assert!(text.contains("COMPLETED"), "{text}");
}

// ── MCP tasks ────────────────────────────────────────────────────────────────

const TASKS: &str = "/harvest/mcp/tasks";

fn declared() -> Value {
    json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        CLIENT_CAPABILITIES_META: {
            "extensions": {TASKS_EXTENSION: {}},
            "elicitation": {},
        },
    })
}

async fn rpc(client: &TestClient, method: &str, params: Value) -> Value {
    rpc_with(client, method, params, None).await
}

/// One task call, with `key` in the `Idempotency-Key` header when set.
async fn rpc_with(client: &TestClient, method: &str, params: Value, key: Option<&str>) -> Value {
    let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
    let name_key = if method == "tools/call" {
        "name"
    } else {
        "taskId"
    };
    let mut request = client
        .post(TASKS)
        .header("mcp-protocol-version", "2026-07-28")
        .header("mcp-method", method);
    if let Some(name) = body["params"][name_key].as_str() {
        request = request.header("mcp-name", name);
    }
    if let Some(key) = key {
        request = request.header("Idempotency-Key", key);
    }
    let out: Value = request.json(&body).send().await.json();
    assert!(out.get("error").is_none(), "{method}: {out}");
    out["result"].clone()
}

async fn get_task(client: &TestClient, task_id: &str) -> Value {
    rpc(
        client,
        "tasks/get",
        json!({ "taskId": task_id, "_meta": declared() }),
    )
    .await
}

async fn task_until(client: &TestClient, task_id: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let task = get_task(client, task_id).await;
        if done(&task) {
            return task;
        }
        assert!(Instant::now() < deadline, "task never reached it: {task}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A task starts through the handle, asks for its signal, takes the answer
/// and completes. A second task is cancelled.
#[tokio::test(flavor = "multi_thread")]
async fn an_mcp_task_asks_for_input_and_completes_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let client = mcp_app(dir.path());

    let created = rpc(
        &client,
        "tools/call",
        json!({
            "name": "start_approval_flow",
            "arguments": { "body": "req-7" },
            "_meta": declared(),
        }),
    )
    .await;
    assert_eq!(created["resultType"], "task", "{created}");
    let task_id = created["taskId"].as_str().unwrap().to_owned();

    let waiting = task_until(&client, &task_id, |task| task["status"] == "input_required").await;
    let requests = waiting["inputRequests"].as_object().expect("inputRequests");
    assert_eq!(requests.len(), 1, "{waiting}");
    let key = requests.keys().next().unwrap().clone();

    let answer = json!({ PAYLOAD_FIELD: json!({ "decision": "yes" }).to_string() });
    rpc(
        &client,
        "tasks/update",
        json!({
            "taskId": task_id,
            "inputResponses": { key: { "action": "accept", "content": answer } },
            "_meta": declared(),
        }),
    )
    .await;
    let done = task_until(&client, &task_id, |task| task["status"] == "completed").await;
    assert!(done.to_string().contains("req-7"), "{done}");

    let second = rpc(
        &client,
        "tools/call",
        json!({
            "name": "start_approval_flow",
            "arguments": { "body": "req-8" },
            "_meta": declared(),
        }),
    )
    .await;
    let second_id = second["taskId"].as_str().unwrap().to_owned();
    rpc(
        &client,
        "tasks/cancel",
        json!({ "taskId": second_id, "_meta": declared() }),
    )
    .await;
    task_until(&client, &second_id, |task| task["status"] == "cancelled").await;
}

/// A retried task create with the same start key starts one execution.
/// The key can ride the `Idempotency-Key` header or the request `_meta`,
/// and the header wins. Twin of the Postgres test of that name.
#[tokio::test(flavor = "multi_thread")]
async fn a_retried_task_create_starts_one_execution() {
    let dir = tempfile::tempdir().unwrap();
    let client = mcp_app(dir.path());
    let call = json!({
        "name": "start_approval_flow",
        "arguments": { "body": "retry" },
        "_meta": declared(),
    });
    let create = |params: Value, key: Option<&'static str>| {
        let client = &client;
        async move { rpc_with(client, "tools/call", params, key).await }
    };

    let first = create(call.clone(), Some("create-1")).await;
    let retry = create(call.clone(), Some("create-1")).await;
    assert_eq!(first["resultType"], "task", "{first}");
    assert_eq!(first["taskId"], retry["taskId"]);
    assert_eq!(runs_of(&client, "approval_flow").await.len(), 1);

    let mut meta_call = call.clone();
    meta_call["_meta"][START_KEY_META] = json!("create-2");
    let first = create(meta_call.clone(), None).await;
    let retry = create(meta_call, None).await;
    assert_eq!(first["taskId"], retry["taskId"]);
    assert_eq!(runs_of(&client, "approval_flow").await.len(), 2);

    // A call with header `create-3` and `_meta` key `create-2` is a new task.
    let mut both = call.clone();
    both["_meta"][START_KEY_META] = json!("create-2");
    let header_wins = create(both, Some("create-3")).await;
    assert_ne!(header_wins["taskId"], first["taskId"]);
    assert_eq!(runs_of(&client, "approval_flow").await.len(), 3);

    // With no key, each call is a new task.
    let a = create(call.clone(), None).await;
    let b = create(call, None).await;
    assert_ne!(a["taskId"], b["taskId"]);
    assert_eq!(runs_of(&client, "approval_flow").await.len(), 5);
}

// ── Reserved signal namespaces (issue #2972) ─────────────────────────────────

/// The failed `workflow.signal` rows of the refusals on `route`, read from
/// the Harvest file.
fn refusal_rows(dir: &Path, route: &str) -> usize {
    autumn_harvest_sqlite::SqliteAuthStore::open(dir.join("app.harvest.db"))
        .unwrap()
        .list_audit(&autumn_harvest_sqlite::AuditFilter {
            operation: Some("workflow.signal".into()),
            status: Some("failed".into()),
            limit: 500,
            ..Default::default()
        })
        .unwrap()
        .into_iter()
        .filter(|row| {
            row.route_or_command == route
                && row.error_summary.as_deref() == Some("reserved_signal_namespace")
        })
        .count()
}

/// Start `reserved_wait_flow` through its tool and wait until it runs.
async fn start_reserved_wait(client: &TestClient) -> String {
    let started = client
        .post(&format!("{TOOLS}/reserved_wait_flow/start"))
        .json(&json!("r-1"))
        .send()
        .await;
    started.assert_status(201);
    let exec = started.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();
    eventually(
        client,
        &format!("{TOOLS}/reserved_wait_flow/{exec}/status"),
        |body| body["state"] == "RUNNING",
    )
    .await;
    exec
}

/// The history of `exec`: its event count and whether a signal landed.
async fn history_of(client: &TestClient, exec: &str) -> (i64, bool) {
    let history: Value = client
        .get(&format!("/harvest/workflows/{exec}/history"))
        .send()
        .await
        .json();
    let total = history["total_events"].as_i64().expect("total_events");
    (total, history.to_string().contains("SignalReceived"))
}

/// The MCP tool `signal_{wf}` and the SQLite signal route refuse each
/// reserved prefix with `403`, also when percent-encoded. The tool refuses
/// for an unknown handle too. Nothing lands, and each refusal writes one
/// failed audit row to the Harvest file.
#[tokio::test(flavor = "multi_thread")]
async fn the_signal_tool_and_route_refuse_a_reserved_name_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let client = mcp_app(dir.path());
    let exec = start_reserved_wait(&client).await;
    let unknown = uuid::Uuid::new_v4().to_string();

    let mut tool_refusals = 0;
    let mut route_refusals = 0;
    for prefix in autumn_harvest_agent::RESERVED_SIGNAL_PREFIXES {
        let name = format!("{prefix}0:0:c1");
        for target in [&exec, &unknown] {
            let response = client
                .post(&format!(
                    "{TOOLS}/reserved_wait_flow/{target}/signal/{name}"
                ))
                .json(&json!({ "verdict": "approve" }))
                .send()
                .await;
            response.assert_status(403);
            let body = response.json::<Value>();
            assert_eq!(body["error_code"], "reserved_signal_namespace", "{body}");
            assert_eq!(body["reserved_prefix"], prefix, "{body}");
            tool_refusals += 1;
        }
        let response = client
            .post(&format!("/harvest/workflows/{exec}/signal/{name}"))
            .json(&json!({ "verdict": "approve" }))
            .send()
            .await;
        response.assert_status(403);
        assert_eq!(
            response.json::<Value>()["error_code"],
            "reserved_signal_namespace"
        );
        route_refusals += 1;
    }
    let encoded = "tool_approval%3A0%3A0%3Ac1";
    client
        .post(&format!(
            "{TOOLS}/reserved_wait_flow/{exec}/signal/{encoded}"
        ))
        .json(&json!({}))
        .send()
        .await
        .assert_status(403);
    tool_refusals += 1;
    client
        .post(&format!("/harvest/workflows/{exec}/signal/{encoded}"))
        .json(&json!({}))
        .send()
        .await
        .assert_status(403);
    route_refusals += 1;

    // SQLite appends a staged signal at the next decision cycle. A probe
    // sent last lands after each forge, so its arrival settles the read.
    client
        .post(&format!("/harvest/workflows/{exec}/signal/settle_probe"))
        .json(&json!({}))
        .send()
        .await
        .assert_status(202);
    let history = eventually(
        &client,
        &format!("/harvest/workflows/{exec}/history"),
        |body| body.to_string().contains("settle_probe"),
    )
    .await;
    assert_eq!(
        history.to_string().matches("SignalReceived").count(),
        1,
        "no forge may land, only the probe: {history}"
    );
    assert_eq!(
        refusal_rows(
            dir.path(),
            autumn_harvest_plugin::mcp_tools::SIGNAL_TOOL_ROUTE
        ),
        tool_refusals
    );
    assert_eq!(
        refusal_rows(dir.path(), "POST /workflows/{id}/signal/{signal_name}"),
        route_refusals
    );
}

/// MCP Tasks shows a parked approval as text, not as an elicitation.
/// `tasks/update` refuses an answer to it, and the call stays parked.
#[tokio::test(flavor = "multi_thread")]
async fn an_mcp_task_never_takes_an_answer_to_a_reserved_wait_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let client = mcp_app(dir.path());

    let created = rpc(
        &client,
        "tools/call",
        json!({
            "name": "start_reserved_wait_flow",
            "arguments": { "body": "r-2" },
            "_meta": declared(),
        }),
    )
    .await;
    let task_id = created["taskId"].as_str().unwrap().to_owned();
    let parked = task_until(&client, &task_id, |task| {
        task["statusMessage"]
            .as_str()
            .is_some_and(|message| message.contains(RESERVED_WAIT))
    })
    .await;
    assert_eq!(parked["status"], "working", "{parked}");
    assert!(parked.get("inputRequests").is_none(), "{parked}");
    assert!(
        parked["statusMessage"]
            .as_str()
            .is_some_and(|message| message.contains("/agent-answers/approval/")),
        "{parked}"
    );

    // The client answers with the key that an elicitation would carry.
    let (total, _) = history_of(&client, &task_id).await;
    let key = autumn_harvest_plugin::mcp_tasks::input_request_key(
        uuid::Uuid::parse_str(&task_id).unwrap(),
        RESERVED_WAIT,
        i32::try_from(total - 1).unwrap(),
    );
    let answer = json!({ PAYLOAD_FIELD: json!({ "verdict": "approve" }).to_string() });
    let body = json!({
        "jsonrpc": "2.0", "id": 1, "method": "tasks/update",
        "params": {
            "taskId": task_id,
            "inputResponses": { key: { "action": "accept", "content": answer } },
            "_meta": declared(),
        },
    });
    let out: Value = client
        .post(TASKS)
        .header("mcp-protocol-version", "2026-07-28")
        .header("mcp-method", "tasks/update")
        .header("mcp-name", task_id.as_str())
        .json(&body)
        .send()
        .await
        .json();
    let error = out.get("error").unwrap_or_else(|| panic!("refused: {out}"));
    assert_eq!(error["code"], -32602, "{out}");
    assert_eq!(
        error["data"]["error_code"], "reserved_signal_namespace",
        "{out}"
    );

    tokio::time::sleep(Duration::from_millis(300)).await;
    let (_, signalled) = history_of(&client, &task_id).await;
    assert!(!signalled, "the answer must not land");
    let still = get_task(&client, &task_id).await;
    assert_eq!(still["status"], "working", "{still}");
    assert_eq!(
        refusal_rows(
            dir.path(),
            autumn_harvest_plugin::mcp_tasks::TASKS_UPDATE_ROUTE
        ),
        1
    );
}
