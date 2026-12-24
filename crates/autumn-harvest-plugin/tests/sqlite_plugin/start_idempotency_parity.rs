//! Start idempotency keys on the `SQLite` plugin.
//!
//! Each test mirrors one test of `start_idempotency_integration.rs`, with
//! the same route, the same statuses and the same body fields. A key comes
//! from the `Idempotency-Key` header or the `idempotency_key` body field,
//! and the header wins. Each run waits for `go`, so it stays `RUNNING`.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// Waits for `go`, then returns its input.
#[workflow]
async fn si_order_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// A throttled type. A keyed start of it is refused.
#[workflow(throttle(rate = "100/m", burst = 10, key = "input.tenant_id"))]
async fn si_sync_tenant(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

fn app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![si_order_flow, si_sync_tenant])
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

/// `POST /workflows/{workflow}/start` with `body`, and the header `key`.
async fn post_start(
    client: &TestClient,
    workflow: &str,
    body: &Value,
    key: Option<&str>,
) -> Answer {
    let mut request = client
        .post(&format!("/harvest/workflows/{workflow}/start"))
        .header("x-harvest-actor", "ops@example.com")
        .json(body);
    if let Some(key) = key {
        request = request.header("Idempotency-Key", key);
    }
    let response = request.send().await;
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

/// The runs of `workflow`.
async fn execution_count(client: &TestClient, workflow: &str) -> usize {
    let response = client
        .get(&format!("/harvest/workflows?workflow_name={workflow}"))
        .send()
        .await;
    response.assert_ok();
    let runs: Value = response.json();
    runs.as_array().expect("a list").len()
}

/// Signals `go` to `exec`, waits for its end, and replays its history.
async fn finish_and_replay(client: &TestClient, exec: &str) {
    let response = client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .header("x-harvest-actor", "ops@example.com")
        .json(&json!({}))
        .send()
        .await;
    assert!(response.status.is_success(), "{}", response.status);
    super::wait_completed(client, exec).await;
    let id: ExecutionId = exec.parse().unwrap();
    let history = handle(client).history(id).await.unwrap();
    let report = WorkflowReplayer::new()
        .register_fn("si_order_flow", si_order_flow_info().handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Twin of `header_key_dedups_to_one_execution`. Two starts with one
/// header key converge on one run. The first is 201 and fresh. The second
/// is 200 and deduplicated, with the same execution id.
#[tokio::test(flavor = "multi_thread")]
async fn header_key_dedups_to_one_execution() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let first = post_start(
        &client,
        "si_order_flow",
        &json!({ "input": { "n": 1 } }),
        Some("dk-1"),
    )
    .await;
    assert_eq!(first.status, 201, "first: {first:?}");
    assert_eq!(first.body["started_fresh"], json!(true), "{first:?}");
    assert_eq!(first.body["deduplicated"], json!(false), "{first:?}");
    let exec = first.body["execution_id"].as_str().unwrap().to_owned();

    let second = post_start(
        &client,
        "si_order_flow",
        &json!({ "input": { "n": 1 } }),
        Some("dk-1"),
    )
    .await;
    assert_eq!(second.status, 200, "second (dedup): {second:?}");
    assert_eq!(second.body["started_fresh"], json!(false), "{second:?}");
    assert_eq!(second.body["deduplicated"], json!(true), "{second:?}");
    assert_eq!(
        second.body["execution_id"].as_str().unwrap(),
        exec,
        "the dedup returns the first execution id"
    );

    assert_eq!(execution_count(&client, "si_order_flow").await, 1);
    finish_and_replay(&client, &exec).await;
}

/// Twin of `body_key_dedups_to_one_execution`. The key can also come from
/// the `idempotency_key` body field.
#[tokio::test(flavor = "multi_thread")]
async fn body_key_dedups_to_one_execution() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let body = json!({ "input": { "n": 1 }, "idempotency_key": "body-dk" });
    let first = post_start(&client, "si_order_flow", &body, None).await;
    assert_eq!(first.status, 201, "first: {first:?}");
    let exec = first.body["execution_id"].as_str().unwrap().to_owned();

    let second = post_start(&client, "si_order_flow", &body, None).await;
    assert_eq!(second.status, 200, "second: {second:?}");
    assert_eq!(second.body["deduplicated"], json!(true), "{second:?}");
    assert_eq!(second.body["execution_id"].as_str().unwrap(), exec);

    assert_eq!(execution_count(&client, "si_order_flow").await, 1);
}

/// Twin of `header_key_wins_over_body_field`. A start with header `H` and
/// body key `H2` dedups onto the run of `H`.
#[tokio::test(flavor = "multi_thread")]
async fn header_key_wins_over_body_field() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let first = post_start(&client, "si_order_flow", &json!({ "input": {} }), Some("H")).await;
    assert_eq!(first.status, 201, "{first:?}");
    let exec = first.body["execution_id"].as_str().unwrap().to_owned();

    let body = json!({ "input": {}, "idempotency_key": "H2" });
    let second = post_start(&client, "si_order_flow", &body, Some("H")).await;
    assert_eq!(second.status, 200, "{second:?}");
    assert_eq!(second.body["deduplicated"], json!(true), "{second:?}");
    assert_eq!(second.body["execution_id"].as_str().unwrap(), exec);

    assert_eq!(execution_count(&client, "si_order_flow").await, 1);
}

/// Twin of `no_key_start_omits_the_new_response_flags`.
#[tokio::test(flavor = "multi_thread")]
async fn no_key_start_omits_the_new_response_flags() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let started = post_start(&client, "si_order_flow", &json!({ "input": {} }), None).await;
    assert_eq!(started.status, 201, "{started:?}");
    let body = started.body.as_object().unwrap();
    assert!(!body.contains_key("started_fresh"), "{body:?}");
    assert!(!body.contains_key("deduplicated"), "{body:?}");
    assert_eq!(body["workflow_name"], json!("si_order_flow"));
}

/// Twin of `empty_key_is_rejected_with_400`.
#[tokio::test(flavor = "multi_thread")]
async fn empty_key_is_rejected_with_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let refused = post_start(
        &client,
        "si_order_flow",
        &json!({ "input": {} }),
        Some("   "),
    )
    .await;
    assert_eq!(refused.status, 400, "{refused:?}");
    assert_eq!(execution_count(&client, "si_order_flow").await, 0);
}

/// Twin of `over_length_key_is_rejected_with_400`.
#[tokio::test(flavor = "multi_thread")]
async fn over_length_key_is_rejected_with_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let key = "k".repeat(513);
    let refused = post_start(
        &client,
        "si_order_flow",
        &json!({ "input": {} }),
        Some(&key),
    )
    .await;
    assert_eq!(refused.status, 400, "{refused:?}");
    assert_eq!(execution_count(&client, "si_order_flow").await, 0);
}

/// Twin of `key_with_throttled_workflow_is_rejected_with_400`.
#[tokio::test(flavor = "multi_thread")]
async fn key_with_throttled_workflow_is_rejected_with_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let body = json!({ "input": { "tenant_id": "acme" } });
    let refused = post_start(&client, "si_sync_tenant", &body, Some("dk")).await;
    assert_eq!(refused.status, 400, "{refused:?}");
    assert!(
        refused.body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("idempotency_key"),
        "the error names the conflict: {refused:?}"
    );
}

/// Twin of `same_key_hit_short_circuits_reject_duplicate`.
#[tokio::test(flavor = "multi_thread")]
async fn same_key_hit_short_circuits_reject_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let body = json!({
        "input": {},
        "workflow_id": "order-7",
        "reuse_policy": "reject_duplicate",
    });
    let first = post_start(&client, "si_order_flow", &body, Some("rk")).await;
    assert_eq!(first.status, 201, "{first:?}");
    let second = post_start(&client, "si_order_flow", &body, Some("rk")).await;
    assert_eq!(second.status, 200, "{second:?}");
    assert_eq!(second.body["deduplicated"], json!(true), "{second:?}");
    assert_eq!(second.body["execution_id"], first.body["execution_id"]);
}
