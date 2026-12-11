//! Workflow admission options on the SQLite start route.
//!
//! A start that a debounce, a batch or a throttle holds answers `202`. A
//! quota refusal answers the flat Postgres `429` body.

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[workflow(debounce(key = "input.k", window = "1h"))]
async fn adm_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(batch(key = "input.k", max_size = 2, max_wait = "1h"))]
async fn adm_batched(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(throttle(key = "input.k", rate = "1/h", burst = 1))]
async fn adm_throttled(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Waits for `go`, so it stays active.
#[workflow(quota(key = "input.tenant", max_active_executions = 1))]
async fn adm_capped(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

fn app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![
                    adm_debounced,
                    adm_batched,
                    adm_throttled,
                    adm_capped
                ])
                .api("/harvest"),
        )
        .build()
}

async fn start(client: &TestClient, name: &str, input: Value) -> (u16, Value) {
    let response = client
        .post(&format!("/harvest/workflows/{name}/start"))
        .json(&json!({ "input": input }))
        .send()
        .await;
    let status = response.status.as_u16();
    (status, response.json())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_debounced_start_answers_202_with_the_postgres_body() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (status, first) = start(&client, "adm_debounced", json!({ "k": "a" })).await;
    assert_eq!(status, 202, "{first}");
    assert_eq!(first["debounced"], true);
    assert_eq!(first["workflow_name"], "adm_debounced");
    assert_eq!(first["debounce_key"], "a");
    assert_eq!(first["pending_count"], 1);
    assert!(first["fire_at"].is_string(), "{first}");
    let (status, second) = start(&client, "adm_debounced", json!({ "k": "a" })).await;
    assert_eq!(status, 202);
    assert_eq!(second["pending_count"], 2);
    assert_eq!(second["workflow_id"], first["workflow_id"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_answers_202_until_it_is_full_then_201() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (status, held) = start(&client, "adm_batched", json!({ "k": "a", "n": 1 })).await;
    assert_eq!(status, 202, "{held}");
    assert_eq!(held["batched"], true);
    assert_eq!(held["flushed"], false);
    assert_eq!(held["batch_key"], "a");
    assert_eq!(held["max_size"], 2);
    let (status, flushed) = start(&client, "adm_batched", json!({ "k": "a", "n": 2 })).await;
    assert_eq!(status, 201, "{flushed}");
    assert_eq!(flushed["batched"], true);
    assert_eq!(flushed["flushed"], true);
    assert!(flushed["execution_id"].is_string(), "{flushed}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_throttled_start_answers_202_once_the_bucket_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (status, first) = start(&client, "adm_throttled", json!({ "k": "a" })).await;
    assert_eq!(status, 201, "the burst admits the first start: {first}");
    let (status, held) = start(&client, "adm_throttled", json!({ "k": "a" })).await;
    assert_eq!(status, 202, "{held}");
    assert_eq!(held["throttled"], true);
    assert_eq!(held["throttle_key"], "a");
    assert!(held["deferred_at"].is_string(), "{held}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quota_refusal_answers_the_flat_429_body() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (status, body) = start(&client, "adm_capped", json!({ "tenant": "t1" })).await;
    assert_eq!(status, 201, "{body}");
    let (status, body) = start(&client, "adm_capped", json!({ "tenant": "t1" })).await;
    assert_eq!(status, 429, "{body}");
    assert_eq!(
        body,
        json!({
            "error": "quota exceeded",
            "workflow_name": "adm_capped",
            "key": "t1",
            "resource": "active_executions",
            "limit": 1,
            "current": 1,
        })
    );
    let (status, _) = start(&client, "adm_capped", json!({ "tenant": "t2" })).await;
    assert_eq!(status, 201, "another key has its own quota");
}
