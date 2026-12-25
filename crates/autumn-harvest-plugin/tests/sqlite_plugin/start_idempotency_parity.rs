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

/// Waits for `go`, then returns its input. Each test sets its schema and
/// its input cap.
#[workflow]
async fn si_doc_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// A published input schema that requires an object with an `email` field.
fn require_email_schema() -> Value {
    json!({
        "type": "object",
        "properties": { "email": { "type": "string" } },
        "required": ["email"]
    })
}

/// `si_doc_flow` with the `require_email_schema` input schema, as the
/// Postgres `schema_info` publishes it.
fn schema_doc() -> WorkflowInfo {
    WorkflowInfo {
        input_schema: Some(require_email_schema),
        ..si_doc_flow_info()
    }
}

/// The default deployment: a plain type, a throttled type and a schema type.
fn app(dir: &Path) -> TestClient {
    app_with(
        dir,
        vec![si_order_flow_info(), si_sync_tenant_info(), schema_doc()],
    )
}

/// An app on `dir` that registers `workflows`.
fn app_with(dir: &Path, workflows: Vec<WorkflowInfo>) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(HarvestPlugin::new().workflows(workflows).api("/harvest"))
        .build()
}

/// Stop the driver of `client`, as the shutdown hook does, so a second
/// app can open the same file.
async fn shut_down(client: &TestClient) {
    handle(client).shutdown().await.unwrap();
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

/// Twin of `keyed_replay_bypasses_input_schema_validation`. A committed
/// keyed replay answers the `200` no-op before the fresh-start schema
/// check. A same-key retry with a body that fails the schema is not
/// checked again. It returns the first run.
#[tokio::test(flavor = "multi_thread")]
async fn keyed_replay_bypasses_input_schema_validation() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let bad = post_start(
        &client,
        "si_doc_flow",
        &json!({ "input": {} }),
        Some("fresh-invalid"),
    )
    .await;
    assert_eq!(
        bad.status, 400,
        "a fresh keyed start meets the schema: {bad:?}"
    );

    let first = post_start(
        &client,
        "si_doc_flow",
        &json!({ "input": { "email": "a@b.com" } }),
        Some("K"),
    )
    .await;
    assert_eq!(first.status, 201, "{first:?}");

    let second = post_start(&client, "si_doc_flow", &json!({ "input": {} }), Some("K")).await;
    assert_eq!(
        second.status, 200,
        "the replay skips the schema: {second:?}"
    );
    assert_eq!(second.body["deduplicated"], json!(true), "{second:?}");
    assert_eq!(second.body["started_fresh"], json!(false), "{second:?}");
    assert_eq!(second.body["execution_id"], first.body["execution_id"]);
    assert_eq!(second.body["state"], json!("RUNNING"), "{second:?}");
    assert_eq!(execution_count(&client, "si_doc_flow").await, 1);
}

/// Twin of `keyed_replay_bypasses_a_raised_admission_gate`. A raised gate
/// refuses a fresh keyed start. A same-key retry of a committed start
/// returns its run, also under a raised gate.
#[tokio::test(flavor = "multi_thread")]
async fn keyed_replay_bypasses_a_raised_admission_gate() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let raise_gate = async || {
        let response = client
            .post("/harvest/admin/gates")
            .json(&json!({
                "scope_kind": "workflow_name",
                "scope_value": "si_order_flow",
                "reason": "incident",
            }))
            .send()
            .await;
        assert_eq!(response.status.as_u16(), 201, "the gate rises");
        let body: Value = response.json();
        body["id"].as_str().expect("a gate id").to_owned()
    };
    let lift_gate = async |id: &str| {
        let response = client
            .delete(&format!("/harvest/admin/gates/{id}"))
            .send()
            .await;
        assert!(response.status.is_success(), "{}", response.status);
    };
    let body = json!({ "input": {} });

    let gate = raise_gate().await;
    let gated = post_start(&client, "si_order_flow", &body, Some("G")).await;
    assert_eq!(
        gated.status, 503,
        "a fresh keyed start meets the gate: {gated:?}"
    );

    lift_gate(&gate).await;
    let first = post_start(&client, "si_order_flow", &body, Some("G")).await;
    assert_eq!(first.status, 201, "{first:?}");

    raise_gate().await;
    let second = post_start(&client, "si_order_flow", &body, Some("G")).await;
    assert_eq!(second.status, 200, "the replay skips the gate: {second:?}");
    assert_eq!(second.body["deduplicated"], json!(true), "{second:?}");
    assert_eq!(second.body["execution_id"], first.body["execution_id"]);
    assert_eq!(execution_count(&client, "si_order_flow").await, 1);
}

/// A same-key retry with an empty `workflow_id` or a bad reuse policy
/// returns the first run, as on Postgres. Both checks govern a fresh start
/// only, so a fresh key with either one is refused.
#[tokio::test(flavor = "multi_thread")]
async fn keyed_replay_bypasses_the_workflow_id_and_reuse_policy_checks() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let empty_id = json!({ "input": {}, "workflow_id": "" });
    let bad_policy = json!({ "input": {}, "reuse_policy": "sometimes" });

    for body in [&empty_id, &bad_policy] {
        let fresh = post_start(&client, "si_order_flow", body, Some("fresh-w")).await;
        assert_eq!(fresh.status, 400, "a fresh key meets the check: {fresh:?}");
    }
    let first = post_start(&client, "si_order_flow", &json!({ "input": {} }), Some("W")).await;
    assert_eq!(first.status, 201, "{first:?}");
    for body in [&empty_id, &bad_policy] {
        let retry = post_start(&client, "si_order_flow", body, Some("W")).await;
        assert_eq!(retry.status, 200, "the replay skips the check: {retry:?}");
        assert_eq!(retry.body["deduplicated"], json!(true), "{retry:?}");
        assert_eq!(retry.body["execution_id"], first.body["execution_id"]);
    }
    assert_eq!(execution_count(&client, "si_order_flow").await, 1);
}

/// Twin of `keyed_replay_bypasses_callback_validation`. A same-key retry
/// with a callback target that the policy refuses still returns the first
/// run. A fresh key with that target is refused.
#[tokio::test(flavor = "multi_thread")]
async fn keyed_replay_bypasses_callback_validation() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let bad_callback =
        json!([{ "url": "https://evil.example.com/hook", "filter": {"type": "CompletedOnly"} }]);

    let bad = post_start(
        &client,
        "si_order_flow",
        &json!({ "input": {}, "completion_callbacks": bad_callback }),
        Some("fresh-cb"),
    )
    .await;
    assert_eq!(
        bad.status, 422,
        "a fresh keyed start meets the policy: {bad:?}"
    );

    let first = post_start(&client, "si_order_flow", &json!({ "input": {} }), Some("C")).await;
    assert_eq!(first.status, 201, "{first:?}");
    let second = post_start(
        &client,
        "si_order_flow",
        &json!({ "input": {}, "completion_callbacks": bad_callback }),
        Some("C"),
    )
    .await;
    assert_eq!(
        second.status, 200,
        "the replay skips the policy: {second:?}"
    );
    assert_eq!(second.body["deduplicated"], json!(true), "{second:?}");
    assert_eq!(second.body["execution_id"], first.body["execution_id"]);
    assert_eq!(execution_count(&client, "si_order_flow").await, 1);
}

/// Twin of `keyed_replay_against_a_throttled_workflow_dedups`. The first
/// deployment has no throttle. A later deployment adds one. A same-key
/// retry returns the first run, and a fresh key is still refused.
#[tokio::test(flavor = "multi_thread")]
async fn keyed_replay_against_a_throttled_workflow_dedups() {
    let dir = tempfile::tempdir().unwrap();
    let plain = WorkflowInfo {
        throttle: None,
        ..si_sync_tenant_info()
    };
    let body = json!({ "input": { "tenant_id": "acme" } });
    let exec = {
        let client = app_with(dir.path(), vec![plain]);
        let first = post_start(&client, "si_sync_tenant", &body, Some("delivery-42")).await;
        assert_eq!(first.status, 201, "{first:?}");
        assert_eq!(first.body["started_fresh"], json!(true), "{first:?}");
        shut_down(&client).await;
        first.body["execution_id"].clone()
    };

    let client = app_with(dir.path(), vec![si_sync_tenant_info()]);
    let retry = post_start(&client, "si_sync_tenant", &body, Some("delivery-42")).await;
    assert_eq!(
        retry.status, 200,
        "the replay skips the throttle: {retry:?}"
    );
    assert_eq!(retry.body["deduplicated"], json!(true), "{retry:?}");
    assert_eq!(retry.body["execution_id"], exec);

    let fresh = post_start(&client, "si_sync_tenant", &body, Some("delivery-99")).await;
    assert_eq!(fresh.status, 400, "{fresh:?}");
    assert!(
        fresh.body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("idempotency_key"),
        "the error names the conflict: {fresh:?}"
    );
    assert_eq!(execution_count(&client, "si_sync_tenant").await, 1);
}

/// The size of a wide `si_doc_flow` input: over the global input cap, under
/// the raised cap of the first deployment.
const WIDE_BYTES: usize = 3 * 1024 * 1024;

/// A committed key replays its run after a redeploy lowers the input cap
/// and adds a schema. The route, `admit` and `start` each return the first
/// run, and a fresh key meets the lower cap.
#[tokio::test(flavor = "multi_thread")]
async fn a_committed_key_replays_after_a_redeploy_tightens_the_type() {
    use autumn_harvest_sqlite::{Admission, SqliteError, StartOptions};

    let dir = tempfile::tempdir().unwrap();
    let wide = || json!({ "blob": "x".repeat(WIDE_BYTES) });
    let keyed = || StartOptions::new().idempotency_key("redeploy");
    let loose = WorkflowInfo {
        max_input_bytes: Some(4 * 1024 * 1024),
        ..si_doc_flow_info()
    };
    let exec = {
        let client = app_with(dir.path(), vec![loose]);
        let first = handle(&client).admit("si_doc_flow", wide(), keyed()).await;
        let Ok(Admission::Started(first)) = first else {
            panic!("the first deployment starts the run: {first:?}");
        };
        assert!(first.created, "{first:?}");
        shut_down(&client).await;
        first.exec_id
    };

    let client = app_with(dir.path(), vec![schema_doc()]);
    let routed = post_start(
        &client,
        "si_doc_flow",
        &json!({ "input": {} }),
        Some("redeploy"),
    )
    .await;
    assert_eq!(routed.status, 200, "{routed:?}");
    assert_eq!(routed.body["execution_id"], json!(exec.to_string()));
    assert_eq!(routed.body["deduplicated"], json!(true), "{routed:?}");

    let admitted = handle(&client).admit("si_doc_flow", wide(), keyed()).await;
    assert!(
        matches!(&admitted, Ok(Admission::Started(o)) if o.exec_id == exec && o.deduplicated),
        "{admitted:?}"
    );
    let started = handle(&client).start("si_doc_flow", wide(), keyed()).await;
    assert!(
        matches!(&started, Ok(o) if o.exec_id == exec && o.deduplicated && !o.created),
        "{started:?}"
    );

    let fresh = handle(&client)
        .admit(
            "si_doc_flow",
            json!({ "email": "a@b.com", "blob": "x".repeat(WIDE_BYTES) }),
            StartOptions::new().idempotency_key("fresh"),
        )
        .await;
    assert!(
        matches!(
            fresh,
            Err(autumn_harvest_plugin::sqlite::HarvestSqliteError::Sqlite(
                SqliteError::PayloadTooLarge { .. }
            ))
        ),
        "a fresh key meets the lower cap: {fresh:?}"
    );
    assert_eq!(execution_count(&client, "si_doc_flow").await, 1);
}

/// Twin of `header_key_replay_survives_a_malformed_body`. A retry with the
/// header key and a body that does not parse returns the committed run. A
/// fresh header key with that body gets the body error.
#[tokio::test(flavor = "multi_thread")]
async fn header_key_replay_survives_a_malformed_body() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let first = post_start(
        &client,
        "si_order_flow",
        &json!({ "input": { "n": 1 } }),
        Some("mk"),
    )
    .await;
    assert_eq!(first.status, 201, "{first:?}");

    let malformed = json!("not a start request");
    let replay = post_start(&client, "si_order_flow", &malformed, Some("mk")).await;
    assert_eq!(replay.status, 200, "the header key replays: {replay:?}");
    assert_eq!(replay.body["deduplicated"], json!(true), "{replay:?}");
    assert_eq!(replay.body["execution_id"], first.body["execution_id"]);

    let fresh = post_start(&client, "si_order_flow", &malformed, Some("mk-other")).await;
    assert_eq!(fresh.status, 400, "a miss gets the body error: {fresh:?}");
    let unkeyed = post_start(&client, "si_order_flow", &malformed, None).await;
    assert_eq!(unkeyed.status, 400, "{unkeyed:?}");
    assert_eq!(execution_count(&client, "si_order_flow").await, 1);
}

/// Twin of the runtime test `a_key_past_its_window_meets_the_tightened_type`.
/// A key past its window holds no live claim, so its retry is a fresh start.
/// The route, `admit` and `start` then meet the schema and the lower cap
/// of the redeploy. The Postgres twin is
/// `a_key_past_its_window_meets_the_lowered_input_cap`.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_past_its_window_meets_the_tightened_type() {
    use autumn_harvest_plugin::sqlite::HarvestSqliteError;
    use autumn_harvest_sqlite::{Admission, SqliteError, StartOptions};

    const WINDOW: std::time::Duration = std::time::Duration::from_secs(1);
    let dir = tempfile::tempdir().unwrap();
    let wide = || json!({ "email": "a@b.com", "blob": "x".repeat(WIDE_BYTES) });
    let keyed = || StartOptions::new().idempotency_key("stale");
    let deploy = |info: WorkflowInfo| {
        TestApp::new()
            .config(super::config(dir.path()))
            .profile("dev")
            .plugin(
                HarvestPlugin::new()
                    .workflows(vec![info])
                    .start_idempotency_window(WINDOW)
                    .api("/harvest"),
            )
            .build()
    };
    let loose = WorkflowInfo {
        max_input_bytes: Some(4 * 1024 * 1024),
        ..si_doc_flow_info()
    };
    {
        let client = deploy(loose);
        let first = handle(&client).admit("si_doc_flow", wide(), keyed()).await;
        let Ok(Admission::Started(first)) = first else {
            panic!("the first deployment starts the run: {first:?}");
        };
        assert!(first.created, "{first:?}");
        shut_down(&client).await;
    }
    tokio::time::sleep(WINDOW + std::time::Duration::from_millis(500)).await;

    let client = deploy(schema_doc());
    let routed = post_start(
        &client,
        "si_doc_flow",
        &json!({ "input": {} }),
        Some("stale"),
    )
    .await;
    assert_eq!(routed.status, 400, "the route meets the schema: {routed:?}");
    let too_large = |error: Option<&HarvestSqliteError>| {
        matches!(
            error,
            Some(HarvestSqliteError::Sqlite(
                SqliteError::PayloadTooLarge { .. }
            ))
        )
    };
    let admitted = handle(&client).admit("si_doc_flow", wide(), keyed()).await;
    assert!(too_large(admitted.as_ref().err()), "{admitted:?}");
    let started = handle(&client).start("si_doc_flow", wide(), keyed()).await;
    assert!(too_large(started.as_ref().err()), "{started:?}");
    assert_eq!(execution_count(&client, "si_doc_flow").await, 1);
}
