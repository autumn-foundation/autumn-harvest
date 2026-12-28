//! The erase route on the SQLite plugin.
//!
//! Each test mirrors a test of `erase_payloads_integration.rs` or
//! `legal_hold_integration.rs`. So the two backends answer the same status
//! codes, bodies and audit rows.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// The personal data of each run in this file.
const PII: &str = "alice@example.com";

/// Completes at once with its input.
#[workflow]
async fn tagged(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

/// Waits for `go`, so it stays `RUNNING`.
#[workflow]
async fn waits(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// The source of the trigger in this file. It completes with its input.
#[workflow]
async fn trig_src(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

/// The target of the trigger in this file. It completes with its input.
#[workflow]
async fn trig_copy(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

fn app(dir: &std::path::Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![tagged, waits])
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

fn answer(response: &autumn_web::test::TestResponse) -> Answer {
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn get(client: &TestClient, path: &str) -> Answer {
    answer(&client.get(&format!("/harvest{path}")).send().await)
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Answer {
    answer(
        &client
            .post(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await,
    )
}

/// Start `workflow` with a PII input. Return the execution id.
async fn start(client: &TestClient, workflow: &str, workflow_id: &str) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "workflow_id": workflow_id, "input": { "email": PII } }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// Start a `tagged` run and wait until it completes.
async fn completed(client: &TestClient, workflow_id: &str) -> String {
    let exec = start(client, "tagged", workflow_id).await;
    super::wait_completed(client, &exec).await;
    exec
}

async fn erase(client: &TestClient, exec: &str, body: &Value) -> Answer {
    post(client, &format!("/workflows/{exec}/erase-payloads"), body).await
}

/// The audit rows of the erase route on `target`.
async fn audit_rows(client: &TestClient, target: &str) -> Vec<Value> {
    let rows = get(client, "/admin/audit?operation=workflow.erase_payloads").await;
    assert_eq!(rows.status, 200, "{rows:?}");
    rows.body
        .as_array()
        .cloned()
        .expect("audit rows")
        .into_iter()
        .filter(|row| row["target_id"] == target)
        .collect()
}

/// Mirrors `erase_tombstones_pii_in_events_row_and_signals`. No PII stays in
/// the history or the run row. The events stay.
#[tokio::test(flavor = "multi_thread")]
async fn erase_tombstones_pii_in_events_and_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = completed(&client, "erase-pii").await;
    let before = get(&client, &format!("/workflows/{exec}/history")).await;
    assert!(before.body.to_string().contains(PII), "{before:?}");

    let erased = erase(&client, &exec, &json!({ "reason": "GDPR Art. 17 DSR-001" })).await;

    assert_eq!(erased.status, 200, "{erased:?}");
    super::wire_contract::erase_shape(&erased.body);
    assert!(erased.body["fields_tombstoned"].as_u64().unwrap_or(0) > 0);
    assert_eq!(erased.body["execution_row_scrubbed"], json!(true));
    assert_eq!(erased.body["execution_id"], json!(exec));
    let after = get(&client, &format!("/workflows/{exec}/history")).await;
    assert_eq!(after.status, 200, "{after:?}");
    assert!(!after.body.to_string().contains(PII), "{after:?}");
    assert_eq!(after.body["total_events"], before.body["total_events"]);
    let described = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(described.status, 200, "{described:?}");
    assert!(!described.body.to_string().contains(PII), "{described:?}");
}

/// Mirrors `erase_returns_409_on_non_terminal_execution`.
#[tokio::test(flavor = "multi_thread")]
async fn erase_returns_409_on_non_terminal_execution() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "waits", "erase-running").await;

    let refused = erase(&client, &exec, &json!({})).await;

    assert_eq!(refused.status, 409, "{refused:?}");
    assert!(
        refused.body.to_string().contains("not in a terminal state"),
        "{refused:?}"
    );
    let rows = audit_rows(&client, &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
}

/// Mirrors `erase_is_idempotent`.
#[tokio::test(flavor = "multi_thread")]
async fn erase_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = completed(&client, "erase-again").await;

    let first = erase(&client, &exec, &json!({})).await;
    assert_eq!(first.status, 200, "{first:?}");
    assert!(first.body["fields_tombstoned"].as_u64().unwrap_or(0) > 0);
    let second = erase(&client, &exec, &json!({})).await;
    assert_eq!(second.status, 200, "{second:?}");
    assert_eq!(second.body["fields_tombstoned"], json!(0));
}

/// Mirrors `erase_writes_audit_record`.
#[tokio::test(flavor = "multi_thread")]
async fn erase_writes_audit_record() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = completed(&client, "erase-audit").await;

    let erased = erase(&client, &exec, &json!({ "reason": "GDPR test" })).await;
    assert_eq!(erased.status, 200, "{erased:?}");

    let rows = audit_rows(&client, &exec).await;
    assert_eq!(rows.len(), 1, "exactly one audit row: {rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(
        rows[0]["route_or_command"],
        "POST /workflows/{id}/erase-payloads"
    );
}

/// Mirrors `erase_returns_404_for_unknown_execution`. A malformed id is a
/// `400`.
#[tokio::test(flavor = "multi_thread")]
async fn erase_returns_404_for_unknown_execution() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let missing = erase(&client, "00000000-0000-4000-8000-000000000001", &json!({})).await;
    let malformed = erase(&client, "not-an-id", &json!({})).await;

    assert_eq!(missing.status, 404, "{missing:?}");
    assert_eq!(malformed.status, 400, "{malformed:?}");
}

/// Mirrors `erase_while_held_is_409_then_ok_after_release`.
#[tokio::test(flavor = "multi_thread")]
async fn erase_while_held_is_409_then_ok_after_release() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = completed(&client, "erase-held").await;
    let held = post(
        &client,
        &format!("/workflows/{exec}/legal-hold"),
        &json!({ "reason": "subpoena-42" }),
    )
    .await;
    assert_eq!(held.status, 200, "{held:?}");
    super::wire_contract::legal_hold_shape(&held.body);

    let refused = erase(&client, &exec, &json!({ "reason": "gdpr" })).await;
    assert_eq!(refused.status, 409, "{refused:?}");
    let text = refused.body.to_string();
    assert!(
        text.contains("legal hold") && text.contains("subpoena-42"),
        "409 must name the legal hold; got {text}"
    );

    let released = post(
        &client,
        &format!("/workflows/{exec}/legal-hold/release"),
        &json!({}),
    )
    .await;
    assert_eq!(released.status, 200, "{released:?}");
    let erased = erase(&client, &exec, &json!({ "reason": "gdpr" })).await;
    assert_eq!(erased.status, 200, "erase after release: {erased:?}");
    assert!(erased.body["fields_tombstoned"].as_u64().unwrap_or(0) > 0);
}

/// The route needs harvest admin outside `dev`, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn erase_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");

    let refused = erase(&client, "00000000-0000-4000-8000-000000000001", &json!({})).await;

    assert_eq!(refused.status, 401, "{refused:?}");
}

/// Mirrors `erase_answer_lists_the_erased_trigger_target`. A code trigger
/// copies the output of the source into a target run. The erase answer
/// lists that target under `trigger_targets`, and the target keeps no PII.
#[tokio::test(flavor = "multi_thread")]
async fn erase_answer_lists_the_erased_trigger_target() {
    let dir = tempfile::tempdir().unwrap();
    let trigger =
        autumn_harvest::completion_trigger::CompletionTrigger::new("trig_src", "trig_copy");
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![trig_src, trig_copy])
                .completion_triggers(vec![trigger.clone()])
                .api("/harvest"),
        )
        .build();
    let source = start(&client, "trig_src", "erase-trigger-source").await;
    super::wait_completed(&client, &source).await;
    let handle = client
        .state()
        .extension::<autumn_harvest_plugin::sqlite::HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let key = format!("completion-trigger-{}-{source}", trigger.id);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let target = loop {
        if let Ok(exec) = handle.resolve_by_id("trig_copy", &key).await {
            break exec.to_string();
        }
        assert!(std::time::Instant::now() < deadline, "no trigger target");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    let execution = super::wait_completed(&client, &target).await;
    assert!(execution.to_string().contains(PII), "{execution}");

    let erased = erase(
        &client,
        &source,
        &json!({ "reason": "GDPR Art. 17 DSR-trigger" }),
    )
    .await;

    assert_eq!(erased.status, 200, "{erased:?}");
    assert_eq!(
        erased.body["trigger_targets"][0]["trigger_id"],
        json!(trigger.id.to_string()),
        "{erased:?}"
    );
    assert_eq!(
        erased.body["trigger_targets"][0]["outcome"]["execution_id"],
        json!(target),
        "{erased:?}"
    );
    assert_eq!(
        erased.body["trigger_targets"][0]["outcome"]["execution_row_scrubbed"],
        json!(true),
        "{erased:?}"
    );
    let described = get(&client, &format!("/workflows/{target}")).await;
    assert_eq!(described.status, 200, "{described:?}");
    assert!(!described.body.to_string().contains(PII), "{described:?}");
}
