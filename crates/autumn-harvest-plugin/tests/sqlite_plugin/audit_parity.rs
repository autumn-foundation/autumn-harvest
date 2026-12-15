//! The audit rows of cancel and terminate on the SQLite plugin.
//!
//! These tests mirror the Postgres test `terminate_writes_audit_record` and
//! the cancel and terminate handlers of `api/lifecycle.rs`:
//!
//! - A call that stops a run writes one `succeeded` row on the run that it
//!   stopped.
//! - A malformed id writes one `failed` row on the raw id, with the summary
//!   `malformed execution id`.
//! - A call on an unknown run writes one `failed` row on the id, with the
//!   error as its summary.

use autumn_harvest::audit::{OP_WORKFLOW_CANCEL, OP_WORKFLOW_TERMINATE};
use autumn_harvest::prelude::*;
use autumn_web::test::TestClient;
use serde_json::{Value, json};

/// The actor of each request. The audit rows name it.
const ACTOR: &str = "carol@ops";

async fn post(client: &TestClient, path: &str, body: &Value) -> u16 {
    client
        .post(&format!("/harvest{path}"))
        .header("x-harvest-actor", ACTOR)
        .json(body)
        .send()
        .await
        .status
        .as_u16()
}

/// The audit rows of `operation`, oldest first.
async fn audit_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    let response = client
        .get(&format!("/harvest/admin/audit?operation={operation}"))
        .header("x-harvest-actor", ACTOR)
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    let mut rows = body.as_array().cloned().expect("audit rows");
    rows.reverse();
    rows
}

/// The rows of `operation` on `target`.
async fn rows_on(client: &TestClient, operation: &str, target: &str) -> Vec<Value> {
    audit_rows(client, operation)
        .await
        .into_iter()
        .filter(|row| row["target_id"] == target)
        .collect()
}

/// Each verb, with its operation and its route.
const VERBS: [(&str, &str, &str); 2] = [
    ("cancel", OP_WORKFLOW_CANCEL, "POST /workflows/{id}/cancel"),
    (
        "terminate",
        OP_WORKFLOW_TERMINATE,
        "POST /workflows/{id}/terminate",
    ),
];

/// A stop writes one succeeded row, keyed on the run that it stopped.
#[tokio::test(flavor = "multi_thread")]
async fn cancel_and_terminate_write_a_succeeded_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    for (verb, operation, route) in VERBS {
        let exec = super::start(
            &client,
            &json!({ "input": "yak", "workflow_id": format!("audit-{verb}") }),
        )
        .await;
        let status = post(
            &client,
            &format!("/workflows/{exec}/{verb}"),
            &json!({ "reason": "operator kill" }),
        )
        .await;
        assert_eq!(status, 202, "{verb}");
        let rows = rows_on(&client, operation, &exec).await;
        assert_eq!(rows.len(), 1, "exactly one {verb} row: {rows:?}");
        let row = &rows[0];
        assert_eq!(row["status"], "succeeded", "{row}");
        assert_eq!(row["actor"], ACTOR, "{row}");
        assert_eq!(row["target_type"], "workflow", "{row}");
        assert_eq!(row["route_or_command"], route, "{row}");
        assert_eq!(row["error_summary"], Value::Null, "{row}");
    }
}

/// A malformed id and an unknown run each write one failed row.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_cancel_or_terminate_writes_a_failed_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let unknown = ExecutionId::new().to_string();
    for (verb, operation, route) in VERBS {
        let status = post(
            &client,
            &format!("/workflows/not-a-uuid/{verb}"),
            &json!({}),
        )
        .await;
        assert_eq!(status, 400, "{verb}");
        let rows = rows_on(&client, operation, "not-a-uuid").await;
        assert_eq!(rows.len(), 1, "{verb}: {rows:?}");
        assert_eq!(rows[0]["status"], "failed");
        assert_eq!(rows[0]["error_summary"], "malformed execution id");
        assert_eq!(rows[0]["route_or_command"], route);

        let status = post(&client, &format!("/workflows/{unknown}/{verb}"), &json!({})).await;
        assert_eq!(status, 404, "{verb}");
        let rows = rows_on(&client, operation, &unknown).await;
        assert_eq!(rows.len(), 1, "{verb}: {rows:?}");
        assert_eq!(rows[0]["status"], "failed");
        assert!(
            rows[0]["error_summary"]
                .as_str()
                .is_some_and(|summary| !summary.is_empty()),
            "{verb}: {rows:?}"
        );
        assert_eq!(rows[0]["actor"], ACTOR);
    }
}

/// The by-id cancel delegates to the execution route, so it writes the
/// same row, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_by_id_writes_the_execution_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let exec = super::start(
        &client,
        &json!({ "input": "yak", "workflow_id": "audit-by-id" }),
    )
    .await;
    let status = post(
        &client,
        "/workflows/by-id/greet/audit-by-id/cancel",
        &json!({}),
    )
    .await;
    assert_eq!(status, 202);
    let rows = rows_on(&client, OP_WORKFLOW_CANCEL, &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(rows[0]["route_or_command"], "POST /workflows/{id}/cancel");
}
