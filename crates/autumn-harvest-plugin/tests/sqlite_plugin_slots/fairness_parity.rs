//! The fairness weight writes over the slot files.
//!
//! Each file keeps its own weights, as each Postgres shard does. A weight
//! write reaches each file. A file that misses the write makes the answer a
//! `207` that names the file. It also makes the audit row `failed`. A
//! Postgres shard that misses the write does the same.

use super::*;

/// The audit rows of `operation` in the control file, newest first.
async fn audit_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    let response = client
        .get(&format!("/harvest/admin/audit?operation={operation}"))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    body.as_array().cloned().expect("audit rows")
}

/// Send `method` to `path` with an optional JSON body.
async fn send(client: &TestClient, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let request = match method {
        "POST" => client.post(path),
        "DELETE" => client.delete(path),
        other => panic!("no {other} here"),
    };
    let request = match body {
        Some(body) => request.json(&body),
        None => request,
    };
    let response = request.send().await;
    let status = response.status.as_u16();
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// A weight write that misses the slot file of another host answers `207`.
/// It names the slot, the other files take the write, and the audit row is
/// `failed`. Twin of the partial shard writes of
/// `fairness_weights_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_weight_write_that_misses_a_slot_file_is_partial() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    start(
        &a.client,
        "slot_flow",
        &id_on(2, "slot_flow", slot(0), "near"),
        json!(false),
    )
    .await;
    start(
        &b.client,
        "slot_flow",
        &id_on(2, "slot_flow", slot(8192), "far"),
        json!(false),
    )
    .await;
    let path = "/harvest/admin/queues/default/fairness/tenant-a";

    let (status, body) = send(&a.client, "POST", path, Some(json!({ "weight": 4.0 }))).await;
    assert_eq!(status, 207, "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["status"], "partial", "{body}");
    assert_eq!(body["weight"], 4.0, "{body}");
    let failures = body["partial_failures"].as_str().unwrap_or_default();
    assert!(failures.starts_with("shard 8192: "), "{body}");
    let sets = audit_rows(&a.client, "fairness.weight.set").await;
    assert_eq!(sets[0]["status"], "failed", "{sets:?}");

    let (status, body) = send(&a.client, "DELETE", path, None).await;
    assert_eq!(status, 207, "{body}");
    assert_eq!(body["cleared"], true, "{body}");
    assert_eq!(body["status"], "partial", "{body}");
    let clears = audit_rows(&a.client, "fairness.weight.clear").await;
    assert_eq!(clears[0]["status"], "failed", "{clears:?}");
    a.close_all().await;
    b.close_all().await;
}
