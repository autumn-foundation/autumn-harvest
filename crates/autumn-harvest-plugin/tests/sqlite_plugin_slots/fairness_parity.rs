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

/// The weight of the fairness key `key` of the default queue in the file
/// at `path`.
fn weight_in(path: &Path, key: &str) -> Option<f64> {
    use rusqlite::OptionalExtension as _;
    let conn = rusqlite::Connection::open(path).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn.query_row(
        "SELECT weight FROM harvest_fairness_weights \
         WHERE queue_name = 'default' AND fairness_key = ?1",
        [key],
        |row| row.get(0),
    )
    .optional()
    .expect("a weight read")
}

/// Make the file at `path` refuse each write that `event` names, such as
/// `BEFORE INSERT ON harvest_fairness_weights`. `None` drops the refusal.
fn refuse(path: &Path, event: Option<&str>) {
    let conn = rusqlite::Connection::open(path).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    let sql = event.map_or_else(
        || "DROP TRIGGER test_refuse_weight".to_owned(),
        |event| {
            format!(
                "CREATE TRIGGER test_refuse_weight {event} \
                 BEGIN SELECT RAISE(ABORT, 'the test refuses the write'); END;"
            )
        },
    );
    conn.execute_batch(&sql).expect("the refusal trigger");
}

/// Two hosts, each with a run on its own slot, so each slot file exists.
async fn two_hosts(dir: &Path) -> (Host, Host) {
    let a = boot(dir, "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir, "b", 2, Some(("host-b", "8192-16383")));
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
    (a, b)
}

/// A weight write on one host reaches the slot file of another host
/// through the inbox, so it answers `200` as on one host. Twin of the
/// shard writes of `fairness_weights_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_weight_write_reaches_the_slot_file_of_another_host() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path()).await;
    let path = "/harvest/admin/queues/default/fairness/tenant-a";

    let (status, body) = send(&a.client, "POST", path, Some(json!({ "weight": 4.0 }))).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["weight"], 4.0, "{body}");
    assert_eq!(weight_in(&b.slot_file(slot(8192)), "tenant-a"), Some(4.0));
    let sets = audit_rows(&a.client, "fairness.weight.set").await;
    assert_eq!(sets[0]["status"], "succeeded", "{sets:?}");

    let (status, body) = send(&a.client, "DELETE", path, None).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["cleared"], true, "{body}");
    assert_eq!(weight_in(&b.slot_file(slot(8192)), "tenant-a"), None);
    a.close_all().await;
    b.close_all().await;
}

/// A weight write that the slot file of another host refuses answers
/// `207`. It names the slot, the other files take the write, and the audit
/// row is `failed`. Twin of the partial shard writes of
/// `fairness_weights_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_weight_write_that_a_slot_file_of_another_host_refuses_is_partial() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path()).await;
    let far = b.slot_file(slot(8192));
    let path = "/harvest/admin/queues/default/fairness/tenant-a";

    refuse(&far, Some("BEFORE INSERT ON harvest_fairness_weights"));
    let (status, body) = send(&a.client, "POST", path, Some(json!({ "weight": 4.0 }))).await;
    assert_eq!(status, 207, "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["status"], "partial", "{body}");
    assert_eq!(body["weight"], 4.0, "{body}");
    let failures = body["partial_failures"].as_str().unwrap_or_default();
    assert!(failures.starts_with("shard 8192: "), "{body}");
    let sets = audit_rows(&a.client, "fairness.weight.set").await;
    assert_eq!(sets[0]["status"], "failed", "{sets:?}");
    assert_eq!(weight_in(&far, "tenant-a"), None);

    refuse(&far, None);
    let (status, body) = send(&a.client, "POST", path, Some(json!({ "weight": 4.0 }))).await;
    assert_eq!(status, 200, "{body}");
    refuse(&far, Some("BEFORE DELETE ON harvest_fairness_weights"));
    let (status, body) = send(&a.client, "DELETE", path, None).await;
    assert_eq!(status, 207, "{body}");
    assert_eq!(body["cleared"], true, "{body}");
    assert_eq!(body["status"], "partial", "{body}");
    let clears = audit_rows(&a.client, "fairness.weight.clear").await;
    assert_eq!(clears[0]["status"], "failed", "{clears:?}");
    assert_eq!(weight_in(&far, "tenant-a"), Some(4.0));
    a.close_all().await;
    b.close_all().await;
}
