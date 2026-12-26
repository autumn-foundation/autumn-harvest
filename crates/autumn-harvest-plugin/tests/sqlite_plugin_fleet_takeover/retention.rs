//! The retention run-now of a fleet of many hosts.
//!
//! The Postgres pass of a run-now reads every shard. Each host of a slot
//! fleet keeps its slot files on its own volume. So a run-now on one host
//! sends a pass request to each slot file of another host through the
//! inbox. The owner of the slot runs the pass, and the call answers `200`
//! on any host.

use autumn_harvest::retention::RetentionConfig;

use super::*;

/// Whether the Harvest file at `path` holds the run `exec`.
fn holds_run(path: &Path, exec: &str) -> bool {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.query_row(
        "SELECT COUNT(*) FROM harvest_executions WHERE exec_id = ?1",
        [exec],
        |row| row.get::<_, i64>(0),
    )
    .unwrap()
        > 0
}

/// A run-now on host `a` queues a pass on the slot file of host `b`. That
/// pass purges a run there that is past its age. Twin of
/// `a_retention_run_now_purges_a_run_of_a_slot_file` on one host, and of
/// the Postgres pass, which reads every shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_retention_run_now_of_one_host_purges_a_run_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let config = RetentionConfig {
        max_age_secs: Some(1),
        tick_interval_secs: 3600,
        ..RetentionConfig::default()
    };
    let b_config = config.clone();
    let b = boot_with(
        dir.path(),
        &Options::replicated("host-b").owning("8192-16383"),
        move |plugin| plugin.retention(b_config),
    );
    let a = boot_with(
        dir.path(),
        &Options::replicated("host-a").owning("0-8191"),
        move |plugin| plugin.retention(config),
    );
    let (slot, key) = slot_key();
    let exec = start(&b.client, &id_on(slot, "aged"), json!({})).await;
    completed(&b.client, &exec).await;
    // The age counts on the real clock, from the close of the run.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let response = a
        .client
        .post("/harvest/admin/retention/run-now")
        .send()
        .await;
    let status = response.status.as_u16();
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    assert_eq!((status, body), (200, json!({ "ok": true })), "host a");

    let file = b.slot_file(&key);
    let deadline = Instant::now() + Duration::from_secs(20);
    while holds_run(&file, &exec) {
        assert!(
            Instant::now() < deadline,
            "the pass purges the run in the slot file of host b"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    a.close_all().await;
    b.close_all().await;
}
