//! The admin writes that fan out over the slot files, when one file fails.
//!
//! A Postgres admin write that misses a shard never reads as done. Each
//! route answers its own fail-closed status: a `503`, a `207` that names
//! the shard, or an unavailable shard in the report. Slot mode keeps each
//! status. A test-only trigger makes one slot file refuse the write, or a
//! damaged file makes its open fail. No test waits on a timer for it.

use super::*;

/// The slot whose file fails in each test.
const BROKEN: ShardId = slot(8192);

/// One `slot_sla_flow` run on each slot, so each slot file exists.
async fn a_run_on_each_slot(host: &Host) {
    for target in fleet_slot_shards(4).unwrap() {
        let id = id_on(4, "slot_sla_flow", target, "fail");
        start(&host.client, "slot_sla_flow", &id, Value::Null).await;
    }
}

/// Open the Harvest file at `path` for a test write.
fn open(path: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// Make the file at `path` refuse each write that `events` names, such as
/// `BEFORE INSERT ON harvest_calendars`. Each event gets its own trigger.
fn refuse(path: &Path, events: &[&str]) {
    let conn = open(path);
    for (n, event) in events.iter().enumerate() {
        conn.execute_batch(&format!(
            "CREATE TRIGGER test_refuse_{n} {event} \
             BEGIN SELECT RAISE(ABORT, 'the test refuses the write'); END;"
        ))
        .expect("create the refusal trigger");
    }
}

/// The text of the body of an answer, for a check that it names a shard.
fn text(body: &Value) -> String {
    body.to_string()
}

/// A pacing override that one slot file refuses answers `207`. The answer
/// names the shard of that file, and every other file holds the override.
/// Twin of the partial shard write of `pacing_override_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_pacing_override_that_one_slot_file_refuses_is_partial() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    a_run_on_each_slot(&host).await;
    refuse(
        &host.slot_file(BROKEN),
        &[
            "BEFORE INSERT ON harvest_rate_limit_buckets",
            "BEFORE UPDATE ON harvest_rate_limit_buckets",
        ],
    );

    let (status, body) = post(
        &host.client,
        "/harvest/admin/rate-limits/slot_paced/override",
        &json!({ "refill_rate": 2.0, "burst": 3.0, "ttl_secs": 600 }),
    )
    .await;
    assert_eq!(status, 207, "{body}");
    let errors = body["shard_errors"].as_array().cloned().unwrap_or_default();
    assert_eq!(errors.len(), 1, "{body}");
    let line = errors[0].as_str().unwrap_or_default();
    assert!(line.starts_with("shard 8192: "), "{body}");
    assert_eq!(body["override"]["override_refill_rate"], 2.0, "{body}");
    host.close_all().await;
}

/// A run-defaults recompute that one slot file refuses moves the runs of
/// every other file. The report names the refused file as an unavailable
/// shard, as a Postgres recompute names a shard that it cannot reach.
#[tokio::test(flavor = "multi_thread")]
async fn a_recompute_that_one_slot_file_refuses_names_an_unavailable_shard() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    a_run_on_each_slot(&host).await;
    refuse(
        &host.slot_file(BROKEN),
        &["BEFORE UPDATE OF sla_ms ON harvest_executions"],
    );

    let response = host
        .client
        .patch("/harvest/admin/workflow-types/slot_sla_flow/run-defaults")
        .json(&json!({ "sla_secs": 60, "recompute_in_flight": true }))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    let report = &body["recompute"];
    assert_eq!(report["moved_runs"], 3, "{report}");
    let unavailable = report["unavailable_shards"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert_eq!(unavailable.len(), 1, "{report}");
    assert_eq!(unavailable[0]["shard_id"], 8192, "{report}");
    host.close_all().await;
}

/// A calendar create that cannot open one slot file answers `503`, and the
/// answer names the shard. A retry then converges. The Postgres route
/// answers `503` for a shard that misses the create.
#[tokio::test(flavor = "multi_thread")]
async fn a_calendar_create_that_cannot_open_a_slot_file_answers_503() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    a_run_on_each_slot(&host).await;
    host.close_open().await;
    let broken = host.slot_file(BROKEN);
    for suffix in ["-wal", "-shm"] {
        let mut side = broken.clone().into_os_string();
        side.push(suffix);
        let _ = std::fs::remove_file(side);
    }
    std::fs::write(
        &broken,
        b"this is not a SQLite database, it is damaged on purpose",
    )
    .expect("damage the slot file");

    let (status, body) = post(
        &host.client,
        "/harvest/calendars",
        &json!({ "name": "broken-days" }),
    )
    .await;
    assert_eq!(status, 503, "{body}");
    assert!(text(&body).contains("shard 8192"), "{body}");
    assert!(
        text(&body).contains("retry to converge"),
        "the answer tells the caller to retry: {body}"
    );
    host.close_all().await;
}
