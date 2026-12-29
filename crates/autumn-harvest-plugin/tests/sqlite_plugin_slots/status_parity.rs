//! `GET /admin/status` over the slot files.
//!
//! A Postgres status report reads each shard and merges the numbers. Slot
//! mode reads each slot file and the control file, as the shards of the
//! report. A slot that this process cannot open is an unavailable shard. It
//! degrades each subsystem that the read of the files gives, as a down
//! Postgres shard does.

use super::*;

/// The heartbeat interval of a status test host. The stale window is twice
/// as long.
const STATUS_BEAT: Duration = Duration::from_millis(100);

/// Boot a two-slot host named `name` with a short heartbeat.
fn boot_status(dir: &Path, name: &str, ownership: Option<(&str, &str)>) -> Host {
    let plugin = plugin(2, &dir.join(format!("{name}.harvest.db"))).worker(
        autumn_harvest::builder::WorkerConfig {
            worker_heartbeat_interval: STATUS_BEAT,
            ..autumn_harvest::builder::WorkerConfig::default()
        },
    );
    boot_with(dir, name, plugin, ownership, |_config| {})
}

/// The status report of `host`, once `done` accepts it.
async fn status_until(host: &Host, done: impl Fn(&Value) -> bool) -> Value {
    let body = wait_for(&host.client, "/harvest/admin/status", done).await;
    super::wire_contract::admin_status_shape(&body);
    body
}

/// The block of the subsystem `name`.
fn subsystem<'a>(body: &'a Value, name: &str) -> &'a Value {
    body["subsystems"]
        .as_array()
        .expect("subsystems is a list")
        .iter()
        .find(|block| block["name"] == name)
        .unwrap_or_else(|| panic!("no {name} subsystem: {body}"))
}

/// Whether the block `name` carries the reason code `code`.
fn has_code(body: &Value, name: &str, code: &str) -> bool {
    subsystem(body, name)["reason_codes"]
        .as_array()
        .is_some_and(|codes| codes.iter().any(|item| item == code))
}

/// A completed run of `slot_flow` on `slot_id` of `host`.
async fn completed_on(host: &Host, slot_id: i32, prefix: &str) -> String {
    let workflow_id = id_on(2, "slot_flow", slot(slot_id), prefix);
    let exec = start(&host.client, "slot_flow", &workflow_id, json!(false)).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    exec
}

/// Store a dead letter of the run `exec` in the Harvest file `file`.
fn store_dead_letter(file: &Path, exec: &str) {
    let conn = rusqlite::Connection::open(file).expect("the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn.execute(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
            input_json, error, attempts, failed_at, owner, severity, workflow_name, \
            quota_key) \
         VALUES (?1, ?2, 'default', 'ACTIVITY', ?3, NULL, '{}', 'boom', 3, ?4, \
                 NULL, NULL, 'slot_flow', NULL)",
        rusqlite::params![
            uuid::Uuid::new_v4().to_string(),
            uuid::Uuid::new_v4().to_string(),
            exec,
            jiff::Timestamp::now().as_microsecond() - 3_600_000_000,
        ],
    )
    .expect("store a dead letter");
}

/// The dead letters of each slot file and of the control file add up, as
/// the Postgres report sums the rows of each shard. The shards block has a
/// row for each slot and the control file.
#[tokio::test(flavor = "multi_thread")]
async fn the_status_sums_each_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot_status(dir.path(), "a", None);
    let low = completed_on(&host, 0, "low").await;
    let high = completed_on(&host, 8192, "high").await;
    store_dead_letter(&host.slot_file(slot(0)), &low);
    store_dead_letter(&host.slot_file(slot(8192)), &high);
    store_dead_letter(&host.slot_file(slot(8192)), &high);

    let body = status_until(&host, |body| {
        subsystem(body, "dead_letters")["total"] == 3 && subsystem(body, "shards")["ready"] == 3
    })
    .await;
    assert_eq!(body["unavailable_shards"], json!([]), "{body}");
    let dead = subsystem(&body, "dead_letters");
    assert_eq!(dead["status"], "degraded", "{dead}");
    assert!(
        !has_code(&body, "dead_letters", "shard_unreachable"),
        "{body}"
    );
    let workers = subsystem(&body, "workers");
    assert_eq!(workers["total"], 1, "{workers}");
    assert_eq!(workers["active"], 1, "{workers}");

    assert_replays(&slot_harvest(&host, slot(0)).await, &low, slot_flow_info()).await;
    host.close_all().await;
}

/// The report reads a slot that another host owns through its owner. So
/// the slot counts, and no subsystem degrades for it. Twin of the Postgres
/// status read of every shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_of_another_host_counts_in_the_status() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_status(dir.path(), "a", Some(("host-a", "0-8191")));
    let b = boot_status(dir.path(), "b", Some(("host-b", "8192-16383")));
    completed_on(&b, 8192, "far").await;

    let body = status_until(&a, |body| subsystem(body, "shards")["ready"] == 3).await;
    assert_eq!(body["unavailable_shards"], json!([]), "{body}");
    for name in ["workers", "dead_letters", "queues", "stalled_workflows"] {
        assert!(
            !has_code(&body, name, "shard_unreachable"),
            "{name}: {body}"
        );
    }
    a.close_all().await;
    b.close_all().await;
}

/// A slot whose owner host is down cannot be read. The report names it in
/// `unavailable_shards` and degrades each subsystem of the file reads.
/// Twin of `status_summary_integration::one_shard_down_degrades_and_names_the_shard`.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_of_a_down_host_degrades_the_status() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_status(dir.path(), "a", Some(("host-a", "0-8191")));
    let lease = jiff::Timestamp::now().as_millisecond() + 600_000;
    let conn = rusqlite::Connection::open(dir.path().join("control.db")).expect("control");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn.execute(
        "INSERT INTO _autumn_fleet_slot_owners \
         (range_start, range_end, owner_id, epoch, lease_expires_at) \
         VALUES (8192, 16383, 'host-b', 1000, ?1)",
        [lease],
    )
    .expect("the lease row of a down host");

    let response = a.client.get("/harvest/admin/status").send().await;
    response.assert_ok();
    let body: Value = response.json();
    super::wire_contract::admin_status_shape(&body);
    assert_ne!(body["status"], "healthy", "{body}");
    let far = body["unavailable_shards"]
        .as_array()
        .and_then(|shards| shards.iter().find(|shard| shard["shard_id"] == 8192))
        .expect("the far slot");
    assert!(
        far["reason"]
            .as_str()
            .is_some_and(|reason| !reason.is_empty()),
        "{far}"
    );
    for name in ["workers", "dead_letters", "queues", "stalled_workflows"] {
        assert!(has_code(&body, name, "shard_unreachable"), "{name}: {body}");
        assert_ne!(
            subsystem(&body, name)["status"],
            "healthy",
            "{name}: {body}"
        );
    }
    let shards = subsystem(&body, "shards");
    assert_eq!(shards["unavailable"], 1, "{shards}");
    assert_eq!(shards["status"], "critical", "{shards}");
    a.close_all().await;
}
