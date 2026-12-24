//! The queue coverage of slot owners that share one task market.
//!
//! Each process of a slot fleet serves the task market of the whole fleet.
//! It claims a task of a queue that it serves from each slot file, the
//! slots of another owner included. So it polls that queue on each slot,
//! as a Postgres worker polls its queue on each shard that it serves.

use autumn_harvest::builder::WorkerConfig;

use super::*;

/// The queue that only the process of the other owner serves.
const OWNER_B_QUEUE: &str = "owner-b";

/// One step on [`OWNER_B_QUEUE`].
#[activity(queue = "owner-b")]
async fn owner_b_step(_ctx: &ActivityContext, _input: Value) -> Result<(), String> {
    Ok(())
}

/// Runs one [`owner_b_step`].
#[workflow]
async fn owner_b_flow(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.execute_activity(&owner_b_step_info(), json!(null))
        .await
        .map_err(|error| error.to_string())
}

/// Add the live registry row of a process of the owner `host-b`. It serves
/// only [`OWNER_B_QUEUE`] and drives only the slot `8192`.
fn seed_owner_b_worker(dir: &Path) {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("control");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    let now = jiff::Timestamp::now().as_millisecond();
    conn.execute(
        "INSERT INTO harvest_fleet_workers \
         (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, host, owner, \
          pid, beat) \
         VALUES ('owner-b-worker', ?1, ?2, ?3, '[8192]', 'host-b', 'host-b', 1, 1)",
        rusqlite::params![now, now + 3_600_000, json!([OWNER_B_QUEUE]).to_string()],
    )
    .expect("seed the worker of host-b");
}

/// Mark the row of the process of `host-b` `Stopped`.
fn stop_owner_b_worker(dir: &Path) {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("control");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn.execute(
        "UPDATE harvest_fleet_workers SET status = 'Stopped' WHERE worker_id = 'owner-b-worker'",
        [],
    )
    .expect("stop the worker of host-b");
}

/// The queue coverage report of the host of `client`.
async fn coverage(client: &TestClient) -> Value {
    let response = client.get("/harvest/admin/queue-coverage").send().await;
    response.assert_ok();
    response.json()
}

/// Wait until the task market of `dir` holds a `PENDING` row of `name`.
async fn published(dir: &Path, name: &str) {
    let control = dir.join("control.db");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let rows = rusqlite::Connection::open(&control).ok().and_then(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM harvest_fleet_tasks WHERE name = ?1 AND state = 'PENDING'",
                [name],
                |row| row.get::<_, i64>(0),
            )
            .ok()
        });
        if rows.is_some_and(|rows| rows > 0) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "a published market row of {name}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Host `host-a` owns each slot and serves only `default`. A process of
/// `host-b` serves [`OWNER_B_QUEUE`]. The market hands it the task of a
/// slot of `host-a`, so the queue is polled on each slot and its demand is
/// covered. Once that process stops, the task is uncovered demand. Twin of
/// `queue_coverage_integration::fully_covered_queue_reports_no_uncovered_items`
/// and `queue_with_no_workers_is_reported_uncovered`.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_served_only_by_another_owner_is_covered_for_every_slot() {
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let plugin = HarvestPlugin::new()
        .workflows(workflows![owner_b_flow])
        .activities(activities![owner_b_step])
        .sqlite_slots(2)
        .sqlite_path(&control)
        .api("/harvest")
        .worker(WorkerConfig {
            queues: vec!["default".to_owned()],
            ..WorkerConfig::default()
        });
    let host = boot_with(
        dir.path(),
        "a",
        plugin,
        Some(("host-a", "0-16383")),
        |_config| {},
    );
    seed_owner_b_worker(dir.path());
    let exec = start(
        &host.client,
        "owner_b_flow",
        &id_on(2, "owner_b_flow", slot(0), "cover"),
        json!(null),
    )
    .await;
    published(dir.path(), "owner_b_step").await;

    let covered = coverage(&host.client).await;
    assert_eq!(covered["uncovered"], false, "{covered}");
    assert_eq!(covered["total_uncovered_queues"], 0, "{covered}");
    assert_eq!(covered["items"], json!([]), "{covered}");

    // With the process of host-b stopped, no live process serves the queue.
    // The task that the market holds is then uncovered demand.
    stop_owner_b_worker(dir.path());
    let uncovered = coverage(&host.client).await;
    assert_eq!(uncovered["uncovered"], true, "{uncovered}");
    let items = uncovered["items"].as_array().expect("items");
    assert_eq!(items.len(), 1, "{uncovered}");
    assert_eq!(items[0]["queue_name"], OWNER_B_QUEUE, "{uncovered}");
    assert_eq!(items[0]["pending_count"], 1, "{uncovered}");
    assert_eq!(
        items[0]["sample_execution_ids"],
        json!([exec]),
        "{uncovered}"
    );
    host.close_all().await;
}
