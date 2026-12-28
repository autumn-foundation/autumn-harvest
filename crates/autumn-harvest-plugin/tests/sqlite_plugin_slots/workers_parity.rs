//! The worker registry of slot mode.
//!
//! The row of a process names the slots that it drives now, and the control
//! file as the shard `65535`. So `GET /workers?shard_id=` keeps a worker on
//! each slot that it drives, as Postgres keeps a multi-shard worker on each
//! shard. The pinned list names the live runs of those slots. A slot that a
//! remote owner held, and whose lease lapsed, has no worker. A read then
//! answers `partial` and names it, as a Postgres read names a down shard.

use autumn_harvest::builder::WorkerConfig;

use super::*;

/// Set by a test to release each `worker_held` run.
static WORKER_RELEASED: AtomicBool = AtomicBool::new(false);

/// Sets [`WORKER_RELEASED`] when it drops, so a failed test frees its
/// driver.
struct WorkerRelease;

impl Drop for WorkerRelease {
    fn drop(&mut self) {
        WORKER_RELEASED.store(true, Ordering::Release);
    }
}

/// Waits until a test sets [`WORKER_RELEASED`], so its task stays
/// `RUNNING`.
#[activity]
async fn worker_hold(_ctx: &ActivityContext, _input: Value) -> Result<(), String> {
    while !WORKER_RELEASED.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

/// Runs one `worker_hold` task.
#[workflow]
async fn worker_held(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.execute_activity(&worker_hold_info(), json!(null))
        .await
        .map_err(|error| error.to_string())
}

/// The workflows of this module.
pub fn workflows() -> Vec<WorkflowInfo> {
    vec![worker_held_info()]
}

/// The activities of this module.
pub fn activities() -> Vec<ActivityInfo> {
    vec![worker_hold_info()]
}

/// The heartbeat interval of each host.
const BEAT: Duration = Duration::from_millis(100);

/// Boot a host with `shard_count` slots and a short heartbeat.
fn boot_beating(dir: &Path, shard_count: u32, ownership: Option<(&str, &str)>) -> Host {
    let control = dir.join("a.harvest.db");
    let plugin = plugin(shard_count, &control).worker(WorkerConfig {
        worker_heartbeat_interval: BEAT,
        ..WorkerConfig::default()
    });
    boot_with(dir, "a", plugin, ownership, |_config| {})
}

/// The row of this host once it names every slot of `slots`.
async fn row_driving(host: &Host, slots: &[ShardId]) -> Value {
    let rows = wait_for(&host.client, "/harvest/workers", |body| {
        body.as_array().is_some_and(|rows| {
            rows.iter().any(|row| {
                slots.iter().all(|slot| {
                    row["shard_assignments"]
                        .as_array()
                        .is_some_and(|ids| ids.contains(&json!(slot.as_i32())))
                })
            })
        })
    })
    .await;
    rows.as_array().expect("a list")[0].clone()
}

/// The worker ids of a bare list.
fn ids(body: &Value) -> Vec<String> {
    body.as_array()
        .expect("a bare list")
        .iter()
        .filter_map(|row| row["worker_id"].as_str().map(ToOwned::to_owned))
        .collect()
}

/// Twin of `worker_shard_filter_integration::
/// shard_id_filter_keeps_a_genuinely_multi_shard_auto_worker_visible_on_each_of_its_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn shard_id_filter_keeps_a_multi_slot_worker_on_each_slot() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot_beating(dir.path(), 4, None);
    let (first, second) = (slot(4096), slot(12288));
    start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", first, "w"),
        json!(true),
    )
    .await;
    start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", second, "w"),
        json!(true),
    )
    .await;
    let row = row_driving(&host, &[first, second]).await;
    super::wire_contract::worker_row_shape(&row);
    let id = row["worker_id"].as_str().expect("an id").to_owned();
    for shard in [first, second] {
        let response = host
            .client
            .get(&format!("/harvest/workers?shard_id={}", shard.as_i32()))
            .send()
            .await;
        response.assert_ok();
        assert_eq!(ids(&response.json()), vec![id.clone()], "{shard:?}");
    }
    let response = host
        .client
        .get("/harvest/workers?shard_id=8192")
        .send()
        .await;
    response.assert_ok();
    assert_eq!(ids(&response.json()), Vec::<String>::new());
    let health: Value = host
        .client
        .get("/harvest/workers/health")
        .send()
        .await
        .json();
    assert_eq!(health["by_shard"]["4096"], 1, "{health}");
    assert_eq!(health["by_shard"]["12288"], 1, "{health}");
    host.close_all().await;
}

/// The pinned list of a worker names the live runs of each slot that it
/// drives.
#[tokio::test(flavor = "multi_thread")]
async fn pinned_lists_the_runs_of_the_slots_a_worker_drives() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot_beating(dir.path(), 4, None);
    let (first, second) = (slot(0), slot(8192));
    let a = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", first, "p"),
        json!(true),
    )
    .await;
    let b = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", second, "p"),
        json!(true),
    )
    .await;
    let row = row_driving(&host, &[first, second]).await;
    let id = row["worker_id"].as_str().expect("an id").to_owned();
    let pinned = wait_for(
        &host.client,
        &format!("/harvest/workers/{id}/pinned"),
        |body| body.as_array().is_some_and(|rows| rows.len() == 2),
    )
    .await;
    let mut execs: Vec<&str> = pinned
        .as_array()
        .expect("a list")
        .iter()
        .map(|row| row["execution_id"].as_str().expect("an id"))
        .collect();
    execs.sort_unstable();
    let mut expected = vec![a.as_str(), b.as_str()];
    expected.sort_unstable();
    assert_eq!(execs, expected, "{pinned}");
    host.close_all().await;
}

/// A drained host opens no new slot. It keeps each slot that it drives
/// until the deadline.
#[tokio::test(flavor = "multi_thread")]
async fn a_drained_host_opens_no_new_slot() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot_beating(dir.path(), 4, None);
    let driven = slot(4096);
    start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", driven, "d"),
        json!(true),
    )
    .await;
    let row = row_driving(&host, &[driven]).await;
    let id = row["worker_id"].as_str().expect("an id").to_owned();
    let deadline = (jiff::Timestamp::now() + jiff::SignedDuration::from_secs(3600)).to_string();
    let response = host
        .client
        .post(&format!("/harvest/workers/{id}/drain"))
        .json(&json!({ "deadline_at": deadline }))
        .send()
        .await;
    response.assert_ok();
    // The next beat reads the drain.
    tokio::time::sleep(BEAT * 5).await;
    let fresh = FleetDbKey::slot(12288).unwrap();
    let _front = host.harvest().open(&fresh).await.expect("a front handle");
    let open: Vec<String> = host
        .harvest()
        .open_tenants()
        .iter()
        .map(FleetDbKey::name)
        .collect();
    assert!(
        !open.contains(&fresh.name()),
        "a drained host drove a new slot: {open:?}"
    );
    let driven_key = FleetDbKey::slot(4096).unwrap();
    assert!(open.contains(&driven_key.name()), "{open:?}");
    host.close_all().await;
}

/// The ownership table on the control database.
const OWNERS_TABLE: &str = "_autumn_fleet_slot_owners";

/// Twin of `fanout_degradation_integration::get_workers_partial_names_down_shard`.
///
/// A remote owner holds the upper half of the slots, and its lease lapsed.
/// No worker serves those slots, so the reads answer `partial` and name
/// each of them.
#[tokio::test(flavor = "multi_thread")]
async fn get_workers_partial_names_a_slot_whose_remote_owner_lapsed() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot_beating(dir.path(), 2, Some(("host-a", "0-8191")));
    let conn = rusqlite::Connection::open(dir.path().join("control.db")).expect("control");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn.execute(
        &format!(
            "INSERT INTO {OWNERS_TABLE} (range_start, range_end, owner_id, epoch, lease_expires_at) \
             VALUES (8192, 16383, 'host-b', 1000, 1)"
        ),
        [],
    )
    .expect("a lapsed remote owner");

    let body = wait_for(&host.client, "/harvest/workers", |body| {
        body["workers"]
            .as_array()
            .is_some_and(|rows| !rows.is_empty())
    })
    .await;
    assert_eq!(body["status"], "partial", "{body}");
    let down: Vec<i64> = body["unavailable_shards"]
        .as_array()
        .expect("a list")
        .iter()
        .filter_map(|shard| shard["shard_id"].as_i64())
        .collect();
    assert_eq!(down, vec![8192], "{body}");
    let health: Value = host
        .client
        .get("/harvest/workers/health")
        .send()
        .await
        .json();
    assert_eq!(health["status"], "partial", "{health}");
    assert_eq!(
        health["unavailable_shards"][0]["shard_id"], 8192,
        "{health}"
    );

    conn.execute(
        &format!("UPDATE {OWNERS_TABLE} SET lease_expires_at = ?1 WHERE owner_id = 'host-b'"),
        [jiff::Timestamp::now().as_millisecond() + 3_600_000],
    )
    .expect("a live remote owner");
    let response = host.client.get("/harvest/workers").send().await;
    response.assert_ok();
    let body: Value = response.json();
    assert!(
        body.is_array(),
        "a live remote owner serves its slots: {body}"
    );
    host.close_all().await;
}

/// The pinned list names the queue that the start stored, as the Postgres
/// list reads `queue_name` from the run.
#[tokio::test(flavor = "multi_thread")]
async fn pinned_names_the_queue_of_each_run() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot_beating(dir.path(), 4, None);
    let driven = slot(4096);
    let response = host
        .client
        .post("/harvest/workflows/slot_flow/start")
        .json(&json!({
            "workflow_id": id_on(4, "slot_flow", driven, "q"),
            "input": true,
            "queue": "bulk",
        }))
        .send()
        .await;
    response.assert_status(201);
    let row = row_driving(&host, &[driven]).await;
    let id = row["worker_id"].as_str().expect("an id").to_owned();
    let pinned = wait_for(
        &host.client,
        &format!("/harvest/workers/{id}/pinned"),
        |body| body.as_array().is_some_and(|rows| rows.len() == 1),
    )
    .await;
    assert_eq!(pinned[0]["queue_name"], "bulk", "{pinned}");
    assert_eq!(pinned[0]["state"], "RUNNING", "{pinned}");
    host.close_all().await;
}

/// Add the registry row of a process that crashed while it drove `shards`.
/// Its last heartbeat is `age` old.
fn seed_crashed(dir: &Path, worker_id: &str, shards: &str, age: Duration) {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("control");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    let now = jiff::Timestamp::now().as_millisecond() - i64::try_from(age.as_millis()).unwrap();
    conn.execute(
        "INSERT INTO harvest_fleet_workers \
         (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, \
          max_concurrency, in_flight_count, host, version, status, build_id, labels, \
          max_concurrent_sessions, in_use_sessions, owner, pid, beat) \
         VALUES (?1, ?2, ?2, '[\"default\"]', ?3, 4, 1, 'elsewhere', '0.0.0', 'Active', \
          '', '{}', 0, 0, 'elsewhere', 1, 1)",
        rusqlite::params![worker_id, now, shards],
    )
    .expect("seed a worker row");
}

/// A process that crashed keeps its last row. Another process now drives
/// its slot. The detail and the pinned list of the crashed worker name
/// none of the work of the new driver.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_lost_its_slot_names_none_of_its_work() {
    WORKER_RELEASED.store(false, Ordering::Release);
    let _release = WorkerRelease;
    let dir = tempfile::tempdir().unwrap();
    let host = boot_beating(dir.path(), 4, None);
    let taken = slot(4096);
    let exec = start(
        &host.client,
        "worker_held",
        &id_on(4, "worker_held", taken, "lost"),
        json!(null),
    )
    .await;
    let row = row_driving(&host, &[taken]).await;
    let live = row["worker_id"].as_str().expect("an id").to_owned();
    // The heartbeat of the crashed process is fresh, so it is not stale yet.
    seed_crashed(
        dir.path(),
        "crashed",
        &format!("[{}]", taken.as_i32()),
        Duration::ZERO,
    );

    let detail = wait_for(&host.client, &format!("/harvest/workers/{live}"), |body| {
        body["active_task_ids"]
            .as_array()
            .is_some_and(|ids| !ids.is_empty())
    })
    .await;
    assert_eq!(detail["worker_id"], live.as_str(), "{detail}");
    let pinned = wait_for(
        &host.client,
        &format!("/harvest/workers/{live}/pinned"),
        |body| body.as_array().is_some_and(|rows| rows.len() == 1),
    )
    .await;
    assert_eq!(pinned[0]["execution_id"], exec.as_str(), "{pinned}");

    let response = host.client.get("/harvest/workers/crashed").send().await;
    response.assert_ok();
    let crashed: Value = response.json();
    assert_eq!(crashed["active_task_ids"], json!([]), "{crashed}");
    let response = host
        .client
        .get("/harvest/workers/crashed/pinned")
        .send()
        .await;
    response.assert_ok();
    let crashed: Value = response.json();
    assert_eq!(crashed, json!([]));
    WORKER_RELEASED.store(true, Ordering::Release);
    host.close_all().await;
}

/// A crashed process left a run in a slot that no process drives now. Its
/// heartbeat lapsed long ago. The first read of its row starts the stale
/// window on the clock of the reader. So a host clock that runs behind
/// never flags a live worker. Once that window ends, the detail reads the
/// worker as stale. Its pinned list then names no run, as a Postgres row
/// past its sticky lease.
#[tokio::test(flavor = "multi_thread")]
async fn a_lapsed_worker_pins_no_run() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot_beating(dir.path(), 4, None);
    let left = slot(0);
    let exec = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", left, "lapsed"),
        json!(true),
    )
    .await;
    host.close_open().await;
    seed_crashed(
        dir.path(),
        "lapsed",
        &format!("[{}]", left.as_i32()),
        Duration::from_secs(3600),
    );
    // The stale window of the host is two beats. The first poll starts it.
    let detail = wait_for(&host.client, "/harvest/workers/lapsed", |row| {
        row["health"] == "stale"
    })
    .await;
    assert_eq!(detail["active_task_ids"], json!([]), "{detail}");
    let response = host
        .client
        .get("/harvest/workers/lapsed/pinned")
        .send()
        .await;
    response.assert_ok();
    let pinned: Value = response.json();
    assert_eq!(pinned, json!([]));
    // The run is still live, so only the lapse of its driver empties the list.
    assert_eq!(state_of(&host.client, &exec).await, "RUNNING");
    let pinned: Value = response.json();
    assert_eq!(pinned, json!([]));
    host.close_all().await;
}

/// The workers page shows a queue pause of every slot file as fleet-wide.
/// No file reads as unreadable. Twin of the Postgres workers page, which
/// reads the holds of each shard.
#[tokio::test(flavor = "multi_thread")]
async fn the_workers_page_shows_a_pause_of_every_slot() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot_beating(dir.path(), 4, None);
    let page = host.client.get("/harvest/ui/workers").send().await;
    page.assert_ok();
    let html = String::from_utf8(page.body.clone()).unwrap();
    assert!(
        !html.contains("Queue dispatch paused"),
        "no hold yet: {html}"
    );

    let response = host
        .client
        .post("/harvest/admin/queues/default/pause")
        .json(&json!({ "reason": "drill" }))
        .send()
        .await;
    response.assert_ok();
    let page = host.client.get("/harvest/ui/workers").send().await;
    page.assert_ok();
    let html = String::from_utf8(page.body.clone()).unwrap();
    assert!(html.contains("Queue dispatch paused"), "the banner: {html}");
    assert!(html.contains("drill"), "the reason: {html}");
    assert!(
        !html.contains("PARTIALLY applied"),
        "the pause reaches each file: {html}"
    );
    assert!(
        !html.contains("Queue pause state incomplete"),
        "each file reads: {html}"
    );
    host.close_all().await;
}
