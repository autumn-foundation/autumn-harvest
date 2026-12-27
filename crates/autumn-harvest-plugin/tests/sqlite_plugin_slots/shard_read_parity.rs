//! Fan-out reads and admin writes in slot mode.
//!
//! A Postgres read that spans the shards reads each shard and names each
//! row by its shard. A shard that it cannot read makes the answer
//! `partial`, never empty. A hold with no shard scope reaches each shard.
//! Slot mode keeps these rules over its files. Each slot file is the shard
//! of its slot. The control file is the shard of the `UNENCODED` ids.

use std::collections::BTreeSet;

use super::*;

/// The shard id of the control file in slot mode.
const CONTROL: i64 = 0xFFFF;

/// The workflow ids of `body`, a list as a bare array or in its envelope.
fn listed(body: &Value) -> Vec<String> {
    body.as_array()
        .or_else(|| body["workflows"].as_array())
        .expect("a workflow list")
        .iter()
        .map(|row| row["id"].as_str().expect("an id").to_owned())
        .collect()
}

/// A legacy run with an `UNENCODED` id in the control file.
async fn legacy_run(host: &Host, workflow_id: &str) -> String {
    let outcome = host
        .control_harvest()
        .start(
            "slot_flow",
            json!(false),
            StartOptions::new().workflow_id(workflow_id),
        )
        .await
        .expect("a control start");
    assert_eq!(outcome.exec_id.shard(), ShardId::UNENCODED);
    outcome.exec_id.to_string()
}

async fn completed(host: &Host, exec: &str) {
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
}

/// The list and the count read every file. A page walk over the merged
/// list returns each run once. Twin of the Postgres
/// `ui_lists_workflows_across_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn list_and_count_report_each_shard_id() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let on_zero = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", slot(0), "zero"),
        json!(false),
    )
    .await;
    let on_half = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", slot(8192), "half"),
        json!(false),
    )
    .await;
    let legacy = legacy_run(&host, "legacy-list").await;
    for exec in [&on_zero, &on_half, &legacy] {
        completed(&host, exec).await;
    }
    let every: BTreeSet<String> = [&on_zero, &on_half, &legacy].into_iter().cloned().collect();

    let response = host
        .client
        .get("/harvest/workflows?workflow_name=slot_flow")
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert!(body.is_array(), "a complete list is a bare array: {body}");
    assert_eq!(listed(&body).into_iter().collect::<BTreeSet<_>>(), every);

    let mut walked = Vec::new();
    let mut path = "/harvest/workflows?workflow_name=slot_flow&page_size=1".to_owned();
    for _ in 0..10 {
        let response = host.client.get(&path).send().await;
        response.assert_ok();
        let page: Value = response.json();
        assert_eq!(page["status"], "complete", "{page}");
        walked.extend(listed(&page));
        let Some(cursor) = page["next_cursor"].as_str() else {
            break;
        };
        path = format!("/harvest/workflows?workflow_name=slot_flow&page_size=1&cursor={cursor}");
    }
    assert_eq!(walked.len(), 3, "each run once: {walked:?}");
    assert_eq!(walked.into_iter().collect::<BTreeSet<_>>(), every);

    let response = host
        .client
        .get("/harvest/workflows/count?workflow_name=slot_flow")
        .send()
        .await;
    response.assert_ok();
    let count: Value = response.json();
    assert_eq!(count["total"], 3, "{count}");
    assert_eq!(count["status"], "complete", "{count}");
    host.close_all().await;
}

/// A slot that another host owns makes a fan-out read `partial`. It names
/// the slot, and the rows of the other files still show. The run count
/// reads that slot through its owner, so it counts both runs. Twins of the
/// Postgres fan-out degradation tests and `workflow_count_reads_each_shard`.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_of_another_host_is_partial_not_empty() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let here = start(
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
    completed(&a, &here).await;

    let response = a.client.get("/harvest/workflows").send().await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(body["status"], "partial", "{body}");
    assert_eq!(listed(&body), vec![here.clone()], "{body}");
    assert_eq!(body["unavailable_shards"][0]["shard_id"], 8192, "{body}");

    let response = a.client.get("/harvest/workflows/count").send().await;
    response.assert_ok();
    let count: Value = response.json();
    assert_eq!(count["status"], "complete", "{count}");
    assert_eq!(count["total"], 2, "{count}");
    assert_eq!(count["unavailable_shards"], json!([]), "{count}");

    for path in ["/harvest/admin/schedules", "/harvest/dags"] {
        let response = a.client.get(path).send().await;
        response.assert_ok();
        let body: Value = response.json();
        assert_eq!(body["status"], "partial", "{path}: {body}");
        assert_eq!(
            body["unavailable_shards"][0]["shard_id"], 8192,
            "{path}: {body}"
        );
    }
    a.close_all().await;
    b.close_all().await;
}

/// The schedule list, the DAG list and the held starts read the slot that
/// holds each row. A held start names its slot. Twin of the Postgres
/// schedule and admission fan-out reads.
#[tokio::test(flavor = "multi_thread")]
async fn schedules_dags_batch_and_admission_views_report_each_shard() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let host = boot_plugin(
        dir.path(),
        "a",
        plugin(N, &control).workflow_schedule(dag_schedule(Duration::from_secs(3600))),
    );
    let home = router(N).pick_for_dag("slot_dag");
    let deadline = Instant::now() + Duration::from_secs(15);
    while schedule_names(&host.slot_file(home)).is_empty() {
        assert!(Instant::now() < deadline, "the home slot holds no schedule");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let response = host.client.get("/harvest/admin/schedules").send().await;
    response.assert_ok();
    let schedules: Value = response.json();
    let names: Vec<&str> = schedules
        .as_array()
        .expect("a complete list is a bare array")
        .iter()
        .filter_map(|entry| entry["name"].as_str())
        .collect();
    assert_eq!(names, vec!["slot_dag"], "{schedules}");

    let off_default = (home != router(N).default_shard()).then_some(home);
    let id = autumn_harvest_sqlite::schedule_id_on("slot_dag", off_default);
    host.client
        .post(&format!("/harvest/admin/schedules/{id}/pause"))
        .json(&json!({ "reason": "drill" }))
        .send()
        .await
        .assert_ok();
    let response = host.client.get("/harvest/dags").send().await;
    response.assert_ok();
    let dags: Value = response.json();
    let dag = dags
        .as_array()
        .expect("a complete list is a bare array")
        .iter()
        .find(|dag| dag["name"] == "slot_dag")
        .expect("the DAG")
        .clone();
    assert_eq!(dag["is_paused"], true, "{dags}");

    let key = "held-key";
    let response = host
        .client
        .post("/harvest/workflows/slot_debounced_long/start")
        .json(&json!({ "input": { "k": key } }))
        .send()
        .await;
    assert!(response.status.is_success(), "{}", response.status);
    let held_on = router(N).pick_for_new_workflow("slot_debounced_long", key);
    let response = host.client.get("/harvest/admin/debounce").send().await;
    response.assert_ok();
    let held: Value = response.json();
    let rows = held.as_array().expect("a list");
    assert_eq!(rows.len(), 1, "{held}");
    assert_eq!(rows[0]["debounce_key"], key, "{held}");
    assert_eq!(rows[0]["shard_id"], i64::from(held_on.as_i32()), "{held}");
    host.close_all().await;
}

/// The shard ids of the `shards` entries of `body`.
fn shard_ids(body: &Value) -> BTreeSet<i64> {
    body["shards"]
        .as_array()
        .expect("shards")
        .iter()
        .map(|shard| shard["shard_id"].as_i64().expect("a shard id"))
        .collect()
}

/// A queue pause with no shard scope holds the queue on every slot and on
/// the control file, a slot with no file yet included. A run that lands on
/// such a slot later waits for the resume. Twin of the Postgres fleet-wide
/// queue pause.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_pause_reaches_every_slot() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let every: BTreeSet<i64> = fleet_slot_shards(N)
        .unwrap()
        .iter()
        .map(|slot| i64::from(slot.as_i32()))
        .chain([CONTROL])
        .collect();

    let response = host
        .client
        .post("/harvest/admin/queues/default/pause")
        .json(&json!({ "reason": "drill" }))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(shard_ids(&body), every, "{body}");

    let response = host.client.get("/harvest/admin/queues/paused").send().await;
    response.assert_ok();
    let paused: Value = response.json();
    assert_eq!(paused["status"], "complete", "{paused}");
    assert_eq!(shard_ids(&paused["paused_queues"][0]), every, "{paused}");

    let workflow_id = id_on(N, "slot_flow", slot(12288), "late");
    let exec = start(&host.client, "slot_flow", &workflow_id, json!(false)).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(state_of(&host.client, &exec).await, "RUNNING");

    let response = host
        .client
        .post("/harvest/admin/queues/default/resume")
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(shard_ids(&body), every, "{body}");
    completed(&host, &exec).await;
    assert_replays(
        &slot_harvest(&host, slot(12288)).await,
        &exec,
        slot_flow_info(),
    )
    .await;
    host.close_all().await;
}

/// The shard ids of the `exports` of a batch export body.
fn exported_shards(body: &Value) -> BTreeSet<i64> {
    body["exports"]
        .as_array()
        .expect("exports")
        .iter()
        .map(|export| export["shard_id"].as_i64().expect("a shard id"))
        .collect()
}

/// A history export names the shard of its run, and the batch export and
/// the sample read every file. Twin of the Postgres batch export that reads
/// each shard.
#[tokio::test(flavor = "multi_thread")]
async fn history_exports_read_each_slot_and_name_its_shard() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let on_zero = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", slot(0), "zero"),
        json!(false),
    )
    .await;
    let on_half = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", slot(8192), "half"),
        json!(false),
    )
    .await;
    let legacy = legacy_run(&host, "legacy-export").await;
    for exec in [&on_zero, &on_half, &legacy] {
        completed(&host, exec).await;
    }

    let response = host
        .client
        .get(&format!("/harvest/workflows/{on_half}/history/export"))
        .send()
        .await;
    response.assert_ok();
    let document: Value = response.json();
    assert_eq!(document["shard_id"], 8192, "{document}");

    let response = host
        .client
        .get("/harvest/admin/history/exports?workflow_name=slot_flow")
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(
        exported_shards(&body),
        BTreeSet::from([0, 8192, CONTROL]),
        "{body}"
    );

    let response = host
        .client
        .get("/harvest/admin/history/export-sample?workflow_name=slot_flow")
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    // The sample reads in-flight runs only, so it names the files it read.
    assert_eq!(
        body["shard_coverage"]["inspected_shards"],
        json!([0, 4096, 8192, 12288, CONTROL]),
        "{body}"
    );
    assert_eq!(body["status"], "complete", "{body}");
    host.close_all().await;
}

/// The `shard_id` of each entry of `rows`.
fn row_shards(rows: &Value) -> BTreeSet<i64> {
    rows.as_array()
        .expect("an array")
        .iter()
        .map(|row| row["shard_id"].as_i64().expect("a shard id"))
        .collect()
}

/// The admin reports read every file and name it by its shard. Twin of the
/// Postgres reports that inspect each shard.
#[tokio::test(flavor = "multi_thread")]
async fn admin_reports_read_each_slot() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let on_half = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", slot(8192), "report"),
        json!(false),
    )
    .await;
    completed(&host, &on_half).await;
    let all = BTreeSet::from([0, 4096, 8192, 12288, CONTROL]);

    let response = host
        .client
        .get("/harvest/admin/external-handoffs")
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(
        body["shard_coverage"]["inspected_shards"],
        json!([0, 4096, 8192, 12288, CONTROL]),
        "{body}"
    );

    let response = host
        .client
        .get("/harvest/admin/version-gates/usage")
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(row_shards(&body["shards"]), all, "{body}");

    let response = host
        .client
        .get("/harvest/admin/codec/rotation")
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    let shards = row_shards(&body["shards"]);
    assert!(
        shards.contains(&8192) && shards.contains(&CONTROL),
        "{body}"
    );
    host.close_all().await;
}

/// A fan-out reads a deployment with more slot files than `max_open`. Each
/// read opens one slot file, reads it and lets it close before it opens the
/// next. So every slot answers, and no slot is unavailable for room.
#[tokio::test(flavor = "multi_thread")]
async fn a_fan_out_reads_more_slot_files_than_max_open() {
    const SLOTS: u32 = 128;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", SLOTS, None);
    let max_open = host.harvest().database_fleet().max_open();
    let slots = fleet_slot_shards(SLOTS).expect("a slot count");
    let with_files = max_open + 4;
    assert!(
        slots.len() >= with_files,
        "the test needs more slots than max_open"
    );
    for shard in &slots[..with_files] {
        drop(slot_harvest(&host, *shard).await);
    }
    host.close_open().await;
    let all: BTreeSet<i64> = slots
        .iter()
        .map(|shard| i64::from(shard.as_i32()))
        .chain([CONTROL])
        .collect();

    let response = host.client.get("/harvest/workflows/count").send().await;
    response.assert_ok();
    let count: Value = response.json();
    assert_eq!(count["status"], "complete", "{count}");
    assert_eq!(count["total"], 0, "{count}");

    let response = host.client.get("/harvest/workflows").send().await;
    response.assert_ok();
    let body: Value = response.json();
    assert!(body.is_array(), "a complete list is a bare array: {body}");

    let response = host
        .client
        .get("/harvest/admin/version-gates/usage")
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(row_shards(&body["shards"]), all, "{body}");
    assert!(
        body["shards"]
            .as_array()
            .expect("the shards")
            .iter()
            .all(|row| row["error"].is_null()),
        "{body}"
    );
    host.close_all().await;
}

/// The count of engine opens of each fleet file, by its path.
#[derive(Default)]
struct OpenCount(std::sync::Mutex<std::collections::BTreeMap<PathBuf, usize>>);

impl autumn_web::db::fleet::FleetLifecycle for OpenCount {
    fn on_open(&self, db: &autumn_web::db::fleet::FleetDatabase) -> Result<(), String> {
        *self
            .0
            .lock()
            .unwrap()
            .entry(db.path().to_path_buf())
            .or_default() += 1;
        Ok(())
    }
}

impl OpenCount {
    /// Count the opens of the fleet of `host` from now on.
    fn install(host: &Host) -> std::sync::Arc<Self> {
        let count = std::sync::Arc::new(Self::default());
        host.harvest()
            .database_fleet()
            .add_lifecycle(std::sync::Arc::clone(&count) as _);
        count
    }

    /// The opens of the file of `slot`.
    fn of(&self, host: &Host, slot: ShardId) -> usize {
        let key = FleetDbKey::slot(u16::try_from(slot.as_i32()).unwrap()).unwrap();
        let path = host.harvest().database_fleet().path_of(&key);
        self.0.lock().unwrap().get(&path).copied().unwrap_or(0)
    }
}

/// A fan-out keeps the files that it opened while the fleet has room. A
/// second read then opens no file again.
#[tokio::test(flavor = "multi_thread")]
async fn a_fan_out_keeps_its_files_open_while_the_fleet_has_room() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let slots = fleet_slot_shards(4).expect("a slot count");
    for shard in &slots {
        drop(slot_harvest(&host, *shard).await);
    }
    host.close_open().await;
    let opens = OpenCount::install(&host);

    for _ in 0..3 {
        let response = host.client.get("/harvest/workflows/count").send().await;
        response.assert_ok();
        let count: Value = response.json();
        assert_eq!(count["status"], "complete", "{count}");
    }
    for shard in &slots {
        assert_eq!(opens.of(&host, *shard), 1, "slot {shard:?} opened once");
    }
    host.close_all().await;
}

/// A batch export loads its candidates in time order over two slot files.
/// It opens each file once, so a load never needs a second open of a file
/// that its candidate read already opened.
#[tokio::test(flavor = "multi_thread")]
async fn a_history_export_opens_each_slot_file_once() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let (x, y) = (slot(0), slot(8192));
    for (index, target) in [x, y, x, y].into_iter().enumerate() {
        let exec = start(
            &host.client,
            "slot_flow",
            &id_on(4, "slot_flow", target, &format!("turn{index}")),
            json!(false),
        )
        .await;
        completed(&host, &exec).await;
    }
    host.close_open().await;
    let opens = OpenCount::install(&host);

    let response = host
        .client
        .get("/harvest/admin/history/exports?workflow_name=slot_flow")
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(body["exports"].as_array().map(Vec::len), Some(4), "{body}");
    assert_eq!(opens.of(&host, x), 1, "{body}");
    assert_eq!(opens.of(&host, y), 1, "{body}");
    host.close_all().await;
}

// ── GET /admin/shards/health ─────────────────────────────────────────────────

/// The heartbeat interval of a health test host. The stale window is twice
/// as long.
const HEALTH_BEAT: Duration = Duration::from_millis(100);

/// Boot a host of `plugin` with a short heartbeat.
fn boot_health(
    dir: &Path,
    name: &str,
    plugin: HarvestPlugin,
    ownership: Option<(&str, &str)>,
) -> Host {
    let plugin = plugin.worker(autumn_harvest::builder::WorkerConfig {
        worker_heartbeat_interval: HEALTH_BEAT,
        ..autumn_harvest::builder::WorkerConfig::default()
    });
    boot_with(dir, name, plugin, ownership, |_config| {})
}

/// The health report of `host`, once `done` accepts it.
async fn health_until(host: &Host, done: impl Fn(&Value) -> bool) -> Value {
    let body = wait_for(&host.client, "/harvest/admin/shards/health", done).await;
    super::wire_contract::shard_health_shape(&body);
    body
}

/// The row of `shard_id` in a health report.
fn health_row(body: &Value, shard_id: i64) -> &Value {
    body["shards"]
        .as_array()
        .expect("shards is a list")
        .iter()
        .find(|row| row["shard_id"] == shard_id)
        .unwrap_or_else(|| panic!("missing shard {shard_id}: {body}"))
}

/// The text items of the array `field` of `row`.
fn texts(row: &Value, field: &str) -> Vec<String> {
    row[field]
        .as_array()
        .unwrap_or_else(|| panic!("{field} is a list: {row}"))
        .iter()
        .map(|item| item.as_str().expect("a string").to_owned())
        .collect()
}

/// Whether `row` carries the reason code `code`.
fn has_reason(row: &Value, code: &str) -> bool {
    texts(row, "reason_codes")
        .iter()
        .any(|reason| reason == code)
}

/// The id of the registry row of `host`, once its first beat lands.
async fn own_worker(host: &Host) -> String {
    let rows = wait_for(&host.client, "/harvest/workers", |body| {
        body.as_array().is_some_and(|rows| !rows.is_empty())
    })
    .await;
    rows[0]["worker_id"].as_str().expect("an id").to_owned()
}

/// Drain the worker `id` of `host`, and wait until it stopped. Its slot
/// files then have no driver.
async fn drain_until_stopped(host: &Host, id: &str) {
    let deadline = (jiff::Timestamp::now() + jiff::SignedDuration::from_millis(300)).to_string();
    let response = host
        .client
        .post(&format!("/harvest/workers/{id}/drain"))
        .json(&json!({ "deadline_at": deadline }))
        .send()
        .await;
    response.assert_ok();
    wait_for(&host.client, &format!("/harvest/workers/{id}"), |row| {
        row["status"] == "Stopped"
    })
    .await;
}

/// A connection to the control database of `dir`.
fn control_db(dir: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("control database");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// Add the registry row of a sibling process with a heartbeat at
/// `heartbeat_ms`. It drives no slot now.
fn seed_sibling(dir: &Path, worker_id: &str, heartbeat_ms: i64) {
    control_db(dir)
        .execute(
            "INSERT INTO harvest_fleet_workers \
             (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, \
              max_concurrency, in_flight_count, host, version, status, build_id, labels, \
              max_concurrent_sessions, in_use_sessions, owner, pid, beat) \
             VALUES (?1, ?2, ?2, '[\"default\"]', '[]', 4, 0, 'sibling', '0.0.0', 'Active', \
              '', '{}', 0, 0, 'sibling', 1, 1)",
            rusqlite::params![worker_id, heartbeat_ms],
        )
        .expect("seed a sibling row");
}

/// Twin of `shard_health_integration::three_shard_rollout_gate_tracks_missing_added_and_stale_worker_coverage`.
///
/// Two slots and the control file are three shards. Each is writable, so
/// each gates the report. A live process may drive each slot of its owner,
/// so it covers each shard. A drain leaves each queue uncovered. A live
/// sibling covers the shards again. A stale sibling degrades them.
#[tokio::test(flavor = "multi_thread")]
async fn three_slot_rollout_gate_tracks_missing_added_and_stale_worker_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let host = boot_health(dir.path(), "a", plugin(2, &control), None);
    let exec = start(
        &host.client,
        "slot_flow",
        &id_on(2, "slot_flow", slot(8192), "gate"),
        json!(false),
    )
    .await;
    completed(&host, &exec).await;
    assert_replays(
        &slot_harvest(&host, slot(8192)).await,
        &exec,
        slot_flow_info(),
    )
    .await;

    let body = health_until(&host, |body| body["overall_readiness"] == "ready").await;
    let shard_ids: Vec<i64> = body["shards"]
        .as_array()
        .expect("a list")
        .iter()
        .filter_map(|row| row["shard_id"].as_i64())
        .collect();
    assert_eq!(shard_ids, vec![0, 8192, CONTROL], "{body}");
    assert_eq!(
        texts(health_row(&body, 0), "roles"),
        vec!["readable", "writable", "default"],
        "{body}"
    );
    assert_eq!(
        texts(health_row(&body, 8192), "roles"),
        vec!["readable", "writable"],
        "{body}"
    );
    assert_eq!(
        texts(health_row(&body, CONTROL), "roles"),
        vec!["readable", "writable"],
        "{body}"
    );

    let id = own_worker(&host).await;
    drain_until_stopped(&host, &id).await;
    let body = health_until(&host, |body| body["overall_readiness"] == "degraded").await;
    for shard in [0, 8192, CONTROL] {
        let row = health_row(&body, shard);
        assert_eq!(row["readiness"], "degraded", "{row}");
        assert!(has_reason(row, "worker_queue_uncovered"), "{row}");
    }

    let later = jiff::Timestamp::now().as_millisecond() + 3_600_000;
    seed_sibling(dir.path(), "sibling-1", later);
    let body = health_until(&host, |body| body["overall_readiness"] == "ready").await;
    for shard in [0, 8192, CONTROL] {
        assert_eq!(health_row(&body, shard)["readiness"], "ready", "{body}");
    }

    let earlier = jiff::Timestamp::now().as_millisecond() - 3_600_000;
    control_db(dir.path())
        .execute(
            "UPDATE harvest_fleet_workers SET last_heartbeat_at = ?1 WHERE worker_id = 'sibling-1'",
            [earlier],
        )
        .expect("age the sibling");
    let body = health_until(&host, |body| {
        body["overall_readiness"] == "degraded"
            && body["shards"]
                .as_array()
                .is_some_and(|rows| rows.iter().all(|row| row["stale_worker_count"] == 2))
    })
    .await;
    for shard in [0, 8192, CONTROL] {
        let row = health_row(&body, shard);
        assert!(has_reason(row, "worker_health_stale"), "{row}");
        assert!(has_reason(row, "worker_queue_uncovered"), "{row}");
    }
    host.close_all().await;
}

/// Add a `PENDING` task of the queue `default`, due now, to the closed slot
/// file at `path`. No driver claims it.
fn strand_task(path: &Path) {
    let conn = rusqlite::Connection::open(path).expect("the slot file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    let now = jiff::Timestamp::now().as_millisecond() - 1000;
    conn.execute(
        "INSERT INTO harvest_tasks \
         (task_id, exec_id, activity_id, name, input_json, queue, state, attempt, run_at, \
          seq, scheduled_at) \
         VALUES ('stranded-1', ?1, 'activity-1', 'whereami', 'null', 'default', 'PENDING', \
          0, ?2, 1, ?2)",
        rusqlite::params![uuid::Uuid::new_v4().to_string(), now],
    )
    .expect("a stranded task");
}

/// Twin of the Postgres stranded-pending gate, `no_live_worker`.
///
/// A drained host drives no slot. A slot with a claimable task and no live
/// process that may drive it reports the stranded task. Its blocking
/// reason asks to restore the worker, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn an_undriven_slot_reports_stranded_pending() {
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let host = boot_health(dir.path(), "a", plugin(2, &control), None);
    let exec = start(
        &host.client,
        "slot_flow",
        &id_on(2, "slot_flow", slot(8192), "strand"),
        json!(false),
    )
    .await;
    completed(&host, &exec).await;
    let id = own_worker(&host).await;
    drain_until_stopped(&host, &id).await;
    strand_task(&host.slot_file(slot(8192)));

    let body = health_until(&host, |body| {
        body["shards"].as_array().is_some_and(|rows| {
            rows.iter()
                .any(|row| row["queue_depth"]["total_pending"] == 1)
        })
    })
    .await;
    let stranded = health_row(&body, 8192);
    assert_eq!(
        stranded["queue_depth"]["by_queue"]["default"], 1,
        "{stranded}"
    );
    assert_eq!(stranded["readiness"], "degraded", "{stranded}");
    assert!(has_reason(stranded, "no_live_worker"), "{stranded}");
    assert!(
        texts(stranded, "blocking_reasons")
            .iter()
            .any(|reason| reason.starts_with("1 claimable task(s) queued")),
        "{stranded}"
    );
    let empty = health_row(&body, 0);
    assert_eq!(empty["queue_depth"]["total_pending"], 0, "{empty}");
    assert!(!has_reason(empty, "no_live_worker"), "{empty}");
    host.close_all().await;
}

/// A slot that another host owns cannot be read here. It is an unavailable
/// row, and the rows of this host still report. Twin of
/// `shard_health_integration::unreachable_shard_returns_partial_health_for_reachable_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_of_another_host_is_unreachable_and_the_rest_report() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_health(
        dir.path(),
        "a",
        plugin(2, &dir.path().join("a.harvest.db")),
        Some(("host-a", "0-8191")),
    );
    let b = boot_health(
        dir.path(),
        "b",
        plugin(2, &dir.path().join("b.harvest.db")),
        Some(("host-b", "8192-16383")),
    );
    start(
        &b.client,
        "slot_flow",
        &id_on(2, "slot_flow", slot(8192), "far"),
        json!(false),
    )
    .await;

    let body = health_until(&a, |body| {
        health_row(body, 0)["readiness"] == "ready"
            && health_row(body, 8192)["readiness"] == "unavailable"
    })
    .await;
    assert_eq!(body["overall_readiness"], "unavailable", "{body}");
    let near = health_row(&body, 0);
    assert_eq!(near["reachable"], true, "{near}");
    let far = health_row(&body, 8192);
    assert_eq!(far["reachable"], false, "{far}");
    assert_eq!(
        texts(far, "reason_codes"),
        vec!["shard_unreachable"],
        "{far}"
    );
    a.close_all().await;
    b.close_all().await;
}

/// A slot that holds an active schedule needs a live driver, as a Postgres
/// shard with schedules needs a running scheduler. Twin of
/// `shard_health_integration::stale_scheduler_coverage_makes_scheduled_writable_shard_degraded`.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_with_schedules_needs_a_live_driver() {
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let host = boot_health(
        dir.path(),
        "a",
        plugin(2, &control).workflow_schedule(dag_schedule(Duration::from_secs(3600))),
        None,
    );
    let home = router(2).pick_for_dag("slot_dag").as_i32();
    let body = health_until(&host, |body| {
        health_row(body, i64::from(home))["scheduler"]["schedule_count"] == 1
            && body["overall_readiness"] == "ready"
    })
    .await;
    let row = health_row(&body, i64::from(home));
    assert_eq!(row["scheduler"]["enabled"], true, "{row}");
    assert_eq!(row["scheduler"]["running"], true, "{row}");

    let id = own_worker(&host).await;
    drain_until_stopped(&host, &id).await;
    let body = health_until(&host, |body| {
        health_row(body, i64::from(home))["scheduler"]["running"] == false
    })
    .await;
    let row = health_row(&body, i64::from(home));
    assert_eq!(row["scheduler"]["ready"], false, "{row}");
    assert!(has_reason(row, "scheduler_not_running"), "{row}");
    let other = if home == 0 { 8192 } else { 0 };
    let quiet = health_row(&body, other);
    assert_eq!(quiet["scheduler"]["enabled"], false, "{quiet}");
    assert!(!has_reason(quiet, "scheduler_not_running"), "{quiet}");
    host.close_all().await;
}
