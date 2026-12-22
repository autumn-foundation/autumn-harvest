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
/// the slot, and the rows of the other files still show. Twin of the
/// Postgres fan-out degradation tests.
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
    assert_eq!(count["status"], "partial", "{count}");
    assert_eq!(count["total"], 1, "{count}");
    assert_eq!(count["unavailable_shards"][0]["shard_id"], 8192, "{count}");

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
    let mut runs = Vec::new();
    for (index, target) in [x, y, x, y].into_iter().enumerate() {
        let exec = start(
            &host.client,
            "slot_flow",
            &id_on(4, "slot_flow", target, &format!("turn{index}")),
            json!(false),
        )
        .await;
        completed(&host, &exec).await;
        runs.push(exec);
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
