//! The completion trigger routes and the DAG patch route in slot mode.
//!
//! A Postgres trigger create writes the row to every shard, and a failed
//! shard restores the shards that took it. Slot mode keeps those rules
//! over its files. Each slot file and the control file take the row. The
//! terminal transaction of a run in a slot file reads it there. A DAG
//! patch changes the schedule row of the DAG in its home slot file. The
//! Postgres patch changes the row of its shard in the same way. A retention
//! run-now queues a pass on every file, as the Postgres pass reads every
//! shard.

use super::*;

/// The source of each trigger of this module. It returns its input.
#[workflow]
async fn slot_trig_src(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The target of each trigger of this module. It returns its input.
#[workflow]
async fn slot_trig_copy(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The workflows of this module.
pub fn workflows() -> Vec<WorkflowInfo> {
    vec![slot_trig_src_info(), slot_trig_copy_info()]
}

/// The route of each trigger write and read.
const TRIGGERS: &str = "/harvest/admin/completion-triggers";

/// The slot whose file fails in each failure test.
const BROKEN: ShardId = slot(8192);

/// The body of a create of the trigger `id` from `slot_trig_src` to
/// `slot_trig_copy`.
fn create_body(id: uuid::Uuid) -> Value {
    json!({
        "id": id,
        "source_workflow_name": "slot_trig_src",
        "terminal_states": ["Completed"],
        "target_workflow_name": "slot_trig_copy",
        "input_mapping": { "type": "Passthrough" },
    })
}

/// Open the Harvest file at `path` for a test read or write.
fn open(path: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// The source and target types of each trigger row of the file at `path`,
/// by id. A missing file holds none.
fn trigger_rows(path: &Path) -> Vec<(String, String, String)> {
    if !path.exists() {
        return Vec::new();
    }
    let conn = open(path);
    let mut select = conn
        .prepare(
            "SELECT id, source_workflow_name, target_workflow_name \
             FROM harvest_completion_triggers WHERE is_static = 0 ORDER BY id",
        )
        .expect("prepare");
    let rows = select
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .expect("query");
    rows.collect::<Result<_, _>>().expect("rows")
}

/// The control file and the file of each slot of a four-slot host.
fn every_file(host: &Host) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fleet_slot_shards(4)
        .unwrap()
        .into_iter()
        .map(|target| host.slot_file(target))
        .collect();
    files.push(host.control.clone());
    files
}

/// One `slot_flow` run on each slot, so each slot file exists.
async fn a_file_on_each_slot(host: &Host) {
    for target in fleet_slot_shards(4).unwrap() {
        let id = id_on(4, "slot_flow", target, "trig-file");
        start(&host.client, "slot_flow", &id, json!(false)).await;
    }
}

/// Make the file at `path` refuse each write that `events` names, such as
/// `BEFORE INSERT ON harvest_completion_triggers`.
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

/// Wait until the file at `path` holds a `slot_trig_copy` run with the
/// workflow id `workflow_id`.
async fn wait_for_target(path: &Path, workflow_id: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !workflow_ids_in(path, "slot_trig_copy").contains(&workflow_id.to_owned()) {
        assert!(
            Instant::now() < deadline,
            "no trigger target {workflow_id} in {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A route trigger reaches the control file and every slot file. A source
/// run in a slot file that is not the default fires it. The list shows one
/// row. Twin of `test_trigger_cross_shard` and of the shard write of
/// `test_completion_triggers_crud_api`.
#[tokio::test(flavor = "multi_thread")]
async fn a_route_trigger_reaches_every_slot_file_and_fires_there() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let id = uuid::Uuid::new_v4();

    let (status, body) = post(&host.client, TRIGGERS, &create_body(id)).await;
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["id"], json!(id.to_string()), "{body}");
    let expected = vec![(
        id.to_string(),
        "slot_trig_src".to_owned(),
        "slot_trig_copy".to_owned(),
    )];
    for path in every_file(&host) {
        assert_eq!(trigger_rows(&path), expected, "{}", path.display());
    }
    let response = host.client.get(TRIGGERS).send().await;
    response.assert_ok();
    let listed: Value = response.json();
    let ids: Vec<&str> = listed
        .as_array()
        .expect("a list")
        .iter()
        .filter_map(|row| row["id"].as_str())
        .collect();
    assert_eq!(
        ids,
        vec![id.to_string()],
        "one row for each trigger: {listed}"
    );

    let away = slot(8192);
    let source = start(
        &host.client,
        "slot_trig_src",
        &id_on(4, "slot_trig_src", away, "trig-src"),
        json!({ "n": 1 }),
    )
    .await;
    wait_for_target(
        &host.slot_file(away),
        &format!("completion-trigger-{id}-{source}"),
    )
    .await;
    host.close_all().await;
}

/// A trigger that a one-file deployment created reaches a slot file that
/// opens after the move to slot mode. The open reads the route triggers of
/// the control file, so a run in that slot fires the trigger.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_file_that_opens_after_the_create_reads_the_control_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let single = || {
        HarvestPlugin::new()
            .workflows(workflows())
            .workflows(workflows![slot_flow])
            .activities(activities![whereami])
            .sqlite_path(&control)
            .api("/harvest")
    };
    let host = boot_plugin(dir.path(), "a", single());
    let id = uuid::Uuid::new_v4();
    let (status, body) = post(&host.client, TRIGGERS, &create_body(id)).await;
    assert_eq!(status, 201, "{body}");
    stop(host).await;

    let host = boot_plugin(dir.path(), "a", single().sqlite_slots(4));
    let away = slot(4096);
    assert!(!host.slot_file(away).exists(), "the slot file opens later");
    let source = start(
        &host.client,
        "slot_trig_src",
        &id_on(4, "slot_trig_src", away, "late-src"),
        json!({ "n": 2 }),
    )
    .await;
    wait_for_target(
        &host.slot_file(away),
        &format!("completion-trigger-{id}-{source}"),
    )
    .await;
    host.close_all().await;
}

/// A create that one slot file refuses fails, and no file keeps the new
/// row. The files before the refused one took it, so the route restores
/// them. Twin of `test_trigger_compensating_rollback`.
#[tokio::test(flavor = "multi_thread")]
async fn a_create_that_one_slot_file_refuses_restores_every_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    a_file_on_each_slot(&host).await;
    refuse(
        &host.slot_file(BROKEN),
        &["BEFORE INSERT ON harvest_completion_triggers"],
    );
    let id = uuid::Uuid::new_v4();

    let (status, body) = post(&host.client, TRIGGERS, &create_body(id)).await;
    assert_ne!(status, 201, "{body}");
    assert!(body.to_string().contains("shard 8192"), "{body}");
    for path in every_file(&host) {
        assert_eq!(trigger_rows(&path), [], "{}", path.display());
    }
    host.close_all().await;
}

/// Insert the route trigger `id` from `source` to `target` into the file
/// at `path`, as an older create left it.
fn put_row(path: &Path, id: uuid::Uuid, source: &str, target: &str) {
    open(path)
        .execute(
            "INSERT INTO harvest_completion_triggers (id, source_workflow_name, \
               terminal_states, target_workflow_name, input_mapping, queue_name, is_static, \
               created_at_us, updated_at_us, condition) \
             VALUES (?1, ?2, '[\"Completed\"]', ?3, '{\"type\":\"Passthrough\"}', NULL, 0, \
                     1, 1, NULL)",
            rusqlite::params![id.to_string(), source, target],
        )
        .expect("insert a trigger row");
}

/// A replace that one slot file refuses fails, and every file keeps the
/// old definition. Twin of
/// `test_trigger_compensating_rollback_restores_existing`.
#[tokio::test(flavor = "multi_thread")]
async fn a_replace_that_one_slot_file_refuses_restores_the_old_row() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    a_file_on_each_slot(&host).await;
    let id = uuid::Uuid::new_v4();
    for path in every_file(&host) {
        put_row(&path, id, "slot_flow", "slot_flow");
    }
    refuse(
        &host.slot_file(BROKEN),
        &["BEFORE UPDATE ON harvest_completion_triggers"],
    );

    let (status, body) = post(&host.client, TRIGGERS, &create_body(id)).await;
    assert_ne!(status, 201, "{body}");
    let initial = vec![(
        id.to_string(),
        "slot_flow".to_owned(),
        "slot_flow".to_owned(),
    )];
    for path in every_file(&host) {
        assert_eq!(trigger_rows(&path), initial, "{}", path.display());
    }
    host.close_all().await;
}

/// A restore that fails is reported. Slot `BROKEN` refuses the insert, so
/// the route restores the files before it. The first slot file refuses the
/// delete, so it keeps the new row, and the answer names its shard. Twin of
/// `test_trigger_failed_restore_names_the_unrestored_shard`.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_restore_names_the_unrestored_slot() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    a_file_on_each_slot(&host).await;
    let first = fleet_slot_shards(4).unwrap()[0];
    refuse(
        &host.slot_file(first),
        &["BEFORE DELETE ON harvest_completion_triggers"],
    );
    refuse(
        &host.slot_file(BROKEN),
        &["BEFORE INSERT ON harvest_completion_triggers"],
    );
    let id = uuid::Uuid::new_v4();

    let (status, body) = post(&host.client, TRIGGERS, &create_body(id)).await;
    assert_ne!(status, 201, "{body}");
    let text = body.to_string();
    assert!(text.contains(&id.to_string()), "{body}");
    assert!(
        text.contains(&format!("unrestored shards: [{}]", first.as_i32())),
        "{body}"
    );
    assert_eq!(trigger_rows(&host.slot_file(first)).len(), 1);
    host.close_all().await;
}

/// `PATCH /dags/{dag_name}` with `body`, as status and JSON body.
async fn patch_dag(client: &TestClient, body: &Value) -> (u16, Value) {
    let response = client
        .patch("/harvest/dags/slot_dag")
        .json(body)
        .send()
        .await;
    let status = response.status.as_u16();
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// A DAG patch sets and clears the override of the schedule row in the
/// home slot file of the DAG. A pause holds that row. Twin of
/// `harvest_api_patch_dag_sets_and_clears_a_schedule_override`.
#[tokio::test(flavor = "multi_thread")]
async fn a_dag_patch_changes_the_schedule_row_of_the_home_slot() {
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

    let (status, body) = patch_dag(
        &host.client,
        &json!({ "schedule_expr": "interval:60", "reason": "drill" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["schedule_expr"], "interval:60", "{body}");

    let (status, body) = patch_dag(&host.client, &json!({ "paused": true })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["is_paused"], true, "{body}");
    let row = schedules_in(&host.slot_file(home))
        .into_iter()
        .find(|row| row.workflow_name == "slot_dag")
        .expect("the DAG schedule row");
    assert!(row.paused, "the home slot row is paused");

    let (status, body) = patch_dag(&host.client, &json!({ "clear_override": true })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["schedule_expr"], "interval:3600", "{body}");
    assert_eq!(body["is_paused"], true, "{body}");
    host.close_all().await;
}

/// `POST /admin/retention/run-now` queues a pass on each file. A run in a
/// slot file that is past its age then goes before the next tick. Twin of
/// `run_now_queues_a_pass` on one file, and of the Postgres pass, which
/// reads every shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_retention_run_now_purges_a_run_of_a_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let config = autumn_harvest::retention::RetentionConfig {
        max_age_secs: Some(1),
        tick_interval_secs: 3600,
        ..autumn_harvest::retention::RetentionConfig::default()
    };
    let host = boot_plugin(dir.path(), "a", plugin(4, &control).retention(config));
    let away = slot(8192);
    let exec = start(
        &host.client,
        "slot_trig_src",
        &id_on(4, "slot_trig_src", away, "aged"),
        json!({ "n": 3 }),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let response = host
            .client
            .get(&format!("/harvest/workflows/{exec}"))
            .send()
            .await;
        let body: Value = response.json();
        if body["execution"]["state"] == "COMPLETED" {
            break;
        }
        assert!(Instant::now() < deadline, "the run completes: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The age counts on the real clock, from the close of the run.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let response = host
        .client
        .post("/harvest/admin/retention/run-now")
        .send()
        .await;
    response.assert_ok();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let response = host
            .client
            .get(&format!("/harvest/workflows/{exec}"))
            .send()
            .await;
        if response.status.as_u16() == 404 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the pass purges the run in slot file {away}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    host.close_all().await;
}
