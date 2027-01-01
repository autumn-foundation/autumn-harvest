//! Starts that only a replay can serve, and batches over every slot file.
//!
//! A Postgres batch reaches each shard, and a Postgres keyed retry probes
//! the shard of its key. Slot mode keeps these rules over its files. Each
//! test boots a real app on a temp directory.

use std::collections::BTreeSet;

use super::*;

/// The control shard, as a fan-out names it.
const CONTROL: i64 = 0xFFFF;

/// The slot files that exist on disk, by slot.
fn slot_files(host: &Host, shard_count: u32) -> Vec<ShardId> {
    fleet_slot_shards(shard_count)
        .unwrap()
        .into_iter()
        .filter(|slot| host.slot_file(*slot).exists())
        .collect()
}

/// `POST` `body` to the start route of `slot_email`, with `key` in the
/// header. Returns the status and the parsed body.
async fn post_start(host: &Host, key: Option<&str>, body: Value) -> (u16, Value) {
    let mut request = host
        .client
        .post("/harvest/workflows/slot_email/start")
        .json(&body);
    if let Some(key) = key {
        request = request.header("Idempotency-Key", key);
    }
    let response = request.send().await;
    let parsed: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (response.status.as_u16(), parsed)
}

/// `POST` `body` to `path` and return the status and the parsed body.
async fn post_json(host: &Host, path: &str, body: &Value) -> (u16, Value) {
    let response = host.client.post(path).json(body).send().await;
    let parsed: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (response.status.as_u16(), parsed)
}

/// A start body that does not parse and has no key gets its `400` from the
/// control file. It creates no slot file. Before, it went to the slot of a
/// random workflow id, and the open made an empty file there.
#[tokio::test(flavor = "multi_thread")]
async fn an_unkeyed_start_that_does_not_parse_creates_no_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    for malformed in [
        json!("not a start request"),
        json!({ "input": { "email": "a@b.com" }, "execution_timeout_secs": "soon" }),
    ] {
        for _ in 0..8 {
            let (status, body) = post_start(&host, None, malformed.clone()).await;
            assert_eq!(status, 400, "{malformed}: {body}");
        }
    }
    assert_eq!(slot_files(&host, N), Vec::new(), "no slot file exists");

    // A body that does not parse with a key of no claim reads no file of
    // its key either.
    let (status, body) = post_start(&host, Some("no-claim"), json!("not a start")).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(slot_files(&host, N), Vec::new(), "no slot file exists");
    host.close_all().await;
}

/// A keyed retry with an empty `workflow_id` finds the claim of a first
/// start that sent no id. That claim lives on the slot of the key. Before,
/// an empty id went to the control file, so the retry missed the claim and
/// got `400`. A fresh key with an empty id still gets `400`, and creates
/// no slot file. Twin of the Postgres
/// `a_keyed_retry_with_an_empty_workflow_id_replays_the_claim_of_its_key`.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_retry_with_an_empty_workflow_id_replays_its_slot_claim() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let (status, first) = post_start(
        &host,
        Some("empty-id-key"),
        json!({ "input": { "email": "a@b.com" } }),
    )
    .await;
    assert_eq!(status, 201, "{first}");
    let target = router(N).pick_for_idempotency_key("slot_email", "empty-id-key");
    let exec = first["execution_id"].as_str().expect("an id").to_owned();
    assert_eq!(runs_in(&host.slot_file(target), "slot_email"), vec![exec]);

    let empty = json!({ "workflow_id": "", "input": { "email": "a@b.com" } });
    let (status, replay) = post_start(&host, Some("empty-id-key"), empty.clone()).await;
    assert_eq!(status, 200, "the retry replays: {replay}");
    assert_eq!(replay["execution_id"], first["execution_id"], "{replay}");
    assert_eq!(replay["deduplicated"], true, "{replay}");

    let (status, fresh) = post_start(&host, Some("empty-id-fresh"), empty.clone()).await;
    assert_eq!(status, 400, "a fresh empty id: {fresh}");
    let (status, unkeyed) = post_start(&host, None, empty).await;
    assert_eq!(status, 400, "{unkeyed}");
    assert_eq!(
        slot_files(&host, N),
        vec![target],
        "only the slot of the first start has a file"
    );
    host.close_all().await;
}

/// A key past its window holds no live claim. Its retry is a fresh start
/// on the slot of the key. A body that parses starts a second run. A
/// body that does not parse gets `400`. Plugin twin of the runtime test
/// `a_key_past_its_window_meets_the_tightened_type`.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_past_its_window_starts_fresh_on_its_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let plugin = plugin(N, &control).start_idempotency_window(Duration::from_secs(1));
    let host = boot_with(dir.path(), "a", plugin, None, |_config| {});
    let body = json!({ "input": { "email": "a@b.com" } });
    let (status, first) = post_start(&host, Some("stale-key"), body.clone()).await;
    assert_eq!(status, 201, "{first}");
    let (status, replay) = post_start(&host, Some("stale-key"), json!("not a start")).await;
    assert_eq!(status, 200, "inside the window the key replays: {replay}");

    tokio::time::sleep(Duration::from_millis(2100)).await;
    let (status, malformed) = post_start(&host, Some("stale-key"), json!("not a start")).await;
    assert_eq!(status, 400, "past the window: {malformed}");
    let (status, second) = post_start(&host, Some("stale-key"), body).await;
    assert_eq!(status, 201, "past the window a start is fresh: {second}");
    assert_ne!(second["execution_id"], first["execution_id"], "{second}");

    let target = router(N).pick_for_idempotency_key("slot_email", "stale-key");
    let mut held = runs_in(&host.slot_file(target), "slot_email");
    held.sort();
    let mut expected = vec![
        first["execution_id"].as_str().unwrap().to_owned(),
        second["execution_id"].as_str().unwrap().to_owned(),
    ];
    expected.sort();
    assert_eq!(held, expected, "both runs live on the slot of the key");
    host.close_all().await;
}

/// Start one waiting `slot_flow` run on each slot, and wait until each run
/// waits for its signal. Returns the runs, in slot order.
async fn one_waiting_run_per_slot(host: &Host, shard_count: u32, prefix: &str) -> Vec<String> {
    let mut runs = Vec::new();
    for target in fleet_slot_shards(shard_count).unwrap() {
        let id = id_on(shard_count, "slot_flow", target, prefix);
        runs.push(start(&host.client, "slot_flow", &id, json!(true)).await);
    }
    for run in &runs {
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{run}/history"),
            |body| {
                body["events"]
                    .as_array()
                    .is_some_and(|events| events.iter().any(|e| e["type"] == "ActivityCompleted"))
            },
        )
        .await;
    }
    runs
}

/// A batch reset resets the cohort of each slot file, as a Postgres batch
/// reset resets the cohort of each shard. A preview counts every file.
/// Before, the reset ran on the control file only, and found no run.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_reset_resets_the_runs_of_every_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let runs = one_waiting_run_per_slot(&host, N, "batch-reset").await;
    let body = |preview: bool| {
        json!({
            "filter": { "workflow_name": "slot_flow" },
            "reset_point": { "type": "last_workflow_task" },
            "reason": "bad deploy",
            "operator_id": "oncall",
            "preview": preview,
        })
    };

    let (status, preview) = post_json(&host, "/harvest/workflows/batch_reset", &body(true)).await;
    assert_eq!(status, 200, "{preview}");
    assert_eq!(preview["status"], "complete", "{preview}");
    assert_eq!(preview["total"], runs.len(), "{preview}");

    let (status, reset) = post_json(&host, "/harvest/workflows/batch_reset", &body(false)).await;
    assert_eq!(status, 200, "{reset}");
    assert_eq!(reset["status"], "complete", "{reset}");
    assert_eq!(reset["total"], runs.len(), "{reset}");
    assert_eq!(reset["reset_count"], runs.len(), "{reset}");
    let items = reset["items"].as_array().expect("items");
    for item in items {
        let source: ExecutionId = item["exec_id"].as_str().unwrap().parse().unwrap();
        let fresh: ExecutionId = item["new_exec_id"].as_str().unwrap().parse().unwrap();
        assert_eq!(
            fresh.shard(),
            source.shard(),
            "the new run stays on its slot"
        );
        let held = runs_in(&host.slot_file(source.shard()), "slot_flow");
        assert!(held.contains(&fresh.to_string()), "{fresh} is in its file");
    }
    let mut reset_sources: Vec<String> = items
        .iter()
        .map(|item| item["exec_id"].as_str().unwrap().to_owned())
        .collect();
    reset_sources.sort();
    let mut expected = runs.clone();
    expected.sort();
    assert_eq!(reset_sources, expected, "each slot run is in the cohort");
    host.close_all().await;
}

/// A batch job reaches each slot file under one id, as a Postgres job
/// reaches each shard. The dry run counts every file. The job read merges
/// the rows of each file, and completes once each file completes it.
/// Before, the job ran on the control file only, and matched no run.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_job_terminates_the_runs_of_every_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let runs = one_waiting_run_per_slot(&host, N, "batch-job").await;
    let filter = json!({ "workflow_name": "slot_flow" });

    let (status, preview) = post_json(
        &host,
        "/harvest/batch-operations",
        &json!({ "action": "Terminate", "filter": filter, "dry_run": true }),
    )
    .await;
    assert_eq!(status, 200, "{preview}");
    assert_eq!(preview["status"], "complete", "{preview}");
    assert_eq!(preview["matched_count"], runs.len(), "{preview}");
    let per_shard: BTreeSet<(i64, u64)> = preview["per_shard"]
        .as_array()
        .expect("per_shard")
        .iter()
        .map(|row| {
            (
                row["shard_id"].as_i64().unwrap(),
                row["matched_count"].as_u64().unwrap(),
            )
        })
        .collect();
    let mut expected: BTreeSet<(i64, u64)> = fleet_slot_shards(N)
        .unwrap()
        .iter()
        .map(|slot| (i64::from(slot.as_i32()), 1))
        .collect();
    expected.insert((CONTROL, 0));
    assert_eq!(per_shard, expected, "{preview}");

    let submit = json!({
        "action": "Terminate",
        "filter": filter,
        "idempotency_key": "slot-incident",
        "created_by": "oncall",
    });
    let (status, submitted) = post_json(&host, "/harvest/batch-operations", &submit).await;
    assert_eq!(status, 202, "{submitted}");
    let id = submitted["batch_job_id"].as_str().unwrap().to_owned();
    let (status, again) = post_json(&host, "/harvest/batch-operations", &submit).await;
    assert_eq!(status, 202, "{again}");
    assert_eq!(again["batch_job_id"], id.as_str(), "a retry names the job");

    let job = wait_for(
        &host.client,
        &format!("/harvest/batch-operations/{id}"),
        |body| body["status"] == "Completed",
    )
    .await;
    assert_eq!(job["total"], runs.len(), "{job}");
    assert_eq!(job["completed"], runs.len(), "{job}");
    assert_eq!(job["failed"], 0, "{job}");
    assert_eq!(job["created_by"], "oncall", "{job}");
    for run in &runs {
        wait_for(&host.client, &format!("/harvest/workflows/{run}"), |body| {
            body["execution"]["state"] == "TERMINATED"
        })
        .await;
    }

    let response = host
        .client
        .get("/harvest/batch-operations?status=Completed")
        .send()
        .await;
    response.assert_ok();
    let jobs: Value = response.json();
    let jobs = jobs.as_array().expect("a list");
    assert_eq!(jobs.len(), 1, "one merged job: {jobs:?}");
    assert_eq!(jobs[0]["id"], id.as_str());
    assert_eq!(jobs[0]["total"], runs.len());
    let response = host
        .client
        .get("/harvest/batch-operations?status=Running")
        .send()
        .await;
    response.assert_ok();
    let running: Value = response.json();
    assert_eq!(running, json!([]), "the merged job is done");
    host.close_all().await;
}

/// The submission of a batch job, with the key `key`.
fn job_submission(key: &str, workflow_name: &str) -> Value {
    json!({
        "action": "Terminate",
        "filter": { "workflow_name": workflow_name },
        "idempotency_key": key,
    })
}

/// The batch job rows of the Harvest file at `path`, read only.
fn job_rows(path: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).expect("the Harvest file");
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    let mut stmt = conn.prepare("SELECT id FROM harvest_batch_jobs").unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A new job enrolls each slot, also a slot with no file yet. So a retry of
/// the key repairs that set only. A slot that gets a run after the job does
/// not join it, and the job does not act on that run. A Postgres job acts
/// on each shard once, at its submission.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_retry_does_not_enroll_a_run_that_came_later() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let slots = fleet_slot_shards(N).unwrap();
    let early = id_on(N, "slot_flow", slots[0], "enroll-a");
    let early = start(&host.client, "slot_flow", &early, json!(true)).await;
    let empty = *slots
        .iter()
        .find(|slot| !host.slot_file(**slot).exists())
        .expect("a slot with no file");

    let submit = job_submission("enroll", "slot_flow");
    let (status, submitted) = post_json(&host, "/harvest/batch-operations", &submit).await;
    assert_eq!(status, 202, "{submitted}");
    let id = submitted["batch_job_id"].as_str().unwrap().to_owned();
    wait_for(
        &host.client,
        &format!("/harvest/batch-operations/{id}"),
        |body| body["status"] == "Completed",
    )
    .await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{early}"),
        |body| body["execution"]["state"] == "TERMINATED",
    )
    .await;

    let late = id_on(N, "slot_flow", empty, "enroll-b");
    let late = start(&host.client, "slot_flow", &late, json!(true)).await;
    let (status, again) = post_json(&host, "/harvest/batch-operations", &submit).await;
    assert_eq!(status, 202, "{again}");
    assert_eq!(again["batch_job_id"], id.as_str(), "a retry names the job");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(state_of(&host.client, &late).await, "RUNNING");
    host.close_all().await;
}

/// A retry repairs a slot that missed the job with the stored submission
/// only. A retry with another submission names the job and changes no file,
/// as a Postgres retry of the key returns the stored job.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_retry_repairs_a_missed_slot_only_with_the_same_submission() {
    const N: u32 = 2;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let submit = job_submission("repair", "nobody");
    let (status, submitted) = post_json(&host, "/harvest/batch-operations", &submit).await;
    assert_eq!(status, 202, "{submitted}");
    let id = submitted["batch_job_id"].as_str().unwrap().to_owned();
    wait_for(
        &host.client,
        &format!("/harvest/batch-operations/{id}"),
        |body| body["status"] == "Completed",
    )
    .await;
    let missed = host.slot_file(fleet_slot_shards(N).unwrap()[1]);
    assert_eq!(
        job_rows(&missed),
        vec![id.clone()],
        "each slot holds the job"
    );
    let conn = rusqlite::Connection::open(&missed).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.execute("DELETE FROM harvest_batch_jobs", []).unwrap();
    drop(conn);

    let other = job_submission("repair", "slot_flow");
    let (status, again) = post_json(&host, "/harvest/batch-operations", &other).await;
    assert_eq!(status, 202, "{again}");
    assert_eq!(again["batch_job_id"], id.as_str(), "a retry names the job");
    assert!(
        job_rows(&missed).is_empty(),
        "another submission repairs no slot"
    );

    let (status, same) = post_json(&host, "/harvest/batch-operations", &submit).await;
    assert_eq!(status, 202, "{same}");
    assert_eq!(same["batch_job_id"], id.as_str());
    assert_eq!(
        job_rows(&missed),
        vec![id],
        "the same submission repairs the slot"
    );
    host.close_all().await;
}

/// A slot that missed a job keeps the job from reading as ended. The
/// control file names that slot as waiting, so the job read and the job
/// list say `Running`, not `Completed`, although each row that exists
/// completed. A retry with the key repairs the slot, and the job then
/// completes. Postgres writes one job row that each shard reads.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_job_with_a_missed_slot_never_reads_as_completed() {
    const N: u32 = 2;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let submit = job_submission("missed", "nobody");
    let (status, submitted) = post_json(&host, "/harvest/batch-operations", &submit).await;
    assert_eq!(status, 202, "{submitted}");
    let id = submitted["batch_job_id"].as_str().unwrap().to_owned();
    let path = format!("/harvest/batch-operations/{id}");
    wait_for(&host.client, &path, |body| body["status"] == "Completed").await;

    // The second slot missed the job: it holds no row, and the control
    // file still waits for it.
    let slot = fleet_slot_shards(N).unwrap()[1];
    let missed = host.slot_file(slot);
    let conn = rusqlite::Connection::open(&missed).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.execute("DELETE FROM harvest_batch_jobs", []).unwrap();
    drop(conn);
    let control = rusqlite::Connection::open(&host.control).unwrap();
    control.busy_timeout(Duration::from_secs(5)).unwrap();
    control
        .execute(
            "UPDATE harvest_batch_jobs SET awaiting_shards = ?2 WHERE id = ?1",
            rusqlite::params![id, format!("[{}]", slot.as_i32())],
        )
        .unwrap();
    drop(control);

    let response = host.client.get(&path).send().await;
    response.assert_ok();
    let job: Value = response.json();
    assert_eq!(job["status"], "Running", "{job}");
    assert_eq!(job["completed_at"], Value::Null, "{job}");
    for (filter, expected) in [("Completed", 0), ("Running", 1)] {
        let response = host
            .client
            .get(&format!("/harvest/batch-operations?status={filter}"))
            .send()
            .await;
        response.assert_ok();
        let jobs: Value = response.json();
        assert_eq!(
            jobs.as_array().map(Vec::len),
            Some(expected),
            "{filter}: {jobs}"
        );
    }

    let (status, again) = post_json(&host, "/harvest/batch-operations", &submit).await;
    assert_eq!(status, 202, "{again}");
    assert_eq!(again["batch_job_id"], id.as_str(), "a retry names the job");
    assert_eq!(
        job_rows(&missed),
        vec![id.clone()],
        "the retry repairs the slot"
    );
    wait_for(&host.client, &path, |body| body["status"] == "Completed").await;
    let awaiting: Option<String> = rusqlite::Connection::open(&host.control)
        .unwrap()
        .query_row(
            "SELECT awaiting_shards FROM harvest_batch_jobs WHERE id = ?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(awaiting, None, "the control file waits for no slot");
    host.close_all().await;
}

/// A new job waits for no slot once each slot took it. The control file
/// stores the slot list at the submission and clears it after the fan-out.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_job_that_reached_each_slot_waits_for_none() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let (status, submitted) = post_json(
        &host,
        "/harvest/batch-operations",
        &job_submission("reached", "nobody"),
    )
    .await;
    assert_eq!(status, 202, "{submitted}");
    let id = submitted["batch_job_id"].as_str().unwrap().to_owned();
    let awaiting: Option<String> = rusqlite::Connection::open(&host.control)
        .unwrap()
        .query_row(
            "SELECT awaiting_shards FROM harvest_batch_jobs WHERE id = ?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(awaiting, None, "each slot took the job");
    host.close_all().await;
}

/// A status filter of the job list reads past the newest jobs of a file, as
/// the Postgres list filters the status before its limit.
#[tokio::test(flavor = "multi_thread")]
async fn the_job_list_finds_an_old_job_of_a_status() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let conn = rusqlite::Connection::open(&host.control).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    let insert = |id: &str, status: &str, at: i64| {
        conn.execute(
            "INSERT INTO harvest_batch_jobs (id, action, filter_json, status, created_at, \
             updated_at) VALUES (?1, 'Terminate', '{\"workflow_name\":\"nobody\"}', ?2, ?3, ?3)",
            rusqlite::params![id, status, at],
        )
        .unwrap();
    };
    let failed = uuid::Uuid::new_v4().to_string();
    insert(&failed, "Failed", 1);
    for n in 0..250 {
        insert(&uuid::Uuid::new_v4().to_string(), "Completed", 2 + n);
    }
    drop(conn);

    let response = host
        .client
        .get("/harvest/batch-operations?status=Failed&limit=1")
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 200);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    let ids: Vec<&str> = body
        .as_array()
        .or_else(|| body["jobs"].as_array())
        .expect("a job list")
        .iter()
        .filter_map(|job| job["id"].as_str())
        .collect();
    assert_eq!(ids, vec![failed.as_str()], "{body}");
    host.close_all().await;
}
