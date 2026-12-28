//! The dead-letter routes over the slot files.
//!
//! A Postgres dead-letter route reads and changes the rows of each shard.
//! The list merges the rows newest first, the aggregate merges the
//! partials, and a bulk call caps its rows over all shards. Slot mode keeps
//! these rules over its files. Each slot file is the shard of its slot. The
//! control file is the shard of the `UNENCODED` ids.
//!
//! A history cap writes a dead letter into the file of its run. So each
//! test stores its rows in the file of the run, as the Postgres tests
//! insert theirs on the shard of the run.

use std::sync::atomic::AtomicI64;

use autumn_harvest::dlq_model::DeadLetterReason;

use super::*;

/// The shard id of the control file in slot mode.
const CONTROL: i64 = 0xFFFF;

/// Set once the downstream of [`slot_flaky`] is back. Only one test sets it.
static HEALED: AtomicBool = AtomicBool::new(false);

/// Fails until [`HEALED`] is set.
#[workflow]
async fn slot_flaky(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    if HEALED.load(Ordering::SeqCst) {
        Ok(n)
    } else {
        Err("connection refused".to_owned())
    }
}

/// The workflows of this module.
pub fn workflows() -> Vec<WorkflowInfo> {
    vec![slot_flaky_info()]
}

/// Each stored row fails one microsecond after the one before, so the
/// order of the rows is the order of the writes.
static CLOCK: AtomicI64 = AtomicI64::new(0);

/// Store a dead letter of the run `exec` in the Harvest file `file`, with
/// `queue` and `error`. Return its id.
fn store_in(file: &Path, exec: &str, queue: &str, error: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let failed_at = jiff::Timestamp::now().as_microsecond() + CLOCK.fetch_add(1, Ordering::SeqCst);
    let conn = rusqlite::Connection::open(file).expect("the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn.execute(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
            input_json, error, attempts, failed_at, owner, severity, workflow_name, \
            quota_key) \
         SELECT ?1, ?2, ?3, 'ACTIVITY', ?4, NULL, '{\"test\":true}', ?5, 3, ?6, NULL, NULL, \
                (SELECT workflow_name FROM harvest_executions WHERE exec_id = ?4), NULL",
        rusqlite::params![
            id,
            uuid::Uuid::new_v4().to_string(),
            queue,
            exec,
            error,
            failed_at,
        ],
    )
    .expect("store a dead letter");
    id
}

/// The number of dead letters in the Harvest file `file`.
fn stored_in(file: &Path) -> i64 {
    rusqlite::Connection::open(file)
        .expect("the Harvest file")
        .query_row("SELECT COUNT(*) FROM harvest_dead_letters", [], |row| {
            row.get(0)
        })
        .expect("a count")
}

/// The status and the JSON body of `response`.
fn answer(response: &autumn_web::test::TestResponse) -> (u16, Value) {
    (
        response.status.as_u16(),
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

async fn get(host: &Host, path: &str) -> (u16, Value) {
    answer(&host.client.get(&format!("/harvest{path}")).send().await)
}

async fn post(host: &Host, path: &str, body: &Value) -> (u16, Value) {
    answer(
        &host
            .client
            .post(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await,
    )
}

/// A run of `workflow` with `input` on `slot` of a two-slot host, once its
/// state is `state`.
async fn run_on(host: &Host, workflow: &str, slot_id: i32, input: Value, state: &str) -> String {
    let prefix = format!("dl-{}", uuid::Uuid::new_v4());
    let workflow_id = id_on(2, workflow, slot(slot_id), &prefix);
    let exec = start(&host.client, workflow, &workflow_id, input).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == state,
    )
    .await;
    exec
}

/// A host of two slots, with a finished run on each slot, so each slot has
/// its file. Returns the host and the run of each slot.
async fn two_slots(dir: &Path) -> (Host, String, String) {
    let host = boot(dir, "a", 2, None);
    let low = run_on(&host, "slot_flow", 0, json!(false), "COMPLETED").await;
    let high = run_on(&host, "slot_flow", 8192, json!(false), "COMPLETED").await;
    (host, low, high)
}

/// The ids of a dead-letter list, as a bare array or in its envelope.
fn listed_ids(body: &Value) -> Vec<String> {
    body.as_array()
        .or_else(|| body["dead_letters"].as_array())
        .unwrap_or_else(|| panic!("a dead-letter list: {body}"))
        .iter()
        .map(|row| row["id"].as_str().expect("an id").to_owned())
        .collect()
}

/// The audit rows of `operation`.
async fn audit_rows(host: &Host, operation: &str) -> Vec<Value> {
    let (status, body) = get(host, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(status, 200, "{body}");
    body.as_array().cloned().expect("audit rows")
}

// ── List and aggregate ───────────────────────────────────────────────────────

/// The list reads every file and merges the rows newest first. `limit`
/// caps the merged rows. Twin of the Postgres list that reads each shard.
#[tokio::test(flavor = "multi_thread")]
async fn the_list_merges_each_slot_newest_first() {
    let dir = tempfile::tempdir().unwrap();
    let (host, low, high) = two_slots(dir.path()).await;
    let first = store_in(&host.slot_file(slot(0)), &low, "default", "boom");
    let second = store_in(&host.control, &low, "default", "boom");
    let third = store_in(&host.slot_file(slot(8192)), &high, "default", "boom");

    let (status, body) = get(&host, "/dead-letters").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        listed_ids(&body),
        vec![third.clone(), second.clone(), first],
        "{body}"
    );
    assert_eq!(body[0]["workflow_exec_id"], high, "{body}");

    let (status, body) = get(&host, "/dead-letters?limit=2").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(listed_ids(&body), vec![third, second], "{body}");
    host.close_all().await;
}

/// The aggregate merges the partial of each file. Twin of
/// `dlq_aggregate_integration::aggregate_group_by_dlq_reason_orders_by_count`
/// over three shards.
#[tokio::test(flavor = "multi_thread")]
async fn aggregate_group_by_dlq_reason_merges_across_slots() {
    let dir = tempfile::tempdir().unwrap();
    let (host, low, high) = two_slots(dir.path()).await;
    let poison = DeadLetterReason::PoisonPill {
        crash_strikes: 3,
        last_worker_id: Some("worker-7".to_owned()),
    }
    .to_string();
    let timeout = DeadLetterReason::WorkflowTaskTimeout {
        task_timeout_strikes: 3,
        timeout_secs: 30,
    }
    .to_string();
    store_in(&host.slot_file(slot(0)), &low, "default", &poison);
    store_in(&host.slot_file(slot(0)), &low, "default", &poison);
    store_in(&host.slot_file(slot(8192)), &high, "default", &poison);
    store_in(&host.slot_file(slot(8192)), &high, "default", &timeout);
    store_in(&host.control, &low, "default", "boom");

    let (status, body) = get(&host, "/dead-letters/aggregate?group_by=dlq_reason").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(body["total"], 5, "{body}");
    let counts: std::collections::BTreeMap<String, i64> = body["groups"]
        .as_array()
        .expect("groups")
        .iter()
        .map(|group| {
            (
                group["key"]["dlq_reason"]
                    .as_str()
                    .unwrap_or("null")
                    .to_owned(),
                group["count"].as_i64().expect("a count"),
            )
        })
        .collect();
    assert_eq!(counts.get("poison_pill"), Some(&3), "{body}");
    assert_eq!(counts.get("workflow_task_timeout"), Some(&1), "{body}");
    assert_eq!(counts.values().sum::<i64>(), 5, "{body}");
    host.close_all().await;
}

/// A bad grouping is a `400` before any file is read. Twin of
/// `dlq_aggregate_integration::aggregate_invalid_group_by_returns_400`.
#[tokio::test(flavor = "multi_thread")]
async fn aggregate_invalid_group_by_returns_400() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let (status, body) = get(&host, "/dead-letters/aggregate?group_by=bogus").await;
    assert_eq!(status, 400, "{body}");
    host.close_all().await;
}

/// The list reads a slot that another host owns through its owner, so it
/// shows the rows of every file. The aggregate still makes that slot
/// `partial`. It names the slot, and the rows of the other files still
/// show. Twins of the Postgres `dead_letters_read_each_shard` and
/// `dead_letters_aggregate_partial_carries_status`.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_of_another_host_makes_the_reads_partial() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let here = run_on(&a, "slot_flow", 0, json!(false), "COMPLETED").await;
    let far = run_on(&b, "slot_flow", 8192, json!(false), "COMPLETED").await;
    let near = store_in(&a.slot_file(slot(0)), &here, "default", "boom");
    let far_row = store_in(&b.slot_file(slot(8192)), &far, "default", "boom");

    let (status, body) = get(&a, "/dead-letters").await;
    assert_eq!(status, 200, "{body}");
    assert!(body.is_array(), "a complete list is a bare array: {body}");
    // The newest row comes first, and the far row is the newer one.
    assert_eq!(listed_ids(&body), vec![far_row, near], "{body}");

    let (status, body) = get(&a, "/dead-letters/aggregate?group_by=queue_name").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["status"], "partial", "{body}");
    assert_eq!(body["total"], 1, "{body}");
    assert_eq!(body["unavailable_shards"][0]["shard_id"], 8192, "{body}");
    a.close_all().await;
    b.close_all().await;
}

// ── Bulk replay and discard (dlq_bulk_integration.rs) ────────────────────────

/// An empty filter is a `400` with one failed audit row. Twin of
/// `dlq_bulk_integration::bulk_replay_with_empty_filter_returns_400`.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_replay_with_empty_filter_returns_400() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let (status, body) = post(&host, "/dead-letters/replay", &json!({})).await;
    assert_eq!(status, 400, "{body}");
    let rows = audit_rows(&host, "dlq.replay.bulk").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["error_summary"], "empty bulk filter");
    host.close_all().await;
}

/// A dry run counts the rows of every file and writes nothing. Its limit
/// caps the previewed rows over all files, and `matched` still counts
/// each match. Twin of
/// `dlq_bulk_integration::bulk_replay_dry_run_previews_without_writing`.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_replay_dry_run_previews_without_writing() {
    let dir = tempfile::tempdir().unwrap();
    let (host, low, high) = two_slots(dir.path()).await;
    store_in(&host.slot_file(slot(0)), &low, "dryq", "boom");
    store_in(&host.slot_file(slot(8192)), &high, "dryq", "boom");
    store_in(&host.control, &low, "dryq", "boom");

    let (status, body) = post(
        &host,
        "/dead-letters/replay",
        &json!({ "queue_name": "dryq", "dry_run": true }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["dry_run"], true, "{body}");
    assert_eq!(body["matched"], 3, "{body}");
    assert_eq!(body["ids"].as_array().map(Vec::len), Some(3), "{body}");

    let (status, body) = post(
        &host,
        "/dead-letters/replay",
        &json!({ "queue_name": "dryq", "dry_run": true, "limit": 1 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["matched"], 3, "{body}");
    assert_eq!(body["ids"].as_array().map(Vec::len), Some(1), "{body}");

    assert_eq!(stored_in(&host.slot_file(slot(0))), 1);
    assert_eq!(stored_in(&host.slot_file(slot(8192))), 1);
    assert_eq!(stored_in(&host.control), 1);
    assert_eq!(
        audit_rows(&host, "dlq.replay.bulk").await,
        Vec::<Value>::new()
    );
    host.close_all().await;
}

/// A bulk replay acts on the rows of the running runs of each slot. Each
/// row goes, and one audit row records the call. Twin of
/// `dlq_bulk_integration::bulk_replay_drains_the_rows_and_audits_once`.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_replay_acts_on_the_rows_of_each_slot() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let low = run_on(&host, "slot_flow", 0, json!(true), "RUNNING").await;
    let high = run_on(&host, "slot_flow", 8192, json!(true), "RUNNING").await;
    store_in(&host.slot_file(slot(0)), &low, "replayq", "boom");
    store_in(&host.slot_file(slot(8192)), &high, "replayq", "boom");

    let (status, body) = post(
        &host,
        "/dead-letters/replay",
        &json!({ "queue_name": "replayq" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["matched"], 2, "{body}");
    assert_eq!(body["acted_on"], 2, "{body}");
    assert_eq!(stored_in(&host.slot_file(slot(0))), 0);
    assert_eq!(stored_in(&host.slot_file(slot(8192))), 0);
    let rows = audit_rows(&host, "dlq.replay.bulk").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded", "{rows:?}");

    for exec in [&low, &high] {
        let response = host
            .client
            .post(&format!("/harvest/workflows/{exec}/signal/go"))
            .json(&json!({}))
            .send()
            .await;
        assert!(response.status.is_success(), "{}", response.status);
    }
    host.close_all().await;
}

/// A bulk discard deletes the matched rows of every file and enqueues
/// nothing. Twin of
/// `dlq_bulk_integration::bulk_discard_removes_entries_without_enqueueing`.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_discard_removes_entries_without_enqueueing() {
    let dir = tempfile::tempdir().unwrap();
    let (host, low, high) = two_slots(dir.path()).await;
    store_in(&host.slot_file(slot(0)), &low, "gone", "boom");
    store_in(&host.slot_file(slot(8192)), &high, "gone", "boom");
    store_in(&host.control, &low, "gone", "boom");
    store_in(&host.slot_file(slot(8192)), &high, "kept", "boom");

    let (status, body) = post(
        &host,
        "/dead-letters/discard",
        &json!({ "queue_name": "gone" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["matched"], 3, "{body}");
    assert_eq!(body["acted_on"], 3, "{body}");
    assert_eq!(stored_in(&host.slot_file(slot(0))), 0);
    assert_eq!(stored_in(&host.slot_file(slot(8192))), 1);
    assert_eq!(stored_in(&host.control), 0);
    assert_eq!(state_of(&host.client, &low).await, "COMPLETED");
    assert_eq!(state_of(&host.client, &high).await, "COMPLETED");
    let rows = audit_rows(&host, "dlq.discard.bulk").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    host.close_all().await;
}

/// A `shard_id` selects the rows of that slot only. A shard that no file
/// serves selects no row, as a Postgres pool with no such shard does.
/// Twin of `dlq_bulk_integration`'s shard selector.
#[tokio::test(flavor = "multi_thread")]
async fn a_bulk_shard_id_selects_one_slot() {
    let dir = tempfile::tempdir().unwrap();
    let (host, low, high) = two_slots(dir.path()).await;
    store_in(&host.slot_file(slot(0)), &low, "scoped", "boom");
    store_in(&host.slot_file(slot(8192)), &high, "scoped", "boom");

    let (status, body) = post(
        &host,
        "/dead-letters/discard",
        &json!({ "queue_name": "scoped", "shard_id": 8192 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["acted_on"], 1, "{body}");
    assert_eq!(stored_in(&host.slot_file(slot(0))), 1);
    assert_eq!(stored_in(&host.slot_file(slot(8192))), 0);

    let (status, body) = post(
        &host,
        "/dead-letters/replay",
        &json!({ "queue_name": "scoped", "shard_id": 1, "dry_run": true }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["matched"], 0, "{body}");

    let (status, body) = post(
        &host,
        "/dead-letters/discard",
        &json!({ "queue_name": "scoped", "shard_id": CONTROL, "dry_run": true }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["matched"], 0, "{body}");
    host.close_all().await;
}

// ── Single replay (dlq.rs) ───────────────────────────────────────────────────

/// A single replay finds its row in the file of its run, and replays it
/// there. An id that no file holds is a `404`. Twin of the Postgres replay
/// that tries each shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_single_replay_finds_the_slot_of_its_run() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let exec = run_on(&host, "slot_flow", 8192, json!(true), "RUNNING").await;
    let id = store_in(&host.slot_file(slot(8192)), &exec, "default", "boom");

    let (status, body) = post(&host, &format!("/dead-letters/{id}/replay"), &json!({})).await;
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["dead_letter_id"], id, "{body}");
    assert_eq!(body["task_id"], exec, "{body}");
    assert_eq!(stored_in(&host.slot_file(slot(8192))), 0);
    let rows = audit_rows(&host, "dlq.replay").await;
    assert_eq!(rows[0]["status"], "succeeded", "{rows:?}");
    assert_eq!(rows[0]["target_id"], id, "{rows:?}");

    let unknown = uuid::Uuid::new_v4();
    let (status, body) = post(
        &host,
        &format!("/dead-letters/{unknown}/replay"),
        &json!({}),
    )
    .await;
    assert_eq!(status, 404, "{body}");

    let response = host
        .client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&json!({}))
        .send()
        .await;
    assert!(response.status.is_success(), "{}", response.status);
    host.close_all().await;
}

// ── Redrive (dlq_redrive_integration.rs) ─────────────────────────────────────

/// An empty filter is a `400` with one failed audit row. Twin of
/// `dlq_redrive_integration::redrive_empty_filter_returns_400`.
#[tokio::test(flavor = "multi_thread")]
async fn redrive_empty_filter_returns_400() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let (status, body) = post(&host, "/dlq/redrive", &json!({})).await;
    assert_eq!(status, 400, "{body}");
    let rows = audit_rows(&host, "dlq.redrive").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["error_summary"], "empty bulk filter");
    host.close_all().await;
}

/// A completed run is not resurrectable. Its row is a failure, and a call
/// with no redrive answers `500`. Twin of
/// `dlq_redrive_integration::redrive_terminal_execution_surfaces_as_failure`.
#[tokio::test(flavor = "multi_thread")]
async fn redrive_terminal_execution_surfaces_as_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (host, _, high) = two_slots(dir.path()).await;
    store_in(&host.slot_file(slot(8192)), &high, "termq", "boom");

    let (status, body) = post(&host, "/dlq/redrive", &json!({ "queue": "termq" })).await;
    assert_eq!(status, 500, "{body}");
    assert_eq!(body["redriven"], 0, "{body}");
    assert_eq!(body["failed"], 1, "{body}");
    assert!(
        body["failures"][0]["reason"]
            .as_str()
            .unwrap_or("")
            .contains("not resurrectable"),
        "{body}"
    );
    let rows = audit_rows(&host, "dlq.redrive").await;
    assert_eq!(rows[0]["status"], "failed", "{rows:?}");
    assert_eq!(rows[0]["error_summary"], "1 failures");
    host.close_all().await;
}

/// A redrive reopens the `FAILED` run of each slot on its own file. Each
/// run then completes, and each history replays on the core replayer.
/// Twin of `dlq_redrive_integration::redrive_real_reactivates_and_writes_audit`.
#[tokio::test(flavor = "multi_thread")]
async fn a_redriven_history_replays() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let low = run_on(&host, "slot_flaky", 0, json!(1), "FAILED").await;
    let high = run_on(&host, "slot_flaky", 8192, json!(2), "FAILED").await;
    store_in(
        &host.slot_file(slot(0)),
        &low,
        "default",
        "connection refused",
    );
    store_in(
        &host.slot_file(slot(8192)),
        &high,
        "default",
        "connection refused",
    );
    HEALED.store(true, Ordering::SeqCst);

    let (status, body) = post(
        &host,
        "/dlq/redrive",
        &json!({ "error_contains": "connection", "reason": "fixed" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["matched"], 2, "{body}");
    assert_eq!(body["redriven"], 2, "{body}");
    assert_eq!(body["failed"], 0, "{body}");
    let rows = audit_rows(&host, "dlq.redrive").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded", "{rows:?}");

    for (exec, slot_id) in [(&low, 0), (&high, 8192)] {
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{exec}"),
            |body| body["execution"]["state"] == "COMPLETED",
        )
        .await;
        assert_eq!(stored_in(&host.slot_file(slot(slot_id))), 0);
        let harvest = slot_harvest(&host, slot(slot_id)).await;
        let events = harvest
            .history(exec.parse().expect("an execution id"))
            .await
            .expect("history");
        assert!(
            events
                .iter()
                .any(|event| matches!(event, WorkflowEvent::WorkflowRedriven { .. })),
            "{events:?}"
        );
        assert_replays(&harvest, exec, slot_flaky_info()).await;
    }
    host.close_all().await;
}

// ── GET /admin/shards/health ─────────────────────────────────────────────────

/// Each health row counts the dead letters of its own file. Twin of the
/// Postgres DLQ column of each shard row.
#[tokio::test(flavor = "multi_thread")]
async fn each_health_row_counts_the_dead_letters_of_its_file() {
    let dir = tempfile::tempdir().unwrap();
    let (host, low, high) = two_slots(dir.path()).await;
    store_in(&host.slot_file(slot(0)), &low, "default", "boom");
    store_in(&host.slot_file(slot(8192)), &high, "default", "boom");
    store_in(&host.slot_file(slot(8192)), &high, "default", "boom");

    let body = wait_for(&host.client, "/harvest/admin/shards/health", |body| {
        body["shards"]
            .as_array()
            .is_some_and(|rows| rows.len() == 3)
    })
    .await;
    let count = |shard: i64| {
        body["shards"]
            .as_array()
            .expect("shards")
            .iter()
            .find(|row| row["shard_id"] == shard)
            .map(|row| row["dlq"]["count"].clone())
    };
    assert_eq!(count(0), Some(json!(1)), "{body}");
    assert_eq!(count(8192), Some(json!(2)), "{body}");
    assert_eq!(count(CONTROL), Some(json!(0)), "{body}");
    host.close_all().await;
}

/// The dead-letter page lists the rows of each slot file and of the control
/// file. No file reads as unavailable. The summary view merges the rows of
/// each file. Twin of the Postgres dead-letter page, which reads each shard.
#[tokio::test(flavor = "multi_thread")]
async fn the_dead_letter_page_lists_the_rows_of_each_slot() {
    let dir = tempfile::tempdir().unwrap();
    let (host, low, high) = two_slots(dir.path()).await;
    let first = store_in(&host.slot_file(slot(0)), &low, "default", "boom");
    let second = store_in(&host.control, &low, "default", "boom");
    let third = store_in(&host.slot_file(slot(8192)), &high, "default", "boom");

    let page = host.client.get("/harvest/ui/dead-letters").send().await;
    page.assert_ok();
    let html = String::from_utf8(page.body.clone()).unwrap();
    for id in [&first, &second, &third] {
        assert!(html.contains(id.as_str()), "the page lists {id}: {html}");
    }
    assert!(
        !html.contains("class=\"shard-error\""),
        "each file reads: {html}"
    );

    let page = host
        .client
        .get("/harvest/ui/dead-letters?view=summary&group_by=queue_name")
        .send()
        .await;
    page.assert_ok();
    let html = String::from_utf8(page.body.clone()).unwrap();
    assert!(html.contains('3'), "the summary counts each row: {html}");
    assert!(
        !html.contains("class=\"shard-error\""),
        "each file reads: {html}"
    );
    host.close_all().await;
}
