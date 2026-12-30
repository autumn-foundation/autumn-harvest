//! The admin writes of a fleet of many hosts that open no missing file.
//!
//! A Postgres admin write reaches every shard, whatever process serves it.
//! Each host of a slot fleet keeps its slot files on its own volume. So a
//! write on one host sends its op for each slot of another host through the
//! inbox. The owner of the slot applies it. A missing slot file there
//! holds nothing to change, so it counts as done. Each route then answers
//! as it does on one host.

use super::*;

/// Waits for `go`, under a three-hour SLA.
#[workflow(sla = "3h")]
async fn host_sla_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(input)
}

/// A type with a static start throttle. No test starts it.
#[workflow(throttle(rate = "5/m", burst = 5))]
async fn host_throttled(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let _ = ctx;
    Ok(n)
}

/// An activity with a static rate limit. No test runs it.
#[activity(rate_limit_rps = 0.001, rate_limit_burst = 1.0)]
async fn host_paced(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// The plugin of each host of this module.
fn extend(plugin: HarvestPlugin) -> HarvestPlugin {
    plugin
        .workflows(workflows![host_sla_flow, host_throttled])
        .activities(activities![host_paced])
}

/// Host `b` owns the slot of [`slot_key`], and host `a` owns slot `0`.
fn two_hosts(dir: &Path) -> (Host, Host) {
    let b = boot_with(
        dir,
        &Options::replicated("host-b").owning("8192-16383"),
        extend,
    );
    let a = boot_with(dir, &Options::replicated("host-a").owning("0-8191"), extend);
    (a, b)
}

/// Open the Harvest file at `path` for a test read.
fn open(path: &Path) -> rusqlite::Connection {
    assert!(path.exists(), "no Harvest file at {}", path.display());
    let conn = rusqlite::Connection::open(path).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// `method` to `path` with `body`: the status and the JSON answer.
async fn send(client: &TestClient, method: &str, path: &str, body: &Value) -> (u16, Value) {
    let request = match method {
        "DELETE" => client.delete(path),
        "PUT" => client.put(path).json(body),
        "PATCH" => client.patch(path).json(body),
        _ => client.post(path).json(body),
    };
    let response = request.send().await;
    let status = response.status.as_u16();
    (
        status,
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

/// A start of `workflow` through `client`, on the slot of host `b`.
async fn start_on_b(client: &TestClient, workflow: &str, prefix: &str, input: Value) -> String {
    let (slot, _) = slot_key();
    let router = router();
    let workflow_id = (0..10_000)
        .map(|n| format!("{prefix}-{n}"))
        .find(|id| router.pick_for_new_workflow(workflow, id) == slot)
        .expect("an id on the slot of host b");
    let (status, body) = send(
        client,
        "POST",
        &format!("/harvest/workflows/{workflow}/start"),
        &json!({ "workflow_id": workflow_id, "input": input }),
    )
    .await;
    assert_eq!(status, 201, "{body}");
    body["execution_id"]
        .as_str()
        .expect("an execution id")
        .to_owned()
}

/// A run-defaults recompute on host `a` moves a run in the slot file of
/// host `b`. A Postgres recompute moves the runs of every shard too. Twin of
/// `a_run_defaults_recompute_moves_a_run_in_every_slot_file` on one host.
#[tokio::test(flavor = "multi_thread")]
async fn a_recompute_of_one_host_moves_a_run_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let (_, key) = slot_key();
    let exec = start_on_b(&b.client, "host_sla_flow", "sla", Value::Null).await;

    let (status, body) = send(
        &a.client,
        "PATCH",
        "/harvest/admin/workflow-types/host_sla_flow/run-defaults",
        &json!({ "sla_secs": 60, "recompute_in_flight": true }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let report = &body["recompute"];
    assert_eq!(report["unavailable_shards"], json!([]), "{report}");
    assert_eq!(report["moved_runs"], 1, "{report}");
    let sla: Option<i64> = open(&b.slot_file(&key))
        .query_row(
            "SELECT sla_ms FROM harvest_executions WHERE exec_id = ?1",
            [&exec],
            |row| row.get(0),
        )
        .expect("the run row");
    assert_eq!(sla, Some(60_000), "the run in the slot file of host b");
    a.close_all().await;
    b.close_all().await;
}

/// A run-defaults change on host `a` is the change of every host. Host `b`
/// reads it on its route at once, and its next start takes it within one
/// cache TTL. Postgres keeps one override on the default shard, which each
/// process reads.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_defaults_change_on_one_host_applies_on_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let (_, key) = slot_key();
    let (status, body) = send(
        &a.client,
        "PATCH",
        "/harvest/admin/workflow-types/host_sla_flow/run-defaults",
        &json!({ "sla_secs": 60 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    let read = b
        .client
        .get("/harvest/admin/workflow-types/host_sla_flow/run-defaults")
        .send()
        .await;
    read.assert_ok();
    let view: Value = read.json();
    assert_eq!(view["override"]["sla_secs"], 60, "{view}");

    let deadline = Instant::now() + Duration::from_secs(20);
    let mut n = 0;
    loop {
        n += 1;
        let exec = start_on_b(
            &b.client,
            "host_sla_flow",
            &format!("defaults-{n}"),
            Value::Null,
        )
        .await;
        let sla: Option<i64> = open(&b.slot_file(&key))
            .query_row(
                "SELECT sla_ms FROM harvest_executions WHERE exec_id = ?1",
                [&exec],
                |row| row.get(0),
            )
            .expect("the run row");
        if sla == Some(60_000) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "a start on host b never took the override of host a: {sla:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    a.close_all().await;
    b.close_all().await;
}

/// A completion trigger that host `a` creates reaches the control file of
/// host `b`. Each host keeps its own control file, so the shared control
/// database carries the row, and the list of host `b` shows it.
#[tokio::test(flavor = "multi_thread")]
async fn a_completion_trigger_of_one_host_reaches_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let id = uuid::Uuid::new_v4();
    let (status, body) = send(
        &a.client,
        "POST",
        "/harvest/admin/completion-triggers",
        &json!({
            "id": id,
            "source_workflow_name": "host_sla_flow",
            "target_workflow_name": "host_throttled",
        }),
    )
    .await;
    assert_eq!(status, 201, "{body}");

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let read = b
            .client
            .get("/harvest/admin/completion-triggers")
            .send()
            .await;
        read.assert_ok();
        let list: Value = read.json();
        let rows = list.as_array().cloned().unwrap_or_default();
        if rows.iter().any(|row| row["id"] == json!(id)) {
            assert!(
                rows.iter()
                    .any(|row| row["id"] == json!(id)
                        && row["target_workflow_name"] == "host_throttled"),
                "{list}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the trigger of host a never reached host b: {list}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    a.close_all().await;
    b.close_all().await;
}

/// A recompute on host `a` reads the override that host `a` stored, also
/// in the slot file of host `b`. So it moves the run and reports nothing
/// superseded, even when host `b` sees only its own control file.
#[tokio::test(flavor = "multi_thread")]
async fn a_recompute_on_another_host_reads_the_shared_override() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let (_, key) = slot_key();
    let exec = start_on_b(&b.client, "host_sla_flow", "shared", Value::Null).await;
    // Host `b` serves a change first, so its own control file holds an
    // older value than the change of host `a` below.
    let (status, body) = send(
        &b.client,
        "PATCH",
        "/harvest/admin/workflow-types/host_sla_flow/run-defaults",
        &json!({ "sla_secs": 30 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let (status, body) = send(
        &a.client,
        "PATCH",
        "/harvest/admin/workflow-types/host_sla_flow/run-defaults",
        &json!({ "sla_secs": 90, "recompute_in_flight": true }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let report = &body["recompute"];
    assert_eq!(report["superseded"], false, "{report}");
    assert_eq!(report["unavailable_shards"], json!([]), "{report}");
    let sla: Option<i64> = open(&b.slot_file(&key))
        .query_row(
            "SELECT sla_ms FROM harvest_executions WHERE exec_id = ?1",
            [&exec],
            |row| row.get(0),
        )
        .expect("the run row");
    assert_eq!(sla, Some(90_000));
    a.close_all().await;
    b.close_all().await;
}

/// The override refill rate of the bucket `key` in `table` of the file at
/// `path`. The bucket row must exist.
fn override_of(path: &Path, table: &str, key: &str) -> Option<f64> {
    open(path)
        .query_row(
            &format!("SELECT override_refill_rate FROM {table} WHERE bucket_key = ?1"),
            [key],
            |row| row.get(0),
        )
        .expect("the bucket row")
}

/// The two pacing override routes of this module: the path and the table
/// of the bucket.
const OVERRIDES: [(&str, &str); 2] = [
    (
        "/harvest/admin/rate-limits/host_paced/override",
        "harvest_rate_limit_buckets",
    ),
    (
        "/harvest/admin/start-throttle/host_throttled/override",
        "harvest_start_throttle_buckets",
    ),
];

/// The body of a set on the route `path` of [`OVERRIDES`].
fn override_body(path: &str) -> Value {
    if path.contains("start-throttle") {
        json!({ "refill_per_sec": 2.0, "burst": 3.0, "ttl_secs": 600 })
    } else {
        json!({ "refill_rate": 2.0, "burst": 3.0, "ttl_secs": 600 })
    }
}

/// The clear of an activity rate-limit override and of a start throttle
/// override on host `a` reaches the bucket of host `b`. The first clears
/// meet no slot file on host `b`, which holds nothing to clear. Twin of
/// `each_pacing_override_reaches_every_slot_file` on one host.
#[tokio::test(flavor = "multi_thread")]
async fn a_pacing_override_clear_of_one_host_reaches_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let (_, key) = slot_key();
    assert!(!b.slot_file(&key).exists(), "host b has no slot file yet");
    for (path, _) in OVERRIDES {
        let (status, cleared) = send(&a.client, "DELETE", path, &Value::Null).await;
        assert_eq!(status, 200, "{path}: {cleared}");
    }
    for (path, table) in OVERRIDES {
        let (status, set) = send(&a.client, "POST", path, &override_body(path)).await;
        assert_eq!(status, 200, "{path}: {set}");
        let bucket = set["key"].as_str().expect("the bucket key").to_owned();
        assert_eq!(
            override_of(&b.slot_file(&key), table, &bucket),
            Some(2.0),
            "{path}: the set reaches host b"
        );
        let (status, cleared) = send(&a.client, "DELETE", path, &Value::Null).await;
        assert_eq!(status, 200, "{path}: {cleared}");
        assert_eq!(cleared["key"], set["key"], "{path}: {cleared}");
        assert_eq!(
            override_of(&b.slot_file(&key), table, &bucket),
            None,
            "{path}: the clear reaches host b"
        );
    }
    a.close_all().await;
    b.close_all().await;
}

/// The excluded dates of the calendar `name` in the file at `path`.
/// `None` when the file holds no such calendar.
fn calendar_dates(path: &Path, name: &str) -> Option<Vec<String>> {
    use rusqlite::OptionalExtension as _;
    let conn = open(path);
    conn.query_row(
        "SELECT 1 FROM harvest_calendars WHERE name = ?1",
        [name],
        |_| Ok(()),
    )
    .optional()
    .expect("a calendar read")?;
    let mut statement = conn
        .prepare(
            "SELECT excluded_date FROM harvest_calendar_exclusions \
             WHERE calendar_name = ?1 ORDER BY excluded_date",
        )
        .expect("prepare the date read");
    let dates = statement
        .query_map([name], |row| row.get(0))
        .expect("the date read")
        .collect::<Result<Vec<String>, _>>()
        .expect("each date");
    Some(dates)
}

/// A calendar replace and a delete on host `a` reach the slot file of host
/// `b`. A second delete is a `404`, as on one host. Twin of
/// `each_calendar_write_reaches_every_slot_file`.
#[tokio::test(flavor = "multi_thread")]
async fn a_calendar_replace_and_delete_of_one_host_reach_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let (_, key) = slot_key();
    let created = send(
        &a.client,
        "POST",
        "/harvest/calendars",
        &json!({ "name": "host-days" }),
    )
    .await;
    assert_eq!(created.0, 201, "{created:?}");
    assert_eq!(
        calendar_dates(&b.slot_file(&key), "host-days"),
        Some(Vec::new())
    );

    let replaced = send(
        &a.client,
        "PUT",
        "/harvest/calendars/host-days",
        &json!({ "exclusion_dates": ["2027-01-01"] }),
    )
    .await;
    assert_eq!(replaced.0, 204, "{replaced:?}");
    assert_eq!(
        calendar_dates(&b.slot_file(&key), "host-days"),
        Some(vec!["2027-01-01".to_owned()]),
        "the replace reaches host b"
    );

    let deleted = send(
        &a.client,
        "DELETE",
        "/harvest/calendars/host-days",
        &Value::Null,
    )
    .await;
    assert_eq!(deleted.0, 204, "{deleted:?}");
    assert_eq!(
        calendar_dates(&b.slot_file(&key), "host-days"),
        None,
        "the delete reaches host b"
    );
    let again = send(
        &a.client,
        "DELETE",
        "/harvest/calendars/host-days",
        &Value::Null,
    )
    .await;
    assert_eq!(again.0, 404, "{again:?}");
    a.close_all().await;
    b.close_all().await;
}

/// The weight of the fairness key `key` of the default queue in the file
/// at `path`.
fn weight_of(path: &Path, key: &str) -> Option<f64> {
    use rusqlite::OptionalExtension as _;
    open(path)
        .query_row(
            "SELECT weight FROM harvest_fairness_weights \
             WHERE queue_name = 'default' AND fairness_key = ?1",
            [key],
            |row| row.get(0),
        )
        .optional()
        .expect("a weight read")
}

/// A fairness weight set and clear on host `a` reach the slot file of host
/// `b`. Each answers `200`, as on one host. Twin of the shard writes of
/// `fairness_weights_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_fairness_weight_of_one_host_reaches_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let (_, key) = slot_key();
    start_on_b(&b.client, "takeover_flow", "weighted", json!({})).await;
    let path = "/harvest/admin/queues/default/fairness/tenant-a";

    let (status, body) = send(&a.client, "POST", path, &json!({ "weight": 4.0 })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["weight"], 4.0, "{body}");
    assert_eq!(weight_of(&b.slot_file(&key), "tenant-a"), Some(4.0));

    let (status, body) = send(&a.client, "DELETE", path, &Value::Null).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["cleared"], true, "{body}");
    assert_eq!(weight_of(&b.slot_file(&key), "tenant-a"), None);
    a.close_all().await;
    b.close_all().await;
}

/// Store a dead letter of the run `exec` in the Harvest file `file`, on
/// `queue`. Return its id.
fn store_dead_letter(file: &Path, exec: &str, queue: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    open(file)
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at, owner, severity, workflow_name, \
                quota_key) \
             SELECT ?1, ?2, ?3, 'ACTIVITY', ?4, NULL, '{\"test\":true}', 'boom', 3, ?5, \
                    NULL, NULL, \
                    (SELECT workflow_name FROM harvest_executions WHERE exec_id = ?4), NULL",
            rusqlite::params![
                id,
                uuid::Uuid::new_v4().to_string(),
                queue,
                exec,
                jiff::Timestamp::now().as_microsecond(),
            ],
        )
        .expect("store a dead letter");
    id
}

/// The dead letters of the file at `path`.
fn dead_letters_in(path: &Path) -> i64 {
    open(path)
        .query_row("SELECT COUNT(*) FROM harvest_dead_letters", [], |row| {
            row.get(0)
        })
        .expect("count the dead letters")
}

/// A bulk discard and a single replay on host `a` act on the dead letters
/// in the slot file of host `b`. Twin of
/// `bulk_discard_removes_entries_without_enqueueing` and of
/// `a_single_replay_finds_the_slot_of_its_run` on one host.
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_letter_call_of_one_host_acts_on_a_row_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let (_, key) = slot_key();
    let exec = start_on_b(
        &b.client,
        "takeover_flow",
        "lettered",
        json!({ "wait": true }),
    )
    .await;
    activity_done(&b.client, &exec).await;
    let file = b.slot_file(&key);
    store_dead_letter(&file, &exec, "gone");
    let kept = store_dead_letter(&file, &exec, "kept");

    let (status, body) = send(
        &a.client,
        "POST",
        "/harvest/dead-letters/discard",
        &json!({ "queue_name": "gone" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["matched"], 1, "{body}");
    assert_eq!(body["acted_on"], 1, "{body}");
    assert_eq!(dead_letters_in(&file), 1, "the discard reaches host b");

    let (status, body) = send(
        &a.client,
        "POST",
        &format!("/harvest/dead-letters/{kept}/replay"),
        &json!({}),
    )
    .await;
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["dead_letter_id"], kept, "{body}");
    assert_eq!(body["task_id"], exec, "{body}");
    assert_eq!(dead_letters_in(&file), 0, "the replay reaches host b");

    let unknown = uuid::Uuid::new_v4();
    let (status, body) = send(
        &a.client,
        "POST",
        &format!("/harvest/dead-letters/{unknown}/replay"),
        &json!({}),
    )
    .await;
    assert_eq!(status, 404, "{body}");
    a.close_all().await;
    b.close_all().await;
}

/// The slot count of the down-host test, so host `b` owns several slots.
const MANY: u32 = 8;

/// The deadline of one front write, as `front.rs` sets it.
const DEADLINE: Duration = Duration::from_secs(10);

/// Host `b` is down: its lease row stands, and no process drains the inbox
/// rows of its slots. A fan-out write on host `a` waits for one forward to
/// `b`, then fails each other slot of `b` at once. So the call fails in
/// about one deadline, not one for each slot.
#[tokio::test(flavor = "multi_thread")]
async fn a_fan_out_over_the_slots_of_a_down_host_waits_one_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_with(
        dir.path(),
        &Options::replicated("host-a").owning("0-8191"),
        |plugin| plugin.sqlite_slots(MANY),
    );
    let far: Vec<i32> = fleet_slot_shards(MANY)
        .expect("a slot count")
        .into_iter()
        .map(ShardId::as_i32)
        .filter(|slot| *slot >= 8192)
        .collect();
    assert_eq!(far.len(), 4, "host b owns four slots");
    let lease = jiff::Timestamp::now().as_millisecond() + 600_000;
    rusqlite::Connection::open(dir.path().join("control.db"))
        .expect("the control database")
        .execute(
            "INSERT INTO _autumn_fleet_slot_owners \
             (range_start, range_end, owner_id, epoch, lease_expires_at) \
             VALUES (8192, 16383, 'host-b', 1000, ?1)",
            [lease],
        )
        .expect("the lease row of host b");

    let began = Instant::now();
    let (status, body) = send(
        &a.client,
        "POST",
        "/harvest/calendars",
        &json!({ "name": "unreached" }),
    )
    .await;
    let took = began.elapsed();
    assert_eq!(status, 503, "{body}");
    let message = body.to_string();
    for slot in &far {
        assert!(
            message.contains(&format!("shard {slot}: ")),
            "{slot}: {message}"
        );
    }
    assert!(
        took < DEADLINE * 2,
        "the fan-out took {took:?}, more than one deadline for host b"
    );
    a.close_all().await;
}

/// Hosts `b` and `c` are down: each lease row stands, and no process
/// drains the inbox rows of their slots. A fan-out write on host `a` checks
/// both hosts at once. So the call fails in about one deadline, not one
/// for each host that is down.
#[tokio::test(flavor = "multi_thread")]
async fn a_fan_out_over_two_down_hosts_waits_one_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_with(
        dir.path(),
        &Options::replicated("host-a").owning("0-8191"),
        |plugin| plugin.sqlite_slots(MANY),
    );
    let far: Vec<i32> = fleet_slot_shards(MANY)
        .expect("a slot count")
        .into_iter()
        .map(ShardId::as_i32)
        .filter(|slot| *slot >= 8192)
        .collect();
    assert_eq!(far.len(), 4, "hosts b and c own two slots each");
    let lease = jiff::Timestamp::now().as_millisecond() + 600_000;
    let control =
        rusqlite::Connection::open(dir.path().join("control.db")).expect("the control database");
    let rows = [
        (8192, 12287, "host-b", 1000),
        (12288, 16383, "host-c", 1001),
    ];
    for (start, end, owner, epoch) in rows {
        control
            .execute(
                "INSERT INTO _autumn_fleet_slot_owners \
                 (range_start, range_end, owner_id, epoch, lease_expires_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                rusqlite::params![start, end, owner, epoch, lease],
            )
            .expect("the lease row of a down host");
    }

    let began = Instant::now();
    let (status, body) = send(
        &a.client,
        "POST",
        "/harvest/calendars",
        &json!({ "name": "unreached" }),
    )
    .await;
    let took = began.elapsed();
    assert_eq!(status, 503, "{body}");
    let message = body.to_string();
    for slot in &far {
        assert!(
            message.contains(&format!("shard {slot}: ")),
            "{slot}: {message}"
        );
    }
    assert!(
        took < DEADLINE + DEADLINE / 2,
        "the fan-out took {took:?}, more than one deadline for two down hosts"
    );
    a.close_all().await;
}

/// An outbox start on host `a` for the slot of host `b` reaches host `b`.
/// The relay sends the start through the inbox, as an HTTP start does, and
/// marks the row delivered. On Postgres any process starts a run on any
/// shard.
#[tokio::test(flavor = "multi_thread")]
async fn an_outbox_start_reaches_the_slot_of_another_host() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let (slot, key) = slot_key();
    let router = router();
    let workflow_id = (0..10_000)
        .map(|n| format!("outbox-{n}"))
        .find(|id| router.pick_for_new_workflow("host_sla_flow", id) == slot)
        .expect("an id on the slot of host b");
    {
        let state = a.client.state();
        let pool = state.pool().expect("the control database");
        let mut conn = pool.get().await.unwrap();
        autumn_harvest_plugin::sqlite::enqueue_workflow_start_outbox(
            &mut conn,
            &autumn_harvest_plugin::WorkflowStartRequest {
                workflow_name: "host_sla_flow".to_owned(),
                workflow_id: workflow_id.clone(),
                queue_name: "default".to_owned(),
                input: Value::Null,
                memo: None,
                search_attrs: None,
            },
        )
        .await
        .unwrap();
    }

    let delivered = autumn_harvest_plugin::flush_workflow_start_outbox(a.client.state())
        .await
        .expect("a flush");

    assert_eq!(delivered, 1, "the row of the slot of host b");
    let runs: i64 = open(&b.slot_file(&key))
        .query_row(
            "SELECT COUNT(*) FROM harvest_executions WHERE workflow_id = ?1",
            [&workflow_id],
            |row| row.get(0),
        )
        .expect("the run count");
    assert_eq!(runs, 1, "the run in the slot file of host b");
    a.close_all().await;
    b.close_all().await;
}
