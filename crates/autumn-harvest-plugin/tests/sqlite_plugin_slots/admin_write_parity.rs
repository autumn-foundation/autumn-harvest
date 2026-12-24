//! The admin writes that change the stored state of each file.
//!
//! A Postgres type-defaults change moves the in-flight rows of every shard.
//! A rate-limit baseline and each pacing override write every shard. Slot
//! mode keeps those rules over its files: each write reaches each slot file
//! and the control file, as each shard.

use super::*;

/// Waits for `go`, under a three-hour SLA.
#[workflow(sla = "3h")]
async fn slot_sla_flow(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())
}

/// A type with a static start throttle. No test starts it.
#[workflow(throttle(rate = "5/m", burst = 5))]
async fn slot_throttled(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let _ = ctx;
    Ok(n)
}

/// An activity with a static rate limit. No test runs it.
#[activity(rate_limit_rps = 0.001, rate_limit_burst = 1.0)]
async fn slot_paced(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// The workflows of this module.
pub fn workflows() -> Vec<WorkflowInfo> {
    vec![slot_sla_flow_info(), slot_throttled_info()]
}

/// The activities of this module.
pub fn activities() -> Vec<ActivityInfo> {
    vec![slot_paced_info()]
}

/// One `slot_sla_flow` run on each slot. Returns the slot and the run.
async fn a_run_on_each_slot(host: &Host) -> Vec<(ShardId, String)> {
    let mut runs = Vec::new();
    for target in fleet_slot_shards(4).unwrap() {
        let id = id_on(4, "slot_sla_flow", target, "sla");
        let exec = start(&host.client, "slot_sla_flow", &id, Value::Null).await;
        runs.push((target, exec));
    }
    runs
}

/// Open the Harvest file at `path` for a test read or write.
fn open(path: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// The stored SLA budget of the run `exec` of the file at `path`.
fn sla_ms(path: &Path, exec: &str) -> Option<i64> {
    open(path)
        .query_row(
            "SELECT sla_ms FROM harvest_executions WHERE exec_id = ?1",
            rusqlite::params![exec],
            |row| row.get(0),
        )
        .expect("the run row")
}

/// PATCH the run defaults of `slot_sla_flow` with a recompute. Returns the
/// recompute report.
async fn recompute(client: &TestClient, sla_secs: u64) -> Value {
    let response = client
        .patch("/harvest/admin/workflow-types/slot_sla_flow/run-defaults")
        .json(&json!({ "sla_secs": sla_secs, "recompute_in_flight": true }))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    body["recompute"].clone()
}

/// A run-defaults recompute moves the in-flight runs of every slot file, as
/// a Postgres recompute moves the runs of every shard. A repeat moves none.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_defaults_recompute_moves_a_run_in_every_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let runs = a_run_on_each_slot(&host).await;

    let report = recompute(&host.client, 60).await;
    assert_eq!(report["moved_runs"], 4, "{report}");
    assert_eq!(report["unavailable_shards"], json!([]), "{report}");
    assert_eq!(report["superseded"], false, "{report}");
    for (target, exec) in &runs {
        assert_eq!(
            sla_ms(&host.slot_file(*target), exec),
            Some(60_000),
            "the run of slot {target:?}"
        );
    }
    assert_eq!(recompute(&host.client, 60).await["moved_runs"], 0);
    host.close_all().await;
}

/// Insert a pending task row of `slot_capped` under its code cap, on a
/// queue that no worker polls. Returns its id.
fn parked_capped_task(path: &Path) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    open(path)
        .execute(
            "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
             state, attempt, run_at, seq, scheduled_at, concurrency_key, concurrency_cap) \
             VALUES (?1, ?2, ?3, 'slot_capped', 'null', 'parked', 'PENDING', 0, 0, \
                     (SELECT COALESCE(MAX(seq), 0) + 1 FROM harvest_tasks), 0, 'slot_capped', 2)",
            rusqlite::params![
                id,
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string()
            ],
        )
        .expect("insert a task row");
    id
}

/// The stored cap of the task row `id` of the file at `path`.
fn task_cap(path: &Path, id: &str) -> Option<i64> {
    open(path)
        .query_row(
            "SELECT concurrency_cap FROM harvest_tasks WHERE task_id = ?1",
            rusqlite::params![id],
            |row| row.get(0),
        )
        .expect("the task row")
}

/// An activity cap change rewrites the live task rows of every slot file,
/// as a Postgres cap change rewrites the rows of every shard.
#[tokio::test(flavor = "multi_thread")]
async fn an_activity_cap_rewrite_reaches_a_task_in_every_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let tasks: Vec<(ShardId, String)> = a_run_on_each_slot(&host)
        .await
        .into_iter()
        .map(|(target, _)| (target, parked_capped_task(&host.slot_file(target))))
        .collect();

    let response = host
        .client
        .patch("/harvest/admin/activity-types/slot_capped/defaults")
        .json(&json!({ "max_concurrent": 1 }))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    let report = &body["cap_rewrite"];
    assert_eq!(report["rewritten_tasks"], 4, "{report}");
    assert_eq!(report["unavailable_shards"], json!([]), "{report}");
    assert_eq!(report["superseded"], false, "{report}");
    for (target, id) in &tasks {
        assert_eq!(
            task_cap(&host.slot_file(*target), id),
            Some(1),
            "the task of slot {target:?}"
        );
    }
    host.close_all().await;
}

/// The refill rate and the override refill rate of the bucket `key` in
/// the table `table` of the file at `path`. `None` when no row exists.
fn bucket(path: &Path, table: &str, key: &str) -> Option<(f64, Option<f64>)> {
    use rusqlite::OptionalExtension as _;
    assert!(path.exists(), "no Harvest file at {}", path.display());
    open(path)
        .query_row(
            &format!("SELECT refill_rate, override_refill_rate FROM {table} WHERE bucket_key = ?1"),
            rusqlite::params![key],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .expect("a bucket read")
}

/// The control file and the file of each slot of `host`.
fn every_file(host: &Host) -> Vec<PathBuf> {
    fleet_slot_shards(4)
        .unwrap()
        .into_iter()
        .map(|target| host.slot_file(target))
        .chain([host.control.clone()])
        .collect()
}

/// Send `method` to `path` with `body`. Returns the status and the body.
async fn send(client: &TestClient, method: &str, path: &str, body: &Value) -> (u16, Value) {
    let request = match method {
        "DELETE" => client.delete(path),
        _ => client.post(path).json(body),
    };
    let response = request.send().await;
    let status = response.status.as_u16();
    (
        status,
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

/// A rate-limit baseline writes the bucket of every file, as the Postgres
/// route writes every shard. It creates a missing slot file, so a task
/// that lands there later reads the baseline.
#[tokio::test(flavor = "multi_thread")]
async fn a_rate_limit_baseline_reaches_every_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let answer = send(
        &host.client,
        "POST",
        "/harvest/admin/rate-limits/slot-key",
        &json!({ "refill_rate": 4.0, "burst": 8.0 }),
    )
    .await;
    assert_eq!(answer, (200, json!({ "ok": true })));
    for file in every_file(&host) {
        let row = bucket(&file, "harvest_rate_limit_buckets", "slot-key");
        assert_eq!(row.map(|row| row.0), Some(4.0), "{}", file.display());
    }
    host.close_all().await;
}

/// The bullet of `docs/sqlite-plugin.md` that starts with `title`, with
/// its whitespace collapsed. It ends at the next bullet.
fn slot_doc_bullet(title: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/sqlite-plugin.md");
    let doc = std::fs::read_to_string(&path).expect("docs/sqlite-plugin.md");
    let doc = doc.split_whitespace().collect::<Vec<_>>().join(" ");
    let start = doc
        .find(title)
        .unwrap_or_else(|| panic!("no bullet {title}"));
    let rest = &doc[start + title.len()..];
    let end = rest.find(" - **").unwrap_or(rest.len());
    rest[..end].to_owned()
}

/// A baseline set before the fan-out is in the control file only. A
/// baseline has no TTL, so the doc tells an operator to post it again, as
/// it does for an older calendar.
#[test]
fn the_slot_doc_tells_an_operator_to_post_an_older_baseline_again() {
    let bullet =
        slot_doc_bullet("**A rate-limit baseline and each pacing override reach every file.**");
    for needle in [
        "A baseline set before this change is in the control file only.",
        "Post it again to copy it to each slot file.",
    ] {
        assert!(
            bullet.contains(needle),
            "the baseline bullet must say: {needle}"
        );
    }
}

/// Set, then clear, the pacing override at `path`. After each call, the
/// bucket of each file holds the override, then no override.
async fn assert_override_reaches_every_file(host: &Host, path: &str, body: &Value, table: &str) {
    let (status, set) = send(&host.client, "POST", path, body).await;
    assert_eq!(status, 200, "{path}: {set}");
    let key = set["key"].as_str().expect("the bucket key").to_owned();
    for file in every_file(host) {
        let row = bucket(&file, table, &key);
        assert_eq!(
            row.and_then(|row| row.1),
            Some(2.0),
            "{path}: {}",
            file.display()
        );
    }
    let (status, cleared) = send(&host.client, "DELETE", path, &Value::Null).await;
    assert_eq!(status, 200, "{path}: {cleared}");
    for file in every_file(host) {
        let row = bucket(&file, table, &key).expect("the bucket stays");
        assert_eq!(row.1, None, "{path}: {}", file.display());
    }
}

/// The pacing override of an activity rate limit and of a start throttle
/// reaches the bucket of every file. Each Postgres override route writes
/// every shard. A clear reaches every file too.
#[tokio::test(flavor = "multi_thread")]
async fn each_pacing_override_reaches_every_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    assert_override_reaches_every_file(
        &host,
        "/harvest/admin/rate-limits/slot_paced/override",
        &json!({ "refill_rate": 2.0, "burst": 3.0, "ttl_secs": 600 }),
        "harvest_rate_limit_buckets",
    )
    .await;
    assert_override_reaches_every_file(
        &host,
        "/harvest/admin/start-throttle/slot_throttled/override",
        &json!({ "refill_per_sec": 2.0, "burst": 3.0, "ttl_secs": 600 }),
        "harvest_start_throttle_buckets",
    )
    .await;
    host.close_all().await;
}

/// The excluded dates of the calendar `name` in the file at `path`, in date
/// order. `None` when the file holds no such calendar.
fn calendar_dates(path: &Path, name: &str) -> Option<Vec<String>> {
    use rusqlite::OptionalExtension as _;
    assert!(path.exists(), "no Harvest file at {}", path.display());
    let conn = open(path);
    conn.query_row(
        "SELECT 1 FROM harvest_calendars WHERE name = ?1",
        rusqlite::params![name],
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
        .query_map(rusqlite::params![name], |row| row.get(0))
        .expect("the date read")
        .collect::<Result<Vec<String>, _>>()
        .expect("each date");
    Some(dates)
}

/// A calendar create, a date replace and a delete reach every file. Each
/// slot file holds a run first. Each Postgres calendar write reaches every
/// shard. A slot file schedule reads
/// the calendar of its own file, so a calendar of the control file alone
/// excludes nothing there.
#[tokio::test(flavor = "multi_thread")]
async fn each_calendar_write_reaches_every_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    a_run_on_each_slot(&host).await;
    let created = send(
        &host.client,
        "POST",
        "/harvest/calendars",
        &json!({ "name": "slot-days", "description": "holidays" }),
    )
    .await;
    assert_eq!(created.0, 201, "{created:?}");
    assert_eq!(created.1["name"], "slot-days", "{created:?}");
    for file in every_file(&host) {
        assert_eq!(
            calendar_dates(&file, "slot-days"),
            Some(Vec::new()),
            "{}",
            file.display()
        );
    }
    let taken = send(
        &host.client,
        "POST",
        "/harvest/calendars",
        &json!({ "name": "slot-days" }),
    )
    .await;
    assert_eq!(taken.0, 409, "{taken:?}");

    let response = host
        .client
        .put("/harvest/calendars/slot-days")
        .json(&json!({ "exclusion_dates": ["2027-01-01", "2027-12-25"] }))
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 204);
    for file in every_file(&host) {
        assert_eq!(
            calendar_dates(&file, "slot-days"),
            Some(vec!["2027-01-01".to_owned(), "2027-12-25".to_owned()]),
            "{}",
            file.display()
        );
    }

    let deleted = send(
        &host.client,
        "DELETE",
        "/harvest/calendars/slot-days",
        &Value::Null,
    )
    .await;
    assert_eq!(deleted.0, 204, "{deleted:?}");
    for file in every_file(&host) {
        assert_eq!(
            calendar_dates(&file, "slot-days"),
            None,
            "{}",
            file.display()
        );
    }
    let again = send(
        &host.client,
        "DELETE",
        "/harvest/calendars/slot-days",
        &Value::Null,
    )
    .await;
    assert_eq!(again.0, 404, "{again:?}");
    host.close_all().await;
}
