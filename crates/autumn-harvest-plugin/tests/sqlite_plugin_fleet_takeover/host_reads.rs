//! The fleet reads of a fleet of many hosts.
//!
//! A Postgres read that spans the shards reads every shard, whatever node
//! serves it. Each host of a slot fleet keeps its slot files on its own
//! volume. So a read on one host sends a read-only op through the inbox
//! for each slot of another host. The owner of the slot answers it.
//! The read then answers `complete`, as it does on one host.

use super::*;

/// Waits for `go`. The schedule of [`extend`] targets it.
#[workflow]
async fn host_read_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(input)
}

/// The plugin of each host of this module. The hourly schedule lives on the
/// default slot, which host `b` owns.
fn extend(plugin: HarvestPlugin) -> HarvestPlugin {
    plugin
        .workflows(workflows![host_read_flow])
        .workflow_schedule(
            WorkflowSchedule::new(
                "host_read_flow",
                Schedule::Interval(Duration::from_secs(3600)),
            )
            .with_jitter(Duration::ZERO),
        )
}

/// Host `b` owns the default slot `0`, and host `a` owns the slot of
/// [`slot_key`]. Each read in this module runs on host `a`.
fn two_hosts(dir: &Path) -> (Host, Host) {
    let b = boot_with(dir, &Options::replicated("host-b").owning("0-8191"), extend);
    let a = boot_with(
        dir,
        &Options::replicated("host-a").owning("8192-16383"),
        extend,
    );
    (a, b)
}

/// A GET of `path`: the status and the body text.
async fn get(client: &TestClient, path: &str) -> (u16, String) {
    let response = client.get(path).send().await;
    (
        response.status.as_u16(),
        String::from_utf8_lossy(&response.body).into_owned(),
    )
}

/// Whether the JSON `body` reports a shard that the read missed.
fn partial(body: &Value) -> bool {
    match body {
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            (key == "status" && value == "partial")
                || (key == "unavailable_shards"
                    && value.as_array().is_some_and(|shards| !shards.is_empty()))
                || partial(value)
        }),
        Value::Array(items) => items.iter().any(partial),
        _ => false,
    }
}

/// The text that a Vantage page shows for a shard that it missed.
const PAGE_GAPS: &[&str] = &[
    "Partial results",
    "unreachable",
    "unavailable",
    "could not be read",
];

/// The JSON fleet reads that a slot of another host made `partial`.
const JSON_READS: &[&str] = &[
    "/harvest/workflows",
    "/harvest/workflows?no_progress_minutes=1",
    "/harvest/workflows?history_bloat_min_events=1",
    "/harvest/admin/schedules",
    "/harvest/admin/schedules/herd",
    "/harvest/dags",
    "/harvest/dead-letters/aggregate?group_by=workflow_name",
    "/harvest/admin/overrides",
    "/harvest/admin/usage?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z",
    "/harvest/admin/codec/rotation",
    "/harvest/activities",
    "/harvest/admin/external-handoffs",
    "/harvest/admin/queues/default/fairness",
    "/harvest/admin/workflow-types/reachability",
    "/harvest/admin/version-gates/usage",
    "/harvest/admin/status",
    "/harvest/admin/shards/health",
    "/harvest/admin/queue-coverage",
];

/// The text of a read that treated a slot of another host as down.
const NOT_OWNER: &str = "does not own";

/// The Vantage pages that a slot of another host made partial.
const PAGE_READS: &[&str] = &[
    "/harvest/ui/workflows",
    "/harvest/ui/schedules",
    "/harvest/ui/dags",
    "/harvest/ui/dead-letters",
    "/harvest/ui/workers",
];

/// Each fleet read on host `a` reads the slot file of host `b` through its
/// owner. So no read reports that slot as unavailable, as a Postgres read
/// of every shard does not. Twin of the one-host reads in
/// `sqlite_plugin_slots`.
#[tokio::test(flavor = "multi_thread")]
async fn each_fleet_read_of_one_host_reads_the_slot_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let default_slot = fleet_slot_shards(SHARDS).expect("a slot count")[0];
    start(
        &b.client,
        &id_on(default_slot, "read"),
        json!({ "token": "read", "wait": true }),
    )
    .await;

    let mut gaps = Vec::new();
    for path in JSON_READS {
        let (status, text) = get(&a.client, path).await;
        let body: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if status != 200 || partial(&body) || text.contains(NOT_OWNER) {
            gaps.push(format!("{path}: {status} {text}"));
        }
    }
    for path in PAGE_READS {
        let (status, text) = get(&a.client, path).await;
        if status != 200 || PAGE_GAPS.iter().any(|gap| text.contains(gap)) {
            gaps.push(format!("{path}: {status}"));
        }
    }
    assert!(
        gaps.is_empty(),
        "reads that missed host b:\n{}",
        gaps.join("\n")
    );
    a.close_all().await;
    b.close_all().await;
}

/// The run list on host `a` shows a run in the slot file of host `b`, and
/// so does the Vantage run list.
#[tokio::test(flavor = "multi_thread")]
async fn the_run_list_of_one_host_shows_a_run_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let default_slot = fleet_slot_shards(SHARDS).expect("a slot count")[0];
    let exec = start(
        &b.client,
        &id_on(default_slot, "listed"),
        json!({ "token": "listed", "wait": true }),
    )
    .await;

    let (status, text) = get(&a.client, "/harvest/workflows").await;
    assert_eq!(status, 200, "{text}");
    assert!(text.contains(&exec), "{text}");
    let (status, page) = get(&a.client, "/harvest/ui/workflows").await;
    assert_eq!(status, 200);
    assert!(page.contains(&exec), "the Vantage list misses {exec}");
    a.close_all().await;
    b.close_all().await;
}

/// The id of the schedule of `host_read_flow`, as the list on `client`
/// shows it.
async fn schedule_id(client: &TestClient) -> String {
    let (status, text) = get(client, "/harvest/admin/schedules").await;
    assert_eq!(status, 200, "{text}");
    let body: Value = serde_json::from_str(&text).expect("a JSON list");
    let rows = body
        .as_array()
        .cloned()
        .or_else(|| body["schedules"].as_array().cloned())
        .unwrap_or_default();
    rows.iter()
        .find(|row| row["name"] == "host_read_flow" || row["workflow_name"] == "host_read_flow")
        .and_then(|row| row["id"].as_str())
        .unwrap_or_else(|| panic!("no schedule of host_read_flow in {text}"))
        .to_owned()
}

/// A by-id schedule route on host `a` reads a schedule in the slot file of
/// host `b` through its owner. Postgres reads the shard of the schedule, so
/// the route never answers `503` for a live owner.
#[tokio::test(flavor = "multi_thread")]
async fn a_by_id_schedule_route_of_one_host_reads_a_schedule_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let id = schedule_id(&b.client).await;

    for path in [
        format!("/harvest/admin/schedules/{id}/runs"),
        format!("/harvest/admin/schedules/{id}/decisions"),
        format!("/harvest/admin/schedules/{id}/preview"),
    ] {
        let (status, text) = get(&a.client, &path).await;
        assert_eq!(status, 200, "{path}: {text}");
    }
    let one = format!("/harvest/admin/schedules/{id}");
    let (status, text) = get(&a.client, &one).await;
    assert_eq!(status, 200, "{one}: {text}");
    assert!(text.contains("host_read_flow"), "{text}");

    // The owner applies the patch, and the answer reads its file.
    let response = a
        .client
        .patch(&one)
        .json(&json!({ "jitter_secs": 5 }))
        .send()
        .await;
    let text = String::from_utf8_lossy(&response.body).into_owned();
    assert_eq!(response.status.as_u16(), 200, "PATCH {one}: {text}");
    let patched: Value = serde_json::from_str(&text).expect("a JSON entry");
    assert_eq!(patched["jitter_secs"], 5, "{text}");
    a.close_all().await;
    b.close_all().await;
}

/// Whether the schedule `id` on `client` is paused, as the owner reads it.
async fn schedule_paused(client: &TestClient, id: &str) -> bool {
    let path = format!("/harvest/admin/schedules/{id}");
    let (status, text) = get(client, &path).await;
    assert_eq!(status, 200, "{path}: {text}");
    let entry: Value = serde_json::from_str(&text).expect("a JSON entry");
    entry["is_paused"]
        .as_bool()
        .unwrap_or_else(|| panic!("no is_paused in {text}"))
}

/// A bulk pause and a bulk resume on host `a` change the schedule in the
/// slot file of host `b`. The page lists that schedule, so the action
/// changes it too. The owner applies each write. Postgres writes each
/// shard that the filters match.
#[tokio::test(flavor = "multi_thread")]
async fn a_schedule_bulk_action_of_one_host_changes_a_schedule_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let id = schedule_id(&b.client).await;
    assert!(!schedule_paused(&b.client, &id).await, "active at boot");

    for (path, paused) in [
        ("/harvest/ui/schedules/bulk-pause", true),
        ("/harvest/ui/schedules/bulk-resume", false),
    ] {
        let response = a.client.post(path).form("kind=Workflow").send().await;
        let location = response.header("location").unwrap_or_default().to_owned();
        assert!(
            response.status.is_redirection(),
            "{path}: {}",
            String::from_utf8_lossy(&response.body)
        );
        assert!(
            location.contains("1%20schedule") || location.contains("1+schedule"),
            "{path} changed no schedule: {location}"
        );
        assert_eq!(schedule_paused(&b.client, &id).await, paused, "{path}");
    }
    a.close_all().await;
    b.close_all().await;
}

/// The unscoped change stream on host `a` hears a run in the slot file of
/// host `b`. That file is not on the volume of `a`, so no poll of `a`
/// reads it. Host `b` notes each change in the control database instead.
/// A Postgres stream hears every node.
#[tokio::test(flavor = "multi_thread")]
async fn the_change_stream_of_one_host_hears_a_run_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let default_slot = fleet_slot_shards(SHARDS).expect("a slot count")[0];
    let fleet = a.harvest();
    let router = a.client.into_router();

    let mut reader = super::change_stream::open(&router, "/harvest/workflows/changes/stream").await;
    reader.settle().await;
    start(
        &b.client,
        &id_on(default_slot, "heard"),
        json!({ "token": "heard", "wait": true }),
    )
    .await;
    reader.changed().await;
    fleet.database_fleet().close_all().await;
    b.close_all().await;
}

/// The replay canary on host `a` samples a run in the slot file of host
/// `b`. The owner replays it and answers the report only, so no history
/// crosses the inbox. A Postgres canary samples every shard.
#[tokio::test(flavor = "multi_thread")]
async fn the_replay_canary_of_one_host_replays_a_run_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let default_slot = fleet_slot_shards(SHARDS).expect("a slot count")[0];
    start(
        &b.client,
        &id_on(default_slot, "canary"),
        json!({ "token": "canary", "wait": true }),
    )
    .await;

    let response = a
        .client
        .post("/harvest/admin/workflows/replay-canary")
        .json(&json!({ "sample_size": 10 }))
        .send()
        .await;
    let text = String::from_utf8_lossy(&response.body).into_owned();
    assert_eq!(response.status.as_u16(), 200, "{text}");
    let report: Value = serde_json::from_str(&text).expect("a JSON report");
    assert_eq!(report["verdict"], "pass", "{text}");
    // The only run is in the slot file of host b.
    assert_eq!(report["sampled"], 1, "{text}");
    assert_eq!(report["replay_succeeded"], 1, "{text}");
    a.close_all().await;
    b.close_all().await;
}

/// The batch and the sample history exports on host `a` export a run in
/// the slot file of host `b`. The owner reads the candidates and loads each
/// history. A Postgres export reads every shard.
#[tokio::test(flavor = "multi_thread")]
async fn the_history_exports_of_one_host_export_a_run_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let default_slot = fleet_slot_shards(SHARDS).expect("a slot count")[0];
    let exec = start(
        &b.client,
        &id_on(default_slot, "exported"),
        json!({ "token": "exported", "wait": true }),
    )
    .await;

    for path in [
        "/harvest/admin/history/exports?states=RUNNING",
        "/harvest/admin/history/export-sample?states=RUNNING",
    ] {
        let (status, text) = get(&a.client, path).await;
        assert_eq!(status, 200, "{path}: {text}");
        let body: Value = serde_json::from_str(&text).expect("a JSON export");
        assert!(!partial(&body), "{path}: {text}");
        assert!(!text.contains(NOT_OWNER), "{path}: {text}");
        let exports = body["exports"].as_array().cloned().unwrap_or_default();
        assert!(
            exports.iter().any(|row| row.to_string().contains(&exec)),
            "{path} misses {exec}: {text}"
        );
        let failures = body["failures"].as_array().cloned().unwrap_or_default();
        assert!(failures.is_empty(), "{path}: {text}");
    }
    a.close_all().await;
    b.close_all().await;
}

/// The slot count of the down-host export test, so host `b` owns several
/// slots.
const MANY: u32 = 8;

/// The deadline of one front op, as `front.rs` sets it.
const DEADLINE: Duration = Duration::from_secs(10);

/// Host `b` is down: its lease row stands, and no process drains the inbox
/// rows of its slots. Each history export on host `a` waits for one
/// forward to `b`, then fails each other slot of `b` at once. So each
/// export answers `partial` in about one deadline, not one for each slot.
#[tokio::test(flavor = "multi_thread")]
async fn a_history_export_over_a_down_host_waits_one_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_with(
        dir.path(),
        &Options::replicated("host-a").owning("0-8191"),
        |plugin| plugin.sqlite_slots(MANY),
    );
    let far: Vec<i64> = fleet_slot_shards(MANY)
        .expect("a slot count")
        .into_iter()
        .map(ShardId::as_i32)
        .filter(|slot| *slot >= 8192)
        .map(i64::from)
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

    for path in [
        "/harvest/admin/history/exports?states=RUNNING",
        "/harvest/admin/history/export-sample?states=RUNNING",
    ] {
        let began = Instant::now();
        let (status, text) = get(&a.client, path).await;
        let took = began.elapsed();
        assert_eq!(status, 200, "{path}: {text}");
        let body: Value = serde_json::from_str(&text).expect("a JSON export");
        assert!(partial(&body), "{path}: {text}");
        let mut unavailable: Vec<i64> = body["shard_coverage"]["unavailable_shards"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|shard| shard["shard_id"].as_i64())
            .collect();
        unavailable.sort_unstable();
        assert_eq!(unavailable, far, "{path}: {text}");
        assert!(
            took < DEADLINE * 2,
            "the {path} export took {took:?}, more than one deadline for host b"
        );
    }
    a.close_all().await;
}
