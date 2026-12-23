//! The `GET /workflows` filter keys of Postgres over the slot files.
//!
//! A Postgres list reads each shard with the filters of the request, then
//! merges the rows in one global order. Slot mode keeps that rule over its
//! files, for each key and for each discovery path.

use super::*;

/// The workflow ids of `body`, a list as a bare array or in its envelope.
fn workflow_ids(body: &Value) -> Vec<String> {
    body.as_array()
        .or_else(|| body["workflows"].as_array())
        .unwrap_or_else(|| panic!("a workflow list: {body}"))
        .iter()
        .map(|row| row["workflow_id"].as_str().expect("workflow_id").to_owned())
        .collect()
}

fn raw(path: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

async fn get(host: &Host, path: &str) -> (u16, Value) {
    let response = host.client.get(&format!("/harvest{path}")).send().await;
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (response.status.as_u16(), body)
}

/// A completed run of `slot_flow` on `slot`, with the business id `id`.
async fn completed_on(host: &Host, slot: ShardId, prefix: &str) -> (String, String) {
    let id = id_on(2, "slot_flow", slot, prefix);
    let exec = start(&host.client, "slot_flow", &id, json!(false)).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    (id, exec)
}

/// Walk the pages of `query` with a page size of one, and return the
/// workflow ids in the order of the walk.
async fn walk(host: &Host, query: &str) -> Vec<String> {
    let mut walked = Vec::new();
    let mut path = format!("/workflows?{query}&page_size=1");
    for _ in 0..10 {
        let (status, page) = get(host, &path).await;
        assert_eq!(status, 200, "{page}");
        assert_eq!(page["status"], "complete", "{page}");
        walked.extend(workflow_ids(&page));
        let Some(cursor) = page["next_cursor"].as_str() else {
            return walked;
        };
        path = format!("/workflows?{query}&page_size=1&cursor={cursor}");
    }
    panic!("the walk did not end: {walked:?}");
}

/// The merge keeps the global order of `order=asc` and of the default
/// order, and the cursor walks each run once. `started_after`,
/// `started_before` and `exec_id_prefix` filter each file. Twin of the
/// Postgres `workflow_list_pagination_sharded_global_order`.
#[tokio::test(flavor = "multi_thread")]
async fn the_order_and_the_range_keys_keep_the_global_order() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let mut runs = Vec::new();
    for (n, raw_slot) in [0, 8192, 0, 8192].into_iter().enumerate() {
        let (id, exec) = completed_on(&host, slot(raw_slot), &format!("ord{n}")).await;
        runs.push((slot(raw_slot), id, exec));
    }
    // Run `n` starts at minute `n`, so the order interleaves the files.
    let base: jiff::Timestamp = "2026-03-01T00:00:00Z".parse().unwrap();
    let at = |n: usize| base + jiff::SignedDuration::from_mins(i64::try_from(n).unwrap());
    for (n, (on, _, exec)) in runs.iter().enumerate() {
        raw(&host.slot_file(*on))
            .execute(
                "UPDATE harvest_executions SET started_at = ?2 WHERE exec_id = ?1",
                rusqlite::params![exec, at(n).as_microsecond()],
            )
            .unwrap();
    }
    let ids: Vec<String> = runs.iter().map(|(_, id, _)| id.clone()).collect();
    let reversed: Vec<String> = ids.iter().rev().cloned().collect();

    assert_eq!(walk(&host, "workflow_name=slot_flow&order=asc").await, ids);
    assert_eq!(walk(&host, "workflow_name=slot_flow").await, reversed);
    assert_eq!(
        walk(&host, "workflow_name=slot_flow&order=desc").await,
        reversed
    );

    let after = at(1).to_string();
    let before = at(2).to_string();
    let (status, body) = get(
        &host,
        &format!(
            "/workflows?workflow_name=slot_flow&started_after={after}&started_before={before}"
        ),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), [ids[2].clone(), ids[1].clone()]);

    let prefix = &runs[3].2[..13];
    let (_, body) = get(&host, &format!("/workflows?exec_id_prefix={prefix}")).await;
    assert_eq!(workflow_ids(&body), [ids[3].clone()]);
    host.close_all().await;
}

/// Move each event of `exec` in the file at `path` back by `hours`. The
/// guard of the event log refuses an update, so the fixture turns it off
/// for one transaction.
fn age(path: &Path, exec: &str, hours: i64) {
    let shift = hours * 3_600 * 1_000_000;
    autumn_harvest_sqlite::append_only::with_guard_off(&mut raw(path), |tx| {
        tx.execute(
            "UPDATE harvest_events SET recorded_at = recorded_at - ?2 WHERE exec_id = ?1",
            rusqlite::params![exec, shift],
        )
    })
    .unwrap();
}

/// A run of `slot_flow` on `slot` that waits for its signal.
async fn parked_on(host: &Host, slot: ShardId, prefix: &str) -> (String, String) {
    let id = id_on(2, "slot_flow", slot, prefix);
    let exec = start(&host.client, "slot_flow", &id, json!(true)).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}/diagnose"),
        |body| body["blocked_on"]["type"] == "awaiting_signal",
    )
    .await;
    (id, exec)
}

/// `no_progress_minutes` reads each slot file and merges the stalls, the
/// oldest first. A run that made progress stays out. Twin of the Postgres
/// stalled fan-out of `load_stalled_workflows_from_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn the_stalled_list_reads_each_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let (near_id, near) = parked_on(&host, slot(0), "near").await;
    let (far_id, far) = parked_on(&host, slot(8192), "far").await;
    let (fresh_id, _) = parked_on(&host, slot(0), "fresh").await;
    age(&host.slot_file(slot(0)), &near, 2);
    age(&host.slot_file(slot(8192)), &far, 3);

    let (status, body) = get(&host, "/workflows?no_progress_minutes=30").await;
    assert_eq!(status, 200, "{body}");
    assert!(body.is_array(), "a complete list is a bare array: {body}");
    assert_eq!(workflow_ids(&body), [far_id.clone(), near_id.clone()]);
    for row in body.as_array().unwrap() {
        assert_eq!(row["stall_reason"], "no_pending_work", "{row}");
        assert!(row["last_event_age_seconds"].as_f64().unwrap() > 7000.0);
    }
    assert!(!workflow_ids(&body).contains(&fresh_id));

    // The page size cuts the merged list, so the oldest stall stays.
    let (_, body) = get(&host, "/workflows?no_progress_minutes=30&limit=1").await;
    assert_eq!(workflow_ids(&body), [far_id]);
    host.close_all().await;
}

/// A start through the route records the `api` source on each slot file,
/// so each merged row reads `api`, as each Postgres shard row does.
#[tokio::test(flavor = "multi_thread")]
async fn a_route_start_on_each_slot_file_reads_the_api_source() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let mut ids = Vec::new();
    for (n, raw_slot) in [0, 8192].into_iter().enumerate() {
        let id = id_on(2, "slot_flow", slot(raw_slot), &format!("api{n}"));
        let response = host
            .client
            .post("/harvest/workflows/slot_flow/start")
            .json(&json!({ "workflow_id": id, "input": false }))
            .send()
            .await;
        response.assert_status(201);
        let body: Value = response.json();
        let exec = body["execution_id"].as_str().unwrap().to_owned();
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{exec}"),
            |body| body["execution"]["state"] == "COMPLETED",
        )
        .await;
        ids.push(id);
    }
    let (status, body) = get(&host, "/workflows").await;
    assert_eq!(status, 200, "{body}");
    let rows = body.as_array().expect("a bare array");
    assert_eq!(rows.len(), 2, "{body}");
    for row in rows {
        assert_eq!(row["start_source"], "api", "{row}");
    }
    let (_, body) = get(&host, "/workflows?start_source=api").await;
    let mut listed = workflow_ids(&body);
    listed.sort();
    ids.sort();
    assert_eq!(listed, ids);
    host.close_all().await;
}

/// `failure_cause` and `start_source` filter each slot file, and the merge
/// keeps the newest run first. Each merged row carries its `start_source`.
/// Twin of the Postgres fan-out filter test
/// `workflow_list_filters_apply_across_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn the_cause_and_source_keys_filter_each_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let mut runs = Vec::new();
    for (n, raw_slot) in [0, 8192, 0, 8192].into_iter().enumerate() {
        let id = id_on(2, "slot_flow", slot(raw_slot), &format!("cause{n}"));
        let cause = if n % 2 == 0 {
            "non_determinism"
        } else {
            "timeout"
        };
        let response = host
            .client
            .post("/harvest/workflows/slot_flow/start")
            .json(&json!({
                "workflow_id": id,
                "input": false,
                "search_attrs": { "failure_cause": cause },
            }))
            .send()
            .await;
        response.assert_status(201);
        let body: Value = response.json();
        let exec = body["execution_id"].as_str().unwrap().to_owned();
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{exec}"),
            |body| body["execution"]["state"] == "COMPLETED",
        )
        .await;
        runs.push((slot(raw_slot), id, exec));
    }
    // Runs 0 and 1 come from a schedule. Runs 2 and 3 come from the API.
    for (n, (on, _, exec)) in runs.iter().enumerate() {
        let source = if n < 2 { "schedule" } else { "api" };
        raw(&host.slot_file(*on))
            .execute(
                "UPDATE harvest_executions SET start_source = ?2 WHERE exec_id = ?1",
                rusqlite::params![exec, source],
            )
            .unwrap();
    }
    let id = |n: usize| runs[n].1.clone();

    let (status, body) = get(&host, "/workflows?failure_cause=non_determinism").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), [id(2), id(0)]);
    let (_, body) = get(&host, "/workflows?start_source=schedule").await;
    assert_eq!(workflow_ids(&body), [id(1), id(0)]);
    // Each merged row carries the source of its run, as a Postgres row does.
    let (_, body) = get(&host, "/workflows").await;
    for row in body.as_array().expect("a bare array") {
        let n = runs
            .iter()
            .position(|(_, id, _)| row["workflow_id"] == id.as_str())
            .expect("a run of this test");
        let source = if n < 2 { "schedule" } else { "api" };
        assert_eq!(row["start_source"], source, "{row}");
    }
    let (_, body) = get(
        &host,
        "/workflows?start_source=api&failure_cause=timeout&order=asc",
    )
    .await;
    assert_eq!(workflow_ids(&body), [id(3)]);
    host.close_all().await;
}

/// Records `pads` side effects, then waits for a signal that no test
/// sends.
#[workflow]
async fn slot_padded(ctx: &WorkflowContext, pads: i64) -> Result<i64, String> {
    for pad in 0..pads {
        ctx.side_effect(&format!("pad-{pad}"), || pad)
            .map_err(|e| e.to_string())?;
    }
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(pads)
}

/// The workflows of this module, for the plugin of each host.
pub fn workflows() -> Vec<WorkflowInfo> {
    vec![slot_padded_info()]
}

/// A run of `slot_padded` with the business id `id` that waits for its
/// signal.
async fn padded_on(host: &Host, id: &str, pads: i64) -> String {
    let exec = start(&host.client, "slot_padded", id, json!(pads)).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}/diagnose"),
        |body| body["blocked_on"]["type"] == "awaiting_signal",
    )
    .await;
    exec
}

/// The number of events of `exec` in the file at `path`.
fn events_of(path: &Path, exec: &str) -> i64 {
    raw(path)
        .query_row(
            "SELECT COUNT(*) FROM harvest_events WHERE exec_id = ?1",
            rusqlite::params![exec],
            |row| row.get(0),
        )
        .unwrap()
}

/// `history_bloat_min_events` reads each slot file and merges the rows by
/// size, the largest first. The limit applies after the merge, so the
/// largest history still shows. `min_history_events`
/// filters each file. Twin of the Postgres
/// `history_bloat_min_events_merges_and_sorts_globally_across_shards` and
/// `history_bloat_min_events_limit_survives_per_shard_truncation_across_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn history_bloat_merges_the_slot_files_by_size() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let near_id = id_on(2, "slot_padded", slot(0), "bnear");
    let near = padded_on(&host, &near_id, 1).await;
    let far_id = id_on(2, "slot_padded", slot(8192), "bfar");
    let far = padded_on(&host, &far_id, 6).await;
    let near_count = events_of(&host.slot_file(slot(0)), &near);
    let far_count = events_of(&host.slot_file(slot(8192)), &far);
    assert!(far_count > near_count, "{far_count} {near_count}");

    let (status, body) = get(&host, "/workflows?history_bloat_min_events=1").await;
    assert_eq!(status, 200, "{body}");
    assert!(body.is_array(), "a complete list is a bare array: {body}");
    assert_eq!(workflow_ids(&body), [far_id.clone(), near_id.clone()]);
    assert_eq!(body[0]["history_event_count"], far_count, "{body}");
    assert_eq!(body[1]["history_event_count"], near_count, "{body}");

    let (_, body) = get(&host, "/workflows?history_bloat_min_events=1&limit=1").await;
    assert_eq!(workflow_ids(&body), std::slice::from_ref(&far_id));

    let (_, body) = get(
        &host,
        &format!("/workflows?workflow_name=slot_padded&min_history_events={far_count}"),
    )
    .await;
    assert_eq!(workflow_ids(&body), [far_id]);
    host.close_all().await;
}

/// A run of `slot_padded` on `slot` with the search attributes `attrs`,
/// that waits for its signal.
async fn parked_with(host: &Host, slot: ShardId, prefix: &str, attrs: Value) -> (String, String) {
    let id = id_on(2, "slot_padded", slot, prefix);
    let response = host
        .client
        .post("/harvest/workflows/slot_padded/start")
        .json(&json!({ "workflow_id": id, "input": 0, "search_attrs": attrs }))
        .send()
        .await;
    response.assert_status(201);
    let started: Value = response.json();
    let exec = started["execution_id"].as_str().unwrap().to_owned();
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}/diagnose"),
        |body| body["blocked_on"]["type"] == "awaiting_signal",
    )
    .await;
    (id, exec)
}

/// `search_attr`, `search_attr_filter` and `filter` filter each slot file,
/// on the list, on a page walk, on the stalled list and on the history size
/// list. Twin of the Postgres
/// `workflow_search_attr_predicate_applies_across_shards_with_pagination` and
/// `filter_applies_on_the_stalled_path_and_across_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn the_attribute_keys_filter_each_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let mut ids = Vec::new();
    for (slot_raw, prefix, amount) in [
        (0, "sa", 50_000),
        (0, "sb", 30_000),
        (8192, "sc", 20_000),
        (8192, "slow", 5),
    ] {
        let attrs = json!({ "amount": amount, "phase": "blocked" });
        let (id, exec) = parked_with(&host, slot(slot_raw), prefix, attrs).await;
        age(&host.slot_file(slot(slot_raw)), &exec, 1);
        ids.push(id);
    }
    let mut big = ids[..3].to_vec();
    big.sort();
    let sorted = |mut ids: Vec<String>| {
        ids.sort();
        ids
    };

    let walked = walk(&host, "search_attr_filter=amount:gt:10000&order=desc").await;
    assert_eq!(walked.len(), 3, "{walked:?}");
    assert_eq!(sorted(walked), big);

    let filter = "attrs.amount%20%3E%2010000%20OR%20attrs.phase%20%3D%20%27x%27";
    for path in ["", "no_progress_minutes=5&", "history_bloat_min_events=1&"] {
        let (status, body) = get(&host, &format!("/workflows?{path}filter={filter}")).await;
        assert_eq!(status, 200, "{path}: {body}");
        assert_eq!(sorted(workflow_ids(&body)), big, "{path}");
        let (_, body) = get(
            &host,
            &format!("/workflows?{path}search_attr=phase:blocked"),
        )
        .await;
        assert_eq!(workflow_ids(&body).len(), 4, "{path}: {body}");
    }
    host.close_all().await;
}
