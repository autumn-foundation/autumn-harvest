//! The fleet reads of a two-host slot fleet reach a slot of another host
//! through its owner.
//!
//! A Postgres fleet read reads every shard. Host `a` owns the slots below
//! 8192, and host `b` owns the rest. A read on host `a` reaches the slot of
//! host `b` through the inbox, so it answers as on one host. Each test
//! names its Postgres twin in `fanout_degradation_integration.rs`.

use super::*;

/// Boot the two hosts of the fleet.
fn two_hosts(dir: &Path) -> (Host, Host) {
    let a = boot(dir, "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir, "b", 2, Some(("host-b", "8192-16383")));
    (a, b)
}

/// Send `body` to `path` on `client` as an operator, and check the status.
async fn post_as_operator(client: &TestClient, path: &str, body: &Value, status: u16) -> Value {
    let response = client
        .post(&format!("/harvest{path}"))
        .header("x-harvest-actor", "ops@example.com")
        .json(body)
        .send()
        .await;
    assert_eq!(response.status.as_u16(), status, "{path}");
    response.json()
}

/// Read `path` on `client`, and check that it answers `200`.
async fn get_ok(client: &TestClient, path: &str) -> Value {
    let response = client.get(&format!("/harvest{path}")).send().await;
    assert_eq!(response.status.as_u16(), 200, "{path}");
    response.json()
}

/// The routing read, the compat read and the retire check of host `a`
/// read the slot of host `b` through its owner. No file is a shard error.
/// Twin of the Postgres `build_routing_reads_each_shard`.
#[tokio::test(flavor = "multi_thread")]
async fn the_build_routing_reads_reach_a_slot_of_another_host() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    post_as_operator(
        &a.client,
        "/admin/build-routing/policies",
        &json!({ "queue_name": "default", "build_id": "base-v1" }),
        200,
    )
    .await;
    post_as_operator(
        &a.client,
        "/admin/build-routing/compat",
        &json!({ "build_id": "canary-v2", "compatible_with": "base-v1" }),
        201,
    )
    .await;

    let routing = get_ok(&a.client, "/admin/build-routing").await;
    assert_eq!(routing["shard_errors"], json!([]), "{routing}");
    assert_eq!(routing["diverged_queues"], json!([]), "{routing}");
    assert_eq!(routing["policies"][0]["build_id"], "base-v1", "{routing}");

    let compat = get_ok(&a.client, "/admin/build-routing/compat").await;
    assert_eq!(compat["shard_errors"], json!([]), "{compat}");
    assert_eq!(compat["diverged_pairs"], json!([]), "{compat}");

    let retire = post_as_operator(
        &a.client,
        "/admin/build-routing/retire",
        &json!({ "build_id": "base-v1" }),
        200,
    )
    .await;
    assert_eq!(retire["safe_to_retire"], true, "{retire}");
    a.close_all().await;
    b.close_all().await;
}

/// The summary list of host `a` reads the slot of host `b` through its
/// owner, so it answers. Twin of the Postgres
/// `summaries_read_each_shard`.
#[tokio::test(flavor = "multi_thread")]
async fn the_summary_list_reads_a_slot_of_another_host() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let page = get_ok(&a.client, "/workflows/summaries").await;
    assert_eq!(page["summaries"], json!([]), "{page}");
    a.close_all().await;
    b.close_all().await;
}

/// The scaling signal of host `a` counts the tasks of the slot of host
/// `b`, which its owner reads. Twin of the Postgres
/// `scaling_signal_reads_each_shard`.
#[tokio::test(flavor = "multi_thread")]
async fn the_scaling_signal_reads_a_slot_of_another_host() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let signals = get_ok(&a.client, "/admin/queues/scaling").await;
    assert!(signals.is_array(), "{signals}");
    a.close_all().await;
    b.close_all().await;
}

/// The admission reads of host `a` read the slot of host `b` through its
/// owner. A held debounce of that slot shows with its shard. Twin of the
/// Postgres `admission_reads_read_each_shard`.
#[tokio::test(flavor = "multi_thread")]
async fn the_admission_reads_reach_a_slot_of_another_host() {
    const N: u32 = 2;
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let key = (0..10_000)
        .map(|n| format!("far-key-{n}"))
        .find(|key| router(N).pick_for_new_workflow("slot_debounced_long", key) == slot(8192))
        .expect("a key on the slot of host b");
    let response = b
        .client
        .post("/harvest/workflows/slot_debounced_long/start")
        .json(&json!({ "input": { "k": key } }))
        .send()
        .await;
    assert!(response.status.is_success(), "{}", response.status);

    let held = get_ok(&a.client, "/admin/debounce").await;
    let rows = held.as_array().expect("a list");
    assert_eq!(rows.len(), 1, "{held}");
    assert_eq!(rows[0]["debounce_key"], key.as_str(), "{held}");
    assert_eq!(rows[0]["shard_id"], 8192, "{held}");
    for path in [
        "/admin/concurrency",
        "/admin/start-throttle",
        "/batches/pending",
    ] {
        get_ok(&a.client, path).await;
    }
    let quotas = get_ok(&a.client, "/admin/quotas").await;
    assert_eq!(quotas["status"], "complete", "{quotas}");
    assert_eq!(quotas["unavailable_shards"], json!([]), "{quotas}");
    a.close_all().await;
    b.close_all().await;
}

/// The run history of a schedule on a slot file names the shard of that
/// file, not shard `0`. Twin of the Postgres
/// `schedule_runs_name_the_shard_of_the_schedule`.
#[tokio::test(flavor = "multi_thread")]
async fn the_run_history_of_a_slot_schedule_names_its_shard() {
    // A slot count whose DAG home is not shard 0, so the shard tells.
    let n = [2, 4, 8, 16, 32, 64, 128, 256]
        .into_iter()
        .find(|n| router(*n).pick_for_dag("slot_dag").as_i32() != 0)
        .expect("a slot count with a home off shard 0");
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let host = boot_with(
        dir.path(),
        "a",
        plugin(n, &control).workflow_schedule(dag_schedule(Duration::from_secs(3600))),
        None,
        |_config| {},
    );
    let home = router(n).pick_for_dag("slot_dag");
    let deadline = Instant::now() + Duration::from_secs(15);
    while schedule_names(&host.slot_file(home)).is_empty() {
        assert!(Instant::now() < deadline, "the home slot holds no schedule");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let off_default = (home != router(n).default_shard()).then_some(home);
    let id = autumn_harvest_sqlite::schedule_id_on("slot_dag", off_default);

    let runs = get_ok(&host.client, &format!("/admin/schedules/{id}/runs")).await;
    let shards: Vec<i64> = runs["shards"]
        .as_array()
        .expect("shards")
        .iter()
        .map(|shard| shard["shard_id"].as_i64().expect("a shard id"))
        .collect();
    assert_eq!(shards, [i64::from(home.as_i32())], "{runs}");
    host.close_all().await;
}
