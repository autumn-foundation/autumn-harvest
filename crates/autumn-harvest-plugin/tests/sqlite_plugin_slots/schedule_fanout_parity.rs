//! The schedule herd, the schedule decisions and the Vantage run list over
//! the slot files.
//!
//! A Postgres read of these routes reads every shard. Slot mode keeps that
//! rule over its files. A code schedule lives on a slot file, so a read of
//! the control file only misses it.

use std::collections::BTreeSet;

use super::*;

/// The home slot of `slot_dag` once its schedule row is on that slot file.
async fn home_of_dag(host: &Host, shard_count: u32) -> ShardId {
    let home = router(shard_count).pick_for_dag("slot_dag");
    let deadline = Instant::now() + Duration::from_secs(15);
    while schedule_names(&host.slot_file(home)).is_empty() {
        assert!(Instant::now() < deadline, "the home slot holds no schedule");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    home
}

/// The schedule id of `slot_dag` on its home slot `home`.
fn dag_schedule_id(shard_count: u32, home: ShardId) -> String {
    let off_default = (home != router(shard_count).default_shard()).then_some(home);
    autumn_harvest_sqlite::schedule_id_on("slot_dag", off_default).to_string()
}

/// The ids of the schedule refs in `refs`.
fn ref_ids(refs: &Value) -> Vec<String> {
    refs.as_array()
        .expect("a list of schedule refs")
        .iter()
        .filter_map(|row| row["id"].as_str().map(ToOwned::to_owned))
        .collect()
}

/// The herd report reads the slot file that holds a code schedule, and the
/// report is complete. Twin of the Postgres
/// `get_schedule_herd_reads_each_shard`.
#[tokio::test(flavor = "multi_thread")]
async fn the_herd_report_reads_the_schedule_of_a_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let host = boot_plugin(
        dir.path(),
        "a",
        plugin(N, &control).workflow_schedule(dag_schedule(Duration::from_secs(3600))),
    );
    let home = home_of_dag(&host, N).await;
    let id = dag_schedule_id(N, home);

    let response = host
        .client
        .get("/harvest/admin/schedules/herd?hours=2")
        .send()
        .await;
    response.assert_ok();
    let report: Value = response.json();
    assert_eq!(report["status"], "complete", "{report}");
    assert_eq!(report["unavailable_shards"], json!([]), "{report}");
    assert_eq!(
        ref_ids(&report["unanchored"]),
        vec![id],
        "the interval schedule of the home slot: {report}"
    );
    host.close_all().await;
}

/// The decision list reads the slot file of each schedule. Each row names
/// the shard of its file and the schedule id of that file. Twin of the
/// Postgres `fleet_decisions_name_the_shard_of_each_row`.
#[tokio::test(flavor = "multi_thread")]
async fn the_decision_list_reads_each_slot_file_and_names_its_shard() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let host = boot_plugin(
        dir.path(),
        "a",
        plugin(N, &control).workflow_schedule(dag_schedule(Duration::from_secs(1))),
    );
    let home = home_of_dag(&host, N).await;
    let id = dag_schedule_id(N, home);

    let fleet = wait_for(
        &host.client,
        "/harvest/admin/schedules/decisions?schedule_name=slot_dag",
        |body| body.as_array().is_some_and(|rows| !rows.is_empty()),
    )
    .await;
    for row in fleet.as_array().unwrap() {
        assert_eq!(row["shard_id"], i64::from(home.as_i32()), "{fleet}");
        assert_eq!(row["schedule_id"], id.as_str(), "{fleet}");
    }
    let one = wait_for(
        &host.client,
        &format!("/harvest/admin/schedules/{id}/decisions"),
        |body| body.as_array().is_some_and(|rows| !rows.is_empty()),
    )
    .await;
    assert_eq!(one[0]["shard_id"], i64::from(home.as_i32()), "{one}");
    host.close_all().await;
}

/// A slot of another host makes the herd report `partial` and names the
/// slot. The decision list reads that slot through its owner, so it
/// answers. The run page shows the banner of a partial list. Twins of the
/// Postgres `get_schedule_herd_partial_names_down_shard`,
/// `fleet_decisions_name_the_shard_of_each_row` and
/// `ui_workflows_partial_shard_banner`.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_of_another_host_makes_the_schedule_reads_partial() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    start(
        &b.client,
        "slot_flow",
        &id_on(2, "slot_flow", slot(8192), "far"),
        json!(false),
    )
    .await;

    let response = a.client.get("/harvest/admin/schedules/herd").send().await;
    response.assert_ok();
    let report: Value = response.json();
    assert_eq!(report["status"], "partial", "{report}");
    assert_eq!(
        report["unavailable_shards"][0]["shard_id"], 8192,
        "{report}"
    );

    let response = a
        .client
        .get("/harvest/admin/schedules/decisions")
        .send()
        .await;
    // The owner of the slot answers the read, so the list is whole.
    response.assert_ok();
    let rows: Value = response.json();
    assert_eq!(rows, json!([]), "no schedule decided yet");

    let page = a.client.get("/harvest/ui/workflows").send().await;
    page.assert_ok();
    let html = String::from_utf8(page.body.clone()).unwrap();
    assert!(html.contains("Partial results"), "{html}");
    assert!(html.contains("Unavailable shard(s): 8192"), "{html}");
    a.close_all().await;
    b.close_all().await;
}

/// Boot a host of a two-host slot fleet whose plugin runs the `slot_dag`
/// schedule each second.
fn boot_scheduled(dir: &Path, name: &str, owner: &str, slots: &str) -> Host {
    let control = dir.join(format!("{name}.harvest.db"));
    boot_with(
        dir,
        name,
        plugin(2, &control).workflow_schedule(dag_schedule(Duration::from_secs(1))),
        Some((owner, slots)),
        |_config| {},
    )
}

/// The fleet decision list of a host reads a slot of another host through
/// its owner. Each row names the shard of its file. Twin of the Postgres
/// `fleet_decisions_name_the_shard_of_each_row`.
#[tokio::test(flavor = "multi_thread")]
async fn the_decision_list_reads_a_slot_of_another_host_through_its_owner() {
    const N: u32 = 2;
    let dir = tempfile::tempdir().unwrap();
    let a = boot_scheduled(dir.path(), "a", "host-a", "0-8191");
    let b = boot_scheduled(dir.path(), "b", "host-b", "8192-16383");
    let home = router(N).pick_for_dag("slot_dag");
    // The host that does not own the home slot reads the decisions.
    let (owner, reader) = if home.as_i32() < 8192 {
        (&a, &b)
    } else {
        (&b, &a)
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while schedule_names(&owner.slot_file(home)).is_empty() {
        assert!(Instant::now() < deadline, "the home slot holds no schedule");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let id = dag_schedule_id(N, home);

    let fleet = wait_for(
        &reader.client,
        "/harvest/admin/schedules/decisions?schedule_name=slot_dag",
        |body| body.as_array().is_some_and(|rows| !rows.is_empty()),
    )
    .await;
    for row in fleet.as_array().unwrap() {
        assert_eq!(row["shard_id"], i64::from(home.as_i32()), "{fleet}");
        assert_eq!(row["schedule_id"], id.as_str(), "{fleet}");
    }
    a.close_all().await;
    b.close_all().await;
}

/// A slot file that cannot open fails the fleet decision list with `503`.
/// The list has no partial envelope. Twin of the Postgres
/// `fleet_decisions_fail_when_a_shard_is_down`.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_file_that_cannot_open_fails_the_decision_list() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let id = id_on(2, "slot_flow", slot(8192), "broken");
    start(&host.client, "slot_flow", &id, json!(false)).await;
    host.close_open().await;
    let broken = host.slot_file(slot(8192));
    for suffix in ["-wal", "-shm"] {
        let mut side = broken.clone().into_os_string();
        side.push(suffix);
        let _ = std::fs::remove_file(side);
    }
    std::fs::write(
        &broken,
        b"this is not a SQLite database, it is damaged on purpose",
    )
    .expect("damage the slot file");

    let response = host
        .client
        .get("/harvest/admin/schedules/decisions")
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 503, "a shard it cannot read");
    host.close_all().await;
}

/// The hrefs of the run links of a Vantage run list page.
fn run_links(html: &str) -> Vec<String> {
    html.split("href=\"workflows/")
        .skip(1)
        .filter_map(|rest| rest.split('"').next())
        .map(ToOwned::to_owned)
        .collect()
}

/// The query of the next page link of a Vantage run list page.
fn next_query(html: &str) -> Option<String> {
    let (_, rest) = html.split_once("href=\"workflows?")?;
    rest.split('"')
        .next()
        .map(|query| query.replace("&amp;", "&"))
}

/// The Vantage run list reads every slot file and the control file. A walk
/// over its pages shows each run once. Twin of the Postgres
/// `ui_lists_workflows_across_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn the_run_page_lists_the_runs_of_every_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let mut every = BTreeSet::new();
    for n in 0..26 {
        for target in [slot(0), slot(8192)] {
            let id = id_on(
                N,
                "slot_flow",
                target,
                &format!("ui-{}-{n}", target.as_i32()),
            );
            every.insert(start(&host.client, "slot_flow", &id, json!(false)).await);
        }
    }
    let legacy = host
        .control_harvest()
        .start(
            "slot_flow",
            json!(false),
            StartOptions::new().workflow_id("ui-legacy"),
        )
        .await
        .expect("a control start");
    every.insert(legacy.exec_id.to_string());

    let mut walked = Vec::new();
    let mut path = "/harvest/ui/workflows?workflow_name=slot_flow".to_owned();
    for _ in 0..5 {
        let page = host.client.get(&path).send().await;
        page.assert_ok();
        let html = String::from_utf8(page.body.clone()).unwrap();
        assert!(!html.contains("Not applied"), "{html}");
        walked.extend(run_links(&html));
        let Some(query) = next_query(&html) else {
            break;
        };
        path = format!("/harvest/ui/workflows?{query}");
    }
    assert_eq!(walked.len(), every.len(), "each run once: {walked:?}");
    assert_eq!(walked.into_iter().collect::<BTreeSet<_>>(), every);
    host.close_all().await;
}
