//! The Vantage schedule and DAG pages over the slot files.
//!
//! A Postgres schedule page reads every shard. Slot mode keeps that rule
//! over its files: the page reads each slot file and the control file, as
//! each shard. The dead-letter page is in `dlq_parity`, and the workers
//! page in `workers_parity`.

use super::*;

/// Twin of `ui_schedules_multi_shard`. A DAG schedule lives on its home
/// slot, and an API schedule on its own file. The page lists both, and a
/// pause from the page reaches the home slot.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_multi_shard() {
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
    let created = host
        .client
        .post("/harvest/admin/schedules/workflow")
        .json(&json!({
            "workflow_name": "napper",
            "schedule_expr": "interval:3600",
            "input": 3600,
        }))
        .send()
        .await;
    created.assert_status(201);

    let page = host.client.get("/harvest/ui/schedules").send().await;
    page.assert_ok();
    let html = String::from_utf8(page.body.clone()).unwrap();
    assert!(html.contains("slot_dag"), "the home slot row: {html}");
    assert!(html.contains("napper"), "the API row: {html}");
    assert!(
        html.contains("name=\"shard_id\""),
        "the shard filter: {html}"
    );

    let list = host.client.get("/harvest/admin/schedules").send().await;
    list.assert_ok();
    let list: Value = list.json();
    let id = list
        .as_array()
        .expect("a complete list is a bare array")
        .iter()
        .find(|row| row["name"] == "slot_dag")
        .and_then(|row| row["id"].as_str())
        .expect("the DAG schedule id")
        .to_owned();
    assert!(html.contains(&id), "the page names the slot id: {html}");
    let paused = host
        .client
        .post(&format!("/harvest/ui/schedules/{id}/pause"))
        .form("")
        .send()
        .await;
    assert_eq!(paused.status.as_u16(), 303);
    let stored = schedules_in(&host.slot_file(home));
    assert!(
        stored
            .iter()
            .any(|row| row.workflow_name == "slot_dag" && row.paused),
        "the pause reaches the home slot"
    );
    host.close_all().await;
}

/// A Vantage page that lists runs reads each slot file, as the Postgres page
/// reads each shard. A page that reads only one file answers `200` too, so
/// the status guard of `sqlite_plugin::ui_parity` cannot see it. This guard
/// puts one run on each slot and looks for each run on each list page. The
/// detail page of each run answers too.
#[tokio::test(flavor = "multi_thread")]
async fn each_run_list_page_reads_every_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let host = boot_plugin(dir.path(), "a", plugin(N, &control));
    let slots = fleet_slot_shards(N).expect("a slot count");
    let mut runs = Vec::new();
    for (n, slot) in slots.iter().enumerate() {
        let id = id_on(N, "slot_flow", *slot, &format!("page-{n}"));
        runs.push(start(&host.client, "slot_flow", &id, json!(true)).await);
    }

    for page in [
        "/harvest/ui/workflows",
        "/harvest/ui/workflows?workflow_name=slot_flow",
    ] {
        let response = host.client.get(page).send().await;
        response.assert_ok();
        let html = String::from_utf8(response.body.clone()).unwrap();
        for (slot, exec) in slots.iter().zip(&runs) {
            assert!(
                html.contains(exec.as_str()),
                "{page} leaves out the run {exec} of slot {slot:?}"
            );
        }
    }
    for exec in &runs {
        let response = host
            .client
            .get(&format!("/harvest/ui/workflows/{exec}"))
            .send()
            .await;
        response.assert_ok();
        let html = String::from_utf8(response.body.clone()).unwrap();
        assert!(html.contains(exec.as_str()), "the detail page of {exec}");
    }
}

/// The `Yes` cells of a Vantage page.
fn yes_cells(html: &str) -> usize {
    html.matches("<td>Yes</td>").count()
}

/// The DAG list reads the schedule of each DAG from its home slot, and the
/// detail page lists a run of the home slot. A pause of the schedule in the
/// home slot shows on the list. No file reads as unavailable. Twin of the
/// Postgres DAG pages, which read each shard.
#[tokio::test(flavor = "multi_thread")]
async fn ui_dags_read_the_home_slot_of_each_dag() {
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

    let page = host.client.get("/harvest/ui/dags").send().await;
    page.assert_ok();
    let before = String::from_utf8(page.body.clone()).unwrap();
    assert!(before.contains("slot_dag"), "the DAG row: {before}");
    assert!(
        !before.contains("class=\"shard-error\""),
        "each file reads: {before}"
    );

    let list = host.client.get("/harvest/admin/schedules").send().await;
    list.assert_ok();
    let list: Value = list.json();
    let id = list
        .as_array()
        .expect("a complete list is a bare array")
        .iter()
        .find(|row| row["name"] == "slot_dag")
        .and_then(|row| row["id"].as_str())
        .expect("the DAG schedule id")
        .to_owned();
    host.client
        .post(&format!("/harvest/admin/schedules/{id}/pause"))
        .json(&json!({}))
        .send()
        .await
        .assert_ok();
    let page = host.client.get("/harvest/ui/dags").send().await;
    page.assert_ok();
    let after = String::from_utf8(page.body.clone()).unwrap();
    assert_eq!(
        yes_cells(&after),
        yes_cells(&before) + 1,
        "the pause in the home slot shows: {after}"
    );
    assert!(
        !after.contains("class=\"shard-error\""),
        "each file reads: {after}"
    );

    // A paused DAG schedule refuses a trigger, so the run waits for the
    // resume.
    host.client
        .post(&format!("/harvest/admin/schedules/{id}/resume"))
        .json(&json!({}))
        .send()
        .await
        .assert_ok();
    let triggered = host
        .client
        .post("/harvest/dags/slot_dag/trigger")
        .json(&json!({}))
        .send()
        .await;
    triggered.assert_status(201);
    let triggered: Value = triggered.json();
    let exec = triggered["execution_id"]
        .as_str()
        .expect("a run")
        .to_owned();
    let parsed: ExecutionId = exec.parse().unwrap();
    assert_eq!(parsed.shard(), home, "the run lives on the home slot");
    let page = host.client.get("/harvest/ui/dags/slot_dag").send().await;
    page.assert_ok();
    let detail = String::from_utf8(page.body.clone()).unwrap();
    assert!(detail.contains(&exec), "the detail lists the run: {detail}");
    host.close_all().await;
}
