//! The calendar and schedule history routes on the SQLite plugin.
//!
//! Each route keeps its Postgres path, status codes and field names.

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[workflow]
async fn tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

fn base() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![tick])
        .api("/harvest")
}

fn boot(dir: &Path, profile: &str, plugin: HarvestPlugin) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin)
        .build()
}

/// Poll `path` until `done` accepts the status and the body, or fail.
async fn eventually(client: &TestClient, path: &str, done: impl Fn(u16, &Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let response = client.get(path).send().await;
        let status = response.status.as_u16();
        let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        if done(status, &body) {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "timed out on {path}: {status} {body}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A code schedule of `tick` that fires each second.
fn every_second() -> HarvestPlugin {
    base().workflow_schedule(
        WorkflowSchedule::new("tick", Schedule::Interval(Duration::from_secs(1)))
            .with_input(json!(1)),
    )
}

/// The id of the only schedule.
async fn schedule_id(client: &TestClient) -> String {
    let listed = eventually(client, "/harvest/admin/schedules", |status, body| {
        status == 200 && body.as_array().is_some_and(|rows| rows.len() == 1)
    })
    .await;
    listed[0]["id"].as_str().unwrap().to_owned()
}

/// The decision routes list the tick decisions in the Postgres
/// `ScheduleDecision` shape. Each filter of the query narrows them.
#[tokio::test(flavor = "multi_thread")]
async fn the_decision_routes_list_the_tick_decisions() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", every_second());
    let id = schedule_id(&client).await;

    let fleet = eventually(
        &client,
        "/harvest/admin/schedules/decisions?schedule_name=tick",
        |status, body| status == 200 && body.as_array().is_some_and(|rows| rows.len() >= 2),
    )
    .await;
    let first = &fleet[0];
    uuid::Uuid::parse_str(first["id"].as_str().unwrap()).expect("the id is a UUID");
    assert_eq!(first["schedule_id"], id.as_str(), "{first}");
    assert_eq!(first["schedule_name"], "tick");
    assert_eq!(first["target_kind"], "workflow");
    assert_eq!(first["decision"], "fired");
    assert_eq!(first["reason_code"], "fired_ok");
    assert_eq!(first["shard_id"], 0);
    for field in ["detail", "occurred_at", "next_fire_at"] {
        assert!(first.get(field).is_some(), "{field}: {first}");
    }
    let times: Vec<&str> = fleet
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["occurred_at"].as_str().unwrap())
        .collect();
    let mut sorted = times.clone();
    sorted.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(times, sorted, "newest first");

    let limited: Value = client
        .get("/harvest/admin/schedules/decisions?limit=1")
        .send()
        .await
        .json();
    assert_eq!(limited.as_array().unwrap().len(), 1, "{limited}");
    let skipped: Value = client
        .get("/harvest/admin/schedules/decisions?decision=skipped&reason=fired_ok")
        .send()
        .await
        .json();
    assert_eq!(skipped, json!([]));
    let other: Value = client
        .get("/harvest/admin/schedules/decisions?schedule_name=nope")
        .send()
        .await
        .json();
    assert_eq!(other, json!([]));
    client
        .get("/harvest/admin/schedules/decisions?since=yesterday")
        .send()
        .await
        .assert_status(400);

    let one: Value = client
        .get(&format!("/harvest/admin/schedules/{id}/decisions?limit=1"))
        .send()
        .await
        .json();
    assert_eq!(one.as_array().unwrap().len(), 1, "{one}");
    assert_eq!(one[0]["schedule_id"], id.as_str());
    let unknown: Value = client
        .get(&format!(
            "/harvest/admin/schedules/{}/decisions",
            uuid::Uuid::new_v4()
        ))
        .send()
        .await
        .json();
    assert_eq!(unknown, json!([]), "an unknown id has no decisions");
    client
        .get("/harvest/admin/schedules/not-a-uuid/decisions")
        .send()
        .await
        .assert_status(400);
}

/// The calendar routes round-trip, with the Postgres status codes: `201`
/// for a create, `409` for a second create, `204` for a replace and a
/// delete, `400` for a built-in delete and `404` for a missing calendar.
#[tokio::test(flavor = "multi_thread")]
async fn the_calendar_routes_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", base());

    let listed = client.get("/harvest/calendars").send().await;
    listed.assert_ok();
    let listed: Value = listed.json();
    let names: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["nyse", "us-federal-holidays", "weekends-off"]);
    for calendar in listed.as_array().unwrap() {
        assert_eq!(calendar["built_in"], true, "{calendar}");
        for field in ["description", "created_at", "updated_at"] {
            assert!(calendar.get(field).is_some(), "{field}: {calendar}");
        }
    }

    let created = client
        .post("/harvest/calendars")
        .json(&json!({ "name": "ops-freeze", "description": "change freeze" }))
        .send()
        .await;
    created.assert_status(201);
    let created: Value = created.json();
    assert_eq!(created["name"], "ops-freeze");
    assert_eq!(created["description"], "change freeze");
    assert_eq!(created["built_in"], false);
    client
        .post("/harvest/calendars")
        .json(&json!({ "name": "ops-freeze" }))
        .send()
        .await
        .assert_status(409);
    client
        .post("/harvest/calendars")
        .json(&json!({ "name": "" }))
        .send()
        .await
        .assert_status(400);

    let one: Value = client
        .get("/harvest/calendars/ops-freeze")
        .send()
        .await
        .json();
    assert_eq!(one["exclusion_dates"], json!([]), "{one}");
    client
        .put("/harvest/calendars/ops-freeze")
        .json(&json!({ "exclusion_dates": ["2026-03-03", "2026-03-02"] }))
        .send()
        .await
        .assert_status(204);
    let one: Value = client
        .get("/harvest/calendars/ops-freeze")
        .send()
        .await
        .json();
    assert_eq!(one["exclusion_dates"], json!(["2026-03-02", "2026-03-03"]));
    assert_eq!(one["built_in"], false);

    client
        .get("/harvest/calendars/nope")
        .send()
        .await
        .assert_status(404);
    client
        .put("/harvest/calendars/nope")
        .json(&json!({ "exclusion_dates": [] }))
        .send()
        .await
        .assert_status(404);
    let built_in = client.delete("/harvest/calendars/nyse").send().await;
    built_in.assert_status(400);
    built_in.assert_body_contains("cannot be deleted");
    client
        .delete("/harvest/calendars/ops-freeze")
        .send()
        .await
        .assert_status(204);
    client
        .delete("/harvest/calendars/ops-freeze")
        .send()
        .await
        .assert_status(404);
}

/// Outside `dev`, an anonymous calendar write is refused, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_calendar_write_outside_dev_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "test", base());
    client
        .post("/harvest/calendars")
        .json(&json!({ "name": "ops-freeze" }))
        .send()
        .await
        .assert_status(401);
    client
        .put("/harvest/calendars/nyse")
        .json(&json!({ "exclusion_dates": [] }))
        .send()
        .await
        .assert_status(401);
    client
        .delete("/harvest/calendars/nyse")
        .send()
        .await
        .assert_status(401);
}
