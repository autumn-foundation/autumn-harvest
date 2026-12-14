//! The calendar and schedule history routes on the SQLite plugin.
//!
//! Each route keeps its Postgres path, status codes and field names.

use std::path::Path;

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
