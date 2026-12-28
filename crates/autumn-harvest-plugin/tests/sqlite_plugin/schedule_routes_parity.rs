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

#[workflow]
async fn tock(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

fn base() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![tick, tock])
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

/// The calendar routes round-trip, with the Postgres status codes. A create
/// is `201`, and a second create is `409`. A replace and a delete are `204`.
/// A built-in delete is `400`, and a missing calendar is `404`.
#[tokio::test(flavor = "multi_thread")]
async fn the_calendar_routes_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", base());

    let listed = client.get("/harvest/calendars").send().await;
    listed.assert_ok();
    let listed: Value = listed.json();
    for calendar in listed.as_array().unwrap() {
        super::wire_contract::calendar_shape(calendar);
    }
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
    super::wire_contract::calendar_shape(&created);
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
    super::wire_contract::calendar_detail_shape(&one);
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

/// A retry policy body, in the Postgres wire shape.
fn retry_body() -> Value {
    json!({
        "max_attempts": 3,
        "initial_interval": { "secs": 1, "nanos": 0 },
        "backoff_coefficient": 2.0,
        "max_interval": { "secs": 60, "nanos": 0 },
        "non_retryable_errors": [],
    })
}

/// A create takes each Postgres field, and `GET` shows each stored value.
/// The validation errors match Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_create_takes_each_postgres_field() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", base());

    let created = client
        .post("/harvest/admin/schedules/workflow")
        .json(&json!({
            "workflow_name": "tick",
            "schedule_expr": "cron:0 9 * * *",
            "input": 4,
            "jitter_secs": 0,
            "buffer_all_max": 7,
            "calendar": "nyse",
            "skip_policy": "run_next_business_day",
            "consecutive_failure_limit": 3,
            "end_at": "2099-01-01T00:00:00Z",
            "max_runs": 5,
            "catchup_policy": "window",
            "catchup_window_secs": 600,
            "retry_policy": retry_body(),
        }))
        .send()
        .await;
    created.assert_status(201);
    let created: Value = created.json();
    let id = created["id"].as_str().unwrap().to_owned();
    let got: Value = client
        .get(&format!("/harvest/admin/schedules/{id}"))
        .send()
        .await
        .json();
    for entry in [&created, &got] {
        assert_eq!(entry["jitter_secs"], 0, "{entry}");
        assert_eq!(entry["buffer_all_max"], 7);
        assert_eq!(entry["calendar_name"], "nyse");
        assert_eq!(entry["skip_policy"], "run_next_business_day");
        assert_eq!(entry["consecutive_failure_limit"], 3);
        assert_eq!(entry["consecutive_failure_count"], 0);
        assert_eq!(entry["end_at"], "2099-01-01T00:00:00Z");
        assert_eq!(entry["max_runs"], 5);
        assert_eq!(entry["runs_started"], 0);
        assert_eq!(entry["remaining_runs"], 5);
        assert_eq!(entry["catchup"], true);
        assert_eq!(entry["catchup_policy_effective"], "window");
        assert_eq!(entry["catchup_window_secs"], 600);
        assert_eq!(entry["retry_policy"]["max_attempts"], 3);
        assert_eq!(entry["buffered_count"], 0);
        assert_eq!(entry["catchup_dropped_last_recovery"], 0);
    }

    let unbounded: Value = client
        .post("/harvest/admin/schedules/workflow")
        .json(&json!({
            "workflow_name": "tick",
            "schedule_expr": "interval:60",
            "max_runs": 0,
            "catchup": true,
        }))
        .send()
        .await
        .json();
    assert_eq!(unbounded["max_runs"], Value::Null, "0 means no budget");
    assert_eq!(unbounded["remaining_runs"], Value::Null);
    assert_eq!(unbounded["calendar_name"], Value::Null);
    assert_eq!(unbounded["catchup_policy_effective"], "unbounded");
    assert!(unbounded.get("retry_policy").is_none(), "{unbounded}");

    for (field, value, needle) in [
        (
            "calendar",
            json!("nope"),
            "calendar 'nope' not found; create it first with POST /calendars",
        ),
        (
            "catchup_policy",
            json!("sometimes"),
            "invalid catchup_policy",
        ),
        ("skip_policy", json!("never"), "invalid skip_policy"),
        ("overlap_policy", json!("maybe"), "invalid overlap_policy"),
    ] {
        let refused = client
            .post("/harvest/admin/schedules/workflow")
            .json(&json!({
                "workflow_name": "tick",
                "schedule_expr": "interval:60",
                field: value,
            }))
            .send()
            .await;
        refused.assert_status(400);
        refused.assert_body_contains(needle);
    }
    // A queue is a Postgres field, and its runs store it.
    client
        .post("/harvest/admin/schedules/workflow")
        .json(&json!({
            "workflow_name": "tick",
            "schedule_expr": "interval:60",
            "queue_name": "other",
        }))
        .send()
        .await
        .assert_status(201);
}

/// A patch of an API schedule takes each Postgres field. An explicit `null`
/// clears a nullable field. An absent field keeps its value.
#[tokio::test(flavor = "multi_thread")]
async fn a_patch_takes_each_postgres_field() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", base());
    let created: Value = client
        .post("/harvest/admin/schedules/workflow")
        .json(&json!({ "workflow_name": "tick", "schedule_expr": "cron:0 9 * * *" }))
        .send()
        .await
        .json();
    let at = format!(
        "/harvest/admin/schedules/{}",
        created["id"].as_str().unwrap()
    );

    let patched = client
        .patch(&at)
        .json(&json!({
            "catchup": true,
            "jitter_secs": 5,
            "buffer_all_max": 9,
            "calendar": "nyse",
            "skip_policy": "run_prev_business_day",
            "consecutive_failure_limit": 2,
            "end_at": "2099-01-01T00:00:00Z",
            "max_runs": 4,
            "catchup_policy": "window",
            "catchup_window_secs": 120,
            "retry_policy": retry_body(),
        }))
        .send()
        .await;
    patched.assert_ok();
    let patched: Value = patched.json();
    assert_eq!(patched["jitter_secs"], 5, "{patched}");
    assert_eq!(patched["buffer_all_max"], 9);
    assert_eq!(patched["calendar_name"], "nyse");
    assert_eq!(patched["skip_policy"], "run_prev_business_day");
    assert_eq!(patched["consecutive_failure_limit"], 2);
    assert_eq!(patched["end_at"], "2099-01-01T00:00:00Z");
    assert_eq!(patched["max_runs"], 4);
    assert_eq!(patched["catchup_policy_effective"], "window");
    assert_eq!(patched["catchup_window_secs"], 120);
    assert_eq!(patched["retry_policy"]["max_attempts"], 3);

    let rewindowed: Value = client
        .patch(&at)
        .json(&json!({ "catchup_window_secs": 300, "input": 8 }))
        .send()
        .await
        .json();
    assert_eq!(rewindowed["catchup_window_secs"], 300, "{rewindowed}");
    assert_eq!(rewindowed["workflow_input"], 8);
    assert_eq!(rewindowed["calendar_name"], "nyse", "an absent field keeps");
    assert_eq!(rewindowed["jitter_secs"], 5);

    let cleared: Value = client
        .patch(&at)
        .json(&json!({
            "calendar": null,
            "consecutive_failure_limit": null,
            "end_at": null,
            "max_runs": null,
            "catchup_policy": null,
            "retry_policy": null,
        }))
        .send()
        .await
        .json();
    assert_eq!(cleared["calendar_name"], Value::Null, "{cleared}");
    assert_eq!(cleared["consecutive_failure_limit"], Value::Null);
    assert_eq!(cleared["end_at"], Value::Null);
    assert_eq!(cleared["max_runs"], Value::Null);
    assert_eq!(cleared["catchup_policy_effective"], "unbounded");
    assert_eq!(cleared["catchup_window_secs"], Value::Null);
    assert!(cleared.get("retry_policy").is_none(), "{cleared}");
    assert_eq!(cleared["buffer_all_max"], 9);

    let refused = client
        .patch(&at)
        .json(&json!({ "calendar": "nope" }))
        .send()
        .await;
    refused.assert_status(400);
    refused.assert_body_contains("calendar 'nope' not found");
    client
        .patch(&at)
        .json(&json!({ "queue_name": "other" }))
        .send()
        .await
        .assert_status(200);
}

/// A patch of a code schedule sets an override of any Postgres field, the
/// input included.
#[tokio::test(flavor = "multi_thread")]
async fn a_code_schedule_patch_overrides_the_input() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", every_second());
    let id = schedule_id(&client).await;
    let patched = client
        .patch(&format!("/harvest/admin/schedules/{id}"))
        .json(&json!({ "input": 6, "max_runs": 100, "reason": "ops" }))
        .send()
        .await;
    patched.assert_ok();
    let patched: Value = patched.json();
    assert_eq!(patched["workflow_input"], 6, "{patched}");
    assert_eq!(patched["max_runs"], 100);
}

/// Create an API schedule of `workflow` at 09:00 each day, with no jitter.
async fn daily(client: &TestClient, workflow: &str, extra: &Value) -> String {
    let mut body = json!({
        "workflow_name": workflow,
        "schedule_expr": "cron:0 9 * * *",
        "jitter_secs": 0,
    });
    for (key, value) in extra.as_object().unwrap() {
        body[key] = value.clone();
    }
    let created = client
        .post("/harvest/admin/schedules/workflow")
        .json(&body)
        .send()
        .await;
    created.assert_status(201);
    created.json::<Value>()["id"].as_str().unwrap().to_owned()
}

/// The preview of a stored schedule lists its next fires in the Postgres
/// shape. A calendar exclusion suppresses a fire, and a paused schedule
/// previews nothing.
#[tokio::test(flavor = "multi_thread")]
async fn the_preview_of_a_stored_schedule_lists_its_next_fires() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", base());
    let id = daily(&client, "tick", &json!({ "calendar": "weekends-off" })).await;

    // 2026-03-06 is a Friday, so the second fire falls on a Saturday.
    let preview = client
        .get(&format!(
            "/harvest/admin/schedules/{id}/preview?count=3&from=2026-03-06T00:00:00Z"
        ))
        .send()
        .await;
    preview.assert_ok();
    let preview: Value = preview.json();
    assert_eq!(preview["count_requested"], 3, "{preview}");
    assert_eq!(preview["is_paused"], false);
    let entries = preview["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 3, "{preview}");
    assert_eq!(entries[0]["scheduled_at"], "2026-03-06T09:00:00Z");
    assert_eq!(entries[0]["reason"], "cron");
    assert_eq!(entries[0]["effective_at"], "2026-03-06T09:00:00Z");
    assert_eq!(entries[0]["would_skip_if_active"], true);
    assert_eq!(entries[1]["scheduled_at"], "2026-03-07T09:00:00Z");
    assert_eq!(entries[1]["reason"], "skipped:calendar-excluded");
    assert!(entries[1].get("effective_at").is_none(), "{preview}");

    client
        .post(&format!("/harvest/admin/schedules/{id}/pause"))
        .json(&json!({ "reason": "freeze" }))
        .send()
        .await
        .assert_ok();
    let paused: Value = client
        .get(&format!("/harvest/admin/schedules/{id}/preview"))
        .send()
        .await
        .json();
    assert_eq!(paused["entries"], json!([]), "{paused}");
    assert_eq!(paused["is_paused"], true);
    assert_eq!(paused["pause_reason"], "freeze");
    assert_eq!(paused["count_requested"], 10);

    client
        .get(&format!(
            "/harvest/admin/schedules/{}/preview",
            uuid::Uuid::new_v4()
        ))
        .send()
        .await
        .assert_status(404);
    client
        .get(&format!("/harvest/admin/schedules/{id}/preview?from=soon"))
        .send()
        .await
        .assert_status(400);
}

/// The candidate preview validates a body and lists its fires. It writes
/// nothing. Each refusal names its field, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_candidate_preview_validates_and_lists_the_fires() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", base());
    let preview = client
        .post("/harvest/admin/schedules/preview")
        .json(&json!({
            "schedule_expr": "interval:60",
            "jitter_secs": 0,
            "count": 3,
            "from": "2026-03-06T00:00:00Z",
        }))
        .send()
        .await;
    preview.assert_ok();
    let preview: Value = preview.json();
    let at: Vec<&str> = preview["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["scheduled_at"].as_str().unwrap())
        .collect();
    assert_eq!(
        at,
        [
            "2026-03-06T00:01:00Z",
            "2026-03-06T00:02:00Z",
            "2026-03-06T00:03:00Z"
        ],
        "{preview}"
    );
    assert_eq!(preview["is_paused"], false);
    assert_eq!(preview["count_requested"], 3);

    let paused: Value = client
        .post("/harvest/admin/schedules/preview")
        .json(&json!({ "schedule_expr": "interval:60", "paused": true }))
        .send()
        .await
        .json();
    assert_eq!(paused["entries"], json!([]), "{paused}");
    assert_eq!(paused["is_paused"], true);

    for (body, field) in [
        (json!({ "schedule_expr": "every day" }), "schedule_expr"),
        (
            json!({ "schedule_expr": "interval:60", "skip_policy": "never" }),
            "skip_policy",
        ),
        (
            json!({ "schedule_expr": "interval:60", "calendar": "nope" }),
            "calendar",
        ),
        (
            json!({ "schedule_expr": "interval:60", "jitter_secs": 600 }),
            "jitter_secs",
        ),
    ] {
        let refused = client
            .post("/harvest/admin/schedules/preview")
            .json(&body)
            .send()
            .await;
        refused.assert_status(400);
        assert_eq!(refused.json::<Value>()["field"], field, "{body}");
    }
    let listed: Value = client.get("/harvest/admin/schedules").send().await.json();
    assert_eq!(listed, json!([]), "a preview writes nothing");
}

/// The herd report finds two schedules that fire at the same moment, in
/// the Postgres shape. One file is one shard, so the report is complete.
#[tokio::test(flavor = "multi_thread")]
async fn the_herd_report_finds_schedules_that_fire_together() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", base());
    let first = daily(&client, "tick", &json!({})).await;
    let second = daily(&client, "tock", &json!({})).await;

    let report = client
        .get("/harvest/admin/schedules/herd?hours=48")
        .send()
        .await;
    report.assert_ok();
    let report: Value = report.json();
    assert_eq!(report["status"], "complete", "{report}");
    assert_eq!(report["unavailable_shards"], json!([]));
    assert_eq!(report["min_herd"], 2);
    assert_eq!(report["bucket_secs"], 60);
    assert!(report["spot_count"].as_u64().unwrap() >= 1, "{report}");
    let spot = &report["spots"][0];
    assert_eq!(spot["size"], 2, "{report}");
    assert!(
        spot["at"].as_str().unwrap().ends_with("T09:00:00Z"),
        "{spot}"
    );
    let mut ids: Vec<&str> = spot["schedules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["id"].as_str().unwrap())
        .collect();
    ids.sort_unstable();
    let mut want = [first.as_str(), second.as_str()];
    want.sort_unstable();
    assert_eq!(ids, want);
    for field in [
        "from",
        "until",
        "fires",
        "offenders",
        "unanchored",
        "inactive",
        "truncated",
    ] {
        assert!(report.get(field).is_some(), "{field}: {report}");
    }

    client
        .post(&format!("/harvest/admin/schedules/{second}/pause"))
        .send()
        .await
        .assert_ok();
    let report: Value = client
        .get("/harvest/admin/schedules/herd?hours=48")
        .send()
        .await
        .json();
    assert_eq!(report["spot_count"], 0, "{report}");
    assert_eq!(report["inactive"][0]["name"], "tock");
}

/// The run history route lists the runs of a schedule in the Postgres
/// shape, with their origin and slot. The summary counts the scheduled
/// runs only. One file is one shard, so the answer is complete.
#[tokio::test(flavor = "multi_thread")]
async fn the_run_history_route_lists_each_run_with_its_origin() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", every_second());
    let id = schedule_id(&client).await;
    let path = format!("/harvest/admin/schedules/{id}/runs");

    let body = eventually(&client, &path, |status, body| {
        status == 200 && body["runs"].as_array().is_some_and(|runs| !runs.is_empty())
    })
    .await;
    assert_eq!(body["schedule_id"], id.as_str(), "{body}");
    assert_eq!(body["status"], "complete");
    assert_eq!(body["limit"], 20);
    assert_eq!(
        body["shards"],
        json!([{ "shard_id": 0, "status": "inspected", "error": null }])
    );
    assert!(body.get("next_run_at").is_some(), "{body}");
    let run = &body["runs"][0];
    assert_eq!(run["origin"], "scheduled", "{body}");
    assert!(run["nominal_fire_time"].is_string(), "{run}");
    for field in [
        "execution_id",
        "started_at",
        "state",
        "outcome",
        "completed_at",
        "error",
    ] {
        assert!(run.get(field).is_some(), "{field}: {run}");
    }
    assert!(body["summary"]["total"].as_i64().unwrap() >= 1, "{body}");
    assert_eq!(body["summary"]["summary_complete"], true);

    client
        .post(&format!("/harvest/admin/schedules/{id}/trigger"))
        .send()
        .await
        .assert_ok();
    let manual: Value = client
        .get(&format!("{path}?origin=manual_trigger"))
        .send()
        .await
        .json();
    let runs = manual["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1, "{manual}");
    assert_eq!(runs[0]["origin"], "manual_trigger");
    assert_eq!(runs[0]["nominal_fire_time"], Value::Null);

    let page: Value = client.get(&format!("{path}?limit=1")).send().await.json();
    assert_eq!(page["runs"].as_array().unwrap().len(), 1, "{page}");
    let cursor = page["next_cursor"].as_str().expect("a next page");
    let next: Value = client
        .get(&format!("{path}?limit=1&cursor={}", urlencode(cursor)))
        .send()
        .await
        .json();
    assert_ne!(
        next["runs"][0]["execution_id"],
        page["runs"][0]["execution_id"]
    );

    for query in ["state=BOGUS", "origin=elsewhere", "limit=0", "since=soon"] {
        client
            .get(&format!("{path}?{query}"))
            .send()
            .await
            .assert_status(400);
    }
    client
        .get(&format!(
            "/harvest/admin/schedules/{}/runs",
            uuid::Uuid::new_v4()
        ))
        .send()
        .await
        .assert_status(404);
    client
        .get("/harvest/admin/schedules/not-a-uuid/runs")
        .send()
        .await
        .assert_status(400);
}

/// Percent-encode the characters of a cursor that a query string reserves.
fn urlencode(raw: &str) -> String {
    raw.replace('%', "%25")
        .replace('+', "%2B")
        .replace('|', "%7C")
        .replace(':', "%3A")
}

/// Outside `dev`, the run history route needs harvest admin, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_run_history_read_outside_dev_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "test", base());
    client
        .get(&format!(
            "/harvest/admin/schedules/{}/runs",
            uuid::Uuid::new_v4()
        ))
        .send()
        .await
        .assert_status(401);
}

/// Backfill a window of the schedule `id` with the body `body`.
async fn backfill(client: &TestClient, id: &str, body: &Value) -> autumn_web::test::TestResponse {
    client
        .post(&format!("/harvest/admin/schedules/{id}/backfill"))
        .json(body)
        .send()
        .await
}

/// The three daily slots of the first days of 2026.
fn three_days() -> Value {
    json!({ "from": "2026-01-01T00:00:00Z", "to": "2026-01-03T23:00:00Z" })
}

/// A backfill starts each missing slot and answers in the Postgres
/// `ScheduleBackfillResponse` shape. Each run records the `backfill`
/// origin, and the schedule shows its newest backfill.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfill_starts_the_missing_slots_in_the_postgres_shape() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", base());
    let id = daily(&client, "tick", &json!({ "overlap_policy": "allow_all" })).await;
    let fresh: Value = client
        .get(&format!("/harvest/admin/schedules/{id}"))
        .send()
        .await
        .json();
    assert_eq!(fresh["last_backfill"], Value::Null, "{fresh}");

    let response = backfill(&client, &id, &three_days()).await;
    response.assert_status(200);
    let body: Value = response.json();
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(body["schedule_id"], id.as_str());
    assert_eq!(body["kind"], "workflow");
    assert_eq!(body["name"], "tick");
    assert_eq!(body["from"], "2026-01-01T00:00:00Z");
    assert_eq!(body["to"], "2026-01-03T23:00:00Z");
    assert_eq!(
        body["planned_timestamps"],
        json!([
            "2026-01-01T09:00:00Z",
            "2026-01-02T09:00:00Z",
            "2026-01-03T09:00:00Z"
        ])
    );
    assert_eq!(
        (
            &body["total"],
            &body["dispatched"],
            &body["skipped"],
            &body["failed"]
        ),
        (&json!(3), &json!(3), &json!(0), &json!(0))
    );
    assert_eq!(body["skipped_reasons"], json!({}));
    assert_eq!(body["partial_shard_failures"], json!([]));
    assert!(body.get("paused_schedule_warning").is_none(), "{body}");

    let again: Value = backfill(&client, &id, &three_days()).await.json();
    assert_eq!(again["dispatched"], 0, "{again}");
    assert_eq!(again["skipped_reasons"], json!({ "already_exists": 3 }));

    let mut dry = three_days();
    dry["dry_run"] = json!(true);
    let projected: Value = backfill(&client, &id, &dry).await.json();
    assert_eq!(projected["status"], "dry_run", "{projected}");
    assert_eq!(projected["skipped_reasons"], json!({ "already_exists": 3 }));

    let detail: Value = client
        .get(&format!("/harvest/admin/schedules/{id}"))
        .send()
        .await
        .json();
    let last = &detail["last_backfill"];
    assert_eq!(last["dry_run"], true, "{detail}");
    assert_eq!(last["status"], "dry_run");
    assert_eq!(last["total"], 3);
    assert_eq!(last["from"], "2026-01-01T00:00:00Z");
    for field in ["id", "actor", "skipped", "started_at", "completed_at"] {
        assert!(last.get(field).is_some(), "{field}: {last}");
    }
    let listed: Value = client.get("/harvest/admin/schedules").send().await.json();
    assert_eq!(listed[0]["last_backfill"]["dry_run"], true, "{listed}");

    let runs: Value = client
        .get(&format!(
            "/harvest/admin/schedules/{id}/runs?origin=backfill"
        ))
        .send()
        .await
        .json();
    let runs = runs["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 3, "{runs:?}");
    assert_eq!(runs[0]["nominal_fire_time"], "2026-01-03T09:00:00Z");
}

/// Each refusal keeps the Postgres status and message.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfill_refuses_as_postgres_does() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", base());
    let id = daily(&client, "tick", &json!({})).await;

    let reversed = backfill(
        &client,
        &id,
        &json!({ "from": "2026-01-03T00:00:00Z", "to": "2026-01-01T00:00:00Z" }),
    )
    .await;
    reversed.assert_status(400);
    reversed.assert_body_contains("backfill 'to' must be at or after 'from'");
    backfill(&client, "not-a-uuid", &three_days())
        .await
        .assert_status(400);
    backfill(&client, &uuid::Uuid::new_v4().to_string(), &three_days())
        .await
        .assert_status(404);
    let mut capped = three_days();
    capped["max_count"] = json!(1);
    let too_many = backfill(&client, &id, &capped).await;
    too_many.assert_status(400);
    too_many.assert_body_contains("backfill window contains more than 1 timestamps");

    client
        .post(&format!("/harvest/admin/schedules/{id}/pause"))
        .send()
        .await
        .assert_ok();
    let paused = backfill(&client, &id, &three_days()).await;
    paused.assert_status(400);
    paused.assert_body_contains("pass include_paused=true");
    let mut forced = three_days();
    forced["include_paused"] = json!(true);
    let body: Value = backfill(&client, &id, &forced).await.json();
    assert_eq!(body["dispatched"], 1, "the run limit holds: {body}");
    assert_eq!(body["skipped_reasons"], json!({ "max_active_runs": 2 }));

    let bounded = daily(
        &client,
        "tock",
        &json!({ "overlap_policy": "allow_all", "max_runs": 1 }),
    )
    .await;
    let spent: Value = backfill(&client, &bounded, &three_days()).await.json();
    assert_eq!(
        spent["skipped_reasons"],
        json!({ "max_runs_exhausted": 2 }),
        "{spent}"
    );
    let exhausted = backfill(&client, &bounded, &three_days()).await;
    exhausted.assert_status(409);
    exhausted.assert_body_contains("is exhausted (end_at or max_runs reached)");
}

/// A manual trigger spends the run budget of the schedule. At the limit the
/// trigger is a `409`, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_trigger_at_the_run_budget_is_a_409() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = base().workflow_schedule(
        WorkflowSchedule::new("tock", Schedule::Interval(Duration::from_secs(3600)))
            .with_input(json!(1))
            .with_overlap_policy(autumn_harvest::policy::OverlapPolicy::AllowAll)
            .with_max_runs(1),
    );
    let client = boot(dir.path(), "dev", plugin);
    let id = schedule_id(&client).await;
    let path = format!("/harvest/admin/schedules/{id}/trigger");
    let fired: Value = client.post(&path).send().await.json();
    assert_eq!(fired["outcome"], "fired", "{fired}");

    let refused = client.post(&path).send().await;
    assert_eq!(refused.status.as_u16(), 409);
    let body = String::from_utf8_lossy(&refused.body);
    assert!(body.contains("is exhausted"), "{body}");
}
