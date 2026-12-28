//! The admission gate routes on SQLite, and the gate at each start route.
//!
//! Each route answers the Postgres status codes and body, and each write
//! adds the Postgres audit row. The tests mirror
//! `admission_gate_authoritative_localpg.rs` and `api_scheduler_integration.rs`.

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[workflow]
async fn gp_target(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow]
async fn gp_other(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

fn app_in(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![gp_target, gp_other])
                .api("/harvest"),
        )
        .build()
}

/// One answer: its status and its JSON body, or `null`.
#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

async fn send(response: autumn_web::test::TestResponse) -> Answer {
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn get(client: &TestClient, path: &str) -> Answer {
    send(client.get(&format!("/harvest{path}")).send().await).await
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Answer {
    send(
        client
            .post(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await,
    )
    .await
}

async fn delete(client: &TestClient, path: &str) -> Answer {
    send(client.delete(&format!("/harvest{path}")).send().await).await
}

/// The audit rows of `operation`, oldest first.
async fn audit_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    let rows = get(client, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    let mut rows = rows.body.as_array().cloned().expect("audit rows");
    rows.reverse();
    rows
}

/// Create a gate with `body`, and return its id.
async fn create(client: &TestClient, body: &Value) -> String {
    let created = post(client, "/admin/gates", body).await;
    assert_eq!(created.status, 201, "{created:?}");
    created.body["id"].as_str().unwrap().to_owned()
}

/// Mirrors `admin_gates_exposes_producer_contract`.
#[tokio::test(flavor = "multi_thread")]
async fn admin_gates_exposes_producer_contract() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev");
    let listed = get(&client, "/admin/gates").await;
    super::wire_contract::gate_list_shape(&listed.body);
    assert_eq!(listed.status, 200, "{listed:?}");
    assert_eq!(listed.body["gates"], json!([]));
    let producers = listed.body["producers"].as_array().expect("producers");
    let status = |name: &str| {
        producers
            .iter()
            .find(|entry| entry["producer"] == name)
            .map_or(Value::Null, |entry| entry["status"].clone())
    };
    assert_eq!(status("api"), "gated");
    assert_eq!(status("scheduler"), "gated");
    assert_eq!(status("batch_start"), "gated");
    assert_eq!(status("throttle"), "gated_at_relay");
    assert_eq!(status("debounce"), "gated_at_admission");
    assert_eq!(status("event_batch"), "gated_at_admission");
    assert_eq!(status("outbox"), "exempt_by_design");
    assert_eq!(status("completion_trigger"), "gated");
    assert_eq!(status("completion_trigger_outbox"), "gated_at_relay");
    assert!(
        producers
            .iter()
            .all(|entry| entry["rationale"].as_str().is_some_and(|r| !r.is_empty()))
    );
}

/// The create, list and lift path of `api/gates.rs`, with its refusals and
/// its audit rows.
/// The Postgres twin of the same name is in
/// `admin_route_twins_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_gate_round_trips_through_the_admin_routes() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev");

    let fleet_with_value = post(
        &client,
        "/admin/gates",
        &json!({ "scope_kind": "fleet", "scope_value": "x", "reason": "r" }),
    )
    .await;
    assert_eq!(fleet_with_value.status, 400);
    assert_eq!(
        fleet_with_value.body,
        json!({ "error": "scope_kind 'fleet' must not include a scope_value" })
    );
    let unknown = post(
        &client,
        "/admin/gates",
        &json!({ "scope_kind": "tenant", "scope_value": "x", "reason": "r" }),
    )
    .await;
    assert_eq!(unknown.status, 400);
    assert_eq!(
        unknown.body,
        json!({ "error": "unknown scope_kind 'tenant'" })
    );
    let empty = post(
        &client,
        "/admin/gates",
        &json!({ "scope_kind": "fleet", "reason": " " }),
    )
    .await;
    assert_eq!(empty.status, 400);
    assert_eq!(
        empty.body,
        json!({ "error": "admission gate reason must not be empty" })
    );

    let created = post(
        &client,
        "/admin/gates",
        &json!({
            "scope_kind": "workflow_name",
            "scope_value": "gp_target",
            "reason": "incident-7",
            "message": "see the runbook",
            "expires_at": "2099-01-01T00:00:00Z",
        }),
    )
    .await;
    assert_eq!(created.status, 201, "{created:?}");
    super::wire_contract::gate_shape(&created.body);
    let view = &created.body;
    let id = view["id"].as_str().unwrap().to_owned();
    assert_eq!(view["scope_kind"], "workflow_name");
    assert_eq!(view["scope_value"], "gp_target");
    assert_eq!(view["reason"], "incident-7");
    assert_eq!(view["message"], "see the runbook");
    assert_eq!(view["created_by"], "anonymous");
    assert_eq!(view["expires_at"], "2099-01-01T00:00:00Z");
    assert_eq!(view["is_active"], true);
    assert!(view["created_at"].is_string());

    let listed = get(&client, "/admin/gates").await;
    assert_eq!(listed.body["gates"], json!([view]));

    let first_lift = delete(&client, &format!("/admin/gates/{id}")).await;
    super::wire_contract::gate_lift_shape(&first_lift.body);
    assert_eq!(
        (first_lift.status, &first_lift.body),
        (200, &json!({ "lifted": true }))
    );
    let again = delete(&client, &format!("/admin/gates/{id}")).await;
    assert_eq!(
        (again.status, &again.body),
        (200, &json!({ "lifted": false })),
        "a second lift is idempotent, as on Postgres"
    );
    assert_eq!(get(&client, "/admin/gates").await.body["gates"], json!([]));
    assert_eq!(delete(&client, "/admin/gates/not-a-uuid").await.status, 400);

    let create_rows = audit_rows(&client, "gate.create").await;
    let statuses: Vec<&Value> = create_rows.iter().map(|row| &row["status"]).collect();
    assert_eq!(
        statuses,
        [&json!("failed"), &json!("succeeded")],
        "{create_rows:?}"
    );
    assert_eq!(create_rows[1]["target_id"], id.as_str());
    assert_eq!(create_rows[1]["target_type"], "gate");
    assert_eq!(create_rows[1]["route_or_command"], "POST /admin/gates");
    let lift_rows = audit_rows(&client, "gate.lift").await;
    assert_eq!(lift_rows.len(), 1, "an idempotent miss writes no row");
    assert_eq!(lift_rows[0]["target_id"], id.as_str());
    assert_eq!(
        lift_rows[0]["route_or_command"],
        concat!("DELETE /admin/gates/", "{id}")
    );
}

/// Mirrors `scoped_gate_blocks_matching_start_and_passes_non_matching`.
#[tokio::test(flavor = "multi_thread")]
async fn scoped_gate_blocks_matching_start_and_passes_non_matching() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev");
    create(
        &client,
        &json!({ "scope_kind": "workflow_name", "scope_value": "gp_other", "reason": "scoped" }),
    )
    .await;
    let passed = post(&client, "/workflows/gp_target/start", &json!({})).await;
    assert_eq!(passed.status, 201, "{passed:?}");

    let id = create(
        &client,
        &json!({ "scope_kind": "workflow_name", "scope_value": "gp_target", "reason": "match" }),
    )
    .await;
    let blocked = post(&client, "/workflows/gp_target/start", &json!({})).await;
    assert_eq!(blocked.status, 503, "{blocked:?}");
    assert_eq!(
        blocked.body,
        json!({ "error": "admission blocked", "gate_id": id, "reason": "match" })
    );
    let swis = post(
        &client,
        "/workflows/gp_target/signal-with-start",
        &json!({ "workflow_id": "s-1", "signal_name": "go" }),
    )
    .await;
    assert_eq!(swis.status, 503, "{swis:?}");
    assert_eq!(swis.body["error"], "admission blocked");
}

/// Mirrors `manual_trigger_blocked_by_gate_returns_503` of
/// `api_scheduler_integration.rs`, with its failed audit row.
#[tokio::test(flavor = "multi_thread")]
async fn a_gate_blocks_the_manual_trigger_with_503_and_a_failed_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev");
    let schedule = post(
        &client,
        "/admin/schedules/workflow",
        &json!({ "workflow_name": "gp_target", "schedule_expr": "interval:3600", "input": 1 }),
    )
    .await;
    assert_eq!(schedule.status, 201, "{schedule:?}");
    let schedule_id = schedule.body["id"].as_str().unwrap().to_owned();
    let gate = create(
        &client,
        &json!({ "scope_kind": "fleet", "reason": "freeze" }),
    )
    .await;

    let blocked = post(
        &client,
        &format!("/admin/schedules/{schedule_id}/trigger"),
        &json!({}),
    )
    .await;
    assert_eq!(blocked.status, 503, "{blocked:?}");
    let message = format!("admission blocked by gate {gate}: freeze");
    assert!(
        blocked.body.to_string().contains(&message),
        "{:?}",
        blocked.body
    );
    let rows = audit_rows(&client, "schedule.trigger").await;
    let last = rows.last().expect("a trigger audit row");
    assert_eq!(last["status"], "failed");
    assert_eq!(last["error_summary"], message.as_str());
}

/// A gate fails each backfill slot, as the Postgres backfill does.
#[tokio::test(flavor = "multi_thread")]
async fn a_gate_blocks_each_backfill_slot() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev");
    let schedule = post(
        &client,
        "/admin/schedules/workflow",
        &json!({
            "workflow_name": "gp_target",
            "schedule_expr": "0 0 9 * * *",
            "overlap_policy": "allow_all",
        }),
    )
    .await;
    assert_eq!(schedule.status, 201, "{schedule:?}");
    let schedule_id = schedule.body["id"].as_str().unwrap().to_owned();
    let gate = create(
        &client,
        &json!({ "scope_kind": "fleet", "reason": "freeze" }),
    )
    .await;

    let report = post(
        &client,
        &format!("/admin/schedules/{schedule_id}/backfill"),
        &json!({ "from": "2026-01-01T00:00:00Z", "to": "2026-01-02T23:00:00Z" }),
    )
    .await;
    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["status"], "partial");
    assert_eq!(
        (&report.body["dispatched"], &report.body["failed"]),
        (&json!(0), &json!(2))
    );
    let reason = format!("admission blocked by gate {gate}: freeze");
    assert_eq!(
        report.body["partial_shard_failures"],
        json!([
            { "shard_id": 0, "reason": reason },
            { "shard_id": 0, "reason": reason },
        ])
    );
}

/// Mirrors the `*_requires_admin` tests: without the `dev` profile, an
/// anonymous write is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_gate_write_needs_an_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "test");
    let created = post(
        &client,
        "/admin/gates",
        &json!({ "scope_kind": "fleet", "reason": "r" }),
    )
    .await;
    assert_eq!(created.status, 401, "{created:?}");
    let lifted = delete(&client, &format!("/admin/gates/{}", uuid::Uuid::new_v4())).await;
    assert_eq!(lifted.status, 401, "{lifted:?}");
}

/// A queue gate matches the queue of the start, as the Postgres start route
/// matches its resolved queue. A gate on `billing` refuses a start on
/// `billing` and admits a start on `default`. A gate on `default` admits a
/// start on `billing`.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_gate_matches_the_queue_of_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "dev");
    let billing = create(
        &client,
        &json!({ "scope_kind": "queue", "scope_value": "billing", "reason": "billing down" }),
    )
    .await;
    let blocked = post(
        &client,
        "/workflows/gp_target/start",
        &json!({ "queue": "billing" }),
    )
    .await;
    assert_eq!(blocked.status, 503, "{blocked:?}");
    assert_eq!(
        blocked.body,
        json!({ "error": "admission blocked", "gate_id": billing, "reason": "billing down" })
    );
    let swis = post(
        &client,
        "/workflows/gp_target/signal-with-start",
        &json!({ "workflow_id": "s-billing", "signal_name": "go", "queue": "billing" }),
    )
    .await;
    assert_eq!(swis.status, 503, "{swis:?}");
    let passed = post(&client, "/workflows/gp_target/start", &json!({})).await;
    assert_eq!(passed.status, 201, "a default start passes: {passed:?}");
    let lifted = delete(&client, &format!("/admin/gates/{billing}")).await;
    assert_eq!(lifted.body, json!({ "lifted": true }));

    create(
        &client,
        &json!({ "scope_kind": "queue", "scope_value": "default", "reason": "default down" }),
    )
    .await;
    let billed = post(
        &client,
        "/workflows/gp_target/start",
        &json!({ "queue": "billing" }),
    )
    .await;
    assert_eq!(billed.status, 201, "a billing start passes: {billed:?}");
    let refused = post(&client, "/workflows/gp_target/start", &json!({})).await;
    assert_eq!(refused.status, 503, "{refused:?}");
}
