//! The triage and legal hold routes on the SQLite plugin.
//!
//! Each test mirrors a test of `triage_integration.rs` or
//! `legal_hold_integration.rs`. So the two backends answer the same status
//! codes, bodies and audit rows.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// The cap of each operator text field, as on Postgres.
const CAP: usize = 500;

/// Completes at once with its input.
#[workflow]
async fn tagged(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

/// Waits for `go`, so it stays `RUNNING`.
#[workflow]
async fn waits(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

fn app(dir: &std::path::Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![tagged, waits])
                .api("/harvest"),
        )
        .build()
}

/// One answer: the status and the JSON body.
#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

fn answer(response: &autumn_web::test::TestResponse) -> Answer {
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn get(client: &TestClient, path: &str) -> Answer {
    answer(&client.get(&format!("/harvest{path}")).send().await)
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Answer {
    answer(
        &client
            .post(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await,
    )
}

async fn patch(client: &TestClient, path: &str, body: &Value) -> Answer {
    answer(
        &client
            .patch(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await,
    )
}

/// Start `workflow` under `workflow_id`. Return the execution id.
async fn start(client: &TestClient, workflow: &str, workflow_id: &str) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "workflow_id": workflow_id, "input": 1 }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// Start a `tagged` run and wait until it completes.
async fn completed(client: &TestClient, workflow_id: &str) -> String {
    let exec = start(client, "tagged", workflow_id).await;
    super::wait_completed(client, &exec).await;
    exec
}

/// The audit rows of `operation` on `target`.
async fn audit_rows(client: &TestClient, operation: &str, target: &str) -> Vec<Value> {
    let rows = get(client, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    rows.body
        .as_array()
        .cloned()
        .expect("audit rows")
        .into_iter()
        .filter(|row| row["target_id"] == target)
        .collect()
}

/// The event count of the run `exec`.
async fn event_count(client: &TestClient, exec: &str) -> u64 {
    let history = get(client, &format!("/workflows/{exec}/history")).await;
    assert_eq!(history.status, 200, "{history:?}");
    history.body["total_events"].as_u64().expect("total_events")
}

// ── Triage ───────────────────────────────────────────────────────────────────

/// A patch sets each field, writes one audit row and appends no event. The
/// describe shows the new values. An identical repeat changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn patch_round_trip_sets_fields_and_reflects_on_describe() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = completed(&client, "triage-1").await;
    let events_before = event_count(&client, &exec).await;
    let path = format!("/workflows/{exec}/triage");
    let fields = json!({ "owner": "alice", "severity": "sev1", "note": "claimed for triage" });

    let first = patch(&client, &path, &fields).await;

    assert_eq!(first.status, 200, "{first:?}");
    super::wire_contract::triage_shape(&first.body);
    assert_eq!(first.body["execution_id"], json!(exec));
    assert_eq!(first.body["owner"], "alice");
    assert_eq!(first.body["severity"], "sev1");
    assert_eq!(first.body["note"], "claimed for triage");
    assert_eq!(
        first.body["changed_fields"],
        json!(["owner", "severity", "note"])
    );
    assert_eq!(event_count(&client, &exec).await, events_before);
    assert_eq!(
        audit_rows(&client, "workflow.annotate", &exec).await.len(),
        1
    );
    let described = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(described.body["execution"]["owner"], "alice");
    assert_eq!(described.body["execution"]["severity"], "sev1");
    assert_eq!(
        described.body["execution"]["triage_note"],
        "claimed for triage"
    );

    let again = patch(&client, &path, &fields).await;

    assert_eq!(again.status, 200, "{again:?}");
    assert_eq!(again.body["changed_fields"], json!([]));
    assert_eq!(
        audit_rows(&client, "workflow.annotate", &exec).await.len(),
        2
    );
}

/// A JSON `null` clears a field. The patch answer omits a cleared field. The
/// describe shows a cleared `owner` as `null` and omits a cleared note.
#[tokio::test(flavor = "multi_thread")]
async fn explicit_null_clears_a_field_and_reflects_on_describe() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "waits", "triage-2").await;
    let path = format!("/workflows/{exec}/triage");
    let seeded = patch(
        &client,
        &path,
        &json!({ "owner": "bob", "severity": "sev2", "note": "will be cleared" }),
    )
    .await;
    assert_eq!(seeded.status, 200, "{seeded:?}");

    let cleared = patch(&client, &path, &json!({ "owner": null, "note": null })).await;

    assert_eq!(cleared.status, 200, "{cleared:?}");
    assert!(cleared.body.get("owner").is_none(), "{cleared:?}");
    assert!(cleared.body.get("note").is_none(), "{cleared:?}");
    assert_eq!(cleared.body["severity"], "sev2");
    let described = get(&client, &format!("/workflows/{exec}")).await;
    let execution = &described.body["execution"];
    assert_eq!(execution["owner"], Value::Null, "{execution}");
    assert!(execution.get("owner").is_some(), "{execution}");
    assert!(execution.get("triage_note").is_none(), "{execution}");
    assert_eq!(execution["severity"], "sev2");
}

/// An unknown field is a `400` with one failed audit row, never a silent
/// no-op.
#[tokio::test(flavor = "multi_thread")]
async fn malformed_body_returns_400_with_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "waits", "triage-4").await;

    let rejected = patch(
        &client,
        &format!("/workflows/{exec}/triage"),
        &json!({ "onwer": "typo" }),
    )
    .await;

    assert_eq!(rejected.status, 400, "{rejected:?}");
    let rows = audit_rows(&client, "workflow.annotate", &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
}

/// A malformed id is a `400`. An unknown id is a `404`.
#[tokio::test(flavor = "multi_thread")]
async fn unknown_execution_id_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let malformed = patch(
        &client,
        "/workflows/not-a-valid-uuid/triage",
        &json!({ "owner": "x" }),
    )
    .await;
    let missing = patch(
        &client,
        "/workflows/00000000-0000-0000-0000-000000000042/triage",
        &json!({ "owner": "someone" }),
    )
    .await;

    assert_eq!(malformed.status, 400, "{malformed:?}");
    assert_eq!(missing.status, 404, "{missing:?}");
}

/// The patch needs harvest admin outside `dev`.
#[tokio::test(flavor = "multi_thread")]
async fn patch_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");

    let refused = patch(
        &client,
        "/workflows/00000000-0000-0000-0000-000000000001/triage",
        &json!({ "owner": "x" }),
    )
    .await;

    assert_eq!(refused.status, 401, "{refused:?}");
}

/// A value over the cap is cut at the boundary, in the answer and in the
/// stored row.
#[tokio::test(flavor = "multi_thread")]
async fn oversized_field_values_are_truncated_at_the_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "waits", "triage-5").await;
    let long_owner = "o".repeat(CAP + 200);
    let long_note = "n".repeat(CAP + 200);

    let capped = patch(
        &client,
        &format!("/workflows/{exec}/triage"),
        &json!({ "owner": long_owner, "note": long_note }),
    )
    .await;

    assert_eq!(capped.status, 200, "{capped:?}");
    assert_eq!(capped.body["owner"].as_str().unwrap().chars().count(), CAP);
    assert_eq!(capped.body["note"].as_str().unwrap().chars().count(), CAP);
    let described = get(&client, &format!("/workflows/{exec}")).await;
    let execution = &described.body["execution"];
    assert_eq!(execution["owner"].as_str().unwrap().chars().count(), CAP);
    assert_eq!(
        execution["triage_note"].as_str().unwrap().chars().count(),
        CAP
    );
}

/// The list filters on the triage labels, as on Postgres. A padded label is
/// stored trimmed, so the filter finds it.
#[tokio::test(flavor = "multi_thread")]
async fn owner_and_severity_set_via_patch_are_reflected_in_list_filter() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let tagged = start(&client, "waits", "triage-owned").await;
    let _other = start(&client, "waits", "triage-unowned").await;
    let set = patch(
        &client,
        &format!("/workflows/{tagged}/triage"),
        &json!({ "owner": "  alice  ", "severity": "sev1" }),
    )
    .await;
    assert_eq!(set.status, 200, "{set:?}");

    let by_owner = get(&client, "/workflows?owner=alice").await;
    let by_severity = get(&client, "/workflows?severity=sev1&owner=alice").await;
    let none = get(&client, "/workflows?owner=bob").await;

    assert_eq!(by_owner.status, 200, "{by_owner:?}");
    let ids = |answer: &Answer| -> Vec<String> {
        answer
            .body
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["workflow_id"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(ids(&by_owner), vec!["triage-owned".to_owned()]);
    assert_eq!(ids(&by_severity), vec!["triage-owned".to_owned()]);
    assert!(ids(&none).is_empty(), "{none:?}");
}

// ── Legal hold ───────────────────────────────────────────────────────────────

/// A hold answers `200` with one audit row. The describe shows the hold.
/// A release clears it.
#[tokio::test(flavor = "multi_thread")]
async fn set_describe_and_release_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = completed(&client, "lh-http-1").await;
    let reason = "litigation hold — case 2026-CV-1234";

    let held = post(
        &client,
        &format!("/workflows/{exec}/legal-hold"),
        &json!({ "reason": reason }),
    )
    .await;

    assert_eq!(held.status, 200, "{held:?}");
    assert_eq!(held.body["held"], true);
    assert_eq!(held.body["newly_held"], true);
    assert_eq!(held.body["legal_hold_reason"], reason);
    assert_eq!(held.body["execution_id"], json!(exec));
    assert!(held.body["legal_hold_set_at"].is_string(), "{held:?}");
    assert_eq!(audit_rows(&client, "legal_hold.set", &exec).await.len(), 1);
    let described = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(described.body["legal_hold"], true, "{described:?}");
    assert_eq!(described.body["execution"]["legal_hold_reason"], reason);

    let again = post(
        &client,
        &format!("/workflows/{exec}/legal-hold"),
        &json!({ "reason": "another" }),
    )
    .await;
    assert_eq!(again.status, 200, "{again:?}");
    assert_eq!(again.body["held"], true);
    assert!(again.body.get("newly_held").is_none(), "{again:?}");
    assert_eq!(again.body["legal_hold_reason"], reason, "provenance stays");

    let released = post(
        &client,
        &format!("/workflows/{exec}/legal-hold/release"),
        &json!({}),
    )
    .await;

    assert_eq!(released.status, 200, "{released:?}");
    assert_eq!(released.body["released"], true);
    assert_eq!(released.body["held"], false);
    assert_eq!(
        audit_rows(&client, "legal_hold.release", &exec).await.len(),
        1
    );
    let described = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(described.body["legal_hold"], false);
}

/// The set and the release need harvest admin outside `dev`.
#[tokio::test(flavor = "multi_thread")]
async fn set_and_release_require_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");
    let exec = "00000000-0000-0000-0000-000000000001";

    let set = post(
        &client,
        &format!("/workflows/{exec}/legal-hold"),
        &json!({ "reason": "x" }),
    )
    .await;
    let release = post(
        &client,
        &format!("/workflows/{exec}/legal-hold/release"),
        &json!({}),
    )
    .await;

    assert_eq!(set.status, 401, "{set:?}");
    assert_eq!(release.status, 401, "{release:?}");
}

/// A `hold_until` in the past is a `400`, and stores no hold. An unknown run
/// is a `404`.
#[tokio::test(flavor = "multi_thread")]
async fn past_hold_until_returns_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = completed(&client, "lh-http-past").await;
    let past = jiff::Timestamp::now() - jiff::SignedDuration::from_hours(1);

    let refused = post(
        &client,
        &format!("/workflows/{exec}/legal-hold"),
        &json!({ "reason": "x", "hold_until": autumn_harvest::time::rfc3339(past) }),
    )
    .await;
    let missing = post(
        &client,
        "/workflows/00000000-0000-0000-0000-000000000042/legal-hold",
        &json!({}),
    )
    .await;

    assert_eq!(refused.status, 400, "{refused:?}");
    let described = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(described.body["legal_hold"], false);
    assert_eq!(missing.status, 404, "{missing:?}");
}

/// `?legal_hold=true` lists the held run, and composes with the state
/// filter.
#[tokio::test(flavor = "multi_thread")]
async fn list_filter_legal_hold_composes_with_state() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let held = completed(&client, "lh-held").await;
    let _unheld = completed(&client, "lh-unheld").await;
    let running = start(&client, "waits", "lh-running").await;
    for exec in [&held, &running] {
        let set = post(
            &client,
            &format!("/workflows/{exec}/legal-hold"),
            &json!({ "reason": "hold-it" }),
        )
        .await;
        assert_eq!(set.status, 200, "{set:?}");
    }

    let listed = get(&client, "/workflows?legal_hold=true&state=COMPLETED").await;

    assert_eq!(listed.status, 200, "{listed:?}");
    let ids: Vec<&str> = listed
        .body
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["workflow_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["lh-held"]);
}
