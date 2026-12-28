//! The circuit breaker and rate-limit admin routes on SQLite.
//!
//! Each route answers the Postgres status codes and body, and each write
//! adds the Postgres audit row. The tests mirror the Postgres tests in
//! `circuit_breaker_wiring_tests.rs`, `pacing_override_integration.rs` and
//! `rate_limit_key_admin_integration.rs`.

use std::path::Path;
use std::time::Duration;

use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[activity(circuit_breaker = CircuitBreakerPolicy::new(
    3,
    Duration::from_secs(30),
    Duration::from_secs(60)
))]
async fn cb_downstream(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity]
async fn cb_plain(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity(rate_limit_rps = 0.001, rate_limit_burst = 1.0)]
async fn rl_send(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity(rate_limit(key = "input.tenant", rps = 5, burst = 5))]
async fn rl_tenant(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Fails its first attempt. Its retry follows at once, so only the rate
/// limit holds it.
#[activity(
    rate_limit_rps = 0.001,
    rate_limit_burst = 1.0,
    retry = RetryPolicy {
        max_attempts: 3,
        initial_interval: Duration::from_millis(10),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_millis(10),
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
)]
async fn rl_flaky(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if ctx.attempt() == 1 {
        return Err("the first attempt fails".to_owned());
    }
    Ok(n)
}

/// Fails its first attempt. Its retry waits one hour.
#[activity(
    rate_limit_rps = 0.001,
    rate_limit_burst = 1.0,
    retry = RetryPolicy {
        max_attempts: 3,
        initial_interval: Duration::from_secs(3600),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_secs(3600),
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
)]
async fn rl_backoff(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if ctx.attempt() == 1 {
        return Err("the first attempt fails".to_owned());
    }
    Ok(n)
}

#[workflow]
async fn rl_flaky_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&rl_flaky_info(), n)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn rl_backoff_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&rl_backoff_info(), n)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn rl_send_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&rl_send_info(), n)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn cb_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&cb_downstream_info(), n)
        .await
        .map_err(|e| e.to_string())
}

#[workflow(throttle(rate = "5/m", burst = 5))]
async fn rl_paced_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let _ = ctx;
    Ok(n)
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![
            rl_send_wf,
            cb_wf,
            rl_paced_wf,
            rl_flaky_wf,
            rl_backoff_wf
        ])
        .activities(activities![
            cb_downstream,
            cb_plain,
            rl_send,
            rl_tenant,
            rl_flaky,
            rl_backoff
        ])
        .api("/harvest")
}

fn app_in(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

fn app(dir: &Path) -> TestClient {
    app_in(dir, "dev")
}

/// One answer: its status and its JSON body, or `null`.
#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

async fn get(client: &TestClient, path: &str) -> Answer {
    let response = client.get(&format!("/harvest{path}")).send().await;
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Answer {
    let response = client
        .post(&format!("/harvest{path}"))
        .json(body)
        .send()
        .await;
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn delete(client: &TestClient, path: &str) -> Answer {
    let response = client.delete(&format!("/harvest{path}")).send().await;
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

/// The audit rows of `operation` on `target`, oldest first.
async fn audit_rows(client: &TestClient, operation: &str, target: &str) -> Vec<Value> {
    let rows = get(client, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    let mut rows: Vec<Value> = rows
        .body
        .as_array()
        .cloned()
        .expect("audit rows")
        .into_iter()
        .filter(|row| row["target_id"] == target)
        .collect();
    rows.reverse();
    rows
}

/// Start `workflow` with `n`, and return its execution id.
async fn start(client: &TestClient, workflow: &str, n: i64) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "input": n }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// The state of the run `exec` once it settles, or after `budget`.
async fn state_after(client: &TestClient, exec: &str, budget: Duration) -> String {
    let deadline = std::time::Instant::now() + budget;
    loop {
        let body = get(client, &format!("/workflows/{exec}")).await.body;
        let state = body["execution"]["state"].as_str().unwrap_or("").to_owned();
        if state == "COMPLETED" || std::time::Instant::now() >= deadline {
            return state;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ── Circuits ─────────────────────────────────────────────────────────────────

/// Mirrors `registry_builds_breakers_from_declared_policies`, through the
/// list and get routes. The Postgres twin of the same name is in
/// `admin_route_twins_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn the_circuit_list_and_get_show_each_declared_breaker() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let listed = get(&client, "/admin/circuits").await;
    assert_eq!(listed.status, 200, "{listed:?}");
    super::wire_contract::circuit_list_shape(&listed.body);
    let names: Vec<&str> = listed
        .body
        .as_array()
        .expect("an array")
        .iter()
        .filter_map(|row| row["activity_name"].as_str())
        .collect();
    assert_eq!(names, ["cb_downstream"], "{listed:?}");

    let one = get(&client, "/admin/circuits/cb_downstream").await;
    assert_eq!(one.status, 200, "{one:?}");
    super::wire_contract::circuit_shape(&one.body);
    assert_eq!(one.body["state"], "closed");
    assert_eq!(one.body["forced_open"], false);
    assert_eq!(one.body["failure_threshold"], 3);
    assert_eq!(one.body["window_secs"], 30.0);
    assert_eq!(one.body["cooldown_secs"], 60.0);
    assert_eq!(one.body["open_mode"], "defer");
    assert_eq!(one.body["rolling_failure_count"], 0);

    let none = get(&client, "/admin/circuits/cb_plain").await;
    assert_eq!(none.status, 404, "{none:?}");
    assert!(
        none.body
            .to_string()
            .contains("no circuit breaker configured for activity 'cb_plain'"),
        "{none:?}"
    );
}

/// Mirrors `force_open_and_close_through_shared_registry`, through the
/// routes. A forced breaker holds the run, and a force close lets it run.
#[tokio::test(flavor = "multi_thread")]
async fn force_open_then_close_answers_the_snapshot_and_writes_audit_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let opened = post(
        &client,
        "/admin/circuits/cb_downstream/force-open",
        &json!({}),
    )
    .await;
    assert_eq!(opened.status, 200, "{opened:?}");
    super::wire_contract::circuit_shape(&opened.body);
    assert_eq!(opened.body["state"], "open");
    assert_eq!(opened.body["forced_open"], true);
    let read = get(&client, "/admin/circuits/cb_downstream").await;
    assert_eq!(read.body["forced_open"], true, "the force holds: {read:?}");

    let exec = start(&client, "cb_wf", 4).await;
    assert_ne!(
        state_after(&client, &exec, Duration::from_millis(600)).await,
        "COMPLETED",
        "a forced breaker holds the run"
    );

    let closed = post(
        &client,
        "/admin/circuits/cb_downstream/force-close",
        &json!({}),
    )
    .await;
    assert_eq!(closed.status, 200, "{closed:?}");
    super::wire_contract::circuit_shape(&closed.body);
    assert_eq!(closed.body["state"], "closed");
    assert_eq!(closed.body["forced_open"], false);

    let missing = post(&client, "/admin/circuits/cb_plain/force-open", &json!({})).await;
    assert_eq!(missing.status, 404, "{missing:?}");

    let rows = audit_rows(&client, "circuit.force_open", "cb_downstream").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(
        rows[0]["route_or_command"],
        "POST /admin/circuits/{activity_name}/force-open"
    );
    assert_eq!(rows[0]["target_type"], "circuit");
    let rows = audit_rows(&client, "circuit.force_close", "cb_downstream").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(
        rows[0]["route_or_command"],
        "POST /admin/circuits/{activity_name}/force-close"
    );
    assert!(
        audit_rows(&client, "circuit.force_open", "cb_plain")
            .await
            .is_empty(),
        "Postgres writes no row for a 404"
    );
}

/// Every circuit and rate-limit route needs harvest admin, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_circuit_and_rate_limit_routes_require_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "test");
    for answer in [
        get(&client, "/admin/circuits").await,
        get(&client, "/admin/circuits/cb_downstream").await,
        post(
            &client,
            "/admin/circuits/cb_downstream/force-open",
            &json!({}),
        )
        .await,
        post(
            &client,
            "/admin/circuits/cb_downstream/force-close",
            &json!({}),
        )
        .await,
        get(&client, "/admin/rate-limits").await,
        post(
            &client,
            "/admin/rate-limits/rl_send",
            &json!({ "refill_rate": 1.0, "burst": 1.0 }),
        )
        .await,
        post(
            &client,
            "/admin/rate-limits/rl_send/override",
            &json!({ "refill_rate": 1.0, "ttl_secs": 60 }),
        )
        .await,
        delete(&client, "/admin/rate-limits/rl_send/override").await,
    ] {
        assert_eq!(answer.status, 401, "{answer:?}");
    }
}

// ── Rate limits ──────────────────────────────────────────────────────────────

/// Twin of `pacing_override_integration`'s test of the same name.
#[tokio::test(flavor = "multi_thread")]
async fn rate_limit_override_activates_immediately_and_reverts_at_ttl_with_no_restart() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let first = start(&client, "rl_send_wf", 1).await;
    assert_eq!(
        state_after(&client, &first, Duration::from_secs(10)).await,
        "COMPLETED"
    );
    let second = start(&client, "rl_send_wf", 2).await;
    assert_ne!(
        state_after(&client, &second, Duration::from_millis(500)).await,
        "COMPLETED",
        "the declared rate holds the second run"
    );

    let set = post(
        &client,
        "/admin/rate-limits/rl_send/override",
        &json!({ "refill_rate": 1000.0, "burst": 1000.0, "ttl_secs": 2 }),
    )
    .await;
    assert_eq!(set.status, 200, "{set:?}");
    super::wire_contract::pacing_override_shape(&set.body);
    assert_eq!(set.body["key"], "rl_send");
    assert_eq!(set.body["override_active"], true);
    assert_eq!(set.body["effective_refill_rate"], 1000.0);
    assert_eq!(set.body["effective_burst"], 1000.0);
    assert_eq!(set.body["declared_refill_rate"], 0.001);
    assert_eq!(set.body["declared_burst"], 1.0);
    assert_eq!(
        state_after(&client, &second, Duration::from_secs(5)).await,
        "COMPLETED",
        "the override reaches the waiting run with no restart"
    );

    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let third = start(&client, "rl_send_wf", 3).await;
    assert_eq!(
        state_after(&client, &third, Duration::from_secs(5)).await,
        "COMPLETED",
        "the reverted burst holds one token"
    );
    let fourth = start(&client, "rl_send_wf", 4).await;
    assert_ne!(
        state_after(&client, &fourth, Duration::from_millis(500)).await,
        "COMPLETED",
        "the override ended at its TTL with no operator action"
    );

    let listed = get(&client, "/admin/rate-limits").await;
    assert_eq!(listed.status, 200, "{listed:?}");
    super::wire_contract::rate_limit_list_shape(&listed.body);
    let entry = listed
        .body
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["key"] == "rl_send")
        .cloned()
        .expect("the bucket is listed");
    assert_eq!(entry["override_active"], false, "{entry}");
    assert_eq!(entry["effective_refill_rate"], 0.001, "{entry}");
    assert_eq!(entry["override_refill_rate"], 1000.0, "{entry}");
}

/// Mirrors `rate_limit_override_delete_reverts_immediately_before_ttl`.
#[tokio::test(flavor = "multi_thread")]
async fn rate_limit_override_delete_reverts_immediately_before_ttl() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let set = post(
        &client,
        "/admin/rate-limits/rl_send/override",
        &json!({ "refill_rate": 1000.0, "burst": 1000.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(set.status, 200, "{set:?}");
    assert_eq!(set.body["override_active"], true);
    for n in 0..3 {
        let exec = start(&client, "rl_send_wf", n).await;
        assert_eq!(
            state_after(&client, &exec, Duration::from_secs(5)).await,
            "COMPLETED"
        );
    }

    let cleared = delete(&client, "/admin/rate-limits/rl_send/override").await;
    assert_eq!(cleared.status, 200, "{cleared:?}");
    assert_eq!(cleared.body["override_active"], false);
    assert_eq!(cleared.body["effective_refill_rate"], 0.001);
    assert_eq!(cleared.body["expires_at"], Value::Null);
    let first = start(&client, "rl_send_wf", 10).await;
    let second = start(&client, "rl_send_wf", 11).await;
    let states = [
        state_after(&client, &first, Duration::from_millis(500)).await,
        state_after(&client, &second, Duration::from_millis(500)).await,
    ];
    assert!(
        states.iter().filter(|s| *s == "COMPLETED").count() <= 1,
        "the clear reverts to one token at once: {states:?}"
    );
}

/// Mirrors `override_burst_boundary_rejects_below_one_accepts_at_one`.
#[tokio::test(flavor = "multi_thread")]
async fn override_burst_boundary_rejects_below_one_accepts_at_one() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let low = post(
        &client,
        "/admin/rate-limits/rl_send/override",
        &json!({ "burst": 0.999, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(low.status, 400, "{low:?}");
    let low = post(
        &client,
        "/admin/start-throttle/rl_paced_wf/override",
        &json!({ "burst": 0.999, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(low.status, 400, "{low:?}");

    let one = post(
        &client,
        "/admin/rate-limits/rl_send/override",
        &json!({ "burst": 1.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(one.status, 200, "{one:?}");
    assert_eq!(one.body["override_burst"], 1.0);
    let one = post(
        &client,
        "/admin/start-throttle/rl_paced_wf/override",
        &json!({ "burst": 1.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(one.status, 200, "{one:?}");
    assert_eq!(one.body["override_burst"], 1.0);
}

/// Each refusal of the override route answers the Postgres status, and
/// writes one failed audit row.
#[tokio::test(flavor = "multi_thread")]
async fn each_override_refusal_answers_the_postgres_status() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let route = "/admin/rate-limits/{}/override";
    for (name, body, status, text) in [
        (
            "rl_send",
            json!({ "refill_rate": 0.0, "ttl_secs": 60 }),
            400,
            "refill_rate must be a finite number greater than zero",
        ),
        (
            "rl_send",
            json!({ "ttl_secs": 60 }),
            400,
            "must override at least one of refill_rate or burst",
        ),
        (
            "rl_send",
            json!({ "refill_rate": 2.0, "ttl_secs": 0 }),
            400,
            "ttl_secs must be greater than zero",
        ),
        (
            "rl_send",
            json!({ "refill_rate": 2.0, "ttl_secs": 60, "extra": 1 }),
            400,
            "invalid request body",
        ),
        (
            "nope",
            json!({ "refill_rate": 2.0, "ttl_secs": 60 }),
            404,
            "activity 'nope' is not registered",
        ),
        (
            "cb_plain",
            json!({ "refill_rate": 2.0, "ttl_secs": 60 }),
            404,
            "activity 'cb_plain' has no declared rate limit; nothing to override",
        ),
        (
            "rl_tenant",
            json!({ "refill_rate": 2.0, "ttl_secs": 60 }),
            409,
            "uses a dynamic per-key rate limit",
        ),
    ] {
        let answer = post(&client, &route.replace("{}", name), &body).await;
        assert_eq!(answer.status, status, "{name} {body}: {answer:?}");
        assert!(
            answer.body.to_string().contains(text),
            "{name} {body}: {answer:?}"
        );
    }
    let rows = audit_rows(&client, "rate_limit.pacing_override.set", "rl_send").await;
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert!(rows.iter().all(|row| row["status"] == "failed"), "{rows:?}");
    let cleared = delete(&client, "/admin/rate-limits/cb_plain/override").await;
    assert_eq!(cleared.status, 404, "{cleared:?}");
    let cleared = delete(&client, "/admin/rate-limits/rl_tenant/override").await;
    assert_eq!(cleared.status, 409, "{cleared:?}");
}

/// Mirrors `rate_limit_override_set_and_clear_record_audit_rows`.
#[tokio::test(flavor = "multi_thread")]
async fn rate_limit_override_set_and_clear_record_audit_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let set = post(
        &client,
        "/admin/rate-limits/rl_send/override",
        &json!({ "refill_rate": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(set.status, 200, "{set:?}");
    let cleared = delete(&client, "/admin/rate-limits/rl_send/override").await;
    assert_eq!(cleared.status, 200, "{cleared:?}");

    let rows = audit_rows(&client, "rate_limit.pacing_override.set", "rl_send").await;
    assert_eq!(rows.len(), 1, "a success writes one row: {rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(
        rows[0]["route_or_command"],
        "POST /admin/rate-limits/{activity_name}/override"
    );
    assert_eq!(rows[0]["target_type"], "rate_limit");
    let rows = audit_rows(&client, "rate_limit.pacing_override.clear", "rl_send").await;
    assert_eq!(rows.len(), 1, "a success writes one row: {rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(
        rows[0]["route_or_command"],
        "DELETE /admin/rate-limits/{activity_name}/override"
    );
}

/// Mirrors `rate_limit_override_reports_persisted_baseline_not_registry_after_legacy_permanent_change`.
#[tokio::test(flavor = "multi_thread")]
async fn rate_limit_override_reports_persisted_baseline_not_registry() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let permanent = post(
        &client,
        "/admin/rate-limits/rl_send",
        &json!({ "refill_rate": 999.0, "burst": 999.0 }),
    )
    .await;
    assert_eq!(permanent.status, 200, "{permanent:?}");
    assert_eq!(permanent.body, json!({ "ok": true }));

    let set = post(
        &client,
        "/admin/rate-limits/rl_send/override",
        &json!({ "refill_rate": 42.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(set.status, 200, "{set:?}");
    assert_eq!(set.body["declared_refill_rate"], 999.0, "{set:?}");
    assert_eq!(set.body["declared_burst"], 999.0, "{set:?}");
    assert_eq!(set.body["override_refill_rate"], 42.0);
    assert_eq!(set.body["override_burst"], Value::Null);
    assert_eq!(set.body["effective_refill_rate"], 42.0);
    assert_eq!(set.body["effective_burst"], 999.0);

    let cleared = delete(&client, "/admin/rate-limits/rl_send/override").await;
    assert_eq!(cleared.status, 200, "{cleared:?}");
    assert_eq!(cleared.body["declared_refill_rate"], 999.0);
    assert_eq!(cleared.body["declared_burst"], 999.0);
    assert_eq!(cleared.body["effective_refill_rate"], 999.0);
    assert_eq!(cleared.body["effective_burst"], 999.0);

    let rows = audit_rows(&client, "rate_limit_override", "rl_send").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(rows[0]["route_or_command"], "POST /admin/rate-limits/{key}");
}

/// Mirrors `throttle_override_reports_persisted_baseline_not_registry_after_legacy_permanent_change`.
/// The permanent route writes the start throttle bucket of its key.
#[tokio::test(flavor = "multi_thread")]
async fn a_permanent_throttle_baseline_reaches_the_throttle_override() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let key = autumn_harvest::throttle::bucket_key("rl_paced_wf", "");
    let permanent = post(
        &client,
        &format!("/admin/rate-limits/{key}"),
        &json!({ "refill_rate": 500.0, "burst": 500.0 }),
    )
    .await;
    assert_eq!(permanent.status, 200, "{permanent:?}");
    let started = start(&client, "rl_paced_wf", 1).await;
    assert_eq!(
        state_after(&client, &started, Duration::from_secs(5)).await,
        "COMPLETED"
    );

    let uri = "/admin/start-throttle/rl_paced_wf/override";
    let set = post(
        &client,
        uri,
        &json!({ "refill_per_sec": 1.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(set.status, 200, "{set:?}");
    assert_eq!(set.body["declared_refill_rate"], 500.0, "{set:?}");
    assert_eq!(set.body["declared_burst"], 500.0, "{set:?}");
    assert_eq!(set.body["effective_burst"], 500.0, "{set:?}");
    let read = get(&client, uri).await;
    assert_eq!(read.body["declared_refill_rate"], 500.0, "{read:?}");
}

/// The permanent route checks its body as Postgres does.
#[tokio::test(flavor = "multi_thread")]
async fn the_permanent_route_refuses_a_bad_rate() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let zero = post(
        &client,
        "/admin/rate-limits/rl_send",
        &json!({ "refill_rate": 0.0, "burst": 1.0 }),
    )
    .await;
    assert_eq!(zero.status, 400, "{zero:?}");
    assert!(
        zero.body
            .to_string()
            .contains("refill_rate must be greater than zero"),
        "{zero:?}"
    );
    let small = post(
        &client,
        "/admin/rate-limits/rl_send",
        &json!({ "refill_rate": 1.0, "burst": 0.5 }),
    )
    .await;
    assert_eq!(small.status, 400, "{small:?}");
    assert!(
        small
            .body
            .to_string()
            .contains("burst must be at least 1.0"),
        "{small:?}"
    );
}

/// Mirrors `dynamic_composite_key_is_listed_by_admin_rate_limits`. Each row
/// has the Postgres fields.
#[tokio::test(flavor = "multi_thread")]
async fn the_rate_limit_list_has_the_postgres_fields() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let composite = "dyn-rate:L9:tenant_id:L4:acme";
    for key in [composite, "rl_send"] {
        let set = post(
            &client,
            &format!("/admin/rate-limits/{key}"),
            &json!({ "refill_rate": 50.0, "burst": 20.0 }),
        )
        .await;
        assert_eq!(set.status, 200, "{set:?}");
    }
    let started = start(&client, "rl_paced_wf", 1).await;
    assert_eq!(
        state_after(&client, &started, Duration::from_secs(5)).await,
        "COMPLETED"
    );

    let listed = get(&client, "/admin/rate-limits").await;
    assert_eq!(listed.status, 200, "{listed:?}");
    let rows = listed.body.as_array().expect("an array");
    let keys: Vec<&str> = rows.iter().filter_map(|row| row["key"].as_str()).collect();
    let throttle = autumn_harvest::throttle::bucket_key("rl_paced_wf", "");
    assert!(keys.contains(&composite), "{keys:?}");
    assert!(keys.contains(&"rl_send"), "{keys:?}");
    assert!(keys.contains(&throttle.as_str()), "{keys:?}");
    let entry = rows
        .iter()
        .find(|row| row["key"] == composite)
        .expect("the composite row");
    assert_eq!(entry["burst"], 20.0);
    let mut fields: Vec<&str> = entry
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "baseline_set_at",
            "burst",
            "created_at",
            "effective_burst",
            "effective_refill_rate",
            "key",
            "last_refilled_at",
            "last_registered_at",
            "override_active",
            "override_burst",
            "override_expires_at",
            "override_refill_rate",
            "refill_rate",
            "shard_disagreement",
            "tokens",
            "updated_at",
        ]
    );
    assert_eq!(entry["shard_disagreement"], false);
    assert!(entry["baseline_set_at"].is_string(), "{entry}");
}

/// Start `rl_flaky_wf`, and return its run once the rate limit holds its
/// retry. The first attempt takes the only token, so the retry finds none.
async fn start_a_gated_retry(client: &TestClient) -> String {
    let exec = start(client, "rl_flaky_wf", 7).await;
    assert_ne!(
        state_after(client, &exec, Duration::from_millis(1_500)).await,
        "COMPLETED",
        "the declared rate holds the retry"
    );
    exec
}

/// Mirrors `rate_limit_override_wakes_a_retry_the_rate_limit_holds`. A
/// raised rate reaches a retry that waits for a token, as at the first
/// attempt.
#[tokio::test(flavor = "multi_thread")]
async fn an_override_wakes_a_retry_the_rate_limit_holds() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start_a_gated_retry(&client).await;

    let set = post(
        &client,
        "/admin/rate-limits/rl_flaky/override",
        &json!({ "refill_rate": 1000.0, "burst": 1000.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(set.status, 200, "{set:?}");
    assert_eq!(
        state_after(&client, &exec, Duration::from_secs(5)).await,
        "COMPLETED",
        "the override reaches the waiting retry"
    );
}

/// The permanent baseline route wakes a retry that waits for a token too.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_baseline_wakes_a_retry_the_rate_limit_holds() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start_a_gated_retry(&client).await;

    let set = post(
        &client,
        "/admin/rate-limits/rl_flaky",
        &json!({ "refill_rate": 1000.0, "burst": 1000.0 }),
    )
    .await;
    assert_eq!(set.status, 200, "{set:?}");
    assert_eq!(
        state_after(&client, &exec, Duration::from_secs(5)).await,
        "COMPLETED",
        "the new baseline reaches the waiting retry"
    );
}

/// A pacing change wakes no retry that waits out its backoff. On Postgres
/// the rate limit never moves the due time of a retry.
#[tokio::test(flavor = "multi_thread")]
async fn a_pacing_change_leaves_a_retry_in_its_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "rl_backoff_wf", 8).await;
    assert_ne!(
        state_after(&client, &exec, Duration::from_millis(1_000)).await,
        "COMPLETED",
        "the backoff holds the retry"
    );

    let set = post(
        &client,
        "/admin/rate-limits/rl_backoff/override",
        &json!({ "refill_rate": 1000.0, "burst": 1000.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(set.status, 200, "{set:?}");
    let baseline = post(
        &client,
        "/admin/rate-limits/rl_backoff",
        &json!({ "refill_rate": 1000.0, "burst": 1000.0 }),
    )
    .await;
    assert_eq!(baseline.status, 200, "{baseline:?}");
    let cleared = delete(&client, "/admin/rate-limits/rl_backoff/override").await;
    assert_eq!(cleared.status, 200, "{cleared:?}");
    assert_ne!(
        state_after(&client, &exec, Duration::from_millis(1_500)).await,
        "COMPLETED",
        "no pacing change cuts the backoff short"
    );
}

/// A rate-limited activity that only a serving process of a newer build
/// registers. The plugin of this test does not register it.
#[activity(rate_limit_rps = 0.5, rate_limit_burst = 2.0)]
async fn rl_far(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn rl_far_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&rl_far_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// An override of an activity that this process does not register is a
/// `404`, also when a task row of the file froze its bucket. Postgres reads
/// the registry of the API process, so both backends refuse it. Twin of
/// `pacing_override_integration::override_undeclared_rate_limit_activity_returns_404`.
#[tokio::test(flavor = "multi_thread")]
async fn an_override_of_an_activity_that_this_process_does_not_register_is_a_404() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut runtime =
            autumn_harvest_sqlite::SqliteRuntime::open(dir.path().join("app.harvest.db")).unwrap();
        runtime.register_workflow(&rl_far_wf_info());
        runtime.register_activity(&rl_far_info());
        let exec = runtime.start_workflow("rl_far_wf", json!(1)).unwrap();
        runtime.run_until_blocked(exec).await.unwrap();
    }
    let client = app(dir.path());
    let set = post(
        &client,
        "/admin/rate-limits/rl_far/override",
        &json!({ "refill_rate": 3.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(set.status, 404, "{set:?}");
    assert!(
        set.body
            .to_string()
            .contains("activity 'rl_far' is not registered"),
        "{set:?}"
    );
    let cleared = delete(&client, "/admin/rate-limits/rl_far/override").await;
    assert_eq!(cleared.status, 404, "{cleared:?}");
}
