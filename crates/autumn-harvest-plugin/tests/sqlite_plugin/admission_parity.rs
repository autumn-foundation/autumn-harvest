//! Workflow admission options on the SQLite start route and admin routes.
//!
//! A start that a debounce, a batch or a throttle holds answers `202`. A
//! quota refusal answers the flat Postgres `429` body. Each admin view and
//! the throttle override routes answer the Postgres body.

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[workflow(debounce(key = "input.k", window = "1h"))]
async fn adm_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(batch(key = "input.k", max_size = 2, max_wait = "1h"))]
async fn adm_batched(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(throttle(key = "input.k", rate = "1/h", burst = 1))]
async fn adm_throttled(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Waits for `go`, so it stays active.
#[workflow(quota(key = "input.tenant", max_active_executions = 1))]
async fn adm_capped(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

#[workflow(throttle(rate = "1/h", burst = 1))]
async fn adm_paced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Waits for `go`, so it stays active.
#[workflow(concurrency(key = "input.doc", limit = 2, on_conflict = "cancel_running"))]
async fn adm_editing(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

fn app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![
                    adm_debounced,
                    adm_batched,
                    adm_throttled,
                    adm_capped,
                    adm_paced,
                    adm_editing
                ])
                .api("/harvest"),
        )
        .build()
}

async fn start(client: &TestClient, name: &str, input: Value) -> (u16, Value) {
    let response = client
        .post(&format!("/harvest/workflows/{name}/start"))
        .json(&json!({ "input": input }))
        .send()
        .await;
    let status = response.status.as_u16();
    (status, response.json())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_debounced_start_answers_202_with_the_postgres_body() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (status, first) = start(&client, "adm_debounced", json!({ "k": "a" })).await;
    assert_eq!(status, 202, "{first}");
    assert_eq!(first["debounced"], true);
    assert_eq!(first["workflow_name"], "adm_debounced");
    assert_eq!(first["debounce_key"], "a");
    assert_eq!(first["pending_count"], 1);
    assert!(first["fire_at"].is_string(), "{first}");
    let (status, second) = start(&client, "adm_debounced", json!({ "k": "a" })).await;
    assert_eq!(status, 202);
    assert_eq!(second["pending_count"], 2);
    assert_eq!(second["workflow_id"], first["workflow_id"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_answers_202_until_it_is_full_then_201() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (status, held) = start(&client, "adm_batched", json!({ "k": "a", "n": 1 })).await;
    assert_eq!(status, 202, "{held}");
    assert_eq!(held["batched"], true);
    assert_eq!(held["flushed"], false);
    assert_eq!(held["batch_key"], "a");
    assert_eq!(held["max_size"], 2);
    let (status, flushed) = start(&client, "adm_batched", json!({ "k": "a", "n": 2 })).await;
    assert_eq!(status, 201, "{flushed}");
    assert_eq!(flushed["batched"], true);
    assert_eq!(flushed["flushed"], true);
    assert!(flushed["execution_id"].is_string(), "{flushed}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_throttled_start_answers_202_once_the_bucket_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (status, first) = start(&client, "adm_throttled", json!({ "k": "a" })).await;
    assert_eq!(status, 201, "the burst admits the first start: {first}");
    let (status, held) = start(&client, "adm_throttled", json!({ "k": "a" })).await;
    assert_eq!(status, 202, "{held}");
    assert_eq!(held["throttled"], true);
    assert_eq!(held["throttle_key"], "a");
    assert!(held["deferred_at"].is_string(), "{held}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quota_refusal_answers_the_flat_429_body() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (status, body) = start(&client, "adm_capped", json!({ "tenant": "t1" })).await;
    assert_eq!(status, 201, "{body}");
    let (status, body) = start(&client, "adm_capped", json!({ "tenant": "t1" })).await;
    assert_eq!(status, 429, "{body}");
    assert_eq!(
        body,
        json!({
            "error": "quota exceeded",
            "workflow_name": "adm_capped",
            "key": "t1",
            "resource": "active_executions",
            "limit": 1,
            "current": 1,
        })
    );
    let (status, _) = start(&client, "adm_capped", json!({ "tenant": "t2" })).await;
    assert_eq!(status, 201, "another key has its own quota");
}

async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(&format!("/harvest{path}")).send().await;
    (response.status.as_u16(), response.json())
}

/// The debounce and batch views list each held start. The Postgres twin of
/// the same name is in `admin_route_twins_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn the_debounce_and_batch_views_list_each_held_start() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    start(&client, "adm_debounced", json!({ "k": "a" })).await;
    start(&client, "adm_debounced", json!({ "k": "a" })).await;
    start(&client, "adm_batched", json!({ "k": "b" })).await;

    let (status, debounces) = get(&client, "/admin/debounce").await;
    assert_eq!(status, 200, "{debounces}");
    super::wire_contract::debounce_list_shape(&debounces);
    assert_eq!(debounces.as_array().unwrap().len(), 1, "{debounces}");
    let row = &debounces[0];
    assert_eq!(row["workflow_name"], "adm_debounced");
    assert_eq!(row["debounce_key"], "a");
    assert_eq!(row["pending_count"], 2);
    assert_eq!(
        (row["shard_id"].clone(), row["queue_name"].clone()),
        (json!(0), json!("default"))
    );
    for field in [
        "id",
        "effective_fire_at",
        "max_fire_at",
        "created_at",
        "updated_at",
    ] {
        assert!(row[field].is_string(), "{field}: {row}");
    }

    let (status, batches) = get(&client, "/batches/pending").await;
    assert_eq!(status, 200, "{batches}");
    super::wire_contract::pending_batch_list_shape(&batches);
    let row = &batches[0];
    assert_eq!(row["batch_key"], "b");
    assert_eq!(
        (row["current_size"].clone(), row["max_size"].clone()),
        (json!(1), json!(2))
    );
    assert!(row["fire_at"].is_string(), "{row}");
}

/// A held start names the queue of its admission, as the Postgres
/// `queue_name` column does. A start with no queue names `default`.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_start_names_the_queue_of_its_admission() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for (name, key) in [("adm_debounced", "q"), ("adm_batched", "q")] {
        let response = client
            .post(&format!("/harvest/workflows/{name}/start"))
            .json(&json!({ "input": { "k": key }, "queue": "bulk" }))
            .send()
            .await;
        assert_eq!(response.status.as_u16(), 202, "{name}");
    }
    start(&client, "adm_debounced", json!({ "k": "plain" })).await;

    let (_, debounces) = get(&client, "/admin/debounce").await;
    let queues: Vec<(Value, Value)> = debounces
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["debounce_key"].clone(), row["queue_name"].clone()))
        .collect();
    assert_eq!(
        queues,
        [
            (json!("plain"), json!("default")),
            (json!("q"), json!("bulk"))
        ],
        "{debounces}"
    );
    let (_, batches) = get(&client, "/batches/pending").await;
    assert_eq!(batches[0]["queue_name"], "bulk", "{batches}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_override_paces_the_held_start_and_the_views_show_it() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    assert_eq!(start(&client, "adm_paced", json!(1)).await.0, 201);
    assert_eq!(start(&client, "adm_paced", json!(2)).await.0, 202);

    let (status, backlog) = get(&client, "/admin/start-throttle").await;
    assert_eq!(status, 200, "{backlog}");
    let row = &backlog[0];
    assert_eq!(
        (row["workflow_name"].clone(), row["deferred_count"].clone()),
        (json!("adm_paced"), json!(1))
    );
    assert_eq!(row["declared_burst"], 1.0);
    assert_eq!(row["override_active"], false);
    let (status, before) = get(&client, "/admin/start-throttle/adm_paced/override").await;
    super::wire_contract::pacing_override_shape(&before);
    assert_eq!(
        (status, before["override_active"].clone()),
        (200, json!(false)),
        "{before}"
    );

    let response = client
        .post("/harvest/admin/start-throttle/adm_paced/override")
        .json(&json!({ "refill_per_sec": 20.0, "ttl_secs": 60 }))
        .send()
        .await;
    let set: Value = response.json();
    assert_eq!(response.status.as_u16(), 200, "{set}");
    assert_eq!(set["override_active"], true);
    assert_eq!(set["effective_refill_rate"], 20.0);
    assert_eq!(set["declared_refill_rate"], 1.0 / 3_600.0);
    assert!(set["expires_at"].is_string(), "{set}");

    let (_, after) = get(&client, "/admin/start-throttle/adm_paced/override").await;
    assert_eq!(after["override_active"], true, "{after}");
    super::wait_for(
        &client,
        "/harvest/workflows?workflow_name=adm_paced",
        |body| body.as_array().is_some_and(|runs| runs.len() == 2),
    )
    .await;

    let response = client
        .delete("/harvest/admin/start-throttle/adm_paced/override")
        .send()
        .await;
    let cleared: Value = response.json();
    assert_eq!(response.status.as_u16(), 200, "{cleared}");
    assert_eq!(cleared["override_active"], false);
    assert_eq!(cleared["override_refill_rate"], Value::Null);
    assert_eq!(cleared["effective_refill_rate"], 1.0 / 3_600.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_override_routes_answer_the_postgres_errors() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let post = |name: &'static str, body: Value| {
        let client = &client;
        async move {
            client
                .post(&format!("/harvest/admin/start-throttle/{name}/override"))
                .json(&body)
                .send()
                .await
                .status
                .as_u16()
        }
    };
    let pacing = json!({ "refill_per_sec": 1.0, "ttl_secs": 60 });

    assert_eq!(post("missing", pacing.clone()).await, 404);
    assert_eq!(post("adm_capped", pacing.clone()).await, 404);
    assert_eq!(post("adm_throttled", pacing.clone()).await, 409);
    assert_eq!(
        post("adm_paced", json!({ "refill_per_sec": 1.0, "ttl_secs": 0 })).await,
        400
    );
    assert_eq!(
        post("adm_paced", json!({ "burst": 0.5, "ttl_secs": 60 })).await,
        400
    );
    assert_eq!(post("adm_paced", json!({ "ttl_secs": 60 })).await, 400);
    assert_eq!(
        post("adm_paced", json!({ "rate": 1.0, "ttl_secs": 60 })).await,
        400
    );
    assert_eq!(
        get(&client, "/admin/start-throttle/adm_throttled/override")
            .await
            .0,
        409
    );
    let cleared = client
        .delete("/harvest/admin/start-throttle/adm_paced/override")
        .send()
        .await;
    let body: Value = cleared.json();
    assert_eq!(
        cleared.status.as_u16(),
        200,
        "a clear with no override is a no-op"
    );
    assert_eq!(body["override_active"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_concurrency_and_quota_views_count_the_open_runs() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    assert_eq!(
        start(&client, "adm_editing", json!({ "doc": "d1" }))
            .await
            .0,
        201
    );
    assert_eq!(
        start(&client, "adm_capped", json!({ "tenant": "t1" }))
            .await
            .0,
        201
    );

    let (status, groups) = get(&client, "/admin/concurrency").await;
    assert_eq!(status, 200, "{groups}");
    let group = &groups[0];
    assert_eq!(group["key"], "d1");
    assert_eq!(group["task_type"], "workflow");
    assert_eq!(
        (group["max_concurrent"].clone(), group["in_flight"].clone()),
        (json!(2), json!(1))
    );
    assert_eq!(group["pending"], 0);
    let strategy = &group["workflows"][0];
    assert_eq!(strategy["workflow_name"], "adm_editing");
    assert_eq!(strategy["on_conflict"], "cancel_running");
    assert_eq!(
        (
            strategy["code_limit"].clone(),
            strategy["effective_limit"].clone()
        ),
        (json!(2), json!(2))
    );

    let (status, quotas) = get(&client, "/admin/quotas").await;
    assert_eq!(status, 200, "{quotas}");
    assert_eq!(quotas["status"], "complete");
    assert_eq!(quotas["override_source"], "table");
    let row = &quotas["quotas"][0];
    assert_eq!(
        (row["workflow_name"].clone(), row["quota_key"].clone()),
        (json!("adm_capped"), json!("t1"))
    );
    assert_eq!(row["usage"]["active_executions"], 1);
    assert_eq!(row["limits"]["max_active_executions"], 1);
    assert_eq!(row["override"], Value::Null);
    assert_eq!(row["shards"][0]["shard_id"], 0);
    let types: Vec<&Value> = quotas["workflow_types"]
        .as_array()
        .unwrap()
        .iter()
        .collect();
    assert_eq!(types.len(), 1, "{quotas}");
    assert_eq!(types[0]["workflow_name"], "adm_capped");
}

/// Store a dead letter of `adm_capped` under the quota key `key`.
fn dead_letter(dir: &Path, key: &str) {
    rusqlite::Connection::open(dir.join("app.harvest.db"))
        .unwrap()
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at, owner, severity, workflow_name, \
                quota_key) \
             VALUES (?1, ?2, 'default', 'workflow', 'gone', NULL, '{}', 'capped', 1, 0, \
                     NULL, NULL, 'adm_capped', ?3)",
            rusqlite::params![
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string(),
                key,
            ],
        )
        .unwrap();
}

/// The quota view counts the dead letters of each key, as the Postgres list
/// does. A key with dead letters and no open run still has a row.
#[tokio::test(flavor = "multi_thread")]
async fn the_quota_view_counts_the_dead_letters_of_each_key() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    assert_eq!(
        start(&client, "adm_capped", json!({ "tenant": "t1" }))
            .await
            .0,
        201
    );
    dead_letter(dir.path(), "t1");
    dead_letter(dir.path(), "t1");
    dead_letter(dir.path(), "t9");

    let (status, quotas) = get(&client, "/admin/quotas").await;

    assert_eq!(status, 200, "{quotas}");
    let rows = quotas["quotas"].as_array().unwrap();
    let view: Vec<(Value, Value, Value, Value)> = rows
        .iter()
        .map(|row| {
            (
                row["quota_key"].clone(),
                row["usage"]["active_executions"].clone(),
                row["usage"]["dead_letters"].clone(),
                row["shards"][0]["dead_letters"].clone(),
            )
        })
        .collect();
    assert_eq!(
        view,
        [
            (json!("t1"), json!(1), json!(2), json!(2)),
            (json!("t9"), json!(0), json!(1), json!(1)),
        ],
        "{quotas}"
    );
}

/// A manual trigger takes a token, as on Postgres. With none free, the route
/// answers the `deferred` body and holds the run.
#[tokio::test(flavor = "multi_thread")]
async fn a_manual_trigger_answers_deferred_once_the_bucket_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let created = client
        .post("/harvest/admin/schedules/workflow")
        .json(
            &json!({ "workflow_name": "adm_paced", "schedule_expr": "interval:3600", "input": 1 }),
        )
        .send()
        .await;
    created.assert_status(201);
    let id = created.json::<Value>()["id"].as_str().unwrap().to_owned();
    let trigger = || async {
        let response = client
            .post(&format!("/harvest/admin/schedules/{id}/trigger"))
            .json(&json!({ "overlap_policy": "allow_all" }))
            .send()
            .await;
        response.assert_ok();
        response.json::<Value>()
    };

    assert_eq!(trigger().await["outcome"], "fired");
    let deferred = trigger().await;
    assert_eq!(deferred["outcome"], "deferred", "{deferred}");
    assert!(deferred.get("execution_id").is_none(), "{deferred}");
    let (status, backlog) = get(&client, "/admin/start-throttle").await;
    assert_eq!(status, 200, "{backlog}");
    assert_eq!(
        (
            backlog[0]["workflow_name"].clone(),
            backlog[0]["deferred_count"].clone()
        ),
        (json!("adm_paced"), json!(1)),
        "the backlog lists the held trigger"
    );
}
