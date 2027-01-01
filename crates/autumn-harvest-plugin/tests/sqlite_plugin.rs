//! `HarvestPlugin` on the SQLite backend, end to end (issue #2467).
//!
//! Each test boots a real app through `TestApp`, with the app database and
//! the Harvest file in a temp directory. No Postgres and no Docker run.
//!
//! Run it with `cargo test -p autumn-harvest-plugin --features
//! sqlite,oidc,mcp,webhooks,connectors --test sqlite_plugin`. Without `oidc`,
//! the OIDC checks do not run. Without the trigger features, the MCP, webhook
//! and connector checks do not run (issue #2471).

#![cfg(feature = "sqlite")]
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{HarvestSqlite, StartOptions};
use autumn_web::AppState;
use autumn_web::config::AutumnConfig;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[path = "support/wire_contract.rs"]
mod wire_contract;

#[path = "sqlite_plugin/wire_parity.rs"]
mod wire_parity;

#[path = "sqlite_plugin/read_parity.rs"]
mod read_parity;

#[path = "sqlite_plugin/summary_parity.rs"]
mod summary_parity;

#[path = "support/token_contract.rs"]
mod token_contract;

#[path = "support/role_contract.rs"]
mod role_contract;

#[cfg(feature = "oidc")]
#[path = "support/oidc_contract.rs"]
mod oidc_contract;

#[path = "sqlite_plugin/auth_parity.rs"]
mod auth_parity;

#[path = "sqlite_plugin/ops_parity.rs"]
mod ops_parity;

#[cfg(all(feature = "mcp", feature = "webhooks", feature = "connectors"))]
#[path = "sqlite_plugin/trigger_parity.rs"]
mod trigger_parity;

#[cfg(all(feature = "mcp", feature = "webhooks", feature = "connectors"))]
#[path = "sqlite_plugin/queue_parity.rs"]
mod queue_parity;

#[path = "sqlite_plugin/outbox.rs"]
mod outbox;

#[path = "sqlite_plugin/dag_parity.rs"]
mod dag_parity;

#[path = "support/start_walk.rs"]
mod start_walk;

#[path = "sqlite_plugin/reserved_parity.rs"]
mod reserved_parity;

#[path = "sqlite_plugin/admission_parity.rs"]
mod admission_parity;

#[path = "sqlite_plugin/route_parity.rs"]
mod route_parity;

#[path = "sqlite_plugin/builtin_undo.rs"]
mod builtin_undo;

#[path = "sqlite_plugin/pause_parity.rs"]
mod pause_parity;

#[path = "sqlite_plugin/reset_parity.rs"]
mod reset_parity;

#[path = "sqlite_plugin/fork_rerun_parity.rs"]
mod fork_rerun_parity;

#[path = "sqlite_plugin/schedule_routes_parity.rs"]
mod schedule_routes_parity;

#[path = "sqlite_plugin/circuit_rate_parity.rs"]
mod circuit_rate_parity;

#[path = "sqlite_plugin/activity_ops_parity.rs"]
mod activity_ops_parity;

#[path = "sqlite_plugin/handler_parity.rs"]
mod handler_parity;

#[path = "sqlite_plugin/gate_parity.rs"]
mod gate_parity;

#[path = "sqlite_plugin/triage_parity.rs"]
mod triage_parity;

#[path = "sqlite_plugin/admin_read_parity.rs"]
mod admin_read_parity;

#[path = "sqlite_plugin/version_read_parity.rs"]
mod version_read_parity;

#[path = "sqlite_plugin/payload_codec_parity.rs"]
mod payload_codec_parity;

#[path = "sqlite_plugin/erase_parity.rs"]
mod erase_parity;

#[path = "sqlite_plugin/codec_rotation_parity.rs"]
mod codec_rotation_parity;

#[path = "sqlite_plugin/observability_parity.rs"]
mod observability_parity;

#[path = "sqlite_plugin/tenant_parity.rs"]
mod tenant_parity;

#[path = "sqlite_plugin/audit_parity.rs"]
mod audit_parity;

#[path = "sqlite_plugin/audit_export_parity.rs"]
mod audit_export_parity;

#[path = "sqlite_plugin/agent_routes_parity.rs"]
mod agent_routes_parity;

#[path = "sqlite_plugin/dlq_parity.rs"]
mod dlq_parity;

#[path = "sqlite_plugin/tls_policy_parity.rs"]
mod tls_policy_parity;

#[path = "sqlite_plugin/replay_canary_parity.rs"]
mod replay_canary_parity;

#[path = "sqlite_plugin/status_parity.rs"]
mod status_parity;

#[path = "sqlite_plugin/canary_parity.rs"]
mod canary_parity;

#[path = "sqlite_plugin/history_export_parity.rs"]
mod history_export_parity;

#[path = "sqlite_plugin/context_headers_parity.rs"]
mod context_headers_parity;
#[path = "sqlite_plugin/stalled_parity.rs"]
mod stalled_parity;

#[path = "sqlite_plugin/replay_sample_parity.rs"]
mod replay_sample_parity;

#[path = "sqlite_plugin/archived_history_parity.rs"]
mod archived_history_parity;

#[path = "sqlite_plugin/ui_parity.rs"]
mod ui_parity;

#[path = "sqlite_plugin/run_defaults_parity.rs"]
mod run_defaults_parity;

#[path = "sqlite_plugin/activity_defaults_parity.rs"]
mod activity_defaults_parity;

#[path = "sqlite_plugin/stream_parity.rs"]
mod stream_parity;

#[path = "sqlite_plugin/completion_trigger_parity.rs"]
mod completion_trigger_parity;

#[path = "sqlite_plugin/completion_callback_parity.rs"]
mod completion_callback_parity;

#[path = "sqlite_plugin/diagnose_parity.rs"]
mod diagnose_parity;

#[path = "sqlite_plugin/workers_parity.rs"]
mod workers_parity;

#[path = "sqlite_plugin/shard_health_parity.rs"]
mod shard_health_parity;

#[path = "sqlite_plugin/nd_block_parity.rs"]
mod nd_block_parity;

#[path = "sqlite_plugin/list_filter_parity.rs"]
mod list_filter_parity;

#[path = "sqlite_plugin/queue_admin_parity.rs"]
mod queue_admin_parity;

#[path = "sqlite_plugin/eligibility_parity.rs"]
mod eligibility_parity;

#[path = "sqlite_plugin/build_routing_parity.rs"]
mod build_routing_parity;

#[path = "sqlite_plugin/load_shed_parity.rs"]
mod load_shed_parity;

#[path = "sqlite_plugin/ramp_guard_parity.rs"]
mod ramp_guard_parity;

#[path = "sqlite_plugin/start_idempotency_parity.rs"]
mod start_idempotency_parity;

/// A value given to `HarvestPlugin::state`. The activity reads it back.
#[derive(Debug)]
struct Prefix(&'static str);

#[activity]
async fn shout(ctx: &ActivityContext, name: String) -> Result<String, String> {
    let prefix = ctx.state::<Prefix>().map_or("", |prefix| prefix.0);
    // The plugin adds `AppState`, as on Postgres, so an activity can reach
    // the app's pool or fleet without a global.
    let app = ctx.state::<AppState>().is_some();
    Ok(format!("{prefix}{} app={app}", name.to_uppercase()))
}

#[workflow]
async fn greet(ctx: &WorkflowContext, name: String) -> Result<Value, String> {
    ctx.register_query("stage", || json!("registered"));
    let shouted: String = ctx
        .execute_activity(&shout_info(), name)
        .await
        .map_err(|error| error.to_string())?;
    let go = ctx
        .wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({ "shouted": shouted, "go": go }))
}

fn config(dir: &Path) -> AutumnConfig {
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", dir.join("app.db").display()));
    config
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![greet])
        .activities(activities![shout])
        .state(Prefix("hi "))
        .api("/harvest")
}

fn app(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

/// Poll the run until it is `COMPLETED`, and return its `execution`.
async fn wait_completed(client: &TestClient, exec: &str) -> Value {
    let body = wait_for(client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await;
    body["execution"].clone()
}

/// Poll `path` until `done` accepts the body, or fail after 10 s.
async fn wait_for(client: &TestClient, path: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let response = client.get(path).send().await;
        if response.status.is_success() {
            let body: Value = response.json();
            if done(&body) {
                return body;
            }
        }
        assert!(Instant::now() < deadline, "timed out waiting on {path}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn start(client: &TestClient, body: &Value) -> String {
    let response = client
        .post("/harvest/workflows/greet/start")
        .json(body)
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().unwrap().to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workflow_runs_end_to_end_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let health = client.get("/harvest/health").send().await;
    health.assert_ok();
    let health: Value = health.json();
    assert_eq!(health["backend"], "sqlite");
    assert!(
        dir.path().join("app.harvest.db").exists(),
        "the Harvest file sits next to the app database"
    );

    let exec = start(&client, &json!({ "input": "bee", "workflow_id": "w-1" })).await;

    // The query answers once the run has started and registered it.
    let stage = wait_for(
        &client,
        &format!("/harvest/workflows/{exec}/query/stage"),
        |_| true,
    )
    .await;
    assert_eq!(stage, json!("registered"));

    let signal = client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .header("Idempotency-Key", "go-1")
        .json(&json!({ "ok": true }))
        .send()
        .await;
    signal.assert_status(202);
    let signal: Value = signal.json();
    assert_eq!(signal["signal_delivered"], true);
    // The same key again is not delivered twice.
    let again = client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .header("Idempotency-Key", "go-1")
        .json(&json!({ "ok": true }))
        .send()
        .await;
    let again: Value = again.json();
    assert_eq!(again["signal_delivered"], false);

    let result = wait_completed(&client, &exec).await;
    assert_eq!(result["output"]["shouted"], "hi BEE app=true");
    assert_eq!(result["output"]["go"], json!({ "ok": true }));

    let detail: Value = client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await
        .json();
    assert_eq!(detail["execution"]["workflow_id"], "w-1");
    assert_eq!(detail["execution"]["input"], "bee");

    let by_id: Value = client
        .get("/harvest/workflows/by-id/greet/w-1")
        .send()
        .await
        .json();
    assert_eq!(by_id["execution"]["id"], exec);

    let list: Value = client
        .get("/harvest/workflows?workflow_name=greet&state=COMPLETED")
        .send()
        .await
        .json();
    assert_eq!(list.as_array().map(Vec::len), Some(1));

    let history: Value = client
        .get(&format!("/harvest/workflows/{exec}/history"))
        .send()
        .await
        .json();
    let types: Vec<&str> = history["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["type"].as_str())
        .collect();
    assert_eq!(types.first(), Some(&"WorkflowStarted"));
    assert_eq!(types.last(), Some(&"WorkflowCompleted"));

    let registered: Value = client
        .get("/harvest/workflows/registered")
        .send()
        .await
        .json();
    // The Postgres record: the schema fields are null when absent.
    assert_eq!(registered.as_array().map(Vec::len), Some(1));
    assert_eq!(registered[0]["name"], "greet");
    assert_eq!(registered[0]["input_schema"], Value::Null);
}

/// The bodies of `pair_up` that are in flight, and the most seen at once.
#[derive(Default)]
struct Pair {
    most: std::sync::atomic::AtomicUsize,
    now: std::sync::atomic::AtomicUsize,
}

/// Waits up to 2 s for a second body, then reports whether one came.
#[activity]
async fn pair_up(ctx: &ActivityContext, _n: i64) -> Result<bool, String> {
    use std::sync::atomic::Ordering::SeqCst;
    let pair = ctx.state::<Pair>().ok_or("no pair state")?;
    let now = pair.now.fetch_add(1, SeqCst) + 1;
    pair.most.fetch_max(now, SeqCst);
    let end = Instant::now() + Duration::from_secs(2);
    while pair.most.load(SeqCst) < 2 && Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    pair.now.fetch_sub(1, SeqCst);
    Ok(pair.most.load(SeqCst) >= 2)
}

/// Runs `pair_up` twice at once.
#[workflow]
async fn both_at_once(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let (a, b) = tokio::join!(
        ctx.execute_activity_raw("pair_up", json!(1), "default"),
        ctx.execute_activity_raw("pair_up", json!(2), "default"),
    );
    Ok(json!([
        a.map_err(|error| error.to_string())?,
        b.map_err(|error| error.to_string())?
    ]))
}

/// The driver honors `WorkerConfig::max_concurrent_activities`, as the
/// Postgres worker does. So the default runs a fan-out at once, and 1 runs
/// its bodies one by one.
#[tokio::test(flavor = "multi_thread")]
async fn the_driver_runs_as_many_bodies_as_the_worker_config_allows() {
    for (cap, met) in [(None, true), (Some(1), false)] {
        let dir = tempfile::tempdir().unwrap();
        let mut worker = autumn_harvest::builder::WorkerConfig::default();
        if let Some(cap) = cap {
            worker.max_concurrent_activities = cap;
        }
        let client = TestApp::new()
            .config(config(dir.path()))
            .profile("dev")
            .plugin(
                HarvestPlugin::new()
                    .workflows(workflows![both_at_once])
                    .activities(activities![pair_up])
                    .state(Pair::default())
                    .worker(worker)
                    .api("/harvest"),
            )
            .build();
        let started = client
            .post("/harvest/workflows/both_at_once/start")
            .json(&json!({ "input": null }))
            .send()
            .await;
        started.assert_status(201);
        let started: Value = started.json();
        let exec = started["execution_id"].as_str().unwrap();
        let ended = wait_completed(&client, exec).await;
        assert_eq!(ended["output"], json!([met, met]), "cap {cap:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unported_route_answers_501_and_names_the_epic() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    // The plugin serves each route of the Postgres router. A path that no
    // backend serves reaches the catch-all.
    let response = client.get("/harvest/admin/no-such-route").send().await;
    response.assert_status(501);
    response.assert_body_contains("issues/2466");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsupported_start_option_is_a_400_not_a_silent_drop() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let response = client
        .post("/harvest/workflows/greet/start")
        .json(&json!({ "input": "bee", "start_at": "2030-01-01T00:00:00Z" }))
        .send()
        .await;
    response.assert_status(400);
    response.assert_body_contains("start_at");

    let runs: Value = client.get("/harvest/workflows").send().await.json();
    assert_eq!(runs, json!([]), "a refused start writes nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_mutation_outside_dev_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    // `test` is not `dev`, so the #1802 gate is closed. `prod` would also
    // check the `Host` header, which this test does not exercise.
    let client = app(dir.path(), "test");
    let response = client
        .post("/harvest/workflows/greet/start")
        .json(&json!({ "input": "bee" }))
        .send()
        .await;
    response.assert_status(401);
    // A read is not a mutation, so it passes the gate.
    client.get("/harvest/workflows").send().await.assert_ok();
}

#[tokio::test(flavor = "multi_thread")]
async fn app_code_gets_the_handle_from_the_app_state() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let started = handle
        .start(
            "greet",
            json!("ant"),
            StartOptions::new().workflow_id("w-app"),
        )
        .await
        .unwrap();
    assert!(started.created);
    handle
        .signal_by_workflow_id("greet", "w-app", "go", json!(1), None)
        .await
        .unwrap();
    let result = wait_completed(&client, &started.exec_id.to_string()).await;
    assert_eq!(result["output"]["shouted"], "hi ANT app=true");
}

/// A workflow duration past the range of a Postgres interval fails the
/// SQLite build, as `try_build` fails it on Postgres.
#[test]
fn an_out_of_range_chain_timeout_fails_the_build() {
    let dir = tempfile::tempdir().unwrap();
    let mut info = greet_info();
    info.chain_execution_timeout = Some(Duration::MAX);
    let built = std::panic::catch_unwind(|| {
        TestApp::new()
            .config(config(dir.path()))
            .plugin(plugin().workflows(vec![info]))
    });
    let payload = built.err().expect("the build refuses the duration");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();
    assert!(message.contains("chain_execution_timeout"), "{message}");
    assert!(message.contains("greet"), "{message}");
}

/// The SQLite driver holds a cost-deferrable activity while the autumn cost
/// signal is high, as the Postgres worker does (autumn#1720). The run waits
/// with its task `PENDING`. When the signal falls, the next pass runs it.
#[tokio::test(flavor = "multi_thread")]
async fn a_cost_deferrable_activity_waits_for_the_signal_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let signal = autumn_web::cost::CostSignal::new(Some(400.0));
    signal.set(520.0);
    let app_signal = signal.clone();
    let client = TestApp::new()
        .config(config(dir.path()))
        .profile("dev")
        .state_initializer(move |state| state.insert_extension(app_signal))
        .plugin(
            plugin()
                .cost_deferrable_activities(["shout"])
                .cost_hold_recheck(Duration::from_secs(1)),
        )
        .build();
    let exec = start(&client, &json!({ "input": "elk", "workflow_id": "w-cost" })).await;
    let history = format!("/harvest/workflows/{exec}/history");
    wait_for(&client, &history, |body| {
        body["events"]
            .as_array()
            .is_some_and(|events| events.iter().any(|e| e["type"] == "ActivityScheduled"))
    })
    .await;
    // Many passes run while the signal stays high. None of them runs the
    // held activity.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let body: Value = client.get(&history).send().await.json();
    assert!(
        !body["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["type"] == "ActivityCompleted"),
        "a held activity must not run: {body}"
    );
    let detail: Value = client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await
        .json();
    assert_eq!(detail["execution"]["state"], "RUNNING");

    // The signal falls. The recheck wakes the driver, and the run moves on.
    signal.set(250.0);
    wait_for(&client, &history, |body| {
        body["events"]
            .as_array()
            .is_some_and(|events| events.iter().any(|e| e["type"] == "ActivityCompleted"))
    })
    .await;
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    handle
        .signal_by_workflow_id("greet", "w-cost", "go", json!(1), None)
        .await
        .unwrap();
    let result = wait_completed(&client, &exec).await;
    assert_eq!(result["output"]["shouted"], "hi ELK app=true");
}

/// Runs inline in its workflow task, so no cost hold can defer it.
#[activity(local = true)]
async fn tally(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// A local activity runs inline in its workflow task, so a hold cannot
/// defer it. The SQLite build refuses it, as `try_build` does on Postgres.
#[test]
fn a_cost_hold_on_a_local_activity_fails_the_build() {
    let dir = tempfile::tempdir().unwrap();
    let built = std::panic::catch_unwind(|| {
        TestApp::new().config(config(dir.path())).plugin(
            plugin()
                .activities(activities![tally])
                .cost_deferrable_activities(["tally"]),
        )
    });
    let payload = built.err().expect("the build refuses the hold");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();
    assert!(message.contains("local activity 'tally'"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_resumes_the_run_from_the_harvest_file() {
    let dir = tempfile::tempdir().unwrap();
    let exec = {
        let client = app(dir.path(), "dev");
        let exec = start(
            &client,
            &json!({ "input": "wasp", "workflow_id": "w-restart" }),
        )
        .await;
        // Wait until the run is parked on the signal, past its activity.
        wait_for(
            &client,
            &format!("/harvest/workflows/{exec}/history"),
            |body| {
                body["events"].as_array().is_some_and(|events| {
                    events
                        .iter()
                        .any(|event| event["type"] == "ActivityCompleted")
                })
            },
        )
        .await;
        // `TestApp` runs no shutdown hook, so stop the driver as the hook
        // would. It returns once the writer lock is free.
        let handle = client.state().extension::<HarvestSqlite>().unwrap();
        handle.shutdown().await.unwrap();
        assert!(matches!(
            handle
                .start("greet", json!("late"), StartOptions::default())
                .await,
            Err(autumn_harvest_plugin::sqlite::HarvestSqliteError::Stopped)
        ));
        exec
    };

    // The lock is free, so a second runtime can open the file.
    let harvest_file = dir.path().join("app.harvest.db");
    drop(autumn_harvest_sqlite::SqliteRuntime::open(&harvest_file).expect("the lock is free"));

    let client = app(dir.path(), "dev");
    client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&json!("after restart"))
        .send()
        .await
        .assert_status(202);
    let result = wait_completed(&client, &exec).await;
    assert_eq!(result["output"]["shouted"], "hi WASP app=true");
    assert_eq!(result["output"]["go"], "after restart");
}

#[tokio::test(flavor = "multi_thread")]
async fn sqlite_path_places_the_file_for_an_in_memory_app_database() {
    let dir = tempfile::tempdir().unwrap();
    let harvest_file = dir.path().join("custom.harvest.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some("sqlite::memory:".to_owned());
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .plugin(plugin().sqlite_path(&harvest_file))
        .build();
    let health: Value = client.get("/harvest/health").send().await.json();
    assert_eq!(health["path"], harvest_file.display().to_string());
    assert!(harvest_file.exists());
}

/// A string schema for `greet`, as `#[workflow(input_schema = ..)]` gives.
fn string_schema() -> Value {
    json!({ "type": "string" })
}

#[tokio::test(flavor = "multi_thread")]
async fn an_input_that_breaks_the_schema_is_refused_before_it_starts() {
    let dir = tempfile::tempdir().unwrap();
    let mut info = greet_info();
    info.input_schema = Some(string_schema);
    let client = TestApp::new()
        .config(config(dir.path()))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(vec![info])
                .activities(activities![shout])
                .api("/harvest"),
        )
        .build();

    let response = client
        .post("/harvest/workflows/greet/start")
        .json(&json!({ "input": 42 }))
        .send()
        .await;
    response.assert_status(400);
    let body: Value = response.json();
    assert_eq!(body["error"], "input validation failed");
    assert!(body["violations"].as_array().is_some_and(|v| !v.is_empty()));

    let response = client
        .post("/harvest/workflows/greet/signal-with-start")
        .json(&json!({
            "workflow_id": "w-schema",
            "start_input": 42,
            "signal_name": "go",
        }))
        .send()
        .await;
    response.assert_status(400);

    // App code gets the same refusal from the handle.
    let handle = client.state().extension::<HarvestSqlite>().unwrap();
    assert!(matches!(
        handle.start("greet", json!(42), StartOptions::new()).await,
        Err(autumn_harvest_plugin::sqlite::HarvestSqliteError::InvalidInput(_))
    ));

    let runs: Value = client.get("/harvest/workflows").send().await.json();
    assert_eq!(runs, json!([]), "a refused start writes nothing");
    start(&client, &json!({ "input": "bee", "workflow_id": "w-ok" })).await;

    // An attach discards the start input, so it needs none, as on Postgres.
    let attached = client
        .post("/harvest/workflows/greet/signal-with-start")
        .json(&json!({ "workflow_id": "w-ok", "signal_name": "go" }))
        .send()
        .await;
    attached.assert_ok();
    let attached: Value = attached.json();
    assert_eq!(attached["started_fresh"], false);
    assert_eq!(attached["signal_delivered"], true);
}

/// An object schema for the `go` signal of `greet`.
fn object_schema() -> Value {
    json!({ "type": "object" })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signal_that_breaks_its_schema_is_refused_before_it_is_staged() {
    let dir = tempfile::tempdir().unwrap();
    let go = autumn_harvest::SignalHandlerInfo {
        name: "go",
        workflow: "greet",
        module: module_path!(),
        arg_type_hint: "serde_json::Value",
        description: None,
        arg_schema: Some(object_schema),
    };
    let client = TestApp::new()
        .config(config(dir.path()))
        .profile("dev")
        .plugin(plugin().signals(vec![go]))
        .build();
    let exec = start(&client, &json!({ "input": "bee", "workflow_id": "w-sig" })).await;

    let refused = [
        client
            .post(&format!("/harvest/workflows/{exec}/signal/go"))
            .json(&json!(42))
            .send()
            .await,
        client
            .post("/harvest/workflows/by-id/greet/w-sig/signal/go")
            .json(&json!(42))
            .send()
            .await,
        client
            .post("/harvest/workflows/greet/signal-with-start")
            .json(&json!({
                "workflow_id": "w-sig",
                "start_input": "bee",
                "signal_name": "go",
                "signal_payload": 42,
            }))
            .send()
            .await,
    ];
    for response in refused {
        response.assert_status(400);
        let body: Value = response.json();
        assert_eq!(body["error"], "signal payload validation failed");
    }
    let handle = client.state().extension::<HarvestSqlite>().unwrap();
    assert!(matches!(
        handle
            .signal(exec.parse().unwrap(), "go", json!(42), None)
            .await,
        Err(autumn_harvest_plugin::sqlite::HarvestSqliteError::InvalidSignal(_))
    ));

    // A payload that passes reaches the run, which then completes.
    client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&json!({ "ok": true }))
        .send()
        .await
        .assert_status(202);
    let result = wait_completed(&client, &exec).await;
    assert_eq!(result["output"]["go"], json!({ "ok": true }));
}

/// Tenant routes need `sqlite_per_tenant` (issue #2472). Without it they are
/// a `404` that names the option, never an empty `200`.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_route_without_per_tenant_is_a_404() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let response = client.get("/harvest/tenants/acme/workflows").send().await;
    response.assert_status(404);
    assert!(response.text().contains("sqlite_per_tenant"));
}

#[path = "sqlite_plugin/shard_identity_parity.rs"]
mod shard_identity_parity;
