//! Slot mode: the runs of one app spread over the slot files of a named
//! SQLite fleet.
//!
//! `HarvestPlugin::sqlite_slots(n)` gives the app `n` Harvest files, one for
//! each slot of the fleet `harvest`. A start lands on the slot that the shard
//! router picks, as a Postgres start lands on its shard. Each id encodes its
//! slot, so a route reaches the file of a run with no scan. A by-id route
//! fans out over the slots. Each test boots a real app on a temp directory.
//! No Postgres and no Docker run.
//!
//! ```bash
//! cargo test -p autumn-harvest-plugin --features sqlite --test sqlite_plugin_slots
//! ```

#![cfg(feature = "sqlite")]
// The `#[workflow]` and `#[activity]` macros need an `async fn`. The
// activity macro reads an unused, underscore-named input.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::shard_rules::fleet_slot_shards;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::ShardId;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{
    ExecutionFilter, HarvestFleet, HarvestSqlite, HarvestTenant, StartOptions, tenant_harvest_file,
};
use autumn_harvest_plugin::tenant::VerifiedTenant;
use autumn_harvest_sqlite::SqliteReader;
use autumn_web::config::{AutumnConfig, DatabaseConfig};
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[path = "sqlite_plugin_slots/shard_read_parity.rs"]
mod shard_read_parity;

#[path = "sqlite_plugin_slots/codec_key_parity.rs"]
mod codec_key_parity;

#[path = "sqlite_plugin_slots/delivery.rs"]
mod delivery;

#[path = "sqlite_plugin_slots/relay_codec_parity.rs"]
mod relay_codec_parity;

#[path = "sqlite_plugin_slots/dlq_parity.rs"]
mod dlq_parity;

#[path = "sqlite_plugin_slots/workers_parity.rs"]
mod workers_parity;

#[path = "sqlite_plugin_slots/list_filter_parity.rs"]
mod list_filter_parity;

#[path = "sqlite_plugin_slots/status_parity.rs"]
mod status_parity;

#[path = "sqlite_plugin_slots/children.rs"]
mod children;

#[path = "sqlite_plugin_slots/child_refusal.rs"]
mod child_refusal;

#[path = "sqlite_plugin_slots/external_token_parity.rs"]
mod external_token_parity;

#[path = "sqlite_plugin_slots/admin_write_parity.rs"]
mod admin_write_parity;

#[path = "sqlite_plugin_slots/ui_parity.rs"]
mod ui_parity;

#[path = "sqlite_plugin_slots/gate_parity.rs"]
mod gate_parity;

#[path = "sqlite_plugin_slots/fairness_parity.rs"]
mod fairness_parity;

#[path = "sqlite_plugin_slots/circuit_parity.rs"]
mod circuit_parity;

#[path = "sqlite_plugin_slots/fanout_failure_parity.rs"]
mod fanout_failure_parity;

#[path = "sqlite_plugin_slots/queue_market_parity.rs"]
mod queue_market_parity;

#[path = "sqlite_plugin_slots/trigger_fanout_parity.rs"]
mod trigger_fanout_parity;

#[path = "sqlite_plugin_slots/change_stream_parity.rs"]
mod change_stream_parity;

#[path = "sqlite_plugin_slots/lineage_parity.rs"]
mod lineage_parity;

#[path = "sqlite_plugin_slots/schedule_fanout_parity.rs"]
mod schedule_fanout_parity;

#[path = "sqlite_plugin_slots/ramp_guard_parity.rs"]
mod ramp_guard_parity;

#[path = "sqlite_plugin_slots/owner_read_parity.rs"]
mod owner_read_parity;

#[path = "sqlite_plugin_slots/start_batch_parity.rs"]
mod start_batch_parity;

#[path = "sqlite_plugin_slots/canary_parity.rs"]
mod canary_parity;

#[path = "sqlite_plugin_slots/preflight_parity.rs"]
mod preflight_parity;

#[path = "sqlite_plugin_slots/replay_sample_parity.rs"]
mod replay_sample_parity;

#[path = "support/wire_contract.rs"]
mod wire_contract;

#[path = "support/change_stream.rs"]
mod change_stream;

/// Names the slot whose driver runs it.
/// Capped at 2 under its own key. No test runs it.
#[activity(max_concurrent = 2)]
async fn slot_capped(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[activity]
async fn whereami(_ctx: &ActivityContext, _input: Value) -> Result<String, String> {
    Ok(HarvestTenant::current().map_or_else(|| "control".to_owned(), |key| key.name()))
}

/// Set by a test to release each `held` run.
static RELEASED: AtomicBool = AtomicBool::new(false);

/// Sets [`RELEASED`] when it drops.
struct Release;

impl Drop for Release {
    fn drop(&mut self) {
        RELEASED.store(true, Ordering::Release);
    }
}

/// Waits until a test sets [`RELEASED`].
#[activity]
async fn hold(_ctx: &ActivityContext, _input: Value) -> Result<(), String> {
    while !RELEASED.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

#[workflow]
async fn slot_flow(ctx: &WorkflowContext, wait: bool) -> Result<Value, String> {
    let at: String = ctx
        .execute_activity(&whereami_info(), json!(null))
        .await
        .map_err(|error| error.to_string())?;
    if wait {
        ctx.wait_for_signal("go")
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(json!({ "at": at }))
}

/// Holds its slot driver inside one activity until the test releases it.
#[workflow]
async fn held(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.execute_activity(&hold_info(), json!(null))
        .await
        .map_err(|error| error.to_string())
}

/// Sleeps on a durable timer of `secs` seconds.
#[workflow]
async fn napper(ctx: &WorkflowContext, secs: u64) -> Result<(), String> {
    ctx.timer("nap", secs).await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Continues as `slot_flow` under its own workflow id. The successor waits
/// for its signal.
#[workflow]
async fn into_slot_flow(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.continue_as_new_as_type("slot_flow", json!(true))
        .await
        .map_err(|error| error.to_string())
}

/// Adds one to its argument. An update-with-start runs it.
#[update(workflow = "slot_flow")]
async fn poke(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

/// A debounced type. A held start of it fires on the slot of its key.
#[workflow(debounce(key = "input.k", window = "1s"))]
async fn slot_debounced(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// A debounced type with a long window, so its held start stays held
/// while a test reads it.
#[workflow(debounce(key = "input.k", window = "1h"))]
async fn slot_debounced_long(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The one step of [`slot_dag`].
#[activity]
async fn slot_step(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!(1))
}

/// A DAG of one step. Each run lands on its home slot.
#[dag]
fn slot_dag(dag: &mut DagBuilder) {
    let _step = dag.activity(slot_step);
}

/// Waits for `go`. [`slot_email_with_schema`] gives it an input schema.
#[workflow]
async fn slot_email(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// [`slot_email`] with an input schema that requires an `email` field.
fn slot_email_with_schema() -> WorkflowInfo {
    WorkflowInfo {
        input_schema: Some(|| json!({ "type": "object", "required": ["email"] })),
        ..slot_email_info()
    }
}

/// The shadow workflow of [`slot_dag`], for the core replayer.
fn slot_dag_workflow_info() -> WorkflowInfo {
    __autumn_dag_info_slot_dag()
        .as_workflow_info()
        .expect("the DAG builds")
}

fn plugin(shard_count: u32, harvest_file: &Path) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![
            slot_flow,
            held,
            napper,
            slot_debounced,
            slot_debounced_long,
            into_slot_flow
        ])
        .workflows(delivery::workflows())
        .workflows(list_filter_parity::workflows())
        .workflows(dlq_parity::workflows())
        .workflows(workers_parity::workflows())
        .workflows(children::workflows())
        .workflows(lineage_parity::workflows())
        .workflows(external_token_parity::workflows())
        .workflows(admin_write_parity::workflows())
        .workflows(circuit_parity::workflows())
        .workflows(trigger_fanout_parity::workflows())
        .workflows(vec![slot_email_with_schema()])
        .activities(activities![whereami, hold, slot_step, slot_capped])
        .activities(workers_parity::activities())
        .activities(admin_write_parity::activities())
        .activities(circuit_parity::activities())
        .updates(updates![poke])
        .dags(dags![slot_dag])
        .sqlite_slots(shard_count)
        .sqlite_path(harvest_file)
        .api("/harvest")
}

fn control_pool(
    path: &Path,
) -> diesel_async::pooled_connection::deadpool::Pool<autumn_web::db::RuntimeConnection> {
    autumn_web::db::create_pool(&DatabaseConfig {
        url: Some(format!("sqlite://{}", path.display())),
        ..DatabaseConfig::default()
    })
    .expect("control pool")
    .expect("a url gives a pool")
}

/// One app of a slot-mode deployment.
struct Host {
    client: TestClient,
    /// The control Harvest file of this host.
    control: PathBuf,
}

impl Host {
    fn harvest(&self) -> HarvestFleet {
        (*self
            .client
            .state()
            .extension::<HarvestFleet>()
            .expect("slot mode installs HarvestFleet"))
        .clone()
    }

    fn control_harvest(&self) -> HarvestSqlite {
        (*self
            .client
            .state()
            .extension::<HarvestSqlite>()
            .expect("the control Harvest"))
        .clone()
    }

    /// The Harvest file of `slot`.
    fn slot_file(&self, slot: ShardId) -> PathBuf {
        let key = FleetDbKey::slot(u16::try_from(slot.as_i32()).unwrap()).unwrap();
        tenant_harvest_file(&self.harvest().database_fleet().path_of(&key))
    }

    /// Close every open slot file. The fleet stays up, so a later request
    /// opens a slot again.
    async fn close_open(&self) {
        let fleet = self.harvest().database_fleet().clone();
        for key in fleet.open_keys() {
            fleet.close(&key).await;
        }
    }

    /// Close every slot file and stop the fleet, at the end of a test.
    async fn close_all(&self) {
        self.harvest().database_fleet().close_all().await;
    }
}

/// Boot a host with `shard_count` slots on the control database `control`.
/// `ownership` names the owner and its slot range, when the deployment has
/// slot owners.
fn boot(dir: &Path, name: &str, shard_count: u32, ownership: Option<(&str, &str)>) -> Host {
    let control = dir.join(format!("{name}.harvest.db"));
    boot_with(
        dir,
        name,
        plugin(shard_count, &control),
        ownership,
        |_config| {},
    )
}

/// Boot a host of `plugin` on the control database of `dir`. `adjust`
/// changes the app config first.
fn boot_with(
    dir: &Path,
    name: &str,
    plugin: HarvestPlugin,
    ownership: Option<(&str, &str)>,
    adjust: impl FnOnce(&mut AutumnConfig),
) -> Host {
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    if let Some((owner, slots)) = ownership {
        config.database.fleet = Some(
            serde_json::from_value(json!({
                "mode": "slot",
                "root": dir.join(format!("{name}-app-fleet")).display().to_string(),
                "ownership": { "owner": owner, "slots": [slots], "lease_secs": 30 },
            }))
            .expect("fleet config"),
        );
    }
    adjust(&mut config);
    let control = dir.join(format!("{name}.harvest.db"));
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(&control_db))
        .plugin(plugin)
        .build();
    Host { client, control }
}

/// Boot a host with `shard_count` slots behind a host auth layer that
/// verifies `tenant` on each request.
fn boot_for_tenant(dir: &Path, shard_count: u32, tenant: &'static str) -> Host {
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    let control = dir.join("tenant.harvest.db");
    let plugin = HarvestPlugin::new()
        .workflows(workflows![slot_flow, held, napper])
        .activities(activities![whereami, hold])
        .sqlite_slots(shard_count)
        .sqlite_path(&control)
        .api_with_auth(
            "/harvest",
            autumn_web::reexports::axum::middleware::from_fn(
                |request: autumn_web::reexports::axum::extract::Request,
                 next: autumn_web::reexports::axum::middleware::Next| async move {
                    next.run(request).await
                },
            ),
        );
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(&control_db))
        .plugin(plugin)
        .layer(autumn_web::reexports::axum::middleware::from_fn(
            move |mut request: autumn_web::reexports::axum::extract::Request,
                  next: autumn_web::reexports::axum::middleware::Next| async move {
                request
                    .extensions_mut()
                    .insert(VerifiedTenant::new(tenant).expect("valid tenant"));
                next.run(request).await
            },
        ))
        .build();
    Host { client, control }
}

/// The router of a deployment with `shard_count` slots, as the plugin
/// builds it.
fn router(shard_count: u32) -> ShardRouter {
    let slots = fleet_slot_shards(shard_count).expect("a slot count");
    ShardRouter::new(slots.clone(), slots.clone(), slots[0])
}

/// A workflow id of `workflow_name` that the router of `shard_count` slots
/// places on `slot`.
fn id_on(shard_count: u32, workflow_name: &str, slot: ShardId, prefix: &str) -> String {
    let router = router(shard_count);
    (0..10_000)
        .map(|n| format!("{prefix}-{n}"))
        .find(|id| router.pick_for_new_workflow(workflow_name, id) == slot)
        .expect("an id on the slot")
}

const fn slot(raw: i32) -> ShardId {
    ShardId::new(raw)
}

async fn start(client: &TestClient, workflow: &str, workflow_id: &str, input: Value) -> String {
    let response = client
        .post(&format!("/harvest/workflows/{workflow}/start"))
        .json(&json!({ "workflow_id": workflow_id, "input": input }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().unwrap().to_owned()
}

async fn wait_for(client: &TestClient, path: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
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

async fn state_of(client: &TestClient, exec: &str) -> String {
    let response = client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    body["execution"]["state"].as_str().unwrap().to_owned()
}

/// The runs of `workflow_name` in the file at `path`, read only.
fn runs_in(path: &Path, workflow_name: &str) -> Vec<String> {
    let reader = SqliteReader::open(path).expect("reader");
    reader
        .list_executions(&ExecutionFilter::new().workflow_name(workflow_name))
        .expect("list")
        .executions
        .iter()
        .filter_map(|run| run.execution_id().map(|exec| exec.to_string()))
        .collect()
}

/// The history of `exec` in `harvest` replays on the core replayer.
async fn assert_replays(harvest: &HarvestSqlite, exec: &str, workflow: WorkflowInfo) {
    let events = harvest
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let report = WorkflowReplayer::new()
        .register(vec![workflow])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Close every open slot once each run of `execs` waits for its signal.
///
/// A slot closed with due work reopens for its wake, as it must. So the
/// helper waits for the activity of each run, then closes the slots until
/// none reopens.
async fn close_until_idle(host: &Host, execs: &[&str]) {
    for exec in execs {
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{exec}/history"),
            |body| {
                body["events"]
                    .as_array()
                    .is_some_and(|events| events.iter().any(|e| e["type"] == "ActivityCompleted"))
            },
        )
        .await;
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        host.close_open().await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        if host.harvest().database_fleet().open_keys().is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "a slot kept its due work");
    }
}

/// The Harvest of `slot`, opened for a test read.
async fn slot_harvest(host: &Host, slot: ShardId) -> HarvestSqlite {
    let key = FleetDbKey::slot(u16::try_from(slot.as_i32()).unwrap()).unwrap();
    host.harvest().open(&key).await.expect("open the slot")
}

/// A start lands on the slot that the router picks for its workflow id. Its
/// id encodes that slot, and the by-id route finds it. The history replays.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_lands_on_the_router_slot_file_and_a_by_id_read_finds_it() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let target = slot(8192);
    let workflow_id = id_on(4, "slot_flow", target, "order");
    let exec = start(&host.client, "slot_flow", &workflow_id, json!(false)).await;
    let parsed: ExecutionId = exec.parse().unwrap();
    assert_eq!(parsed.shard(), target, "the id encodes the router slot");

    let body = wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    assert_eq!(body["execution"]["output"]["at"], "slot:08192");
    assert_eq!(
        runs_in(&host.slot_file(target), "slot_flow"),
        vec![exec.clone()]
    );
    assert!(
        runs_in(&host.control, "slot_flow").is_empty(),
        "the control file holds no slot run"
    );

    let response = host
        .client
        .get(&format!("/harvest/workflows/by-id/slot_flow/{workflow_id}"))
        .send()
        .await;
    response.assert_ok();
    assert_eq!(
        response.header("x-harvest-execution-id"),
        Some(exec.as_str())
    );
    assert_replays(&slot_harvest(&host, target).await, &exec, slot_flow_info()).await;
    host.close_all().await;
}

/// A keyed retry in slot mode returns the first run before the input schema
/// check, as the Postgres committed-replay probe does. The key routes both
/// starts to one slot file. A fresh key still meets the schema.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_retry_replays_on_its_slot_file_before_the_input_schema() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let post = async |key: &str, body: Value| {
        let response = host
            .client
            .post("/harvest/workflows/slot_email/start")
            .header("Idempotency-Key", key)
            .json(&body)
            .send()
            .await;
        let parsed: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        (response.status.as_u16(), parsed)
    };
    let (status, first) = post("slot-key", json!({ "input": { "email": "a@b.com" } })).await;
    assert_eq!(status, 201, "{first}");
    let (status, second) = post("slot-key", json!({ "input": {} })).await;
    assert_eq!(status, 200, "the replay skips the schema: {second}");
    assert_eq!(second["execution_id"], first["execution_id"], "{second}");
    assert_eq!(second["deduplicated"], true, "{second}");
    let (status, fresh) = post("slot-fresh", json!({ "input": {} })).await;
    assert_eq!(status, 400, "a fresh key meets the schema: {fresh}");

    let target = router(4).pick_for_idempotency_key("slot_email", "slot-key");
    let exec = first["execution_id"].as_str().expect("an id").to_owned();
    assert_eq!(runs_in(&host.slot_file(target), "slot_email"), vec![exec]);
    host.close_all().await;
}

/// Twin of `header_key_replay_survives_a_malformed_body` in slot mode. A
/// retry with the header key and a body that does not parse returns the
/// committed run. Such a body routes by the key only, as the Postgres
/// malformed-body probe does. So a `workflow_id` of another slot in the
/// retry body does not move it away from its claim.
#[tokio::test(flavor = "multi_thread")]
async fn a_header_key_replays_a_malformed_body_on_its_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let post = async |key: Option<&str>, body: Value| {
        let mut request = host
            .client
            .post("/harvest/workflows/slot_email/start")
            .json(&body);
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        let response = request.send().await;
        let parsed: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        (response.status.as_u16(), parsed)
    };
    let target = router(N).pick_for_idempotency_key("slot_email", "malformed-key");
    let elsewhere = (0..10_000)
        .map(|n| format!("elsewhere-{n}"))
        .find(|id| router(N).pick_for_new_workflow("slot_email", id) != target)
        .expect("a workflow id on another slot");
    let (status, first) = post(
        Some("malformed-key"),
        json!({ "input": { "email": "a@b.com" } }),
    )
    .await;
    assert_eq!(status, 201, "{first}");

    let not_a_request = json!("not a start request");
    let wrong_type = json!({
        "workflow_id": elsewhere,
        "input": { "email": "a@b.com" },
        "execution_timeout_secs": "not-a-number",
    });
    for malformed in [not_a_request.clone(), wrong_type] {
        let (status, replay) = post(Some("malformed-key"), malformed.clone()).await;
        assert_eq!(status, 200, "the header key replays {malformed}: {replay}");
        assert_eq!(replay["execution_id"], first["execution_id"], "{replay}");
        assert_eq!(replay["deduplicated"], true, "{replay}");
    }
    let (status, fresh) = post(Some("malformed-other"), not_a_request.clone()).await;
    assert_eq!(status, 400, "a miss gets the body error: {fresh}");
    let (status, unkeyed) = post(None, not_a_request).await;
    assert_eq!(status, 400, "{unkeyed}");

    let exec = first["execution_id"].as_str().expect("an id").to_owned();
    assert_eq!(runs_in(&host.slot_file(target), "slot_email"), vec![exec]);
    host.close_all().await;
}

/// A keyed retry reaches the file of its claim after a redeploy adds a
/// debounce. A keyed start never defers, so its key picks its file, not
/// the debounce key. The debounce key of the input hashes to another slot.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_retry_reaches_its_slot_file_after_a_debounce_is_added() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let with = |info: WorkflowInfo| {
        HarvestPlugin::new()
            .workflows(vec![info])
            .sqlite_slots(N)
            .sqlite_path(&control)
            .api("/harvest")
    };
    let target = router(N).pick_for_idempotency_key("slot_email", "redeploy-key");
    let k = (0..10_000)
        .map(|n| format!("k-{n}"))
        .find(|k| router(N).pick_for_new_workflow("slot_email", k) != target)
        .expect("a debounce key on another slot");
    let body = json!({ "input": { "k": k } });
    let post = async |host: &Host, key: &str| {
        let response = host
            .client
            .post("/harvest/workflows/slot_email/start")
            .header("Idempotency-Key", key)
            .json(&body)
            .send()
            .await;
        let parsed: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        (response.status.as_u16(), parsed)
    };

    let host = boot_plugin(dir.path(), "a", with(slot_email_info()));
    let (status, first) = post(&host, "redeploy-key").await;
    assert_eq!(status, 201, "{first}");
    stop(host).await;

    let debounced = slot_email_info().with_debounce(autumn_harvest::debounce::DebouncePolicy {
        key_expr: "input.k",
        window: Duration::from_secs(3600),
        max_wait: None,
    });
    let host = boot_plugin(dir.path(), "a", with(debounced));
    let (status, retry) = post(&host, "redeploy-key").await;
    assert_eq!(status, 200, "the retry reaches its claim: {retry}");
    assert_eq!(retry["execution_id"], first["execution_id"], "{retry}");
    assert_eq!(retry["deduplicated"], true, "{retry}");
    let (status, fresh) = post(&host, "fresh-key").await;
    assert_eq!(status, 400, "a fresh key meets the debounce: {fresh}");

    let exec = first["execution_id"].as_str().expect("an id").to_owned();
    assert_eq!(runs_in(&host.slot_file(target), "slot_email"), vec![exec]);
    stop(host).await;
}

/// A route that names an exec id opens the slot of the id, and no other.
#[tokio::test(flavor = "multi_thread")]
async fn an_exec_id_routes_to_its_slot_file_without_a_scan() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let target = slot(12288);
    let workflow_id = id_on(4, "slot_flow", target, "scan");
    let exec = start(&host.client, "slot_flow", &workflow_id, json!(true)).await;
    // A second slot holds a run too, so a scan would open it.
    let other = id_on(4, "slot_flow", slot(4096), "other");
    let other = start(&host.client, "slot_flow", &other, json!(true)).await;
    close_until_idle(&host, &[&exec, &other]).await;

    assert_eq!(state_of(&host.client, &exec).await, "RUNNING");
    let signal = host
        .client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&json!({}))
        .send()
        .await;
    assert!(signal.status.is_success(), "{}", signal.status);
    assert_eq!(
        host.harvest().database_fleet().open_keys(),
        vec![FleetDbKey::slot(12288).unwrap()],
        "only the slot of the id opened"
    );
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    assert_replays(&slot_harvest(&host, target).await, &exec, slot_flow_info()).await;
    host.close_all().await;
}

/// The execution event stream names an exec id, so it reads the slot file
/// of the id, as each `/workflows/{exec_id}` route does.
#[tokio::test(flavor = "multi_thread")]
async fn the_event_stream_of_an_exec_id_reads_its_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let target = slot(8192);
    let workflow_id = id_on(4, "slot_flow", target, "stream");
    let exec = start(&host.client, "slot_flow", &workflow_id, json!(false)).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;

    let response = host
        .client
        .get(&format!("/harvest/executions/{exec}/events/stream"))
        .send()
        .await;
    response.assert_ok();
    let text = String::from_utf8_lossy(&response.body).into_owned();
    assert!(text.contains("event: WorkflowCompleted"), "{text}");
    assert!(
        text.contains("event: stream-end") && text.contains("\"state\":\"COMPLETED\""),
        "{text}"
    );
    assert_replays(&slot_harvest(&host, target).await, &exec, slot_flow_info()).await;
    host.close_all().await;
}

/// The by-id route fans out, so it finds a run that app code placed on
/// another slot than its hash slot. Twin of the Postgres
/// `fanout_finds_a_target_pinned_off_its_hash_shard`.
#[tokio::test(flavor = "multi_thread")]
async fn a_by_id_lookup_finds_a_run_pinned_off_its_hash_slot() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let hash_slot = slot(0);
    let workflow_id = id_on(4, "slot_flow", hash_slot, "pinned");
    let pinned = slot_harvest(&host, slot(8192)).await;
    let outcome = pinned
        .start(
            "slot_flow",
            json!(true),
            StartOptions::new().workflow_id(workflow_id.clone()),
        )
        .await
        .expect("start on the pinned slot");
    let exec = outcome.exec_id.to_string();
    drop(pinned);

    let response = host
        .client
        .get(&format!("/harvest/workflows/by-id/slot_flow/{workflow_id}"))
        .send()
        .await;
    response.assert_ok();
    assert_eq!(
        response.header("x-harvest-execution-id"),
        Some(exec.as_str())
    );
    let signal = host
        .client
        .post(&format!(
            "/harvest/workflows/by-id/slot_flow/{workflow_id}/signal/go"
        ))
        .json(&json!({}))
        .send()
        .await;
    assert!(signal.status.is_success(), "{}", signal.status);
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    assert_replays(
        &slot_harvest(&host, slot(8192)).await,
        &exec,
        slot_flow_info(),
    )
    .await;
    host.close_all().await;
}

/// Two hosts share one control database and split the slot space. A slot
/// that the other host owns cannot be read here, so a by-id lookup that
/// finds no run answers `503`, never a false `404`. Twin of the Postgres
/// `fanout_is_indeterminate_when_an_expected_shard_has_no_pool`.
#[tokio::test(flavor = "multi_thread")]
async fn a_by_id_lookup_with_an_uninspected_slot_answers_503_not_404() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let on_b = id_on(2, "slot_flow", slot(8192), "far");
    start(&b.client, "slot_flow", &on_b, json!(true)).await;

    for workflow_id in [on_b.as_str(), "nowhere"] {
        let response = a
            .client
            .get(&format!("/harvest/workflows/by-id/slot_flow/{workflow_id}"))
            .send()
            .await;
        response.assert_status(503);
    }
    a.close_all().await;
    b.close_all().await;
}

/// A route to a run on a slot that another host owns answers `421`, the
/// status of the fleet fence. A start on that slot goes to its owner
/// through the inbox instead, as a webhook start does.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_that_another_host_owns_answers_421() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let on_b = id_on(2, "slot_flow", slot(8192), "far");
    let exec = start(&b.client, "slot_flow", &on_b, json!(true)).await;
    assert_eq!(state_of(&b.client, &exec).await, "RUNNING");

    a.client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await
        .assert_status(421);
    // A start of an id that hashes to the slot of host b goes to host b.
    let again = id_on(2, "slot_flow", slot(8192), "again");
    let forwarded = start(&a.client, "slot_flow", &again, json!(false)).await;
    assert_eq!(
        forwarded.parse::<ExecutionId>().unwrap().shard(),
        slot(8192)
    );
    wait_for(
        &b.client,
        &format!("/harvest/workflows/{forwarded}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    a.close_all().await;
    b.close_all().await;
}

/// An HTTP start on a slot of another host reaches the owner through the
/// inbox. It answers as on the owner, and a retry with the same idempotency
/// key starts no second run. Postgres starts on any shard from any process.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_for_a_slot_of_another_host_goes_to_its_owner() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let on_b = id_on(2, "slot_flow", slot(8192), "keyed");
    let send = || {
        a.client
            .post("/harvest/workflows/slot_flow/start")
            .header("Idempotency-Key", "forwarded-once")
            .json(&json!({ "workflow_id": on_b, "input": true }))
            .send()
    };
    let first = send().await;
    first.assert_status(201);
    let first: Value = first.json();
    let exec = first["execution_id"].as_str().unwrap().to_owned();
    assert_eq!(exec.parse::<ExecutionId>().unwrap().shard(), slot(8192));
    assert_eq!(state_of(&b.client, &exec).await, "RUNNING");
    let retry: Value = send().await.json();
    assert_eq!(retry["execution_id"], exec.as_str(), "{retry}");

    a.close_all().await;
    b.close_all().await;
}

/// A run that holds its slot driver never holds back the run of another
/// slot. Twin of the Postgres
/// `deep_backlog_on_one_shard_does_not_starve_the_others`.
#[tokio::test(flavor = "multi_thread")]
async fn a_blocked_slot_does_not_starve_another_slot() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    RELEASED.store(false, Ordering::Release);
    // A failed assertion still releases the held run, so the app can stop.
    let _release = Release;
    let blocked = start(
        &host.client,
        "held",
        &id_on(4, "held", slot(0), "held"),
        json!(null),
    )
    .await;
    let free = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", slot(4096), "free"),
        json!(false),
    )
    .await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{free}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    assert_eq!(state_of(&host.client, &blocked).await, "RUNNING");
    RELEASED.store(true, Ordering::Release);
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{blocked}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    assert_replays(&slot_harvest(&host, slot(0)).await, &blocked, held_info()).await;
    host.close_all().await;
}

/// The evenly spaced slots give each ownership range its share.
#[tokio::test(flavor = "multi_thread")]
async fn harvest_slots_spread_over_two_ownership_ranges() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 4, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 4, Some(("host-b", "8192-16383")));
    for (host, own, other) in [
        (&a, [0, 4096], [8192, 12288]),
        (&b, [8192, 12288], [0, 4096]),
    ] {
        for raw in own {
            let workflow_id = id_on(4, "slot_flow", slot(raw), "spread");
            let exec = start(&host.client, "slot_flow", &workflow_id, json!(false)).await;
            assert_eq!(exec.parse::<ExecutionId>().unwrap().shard(), slot(raw));
        }
        // A start on a slot of the other host goes to that host.
        for raw in other {
            let workflow_id = id_on(4, "slot_flow", slot(raw), "spread-far");
            let exec = start(&host.client, "slot_flow", &workflow_id, json!(false)).await;
            assert_eq!(exec.parse::<ExecutionId>().unwrap().shard(), slot(raw));
        }
    }
    a.close_all().await;
    b.close_all().await;
}

/// A run with an `UNENCODED` id lives in the control file. Slot mode keeps
/// it there, so its routes still reach it.
#[tokio::test(flavor = "multi_thread")]
async fn a_legacy_unencoded_run_resolves_to_the_control_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let outcome = host
        .control_harvest()
        .start(
            "slot_flow",
            json!(false),
            StartOptions::new().workflow_id("legacy-1"),
        )
        .await
        .expect("a control start");
    assert_eq!(outcome.exec_id.shard(), ShardId::UNENCODED);
    let exec = outcome.exec_id.to_string();
    let body = wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    assert_eq!(body["execution"]["output"]["at"], "control");
    let response = host
        .client
        .get("/harvest/workflows/by-id/slot_flow/legacy-1")
        .send()
        .await;
    response.assert_ok();
    assert_eq!(
        response.header("x-harvest-execution-id"),
        Some(exec.as_str())
    );
    assert_replays(&host.control_harvest(), &exec, slot_flow_info()).await;
    host.close_all().await;
}

/// Boot `plugin` on the control database of `dir` on its own thread, and
/// return the panic message of a refused boot.
fn boot_refusal(dir: &Path, plugin: HarvestPlugin, fleet: bool) -> Option<String> {
    let dir = dir.to_path_buf();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.block_on(async {
                let control_db = dir.join("control.db");
                let mut config = AutumnConfig::default();
                config.database.url = Some(format!("sqlite://{}", control_db.display()));
                let mut app = TestApp::new()
                    .config(config)
                    .profile("dev")
                    .with_db(control_pool(&control_db));
                if fleet {
                    let fleet_config: autumn_web::config::DatabaseFleetConfig =
                        serde_json::from_value(json!({
                            "mode": "tenant",
                            "root": dir.join("tenants").display().to_string(),
                            "create_on_demand": true,
                            "idle_close_secs": 0,
                        }))
                        .expect("fleet config");
                    app = app.with_fleet(
                        autumn_web::db::fleet::DatabaseFleet::builder(fleet_config)
                            .build()
                            .expect("fleet"),
                    );
                }
                let client = app.plugin(plugin).build();
                if let Some(harvest) = client.state().extension::<HarvestFleet>() {
                    harvest.database_fleet().close_all().await;
                }
            });
        }));
        outcome.err().map(|panic| {
            panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_default()
        })
    })
    .join()
    .expect("boot thread")
}

/// The control database records the layout of the deployment. A boot that
/// narrows the shard count would strand the files of the dropped slots, and
/// a boot in another mode would strand every file. Both are refused.
#[test]
fn a_boot_that_narrows_shard_count_or_changes_mode_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let slots = |count: u32, file: &str| {
        HarvestPlugin::new()
            .workflows(workflows![slot_flow])
            .activities(activities![whereami])
            .sqlite_slots(count)
            .sqlite_path(dir.path().join(file))
    };
    assert_eq!(
        boot_refusal(dir.path(), slots(4, "one.harvest.db"), false),
        None
    );
    // A doubling keeps every slot, so it boots.
    assert_eq!(
        boot_refusal(dir.path(), slots(8, "two.harvest.db"), false),
        None
    );
    let narrowed = boot_refusal(dir.path(), slots(4, "three.harvest.db"), false)
        .expect("a narrowing is refused");
    assert!(narrowed.contains("shard_count"), "{narrowed}");
    let tenant = HarvestPlugin::new()
        .workflows(workflows![slot_flow])
        .activities(activities![whereami])
        .sqlite_per_tenant()
        .sqlite_path(dir.path().join("four.harvest.db"));
    let changed = boot_refusal(dir.path(), tenant, true).expect("a mode change is refused");
    assert!(changed.contains("mode"), "{changed}");
}

/// A fork or a rerun lands on the file of its source. A caller-chosen key
/// that a run in another slot file holds is refused, as the Postgres fan-out
/// over the shards refuses it. A free key still forks. Twin of the Postgres
/// cross-shard occupancy checks of the fork and the rerun.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_key_held_in_another_slot_refuses_a_fork_and_a_rerun() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let held = id_on(4, "slot_flow", slot(4096), "held");
    let holder = start(&host.client, "slot_flow", &held, json!(true)).await;
    let source_id = id_on(4, "slot_flow", slot(8192), "source");
    let source = start(&host.client, "slot_flow", &source_id, json!(false)).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{source}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;

    let body = json!({ "workflow_id": held });
    let fork = post(
        &host.client,
        &format!("/harvest/workflows/{source}/fork"),
        &body,
    )
    .await;
    assert_eq!(
        fork.0, 409,
        "a fork may not take a key of another slot: {:?}",
        fork.1
    );
    let rerun = post(
        &host.client,
        &format!("/harvest/workflows/{source}/rerun"),
        &body,
    )
    .await;
    assert_eq!(
        rerun.0, 409,
        "a rerun may not take a key of another slot: {:?}",
        rerun.1
    );
    assert_eq!(
        host.every_run(4, "slot_flow").len(),
        2,
        "the refused calls created no run"
    );

    let free = json!({ "workflow_id": "a-free-key" });
    let fork = post(
        &host.client,
        &format!("/harvest/workflows/{source}/fork"),
        &free,
    )
    .await;
    assert_eq!(fork.0, 201, "a free key forks: {:?}", fork.1);
    let forked: ExecutionId = fork.1["new_exec_id"].as_str().unwrap().parse().unwrap();
    assert_eq!(
        forked.shard(),
        slot(8192),
        "the fork lands on the source slot"
    );

    let signal = host
        .client
        .post(&format!("/harvest/workflows/{holder}/signal/go"))
        .json(&json!({}))
        .send()
        .await;
    assert!(signal.status.is_success(), "{}", signal.status);
    for exec in [holder, forked.to_string()] {
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{exec}"),
            |body| body["execution"]["state"] == "COMPLETED",
        )
        .await;
    }
    host.close_all().await;
}

/// A workflow id whose `slot_flow` key and `into_slot_flow` key route to
/// two different slots.
fn split_key(shard_count: u32, prefix: &str) -> String {
    let router = router(shard_count);
    (0..10_000)
        .map(|n| format!("{prefix}-{n}"))
        .find(|id| {
            router.pick_for_new_workflow("slot_flow", id)
                != router.pick_for_new_workflow("into_slot_flow", id)
        })
        .expect("a key that splits over two slots")
}

/// Wait until the run `exec` leaves its live states, and return its state.
async fn settled_state(client: &TestClient, exec: &str) -> String {
    let body = wait_for(client, &format!("/harvest/workflows/{exec}"), |body| {
        !matches!(
            body["execution"]["state"].as_str(),
            Some("PENDING" | "RUNNING") | None
        )
    })
    .await;
    body["execution"]["state"].as_str().unwrap().to_owned()
}

/// A cross-type continuation into a key that another slot file holds fails
/// the run. The successor would land in the file of the predecessor, so two
/// live runs would share the key. Twin of the Postgres
/// `can1308_an_occupied_divergent_target_is_rejected`.
#[tokio::test(flavor = "multi_thread")]
async fn a_cross_type_continuation_into_a_key_held_in_another_slot_fails() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let key = split_key(4, "entity");
    let holder = start(&host.client, "slot_flow", &key, json!(true)).await;
    assert_eq!(state_of(&host.client, &holder).await, "RUNNING");

    let exec = start(&host.client, "into_slot_flow", &key, json!(null)).await;

    assert_eq!(settled_state(&host.client, &exec).await, "FAILED");
    let history = wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}/history"),
        |_| true,
    )
    .await;
    assert!(
        history.to_string().contains("already holds the key"),
        "the failure gives the Postgres reason: {history}"
    );
    let runs = host.every_run(4, "slot_flow");
    assert_eq!(runs.len(), 1, "one run holds the key: {runs:?}");
    assert_eq!(runs[0].1, holder);
    assert_eq!(state_of(&host.client, &holder).await, "RUNNING");

    let signal = host
        .client
        .post(&format!("/harvest/workflows/{holder}/signal/go"))
        .json(&json!({}))
        .send()
        .await;
    assert!(signal.status.is_success(), "{}", signal.status);
    host.close_all().await;
}

/// A cross-type continuation into a key that no other slot file holds
/// continues. The successor lands in the file of the predecessor. Twin of
/// the Postgres `can1308_an_unoccupied_divergent_target_is_allowed`.
#[tokio::test(flavor = "multi_thread")]
async fn a_cross_type_continuation_into_a_free_key_of_another_slot_continues() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let key = split_key(4, "free");
    // A run of another key creates the file of the target slot, so the
    // probe reads a real file there.
    let target = router(4).pick_for_new_workflow("slot_flow", &key);
    let other_id = id_on(4, "slot_flow", target, "elsewhere");
    let elsewhere = start(&host.client, "slot_flow", &other_id, json!(false)).await;
    settled_state(&host.client, &elsewhere).await;

    let exec = start(&host.client, "into_slot_flow", &key, json!(null)).await;

    assert_eq!(settled_state(&host.client, &exec).await, "CONTINUED_AS_NEW");
    let own: ExecutionId = exec.parse().unwrap();
    let runs = host.every_run(4, "slot_flow");
    let successors = runs
        .iter()
        .filter(|(slot, run)| *slot == own.shard() && run != &elsewhere)
        .count();
    assert_eq!(successors, 1, "the successor is in the own file: {runs:?}");
    host.close_all().await;
}

/// A workflow id of `prefix` whose `slot_flow` key and `into_slot_flow` key
/// meet `wanted` on the router of `shard_count` slots.
fn key_where(shard_count: u32, prefix: &str, wanted: impl Fn(ShardId, ShardId) -> bool) -> String {
    let router = router(shard_count);
    (0..10_000)
        .map(|n| format!("{prefix}-{n}"))
        .find(|id| {
            wanted(
                router.pick_for_new_workflow("slot_flow", id),
                router.pick_for_new_workflow("into_slot_flow", id),
            )
        })
        .expect("a key with the wanted slots")
}

/// The failure text in the history of the run `exec`.
async fn failure_of(client: &TestClient, exec: &str) -> String {
    assert_eq!(settled_state(client, exec).await, "FAILED");
    wait_for(
        client,
        &format!("/harvest/workflows/{exec}/history"),
        |_| true,
    )
    .await
    .to_string()
}

/// A run in the control file reads every slot file before a cross-type
/// continuation. Schedule fires and the starts of app code run there.
#[tokio::test(flavor = "multi_thread")]
async fn a_control_file_continuation_into_a_key_held_in_a_slot_fails() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let key = "control-entity";
    let holder = start(&host.client, "slot_flow", key, json!(true)).await;
    assert_eq!(state_of(&host.client, &holder).await, "RUNNING");

    let outcome = host
        .control_harvest()
        .start(
            "into_slot_flow",
            json!(null),
            StartOptions::new().workflow_id(key),
        )
        .await
        .expect("a control start");
    assert_eq!(outcome.exec_id.shard(), ShardId::UNENCODED);

    let history = failure_of(&host.client, &outcome.exec_id.to_string()).await;
    assert!(
        history.contains("already holds the key"),
        "the failure gives the Postgres reason: {history}"
    );
    assert!(
        history.contains("is the control Harvest file of the slot fleet"),
        "the failure names the control file: {history}"
    );
    let runs = host.every_run(4, "slot_flow");
    assert_eq!(runs.len(), 1, "one run holds the key: {runs:?}");
    assert_eq!(runs[0].1, holder);
    let signal = host
        .client
        .post(&format!("/harvest/workflows/{holder}/signal/go"))
        .json(&json!({}))
        .send()
        .await;
    assert!(signal.status.is_success(), "{}", signal.status);
    host.close_all().await;
}

/// A slot run whose target key routes to its own slot still reads the
/// control file. The control file is no slot, so the own file check misses
/// a run there.
#[tokio::test(flavor = "multi_thread")]
async fn a_continuation_into_a_key_of_the_own_slot_held_in_the_control_file_fails() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let key = key_where(4, "same", |target, own| target == own);
    let holder = host
        .control_harvest()
        .start(
            "slot_flow",
            json!(true),
            StartOptions::new().workflow_id(&key),
        )
        .await
        .expect("a control start")
        .exec_id
        .to_string();

    let exec = start(&host.client, "into_slot_flow", &key, json!(null)).await;

    assert_ne!(
        exec.parse::<ExecutionId>().unwrap().shard(),
        ShardId::UNENCODED
    );
    let history = failure_of(&host.client, &exec).await;
    assert!(
        history.contains("already holds the key"),
        "the failure gives the Postgres reason: {history}"
    );
    assert!(
        history.contains("is the control Harvest file of the slot fleet"),
        "the failure names the control file: {history}"
    );
    let runs = host.every_run(4, "slot_flow");
    assert_eq!(runs, vec![(ShardId::UNENCODED, holder.clone())]);
    let signal = host
        .client
        .post(&format!("/harvest/workflows/{holder}/signal/go"))
        .json(&json!({}))
        .send()
        .await;
    assert!(signal.status.is_success(), "{}", signal.status);
    host.close_all().await;
}

/// With slot owners, a slot of another host cannot be read. So a
/// cross-type continuation into a key of that slot fails closed, and no
/// successor starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_cross_type_continuation_into_a_slot_of_another_host_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, Some(("host-a", "0-8191")));
    let ours = |slot: ShardId| slot.as_i32() < 8192;
    let key = key_where(4, "foreign", |target, own| ours(own) && !ours(target));

    let exec = start(&host.client, "into_slot_flow", &key, json!(null)).await;

    let history = failure_of(&host.client, &exec).await;
    assert!(
        history.contains("could not check every expected shard"),
        "the failure gives the Postgres reason: {history}"
    );
    assert!(
        history.contains("this host does not own the slot"),
        "the failure names the unread slot: {history}"
    );
    let runs = host.every_run(4, "slot_flow");
    assert!(runs.is_empty(), "no successor starts: {runs:?}");
    host.close_all().await;
}

/// A boot that refuses its own setup records no layout. So a fixed setup
/// boots next, with no repair of the control database.
#[test]
fn a_refused_setup_records_no_layout() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = |file: &str| {
        HarvestPlugin::new()
            .workflows(workflows![slot_flow])
            .activities(activities![whereami])
            .sqlite_path(dir.path().join(file))
    };
    // Three is not a power of two, so slot mode refuses it.
    let bad = boot_refusal(dir.path(), plugin("one.harvest.db").sqlite_slots(3), false)
        .expect("a bad slot count is refused");
    assert!(bad.contains("slots"), "{bad}");
    assert_eq!(
        boot_refusal(dir.path(), plugin("two.harvest.db").sqlite_slots(2), false),
        None,
        "a fixed slot count boots"
    );

    let dir = tempfile::tempdir().unwrap();
    let plugin = |file: &str| {
        HarvestPlugin::new()
            .workflows(workflows![slot_flow])
            .activities(activities![whereami])
            .sqlite_path(dir.path().join(file))
    };
    // Tenant mode needs an app fleet.
    let bad = boot_refusal(
        dir.path(),
        plugin("one.harvest.db").sqlite_per_tenant(),
        false,
    )
    .expect("tenant mode with no app fleet is refused");
    assert!(!bad.contains("mode"), "{bad}");
    assert_eq!(
        boot_refusal(dir.path(), plugin("two.harvest.db"), false),
        None,
        "a single file boots after the refused tenant mode"
    );
}

/// A read of a run on a slot with no file answers `404` and creates no
/// file. Only a start creates a slot file.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_never_creates_a_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let missing = ExecutionId::new_for_shard(slot(4096));
    host.client
        .get(&format!("/harvest/workflows/{missing}"))
        .send()
        .await
        .assert_status(404);
    host.client
        .get("/harvest/workflows/by-id/slot_flow/nobody")
        .send()
        .await
        .assert_status(404);
    // An id of a slot outside the set names no file.
    let unknown = ExecutionId::new_for_shard(slot(7));
    host.client
        .get(&format!("/harvest/workflows/{unknown}"))
        .send()
        .await
        .assert_status(404);
    for raw in [0, 4096, 8192, 12288] {
        assert!(!host.slot_file(slot(raw)).exists(), "slot {raw}");
    }
    host.close_all().await;
}

/// A closed slot wakes when its timer is due. Twin of
/// `a_closed_tenant_wakes_for_its_timer`.
#[tokio::test(flavor = "multi_thread")]
async fn a_closed_slot_wakes_for_its_timer() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let target = slot(4096);
    let exec = start(
        &host.client,
        "napper",
        &id_on(4, "napper", target, "nap"),
        json!(2),
    )
    .await;
    let history = format!("/harvest/workflows/{exec}/history");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let response = host.client.get(&history).send().await;
        if response.status.is_success() && response.text().contains("TimerStarted") {
            break;
        }
        assert!(Instant::now() < deadline, "the timer never armed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    host.close_open().await;
    assert_eq!(host.harvest().open_tenants(), Vec::<FleetDbKey>::new());

    // The test reads the file read only, so no read opens the slot.
    let file = host.slot_file(target);
    let read = || {
        SqliteReader::open(&file)
            .expect("reader")
            .list_executions(&ExecutionFilter::new().workflow_name("napper"))
            .expect("list")
            .executions
            .first()
            .and_then(|run| run.state.clone().into_value())
            .unwrap_or_default()
    };
    assert_eq!(read(), "RUNNING", "nothing ran while closed");
    let deadline = Instant::now() + Duration::from_secs(15);
    while read() != "COMPLETED" {
        assert!(Instant::now() < deadline, "the closed slot never woke");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_replays(&slot_harvest(&host, target).await, &exec, napper_info()).await;
    host.close_all().await;
}

/// The harvest fleet keeps the router slot set: `n` evenly spaced slots.
#[test]
fn the_slot_set_is_evenly_spaced() {
    let slots = fleet_slot_shards(4).unwrap();
    assert_eq!(slots, vec![slot(0), slot(4096), slot(8192), slot(12288)]);
}

// ── Every start surface ──────────────────────────────────────────────────────

/// The run `exec` of `workflow`, started by `surface`, that must hold
/// `slot`.
struct Placed {
    surface: &'static str,
    exec: String,
    workflow: &'static str,
    slot: ShardId,
}

impl Host {
    /// The runs of `workflow_name` in every slot file and the control file.
    fn every_run(&self, shard_count: u32, workflow_name: &str) -> Vec<(ShardId, String)> {
        let mut runs: Vec<(ShardId, String)> = fleet_slot_shards(shard_count)
            .unwrap()
            .into_iter()
            .filter(|slot| self.slot_file(*slot).exists())
            .flat_map(|slot| {
                runs_in(&self.slot_file(slot), workflow_name)
                    .into_iter()
                    .map(move |exec| (slot, exec))
            })
            .collect();
        runs.extend(
            runs_in(&self.control, workflow_name)
                .into_iter()
                .map(|exec| (ShardId::UNENCODED, exec)),
        );
        runs
    }

    /// Check that each run holds its slot: the id encodes it, its file holds
    /// the row and the control file does not.
    fn assert_placed(&self, shard_count: u32, placed: &[Placed]) {
        for run in placed {
            let surface = run.surface;
            let exec: ExecutionId = run.exec.parse().unwrap();
            assert_eq!(exec.shard(), run.slot, "{surface}: the id encodes its slot");
            assert!(
                runs_in(&self.slot_file(run.slot), run.workflow).contains(&run.exec),
                "{surface}: the slot file holds the run"
            );
            assert!(
                !runs_in(&self.control, run.workflow).contains(&run.exec),
                "{surface}: the control file holds no slot run"
            );
            assert_eq!(
                self.every_run(shard_count, run.workflow)
                    .iter()
                    .filter(|(_, other)| *other == run.exec)
                    .count(),
                1,
                "{surface}: one file holds the run"
            );
        }
    }

    /// Wait for each run to end, then replay its history.
    async fn assert_replayed(&self, placed: &[Placed], infos: &[WorkflowInfo]) {
        for run in placed {
            wait_for(
                &self.client,
                &format!("/harvest/workflows/{}", run.exec),
                |body| body["execution"]["state"] == "COMPLETED",
            )
            .await;
            let info = infos
                .iter()
                .find(|info| info.name == run.workflow)
                .cloned()
                .expect("a registered workflow");
            assert_replays(&slot_harvest(self, run.slot).await, &run.exec, info).await;
        }
    }
}

/// The workflow id of the run `exec`, read through the API.
async fn workflow_id_of(client: &TestClient, exec: &str) -> String {
    let body = wait_for(client, &format!("/harvest/workflows/{exec}"), |_| true).await;
    body["execution"]["workflow_id"]
        .as_str()
        .expect("a workflow id")
        .to_owned()
}

/// Post `body` to `path` and return the answer with its status.
async fn post(client: &TestClient, path: &str, body: &Value) -> (u16, Value) {
    let response = client.post(path).json(body).send().await;
    let status = response.status.as_u16();
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// Each start surface of the HTTP API and the outbox places its run on the
/// slot of the router. Each Postgres start surface places its run on the
/// shard of the router the same way. Twin of the start, signal-with-start,
/// batch start, DAG trigger, debounce and outbox placements of the Postgres
/// `sharded_runtime_tests.rs` and `shard_placement_by_id_tests.rs`.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn a_start_from_each_surface_lands_on_the_router_slot() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let client = &host.client;
    let mut placed = Vec::new();

    let id = id_on(N, "slot_flow", slot(8192), "api");
    placed.push(Placed {
        surface: "start",
        exec: start(client, "slot_flow", &id, json!(false)).await,
        workflow: "slot_flow",
        slot: slot(8192),
    });

    // The signal arrives before the first drive, so the run completes.
    let id = id_on(N, "slot_flow", slot(12288), "sws");
    let (status, body) = post(
        client,
        "/harvest/workflows/slot_flow/signal-with-start",
        &json!({ "workflow_id": id, "start_input": true, "signal_name": "go" }),
    )
    .await;
    assert_eq!(status, 201, "{body}");
    placed.push(Placed {
        surface: "signal-with-start",
        exec: body["execution_id"].as_str().unwrap().to_owned(),
        workflow: "slot_flow",
        slot: slot(12288),
    });

    let id = id_on(N, "slot_flow", slot(4096), "uws");
    let (status, body) = post(
        client,
        "/harvest/workflows/slot_flow/update-with-start",
        &json!({
            "workflow_id": id,
            "start_input": true,
            "update_name": "poke",
            "update_args": 1,
        }),
    )
    .await;
    assert_eq!(status, 201, "{body}");
    let uws = body["execution_id"].as_str().unwrap().to_owned();
    placed.push(Placed {
        surface: "update-with-start",
        exec: uws.clone(),
        workflow: "slot_flow",
        slot: slot(4096),
    });

    for atomic in [false, true] {
        let tag = if atomic { "atomic" } else { "best-effort" };
        let slots = [slot(0), slot(8192), slot(12288)];
        let items: Vec<Value> = slots
            .iter()
            .map(|slot| {
                json!({
                    "workflow_name": "slot_flow",
                    "workflow_id": id_on(N, "slot_flow", *slot, &format!("batch-{tag}")),
                    "input": false,
                })
            })
            .collect();
        let (status, body) = post(
            client,
            "/harvest/workflows/batch_start",
            &json!({ "items": items, "atomic": atomic }),
        )
        .await;
        assert_eq!(status, 200, "{tag}: {body}");
        for (index, slot) in slots.into_iter().enumerate() {
            let result = &body["results"][index];
            assert_eq!(result["status"], "started", "{tag}: {body}");
            placed.push(Placed {
                surface: if atomic {
                    "atomic batch start"
                } else {
                    "batch start"
                },
                exec: result["execution_id"].as_str().unwrap().to_owned(),
                workflow: "slot_flow",
                slot,
            });
        }
    }

    let (status, body) = post(client, "/harvest/dags/slot_dag/trigger", &json!({})).await;
    assert_eq!(status, 201, "{body}");
    placed.push(Placed {
        surface: "DAG trigger",
        exec: body["execution_id"].as_str().unwrap().to_owned(),
        workflow: "slot_dag",
        slot: router(N).pick_for_dag("slot_dag"),
    });

    // A held start fires on the slot of its debounce key, as on Postgres.
    let (status, body) = post(
        client,
        "/harvest/workflows/slot_debounced/start",
        &json!({ "input": { "k": "key-1" } }),
    )
    .await;
    assert_eq!(status, 202, "{body}");
    let deadline = Instant::now() + Duration::from_secs(15);
    let released = loop {
        if let Some((_, exec)) = host.every_run(N, "slot_debounced").into_iter().next() {
            break exec;
        }
        assert!(Instant::now() < deadline, "the held start never fired");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    placed.push(Placed {
        surface: "admission release",
        exec: released,
        workflow: "slot_debounced",
        slot: router(N).pick_for_new_workflow("slot_debounced", "key-1"),
    });

    let id = id_on(N, "slot_flow", slot(4096), "outbox");
    {
        let state = client.state();
        let pool = state.pool().expect("the control database");
        let mut conn = pool.get().await.unwrap();
        autumn_harvest_plugin::sqlite::enqueue_workflow_start_outbox(
            &mut conn,
            &autumn_harvest_plugin::WorkflowStartRequest {
                workflow_name: "slot_flow".to_owned(),
                workflow_id: id.clone(),
                queue_name: "default".to_owned(),
                input: json!(false),
                memo: None,
                search_attrs: None,
            },
        )
        .await
        .unwrap();
    }
    autumn_harvest_plugin::flush_workflow_start_outbox(client.state())
        .await
        .unwrap();
    let outbox = host
        .every_run(N, "slot_flow")
        .into_iter()
        .map(|(_, exec)| exec)
        .find(|exec| !placed.iter().any(|run| run.exec == *exec))
        .expect("the outbox run");
    assert_eq!(workflow_id_of(client, &outbox).await, id);
    placed.push(Placed {
        surface: "outbox",
        exec: outbox,
        workflow: "slot_flow",
        slot: slot(4096),
    });

    host.assert_placed(N, &placed);
    let signal = client
        .post(&format!("/harvest/workflows/{uws}/signal/go"))
        .json(&json!({}))
        .send()
        .await;
    assert!(signal.status.is_success(), "{}", signal.status);
    host.assert_replayed(
        &placed,
        &[
            slot_flow_info(),
            slot_debounced_info(),
            slot_dag_workflow_info(),
        ],
    )
    .await;
    host.close_all().await;
}

/// A signal-with-start finds a live run on any slot, as the Postgres
/// handler scans each shard for a live run before it starts one. A run that
/// app code placed off its hash slot gets the signal, and no second run
/// starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_signal_with_start_attaches_to_a_live_run_off_its_hash_slot() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let workflow_id = id_on(N, "slot_flow", slot(0), "attach");
    let pinned = slot_harvest(&host, slot(8192)).await;
    let outcome = pinned
        .start(
            "slot_flow",
            json!(true),
            StartOptions::new().workflow_id(workflow_id.clone()),
        )
        .await
        .expect("start on the pinned slot");
    drop(pinned);
    let exec = outcome.exec_id.to_string();

    let (status, body) = post(
        &host.client,
        "/harvest/workflows/slot_flow/signal-with-start",
        &json!({ "workflow_id": workflow_id, "start_input": true, "signal_name": "go" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["execution_id"], exec.as_str());
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    assert_eq!(host.every_run(N, "slot_flow").len(), 1, "no second run");
    assert!(
        !host.slot_file(slot(0)).exists(),
        "the hash slot stays empty"
    );
    assert_replays(
        &slot_harvest(&host, slot(8192)).await,
        &exec,
        slot_flow_info(),
    )
    .await;
    host.close_all().await;
}

/// A DAG trigger for a home slot of another host goes to its owner. A DAG
/// patch reads the schedules of the home file for its answer, and a read
/// does not cross hosts. So a patch there keeps the `421` of the fence.
#[tokio::test(flavor = "multi_thread")]
async fn a_dag_of_another_host_triggers_there_and_refuses_a_patch() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let home = router(2).pick_for_dag("slot_dag");
    let (near, far) = if home == slot(8192) {
        (&a, &b)
    } else {
        (&b, &a)
    };
    let (status, body) = post(&near.client, "/harvest/dags/slot_dag/trigger", &json!({})).await;
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().unwrap().to_owned();
    assert_eq!(exec.parse::<ExecutionId>().unwrap().shard(), home);
    wait_for(&far.client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await;
    near.client
        .patch("/harvest/dags/slot_dag")
        .json(&json!({ "schedule_expr": "interval:60", "reason": "drill" }))
        .send()
        .await
        .assert_status(421);
    a.close_all().await;
    b.close_all().await;
}

/// A DAG run lands on the home slot of the DAG, the slot of `pick_for_dag`.
/// Its run list and its graph read that slot. Twin of the Postgres DAG
/// routing on `pick_for_dag`.
#[tokio::test(flavor = "multi_thread")]
async fn a_dag_run_lands_on_its_dag_home_slot() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let home = router(N).pick_for_dag("slot_dag");
    let mut execs = Vec::new();
    for _ in 0..2 {
        let (status, body) = post(
            &host.client,
            "/harvest/dags/slot_dag/trigger",
            &json!({ "conf": { "day": 1 } }),
        )
        .await;
        assert_eq!(status, 201, "{body}");
        let exec = body["execution_id"].as_str().unwrap().to_owned();
        assert_eq!(exec.parse::<ExecutionId>().unwrap().shard(), home);
        // The DAG keeps the default `max_active_runs` of 1. Each backend
        // refuses a trigger with 409 while a run is active. So the next
        // trigger waits for this run to complete.
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{exec}"),
            |body| body["execution"]["state"] == "COMPLETED",
        )
        .await;
        execs.push(exec);
    }
    let mut stored = runs_in(&host.slot_file(home), "slot_dag");
    stored.sort();
    let mut expected = execs.clone();
    expected.sort();
    assert_eq!(stored, expected, "the home slot holds every run");
    let runs: Value = host
        .client
        .get("/harvest/dags/slot_dag/runs")
        .send()
        .await
        .json();
    let mut listed: Vec<String> = runs
        .as_array()
        .expect("a run list")
        .iter()
        .map(|run| run["id"].as_str().unwrap().to_owned())
        .collect();
    listed.sort();
    assert_eq!(listed, expected, "{runs}");
    let graph = host
        .client
        .get(&format!("/harvest/dags/slot_dag/runs/{}", execs[0]))
        .send()
        .await;
    graph.assert_ok();
    for exec in &execs {
        assert_replays(
            &slot_harvest(&host, home).await,
            exec,
            slot_dag_workflow_info(),
        )
        .await;
    }
    host.close_all().await;
}

/// The MCP tools, the webhooks and the connectors start runs outside the
/// HTTP start routes. Each places its run on the router slot too.
#[cfg(all(feature = "mcp", feature = "webhooks", feature = "connectors"))]
mod triggers {
    // The `#[webhook]` macro fixes the mapper signature: an owned event and
    // a `Result`.
    #![allow(clippy::needless_pass_by_value, clippy::unnecessary_wraps)]

    use std::sync::Arc;

    use autumn_harvest_plugin::connector::{
        IdempotencyMode, MappedMessage, MappingError, MessageCtx, MockSource, SourceBinding,
    };
    use autumn_web::security::hmac_sha256_hex;
    use autumn_web::webhook::{WebhookConfig, WebhookEndpointConfig};

    use super::*;

    const SECRET: &str = "test-webhook-secret-at-least-16-bytes";
    const N: u32 = 4;

    /// Completes with its input.
    #[workflow(mcp)]
    async fn slot_order(_ctx: &WorkflowContext, order: Value) -> Result<Value, String> {
        Ok(order)
    }

    /// Waits for `go`, then completes with it.
    #[workflow(mcp)]
    async fn slot_waiter(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
        ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
    }

    #[derive(serde::Deserialize)]
    struct OrderEvent {
        order_id: String,
    }

    #[webhook(path = "/hooks/orders", starts = "slot_order")]
    fn map_order(_ctx: &WebhookCtx, evt: OrderEvent) -> Result<WorkflowId, String> {
        Ok(WorkflowId::new(evt.order_id))
    }

    #[webhook(path = "/hooks/approvals", signals = "slot_waiter", signal_name = "go")]
    fn map_approval(_ctx: &WebhookCtx, evt: OrderEvent) -> Result<WorkflowId, String> {
        Ok(WorkflowId::new(evt.order_id))
    }

    fn order_mapper(ctx: &MessageCtx) -> Result<MappedMessage, MappingError> {
        let payload: Value = serde_json::from_slice(&ctx.raw_body)
            .map_err(|e| MappingError::Deserialize(e.to_string()))?;
        let order_id = payload["order_id"]
            .as_str()
            .ok_or_else(|| MappingError::Rejected("missing order_id".to_string()))?
            .to_owned();
        Ok(MappedMessage {
            workflow_id: WorkflowId::new(order_id),
            payload,
        })
    }

    fn sign(body: &[u8]) -> String {
        format!("sha256={}", hmac_sha256_hex(SECRET.as_bytes(), body))
    }

    async fn post_hook(client: &TestClient, path: &str, delivery: &str, body: &Value) -> Value {
        let bytes = serde_json::to_vec(body).unwrap();
        let response = client
            .post(path)
            .header("X-Webhook-Signature", &sign(&bytes))
            .header("X-Webhook-Delivery", delivery)
            .body(bytes)
            .send()
            .await;
        response.assert_status(202);
        response.json()
    }

    /// The MCP start tool, a webhook start, a webhook signal-with-start and
    /// a connector start each place the run on the router slot. The MCP
    /// status tool then reads the run from its slot.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_trigger_start_lands_on_the_router_slot() {
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(MockSource::new("orders"));
        let binding = SourceBinding::starts("orders", "orders", "slot_order")
            .map_raw(order_mapper)
            .idempotency_mode(IdempotencyMode::WorkflowId);
        let control = dir.path().join("a.harvest.db");
        let plugin = HarvestPlugin::new()
            .workflows(workflows![slot_order, slot_waiter])
            .webhooks(webhooks![map_order, map_approval])
            .connector(binding, Arc::clone(&source) as _)
            .mcp_tools()
            .sqlite_slots(N)
            .sqlite_path(&control)
            .api("/harvest");
        let host = boot_with(dir.path(), "a", plugin, None, |config| {
            config.security.webhooks = WebhookConfig {
                endpoints: vec![
                    WebhookEndpointConfig::generic("orders", "/hooks/orders", SECRET)
                        .without_replay_protection(),
                    WebhookEndpointConfig::generic("approvals", "/hooks/approvals", SECRET)
                        .without_replay_protection(),
                ],
                ..Default::default()
            };
        });
        let client = &host.client;
        let mut placed = Vec::new();

        let started = client
            .post("/harvest/mcp/workflows/slot_order/start")
            .json(&json!({ "order_id": "mcp" }))
            .send()
            .await;
        started.assert_status(201);
        let exec = started.json::<Value>()["execution_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let id = workflow_id_of(client, &exec).await;
        let status = client
            .get(&format!("/harvest/mcp/workflows/slot_order/{exec}/status"))
            .send()
            .await;
        status.assert_ok();
        placed.push(Placed {
            surface: "MCP start tool",
            exec,
            workflow: "slot_order",
            slot: router(N).pick_for_new_workflow("slot_order", &id),
        });

        let id = id_on(N, "slot_order", slot(12288), "hook");
        let body = post_hook(client, "/hooks/orders", "d-1", &json!({ "order_id": id })).await;
        placed.push(Placed {
            surface: "webhook start",
            exec: body["workflow_exec_id"].as_str().unwrap().to_owned(),
            workflow: "slot_order",
            slot: slot(12288),
        });

        let id = id_on(N, "slot_waiter", slot(8192), "hook-sws");
        let body = post_hook(
            client,
            "/hooks/approvals",
            "d-2",
            &json!({ "order_id": id }),
        )
        .await;
        placed.push(Placed {
            surface: "webhook signal-with-start",
            exec: body["workflow_exec_id"].as_str().unwrap().to_owned(),
            workflow: "slot_waiter",
            slot: slot(8192),
        });

        let id = id_on(N, "slot_order", slot(4096), "conn");
        source.push_kafka(0, 1, json!({ "order_id": id }).to_string().as_bytes());
        let deadline = Instant::now() + Duration::from_secs(15);
        while source.acked().is_empty() {
            assert!(Instant::now() < deadline, "the message is never acked");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let exec = host
            .every_run(N, "slot_order")
            .into_iter()
            .map(|(_, exec)| exec)
            .find(|exec| !placed.iter().any(|run| run.exec == *exec))
            .expect("the connector run");
        placed.push(Placed {
            surface: "connector start",
            exec,
            workflow: "slot_order",
            slot: slot(4096),
        });

        host.assert_placed(N, &placed);
        host.assert_replayed(&placed, &[slot_order_info(), slot_waiter_info()])
            .await;
        host.close_all().await;
    }
}

/// The tenant binding reads the owner of a run in the slot of its id. The
/// slot of a run follows its workflow id, not its tenant. So each slot
/// serves the runs of the tenant, and the run of another tenant stays
/// hidden.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_run_is_served_from_the_slot_of_its_id() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot_for_tenant(dir.path(), 4, "acme");
    for target in fleet_slot_shards(4).unwrap() {
        let workflow_id = id_on(4, "slot_flow", target, "owned");
        let exec = start(&host.client, "slot_flow", &workflow_id, json!(true)).await;
        let parsed: ExecutionId = exec.parse().unwrap();
        assert_eq!(parsed.shard(), target, "the id encodes the router slot");
        assert_eq!(state_of(&host.client, &exec).await, "RUNNING");
        let signal = host
            .client
            .post(&format!("/harvest/workflows/{exec}/signal/go"))
            .json(&json!({}))
            .send()
            .await;
        assert!(signal.status.is_success(), "{}", signal.status);
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{exec}"),
            |body| body["execution"]["state"] == "COMPLETED",
        )
        .await;
        assert_replays(&slot_harvest(&host, target).await, &exec, slot_flow_info()).await;
    }

    let target = slot(8192);
    let mut options = StartOptions::new();
    options.workflow_id = Some(id_on(4, "slot_flow", target, "foreign"));
    let foreign = slot_harvest(&host, target)
        .await
        .start("slot_flow", json!(true), options.tenant("globex"))
        .await
        .expect("start a run of another tenant")
        .exec_id;
    host.client
        .get(&format!("/harvest/workflows/{foreign}"))
        .send()
        .await
        .assert_status(404);
    host.close_all().await;
}

// ── Schedules on slots ───────────────────────────────────────────────────────

/// A schedule of `name` every second, with no jitter.
fn every_second(name: &str) -> WorkflowSchedule {
    WorkflowSchedule::new(name, Schedule::Interval(Duration::from_secs(1)))
        .with_jitter(Duration::ZERO)
}

/// A schedule of the DAG `slot_dag`. `interval` sets its cadence.
fn dag_schedule(interval: Duration) -> WorkflowSchedule {
    let mut schedule =
        WorkflowSchedule::new("slot_dag", Schedule::Interval(interval)).with_jitter(Duration::ZERO);
    schedule.dag_name = Some("slot_dag".to_owned());
    schedule
}

/// The stored schedules of the file at `path`, read only. A missing file
/// holds none.
fn schedules_in(path: &Path) -> Vec<autumn_harvest_sqlite::ScheduleSummary> {
    if !path.exists() {
        return Vec::new();
    }
    SqliteReader::open(path)
        .expect("reader")
        .list_schedules()
        .expect("list")
}

/// The stored schedule names of the file at `path`.
fn schedule_names(path: &Path) -> Vec<String> {
    schedules_in(path)
        .into_iter()
        .map(|row| row.workflow_name)
        .collect()
}

/// The workflow ids of the runs of `workflow_name` in the file at `path`. A
/// missing file holds none.
fn workflow_ids_in(path: &Path, workflow_name: &str) -> Vec<String> {
    if !path.exists() {
        return Vec::new();
    }
    SqliteReader::open(path)
        .expect("reader")
        .list_executions(&ExecutionFilter::new().workflow_name(workflow_name))
        .expect("list")
        .executions
        .iter()
        .filter_map(|run| run.workflow_id.clone().into_value())
        .collect()
}

/// Boot a host of `plugin` on `dir`, with no slot owners.
fn boot_plugin(dir: &Path, name: &str, plugin: HarvestPlugin) -> Host {
    boot_with(dir, name, plugin, None, |_config| {})
}

/// Stop the control driver and every slot file of `host`, so a later boot
/// on the same files is a restart.
async fn stop(host: Host) {
    if let Some(fleet) = host.client.state().extension::<HarvestFleet>() {
        fleet.database_fleet().close_all().await;
    }
    host.control_harvest()
        .shutdown()
        .await
        .expect("the control driver stops");
}

/// An `all_writable_shards` schedule fires on every slot. Each slot holds
/// its own row, and each fire mints an id of its slot. The id of the row on
/// the first slot is the id of the name. Each other slot names its slot in
/// the id and in the workflow ids of its fires, so no two slots share a
/// key. The by-id schedule route finds each row. Twin of the Postgres
/// per-writable-shard registration.
#[tokio::test(flavor = "multi_thread")]
async fn an_all_writable_shards_schedule_fires_once_per_slot_with_encoded_ids() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let schedule = dag_schedule(Duration::from_secs(1)).with_all_writable_shards();
    let host = boot_plugin(
        dir.path(),
        "a",
        plugin(N, &control).workflow_schedule(schedule),
    );
    let slots = fleet_slot_shards(N).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while slots
        .iter()
        .any(|slot| workflow_ids_in(&host.slot_file(*slot), "slot_dag").is_empty())
    {
        assert!(Instant::now() < deadline, "a slot never fired");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        !schedule_names(&host.control).contains(&"slot_dag".to_owned()),
        "the control file holds no code schedule"
    );
    let mut every_id = Vec::new();
    for slot in &slots {
        let file = host.slot_file(*slot);
        assert_eq!(
            schedule_names(&file),
            vec!["slot_dag".to_owned()],
            "{slot:?}"
        );
        let off_default = (*slot != slots[0]).then_some(*slot);
        let key = off_default.map_or_else(
            || "slot_dag".to_owned(),
            |slot| format!("slot_dag@{}", slot.as_i32()),
        );
        for workflow_id in workflow_ids_in(&file, "slot_dag") {
            assert!(
                workflow_id.starts_with(&format!("sched:{key}:")),
                "{slot:?}: {workflow_id}"
            );
            every_id.push(workflow_id);
        }
        for exec in runs_in(&file, "slot_dag") {
            assert_eq!(exec.parse::<ExecutionId>().unwrap().shard(), *slot);
        }
        let id = autumn_harvest_sqlite::schedule_id_on("slot_dag", off_default);
        let response = host
            .client
            .get(&format!("/harvest/admin/schedules/{id}"))
            .send()
            .await;
        response.assert_ok();
        let entry: Value = response.json();
        assert_eq!(entry["id"], id.to_string(), "{entry}");
        assert_eq!(entry["name"], "slot_dag", "{entry}");
    }
    let count = every_id.len();
    every_id.sort();
    every_id.dedup();
    assert_eq!(every_id.len(), count, "no two fires share a workflow id");
    for slot in &slots {
        let harvest = slot_harvest(&host, *slot).await;
        let exec = runs_in(&host.slot_file(*slot), "slot_dag")
            .pop()
            .expect("a run");
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{exec}"),
            |body| body["execution"]["state"] == "COMPLETED",
        )
        .await;
        assert_replays(&harvest, &exec, slot_dag_workflow_info()).await;
    }
    host.close_all().await;
}

/// A slot count `n` and its doubling where the home slot of `slot_dag`
/// moves onto a new slot.
fn a_widening_that_moves_slot_dag() -> (u32, ShardId, ShardId) {
    (0..14)
        .map(|power| 1_u32 << power)
        .find_map(|n| {
            let before = router(n).pick_for_dag("slot_dag");
            let after = router(n * 2).pick_for_dag("slot_dag");
            (before != after).then_some((n, before, after))
        })
        .expect("a widening moves the DAG")
}

/// The home slot of a DAG schedule survives a restart, and a widening moves
/// it onto the new slot only. The open of the old home collects its stale
/// row before its driver runs, so the DAG never holds two rows. Twin of the
/// Postgres `dag_home_shard_is_stable_across_restart_and_widening`.
#[tokio::test(flavor = "multi_thread")]
async fn dag_home_shard_is_stable_across_restart_and_widening() {
    let (n, home, moved) = a_widening_that_moves_slot_dag();
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let schedule = dag_schedule(Duration::from_secs(3600));
    let with = |count: u32| plugin(count, &control).workflow_schedule(schedule.clone());
    let rows_on = |host: &Host, count: u32| -> Vec<(ShardId, usize)> {
        fleet_slot_shards(count)
            .unwrap()
            .into_iter()
            .map(|slot| (slot, schedule_names(&host.slot_file(slot)).len()))
            .filter(|(_, rows)| *rows > 0)
            .collect()
    };

    // Pinned to exactly one slot.
    let host = boot_plugin(dir.path(), "a", with(n));
    assert_eq!(rows_on(&host, n), vec![(home, 1)], "the first boot");
    assert_eq!(schedule_names(&host.control), Vec::<String>::new());
    stop(host).await;

    // A restart keeps the same home, with one row.
    let host = boot_plugin(dir.path(), "a", with(n));
    assert_eq!(rows_on(&host, n), vec![(home, 1)], "the restart");
    stop(host).await;

    // The widening moves the DAG onto the new slot. The old home collects
    // its stale row when it opens.
    let host = boot_plugin(dir.path(), "a", with(n * 2));
    assert!(!fleet_slot_shards(n).unwrap().contains(&moved));
    assert_eq!(
        schedule_names(&host.slot_file(moved)),
        vec!["slot_dag".to_owned()]
    );
    let _old = slot_harvest(&host, home).await;
    assert_eq!(rows_on(&host, n * 2), vec![(moved, 1)], "the widening");
    host.close_all().await;
}

/// A doubling of the slot set moves a DAG name only onto a new slot,
/// never between two old slots. So the collection on the old home is
/// enough. Twin of the Postgres `dag_widening_only_moves_names_onto_the_new_shard`.
#[test]
fn dag_widening_only_moves_names_onto_the_new_slot() {
    let names: Vec<String> = (0..200).map(|i| format!("dag-{i}")).collect();
    for power in 0..10 {
        let n = 1_u32 << power;
        let before = router(n);
        let after = router(n * 2);
        let old = fleet_slot_shards(n).unwrap();
        let mut moved = 0usize;
        for name in &names {
            let from = before.pick_for_dag(name);
            let to = after.pick_for_dag(name);
            if from != to {
                moved += 1;
                assert!(
                    !old.contains(&to),
                    "{name} moved from {from:?} to the old slot {to:?} at n = {n}"
                );
            }
        }
        assert!(moved > 0, "a doubling to {} moves some names", n * 2);
    }
}

/// The first boot in slot mode moves each code schedule off the control
/// file. The delete on the control file comes first, so the control file
/// fires no slot that the slot file fires too. A pause and its reason move
/// with the row.
#[tokio::test(flavor = "multi_thread")]
async fn a_code_schedule_moves_off_the_control_file_without_a_double_fire() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let single = || {
        HarvestPlugin::new()
            .workflows(workflows![slot_flow, napper])
            .activities(activities![whereami])
            .workflow_schedule(every_second("slot_flow").with_input(json!(false)))
            .workflow_schedule(every_second("napper").with_input(json!(0)))
            .sqlite_path(&control)
            .api("/harvest")
    };

    // One file: the control file fires the schedule.
    let host = boot_plugin(dir.path(), "a", single());
    let deadline = Instant::now() + Duration::from_secs(15);
    while workflow_ids_in(&control, "slot_flow").is_empty() {
        assert!(Instant::now() < deadline, "the control file never fired");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let napper_id = autumn_harvest_sqlite::schedule_id("napper");
    host.client
        .post(&format!("/harvest/admin/schedules/{napper_id}/pause"))
        .json(&json!({ "reason": "incident 7" }))
        .send()
        .await
        .assert_ok();
    stop(host).await;

    // Slot mode: the first slot fires the schedule, and the control file
    // keeps no row of it.
    let host = boot_plugin(dir.path(), "a", single().sqlite_slots(N));
    let first = host.slot_file(fleet_slot_shards(N).unwrap()[0]);
    assert_eq!(
        schedule_names(&host.control),
        Vec::<String>::new(),
        "the control file"
    );
    let before = workflow_ids_in(&control, "slot_flow");
    let deadline = Instant::now() + Duration::from_secs(15);
    while workflow_ids_in(&first, "slot_flow").len() < 2 {
        assert!(Instant::now() < deadline, "the first slot never fired");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        workflow_ids_in(&control, "slot_flow"),
        before,
        "the control file fires no more"
    );
    let on_slot = workflow_ids_in(&first, "slot_flow");
    assert!(
        on_slot.iter().all(|id| !before.contains(id)),
        "no slot fires twice: {before:?} {on_slot:?}"
    );
    let paused = schedules_in(&first)
        .into_iter()
        .find(|row| row.workflow_name == "napper")
        .expect("the paused schedule moved");
    assert!(paused.paused);
    assert_eq!(paused.pause_reason.as_deref(), Some("incident 7"));
    assert!(workflow_ids_in(&first, "napper").is_empty(), "paused");
    let entry: Value = host
        .client
        .get(&format!("/harvest/admin/schedules/{napper_id}"))
        .send()
        .await
        .json();
    assert_eq!(entry["is_paused"], true, "{entry}");
    for exec in runs_in(&first, "slot_flow") {
        assert_eq!(
            exec.parse::<ExecutionId>().unwrap().shard(),
            fleet_slot_shards(N).unwrap()[0]
        );
    }
    let exec = runs_in(&first, "slot_flow").pop().expect("a run");
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    assert_replays(
        &slot_harvest(&host, fleet_slot_shards(N).unwrap()[0]).await,
        &exec,
        slot_flow_info(),
    )
    .await;
    host.close_all().await;
}

/// A PATCH of a code schedule on a slot file sets an override, as on the
/// control file. So the edit outlives the next open of the slot file, which
/// registers the code value again. A delete is refused, as on the control
/// file.
#[tokio::test(flavor = "multi_thread")]
async fn a_patch_of_a_code_schedule_on_a_slot_file_outlives_a_restart() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let slots = || {
        HarvestPlugin::new()
            .workflows(workflows![napper])
            .workflow_schedule(
                WorkflowSchedule::new("napper", Schedule::Interval(Duration::from_secs(3600)))
                    .with_input(json!(0)),
            )
            .sqlite_path(&control)
            .api("/harvest")
            .sqlite_slots(N)
    };
    let id = autumn_harvest_sqlite::schedule_id("napper");
    let path = format!("/harvest/admin/schedules/{id}");

    let host = boot_plugin(dir.path(), "a", slots());
    let patched = host
        .client
        .patch(&path)
        .json(&json!({ "schedule_expr": "interval:7200", "reason": "slow down" }))
        .send()
        .await;
    patched.assert_ok();
    assert_eq!(patched.json::<Value>()["schedule_expr"], "interval:7200");
    let deleted = host.client.delete(&path).send().await;
    deleted.assert_status(400);
    deleted.assert_body_contains("workflow_schedule");
    stop(host).await;

    let host = boot_plugin(dir.path(), "a", slots());
    let entry: Value = host.client.get(&path).send().await.json();
    assert_eq!(entry["schedule_expr"], "interval:7200", "{entry}");
    host.close_all().await;
}

/// The move into slot mode carries the pause of an `all_writable_shards`
/// schedule to every slot that it targets, not only to its home slot. So
/// no slot fires the paused schedule. Each slot takes the state once: a
/// slot that opens again keeps a later operator change.
#[tokio::test(flavor = "multi_thread")]
async fn a_paused_all_writable_shards_schedule_stays_paused_on_every_slot() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let schedule = || dag_schedule(Duration::from_secs(1)).with_all_writable_shards();
    let single = HarvestPlugin::new()
        .activities(activities![slot_step])
        .dags(dags![slot_dag])
        .workflow_schedule(schedule())
        .sqlite_path(&control)
        .api("/harvest");

    let host = boot_plugin(dir.path(), "a", single);
    let id = autumn_harvest_sqlite::schedule_id("slot_dag");
    host.client
        .post(&format!("/harvest/admin/schedules/{id}/pause"))
        .json(&json!({ "reason": "incident 9" }))
        .send()
        .await
        .assert_ok();
    stop(host).await;

    let host = boot_plugin(
        dir.path(),
        "a",
        plugin(N, &control).workflow_schedule(schedule()),
    );
    let slots = fleet_slot_shards(N).unwrap();
    // A fresh row fires within a second, so three seconds show a leak.
    tokio::time::sleep(Duration::from_secs(3)).await;
    for slot in &slots {
        let file = host.slot_file(*slot);
        let row = schedules_in(&file)
            .into_iter()
            .find(|row| row.workflow_name == "slot_dag")
            .unwrap_or_else(|| panic!("{slot:?} holds no row"));
        assert!(row.paused, "{slot:?} lost the pause");
        assert_eq!(row.pause_reason.as_deref(), Some("incident 9"), "{slot:?}");
        assert!(
            workflow_ids_in(&file, "slot_dag").is_empty(),
            "{slot:?} fired a paused schedule"
        );
    }

    // An operator resumes one slot. Its next open keeps the resume.
    let other = slots[1];
    let other_id = autumn_harvest_sqlite::schedule_id_on("slot_dag", Some(other));
    host.client
        .post(&format!("/harvest/admin/schedules/{other_id}/resume"))
        .send()
        .await
        .assert_ok();
    host.close_open().await;
    let _reopened = slot_harvest(&host, other).await;
    let row = schedules_in(&host.slot_file(other))
        .into_iter()
        .find(|row| row.workflow_name == "slot_dag")
        .expect("the row");
    assert!(!row.paused, "a reopen restored the old pause");
    host.close_all().await;
}

/// A plain workflow schedule with `all_writable_shards` fails the build,
/// as `try_build` fails it on Postgres. Only a DAG schedule and the
/// liveness canary may set it.
#[test]
fn a_plain_all_writable_shards_schedule_is_refused_at_build() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = HarvestPlugin::new()
        .workflows(workflows![slot_flow])
        .activities(activities![whereami])
        .workflow_schedule(every_second("slot_flow").with_all_writable_shards())
        .sqlite_slots(4)
        .sqlite_path(dir.path().join("one.harvest.db"));
    let refused = boot_refusal(dir.path(), plugin, false).expect("the build is refused");
    assert!(
        refused.contains("only supported for DAG schedules"),
        "{refused}"
    );
}

/// Mirrors `erasing_a_source_reaches_a_trigger_target_on_another_shard`.
///
/// A fires row in the file of slot A names a target in slot B. The erasure
/// of the source opens the file of slot B and erases the target there.
/// Today each trigger target starts in the file of its source, so the test
/// writes the fires row by hand.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_reaches_a_trigger_target_in_another_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let (home, away) = (slot(4096), slot(8192));
    let source = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", home, "erase-src"),
        json!(false),
    )
    .await;
    let router = router(4);
    let (trigger, key) = (0..10_000)
        .map(|_| {
            let trigger = uuid::Uuid::new_v4();
            (trigger, format!("completion-trigger-{trigger}-{source}"))
        })
        .find(|(_, key)| router.pick_for_new_workflow("slot_flow", key) == away)
        .expect("a trigger whose target key routes to the away slot");
    let target = start(&host.client, "slot_flow", &key, json!(false)).await;
    for exec in [&source, &target] {
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{exec}"),
            |body| body["execution"]["state"] == "COMPLETED",
        )
        .await;
    }
    assert_eq!(
        runs_in(&host.slot_file(away), "slot_flow"),
        vec![target.clone()]
    );
    let fires = rusqlite::Connection::open(host.slot_file(home)).unwrap();
    fires.busy_timeout(Duration::from_secs(5)).unwrap();
    fires
        .execute(
            "INSERT INTO harvest_completion_trigger_fires (source_exec_id, trigger_id, \
               fired_at_us, target_shard, target_workflow_name) \
             VALUES (?1, ?2, 0, ?3, 'slot_flow')",
            rusqlite::params![source, trigger.to_string(), away.as_i32()],
        )
        .unwrap();

    let response = host
        .client
        .post(&format!("/harvest/workflows/{source}/erase-payloads"))
        .json(&json!({ "reason": "gdpr" }))
        .send()
        .await;

    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(
        body["trigger_targets"][0]["trigger_id"],
        json!(trigger.to_string()),
        "{body}"
    );
    assert_eq!(
        body["trigger_targets"][0]["outcome"]["execution_id"],
        json!(target),
        "{body}"
    );
    let away_file = rusqlite::Connection::open(host.slot_file(away)).unwrap();
    away_file.busy_timeout(Duration::from_secs(5)).unwrap();
    let input: String = away_file
        .query_row(
            "SELECT input_json FROM harvest_executions WHERE exec_id = ?1",
            [&target],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&input).unwrap(),
        json!({ "_harvest_erased": true }),
        "the target in the away slot file is a tombstone"
    );
    host.close_all().await;
}

/// The path under `dir` of the Harvest file of `slot`, for a deployment of
/// `shard_count` slots on the control file `{name}.harvest.db`. A boot on a
/// scratch directory shows the layout, so no boot on `dir` is needed.
async fn slot_file_under(dir: &Path, name: &str, shard_count: u32, slot: ShardId) -> PathBuf {
    let scratch = tempfile::tempdir().unwrap();
    let host = boot(scratch.path(), name, shard_count, None);
    let file = host.slot_file(slot);
    stop(host).await;
    dir.join(
        file.strip_prefix(scratch.path())
            .expect("under the scratch directory"),
    )
}

/// The plugin of a single-file app on `control`, with a `napper` schedule
/// every second.
fn napper_app(control: &Path) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![napper])
        .workflow_schedule(every_second("napper").with_input(json!(0)))
        .sqlite_path(control)
        .api("/harvest")
}

/// A boot that stops after the control file gave up a code schedule, and
/// before its slot took it, loses no operator state. The control file keeps
/// the state, so the next boot gives the slot the pause, its reason and the
/// override. The schedule never fires in between.
#[tokio::test(flavor = "multi_thread")]
async fn a_boot_that_stops_before_the_slot_takes_a_schedule_keeps_its_pause() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let id = autumn_harvest_sqlite::schedule_id("napper");

    let host = boot_plugin(dir.path(), "a", napper_app(&control));
    host.client
        .patch(&format!("/harvest/admin/schedules/{id}"))
        .json(&json!({ "input": 1, "reason": "shorter naps" }))
        .send()
        .await
        .assert_ok();
    host.client
        .post(&format!("/harvest/admin/schedules/{id}/pause"))
        .json(&json!({ "reason": "incident 7" }))
        .send()
        .await
        .assert_ok();
    stop(host).await;

    // A directory in place of the first slot file fails its open. So the
    // boot stops after the control file commits the move.
    let first = fleet_slot_shards(N).unwrap()[0];
    let file = slot_file_under(dir.path(), "a", N, first).await;
    std::fs::create_dir_all(&file).unwrap();
    let refused = boot_refusal(dir.path(), napper_app(&control).sqlite_slots(N), false);
    assert!(refused.is_some(), "the boot opens the blocked slot file");
    assert_eq!(
        schedule_names(&control),
        Vec::<String>::new(),
        "the control file gave up the row"
    );
    std::fs::remove_dir(&file).unwrap();

    let host = boot_plugin(dir.path(), "a", napper_app(&control).sqlite_slots(N));
    // A fresh row fires within a second, so three seconds show a leak.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let row = schedules_in(&file)
        .into_iter()
        .find(|row| row.workflow_name == "napper")
        .expect("the slot registers the schedule");
    assert!(row.paused, "the slot lost the pause");
    assert_eq!(row.pause_reason.as_deref(), Some("incident 7"));
    let over = SqliteReader::open(&file)
        .unwrap()
        .schedule_override("napper")
        .unwrap()
        .expect("the override moved");
    assert_eq!(over.reason.as_deref(), Some("shorter naps"));
    assert!(
        workflow_ids_in(&file, "napper").is_empty(),
        "the slot fired a paused schedule"
    );
    host.close_all().await;
}

/// The slot takes the moved state once. An operator resume on the slot
/// after the move outlives a restart, so the restart does not restore the
/// old pause.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_on_a_slot_after_the_move_outlives_a_restart() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let id = autumn_harvest_sqlite::schedule_id("napper");

    let host = boot_plugin(dir.path(), "a", napper_app(&control));
    host.client
        .post(&format!("/harvest/admin/schedules/{id}/pause"))
        .json(&json!({ "reason": "incident 7" }))
        .send()
        .await
        .assert_ok();
    stop(host).await;

    let host = boot_plugin(dir.path(), "a", napper_app(&control).sqlite_slots(N));
    let file = host.slot_file(fleet_slot_shards(N).unwrap()[0]);
    let row = schedules_in(&file)
        .into_iter()
        .find(|row| row.workflow_name == "napper")
        .expect("the row moved");
    assert!(row.paused, "the pause moved");
    host.client
        .post(&format!("/harvest/admin/schedules/{id}/resume"))
        .send()
        .await
        .assert_ok();
    stop(host).await;

    let host = boot_plugin(dir.path(), "a", napper_app(&control).sqlite_slots(N));
    let row = schedules_in(&file)
        .into_iter()
        .find(|row| row.workflow_name == "napper")
        .expect("the row");
    assert!(!row.paused, "a restart restored the old pause");
    assert_eq!(row.pause_reason, None);
    host.close_all().await;
}
