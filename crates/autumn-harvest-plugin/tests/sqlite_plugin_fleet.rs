//! Per-tenant Harvest in a SQLite fleet app (issue #2472).
//!
//! Each test boots a real app on a temp directory: a control database, a
//! tenant fleet and the plugin with `sqlite_per_tenant()`. No Postgres and
//! no Docker run.
//!
//! ```bash
//! cargo test -p autumn-harvest-plugin --features sqlite --test sqlite_plugin_fleet
//! ```

#![cfg(feature = "sqlite")]
// The `#[workflow]` and `#[activity]` macros need an `async fn`. The
// activity macro reads an unused, underscore-named input.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayReport, ReplayStatus, WorkflowReplayer};
use autumn_harvest_agent::{
    AGENT_WORKFLOW_NAME, AgentError, AgentHarness, AgentId, AgentMemory, AgentModel, AgentOp,
    AgentProfile, ChatMessage, ChatRequest, ChatResponse, ContentPart, InMemoryMemoryStore,
    InMemoryOverlayStore, StopReason, TokenUsage, agent_info,
};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{
    ExecutionFilter, ExecutionSummary, HarvestFleet, HarvestSqlite, HarvestSqliteError,
    HarvestTenant, SqliteError, StartOptions, agent,
};
use autumn_web::config::{AutumnConfig, DatabaseConfig, DatabaseFleetConfig};
use autumn_web::db::fleet::DatabaseFleet;
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[path = "support/wire_contract.rs"]
mod wire_contract;

#[path = "support/change_stream.rs"]
mod change_stream;

#[path = "sqlite_plugin_fleet/change_stream_parity.rs"]
mod change_stream_parity;

/// Names the tenant whose driver runs it.
#[activity]
async fn whoami(_ctx: &ActivityContext, _input: Value) -> Result<String, String> {
    Ok(HarvestTenant::current().map_or_else(|| "control".to_owned(), |key| key.name()))
}

#[workflow]
async fn tenant_flow(ctx: &WorkflowContext, wait: bool) -> Result<Value, String> {
    let who: String = ctx
        .execute_activity(&whoami_info(), json!(null))
        .await
        .map_err(|error| error.to_string())?;
    if wait {
        ctx.wait_for_signal("go")
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(json!({ "who": who }))
}

struct Fixture {
    dir: tempfile::TempDir,
    fleet: DatabaseFleet,
    client: TestClient,
}

fn fleet(root: &Path, mode: &str) -> DatabaseFleet {
    let config: DatabaseFleetConfig = serde_json::from_value(json!({
        "mode": mode,
        "root": root.display().to_string(),
        "max_open": 8,
        "pool_size": 2,
        "create_on_demand": true,
        "idle_close_secs": 0,
    }))
    .expect("fleet config");
    DatabaseFleet::builder(config).build().expect("fleet")
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![tenant_flow])
        .activities(activities![whoami])
        .sqlite_per_tenant()
        .api("/harvest")
}

fn boot(profile: &str) -> Fixture {
    boot_with(profile, "tenant", &[])
}

/// Boot an app on a fresh fleet. Each tenant in `open` is open before the
/// plugin starts.
fn boot_with(profile: &str, mode: &str, open: &[&str]) -> Fixture {
    boot_plugin(profile, mode, open, plugin())
}

fn boot_plugin(profile: &str, mode: &str, open: &[&str], plugin: HarvestPlugin) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let mut config = AutumnConfig::default();
    let url = format!("sqlite://{}", dir.path().join("control.db").display());
    config.database.url = Some(url.clone());
    let control = autumn_web::db::create_pool(&DatabaseConfig {
        url: Some(url),
        ..DatabaseConfig::default()
    })
    .expect("control pool")
    .expect("a url gives a pool");
    let fleet = fleet(&dir.path().join("fleet"), mode);
    for tenant in open {
        let key = fleet.key_for(tenant).expect("key");
        let opened = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("runtime")
                        .block_on(fleet.provision(&key))
                })
                .join()
                .expect("provision thread")
        });
        // The fleet keeps the database open after the handle drops.
        drop(opened.expect("provision"));
    }
    let client = TestApp::new()
        .config(config)
        .profile(profile)
        .with_db(control)
        .with_fleet(fleet.clone())
        .plugin(plugin)
        .build();
    Fixture { dir, fleet, client }
}

/// Create each tenant database, as an app does before it serves a tenant.
async fn provision(fleet: &DatabaseFleet, tenants: &[&str]) {
    for tenant in tenants {
        drop(
            fleet
                .provision(&key(fleet, tenant))
                .await
                .expect("provision"),
        );
    }
}

fn key(fleet: &DatabaseFleet, tenant: &str) -> FleetDbKey {
    fleet.key_for(tenant).expect("tenant key")
}

/// `acme.db` gives `acme.harvest.db`.
fn harvest_file(fleet: &DatabaseFleet, tenant: &str) -> PathBuf {
    let db = fleet.path_of(&key(fleet, tenant));
    let stem = db.file_stem().unwrap().to_string_lossy().into_owned();
    db.with_file_name(format!("{stem}.harvest.db"))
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

async fn start(client: &TestClient, tenant: &str, wait: bool) -> String {
    let response = client
        .post(&format!(
            "/harvest/tenants/{tenant}/workflows/tenant_flow/start"
        ))
        .json(&json!({ "input": wait }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().unwrap().to_owned()
}

async fn completed(client: &TestClient, tenant: &str, exec: &str) -> Value {
    let body = wait_for(
        client,
        &format!("/harvest/tenants/{tenant}/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    body["execution"]["output"].clone()
}

async fn list_len(client: &TestClient, path: &str) -> usize {
    let response = client.get(path).send().await;
    response.assert_ok();
    let body: Value = response.json();
    body.as_array().map_or(0, Vec::len)
}

/// Each tenant runs its runs in its own file, on its own driver.
#[tokio::test(flavor = "multi_thread")]
async fn each_open_tenant_runs_its_own_harvest_file() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme", "bee"]).await;

    let acme = start(&fx.client, "acme", false).await;
    let bee = start(&fx.client, "bee", false).await;
    assert_eq!(
        completed(&fx.client, "acme", &acme).await["who"],
        "tenant:acme"
    );
    assert_eq!(
        completed(&fx.client, "bee", &bee).await["who"],
        "tenant:bee"
    );

    assert!(harvest_file(&fx.fleet, "acme").exists());
    assert!(harvest_file(&fx.fleet, "bee").exists());
    // No tenant sees another tenant's runs. The control Harvest has none.
    assert_eq!(
        list_len(&fx.client, "/harvest/tenants/acme/workflows").await,
        1
    );
    assert_eq!(
        list_len(&fx.client, "/harvest/tenants/bee/workflows").await,
        1
    );
    assert_eq!(list_len(&fx.client, "/harvest/workflows").await, 0);
    // Each tenant route reads its own tenant. A second id segment works.
    let by_tenant = fx
        .client
        .get(&format!("/harvest/tenants/acme/workflows/{acme}/history"))
        .send()
        .await;
    by_tenant.assert_ok();
    let missing = fx
        .client
        .get(&format!("/harvest/tenants/bee/workflows/{acme}"))
        .send()
        .await;
    missing.assert_status(404);

    // A control run has no tenant.
    let response = fx
        .client
        .post("/harvest/workflows/tenant_flow/start")
        .json(&json!({ "input": false }))
        .send()
        .await;
    response.assert_status(201);
    let control: Value = response.json();
    let control = control["execution_id"].as_str().unwrap().to_owned();
    let output = wait_for(
        &fx.client,
        &format!("/harvest/workflows/{control}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    assert_eq!(output["execution"]["output"]["who"], "control");

    // A Harvest file never reads as a fleet database.
    let listed = fx.fleet.list().await.expect("list");
    assert_eq!(listed.len(), 2, "{listed:?}");
    // The control Harvest stays next to the control database.
    assert!(fx.dir.path().join("control.harvest.db").exists());
    fx.fleet.close_all().await;
}

/// App code gets a tenant handle that keeps the tenant open.
#[tokio::test(flavor = "multi_thread")]
async fn app_code_starts_a_run_in_one_tenant() {
    let fx = boot("dev");
    let harvest = fx
        .client
        .state()
        .extension::<HarvestFleet>()
        .expect("the plugin installs HarvestFleet");

    let tenant = harvest.open_for("acme").await.expect("open acme");
    assert_eq!(tenant.path(), harvest_file(&fx.fleet, "acme"));
    let started = tenant
        .start("tenant_flow", json!(false), StartOptions::new())
        .await
        .expect("start");
    let output = completed(&fx.client, "acme", &started.exec_id.to_string()).await;
    assert_eq!(output["who"], "tenant:acme");

    assert_eq!(tenant.tenant(), Some(&key(&fx.fleet, "acme")));
    // The fleet owns the tenant driver, so a handle cannot stop it.
    assert!(tenant.shutdown().await.is_err());

    // The fleet counts a tenant idle when only its own lease is left. A
    // caller's handle adds one. The plugin's registry adds none.
    let leases = || {
        let lease = fx.fleet.get_open(&key(&fx.fleet, "acme")).unwrap().lease();
        std::sync::Arc::strong_count(&lease) - 1
    };
    assert_eq!(leases(), 2, "the fleet and the caller's handle");
    assert_eq!(harvest.open_tenants(), vec![key(&fx.fleet, "acme")]);
    drop(tenant);
    assert_eq!(leases(), 1, "the registry holds no lease");
    fx.fleet.close_all().await;
}

/// A close stops the tenant's driver and frees its writer lock. The next
/// open resumes the run from the file.
#[tokio::test(flavor = "multi_thread")]
async fn a_close_stops_the_driver_and_a_reopen_resumes() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme"]).await;
    let exec = start(&fx.client, "acme", true).await;
    wait_for(
        &fx.client,
        &format!("/harvest/tenants/acme/workflows/{exec}/history"),
        |body| {
            body["events"]
                .as_array()
                .is_some_and(|events| events.iter().any(|e| e["type"] == "ActivityCompleted"))
        },
    )
    .await;

    fx.fleet.close(&key(&fx.fleet, "acme")).await;
    let harvest = fx.client.state().extension::<HarvestFleet>().unwrap();
    assert_eq!(harvest.open_tenants(), Vec::<FleetDbKey>::new());
    // The writer lock is free, so the driver has stopped.
    let path = harvest_file(&fx.fleet, "acme");
    drop(autumn_harvest_sqlite::SqliteRuntime::open(&path).expect("the lock is free"));

    let signal = fx
        .client
        .post(&format!("/harvest/tenants/acme/workflows/{exec}/signal/go"))
        .json(&json!({}))
        .send()
        .await;
    // A signal answers `202`, as on Postgres (issue #2489).
    signal.assert_status(202);
    assert_eq!(
        completed(&fx.client, "acme", &exec).await["who"],
        "tenant:acme"
    );
    fx.fleet.close_all().await;
}

/// A tenant delete erases its workflow history too.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_removes_the_tenant_harvest_file() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme"]).await;
    let exec = start(&fx.client, "acme", false).await;
    completed(&fx.client, "acme", &exec).await;
    let path = harvest_file(&fx.fleet, "acme");
    assert!(path.exists());
    let sibling = |suffix: &str| PathBuf::from(format!("{}{suffix}", path.display()));
    // A clean close removes the WAL files. Stubs prove the delete removes
    // each sidecar itself.
    fx.fleet.close(&key(&fx.fleet, "acme")).await;
    for suffix in ["-wal", "-shm", "-journal"] {
        std::fs::write(sibling(suffix), b"stub").unwrap();
    }

    assert!(
        fx.fleet
            .delete(&key(&fx.fleet, "acme"))
            .await
            .expect("delete")
    );
    for suffix in ["", "-wal", "-shm", "-journal"] {
        assert!(!sibling(suffix).exists(), "{suffix} survived the delete");
    }
    // The writer lock file stays, as the lock module requires.
    assert!(sibling(".lock").exists());
    let harvest = fx.client.state().extension::<HarvestFleet>().unwrap();
    assert_eq!(harvest.open_tenants(), Vec::<FleetDbKey>::new());
    fx.fleet.close_all().await;
}

/// The tenant routes sit behind the #1802 mutation gate.
#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_tenant_mutation_outside_dev_is_refused() {
    // `test` is not `dev`, so the gate is closed. `prod` would also check
    // the `Host` header, which this test does not exercise.
    let fx = boot("test");
    provision(&fx.fleet, &["acme"]).await;
    let response = fx
        .client
        .post("/harvest/tenants/acme/workflows/tenant_flow/start")
        .json(&json!({ "input": false }))
        .send()
        .await;
    response.assert_status(401);
    // A read still answers.
    fx.client
        .get("/harvest/tenants/acme/workflows")
        .send()
        .await
        .assert_ok();
    fx.fleet.close_all().await;
}

/// The read routes and Vantage serve one tenant's file, and keep the admin
/// gate on a tenant route (issue #2468).
#[tokio::test(flavor = "multi_thread")]
async fn tenant_read_routes_and_vantage_read_only_the_tenant_file() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme", "bee"]).await;
    let acme = start(&fx.client, "acme", false).await;
    completed(&fx.client, "acme", &acme).await;

    let count: Value = fx
        .client
        .get("/harvest/tenants/acme/workflows/count")
        .send()
        .await
        .json();
    assert_eq!(count["total"], 1, "{count}");
    let other: Value = fx
        .client
        .get("/harvest/tenants/bee/workflows/count")
        .send()
        .await
        .json();
    assert_eq!(other["total"], 0, "{other}");
    fx.client
        .get(&format!("/harvest/tenants/acme/workflows/{acme}/timeline"))
        .send()
        .await
        .assert_ok();
    fx.client
        .get(&format!("/harvest/tenants/bee/workflows/{acme}/stack"))
        .send()
        .await
        .assert_status(404);
    let page = fx
        .client
        .get("/harvest/tenants/acme/ui/workflows")
        .send()
        .await;
    page.assert_ok();
    let page = String::from_utf8(page.body.clone()).unwrap();
    assert!(page.contains(&format!("workflows/{acme}")), "{page}");
    fx.fleet.close_all().await;

    let fx = boot("test");
    provision(&fx.fleet, &["acme"]).await;
    let logs = fx
        .client
        .get(&format!("/harvest/tenants/acme/workflows/{acme}/logs"))
        .send()
        .await;
    logs.assert_status(401);
    fx.fleet.close_all().await;
}

/// Store one dead letter of the run `exec` in the Harvest file `file`.
/// Return its id.
fn dead_letter(file: &Path, exec: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    rusqlite::Connection::open(file)
        .unwrap()
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at, owner, severity, workflow_name, \
                quota_key) \
             VALUES (?1, ?2, 'default', 'workflow', ?3, NULL, '{}', 'boom', 1, 0, \
                     NULL, NULL, 'tenant_flow', NULL)",
            rusqlite::params![id, uuid::Uuid::new_v4().to_string(), exec],
        )
        .unwrap();
    id
}

/// The ids of the dead letters that `path` lists.
async fn dead_letter_ids(client: &TestClient, path: &str) -> Vec<String> {
    let response = client.get(path).send().await;
    response.assert_ok();
    let body: Value = response.json();
    body.as_array()
        .expect("a plain array")
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect()
}

/// The dead-letter routes of a tenant read and change only the file of the
/// tenant. The control routes read the control file.
#[tokio::test(flavor = "multi_thread")]
async fn the_dead_letter_routes_serve_each_tenant_file() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme", "bee"]).await;
    let acme = start(&fx.client, "acme", true).await;
    let bee = start(&fx.client, "bee", true).await;
    let acme_row = dead_letter(&harvest_file(&fx.fleet, "acme"), &acme);
    let bee_row = dead_letter(&harvest_file(&fx.fleet, "bee"), &bee);

    assert_eq!(
        dead_letter_ids(&fx.client, "/harvest/tenants/acme/dead-letters").await,
        std::slice::from_ref(&acme_row)
    );
    assert_eq!(
        dead_letter_ids(&fx.client, "/harvest/tenants/bee/dead-letters").await,
        std::slice::from_ref(&bee_row)
    );
    assert!(
        dead_letter_ids(&fx.client, "/harvest/dead-letters")
            .await
            .is_empty(),
        "the control file holds no tenant row"
    );
    let aggregate: Value = fx
        .client
        .get("/harvest/tenants/acme/dead-letters/aggregate?group_by=workflow_name")
        .send()
        .await
        .json();
    assert_eq!(aggregate["total"], 1, "{aggregate}");

    let other = fx
        .client
        .post("/harvest/tenants/bee/dead-letters/discard")
        .json(&json!({ "dead_letter_id": acme_row }))
        .send()
        .await;
    other.assert_ok();
    assert_eq!(other.json::<Value>()["matched"], 0, "bee cannot see acme");
    fx.client
        .post(&format!(
            "/harvest/tenants/bee/dead-letters/{acme_row}/replay"
        ))
        .send()
        .await
        .assert_status(404);
    fx.client
        .post(&format!(
            "/harvest/tenants/acme/dead-letters/{acme_row}/replay"
        ))
        .send()
        .await
        .assert_status(202);
    assert_eq!(
        dead_letter_ids(&fx.client, "/harvest/tenants/acme/dead-letters").await,
        Vec::<String>::new()
    );
    assert_eq!(
        dead_letter_ids(&fx.client, "/harvest/tenants/bee/dead-letters").await,
        [bee_row]
    );
    fx.fleet.close_all().await;
}

/// The circuit and rate-limit routes serve each tenant from its own file. A
/// baseline set on one tenant is absent from the list of another.
#[tokio::test(flavor = "multi_thread")]
async fn the_rate_limit_routes_serve_each_tenant_file() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme", "bee"]).await;
    fx.client
        .post("/harvest/tenants/acme/admin/rate-limits/noisy")
        .json(&json!({ "refill_rate": 2.0, "burst": 3.0 }))
        .send()
        .await
        .assert_ok();
    let acme: Value = fx
        .client
        .get("/harvest/tenants/acme/admin/rate-limits")
        .send()
        .await
        .json();
    let keys: Vec<&str> = acme
        .as_array()
        .expect("an array")
        .iter()
        .filter_map(|row| row["key"].as_str())
        .collect();
    assert_eq!(keys, ["noisy"], "{acme}");
    let bee: Value = fx
        .client
        .get("/harvest/tenants/bee/admin/rate-limits")
        .send()
        .await
        .json();
    assert_eq!(bee, json!([]), "the baseline stays in the acme file");
    let circuits: Value = fx
        .client
        .get("/harvest/tenants/bee/admin/circuits")
        .send()
        .await
        .json();
    assert_eq!(circuits, json!([]), "no activity declares a breaker");
    fx.client
        .get("/harvest/tenants/bee/admin/circuits/whoami")
        .send()
        .await
        .assert_status(404);
    fx.client
        .delete("/harvest/tenants/bee/admin/rate-limits/whoami/override")
        .send()
        .await
        .assert_status(404);
    fx.fleet.close_all().await;
}

/// Post a gate of `tenant_flow` to `path`, and return its id.
async fn gate_tenant_flow(client: &TestClient, path: &str, reason: &str) -> String {
    let response = client
        .post(path)
        .json(&json!({
            "scope_kind": "workflow_name",
            "scope_value": "tenant_flow",
            "reason": reason,
        }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["id"].as_str().expect("a gate id").to_owned()
}

/// The status and the body of a start of `tenant_flow` on `tenant`.
async fn try_start(client: &TestClient, tenant: &str) -> (u16, Value) {
    let response = client
        .post(&format!(
            "/harvest/tenants/{tenant}/workflows/tenant_flow/start"
        ))
        .json(&json!({ "input": false }))
        .send()
        .await;
    let status = response.status.as_u16();
    (
        status,
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

/// A gate that the control route sets blocks a start in each tenant file.
/// The one Postgres gate store binds a start of each tenant alike. A lift
/// frees the start. A gate that a tenant route sets binds that tenant file
/// only.
#[tokio::test(flavor = "multi_thread")]
async fn a_control_gate_blocks_a_start_in_each_tenant_file() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme", "bee"]).await;
    let id = gate_tenant_flow(&fx.client, "/harvest/admin/gates", "freeze").await;
    for tenant in ["acme", "bee"] {
        assert_eq!(
            try_start(&fx.client, tenant).await,
            (
                503,
                json!({ "error": "admission blocked", "gate_id": id, "reason": "freeze" })
            ),
            "{tenant}"
        );
    }
    fx.client
        .delete(&format!("/harvest/admin/gates/{id}"))
        .send()
        .await
        .assert_ok();
    let exec = start(&fx.client, "acme", false).await;
    completed(&fx.client, "acme", &exec).await;

    let own = gate_tenant_flow(&fx.client, "/harvest/tenants/acme/admin/gates", "acme only").await;
    let (status, body) = try_start(&fx.client, "acme").await;
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["gate_id"], own.as_str(), "{body}");
    let (status, body) = try_start(&fx.client, "bee").await;
    assert_eq!(status, 201, "a tenant gate binds its own file only: {body}");
    fx.fleet.close_all().await;
}

/// Calls an activity that the app does not register, so its task stays
/// pending on `default`.
#[workflow]
async fn tenant_backlog(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity_raw("charge_card", input, "default")
        .await
        .map_err(|error| error.to_string())
}

/// Move each task of the Harvest file `file` `secs` seconds into the past.
/// Returns the count of moved tasks.
fn age_tasks(file: &Path, secs: i64) -> usize {
    let conn = rusqlite::Connection::open(file).expect("the file");
    let at = jiff::Timestamp::now().as_millisecond() - secs * 1000;
    conn.execute(
        "UPDATE harvest_tasks SET run_at = ?1, scheduled_at = ?1",
        rusqlite::params![at],
    )
    .expect("the update")
}

/// The load shed sampler reads each tenant file that this process drives.
/// A backlog that only one tenant file holds trips its queue, and a fresh
/// API start then gets the Postgres `429`.
#[tokio::test(flavor = "multi_thread")]
async fn the_load_shed_sampler_reads_each_tenant_file() {
    let policy = autumn_harvest::load_shed::LoadShedPolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(10),
        Duration::from_secs(7),
    )
    .expect("a valid policy");
    let plugin = HarvestPlugin::new()
        .workflows(workflows![tenant_flow, tenant_backlog])
        .activities(activities![whoami])
        .sqlite_per_tenant()
        .api("/harvest")
        .load_shed(
            autumn_harvest::load_shed::LoadShedConfig::new()
                .with_sample_interval(Duration::from_secs(1))
                .queue("default", policy),
        );
    let fx = boot_plugin("dev", "tenant", &[], plugin);
    provision(&fx.fleet, &["acme"]).await;
    fx.client
        .post("/harvest/tenants/acme/workflows/tenant_backlog/start")
        .json(&json!({ "input": 1 }))
        .send()
        .await
        .assert_status(201);
    let file = harvest_file(&fx.fleet, "acme");
    let deadline = Instant::now() + Duration::from_secs(10);
    while age_tasks(&file, 120) == 0 {
        assert!(Instant::now() < deadline, "the backlog task never landed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (status, body) = try_start(&fx.client, "acme").await;
        if status == 429 {
            assert_eq!(body["error"], "load shed", "{body}");
            assert_eq!(body["queue"], "default", "{body}");
            break;
        }
        assert_eq!(status, 201, "{body}");
        assert!(Instant::now() < deadline, "the tenant backlog never shed");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    fx.fleet.close_all().await;
}

/// One request, sent to the control route and to the same route of tenant
/// `acme`. Each tenant route reads its parameters by name, so it answers
/// as the control route does. Returns the shared status.
async fn same_on_tenant(fx: &Fixture, method: &str, path: &str, body: Option<Value>) -> u16 {
    let mut statuses = Vec::new();
    for prefix in ["/harvest", "/harvest/tenants/acme"] {
        let uri = format!("{prefix}{path}");
        let request = match method {
            "GET" => fx.client.get(&uri),
            "POST" => fx.client.post(&uri),
            "PUT" => fx.client.put(&uri),
            "DELETE" => fx.client.delete(&uri),
            other => panic!("no test method {other}"),
        };
        let request = match &body {
            Some(body) => request.json(body),
            None => request,
        };
        let response = request.send().await;
        statuses.push((response.status.as_u16(), response.text()));
    }
    let (control, tenant) = (&statuses[0], &statuses[1]);
    assert_eq!(
        control.0, tenant.0,
        "{method} {path}: control {control:?}, tenant {tenant:?}"
    );
    control.0
}

/// The activity routes read the activity name and the external token by
/// name. A tenant route then reaches its handler.
#[tokio::test(flavor = "multi_thread")]
async fn the_activity_routes_read_their_path_on_a_tenant() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme"]).await;
    let token = uuid::Uuid::new_v4();
    assert_eq!(
        same_on_tenant(&fx, "GET", "/activities/whoami", None).await,
        200
    );
    let unknown = [
        (
            "POST",
            format!("/activities/external/{token}/complete"),
            Some(json!({ "output": null })),
        ),
        (
            "POST",
            format!("/activities/external/{token}/fail"),
            Some(json!({ "error": "boom" })),
        ),
        (
            "POST",
            format!("/activities/external/{token}/heartbeat"),
            Some(json!({})),
        ),
        ("GET", format!("/admin/external-handoffs/{token}"), None),
    ];
    for (method, path, body) in unknown {
        assert_eq!(same_on_tenant(&fx, method, &path, body).await, 404);
    }
    fx.fleet.close_all().await;
}

/// The calendar routes read the calendar name by name. A tenant route then
/// reads, replaces and deletes a calendar of the tenant file.
#[tokio::test(flavor = "multi_thread")]
async fn the_calendar_routes_read_their_path_on_a_tenant() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme"]).await;
    let create = json!({ "name": "quiet-days" });
    assert_eq!(
        same_on_tenant(&fx, "POST", "/calendars", Some(create)).await,
        201
    );
    assert_eq!(
        same_on_tenant(&fx, "GET", "/calendars/quiet-days", None).await,
        200
    );
    let dates = json!({ "exclusion_dates": ["2026-12-25"] });
    assert_eq!(
        same_on_tenant(&fx, "PUT", "/calendars/quiet-days", Some(dates)).await,
        204
    );
    assert_eq!(
        same_on_tenant(&fx, "DELETE", "/calendars/quiet-days", None).await,
        204
    );
    fx.fleet.close_all().await;
}

/// The schedule backfill, preview and history routes read the schedule id
/// by name. A tenant route then answers an unknown schedule as the control
/// route does.
#[tokio::test(flavor = "multi_thread")]
async fn the_schedule_routes_read_their_path_on_a_tenant() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme"]).await;
    let id = uuid::Uuid::new_v4();
    let window = json!({ "from": "2026-01-01T00:00:00Z", "to": "2026-01-02T00:00:00Z" });
    let cases = [
        (
            "POST",
            format!("/admin/schedules/{id}/backfill"),
            Some(window),
            404,
        ),
        ("GET", format!("/admin/schedules/{id}/preview"), None, 404),
        ("GET", format!("/admin/schedules/{id}/decisions"), None, 200),
        ("GET", format!("/admin/schedules/{id}/runs"), None, 404),
    ];
    for (method, path, body, want) in cases {
        assert_eq!(
            same_on_tenant(&fx, method, &path, body).await,
            want,
            "{path}"
        );
    }
    assert_eq!(
        same_on_tenant(&fx, "GET", "/admin/schedules/not-a-uuid/preview", None).await,
        400
    );
    fx.fleet.close_all().await;
}

/// The management API never creates a tenant, even when the fleet creates
/// on demand. An unknown tenant is a `404` and leaves no file behind.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_route_never_creates_a_tenant() {
    let fx = boot("dev");
    for (method, path) in [
        ("GET", "/harvest/tenants/ghost/workflows"),
        ("GET", "/harvest/tenants/ghost/health/live"),
        ("POST", "/harvest/tenants/ghost/workflows/tenant_flow/start"),
    ] {
        let response = if method == "GET" {
            fx.client.get(path).send().await
        } else {
            fx.client
                .post(path)
                .json(&json!({ "input": false }))
                .send()
                .await
        };
        response.assert_status(404);
    }
    assert!(!fx.fleet.exists(&key(&fx.fleet, "ghost")));
    assert!(!harvest_file(&fx.fleet, "ghost").exists());
    fx.fleet.close_all().await;
}

/// A routing key that names no tenant is a `400`, as the fleet rules it.
#[tokio::test(flavor = "multi_thread")]
async fn a_bad_tenant_key_is_a_bad_request() {
    let fx = boot("dev");
    fx.client
        .get("/harvest/tenants/Not%20Valid/workflows")
        .send()
        .await
        .assert_status(400);
    fx.fleet.close_all().await;
}

/// A tenant file claims the routing slot of its tenant. So each id that
/// the file mints encodes that slot, and a fan-out row has a real shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_run_mints_its_tenant_routing_slot() {
    let fx = boot_with("dev", "tenant", &["acme"]);
    let exec = start(&fx.client, "acme", false).await;
    let acme = key(&fx.fleet, "acme");
    let parsed: autumn_harvest::types::ExecutionId = exec.parse().unwrap();
    assert_eq!(
        parsed.shard(),
        autumn_harvest::types::ShardId::new(i32::from(acme.routing_slot()))
    );
    completed(&fx.client, "acme", &exec).await;
    assert_replays(&fx.client, "acme", &exec).await;
    fx.fleet.close_all().await;
}

/// A tenant that cannot name a file is a `400`. Harvest never normalises
/// it, so two tenants never share one file, and the refusal writes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_malformed_tenant_is_refused_and_writes_nothing() {
    let fx = boot("dev");
    for tenant in ["Acme", "-acme", "ac%20me"] {
        fx.client
            .post(&format!(
                "/harvest/tenants/{tenant}/workflows/tenant_flow/start"
            ))
            .json(&json!({ "input": false }))
            .send()
            .await
            .assert_status(400);
    }
    let root = fx.dir.path().join("fleet");
    let written: Vec<_> = walk(&root)
        .into_iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "db"))
        .collect();
    assert!(written.is_empty(), "{written:?}");
    fx.fleet.close_all().await;
}

/// Every file under `root`, depth first.
fn walk(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let Ok(entries) = std::fs::read_dir(root) else {
        return files;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            files.extend(walk(&path));
        } else {
            files.push(path);
        }
    }
    files
}

/// Per-tenant Harvest needs a fleet. The boot refuses an app without one.
#[test]
#[should_panic(expected = "sqlite_per_tenant")]
fn per_tenant_without_a_fleet_fails_the_boot() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", dir.path().join("app.db").display()));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let _client = TestApp::new()
            .config(config)
            .profile("dev")
            .plugin(plugin())
            .build();
    });
}

/// A slot fleet never lists a Harvest file as a slot database.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_fleet_never_lists_a_harvest_file() {
    let dir = tempfile::tempdir().unwrap();
    let config: DatabaseFleetConfig = serde_json::from_value(json!({
        "mode": "slot",
        "root": dir.path().display().to_string(),
        "idle_close_secs": 0,
    }))
    .expect("fleet config");
    let fleet = DatabaseFleet::builder(config).build().expect("fleet");
    let key = FleetDbKey::slot(42).unwrap();
    drop(fleet.provision(&key).await.expect("provision"));
    let harvest = autumn_harvest_plugin::sqlite::tenant_harvest_file(&fleet.path_of(&key));
    assert!(
        harvest.ends_with("slot-00042.harvest.db"),
        "{}",
        harvest.display()
    );
    std::fs::write(&harvest, b"").unwrap();
    assert_eq!(fleet.list().await.expect("list"), vec![key]);
    fleet.close_all().await;
}

/// A tenant that is open before the plugin starts gets a driver at startup,
/// before any request reaches it.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_open_before_startup_gets_a_driver() {
    let fx = boot_with("dev", "tenant", &["acme"]);
    let harvest = fx.client.state().extension::<HarvestFleet>().unwrap();
    assert_eq!(harvest.open_tenants(), vec![key(&fx.fleet, "acme")]);
    fx.fleet.close_all().await;
}

/// A slot fleet works the same way. A routing key reaches its slot, and the
/// slot is the isolation unit.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_fleet_runs_one_harvest_per_slot() {
    let fx = boot_with("dev", "slot", &["acme"]);
    let exec = start(&fx.client, "acme", false).await;
    let slot = key(&fx.fleet, "acme");
    assert!(matches!(slot, FleetDbKey::Slot(_)), "{slot:?}");
    assert_eq!(
        completed(&fx.client, "acme", &exec).await["who"],
        slot.name()
    );
    assert!(harvest_file(&fx.fleet, "acme").exists());
    fx.fleet.close_all().await;
}

/// A tenant readiness probe reads the tenant's Harvest file, not the
/// control file (issue #2489).
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_ready_probe_reads_the_tenant_file() {
    let fx = boot("dev");
    provision(&fx.fleet, &["acme"]).await;
    start(&fx.client, "acme", true).await;

    // Take the control file away. Only the control probe sees it.
    let control = fx.dir.path().join("control.harvest.db");
    let moved = fx.dir.path().join("control.harvest.moved");
    std::fs::rename(&control, &moved).unwrap();
    let ready = fx.client.get("/harvest/health/ready").send().await;
    ready.assert_status(503);
    let ready: Value = ready.json();
    assert_eq!(ready["reasons"], json!(["database_unreachable"]));
    let tenant = fx
        .client
        .get("/harvest/tenants/acme/health/ready")
        .send()
        .await;
    tenant.assert_ok();
    let tenant: Value = tenant.json();
    assert_eq!(tenant["database_reachable"], true);

    std::fs::rename(&moved, &control).unwrap();
    fx.fleet.close_all().await;
}

// ── Auth on the tenant routes (issue #2469) ─────────────────────────────────

/// A tenant route keeps the class of its core route. A read token reads a
/// tenant, and gets `403` on a tenant mutation.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_token_reads_a_tenant_and_cannot_mutate_it() {
    let fx = boot_plugin("dev", "tenant", &[], plugin().enable_api_tokens());
    provision(&fx.fleet, &["acme"]).await;
    let minted = fx
        .client
        .post("/harvest/admin/tokens")
        .json(&json!({ "name": "reader", "scope": "read" }))
        .send()
        .await;
    minted.assert_status(201);
    let secret = minted.json::<Value>()["secret"]
        .as_str()
        .unwrap()
        .to_owned();
    let bearer = format!("Bearer {secret}");

    let read = fx
        .client
        .get("/harvest/tenants/acme/workflows")
        .header("authorization", &bearer)
        .send()
        .await;
    read.assert_ok();
    let start = fx
        .client
        .post("/harvest/tenants/acme/workflows/tenant_flow/start")
        .header("authorization", &bearer)
        .json(&json!({ "input": false }))
        .send()
        .await;
    start.assert_status(403);
    fx.fleet.close_all().await;
}

/// Denies the tenant `blocked` and the business key `secret`.
struct Policy;

impl autumn_harvest_plugin::authz::HarvestAuthorizer for Policy {
    fn authorize<'a>(
        &'a self,
        request: &'a autumn_harvest_plugin::authz::AuthzRequest<'a>,
    ) -> autumn_harvest_plugin::authz::AuthzFuture<'a> {
        use autumn_harvest_plugin::authz::AuthzDecision;
        let decision = if request.tenant_key == Some("blocked") {
            AuthzDecision::deny("tenant is blocked")
        } else if request.workflow_id == Some("secret") {
            AuthzDecision::deny("key is secret")
        } else {
            AuthzDecision::Allow
        };
        Box::pin(std::future::ready(decision))
    }
}

/// The authorizer sees the path tenant and the fields of a tenant start. A
/// tenant header that names another tenant is a `400`.
#[tokio::test(flavor = "multi_thread")]
async fn the_authorizer_sees_the_path_tenant_and_the_start_body() {
    let fx = boot_plugin("dev", "tenant", &[], plugin().with_authorizer(Policy));
    provision(&fx.fleet, &["acme", "blocked"]).await;

    let open = fx
        .client
        .get("/harvest/tenants/acme/workflows")
        .send()
        .await;
    open.assert_ok();
    let blocked = fx
        .client
        .get("/harvest/tenants/blocked/workflows")
        .send()
        .await;
    blocked.assert_status(403);
    let forged = fx
        .client
        .get("/harvest/tenants/blocked/workflows")
        .header("x-harvest-tenant", "acme")
        .send()
        .await;
    forged.assert_status(400);

    let secret = fx
        .client
        .post("/harvest/tenants/acme/workflows/tenant_flow/start")
        .json(&json!({ "workflow_id": "secret", "input": false }))
        .send()
        .await;
    secret.assert_status(403);
    let plain = fx
        .client
        .post("/harvest/tenants/acme/workflows/tenant_flow/start")
        .json(&json!({ "workflow_id": "plain", "input": false }))
        .send()
        .await;
    plain.assert_status(201);
    fx.fleet.close_all().await;
}

/// With OIDC login, a tenant health route stays public. Each other tenant
/// route needs a login (issue #2469).
#[cfg(feature = "oidc")]
#[tokio::test(flavor = "multi_thread")]
async fn an_oidc_login_keeps_tenant_health_public() {
    use autumn_harvest_plugin::oidc::{OAuth2ProviderConfig, OidcLogin};
    use autumn_harvest_plugin::roles::{ClaimRoleMap, ClaimRule, HarvestRoles, ROLE_VIEWER};

    // No request here logs in, so the provider is never called.
    let issuer = "http://127.0.0.1:9";
    let provider = OAuth2ProviderConfig {
        client_id: "harvest".to_owned(),
        client_secret: "secret".to_owned(),
        authorize_url: format!("{issuer}/authorize"),
        token_url: format!("{issuer}/token"),
        userinfo_url: None,
        redirect_uri: "http://127.0.0.1/harvest/auth/oidc/callback".to_owned(),
        scope: "openid".to_owned(),
        issuer: Some(issuer.to_owned()),
        jwks_url: Some(format!("{issuer}/jwks")),
        discovery_url: None,
    };
    let roles = HarvestRoles::builder().builtin_roles().build().unwrap();
    let claims = ClaimRoleMap::new().rule(ClaimRule::new("groups", "ops", ROLE_VIEWER));
    let login = OidcLogin::new(provider, roles, claims).unwrap();
    let plugin = HarvestPlugin::new()
        .workflows(workflows![tenant_flow])
        .activities(activities![whoami])
        .sqlite_per_tenant()
        .api_with_oidc("/harvest", login);
    let fx = boot_plugin("dev", "tenant", &[], plugin);
    provision(&fx.fleet, &["acme"]).await;

    let control = fx.client.get("/harvest/health/ready").send().await;
    control.assert_ok();
    let tenant = fx
        .client
        .get("/harvest/tenants/acme/health/ready")
        .send()
        .await;
    tenant.assert_ok();
    let runs = fx
        .client
        .get("/harvest/tenants/acme/workflows")
        .send()
        .await;
    runs.assert_status(401);
    let login_route = fx.client.get("/harvest/auth/oidc/login").send().await;
    assert_ne!(login_route.status.as_u16(), 404, "the login route exists");
    fx.fleet.close_all().await;
}

#[workflow]
async fn every_second(_ctx: &WorkflowContext, _n: Value) -> Result<(), String> {
    Ok(())
}

/// Each test that sets `AUTUMN_HARVEST__SCHEDULER_ENABLED` holds this lock
/// from the set to the remove. So one test never boots with the value of
/// another.
static SCHEDULER_SWITCH: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `harvest.scheduler_enabled = false` on a SQLite app (issue #2471): the
/// boot upserts no code schedule and no slot fires.
///
/// The flag is a process environment variable. This binary holds the test
/// because no other test in it uses a schedule, so the flag changes nothing
/// else here. `tests/sqlite_plugin.rs` proves that the same schedule fires
/// with the flag on.
#[tokio::test(flavor = "multi_thread")]
async fn a_disabled_scheduler_fires_no_code_schedule() {
    let switch = SCHEDULER_SWITCH.lock().await;
    // SAFETY: no other test in this binary reads the variable concurrently
    // for a schedule. Each one tolerates either value.
    unsafe { std::env::set_var("AUTUMN_HARVEST__SCHEDULER_ENABLED", "false") };
    let dir = tempfile::tempdir().unwrap();
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", dir.path().join("app.db").display()));
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![every_second])
                .workflow_schedule(autumn_harvest::policy::WorkflowSchedule::new(
                    "every_second",
                    autumn_harvest::policy::Schedule::Interval(Duration::from_secs(1)),
                ))
                .api("/harvest"),
        )
        .build();
    // SAFETY: as above. The boot read the variable already.
    unsafe { std::env::remove_var("AUTUMN_HARVEST__SCHEDULER_ENABLED") };
    drop(switch);

    // Three slots pass. With the scheduler on, each one starts a run.
    tokio::time::sleep(Duration::from_millis(3200)).await;
    let schedules: Value = client.get("/harvest/admin/schedules").send().await.json();
    assert_eq!(schedules, json!([]), "no code schedule is upserted");
    let runs: Value = client
        .get("/harvest/workflows?workflow_name=every_second")
        .send()
        .await
        .json();
    assert_eq!(runs, json!([]), "no slot fires");
}

/// A worker with `harvest.scheduler_enabled = false` never fires a
/// schedule. So `GET /admin/shards/health` reports no scheduler on a file
/// with an active schedule, although a live worker drives the file. Postgres
/// reads the scheduler of the process, which is offline with the flag off.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_with_the_scheduler_off_is_no_scheduler_in_shard_health() {
    let switch = SCHEDULER_SWITCH.lock().await;
    // SAFETY: the lock keeps the other test that sets the variable out.
    // Each other test tolerates either value.
    unsafe { std::env::set_var("AUTUMN_HARVEST__SCHEDULER_ENABLED", "false") };
    let dir = tempfile::tempdir().unwrap();
    let control_db = dir.path().join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    let pool = autumn_web::db::create_pool(&DatabaseConfig {
        url: config.database.url.clone(),
        ..DatabaseConfig::default()
    })
    .expect("control pool")
    .expect("a url gives a pool");
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(pool)
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![every_second])
                .worker(autumn_harvest::builder::WorkerConfig {
                    worker_heartbeat_interval: Duration::from_millis(250),
                    ..autumn_harvest::builder::WorkerConfig::default()
                })
                .sqlite_path(dir.path().join("app.harvest.db"))
                .api("/harvest"),
        )
        .build();
    // SAFETY: as above. The boot read the variable already.
    unsafe { std::env::remove_var("AUTUMN_HARVEST__SCHEDULER_ENABLED") };
    drop(switch);

    let created = client
        .post("/harvest/admin/schedules/workflow")
        .json(&json!({ "workflow_name": "every_second", "schedule_expr": "interval:60" }))
        .send()
        .await;
    created.assert_status(201);
    let body = wait_for(&client, "/harvest/admin/shards/health", |body| {
        body["shards"][0]["active_worker_count"] == 1
            && body["shards"][0]["scheduler"]["schedule_count"] == 1
    })
    .await;
    let shard = &body["shards"][0];
    let scheduler = &shard["scheduler"];
    assert_eq!(scheduler["enabled"], true, "{shard}");
    assert_eq!(scheduler["running"], false, "{shard}");
    assert_eq!(scheduler["ready"], false, "{shard}");
    assert_eq!(scheduler["last_tick_at"], Value::Null, "{shard}");
    assert_ne!(shard["readiness"], "ready", "{shard}");
    let reasons: Vec<&str> = shard["reason_codes"]
        .as_array()
        .expect("a reason list")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(reasons.contains(&"scheduler_not_running"), "{shard}");
    assert!(!reasons.contains(&"scheduler_stale"), "{shard}");
}

/// The outbox of a fleet app lives in the control database, and the control
/// Harvest runs each start. A tenant database has no outbox table, so a
/// write there fails rather than wait for a relay (issue #2470).
#[tokio::test(flavor = "multi_thread")]
async fn the_outbox_runs_on_the_control_harvest_and_refuses_a_tenant_database() {
    use autumn_harvest_plugin::WorkflowStartRequest;
    use autumn_harvest_plugin::sqlite::{HarvestSqlite, enqueue_workflow_start_outbox};

    let fixture = boot_with("dev", "tenant", &["acme"]);
    let state = fixture.client.state();
    let start = WorkflowStartRequest {
        workflow_name: "tenant_flow".to_owned(),
        workflow_id: "o-fleet".to_owned(),
        queue_name: "default".to_owned(),
        input: json!(false),
        memo: None,
        search_attrs: None,
    };

    let tenant = fixture.fleet.open_for("acme").await.expect("open acme");
    let mut conn = tenant.pool().get().await.expect("a tenant connection");
    let refused = enqueue_workflow_start_outbox(&mut conn, &start)
        .await
        .expect_err("a tenant database has no outbox");
    assert!(refused.to_string().contains("#2470"), "{refused}");
    drop(conn);

    let mut conn = state.pool().unwrap().get().await.unwrap();
    enqueue_workflow_start_outbox(&mut conn, &start)
        .await
        .unwrap();
    drop(conn);
    autumn_harvest_plugin::flush_workflow_start_outbox(state)
        .await
        .unwrap();
    let control = state.extension::<HarvestSqlite>().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let filter = autumn_harvest_plugin::sqlite::ExecutionFilter::new()
            .workflow_name("tenant_flow")
            .workflow_id("o-fleet".to_owned())
            .state("COMPLETED");
        let page = control.list(filter).await.unwrap();
        if let Some(run) = page.executions.first() {
            let exec = run.execution_id().unwrap();
            let result = control.result(exec).await.unwrap();
            assert_eq!(result.output, Some(json!({ "who": "control" })));
            break;
        }
        assert!(Instant::now() < deadline, "the start did not run");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[activity]
async fn tenant_step(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("step"))
}

#[dag]
fn tenant_dag(dag: &mut DagBuilder) {
    let _step = dag.activity(tenant_step);
}

/// The DAG routes serve on a tenant, under `/tenants/{key}` (issue #2934).
/// The extra `{tenant}` path parameter must not break their extractors.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_dag_triggers_lists_and_shows_its_graph() {
    let plugin = HarvestPlugin::new()
        .dags(dags![tenant_dag])
        .activities(activities![tenant_step])
        .sqlite_per_tenant()
        .api("/harvest");
    let fx = boot_plugin("dev", "tenant", &["acme"], plugin);

    let response = fx
        .client
        .post("/harvest/tenants/acme/dags/tenant_dag/trigger")
        .json(&json!({}))
        .send()
        .await;
    response.assert_status(201);
    let exec = response.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();

    wait_for(
        &fx.client,
        &format!("/harvest/tenants/acme/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    let runs: Value = fx
        .client
        .get("/harvest/tenants/acme/dags/tenant_dag/runs")
        .send()
        .await
        .json();
    assert_eq!(runs[0]["id"], exec.as_str(), "{runs}");
    let graph = fx
        .client
        .get(&format!(
            "/harvest/tenants/acme/dags/tenant_dag/runs/{exec}"
        ))
        .send()
        .await;
    graph.assert_ok();
    assert_eq!(graph.json::<Value>()["state"], "COMPLETED");
}

/// Mint a `mutate` token for `tenant` on the control Harvest. Returns the
/// `Bearer` header.
async fn mint_for_tenant(client: &TestClient, tenant: &str) -> String {
    let minted = client
        .post("/harvest/admin/tokens")
        .json(&json!({ "name": tenant, "scope": "mutate", "tenant": tenant }))
        .send()
        .await;
    minted.assert_status(201);
    let secret = minted.json::<Value>()["secret"]
        .as_str()
        .unwrap()
        .to_owned();
    format!("Bearer {secret}")
}

/// The history of `exec` in the file of `tenant` replays on the core.
async fn assert_replays(client: &TestClient, tenant: &str, exec: &str) {
    let fleet = client
        .state()
        .extension::<HarvestFleet>()
        .expect("the plugin installs HarvestFleet");
    let harvest = fleet.open_for(tenant).await.expect("open the tenant");
    let events = harvest
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let report = WorkflowReplayer::new()
        .register(vec![tenant_flow_info()])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// A tenant token reaches its own run in the file of its tenant, on the
/// tenant route and on the control route (issue #1977). A start on either
/// route puts its run in that file, with the tenant. The route of another
/// tenant is a `403`.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_token_reaches_its_own_runs_in_its_own_file() {
    let fx = boot_plugin("dev", "tenant", &[], plugin().enable_api_tokens());
    provision(&fx.fleet, &["acme", "globex"]).await;
    let acme = mint_for_tenant(&fx.client, "acme").await;

    let started = fx
        .client
        .post("/harvest/tenants/acme/workflows/tenant_flow/start")
        .header("authorization", &acme)
        .json(&json!({ "input": false }))
        .send()
        .await;
    started.assert_status(201);
    let exec = started.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let output = completed(&fx.client, "acme", &exec).await;
    assert_eq!(output["who"], "tenant:acme");
    for path in [
        format!("/harvest/tenants/acme/workflows/{exec}"),
        format!("/harvest/workflows/{exec}"),
    ] {
        let read = fx
            .client
            .get(&path)
            .header("authorization", &acme)
            .send()
            .await;
        read.assert_ok();
        assert_eq!(
            read.json::<Value>()["execution"]["tenant"],
            "acme",
            "{path}"
        );
    }
    let other = fx
        .client
        .get(&format!("/harvest/tenants/globex/workflows/{exec}"))
        .header("authorization", &acme)
        .send()
        .await;
    other.assert_status(403);
    // The run is in the file of its tenant, not in the control file.
    fx.client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await
        .assert_status(404);

    let control = fx
        .client
        .post("/harvest/workflows/tenant_flow/start")
        .header("authorization", &acme)
        .json(&json!({ "input": false }))
        .send()
        .await;
    control.assert_status(201);
    let placed = control.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let output = completed(&fx.client, "acme", &placed).await;
    assert_eq!(output["who"], "tenant:acme", "the run is in the acme file");
    fx.client
        .get(&format!("/harvest/workflows/{placed}"))
        .send()
        .await
        .assert_status(404);
    assert_replays(&fx.client, "acme", &exec).await;
    assert_replays(&fx.client, "acme", &placed).await;
    fx.fleet.close_all().await;
}

/// In a slot fleet, two tenants can share one file. The row check keeps the
/// run of one tenant from the other, as a `404` (issue #1977).
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_slot_file_keeps_a_run_from_another_tenant() {
    let fx = boot_plugin("dev", "slot", &[], plugin().enable_api_tokens());
    let slot = key(&fx.fleet, "t0");
    let neighbour = (1..1_000_000)
        .map(|n| format!("t{n}"))
        .find(|tenant| key(&fx.fleet, tenant) == slot)
        .expect("two tenants share a slot");
    provision(&fx.fleet, &["t0"]).await;
    let first = mint_for_tenant(&fx.client, "t0").await;
    let second = mint_for_tenant(&fx.client, &neighbour).await;

    let started = fx
        .client
        .post("/harvest/tenants/t0/workflows/tenant_flow/start")
        .header("authorization", &first)
        .json(&json!({ "input": true }))
        .send()
        .await;
    started.assert_status(201);
    let exec = started.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();
    fx.client
        .get(&format!("/harvest/tenants/{neighbour}/workflows/{exec}"))
        .header("authorization", &second)
        .send()
        .await
        .assert_status(404);
    fx.client
        .post(&format!(
            "/harvest/tenants/{neighbour}/workflows/{exec}/cancel"
        ))
        .header("authorization", &second)
        .json(&json!({}))
        .send()
        .await
        .assert_status(404);
    fx.client
        .get(&format!("/harvest/tenants/t0/workflows/{exec}"))
        .header("authorization", &first)
        .send()
        .await
        .assert_ok();
    fx.client
        .post(&format!("/harvest/tenants/t0/workflows/{exec}/signal/go"))
        .header("authorization", &first)
        .json(&json!({}))
        .send()
        .await
        .assert_status(202);
    let output = completed(&fx.client, "t0", &exec).await;
    assert_eq!(output["who"], slot.name());
    assert_replays(&fx.client, "t0", &exec).await;
    fx.fleet.close_all().await;
}

/// A model with no script. A `remember` message saves its fact in memory.
/// A tool result gives `noted`. Any other message gives the system prompt
/// back, so a test reads the memory that the op saw.
#[derive(Debug)]
struct EchoMemory;

impl AgentModel for EchoMemory {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> autumn_harvest_agent::BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let text = |message: &ChatMessage| {
            message
                .content
                .iter()
                .filter_map(|part| match part {
                    ContentPart::Text(text) => Some(text.clone()),
                    _ => None,
                })
                .collect::<String>()
        };
        let last = request.messages.last().expect("a message");
        let tool_result = last
            .content
            .iter()
            .any(|part| matches!(part, ContentPart::ToolResult { .. }));
        let content = if tool_result {
            vec![ContentPart::Text("noted".to_owned())]
        } else if let Some(fact) = text(last).strip_prefix("remember ") {
            vec![ContentPart::ToolCall {
                id: "m1".to_owned(),
                name: "memory".to_owned(),
                arguments: json!({ "action": "add", "block": "memory", "text": fact }),
            }]
        } else {
            vec![ContentPart::Text(text(&request.messages[0]))]
        };
        let stop_reason = if content
            .iter()
            .any(|part| matches!(part, ContentPart::ToolCall { .. }))
        {
            StopReason::ToolUse
        } else {
            StopReason::EndTurn
        };
        Box::pin(async move {
            Ok(ChatResponse {
                content,
                stop_reason,
                usage: TokenUsage::new(1, 0),
            })
        })
    }
}

fn memory_harness() -> AgentHarness {
    AgentHarness::new(Arc::new(EchoMemory))
        .memory(Arc::new(InMemoryMemoryStore::new()))
        .agent(AgentProfile::new("support").memory(AgentMemory::Store))
}

/// The state of the agent `id` once its last answer passes `done`.
async fn answered(harvest: &HarvestSqlite, id: &AgentId, done: impl Fn(&str) -> bool) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(Some(state)) = agent::state(harvest, id).await
            && let Some(answer) = state.last_answer.as_deref()
            && done(answer)
        {
            return answer.to_owned();
        }
        assert!(Instant::now() < deadline, "the agent {id} did not answer");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Delete the agent `id`, wait for its run to end, then replay each of its
/// runs on the core.
async fn ended_replays(harvest: &HarvestSqlite, id: &AgentId) -> Vec<ReplayReport> {
    agent::delete(harvest, id, None)
        .await
        .expect("the delete is sent");
    let deadline = Instant::now() + Duration::from_secs(30);
    while agent::current_run(harvest, id)
        .await
        .expect("the run reads")
        .is_some()
    {
        assert!(Instant::now() < deadline, "the run of {id} did not end");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let filter = ExecutionFilter::new()
        .workflow_name(AGENT_WORKFLOW_NAME)
        .workflow_id(id.as_str());
    let page = harvest.list(filter).await.expect("list");
    let mut reports = Vec::new();
    for exec in page
        .executions
        .iter()
        .filter_map(ExecutionSummary::execution_id)
    {
        let events = harvest.history(exec).await.expect("history");
        let report = WorkflowReplayer::new()
            .register(vec![agent_info()])
            .with_state(memory_harness())
            .with_workflow_id(id.as_str())
            .replay_from_events(events)
            .await;
        reports.push(report);
    }
    assert!(!reports.is_empty(), "the agent has a run");
    reports
}

/// Two tenants run one agent id, each on its own driver. Each tenant keeps
/// its own memory, and each run replays.
#[tokio::test(flavor = "multi_thread")]
async fn two_tenants_with_one_agent_id_keep_their_own_memory() {
    let overlays = Arc::new(InMemoryOverlayStore::new(Arc::new(memory_harness())));
    let fx = boot_plugin(
        "dev",
        "tenant",
        &[],
        plugin()
            .agent(memory_harness())
            .agent_overlay_store(overlays),
    );
    provision(&fx.fleet, &["acme", "bee"]).await;
    let harvest = fx.client.state().extension::<HarvestFleet>().unwrap();
    let acme = harvest.open_for("acme").await.expect("open acme");
    let bee = harvest.open_for("bee").await.expect("open bee");
    let id = AgentId::new("support", "u1").expect("an agent id");

    for (tenant, fact) in [(&acme, "alpha"), (&bee, "beta")] {
        agent::send(
            tenant,
            &id,
            &AgentOp::message(format!("remember {fact}")),
            None,
        )
        .await
        .expect("the op is sent");
        answered(tenant, &id, |answer| answer == "noted").await;
    }
    for tenant in [&acme, &bee] {
        agent::send(tenant, &id, &AgentOp::message("recall"), None)
            .await
            .expect("the op is sent");
    }
    let acme_prompt = answered(&acme, &id, |answer| answer != "noted").await;
    let bee_prompt = answered(&bee, &id, |answer| answer != "noted").await;
    assert!(acme_prompt.contains("alpha"), "{acme_prompt}");
    assert!(!acme_prompt.contains("beta"), "{acme_prompt}");
    assert!(bee_prompt.contains("beta"), "{bee_prompt}");
    assert!(!bee_prompt.contains("alpha"), "{bee_prompt}");

    // A strict replay needs a whole history, so each run ends first.
    for tenant in [&acme, &bee] {
        for report in ended_replays(tenant, &id).await {
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
        }
    }

    // The agent routes read global stores, so only the control router has
    // them.
    fx.client
        .get("/harvest/agents/support/profile/versions")
        .send()
        .await
        .assert_ok();
    let nested = fx
        .client
        .get("/harvest/tenants/acme/agents/support/profile/versions")
        .send()
        .await;
    assert_eq!(nested.status, 501, "{}", nested.text());
    fx.fleet.close_all().await;
}

/// A sink that keeps each write ledger record it acknowledges.
#[derive(Default)]
struct LedgerKeep(std::sync::Mutex<Vec<autumn_harvest::write_ledger::WriteLedgerRecord>>);

impl autumn_harvest::write_ledger::WriteLedgerSink for LedgerKeep {
    fn deliver<'a>(
        &'a self,
        batch: &'a autumn_harvest::write_ledger::WriteLedgerBatch<'a>,
    ) -> autumn_harvest::audit_export::SinkFuture<'a> {
        self.0
            .lock()
            .expect("lock")
            .extend_from_slice(batch.records);
        Box::pin(async { autumn_harvest::audit_export::SinkAttempt::success(200) })
    }
}

/// A write-path step that stages one ledger entry.
#[activity]
async fn ledger_write(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    use autumn_harvest::write_ledger::{LedgerCode, LedgerStep};
    if let Some(mut entry) = ctx.write_ledger_entry(LedgerStep::Call) {
        entry.outcome = Some(LedgerCode::new("effect").map_err(|e| e.to_string())?);
        ctx.record_write(entry, Some(b"args"), Some(b"result"))
            .map_err(|e| e.to_string())?;
    }
    Ok(json!({"sent": true}))
}

#[workflow]
async fn ledger_flow(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.execute_activity(&ledger_write_info(), json!(null))
        .await
        .map_err(|error| error.to_string())
}

/// Issue #3074: each tenant file streams its ledger under its own stream
/// id, each with its own dense seq from 1. So a receiver that dedupes on
/// the stream, the shard and the seq keeps the rows of both tenants.
#[tokio::test(flavor = "multi_thread")]
async fn each_tenant_streams_its_ledger_under_its_own_stream_id() {
    use autumn_harvest::audit_chain::AuditChainKey;
    use autumn_harvest::completion_callback::CallbackSecret;
    use autumn_harvest::ledger_digest::LedgerRoot;
    use autumn_harvest::write_ledger::{LedgerCode, WriteLedgerConfig, WriteLedgerExport};

    let sink = std::sync::Arc::new(LedgerKeep::default());
    let export = WriteLedgerExport::new(
        std::sync::Arc::clone(&sink)
            as std::sync::Arc<dyn autumn_harvest::write_ledger::WriteLedgerSink>,
        CallbackSecret::new(b"ledger".to_vec()),
        AuditChainKey::new(vec![3; 32]).expect("a chain key"),
    )
    .expect("an export");
    let ledger = WriteLedgerConfig::new(
        LedgerCode::new("root-1").expect("a code"),
        LedgerRoot::generate(),
    )
    .with_write_activity("ledger_write")
    .expect("a code")
    .with_export(export);
    let plugin = HarvestPlugin::new()
        .workflows(workflows![ledger_flow])
        .activities(activities![ledger_write])
        .write_ledger(ledger)
        .sqlite_per_tenant()
        .api("/harvest");
    let fx = boot_plugin("dev", "tenant", &[], plugin);
    provision(&fx.fleet, &["acme", "bee"]).await;

    for tenant in ["acme", "bee"] {
        let response = fx
            .client
            .post(&format!(
                "/harvest/tenants/{tenant}/workflows/ledger_flow/start"
            ))
            .json(&json!({ "input": null }))
            .send()
            .await;
        response.assert_status(201);
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    while sink.0.lock().expect("lock").len() < 2 {
        assert!(Instant::now() < deadline, "the tenant pumps did not stream");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut stamps: Vec<(String, i32, i64)> = sink
        .0
        .lock()
        .expect("lock")
        .iter()
        .map(|record| {
            record.check().expect("a valid record");
            let stamp = record.stamp();
            (stamp.stream_id.as_str().to_owned(), stamp.shard, stamp.seq)
        })
        .collect();
    stamps.sort();
    let labels: Vec<(String, i64)> = stamps
        .iter()
        .map(|(stream, _, seq)| (stream.clone(), *seq))
        .collect();
    assert_eq!(
        labels,
        vec![
            ("harvest_write_ledger:tenant:acme".to_owned(), 1),
            ("harvest_write_ledger:tenant:bee".to_owned(), 1),
        ]
    );
    // Each file streams under the shard that it drew when it was created.
    assert!(stamps.iter().all(|(_, shard, _)| *shard > 0), "{stamps:?}");
    fx.fleet.close_all().await;
}

/// Issue #3077: the plugin handle destroys the write ledger digest key of a
/// run on its own. The first destroy deletes the live key. The second finds
/// only the marker.
#[tokio::test(flavor = "multi_thread")]
async fn the_handle_destroys_the_write_ledger_key_of_a_run() {
    use autumn_harvest::ledger_digest::LedgerRoot;
    use autumn_harvest::types::ExecutionId;
    use autumn_harvest::write_ledger::{LedgerCode, WriteLedgerConfig};
    use autumn_harvest_plugin::sqlite::HarvestSqlite;

    let ledger = WriteLedgerConfig::new(
        LedgerCode::new("root-1").expect("a code"),
        LedgerRoot::generate(),
    )
    .with_write_activity("ledger_write")
    .expect("a code");
    let plugin = HarvestPlugin::new()
        .workflows(workflows![ledger_flow])
        .activities(activities![ledger_write])
        .write_ledger(ledger)
        .api("/harvest");
    let fx = boot_plugin("dev", "tenant", &[], plugin);
    let response = fx
        .client
        .post("/harvest/workflows/ledger_flow/start")
        .json(&json!({ "input": null }))
        .send()
        .await;
    response.assert_status(201);
    let exec = response.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();
    wait_for(&fx.client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await;

    let control = fx.client.state().extension::<HarvestSqlite>().unwrap();
    let exec: ExecutionId = exec.parse().expect("an execution id");
    assert!(
        control.destroy_write_ledger_key(exec).await.unwrap(),
        "the run recorded a digest, so it had a live key"
    );
    assert!(
        !control.destroy_write_ledger_key(exec).await.unwrap(),
        "a second destroy finds only the marker"
    );
}

/// A fleet app whose fleet owns every slot through a slot ownership store,
/// with no replication.
struct Owned {
    fx: Fixture,
    ownership: Arc<autumn_web::db::fleet_ownership::FleetOwnership>,
}

impl Owned {
    fn harvest(&self) -> HarvestFleet {
        (*self
            .fx
            .client
            .state()
            .extension::<HarvestFleet>()
            .expect("the plugin installs HarvestFleet"))
        .clone()
    }

    fn slot(&self) -> u16 {
        key(&self.fx.fleet, "acme").routing_slot()
    }

    /// The epoch that this host holds the slot of `acme` under.
    fn held(&self) -> Option<u64> {
        self.ownership
            .epoch_for(self.slot())
            .map(autumn_web::lock::FencingToken::get)
    }

    /// A replicator saw a newer epoch of the slot of `acme`. The host drops
    /// the range at once, as it does after a takeover.
    fn lose_slot(&self) -> u64 {
        let held = self.held().expect("the slot is held");
        let newer = autumn_web::lock::FencingToken::try_from(i64::try_from(held + 1).unwrap())
            .expect("a token");
        assert!(self.ownership.lose(self.slot(), newer), "the range drops");
        assert_eq!(self.held(), None);
        held
    }

    fn stamp(&self) -> u64 {
        autumn_harvest_sqlite::fleet_epoch::read(&harvest_file(&self.fx.fleet, "acme"))
            .expect("read the epoch")
    }
}

/// Boot an app on a tenant fleet that owns every slot. The ownership store
/// is a SQLite file beside the control database.
async fn boot_owned() -> Owned {
    use autumn_web::db::fleet_ownership::{FleetOwnership, OwnerId, SlotRange, SqlSlotOwnership};

    let dir = tempfile::tempdir().unwrap();
    let pool = |name: &str| {
        autumn_web::db::create_pool(&DatabaseConfig {
            url: Some(format!("sqlite://{}", dir.path().join(name).display())),
            ..DatabaseConfig::default()
        })
        .expect("pool")
        .expect("a url gives a pool")
    };
    let fleet = fleet(&dir.path().join("fleet"), "tenant");
    let store = SqlSlotOwnership::new(
        pool("ownership.db"),
        Arc::new(autumn_web::time::SystemClock),
    );
    store.ensure_schema().await.expect("ownership schema");
    let ownership = Arc::new(
        FleetOwnership::new(
            Arc::new(store),
            OwnerId::new("host-a").expect("owner"),
            vec![SlotRange::ALL],
            Duration::from_secs(30),
        )
        .expect("ownership"),
    );
    fleet
        .start_ownership(Arc::clone(&ownership))
        .await
        .expect("start ownership");
    provision(&fleet, &["acme"]).await;
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!(
        "sqlite://{}",
        dir.path().join("control.db").display()
    ));
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(pool("control.db"))
        .with_fleet(fleet.clone())
        .plugin(plugin())
        .build();
    Owned {
        fx: Fixture { dir, fleet, client },
        ownership,
    }
}

/// Wait until the run waits on its signal.
async fn waiting_on_go(client: &TestClient, exec: &str) {
    wait_for(
        client,
        &format!("/harvest/tenants/acme/workflows/{exec}/history"),
        |body| {
            body["events"]
                .as_array()
                .is_some_and(|events| events.iter().any(|e| e["type"] == "ActivityCompleted"))
        },
    )
    .await;
}

/// The stored events of `exec` in the Harvest file of `acme`, by type.
fn stored_events(fleet: &DatabaseFleet, exec: &str) -> Vec<String> {
    let raw = rusqlite::Connection::open_with_flags(
        harvest_file(fleet, "acme"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .expect("read the file");
    let mut statement = raw
        .prepare("SELECT event_json FROM harvest_events WHERE exec_id = ?1 ORDER BY seq")
        .expect("prepare");
    statement
        .query_map([exec], |row| row.get::<_, String>(0))
        .expect("query")
        .map(|row| {
            let event: Value = serde_json::from_str(&row.expect("row")).expect("json");
            event["type"].as_str().unwrap_or_default().to_owned()
        })
        .collect()
}

/// Wait until the plugin has no driver of `acme` and the fleet closed it.
async fn fenced_out(owned: &Owned) {
    let key = key(&owned.fx.fleet, "acme");
    let deadline = Instant::now() + Duration::from_secs(15);
    while owned.harvest().open_tenants().contains(&key) || owned.fx.fleet.get_open(&key).is_some() {
        assert!(Instant::now() < deadline, "the fenced driver did not leave");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn signal_go(client: &TestClient, exec: &str) -> u16 {
    client
        .post(&format!("/harvest/tenants/acme/workflows/{exec}/signal/go"))
        .json(&json!({}))
        .send()
        .await
        .status
        .as_u16()
}

/// A host that lost the slot of a tenant commits nothing more to its
/// Harvest file. The next write of the driver meets the commit hook. It
/// answers `421`, as the fleet does for a slot that another host owns, and
/// the driver exits.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_slot_fences_the_tenant_driver_before_its_next_commit() {
    let owned = boot_owned().await;
    let client = &owned.fx.client;
    let exec = start(client, "acme", true).await;
    waiting_on_go(client, &exec).await;
    let before = stored_events(&owned.fx.fleet, &exec);
    // A caller that holds the tenant handle reaches the driver after the
    // loss. The fleet cannot refuse that call, so only the hook stops it.
    let harvest = owned
        .harvest()
        .open(&key(&owned.fx.fleet, "acme"))
        .await
        .expect("open the tenant");

    owned.lose_slot();
    let refused = harvest
        .signal(exec.parse().expect("an id"), "go", json!({}), None)
        .await
        .expect_err("the fence refuses the signal");
    assert!(
        matches!(
            refused,
            HarvestSqliteError::Sqlite(SqliteError::Fenced { .. })
        ),
        "{refused}"
    );
    let again = harvest
        .signal(exec.parse().expect("an id"), "go", json!({}), None)
        .await
        .expect_err("a fenced driver serves no call");
    assert!(
        matches!(
            again,
            HarvestSqliteError::Sqlite(SqliteError::Fenced { .. })
        ),
        "{again}"
    );
    assert_eq!(signal_go(client, &exec).await, 421);
    assert_eq!(
        stored_events(&owned.fx.fleet, &exec),
        before,
        "the signal never lands"
    );
    drop(harvest);
    fenced_out(&owned).await;
}

/// Each open under an epoch records it in the Harvest file, with no
/// replication too.
#[tokio::test(flavor = "multi_thread")]
async fn the_epoch_is_stamped_without_replication() {
    let owned = boot_owned().await;
    assert!(!owned.harvest().replicates());
    let exec = start(&owned.fx.client, "acme", false).await;
    completed(&owned.fx.client, "acme", &exec).await;
    let held = owned.held().expect("the slot is held");
    assert_eq!(owned.stamp(), held);
}

/// A fenced driver clears its registry slot, and the plugin closes the
/// tenant. No driver serves it again until this host holds the slot at a
/// new epoch. That open records the new epoch, and the run finishes.
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_driver_leaves_the_registry_and_the_next_open_needs_a_held_epoch() {
    let owned = boot_owned().await;
    let client = &owned.fx.client;
    let exec = start(client, "acme", true).await;
    waiting_on_go(client, &exec).await;
    let harvest = owned
        .harvest()
        .open(&key(&owned.fx.fleet, "acme"))
        .await
        .expect("open the tenant");
    let old = owned.lose_slot();
    harvest
        .signal(exec.parse().expect("an id"), "go", json!({}), None)
        .await
        .expect_err("the fence refuses the signal");
    drop(harvest);
    // Nothing else closes the tenant: this app runs no ownership loop.
    fenced_out(&owned).await;

    // The slot is not held, so neither a read nor a write opens it.
    client
        .get(&format!("/harvest/tenants/acme/workflows/{exec}"))
        .send()
        .await
        .assert_status(421);
    assert_eq!(signal_go(client, &exec).await, 421);
    assert_eq!(owned.harvest().open_tenants(), Vec::<FleetDbKey>::new());

    // The host claims the slot again, at a newer epoch.
    let _ = owned.ownership.refresh().await;
    let new = owned.held().expect("the slot is held again");
    assert!(new > old, "{new} > {old}");
    assert_eq!(signal_go(client, &exec).await, 202);
    let output = completed(client, "acme", &exec).await;
    assert_eq!(output["who"], json!(key(&owned.fx.fleet, "acme").name()));
    assert_eq!(owned.stamp(), new, "the new open records its epoch");
    assert_replays(client, "acme", &exec).await;
}

/// An archiver that records each document and serves it back.
#[derive(Clone, Default)]
struct ServingArchiver(
    Arc<std::sync::Mutex<Vec<autumn_harvest::history_export::HistoryExportDocument>>>,
);

impl autumn_harvest::HistoryArchiver for ServingArchiver {
    fn archive(
        &self,
        doc: &autumn_harvest::history_export::HistoryExportDocument,
    ) -> autumn_harvest::ArchiverFuture<'_> {
        self.0.lock().unwrap().push(doc.clone());
        Box::pin(async { Ok(()) })
    }

    fn fetch(
        &self,
        execution_id: &autumn_harvest::ExecutionId,
    ) -> autumn_harvest::ArchiveFetchFuture<'_> {
        let found = self
            .0
            .lock()
            .unwrap()
            .iter()
            .find(|doc| doc.execution_id == *execution_id)
            .cloned();
        Box::pin(async move { Ok(found) })
    }
}

/// Retention of a tenant file stamps the tenant on each archive. A tenant
/// route then serves only the archives of its own tenant, as a live run.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_route_serves_only_the_archives_of_its_tenant() {
    let archiver = ServingArchiver::default();
    let plugin = plugin()
        .retention(autumn_harvest::RetentionConfig {
            max_age_secs: Some(1),
            tick_interval_secs: 3600,
            ..autumn_harvest::RetentionConfig::default()
        })
        .history_archiver(archiver.clone());
    let fx = boot_plugin("dev", "tenant", &[], plugin);
    provision(&fx.fleet, &["acme", "bee"]).await;
    let exec = start(&fx.client, "acme", false).await;
    completed(&fx.client, "acme", &exec).await;
    // The age counts on the real clock, from the close of the run.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    fx.client
        .post("/harvest/tenants/acme/admin/retention/run-now")
        .send()
        .await
        .assert_ok();
    let deadline = Instant::now() + Duration::from_secs(15);
    while archiver.0.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "retention archived no run");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let docs = archiver.0.lock().unwrap().clone();
    assert_eq!(docs[0].tenant.as_deref(), Some("acme"), "{docs:?}");

    let own = fx
        .client
        .get(&format!(
            "/harvest/tenants/acme/workflows/{exec}/archived-history"
        ))
        .send()
        .await;
    own.assert_ok();
    let body: Value = own.json();
    assert_eq!(body["execution_id"], exec.as_str());
    assert_eq!(body["tenant"], "acme");
    let other = fx
        .client
        .get(&format!(
            "/harvest/tenants/bee/workflows/{exec}/archived-history"
        ))
        .send()
        .await;
    other.assert_status(404);
    let page = fx
        .client
        .get(&format!(
            "/harvest/tenants/bee/ui/workflows/{exec}/archived-history"
        ))
        .send()
        .await;
    page.assert_status(404);
    // A caller with no tenant binding reads every archive on the control
    // route, as on Postgres.
    let control = fx
        .client
        .get(&format!("/harvest/workflows/{exec}/archived-history"))
        .send()
        .await;
    control.assert_ok();
}

/// Waits for `go`, under a three-hour SLA.
#[workflow(sla = "3h")]
async fn sla_flow(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())
}

/// The stored SLA budget of one run of a Harvest file.
fn sla_ms(file: &Path, exec: &str) -> Option<i64> {
    rusqlite::Connection::open(file)
        .expect("open the Harvest file")
        .query_row(
            "SELECT sla_ms FROM harvest_executions WHERE exec_id = ?1",
            rusqlite::params![exec],
            |row| row.get(0),
        )
        .expect("the run row")
}

/// Start one `sla_flow` run on `prefix`, such as a tenant route.
async fn start_sla(client: &TestClient, prefix: &str) -> String {
    let response = client
        .post(&format!("{prefix}/workflows/sla_flow/start"))
        .json(&json!({ "input": {} }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().unwrap().to_owned()
}

/// The plugin installs one run-default cache on the control runtime and on
/// each tenant runtime. The control driver reloads it from the control file.
/// So an override in the control file reaches a tenant start within one TTL.
#[tokio::test(flavor = "multi_thread")]
async fn a_control_file_override_reaches_each_tenant_within_one_ttl() {
    let plugin = HarvestPlugin::new()
        .workflows(workflows![tenant_flow, sla_flow])
        .activities(activities![whoami])
        .sqlite_per_tenant()
        .api("/harvest");
    let fx = boot_plugin("dev", "tenant", &[], plugin);
    provision(&fx.fleet, &["acme"]).await;
    let tenant_file = harvest_file(&fx.fleet, "acme");
    let control_file = fx.dir.path().join("control.harvest.db");
    let three_hours = Some(3 * 3_600_000);

    let before = start_sla(&fx.client, "/harvest/tenants/acme").await;
    assert_eq!(sla_ms(&tenant_file, &before), three_hours);

    let conn = rusqlite::Connection::open(&control_file).expect("open the control file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    autumn_harvest_sqlite::run_defaults::write(
        &conn,
        &autumn_harvest::run_default_rules::RunDefaultChange {
            workflow_name: "sla_flow",
            patch: autumn_harvest::run_defaults::RunDefaultPatch {
                sla: Some(Some(Duration::from_secs(300))),
                ..autumn_harvest::run_defaults::RunDefaultPatch::default()
            },
            clear: false,
            actor: "ops",
            reason: None,
        },
    )
    .expect("store the override in the control file");
    let written = Instant::now();
    let bound = autumn_harvest::run_defaults::RUN_DEFAULTS_TTL + Duration::from_secs(5);
    loop {
        let exec = start_sla(&fx.client, "/harvest/tenants/acme").await;
        if sla_ms(&tenant_file, &exec) == Some(300_000) {
            break;
        }
        assert!(
            written.elapsed() < bound,
            "the override must reach the tenant within one TTL"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let control = start_sla(&fx.client, "/harvest").await;
    assert_eq!(
        sla_ms(&control_file, &control),
        Some(300_000),
        "the control runtime shares the cache"
    );
    assert_eq!(
        sla_ms(&tenant_file, &before),
        three_hours,
        "a run in flight keeps its deadline"
    );
}

fn sla_plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![sla_flow])
        .sqlite_per_tenant()
        .api("/harvest")
}

/// PATCH the SLA of `sla_flow` with a recompute. Returns the recompute
/// report.
async fn recompute_sla(fx: &Fixture, sla_secs: u64) -> Value {
    let response = fx
        .client
        .patch("/harvest/admin/workflow-types/sla_flow/run-defaults")
        .json(&json!({ "sla_secs": sla_secs, "recompute_in_flight": true }))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    body["recompute"].clone()
}

/// The recompute of the run-defaults route moves the in-flight runs of the
/// control file and of each tenant file. Each tenant file reads the
/// override from the control file.
#[tokio::test(flavor = "multi_thread")]
async fn the_run_defaults_recompute_moves_the_runs_of_each_tenant() {
    let fx = boot_plugin("dev", "tenant", &[], sla_plugin());
    provision(&fx.fleet, &["acme", "globex"]).await;
    let control_file = fx.dir.path().join("control.harvest.db");
    let control = start_sla(&fx.client, "/harvest").await;
    let acme = start_sla(&fx.client, "/harvest/tenants/acme").await;
    let globex = start_sla(&fx.client, "/harvest/tenants/globex").await;

    let report = recompute_sla(&fx, 60).await;
    assert_eq!(report["moved_runs"], 3, "{report}");
    assert_eq!(report["unavailable_shards"], json!([]), "{report}");
    assert_eq!(report["superseded"], false, "{report}");
    assert_eq!(sla_ms(&control_file, &control), Some(60_000));
    for (tenant, exec) in [("acme", &acme), ("globex", &globex)] {
        assert_eq!(
            sla_ms(&harvest_file(&fx.fleet, tenant), exec),
            Some(60_000),
            "{tenant}"
        );
    }
    assert_eq!(recompute_sla(&fx, 60).await["moved_runs"], 0);
    fx.fleet.close_all().await;
}

/// A per-tenant fleet with slot keys keeps one file per slot. The recompute
/// moves the runs of each slot file, and names the slot as its shard.
#[tokio::test(flavor = "multi_thread")]
async fn the_run_defaults_recompute_moves_the_runs_of_each_slot_file() {
    let fx = boot_plugin("dev", "slot", &["acme"], sla_plugin());
    let exec = start_sla(&fx.client, "/harvest/tenants/acme").await;

    let report = recompute_sla(&fx, 60).await;
    assert_eq!(report["moved_runs"], 1, "{report}");
    assert_eq!(report["unavailable_shards"], json!([]), "{report}");
    assert_eq!(
        sla_ms(&harvest_file(&fx.fleet, "acme"), &exec),
        Some(60_000)
    );
    fx.fleet.close_all().await;
}

/// Capped at 3 under its own key.
#[activity(max_concurrent = 3)]
async fn capped_call(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

fn cap_plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![sla_flow])
        .activities(activities![capped_call])
        .sqlite_per_tenant()
        .api("/harvest")
}

/// Insert a pending task row of `capped_call` under the code cap, on a
/// queue that no worker polls. Returns its id.
fn parked_capped_task(file: &Path) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let conn = rusqlite::Connection::open(file).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn.execute(
        "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
         state, attempt, run_at, seq, scheduled_at, concurrency_key, concurrency_cap) \
         VALUES (?1, ?2, ?3, 'capped_call', 'null', 'parked', 'PENDING', 0, 0, \
                 (SELECT COALESCE(MAX(seq), 0) + 1 FROM harvest_tasks), 0, 'capped_call', 3)",
        rusqlite::params![
            id,
            uuid::Uuid::new_v4().to_string(),
            uuid::Uuid::new_v4().to_string()
        ],
    )
    .expect("insert a task row");
    id
}

/// The stored cap of the task row `id` of a Harvest file.
fn task_cap(file: &Path, id: &str) -> Option<i64> {
    rusqlite::Connection::open(file)
        .expect("open the Harvest file")
        .query_row(
            "SELECT concurrency_cap FROM harvest_tasks WHERE task_id = ?1",
            rusqlite::params![id],
            |row| row.get(0),
        )
        .expect("the task row")
}

/// A change of the activity cap rewrites the live rows of the control file
/// and of each tenant file. Each tenant file reads the override from the
/// control file.
#[tokio::test(flavor = "multi_thread")]
async fn the_activity_cap_rewrite_reaches_each_tenant_file() {
    let fx = boot_plugin("dev", "tenant", &[], cap_plugin());
    provision(&fx.fleet, &["acme", "globex"]).await;
    let control_file = fx.dir.path().join("control.harvest.db");
    // A run opens the file of each tenant.
    start_sla(&fx.client, "/harvest").await;
    start_sla(&fx.client, "/harvest/tenants/acme").await;
    start_sla(&fx.client, "/harvest/tenants/globex").await;
    let control = parked_capped_task(&control_file);
    let acme = parked_capped_task(&harvest_file(&fx.fleet, "acme"));
    let globex = parked_capped_task(&harvest_file(&fx.fleet, "globex"));

    let response = fx
        .client
        .patch("/harvest/admin/activity-types/capped_call/defaults")
        .json(&json!({ "max_concurrent": 1 }))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    let report = &body["cap_rewrite"];
    assert_eq!(report["rewritten_tasks"], 3, "{report}");
    assert_eq!(report["unavailable_shards"], json!([]), "{report}");
    assert_eq!(report["superseded"], false, "{report}");
    assert_eq!(task_cap(&control_file, &control), Some(1));
    assert_eq!(task_cap(&harvest_file(&fx.fleet, "acme"), &acme), Some(1));
    assert_eq!(
        task_cap(&harvest_file(&fx.fleet, "globex"), &globex),
        Some(1)
    );
    fx.fleet.close_all().await;
}

/// The source of the trigger of the erasure test. It returns its input.
#[workflow]
async fn fleet_trig_src(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The target of the trigger of the erasure test. It returns its input.
#[workflow]
async fn fleet_trig_copy(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Mirrors `erase_answer_lists_the_erased_trigger_target`. A tenant file
/// has no slot, so the trigger target of a tenant run starts in the same
/// tenant file. The tenant erase route reaches that target.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_erasure_reaches_the_trigger_target_in_the_tenant_file() {
    const PII: &str = "alice@example.com";
    let trigger = autumn_harvest::completion_trigger::CompletionTrigger::new(
        "fleet_trig_src",
        "fleet_trig_copy",
    );
    let fx = boot_plugin(
        "dev",
        "tenant",
        &[],
        HarvestPlugin::new()
            .workflows(workflows![tenant_flow, fleet_trig_src, fleet_trig_copy])
            .activities(activities![whoami])
            .completion_triggers(vec![trigger.clone()])
            .sqlite_per_tenant()
            .api("/harvest"),
    );
    provision(&fx.fleet, &["acme"]).await;
    let response = fx
        .client
        .post("/harvest/tenants/acme/workflows/fleet_trig_src/start")
        .json(&json!({ "input": { "email": PII } }))
        .send()
        .await;
    response.assert_status(201);
    let source = response.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();
    completed(&fx.client, "acme", &source).await;
    let key = format!("completion-trigger-{}-{source}", trigger.id);
    let file = harvest_file(&fx.fleet, "acme");
    let deadline = Instant::now() + Duration::from_secs(15);
    let target = loop {
        let conn = rusqlite::Connection::open(&file).unwrap();
        conn.busy_timeout(Duration::from_secs(5)).unwrap();
        let found: Option<String> = conn
            .query_row(
                "SELECT exec_id FROM harvest_executions WHERE workflow_id = ?1",
                [&key],
                |row| row.get(0),
            )
            .ok();
        if let Some(found) = found {
            break found;
        }
        assert!(
            Instant::now() < deadline,
            "no trigger target in the tenant file"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    completed(&fx.client, "acme", &target).await;

    let response = fx
        .client
        .post(&format!(
            "/harvest/tenants/acme/workflows/{source}/erase-payloads"
        ))
        .json(&json!({ "reason": "gdpr" }))
        .send()
        .await;

    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(
        body["trigger_targets"][0]["trigger_id"],
        json!(trigger.id.to_string()),
        "{body}"
    );
    assert_eq!(
        body["trigger_targets"][0]["outcome"]["execution_id"],
        json!(target),
        "{body}"
    );
    let conn = rusqlite::Connection::open(&file).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    let input: String = conn
        .query_row(
            "SELECT input_json FROM harvest_executions WHERE exec_id = ?1",
            [&target],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!input.contains(PII), "the target keeps no PII: {input}");
}

/// Wait until the tenant file of `tenant` holds a `fleet_trig_copy` run
/// with the workflow id `workflow_id`.
async fn wait_for_trigger_target(fleet: &DatabaseFleet, tenant: &str, workflow_id: &str) {
    let file = harvest_file(fleet, tenant);
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let conn = rusqlite::Connection::open(&file).unwrap();
        conn.busy_timeout(Duration::from_secs(5)).unwrap();
        let found: Option<String> = conn
            .query_row(
                "SELECT exec_id FROM harvest_executions WHERE workflow_id = ?1",
                [workflow_id],
                |row| row.get(0),
            )
            .ok();
        if found.is_some() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "no trigger target {workflow_id} in the file of {tenant}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A trigger that the control route creates reaches each tenant file. A
/// tenant with a running Harvest takes it at the create. A tenant that
/// opens later reads it from the control file at its open. The control
/// list shows one row. Postgres writes the row to every shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_route_trigger_reaches_each_tenant_file() {
    let fx = boot_plugin(
        "dev",
        "tenant",
        &[],
        HarvestPlugin::new()
            .workflows(workflows![tenant_flow, fleet_trig_src, fleet_trig_copy])
            .activities(activities![whoami])
            .sqlite_per_tenant()
            .api("/harvest"),
    );
    provision(&fx.fleet, &["acme"]).await;
    let waiting = start(&fx.client, "acme", true).await;
    let id = uuid::Uuid::new_v4();
    let response = fx
        .client
        .post("/harvest/admin/completion-triggers")
        .json(&json!({
            "id": id,
            "source_workflow_name": "fleet_trig_src",
            "target_workflow_name": "fleet_trig_copy",
        }))
        .send()
        .await;
    response.assert_status(201);
    assert_eq!(
        list_len(&fx.client, "/harvest/admin/completion-triggers").await,
        1
    );
    provision(&fx.fleet, &["globex"]).await;

    for tenant in ["acme", "globex"] {
        let response = fx
            .client
            .post(&format!(
                "/harvest/tenants/{tenant}/workflows/fleet_trig_src/start"
            ))
            .json(&json!({ "input": { "tenant": tenant } }))
            .send()
            .await;
        response.assert_status(201);
        let source = response.json::<Value>()["execution_id"]
            .as_str()
            .unwrap()
            .to_owned();
        completed(&fx.client, tenant, &source).await;
        let key = format!("completion-trigger-{id}-{source}");
        wait_for_trigger_target(&fx.fleet, tenant, &key).await;
    }
    let response = fx
        .client
        .post(&format!(
            "/harvest/tenants/acme/workflows/{waiting}/signal/go"
        ))
        .json(&json!(null))
        .send()
        .await;
    assert!(response.status.is_success(), "{}", response.status);
    fx.fleet.close_all().await;
}

/// Set by a test to release each `tenant_held` run.
static TENANT_RELEASED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Sets [`TENANT_RELEASED`] when it drops, so a failed test frees its
/// driver.
struct TenantRelease;

impl Drop for TenantRelease {
    fn drop(&mut self) {
        TENANT_RELEASED.store(true, std::sync::atomic::Ordering::Release);
    }
}

/// Waits until a test sets [`TENANT_RELEASED`], so its task stays
/// `RUNNING`.
#[activity]
async fn tenant_hold(_ctx: &ActivityContext, _input: Value) -> Result<(), String> {
    while !TENANT_RELEASED.load(std::sync::atomic::Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

/// Runs one `tenant_hold` task.
#[workflow]
async fn tenant_held(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.execute_activity(&tenant_hold_info(), json!(null))
        .await
        .map_err(|error| error.to_string())
}

/// A worker names the work of each tenant file that it drives. The detail
/// lists the `RUNNING` task of a tenant run, and the pinned list names the
/// run.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_names_the_work_of_each_tenant_file_it_drives() {
    TENANT_RELEASED.store(false, std::sync::atomic::Ordering::Release);
    let _release = TenantRelease;
    let fx = boot_plugin(
        "dev",
        "tenant",
        &[],
        plugin()
            .workflows(workflows![tenant_held])
            .activities(activities![tenant_hold])
            .worker(autumn_harvest::builder::WorkerConfig {
                worker_heartbeat_interval: Duration::from_millis(100),
                ..autumn_harvest::builder::WorkerConfig::default()
            }),
    );
    provision(&fx.fleet, &["acme"]).await;
    let response = fx
        .client
        .post("/harvest/tenants/acme/workflows/tenant_held/start")
        .json(&json!({ "input": null }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    let exec = body["execution_id"].as_str().unwrap().to_owned();
    let rows = wait_for(&fx.client, "/harvest/workers", |body| {
        body.as_array().is_some_and(|rows| !rows.is_empty())
    })
    .await;
    let id = rows[0]["worker_id"].as_str().expect("an id").to_owned();

    let pinned = wait_for(
        &fx.client,
        &format!("/harvest/workers/{id}/pinned"),
        |body| body.as_array().is_some_and(|rows| !rows.is_empty()),
    )
    .await;
    assert_eq!(pinned[0]["execution_id"], exec.as_str(), "{pinned}");
    assert_eq!(pinned[0]["workflow_name"], "tenant_held", "{pinned}");
    let detail = wait_for(&fx.client, &format!("/harvest/workers/{id}"), |body| {
        body["active_task_ids"]
            .as_array()
            .is_some_and(|ids| !ids.is_empty())
    })
    .await;
    assert_eq!(detail["worker_id"], id.as_str(), "{detail}");
    TENANT_RELEASED.store(true, std::sync::atomic::Ordering::Release);
    fx.fleet.close_all().await;
}
