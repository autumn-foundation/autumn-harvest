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

/// Names the slot whose driver runs it.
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

fn plugin(shard_count: u32, harvest_file: &Path) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![slot_flow, held, napper])
        .activities(activities![whereami, hold])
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
    let control = dir.join(format!("{name}.harvest.db"));
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(&control_db))
        .plugin(plugin(shard_count, &control))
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
/// status of the fleet fence.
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
    // A start of an id that hashes to the slot of host b is refused here.
    a.client
        .post("/harvest/workflows/slot_flow/start")
        .json(&json!({ "workflow_id": id_on(2, "slot_flow", slot(8192), "again"), "input": false }))
        .send()
        .await
        .assert_status(421);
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
        for raw in other {
            host.client
                .post("/harvest/workflows/slot_flow/start")
                .json(&json!({ "workflow_id": id_on(4, "slot_flow", slot(raw), "spread"), "input": false }))
                .send()
                .await
                .assert_status(421);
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
