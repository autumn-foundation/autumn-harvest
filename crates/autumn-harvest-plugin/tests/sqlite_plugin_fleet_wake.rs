//! A closed tenant wakes when its next timer or schedule slot is due.
//!
//! Each test boots a real app on a temp directory: a control database, a
//! tenant fleet and the plugin with `sqlite_per_tenant()`. A test reads the
//! tenant Harvest file read only, so no read opens the tenant.
//!
//! ```bash
//! cargo test -p autumn-harvest-plugin --features sqlite --test sqlite_plugin_fleet_wake
//! ```

#![cfg(feature = "sqlite")]
// The `#[workflow]` macro needs an `async fn`, and reads the unused input.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{ExecutionFilter, ExecutionSummary, HarvestFleet};
use autumn_harvest_sqlite::SqliteReader;
use autumn_web::config::{AutumnConfig, DatabaseConfig, DatabaseFleetConfig};
use autumn_web::db::fleet::DatabaseFleet;
use autumn_web::db::fleet_ownership::{
    FleetOwnership, OwnerId, SlotOwnershipStore, SlotRange, SqlSlotOwnership,
};
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// The default driver tick, which is also the sweep interval. No test app
/// sets `harvest.sqlite.tick_ms`.
const TICK: Duration = Duration::from_millis(250);

/// The time that a background open and a first drive pass may take on a
/// loaded CI host.
const SLACK: Duration = Duration::from_millis(1500);

/// Sleeps on a durable timer of `secs` seconds.
#[workflow]
async fn napper(ctx: &WorkflowContext, secs: u64) -> Result<(), String> {
    ctx.timer("nap", secs).await.map_err(|e| e.to_string())?;
    Ok(())
}

/// The target of a schedule. It ends at once.
#[workflow]
async fn beat(_ctx: &WorkflowContext, _n: Value) -> Result<(), String> {
    Ok(())
}

/// Stages one write ledger entry, as an agent write does.
#[activity]
async fn ledger_write(ctx: &ActivityContext, _n: Value) -> Result<Value, String> {
    let entry = ctx
        .write_ledger_entry(autumn_harvest::write_ledger::LedgerStep::Call)
        .ok_or("the ledger switch is off")?;
    ctx.record_write(entry, None, None)
        .map_err(|e| e.to_string())?;
    Ok(json!({"sent": true}))
}

/// Sleeps on a durable timer, then writes one ledger row.
#[workflow]
async fn napper_then_write(ctx: &WorkflowContext, secs: u64) -> Result<Value, String> {
    ctx.timer("nap", secs).await.map_err(|e| e.to_string())?;
    ctx.execute_activity(&ledger_write_info(), json!(secs))
        .await
        .map_err(|e| e.to_string())
}

/// A ledger sink that keeps each record.
#[derive(Default)]
struct Keep(std::sync::Mutex<Vec<autumn_harvest::write_ledger::WriteLedgerRecord>>);

impl autumn_harvest::write_ledger::WriteLedgerSink for Keep {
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

struct Host {
    fleet: DatabaseFleet,
    client: TestClient,
}

fn fleet_at(root: &Path) -> DatabaseFleet {
    let config: DatabaseFleetConfig = serde_json::from_value(json!({
        "mode": "tenant",
        "root": root.display().to_string(),
        "max_open": 8,
        "pool_size": 2,
        "create_on_demand": true,
        "idle_close_secs": 0,
    }))
    .expect("fleet config");
    DatabaseFleet::builder(config).build().expect("fleet")
}

fn control_url(dir: &Path) -> String {
    format!("sqlite://{}", dir.join("control.db").display())
}

fn control_pool(
    dir: &Path,
) -> diesel_async::pooled_connection::deadpool::Pool<autumn_web::db::RuntimeConnection> {
    autumn_web::db::create_pool(&DatabaseConfig {
        url: Some(control_url(dir)),
        ..DatabaseConfig::default()
    })
    .expect("control pool")
    .expect("a url gives a pool")
}

/// Boot one host on `root`, with the control database in `dir`. The control
/// Harvest of each host gets its own file.
fn boot(dir: &Path, host: &str, fleet: DatabaseFleet) -> Host {
    let mut config = AutumnConfig::default();
    config.database.url = Some(control_url(dir));
    let plugin = HarvestPlugin::new()
        .workflows(workflows![napper, beat])
        .sqlite_per_tenant()
        .sqlite_path(dir.join(format!("{host}.harvest.db")))
        .api("/harvest");
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(dir))
        .with_fleet(fleet.clone())
        .plugin(plugin)
        .build();
    Host { fleet, client }
}

/// Boot one host, as [`boot`] does, with the write ledger streamed to
/// `sink`.
fn boot_with_ledger(dir: &Path, fleet: DatabaseFleet, sink: Arc<Keep>) -> Host {
    use autumn_harvest::write_ledger::{LedgerCode, WriteLedgerConfig, WriteLedgerExport};
    let export = WriteLedgerExport::new(
        sink,
        autumn_harvest::completion_callback::CallbackSecret::new(b"ledger".to_vec()),
        autumn_harvest::audit_chain::AuditChainKey::new(vec![3; 32]).expect("a chain key"),
    )
    .expect("an export");
    let ledger = WriteLedgerConfig::new(
        LedgerCode::new("root-1").expect("a code"),
        autumn_harvest::ledger_digest::LedgerRoot::generate(),
    )
    .with_export(export);
    let mut config = AutumnConfig::default();
    config.database.url = Some(control_url(dir));
    let plugin = HarvestPlugin::new()
        .workflows(workflows![napper_then_write])
        .activities(activities![ledger_write])
        .write_ledger(ledger)
        .sqlite_per_tenant()
        .sqlite_path(dir.join("a.harvest.db"))
        .api("/harvest");
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(dir))
        .with_fleet(fleet.clone())
        .plugin(plugin)
        .build();
    Host { fleet, client }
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

/// The runs of `workflow` in the Harvest file, read only.
fn runs(file: &Path, workflow: &str) -> Vec<ExecutionSummary> {
    let reader = SqliteReader::open(file).expect("reader");
    reader
        .list_executions(&ExecutionFilter::new().workflow_name(workflow.to_owned()))
        .expect("list")
        .executions
}

fn state(run: &ExecutionSummary) -> String {
    run.state.clone().into_value().unwrap_or_default()
}

fn workflow_id(run: &ExecutionSummary) -> String {
    run.workflow_id.clone().into_value().unwrap_or_default()
}

/// The wake row of `tenant` in the control database: `None` with no row.
async fn wake_row(dir: &Path, tenant: &FleetDbKey) -> Option<Option<i64>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::BigInt>)]
        next_wake_at: Option<i64>,
    }
    let pool = control_pool(dir);
    let mut conn = pool.get().await.expect("control connection");
    diesel_async::RunQueryDsl::load::<Row>(
        diesel::sql_query("SELECT next_wake_at FROM harvest_tenant_wakes WHERE tenant_key = ?")
            .bind::<diesel::sql_types::Text, _>(tenant.name()),
        &mut *conn,
    )
    .await
    .expect("wake row")
    .into_iter()
    .next()
    .map(|row| row.next_wake_at)
}

fn harvest_fleet(host: &Host) -> HarvestFleet {
    host.client
        .state()
        .extension::<HarvestFleet>()
        .map(|fleet| (*fleet).clone())
        .expect("the plugin installs HarvestFleet")
}

/// Wait until `done`, or fail after `within`.
async fn eventually(within: Duration, what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + within;
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Close `tenant`, then wait until the fleet and the plugin both see it
/// closed.
async fn close(host: &Host, tenant: &str) {
    let key = key(&host.fleet, tenant);
    host.fleet.close(&key).await;
    let harvest = harvest_fleet(host);
    eventually(Duration::from_secs(10), "the tenant closes", || {
        host.fleet.get_open(&key).is_none() && harvest.open_tenants().is_empty()
    })
    .await;
}

async fn start(client: &TestClient, tenant: &str, workflow: &str, input: Value) -> String {
    let response = client
        .post(&format!(
            "/harvest/tenants/{tenant}/workflows/{workflow}/start"
        ))
        .json(&json!({ "input": input }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().unwrap().to_owned()
}

/// Wait until the timer of `exec` is armed. The tenant is open, so the read
/// goes through the API.
async fn armed(client: &TestClient, tenant: &str, exec: &str) {
    let path = format!("/harvest/tenants/{tenant}/workflows/{exec}/history");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let response = client.get(&path).send().await;
        if response.status.is_success() && response.text().contains("TimerStarted") {
            return;
        }
        assert!(Instant::now() < deadline, "the timer never armed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A tenant with a timer 5 s out is closed, and no request opens it. The
/// timer fires within one sweep of its deadline. The sweep then closes the
/// tenant again.
#[tokio::test(flavor = "multi_thread")]
async fn a_closed_tenant_wakes_for_its_timer() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("fleet");
    let host = boot(dir.path(), "a", fleet_at(&root));
    drop(
        host.fleet
            .provision(&key(&host.fleet, "acme"))
            .await
            .expect("provision"),
    );
    let exec = start(&host.client, "acme", "napper", json!(5)).await;
    armed(&host.client, "acme", &exec).await;
    close(&host, "acme").await;

    let file = harvest_file(&host.fleet, "acme");
    let run = || runs(&file, "napper").into_iter().next().expect("the run");
    assert_eq!(state(&run()), "RUNNING", "nothing ran while closed");
    let started = run().started_at.into_value().expect("started_at");
    let due = started + jiff::SignedDuration::from_secs(5);

    eventually(
        Duration::from_secs(5) + TICK + SLACK * 4,
        "the timer fires",
        || state(&run()) == "COMPLETED",
    )
    .await;
    let closed = run().closed_at.into_value().expect("closed_at");
    assert!(closed >= due, "the timer fired early: {closed} < {due}");
    let late = std::time::Duration::try_from(closed - due).unwrap_or_default();
    assert!(late <= TICK + SLACK, "the timer fired {late:?} late");

    // The sweep lets the fleet close the tenant again.
    let harvest = harvest_fleet(&host);
    let acme = key(&host.fleet, "acme");
    eventually(Duration::from_secs(10), "the tenant closes again", || {
        host.fleet.get_open(&acme).is_none() && harvest.open_tenants().is_empty()
    })
    .await;
    host.fleet.close_all().await;
}

/// A closed tenant wakes for a timer, and the woken drive writes a ledger
/// row. The wake streams that row before the fleet closes the tenant, as
/// the Postgres resident streams it at its next tick.
#[tokio::test(flavor = "multi_thread")]
async fn a_woken_tenant_streams_its_ledger_rows_before_it_closes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("fleet");
    let sink = Arc::new(Keep::default());
    let host = boot_with_ledger(dir.path(), fleet_at(&root), Arc::clone(&sink));
    drop(
        host.fleet
            .provision(&key(&host.fleet, "acme"))
            .await
            .expect("provision"),
    );
    let exec = start(&host.client, "acme", "napper_then_write", json!(2)).await;
    armed(&host.client, "acme", &exec).await;
    close(&host, "acme").await;

    let file = harvest_file(&host.fleet, "acme");
    let run = || {
        runs(&file, "napper_then_write")
            .into_iter()
            .next()
            .expect("the run")
    };
    eventually(
        Duration::from_secs(2) + TICK + SLACK * 4,
        "the run ends",
        || state(&run()) == "COMPLETED",
    )
    .await;
    let harvest = harvest_fleet(&host);
    let acme = key(&host.fleet, "acme");
    eventually(Duration::from_secs(10), "the tenant closes again", || {
        host.fleet.get_open(&acme).is_none() && harvest.open_tenants().is_empty()
    })
    .await;
    let records = sink.0.lock().expect("lock").clone();
    assert_eq!(
        records.len(),
        1,
        "the wake streamed the row before the close"
    );
    host.fleet.close_all().await;
}

/// A deliverer that answers 503 to its first call and 200 after that. It
/// counts its calls.
#[derive(Default)]
struct FailOnce(std::sync::atomic::AtomicUsize);

impl autumn_harvest::completion_callback::CompletionCallbackDeliverer for FailOnce {
    fn deliver<'a>(
        &'a self,
        _target_url: &'a str,
        _body: &'a [u8],
        _headers: &'a [(&'static str, String)],
    ) -> autumn_harvest::completion_callback::DeliverFuture<'a> {
        let call = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let status = if call == 0 { 503 } else { 200 };
        Box::pin(
            async move { autumn_harvest::completion_callback::DeliveryAttempt::success(status) },
        )
    }
}

impl FailOnce {
    fn calls(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Boot one host, as [`boot`] does, with completion callbacks sent by
/// `deliverer` after a fixed backoff of `backoff`.
fn boot_with_callbacks(
    dir: &Path,
    fleet: DatabaseFleet,
    deliverer: Arc<FailOnce>,
    backoff: Duration,
) -> Host {
    use autumn_harvest::completion_callback::{CompletionCallbackBuilderConfig, HostAllowlist};
    let callbacks = CompletionCallbackBuilderConfig {
        allowlist: HostAllowlist::new().with_pattern("hook.example"),
        deliverer: Some(deliverer),
        retry_policy: autumn_harvest::policy::RetryPolicy::fixed(5, backoff)
            .with_jitter(autumn_harvest::policy::JitterPolicy::None),
        ..CompletionCallbackBuilderConfig::default()
    };
    let mut config = AutumnConfig::default();
    config.database.url = Some(control_url(dir));
    let plugin = HarvestPlugin::new()
        .workflows(workflows![beat])
        .completion_callbacks(callbacks)
        .sqlite_per_tenant()
        .sqlite_path(dir.join("a.harvest.db"))
        .api("/harvest");
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(dir))
        .with_fleet(fleet.clone())
        .plugin(plugin)
        .build();
    Host { fleet, client }
}

/// The state of the one delivery row in `file`, read only.
fn delivery_state(file: &Path) -> Option<String> {
    let conn =
        rusqlite::Connection::open_with_flags(file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .ok()?;
    conn.busy_timeout(Duration::from_secs(5)).ok()?;
    conn.query_row(
        "SELECT state FROM harvest_completion_deliveries",
        [],
        |row| row.get(0),
    )
    .ok()
}

/// A delivery fails once and backs off, then its tenant closes. The tenant
/// wakes when the backoff ends, and the wake sends the delivery before the
/// fleet closes the tenant again.
#[tokio::test(flavor = "multi_thread")]
async fn a_closed_tenant_wakes_to_send_a_due_callback() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("fleet");
    let deliverer = Arc::new(FailOnce::default());
    let backoff = Duration::from_secs(2);
    let host = boot_with_callbacks(dir.path(), fleet_at(&root), Arc::clone(&deliverer), backoff);
    drop(
        host.fleet
            .provision(&key(&host.fleet, "acme"))
            .await
            .expect("provision"),
    );
    let response = host
        .client
        .post("/harvest/tenants/acme/workflows/beat/start")
        .json(&json!({
            "input": 1,
            "completion_callbacks": [
                { "url": "https://hook.example/done", "filter": { "type": "AnyTerminal" } }
            ]
        }))
        .send()
        .await;
    response.assert_status(201);
    let file = harvest_file(&host.fleet, "acme");
    // The row is `INFLIGHT` from the claim to the apply of the attempt.
    eventually(
        Duration::from_secs(10),
        "the first attempt backs off",
        || deliverer.calls() == 1 && delivery_state(&file).as_deref() == Some("PENDING"),
    )
    .await;
    close(&host, "acme").await;

    eventually(backoff + TICK + SLACK * 4, "the woken tenant sends", || {
        delivery_state(&file).as_deref() == Some("DELIVERED")
    })
    .await;
    assert_eq!(deliverer.calls(), 2);
    let harvest = harvest_fleet(&host);
    let acme = key(&host.fleet, "acme");
    eventually(Duration::from_secs(10), "the tenant closes again", || {
        host.fleet.get_open(&acme).is_none() && harvest.open_tenants().is_empty()
    })
    .await;
    host.fleet.close_all().await;
}

/// Create a schedule of `beat` every `secs` seconds on `tenant`.
async fn schedule(client: &TestClient, tenant: &str, secs: u64) {
    let response = client
        .post(&format!(
            "/harvest/tenants/{tenant}/admin/schedules/workflow"
        ))
        .json(&json!({
            "workflow_name": "beat",
            "schedule_expr": format!("interval:{secs}"),
            "input": null,
        }))
        .send()
        .await;
    response.assert_status(201);
}

/// Each slot of the schedule ran once, and at least `slots` slots ran.
fn assert_each_slot_ran_once(file: &Path, slots: usize) {
    let runs = runs(file, "beat");
    let ids: Vec<String> = runs.iter().map(workflow_id).collect();
    let unique: HashSet<&String> = ids.iter().collect();
    assert_eq!(unique.len(), ids.len(), "a slot ran twice: {ids:?}");
    assert!(runs.len() >= slots, "{} of {slots} slots ran", runs.len());
}

/// A schedule slot of a closed tenant runs once.
#[tokio::test(flavor = "multi_thread")]
async fn a_closed_tenant_runs_a_schedule_slot_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("fleet");
    let host = boot(dir.path(), "a", fleet_at(&root));
    drop(
        host.fleet
            .provision(&key(&host.fleet, "acme"))
            .await
            .expect("provision"),
    );
    schedule(&host.client, "acme", 2).await;
    close(&host, "acme").await;

    // A slot can fire before the close. Count the slots after it.
    let file = harvest_file(&host.fleet, "acme");
    let before = runs(&file, "beat").len();
    eventually(Duration::from_secs(15), "two more slots run", || {
        runs(&file, "beat")
            .iter()
            .filter(|run| state(run) == "COMPLETED")
            .count()
            >= before + 2
    })
    .await;
    assert_each_slot_ran_once(&file, before + 2);
    host.fleet.close_all().await;
}

/// A delete removes the wake row, so no sweep opens a deleted tenant.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_removes_the_wake_row() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("fleet");
    let host = boot(dir.path(), "a", fleet_at(&root));
    let acme = key(&host.fleet, "acme");
    drop(host.fleet.provision(&acme).await.expect("provision"));
    let exec = start(&host.client, "acme", "napper", json!(600)).await;
    armed(&host.client, "acme", &exec).await;
    close(&host, "acme").await;
    wait_row(dir.path(), &acme, "the row holds the timer", |row| {
        row.is_some_and(|at| at.is_some())
    })
    .await;

    assert!(host.fleet.delete(&acme).await.expect("delete"));
    wait_row(dir.path(), &acme, "the row is gone", |row| row.is_none()).await;
    host.fleet.close_all().await;
}

/// Write a wake row for `tenant`, as another host does.
async fn put_row(dir: &Path, tenant: &FleetDbKey, at: i64) {
    let pool = control_pool(dir);
    let mut conn = pool.get().await.expect("control connection");
    diesel_async::RunQueryDsl::execute(
        diesel::sql_query(
            "INSERT INTO harvest_tenant_wakes (tenant_key, routing_slot, next_wake_at) \
             VALUES (?, ?, ?)",
        )
        .bind::<diesel::sql_types::Text, _>(tenant.name())
        .bind::<diesel::sql_types::Integer, _>(i32::from(tenant.routing_slot()))
        .bind::<diesel::sql_types::BigInt, _>(at),
        &mut *conn,
    )
    .await
    .expect("put row");
}

/// Wait until the wake row of `tenant` passes `done`, or fail.
async fn wait_row(
    dir: &Path,
    tenant: &FleetDbKey,
    what: &str,
    done: impl Fn(Option<Option<i64>>) -> bool + Send + Sync,
) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done(wake_row(dir, tenant).await) {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A fleet on `root` that owns the slot range `start..=end`, through the
/// ownership table in the shared control database.
async fn owned_fleet(dir: &Path, root: &Path, owner: &str, start: u16, end: u16) -> DatabaseFleet {
    let fleet = fleet_at(root);
    let store = SqlSlotOwnership::new(control_pool(dir), Arc::new(autumn_web::time::AmbientClock));
    store.ensure_schema().await.expect("ownership schema");
    let ownership = Arc::new(
        FleetOwnership::new(
            Arc::new(store) as Arc<dyn SlotOwnershipStore>,
            OwnerId::new(owner).expect("owner"),
            vec![SlotRange::new(start, end).expect("range")],
            Duration::from_secs(600),
        )
        .expect("ownership"),
    );
    let report = fleet
        .start_ownership(ownership)
        .await
        .expect("start ownership");
    assert_eq!(report.claimed.len(), 1, "{report:?}");
    fleet
}

/// Two hosts share one volume and one control database. Each host wakes
/// only the tenants of its own range. So a schedule slot of a closed tenant
/// runs once, not once per host. The other host never opens the tenant,
/// and its sweeps leave the row of the owner as it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_host_wakes_only_the_tenants_it_owns() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("fleet");
    let probe = fleet_at(&dir.path().join("probe"));
    let slot = key(&probe, "acme").routing_slot();
    let other = (slot + 1) % 16_384;
    let host_a = boot(
        dir.path(),
        "a",
        owned_fleet(dir.path(), &root, "host-a", slot, slot).await,
    );
    let host_b = boot(
        dir.path(),
        "b",
        owned_fleet(dir.path(), &root, "host-b", other, other).await,
    );
    assert!(host_a.fleet.owns(&key(&host_a.fleet, "acme")));
    assert!(!host_b.fleet.owns(&key(&host_b.fleet, "acme")));

    drop(
        host_a
            .fleet
            .provision(&key(&host_a.fleet, "acme"))
            .await
            .expect("provision"),
    );
    schedule(&host_a.client, "acme", 2).await;
    close(&host_a, "acme").await;

    let file = harvest_file(&host_a.fleet, "acme");
    let acme_b = key(&host_b.fleet, "acme");
    let before = runs(&file, "beat").len();
    eventually(Duration::from_secs(15), "two more slots run", || {
        assert!(
            host_b.fleet.get_open(&acme_b).is_none(),
            "host B opened acme"
        );
        runs(&file, "beat")
            .iter()
            .filter(|run| state(run) == "COMPLETED")
            .count()
            >= before + 2
    })
    .await;
    assert_each_slot_ran_once(&file, before + 2);
    assert_eq!(harvest_fleet(&host_b).open_tenants(), Vec::new());

    // A due row of a tenant that neither host owns stays as it is. No
    // sweep opens, defers or removes it.
    let zed = (0..1_000)
        .map(|n| key(&probe, &format!("zed{n}")))
        .find(|zed| ![slot, other].contains(&zed.routing_slot()))
        .expect("a tenant of another slot");
    let due = jiff::Timestamp::now().as_millisecond() - 1_000;
    put_row(dir.path(), &zed, due).await;
    tokio::time::sleep(TICK * 8).await;
    assert_eq!(wake_row(dir.path(), &zed).await, Some(Some(due)));
    host_a.fleet.close_all().await;
    host_b.fleet.close_all().await;
}

/// The probe workflow of the `default` queue.
const PROBE: &str = "__harvest_canary_probe__default";

/// Boot one host, as [`boot`] does, with a synthetic canary of `interval`.
fn boot_with_canary(dir: &Path, fleet: DatabaseFleet, interval: Duration) -> Host {
    let mut config = AutumnConfig::default();
    config.database.url = Some(control_url(dir));
    let plugin = HarvestPlugin::new()
        .workflows(workflows![napper, beat])
        .synthetic_canary(autumn_harvest_plugin::canary::CanaryConfig::new(interval))
        .sqlite_per_tenant()
        .sqlite_path(dir.join("a.harvest.db"))
        .api("/harvest");
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(dir))
        .with_fleet(fleet.clone())
        .plugin(plugin)
        .build();
    Host { fleet, client }
}

/// The schedule names in the Harvest file, read only.
fn schedule_names(file: &Path) -> Vec<String> {
    let conn =
        rusqlite::Connection::open_with_flags(file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open the Harvest file");
    let mut stmt = conn
        .prepare("SELECT workflow_name FROM harvest_schedules ORDER BY workflow_name")
        .expect("prepare");
    stmt.query_map([], |row| row.get(0))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("rows")
}

/// An open tenant file fires the canary probe. The tenant route reports
/// the probe of that file fresh on its one shard.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_tenant_runs_the_canary_probe() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("fleet");
    let host = boot_with_canary(dir.path(), fleet_at(&root), Duration::from_secs(10));
    drop(
        host.fleet
            .provision(&key(&host.fleet, "acme"))
            .await
            .expect("provision"),
    );
    start(&host.client, "acme", "beat", json!(1)).await;
    assert_eq!(
        schedule_names(&harvest_file(&host.fleet, "acme")),
        vec![PROBE.to_owned()],
        "the tenant file holds the probe schedule"
    );

    let deadline = Instant::now() + Duration::from_secs(45);
    let probe = loop {
        let response = host
            .client
            .get("/harvest/tenants/acme/admin/canary")
            .send()
            .await;
        response.assert_ok();
        let body: Value = response.json();
        let probe = body["probes"]
            .as_array()
            .and_then(|probes| probes.iter().find(|p| p["queue"] == "default"))
            .cloned()
            .unwrap_or(Value::Null);
        if probe["stale"] == false {
            assert_eq!(body["status"], "complete", "{body}");
            break probe;
        }
        assert!(Instant::now() < deadline, "no probe completed: {body}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert_eq!(probe["shard"], 0, "{probe}");
    assert!(
        runs(&harvest_file(&host.fleet, "acme"), PROBE)
            .iter()
            .any(|run| state(run) == "COMPLETED"),
        "the probe ran in the tenant file"
    );
    host.fleet.close_all().await;
}

/// A probe is no wake deadline of a tenant file. So a tenant with no other
/// work records no wake, and the sweep never opens it for a probe.
#[tokio::test(flavor = "multi_thread")]
async fn a_canary_probe_never_wakes_a_closed_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("fleet");
    let host = boot_with_canary(dir.path(), fleet_at(&root), Duration::from_secs(10));
    drop(
        host.fleet
            .provision(&key(&host.fleet, "acme"))
            .await
            .expect("provision"),
    );
    start(&host.client, "acme", "beat", json!(1)).await;
    let acme = key(&host.fleet, "acme");
    let file = harvest_file(&host.fleet, "acme");
    eventually(Duration::from_secs(10), "the beat completes", || {
        runs(&file, "beat")
            .iter()
            .any(|run| state(run) == "COMPLETED")
    })
    .await;
    assert_eq!(schedule_names(&file), vec![PROBE.to_owned()]);

    let deadline = Instant::now() + Duration::from_secs(10);
    while wake_row(dir.path(), &acme).await != Some(None) {
        assert!(
            Instant::now() < deadline,
            "the probe is a wake deadline: {:?}",
            wake_row(dir.path(), &acme).await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    close(&host, "acme").await;
    tokio::time::sleep(Duration::from_secs(11) + SLACK).await;
    assert!(
        host.fleet.get_open(&acme).is_none(),
        "no sweep opened the tenant for its probe"
    );
    assert!(runs(&file, PROBE).is_empty(), "no probe ran while closed");
    host.fleet.close_all().await;
}
