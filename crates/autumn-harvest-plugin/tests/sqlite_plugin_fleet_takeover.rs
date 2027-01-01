//! Slot mode across hosts: a slot file moves to the host that claims its
//! slot range.
//!
//! Each test runs two hosts in one process. A host is a real app with its own
//! slot fleet root and its own owner id. Both hosts share one control
//! database and one local replica directory. Host `b` runs on a clock that
//! is ahead of host `a` by more than the lease. So `b` sees the lease of `a`
//! as lapsed while `a` still runs, as after a crash or a pause of `a`. No
//! Postgres and no Docker run.
//!
//! ```bash
//! cargo test -p autumn-harvest-plugin --features sqlite --test sqlite_plugin_fleet_takeover
//! ```

#![cfg(feature = "sqlite")]
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::shard_rules::fleet_slot_shards;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::ShardId;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{
    HarvestFleet, HarvestSqlite, HarvestSqliteError, SqliteError, StartOptions, TenantReplica,
    tenant_harvest_file, tenant_harvest_replica_root,
};
use autumn_web::AppState;
use autumn_web::config::{AutumnConfig, DatabaseConfig};
use autumn_web::db::fleet_ownership::FleetOwnership;
use autumn_web::fleet_layout::{FleetDbKey, FleetName, replica_base};
use autumn_web::replication::{
    DestinationError, FileDestination, ReplicaDestination, ReplicationSettings,
};
use autumn_web::test::{TestApp, TestClient};
use autumn_web::time::TickingClock;
use serde_json::{Value, json};

/// The lease of a slot range, in seconds.
const LEASE_SECS: u64 = 30;

/// The replication root that both hosts share.
const BASE: &str = "app/test";

/// The slot count of each deployment.
const SHARDS: u32 = 2;

/// The tokens of the runs whose blocked activity a test released.
static RELEASED: Mutex<Option<HashSet<String>>> = Mutex::new(None);

/// The tokens of the runs whose activity began on the host that it blocks.
static BLOCKED: Mutex<Option<HashSet<String>>> = Mutex::new(None);

fn mark(set: &Mutex<Option<HashSet<String>>>, token: &str) {
    set.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert_with(HashSet::new)
        .insert(token.to_owned());
}

fn marked(set: &Mutex<Option<HashSet<String>>>, token: &str) -> bool {
    set.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .is_some_and(|tokens| tokens.contains(token))
}

/// The owner id of the host that runs the activity.
fn owner_of(ctx: &ActivityContext) -> String {
    ctx.state::<AppState>()
        .and_then(|state| state.config().database.fleet)
        .and_then(|fleet| fleet.ownership)
        .map_or_else(|| "none".to_owned(), |ownership| ownership.owner)
}

/// Names the owner of the host that runs it. On the host that `block_on`
/// names, it waits until the test releases the run of `token`.
#[activity]
async fn takeover_step(ctx: &ActivityContext, input: Value) -> Result<String, String> {
    let owner = owner_of(ctx);
    let token = input["token"].as_str().unwrap_or_default().to_owned();
    if input["block_on"].as_str() == Some(owner.as_str()) {
        mark(&BLOCKED, &token);
        while !marked(&RELEASED, &token) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    Ok(owner)
}

/// Runs [`takeover_step`]. With `wait`, it then waits for the signal `go`.
/// With `nap`, it then sleeps on a durable timer of that many seconds.
#[workflow]
async fn takeover_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let who: String = ctx
        .execute_activity(&takeover_step_info(), input.clone())
        .await
        .map_err(|error| error.to_string())?;
    if input["wait"].as_bool() == Some(true) {
        ctx.wait_for_signal("go")
            .await
            .map_err(|error| error.to_string())?;
    }
    if let Some(secs) = input["nap"].as_u64() {
        ctx.timer("nap", secs).await.map_err(|e| e.to_string())?;
    }
    Ok(json!({ "who": who }))
}

fn settings() -> ReplicationSettings {
    ReplicationSettings {
        database_path: PathBuf::new(),
        root: BASE.to_owned(),
        sync_interval: Duration::from_secs(3600),
        snapshot_interval: Duration::from_secs(3600),
        max_wal_bytes: 4 * 1024 * 1024,
        retention: Duration::from_hours(24),
        verify_interval: None,
    }
}

fn destination(dir: &Path) -> Arc<dyn ReplicaDestination> {
    Arc::new(FileDestination::new(dir.join("replicas")).expect("destination"))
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

/// The options of one host.
struct Options<'a> {
    /// The volume and the owner id of the host.
    name: &'a str,
    /// Whether the slot files ship to the shared replica.
    replica: bool,
    /// How far the clock of the host runs ahead of the wall clock.
    ahead: Duration,
    /// The slot range that the host owns.
    slots: &'a str,
    /// The spelling of the control database URL in the config of the host,
    /// or `None` for `sqlite://<dir>/control.db`.
    url: Option<&'a str>,
    /// Whether each write waits for the replica before it answers.
    ship_before_ack: bool,
    /// Whether the hosts share one control Harvest file.
    shared_control: bool,
}

impl<'a> Options<'a> {
    const fn replicated(name: &'a str) -> Self {
        Self {
            name,
            replica: true,
            ahead: Duration::ZERO,
            slots: "0-16383",
            url: None,
            ship_before_ack: false,
            shared_control: false,
        }
    }

    /// A host that shares one control Harvest file with the other hosts.
    const fn sharing_control(mut self) -> Self {
        self.shared_control = true;
        self
    }

    /// A host whose writes answer only after the replica holds them.
    const fn shipping_before_ack(mut self) -> Self {
        self.ship_before_ack = true;
        self
    }

    /// A host whose config spells the control database URL as `url`. The
    /// pool of the host still opens `<dir>/control.db`.
    const fn spelled(mut self, url: &'a str) -> Self {
        self.url = Some(url);
        self
    }

    /// A host that owns the slot range `slots` only.
    const fn owning(mut self, slots: &'a str) -> Self {
        self.slots = slots;
        self
    }

    /// A host whose clock sees the lease of a host on the wall clock as
    /// lapsed.
    const fn after_the_lease(mut self) -> Self {
        self.ahead = Duration::from_secs(LEASE_SECS + 1);
        self
    }
}

/// One host of a slot-mode deployment.
struct Host {
    client: TestClient,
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

    fn ownership(&self) -> Arc<FleetOwnership> {
        Arc::clone(
            self.harvest()
                .database_fleet()
                .ownership()
                .expect("the slot fleet joins the ownership"),
        )
    }

    /// The Harvest file of `key` on this host.
    fn slot_file(&self, key: &FleetDbKey) -> PathBuf {
        tenant_harvest_file(&self.harvest().database_fleet().path_of(key))
    }

    /// Ship each open slot file and its Harvest file. The first tick of a
    /// file takes its base snapshot, and the next one ships the WAL.
    async fn ship(&self) {
        let harvest = self.harvest();
        tokio::task::spawn_blocking(move || {
            for _ in 0..2 {
                if let Some(replication) = harvest.database_fleet().replication() {
                    replication.tick_all();
                }
                harvest.tick_replicas();
            }
        })
        .await
        .expect("ship task");
    }

    /// The handle of the control file, once this host drives it.
    async fn control(&self) -> HarvestSqlite {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(handle) = self.client.state().extension::<HarvestSqlite>() {
                return (*handle).clone();
            }
            assert!(
                Instant::now() < deadline,
                "the host never drove the control file"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn close_all(&self) {
        self.harvest().database_fleet().close_all().await;
    }
}

fn plugin(control: &Path, replica: Option<TenantReplica>) -> HarvestPlugin {
    let plugin = HarvestPlugin::new()
        .workflows(workflows![takeover_flow])
        .activities(activities![takeover_step])
        .sqlite_slots(SHARDS)
        .sqlite_path(control)
        .api("/harvest");
    match replica {
        Some(replica) => plugin.sqlite_tenant_replica(replica),
        None => plugin,
    }
}

/// Boot a host on the control database of `dir`.
fn boot(dir: &Path, options: &Options<'_>) -> Host {
    boot_with(dir, options, |plugin| plugin)
}

/// Boot a host on the control database of `dir`. `extend` adds to its
/// plugin.
fn boot_with(
    dir: &Path,
    options: &Options<'_>,
    extend: impl FnOnce(HarvestPlugin) -> HarvestPlugin,
) -> Host {
    let name = options.name;
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(options.url.map_or_else(
        || format!("sqlite://{}", control_db.display()),
        str::to_owned,
    ));
    config.database.fleet = Some(
        serde_json::from_value(json!({
            "mode": "slot",
            "root": dir.join(name).join("app-fleet").display().to_string(),
            "restore_missing": true,
            "ownership": { "owner": name, "slots": [options.slots], "lease_secs": LEASE_SECS },
        }))
        .expect("fleet config"),
    );
    let control = dir.join(name).join("control.harvest.db");
    std::fs::create_dir_all(control.parent().unwrap()).unwrap();
    let replica = options.replica.then(|| {
        TenantReplica::new(destination(dir), settings())
            .ship_before_ack(options.ship_before_ack)
            .share_control(options.shared_control)
    });
    let clock = TickingClock::starting_at(
        jiff::Timestamp::now()
            .checked_add(options.ahead)
            .expect("a clock ahead"),
    );
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_clock(clock)
        .with_db(control_pool(&control_db))
        .plugin(extend(plugin(&control, replica)))
        .build();
    Host { client }
}

/// The router of the deployment, as the plugin builds it.
fn router() -> ShardRouter {
    let slots = fleet_slot_shards(SHARDS).expect("a slot count");
    ShardRouter::new(slots.clone(), slots.clone(), slots[0])
}

/// A workflow id of `takeover_flow` that the router places on `slot`.
fn id_on(slot: ShardId, prefix: &str) -> String {
    let router = router();
    (0..10_000)
        .map(|n| format!("{prefix}-{n}"))
        .find(|id| router.pick_for_new_workflow("takeover_flow", id) == slot)
        .expect("an id on the slot")
}

/// The fleet key of the second slot, which each test uses.
fn slot_key() -> (ShardId, FleetDbKey) {
    let slot = fleet_slot_shards(SHARDS).expect("a slot count")[1];
    let key = FleetDbKey::slot(u16::try_from(slot.as_i32()).unwrap()).unwrap();
    (slot, key)
}

/// Every object under the Harvest replica of the slot `key`.
fn harvest_objects(dir: &Path, key: &FleetDbKey) -> Vec<String> {
    let name = FleetName::parse("harvest").expect("fleet name");
    let base = replica_base(BASE, Some(&name));
    let root = tenant_harvest_replica_root(&base, key);
    let mut objects = destination(dir).list(&format!("{root}/")).expect("list");
    objects.sort();
    objects
}

async fn start(client: &TestClient, workflow_id: &str, input: Value) -> String {
    let response = client
        .post("/harvest/workflows/takeover_flow/start")
        .json(&json!({ "workflow_id": workflow_id, "input": input }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().unwrap().to_owned()
}

async fn wait_for(client: &TestClient, path: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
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

/// Wait until the activity of `exec` completed.
async fn activity_done(client: &TestClient, exec: &str) {
    wait_for(
        client,
        &format!("/harvest/workflows/{exec}/history"),
        |body| {
            body["events"]
                .as_array()
                .is_some_and(|events| events.iter().any(|e| e["type"] == "ActivityCompleted"))
        },
    )
    .await;
}

async fn completed(client: &TestClient, exec: &str) -> Value {
    wait_for(client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await["execution"]["output"]
        .clone()
}

/// The completed activity attempts in the history of `exec`.
async fn activity_runs(client: &TestClient, exec: &str) -> usize {
    let response = client
        .get(&format!("/harvest/workflows/{exec}/history"))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    body["events"].as_array().map_or(0, |events| {
        events
            .iter()
            .filter(|e| e["type"] == "ActivityCompleted")
            .count()
    })
}

/// The history of `exec` in `harvest` replays on the core replayer.
async fn assert_replays(harvest: &HarvestSqlite, exec: &str) {
    let events = harvest
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let report = WorkflowReplayer::new()
        .register(vec![takeover_flow_info()])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Wait until the activity of the run of `token` began on its blocking
/// host.
async fn blocked(token: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !marked(&BLOCKED, token) {
        assert!(Instant::now() < deadline, "the activity never began");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Host `a` stops renewing in the eyes of host `b`, mid activity. Host `b`
/// claims the slot range at a new epoch, restores the slot file from the
/// replica and returns the running task to the queue. The run completes on
/// `b`, and its history replays.
#[tokio::test(flavor = "multi_thread")]
async fn a_lapsed_host_slot_is_restored_and_completed_by_the_new_owner() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), &Options::replicated("host-a"));
    let (slot, key) = slot_key();
    let token = "lapsed";
    let exec = start(
        &a.client,
        &id_on(slot, "lapsed"),
        json!({ "block_on": "host-a", "token": token }),
    )
    .await;
    blocked(token).await;
    a.ship().await;
    assert!(
        !harvest_objects(dir.path(), &key).is_empty(),
        "the slot Harvest file shipped under the slot prefix"
    );

    let b = boot(dir.path(), &Options::replicated("host-b").after_the_lease());
    let held = b.ownership().held();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].1.get(), 2, "b claims at epoch 2");
    let harvest = b.harvest().open(&key).await.expect("open the slot on b");
    assert!(b.slot_file(&key).exists(), "b restored the slot file");
    assert_eq!(
        completed(&b.client, &exec).await["who"],
        "host-b",
        "b runs the reclaimed activity"
    );
    assert_eq!(activity_runs(&b.client, &exec).await, 1);
    assert_eq!(
        autumn_harvest_sqlite::fleet_epoch::read(&b.slot_file(&key)).unwrap(),
        2
    );
    assert_replays(&harvest, &exec).await;
    drop(harvest);
    mark(&RELEASED, token);
    a.close_all().await;
    b.close_all().await;
}

/// A replica destination that refuses each upload while `broken` is set.
struct Breakable {
    inner: Arc<dyn ReplicaDestination>,
    broken: Arc<AtomicBool>,
}

impl Breakable {
    fn check(&self, op: &'static str) -> Result<(), DestinationError> {
        if self.broken.load(Ordering::Acquire) {
            return Err(DestinationError::Io {
                op,
                detail: "the test broke the replica".to_owned(),
            });
        }
        Ok(())
    }
}

impl ReplicaDestination for Breakable {
    fn describe(&self) -> String {
        self.inner.describe()
    }

    fn put(&self, key: &str, body: &[u8]) -> Result<(), DestinationError> {
        self.check("put")?;
        self.inner.put(key, body)
    }

    fn put_file(&self, key: &str, path: &Path) -> Result<(), DestinationError> {
        self.check("put_file")?;
        self.inner.put_file(key, path)
    }

    fn get(&self, key: &str) -> Result<Vec<u8>, DestinationError> {
        self.inner.get(key)
    }

    fn get_to_file(&self, key: &str, path: &Path) -> Result<(), DestinationError> {
        self.inner.get_to_file(key, path)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, DestinationError> {
        self.inner.list(prefix)
    }

    fn delete(&self, key: &str) -> Result<(), DestinationError> {
        self.inner.delete(key)
    }
}

/// The rows of the completion trigger `id` in the Harvest file at `path`.
fn trigger_rows(path: &Path, id: uuid::Uuid) -> i64 {
    let conn = rusqlite::Connection::open(path).expect("open the Harvest file");
    conn.query_row(
        "SELECT COUNT(*) FROM harvest_completion_triggers WHERE id = ?1",
        [id.to_string()],
        |row| row.get(0),
    )
    .expect("count the trigger rows")
}

/// A trigger create that commits in a slot file but does not reach the
/// replica fails. The fan-out then takes the row out of that file too. So
/// no file fires a trigger that the create refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_trigger_that_does_not_reach_the_replica_leaves_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let broken = Arc::new(AtomicBool::new(false));
    let replica = TenantReplica::new(
        Arc::new(Breakable {
            inner: destination(dir.path()),
            broken: Arc::clone(&broken),
        }),
        settings(),
    )
    .ship_before_ack(true);
    let a = boot_with(dir.path(), &Options::replicated("host-a"), |plugin| {
        plugin.sqlite_tenant_replica(replica)
    });
    let (slot, _) = slot_key();
    let exec = start(
        &a.client,
        &id_on(slot, "breakable"),
        json!({ "wait": true }),
    )
    .await;
    activity_done(&a.client, &exec).await;
    broken.store(true, Ordering::Release);

    let id = uuid::Uuid::new_v4();
    let response = a
        .client
        .post("/harvest/admin/completion-triggers")
        .json(&json!({
            "id": id,
            "source_workflow_name": "takeover_flow",
            "target_workflow_name": "takeover_flow",
        }))
        .send()
        .await;
    response.assert_status(503);
    for slot in fleet_slot_shards(SHARDS).expect("a slot count") {
        let key = FleetDbKey::slot(u16::try_from(slot.as_i32()).unwrap()).unwrap();
        let file = a.slot_file(&key);
        if file.exists() {
            assert_eq!(
                trigger_rows(&file, id),
                0,
                "slot {key} keeps no row of the refused create"
            );
        }
    }
    broken.store(false, Ordering::Release);
    mark(&RELEASED, "breakable");
    a.close_all().await;
}

/// The event types in the history of `exec` on `harvest`.
async fn event_types(harvest: &HarvestSqlite, exec: &str) -> Vec<String> {
    let events = harvest
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    serde_json::to_value(&events)
        .expect("events as JSON")
        .as_array()
        .map(|events| {
            events
                .iter()
                .filter_map(|event| event["type"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// Wait until the history of `exec` on `harvest` holds an event of `kind`.
async fn wait_for_event(harvest: &HarvestSqlite, exec: &str, kind: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !event_types(harvest, exec).await.iter().any(|t| t == kind) {
        assert!(Instant::now() < deadline, "no {kind} event in {exec}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// With a shared control file, the host of the control slot drives the
/// control file, and the file ships to the replica. A new owner of the
/// slot restores the file and finishes its runs. The activity of the run
/// ran on the old host, so the new host does not run it again.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_control_file_moves_to_the_new_owner_of_its_slot() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), &Options::replicated("host-a").sharing_control());
    let control = a.control().await;
    let started = control
        .start(
            "takeover_flow",
            json!({ "token": "shared-control", "wait": true }),
            StartOptions::default(),
        )
        .await
        .expect("a starts a run in the control file");
    let exec = started.exec_id.to_string();
    wait_for_event(&control, &exec, "ActivityCompleted").await;
    a.ship().await;
    drop(control);

    let b = boot(
        dir.path(),
        &Options::replicated("host-b")
            .after_the_lease()
            .sharing_control(),
    );
    let control = b.control().await;
    control
        .signal(
            exec.parse().expect("an execution id"),
            "go",
            json!(null),
            None,
        )
        .await
        .expect("b signals the run of the restored control file");
    wait_for_event(&control, &exec, "WorkflowCompleted").await;
    let types = event_types(&control, &exec).await;
    assert_eq!(
        types.iter().filter(|t| *t == "ActivityCompleted").count(),
        1,
        "b does not run the activity again"
    );
    assert_replays(&control, &exec).await;
    let file = dir.path().join("host-b").join("control.harvest.db");
    assert_eq!(
        autumn_harvest_sqlite::fleet_epoch::read(&file).unwrap(),
        2,
        "b drives the control file under its epoch of the control slot"
    );
    drop(control);
    a.close_all().await;
    b.close_all().await;
}

/// A host that does not hold the control slot reads and writes the shared
/// control file through the inbox. Host `a` drives the file. The run list
/// of host `b` shows a run of it, and its signal lands in the file of host
/// `a`.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_host_reaches_the_shared_control_file() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(
        dir.path(),
        &Options::replicated("host-a")
            .owning("0-8191")
            .sharing_control(),
    );
    let control = a.control().await;
    let started = control
        .start(
            "takeover_flow",
            json!({ "token": "standby-reach", "wait": true }),
            StartOptions::default(),
        )
        .await
        .expect("a starts a run in the control file");
    let exec = started.exec_id.to_string();
    wait_for_event(&control, &exec, "ActivityCompleted").await;
    let b = boot(
        dir.path(),
        &Options::replicated("host-b")
            .owning("8192-16383")
            .sharing_control(),
    );

    let list = b.client.get("/harvest/workflows").send().await;
    list.assert_ok();
    let text = list.text();
    assert!(
        text.contains(&exec) && !text.contains("\"partial\""),
        "the run list of host b shows the run of the control file: {text}"
    );
    b.client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&json!(null))
        .send()
        .await
        .assert_status(202);

    wait_for_event(&control, &exec, "WorkflowCompleted").await;
    drop(control);
    a.close_all().await;
    b.close_all().await;
}

/// A host that cannot hold the control slot never drives the shared control
/// file. So a live run in its own control file would stop for good. Its boot
/// refuses, and the error names the file. Postgres has one default shard, so
/// it has no such file.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_host_with_a_live_run_of_its_own_refuses_to_boot() {
    let dir = tempfile::tempdir().unwrap();
    let alone = Options::replicated("host-b").owning("8192-16383");
    let b = boot(dir.path(), &alone);
    let control = b.control().await;
    let exec = control
        .start(
            "takeover_flow",
            json!({ "token": "own-run", "wait": true }),
            StartOptions::default(),
        )
        .await
        .expect("b starts a run in its own control file")
        .exec_id
        .to_string();
    wait_for_event(&control, &exec, "ActivityCompleted").await;
    drop(control);
    b.close_all().await;
    drop(b);

    let message = boot_refusal(dir.path(), alone.sharing_control()).await;
    assert!(
        message.contains("host-b/control.harvest.db") && message.contains("1 run"),
        "{message}"
    );
}

/// The panic text of a boot of `options` that must refuse.
async fn boot_refusal(dir: &std::path::Path, options: Options<'static>) -> String {
    let path = dir.to_path_buf();
    let refused = tokio::task::spawn_blocking(move || {
        let _ = boot(&path, &options);
    })
    .await
    .expect_err("the boot refuses");
    let panic = refused.into_panic();
    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
        .unwrap_or_default()
}

/// A former owner that drives its control file with `shared_control` off
/// starts runs that no replica holds. So its boot as a standby refuses,
/// although the file once opened as the shared control file.
#[tokio::test(flavor = "multi_thread")]
async fn a_former_owner_with_a_run_from_an_unshared_boot_refuses_to_boot() {
    let dir = tempfile::tempdir().unwrap();
    let shared = boot(dir.path(), &Options::replicated("host-a").sharing_control());
    shared
        .control()
        .await
        .shutdown()
        .await
        .expect("the shared owner lets the control file go");
    shared.close_all().await;
    drop(shared);

    let alone = boot(dir.path(), &Options::replicated("host-a"));
    let control = alone.control().await;
    let exec = control
        .start(
            "takeover_flow",
            json!({ "token": "lone-run", "wait": true }),
            StartOptions::default(),
        )
        .await
        .expect("a starts a run with shared_control off")
        .exec_id
        .to_string();
    wait_for_event(&control, &exec, "ActivityCompleted").await;
    control
        .shutdown()
        .await
        .expect("a lets its control file go");
    drop(control);
    alone.close_all().await;
    drop(alone);

    let standby = Options::replicated("host-a")
        .owning("8192-16383")
        .sharing_control();
    let message = boot_refusal(dir.path(), standby).await;
    assert!(
        message.contains("host-a/control.harvest.db") && message.contains("1 run"),
        "{message}"
    );
}

/// A host that drove the shared control file keeps a copy with open runs.
/// Those runs are in the replica, and the next owner drives them. So the
/// host still boots after its slots no longer claim the control slot.
#[tokio::test(flavor = "multi_thread")]
async fn a_former_owner_boots_as_a_standby_over_its_shared_copy() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), &Options::replicated("host-a").sharing_control());
    let control = a.control().await;
    let exec = control
        .start(
            "takeover_flow",
            json!({ "token": "shared-run", "wait": true }),
            StartOptions::default(),
        )
        .await
        .expect("a starts a run in the shared control file")
        .exec_id
        .to_string();
    wait_for_event(&control, &exec, "ActivityCompleted").await;
    drop(control);
    a.close_all().await;
    drop(a);

    let standby = boot(
        dir.path(),
        &Options::replicated("host-a")
            .owning("8192-16383")
            .sharing_control(),
    );
    standby.close_all().await;
}

/// The state of the run `exec` that `host` reads, or `None` while its read
/// fails.
async fn run_state(host: &Host, exec: &str) -> Option<String> {
    let response = host
        .client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await;
    if response.status != 200 {
        return None;
    }
    let body: Value = serde_json::from_str(&response.text()).ok()?;
    body["execution"]["state"].as_str().map(str::to_owned)
}

/// Wait until `host` reads the run `exec` in the state `state`.
async fn wait_for_run_state(host: &Host, exec: &str, state: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let seen = run_state(host, exec).await;
        if seen.as_deref() == Some(state) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the host never read the run as {state}; it reads {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A host that does not hold the control slot reads one run of the shared
/// control file from its follower copy. The copy follows the replica, so
/// the read sees a write of the owner after the owner ships it.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_host_reads_a_run_of_the_shared_control_file() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(
        dir.path(),
        &Options::replicated("host-a")
            .owning("0-8191")
            .sharing_control(),
    );
    let control = a.control().await;
    let exec = control
        .start(
            "takeover_flow",
            json!({ "token": "follower", "wait": true }),
            StartOptions::default(),
        )
        .await
        .expect("a starts a run in the control file")
        .exec_id
        .to_string();
    wait_for_event(&control, &exec, "ActivityCompleted").await;
    a.ship().await;
    let b = boot(
        dir.path(),
        &Options::replicated("host-b")
            .owning("8192-16383")
            .sharing_control(),
    );
    wait_for_run_state(&b, &exec, "RUNNING").await;

    control
        .signal(
            exec.parse().expect("an execution id"),
            "go",
            json!(null),
            None,
        )
        .await
        .expect("a signals its run");
    wait_for_event(&control, &exec, "WorkflowCompleted").await;
    a.ship().await;
    wait_for_run_state(&b, &exec, "COMPLETED").await;
    drop(control);
    a.close_all().await;
    b.close_all().await;
}

/// The fleet key of the control slot: the first slot of the set.
fn control_key() -> FleetDbKey {
    let slot = fleet_slot_shards(SHARDS).expect("a slot count")[0];
    FleetDbKey::slot(u16::try_from(slot.as_i32()).unwrap()).unwrap()
}

/// Every object under the replica of the shared control file.
fn control_objects(dir: &Path) -> Vec<String> {
    let name = FleetName::parse("harvest").expect("fleet name");
    let base = replica_base(BASE, Some(&name));
    let mut objects = destination(dir)
        .list(&format!("{base}/control/harvest/"))
        .expect("list");
    objects.sort();
    objects
}

/// A host with a code schedule boots with a shared control file. Its slot
/// files take the code values: no control file hands schedules over.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_control_host_boots_with_a_code_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_with(
        dir.path(),
        &Options::replicated("host-a").sharing_control(),
        |plugin| {
            plugin.workflow_schedule(
                autumn_harvest::policy::WorkflowSchedule::new(
                    "takeover_flow",
                    autumn_harvest::policy::Schedule::Interval(Duration::from_secs(3600)),
                )
                .with_input(json!({ "token": "scheduled" })),
            )
        },
    );
    drop(a.control().await);
    a.client.get("/harvest/workflows").send().await.assert_ok();
}

/// With a shared control file, the tokens live on the shared control
/// database. A token that one host mints works on the host that takes the
/// control slot over.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_follows_the_shared_control_file() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_with(
        dir.path(),
        &Options::replicated("host-a").sharing_control(),
        HarvestPlugin::enable_api_tokens,
    );
    drop(a.control().await);
    let minted = a
        .client
        .post("/harvest/admin/tokens")
        .json(&json!({ "name": "reader", "scope": "read" }))
        .send()
        .await;
    minted.assert_status(201);
    let bearer = format!(
        "Bearer {}",
        minted.json::<Value>()["secret"].as_str().unwrap()
    );
    a.ship().await;

    let b = boot_with(
        dir.path(),
        &Options::replicated("host-b")
            .after_the_lease()
            .sharing_control(),
        HarvestPlugin::enable_api_tokens,
    );
    drop(b.control().await);
    b.client
        .get("/harvest/workflows")
        .header("authorization", &bearer)
        .send()
        .await
        .assert_ok();
}

/// With a shared control file, the override stores and the audit store
/// share the control database. A run-defaults change and an activity
/// default change commit with their audit rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_control_host_changes_the_type_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), &Options::replicated("host-a").sharing_control());
    drop(a.control().await);
    let run = a
        .client
        .patch("/harvest/admin/workflow-types/takeover_flow/run-defaults")
        .json(&json!({ "sla_secs": 60 }))
        .send()
        .await;
    run.assert_ok();
    let activity = a
        .client
        .patch("/harvest/admin/activity-types/takeover_step/defaults")
        .json(&json!({ "start_to_close_ms": 60000, "reason": "slow partner" }))
        .send()
        .await;
    activity.assert_ok();
}

/// With `ship_before_ack`, a write to the shared control file answers only
/// after the replica holds it. A write that does not reach the replica
/// gets the durability refusal.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_control_write_waits_for_the_replica() {
    let dir = tempfile::tempdir().unwrap();
    let broken = Arc::new(AtomicBool::new(false));
    let replica = TenantReplica::new(
        Arc::new(Breakable {
            inner: destination(dir.path()),
            broken: Arc::clone(&broken),
        }),
        settings(),
    )
    .ship_before_ack(true)
    .share_control(true);
    let a = boot_with(
        dir.path(),
        &Options::replicated("host-a").sharing_control(),
        |plugin| plugin.sqlite_tenant_replica(replica),
    );
    let on_a = a.control().await;
    on_a.start(
        "takeover_flow",
        json!({ "token": "shipped", "wait": true }),
        StartOptions::default(),
    )
    .await
    .expect("a write that reaches the replica");
    broken.store(true, Ordering::Release);
    let refused = on_a
        .start(
            "takeover_flow",
            json!({ "token": "unshipped", "wait": true }),
            StartOptions::default(),
        )
        .await
        .expect_err("a write that does not reach the replica");
    assert!(
        matches!(refused, HarvestSqliteError::NotDurable { .. }),
        "{refused}"
    );
}

/// A host that loses the control slot lets the shared control file go. It
/// stops the driver, so its old handle commits nothing. Its run reads then
/// follow the replica of the new owner, and it ships nothing more.
#[tokio::test(flavor = "multi_thread")]
async fn a_host_that_loses_the_control_slot_lets_the_control_file_go() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), &Options::replicated("host-a").sharing_control());
    let on_a = a.control().await;
    let exec = on_a
        .start(
            "takeover_flow",
            json!({ "token": "demoted", "wait": true }),
            StartOptions::default(),
        )
        .await
        .expect("a starts a run in the control file")
        .exec_id
        .to_string();
    wait_for_event(&on_a, &exec, "ActivityCompleted").await;
    a.ship().await;
    let defaults = "/harvest/admin/workflow-types/takeover_flow/run-defaults";
    a.client.get(defaults).send().await.assert_ok();

    let b = boot(
        dir.path(),
        &Options::replicated("host-b")
            .after_the_lease()
            .sharing_control(),
    );
    let on_b = b.control().await;
    // The new owner completes the run. Only a host that reads the replica
    // of the new owner sees that.
    on_b.signal(
        exec.parse().expect("an execution id"),
        "go",
        json!(null),
        None,
    )
    .await
    .expect("b signals the run");
    wait_for_event(&on_b, &exec, "WorkflowCompleted").await;
    drop(on_b);
    b.ship().await;
    let after_takeover = control_objects(dir.path());
    assert!(!after_takeover.is_empty(), "the control file shipped");

    // A learns of the newer epoch of the control slot.
    let epoch = b.ownership().held()[0].1;
    assert!(a.ownership().lose(control_key().routing_slot(), epoch));
    wait_for_run_state(&a, &exec, "COMPLETED").await;
    let refused = on_a
        .signal(
            exec.parse().expect("an execution id"),
            "go",
            json!(null),
            None,
        )
        .await
        .expect_err("a commits nothing to the control file after it let it go");
    assert!(
        matches!(
            refused,
            HarvestSqliteError::Sqlite(SqliteError::Fenced { .. }) | HarvestSqliteError::Stopped
        ),
        "{refused}"
    );
    a.ship().await;
    assert_eq!(
        control_objects(dir.path()),
        after_takeover,
        "a host that lost the control slot ships nothing"
    );
    b.client.get(defaults).send().await.assert_ok();
    drop(on_a);
    a.close_all().await;
    b.close_all().await;
}

/// A host whose writes wait for the replica loses no acknowledged write to
/// a takeover. Host `a` never runs a ship tick here: the sync interval is an
/// hour. Its start still reaches the replica before it answers, so host `b`
/// restores the run and completes it. Postgres loses no acknowledged write
/// either.
#[tokio::test(flavor = "multi_thread")]
async fn a_takeover_keeps_each_write_that_shipped_before_its_ack() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(
        dir.path(),
        &Options::replicated("host-a").shipping_before_ack(),
    );
    let (slot, key) = slot_key();
    let token = "acked";
    let exec = start(
        &a.client,
        &id_on(slot, "acked"),
        json!({ "block_on": "host-a", "token": token }),
    )
    .await;
    assert!(
        !harvest_objects(dir.path(), &key).is_empty(),
        "the start shipped before it answered"
    );

    let b = boot(dir.path(), &Options::replicated("host-b").after_the_lease());
    assert_eq!(
        completed(&b.client, &exec).await["who"],
        "host-b",
        "b restores the acknowledged start and completes the run"
    );
    mark(&RELEASED, token);
    a.close_all().await;
    b.close_all().await;
}

/// Without the option, a takeover loses an acknowledged write that no tick
/// shipped. This is the limit that the option removes.
#[tokio::test(flavor = "multi_thread")]
async fn without_ship_before_ack_a_takeover_loses_an_unshipped_start() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), &Options::replicated("host-a"));
    let (slot, key) = slot_key();
    let token = "unshipped";
    let exec = start(
        &a.client,
        &id_on(slot, "unshipped"),
        json!({ "block_on": "host-a", "token": token }),
    )
    .await;
    assert!(
        harvest_objects(dir.path(), &key).is_empty(),
        "no tick shipped the start"
    );
    let b = boot(dir.path(), &Options::replicated("host-b").after_the_lease());
    b.client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await
        .assert_status(404);
    mark(&RELEASED, token);
    a.close_all().await;
    b.close_all().await;
}

/// A paused owner that resumes after the takeover commits nothing. Its
/// fence refuses the write, and the replica never holds it, not even after
/// its close.
#[tokio::test(flavor = "multi_thread")]
async fn a_paused_old_owner_commits_nothing_after_the_takeover() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), &Options::replicated("host-a"));
    let (slot, key) = slot_key();
    let exec = start(
        &a.client,
        &id_on(slot, "paused"),
        json!({ "wait": true, "token": "paused" }),
    )
    .await;
    activity_done(&a.client, &exec).await;
    let on_a = a.harvest().open(&key).await.expect("open the slot on a");
    a.ship().await;

    let b = boot(dir.path(), &Options::replicated("host-b").after_the_lease());
    let epoch = b.ownership().held()[0].1;
    drop(b.harvest().open(&key).await.expect("open the slot on b"));
    b.ship().await;
    let after_takeover = harvest_objects(dir.path(), &key);
    assert!(!after_takeover.is_empty(), "a and b both shipped");

    // A resumes. It learns of the newer epoch, but its slot is still open.
    // The fence refuses the write inside its commit. The ownership loop of
    // `a` can close the slot first, and the stopped driver then refuses it.
    assert!(a.ownership().lose(key.routing_slot(), epoch));
    let refused = on_a
        .signal(
            exec.parse().expect("an execution id"),
            "go",
            json!({}),
            None,
        )
        .await
        .expect_err("the fence refuses a late write on a");
    assert!(
        matches!(
            refused,
            HarvestSqliteError::Sqlite(SqliteError::Fenced { .. }) | HarvestSqliteError::Stopped
        ),
        "{refused}"
    );
    // A request to `a` now meets the fleet fence of a slot that `a` lost.
    a.client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&json!({}))
        .send()
        .await
        .assert_status(421);
    a.ship().await;
    assert_eq!(
        harvest_objects(dir.path(), &key),
        after_takeover,
        "a fenced host ships nothing"
    );
    drop(on_a);
    a.harvest().database_fleet().close(&key).await;
    assert_eq!(
        harvest_objects(dir.path(), &key),
        after_takeover,
        "a fenced host ships nothing at its close"
    );
    a.close_all().await;
    b.close_all().await;
}

/// The new owner opens no slot itself. Its wake sweep finds the due row of
/// the slot, sees that the file is missing and restores it with a request
/// open. The run then completes on the new owner.
#[tokio::test(flavor = "multi_thread")]
async fn the_wake_sweep_restores_a_missing_owned_slot() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), &Options::replicated("host-a"));
    let (slot, key) = slot_key();
    let token = "swept";
    let exec = start(
        &a.client,
        &id_on(slot, "swept"),
        json!({ "block_on": "host-a", "token": token }),
    )
    .await;
    blocked(token).await;
    a.ship().await;

    let b = boot(dir.path(), &Options::replicated("host-b").after_the_lease());
    assert_eq!(completed(&b.client, &exec).await["who"], "host-b");
    assert!(
        b.slot_file(&key).exists(),
        "the sweep restored the slot file"
    );
    mark(&RELEASED, token);
    a.close_all().await;
    b.close_all().await;
}

/// The warnings that the hosts of this binary log.
fn warnings() -> &'static Arc<Mutex<Vec<u8>>> {
    static LOGS: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = Arc::new(Mutex::new(Vec::new()));
        let writer = Captured(Arc::clone(&logs));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(writer)
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber).expect("one global subscriber");
        logs
    })
}

/// A writer into the shared log buffer.
#[derive(Clone)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// The captured warning lines that name `root`.
fn warnings_of(root: &Path) -> Vec<String> {
    let text = String::from_utf8_lossy(&warnings().lock().unwrap_or_else(PoisonError::into_inner))
        .into_owned();
    let root = root.display().to_string();
    text.lines()
        .filter(|line| line.contains(&root) && line.contains("slot Harvest files have no replica"))
        .map(str::to_owned)
        .collect()
}

/// With ownership on and no Harvest replica, the boot warns that a
/// takeover starts from the local copy of each slot file. It refuses
/// nothing. With a replica, the boot does not warn.
#[tokio::test(flavor = "multi_thread")]
async fn ownership_without_a_harvest_replica_warns_at_boot() {
    warnings();
    let dir = tempfile::tempdir().unwrap();
    let bare = boot(
        dir.path(),
        &Options {
            replica: false,
            ..Options::replicated("bare")
        },
    );
    let root = bare.harvest().database_fleet().root().to_path_buf();
    let lines = warnings_of(&root);
    assert_eq!(lines.len(), 1, "the boot warns once: {lines:?}");
    bare.client
        .get("/harvest/workflows")
        .send()
        .await
        .assert_ok();
    bare.close_all().await;

    let other = tempfile::tempdir().unwrap();
    let shipped = boot(other.path(), &Options::replicated("shipped"));
    let root = shipped.harvest().database_fleet().root().to_path_buf();
    assert!(
        warnings_of(&root).is_empty(),
        "a host with a replica does not warn"
    );
    shipped.close_all().await;
}

#[path = "sqlite_plugin_fleet_takeover/gates.rs"]
mod gates;

#[path = "sqlite_plugin_fleet_takeover/host_reads.rs"]
mod host_reads;

#[path = "sqlite_plugin_fleet_takeover/host_writes.rs"]
mod host_writes;

#[path = "sqlite_plugin_fleet_takeover/lineage_reads.rs"]
mod lineage_reads;

#[path = "sqlite_plugin_fleet_takeover/retention.rs"]
mod retention;

#[path = "support/wire_contract.rs"]
mod wire_contract;

#[path = "support/change_stream.rs"]
mod change_stream;

/// A connector start whose id hashes to a slot of another host.
#[cfg(feature = "connectors")]
mod connector {
    use autumn_harvest_plugin::connector::{
        EventSource, IdempotencyMode, MappedMessage, MappingError, MessageCtx, MockSource,
        SourceBinding,
    };
    use autumn_harvest_plugin::sqlite::ExecutionFilter;
    use autumn_harvest_sqlite::SqliteReader;
    use autumn_web::lock::FencingToken;

    use super::*;

    /// Completes with its input.
    #[workflow]
    async fn takeover_order(_ctx: &WorkflowContext, order: Value) -> Result<Value, String> {
        Ok(order)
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

    /// The runs of `takeover_order` in the file at `path`, read only.
    fn orders_in(path: &Path) -> Vec<String> {
        if !path.exists() {
            return Vec::new();
        }
        SqliteReader::open(path)
            .expect("reader")
            .list_executions(&ExecutionFilter::new().workflow_name("takeover_order"))
            .expect("list")
            .executions
            .iter()
            .filter_map(|run| run.execution_id().map(|exec| exec.to_string()))
            .collect()
    }

    /// Host `a` reads a broker message whose workflow id hashes to a slot
    /// of host `b`. On Postgres any host starts a run on any shard. Here
    /// `a` forwards the start through the inbox, and `b` applies it. A
    /// redelivery of the message starts no second run, and no message goes
    /// to the dead letters.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_connector_start_for_a_remote_slot_starts_one_run() {
        let dir = tempfile::tempdir().unwrap();
        let (slot, key) = slot_key();
        let source = Arc::new(MockSource::new("orders"));
        let binding = SourceBinding::starts("orders", "orders", "takeover_order")
            .map_raw(order_mapper)
            .idempotency_mode(IdempotencyMode::BrokerCoordinates);
        let extend = |plugin: HarvestPlugin| {
            plugin
                .workflows(workflows![takeover_order])
                .connector(binding, Arc::clone(&source) as _)
        };
        let b = boot_with(
            dir.path(),
            &Options::replicated("host-b").owning("8192-16383"),
            |plugin| plugin.workflows(workflows![takeover_order]),
        );
        let a = boot_with(
            dir.path(),
            &Options::replicated("host-a").owning("0-8191"),
            extend,
        );
        assert_eq!(slot.as_i32(), 8192, "the slot of host b");

        let router = router();
        let id = (0..10_000)
            .map(|n| format!("order-{n}"))
            .find(|id| router.pick_for_new_workflow("takeover_order", id) == slot)
            .expect("an id on the slot of b");
        let body = json!({ "order_id": id }).to_string();
        source.push_kafka(0, 1, body.as_bytes());
        let deadline = Instant::now() + Duration::from_secs(20);
        while source.acked().is_empty() {
            assert!(
                source.nacked_for_dead_letter().is_empty(),
                "the message went to the dead letters"
            );
            assert!(Instant::now() < deadline, "the message is never acked");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // The broker delivers the same message again.
        source.push_kafka(0, 1, body.as_bytes());
        while source.acked().len() < 2 {
            assert!(
                source.nacked_for_dead_letter().is_empty(),
                "the redelivery went to the dead letters"
            );
            assert!(Instant::now() < deadline, "the redelivery is never acked");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let runs = orders_in(&b.slot_file(&key));
        assert_eq!(runs.len(), 1, "one run on the slot of b: {runs:?}");
        assert!(
            orders_in(&a.slot_file(&key)).is_empty(),
            "a wrote no slot file of b"
        );
        let exec = &runs[0];
        completed(&b.client, exec).await;
        let harvest = b.harvest().open(&key).await.expect("open the slot on b");
        let events = harvest
            .history(exec.parse().expect("an execution id"))
            .await
            .expect("history");
        let report = WorkflowReplayer::new()
            .register(vec![takeover_order_info()])
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
        drop(harvest);
        a.close_all().await;
        b.close_all().await;
    }
    /// Wait until `source` acknowledges `count` messages.
    async fn wait_for_acks(source: &MockSource, count: usize, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while source.acked().len() < count {
            assert!(
                source.nacked_for_dead_letter().is_empty(),
                "{what} went to the dead letters"
            );
            assert!(Instant::now() < deadline, "{what} is never acked");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Host `a` holds the shared control slot and runs one connector on
    /// `source`. It acks one message, loses the control slot to a newer
    /// epoch, and lets the control file go. `between` runs while its
    /// connectors are stopped. Then `a` claims the slot again.
    async fn lose_and_take_back(
        dir: &Path,
        source: &Arc<MockSource>,
        extend: impl FnOnce(HarvestPlugin) -> HarvestPlugin,
        between: impl AsyncFnOnce(),
    ) -> Host {
        let binding = SourceBinding::starts("orders", "orders", "takeover_order")
            .map_raw(order_mapper)
            .idempotency_mode(IdempotencyMode::BrokerCoordinates);
        let a = boot_with(
            dir,
            &Options::replicated("host-a").sharing_control(),
            |plugin| {
                extend(
                    plugin
                        .workflows(workflows![takeover_order])
                        .connector(binding, Arc::clone(source) as _),
                )
            },
        );
        let on_a = a.control().await;
        source.push_kafka(0, 1, json!({ "order_id": "before" }).to_string().as_bytes());
        wait_for_acks(source, 1, "the first message").await;

        // A replica reports a newer epoch of the control slot. The host lets
        // the control file go and stops its connectors.
        let slot = control_key().routing_slot();
        let epoch = a
            .ownership()
            .epoch_for(slot)
            .expect("a holds the control slot");
        let newer = FencingToken::try_from(epoch.as_i64() + 1).expect("a newer epoch");
        assert!(a.ownership().lose(slot, newer));
        let deadline = Instant::now() + Duration::from_secs(20);
        while on_a
            .start("takeover_order", json!({}), StartOptions::default())
            .await
            .is_ok()
        {
            assert!(
                Instant::now() < deadline,
                "the host never let the control file go"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        drop(on_a);
        between().await;

        // The host claims the slot again, above the newer epoch.
        a.ownership().refresh().await;
        assert!(
            a.ownership().epoch_for(slot).is_some(),
            "the host holds the control slot again"
        );
        a
    }

    /// A host that loses the control slot stops its connector consumers.
    /// When it gets the slot back, it starts them again, so a new broker
    /// message starts a run without a process restart.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_host_that_gets_the_control_slot_back_restarts_its_connectors() {
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(MockSource::new("orders"));
        let a = lose_and_take_back(dir.path(), &source, |plugin| plugin, async || {}).await;
        source.push_kafka(0, 2, json!({ "order_id": "after" }).to_string().as_bytes());
        wait_for_acks(&source, 2, "the message after the slot came back").await;
        assert_eq!(
            source.recovers(),
            0,
            "a source that redelivers needs no rebuild"
        );
        a.close_all().await;
    }

    /// A positional source whose broker is down holds back no other
    /// binding. Its rebuild fails and tries again, while the binding on a
    /// source that redelivers starts at once. When its broker comes back,
    /// the positional binding starts too.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failing_rebuild_holds_back_no_other_binding() {
        let dir = tempfile::tempdir().unwrap();
        let orders = Arc::new(MockSource::new("orders"));
        let refunds = Arc::new(MockSource::new("refunds").without_redelivery());
        let refund_binding = SourceBinding::starts("refunds", "refunds", "takeover_order")
            .map_raw(order_mapper)
            .idempotency_mode(IdempotencyMode::BrokerCoordinates);
        let a = lose_and_take_back(
            dir.path(),
            &orders,
            |plugin| plugin.connector(refund_binding, Arc::clone(&refunds) as _),
            async || refunds.fail_recovery(true),
        )
        .await;
        orders.push_kafka(
            0,
            2,
            json!({ "order_id": "healthy" }).to_string().as_bytes(),
        );
        wait_for_acks(&orders, 2, "the message of the healthy binding").await;
        refunds.push_kafka(0, 1, json!({ "order_id": "refund" }).to_string().as_bytes());
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            refunds.acked().is_empty(),
            "the broken binding stays stopped"
        );
        refunds.fail_recovery(false);
        wait_for_acks(&refunds, 1, "the message after the broker came back").await;
        assert_eq!(refunds.recovers(), 1);
        a.close_all().await;
    }

    /// On a positional broker (Kafka), the stopped loop forgets the offsets
    /// that it did not settle. Here the consumer read a message past its
    /// last commit while the loops were stopped. The host rebuilds the
    /// consumer before it starts a new loop, so the message is read again
    /// and starts its run. Without the rebuild, the message is lost.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_takeback_rebuilds_a_positional_source_first() {
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(MockSource::new("orders").without_redelivery());
        let unsettled = json!({ "order_id": "unsettled" }).to_string();
        let a = lose_and_take_back(
            dir.path(),
            &source,
            |plugin| plugin,
            async || {
                source.push_kafka(0, 2, unsettled.as_bytes());
                let read = source
                    .receive(1, Duration::ZERO)
                    .await
                    .expect("the old consumer reads the message");
                assert_eq!(read.len(), 1);
            },
        )
        .await;
        let deadline = Instant::now() + Duration::from_secs(20);
        while !source
            .acked()
            .iter()
            .any(|handle| handle.position == Some(2))
        {
            assert!(
                Instant::now() < deadline,
                "the unsettled message is never read again"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // The ack follows a durable start, so the run exists.
        assert_eq!(
            source.recovers(),
            1,
            "the takeback rebuilt the consumer once"
        );
        a.close_all().await;
    }
}
