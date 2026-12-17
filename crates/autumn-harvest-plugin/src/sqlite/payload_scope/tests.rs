//! A fleet app shares one payload store across its Harvest files. A sweep
//! or a release of one file keeps each blob that another file references,
//! open or closed. A file that cannot be read fails the sweep closed.

// `#[activity]` needs an `async fn`, also for a body with no `.await`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use autumn_harvest::fan_out::FanOutOptions;
use autumn_harvest::payload_orphans::{OrphanSweep, OrphanSweepOptions, OrphanSweepState};
use autumn_harvest::payload_store::{
    BlobPage, PayloadOffloader, PayloadStore, PayloadStoreError, PayloadStoreFuture, StoredBlob,
};
use autumn_harvest::prelude::*;
use autumn_harvest::retention::RetentionConfig;
use autumn_harvest_sqlite::{
    ExecutionId, PayloadRefScope, PayloadScopeError, PurgePolicy, RunState, SqliteRuntime,
    StartOptions,
};
use autumn_web::db::fleet::DatabaseFleet;
use autumn_web::db::fleet_replication::FleetReplication;
use autumn_web::replication::{FileDestination, ReplicationSettings};
use autumn_web::time::SystemClock;
use jiff::Timestamp;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::FleetRefScope;
use crate::sqlite::driver::{Driver, Registry};
use crate::sqlite::fleet::{HarvestFleet, tenant_harvest_file};

const GRACE: Duration = Duration::from_hours(1);

/// A store that lists. Each key names its write.
#[derive(Default)]
struct SharedStore {
    blobs: Mutex<HashMap<String, Timestamp>>,
    puts: Mutex<u64>,
}

impl SharedStore {
    fn add_aged(&self, key: &str, age: Duration) {
        let at = Timestamp::now() - jiff::SignedDuration::try_from(age).expect("age");
        self.blobs.lock().expect("blobs").insert(key.to_owned(), at);
    }

    fn age_all(&self, age: Duration) {
        let at = Timestamp::now() - jiff::SignedDuration::try_from(age).expect("age");
        for created in self.blobs.lock().expect("blobs").values_mut() {
            *created = at;
        }
    }

    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.blobs.lock().expect("blobs").keys().cloned().collect();
        keys.sort();
        keys
    }

    fn has(&self, key: &str) -> bool {
        self.blobs.lock().expect("blobs").contains_key(key)
    }
}

impl PayloadStore for SharedStore {
    fn store_id(&self) -> &'static str {
        "shared"
    }

    fn put(&self, _bytes: &[u8]) -> PayloadStoreFuture<'_, String> {
        let n = {
            let mut puts = self.puts.lock().expect("puts");
            *puts += 1;
            *puts
        };
        let key = format!("blob-{n:04}");
        self.blobs
            .lock()
            .expect("blobs")
            .insert(key.clone(), Timestamp::now());
        Box::pin(async move { Ok(key) })
    }

    fn get(&self, key: &str) -> PayloadStoreFuture<'_, Vec<u8>> {
        let key = key.to_owned();
        Box::pin(async move { Err(PayloadStoreError(format!("no bytes for {key}"))) })
    }

    fn delete(&self, key: &str) -> PayloadStoreFuture<'_, ()> {
        self.blobs.lock().expect("blobs").remove(key);
        Box::pin(async move { Ok(()) })
    }

    fn list(
        &self,
        prefix: &str,
        created_before: Timestamp,
        _cursor: Option<&str>,
    ) -> Option<PayloadStoreFuture<'_, BlobPage>> {
        let blobs = self
            .blobs
            .lock()
            .expect("blobs")
            .iter()
            .filter(|(key, at)| key.starts_with(prefix) && **at < created_before)
            .map(|(key, at)| StoredBlob {
                key: key.clone(),
                created_at: *at,
            })
            .collect();
        Some(Box::pin(async move { Ok(BlobPage { blobs, next: None }) }))
    }
}

#[activity]
async fn echo_item(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// A fan-out of `n` items with the result writer.
#[workflow]
async fn stores_items(ctx: &WorkflowContext, n: u64) -> Result<usize, String> {
    let items = (0..n)
        .map(|i| ("echo_item".to_owned(), json!(i), "default".to_owned()))
        .collect();
    let results = ctx
        .execute_activity_fan_out_raw_with(items, &FanOutOptions::new().with_result_writer(true))
        .await
        .map_err(|error| error.to_string())?;
    Ok(results.items().len())
}

/// A tenant fleet with a control file and a shared store.
struct Fixture {
    dir: tempfile::TempDir,
    fleet: DatabaseFleet,
    control: PathBuf,
    store: Arc<SharedStore>,
    registry: Arc<Registry>,
}

impl Fixture {
    async fn new(tenants: &[&str]) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let config: autumn_web::config::DatabaseFleetConfig = serde_json::from_value(json!({
            "mode": "tenant",
            "root": dir.path().join("tenants").display().to_string(),
            "create_on_demand": true,
        }))
        .expect("fleet config");
        let fleet = DatabaseFleet::builder(config).build().expect("fleet");
        for tenant in tenants {
            let key = fleet.key_for(tenant).expect("tenant key");
            drop(fleet.provision(&key).await.expect("provision"));
            fleet.close(&key).await;
        }
        let control = dir.path().join("app.harvest.db");
        let store = Arc::new(SharedStore::default());
        let shared: Arc<dyn PayloadStore> = store.clone();
        let registry = Arc::new(Registry {
            workflows: vec![stores_items_info()],
            activities: vec![echo_item_info()],
            retention: RetentionConfig {
                payload_orphan_grace_secs: Some(GRACE.as_secs()),
                ..RetentionConfig::default()
            },
            payload_offloader: Some(Arc::new(PayloadOffloader::new(
                shared,
                1024,
                Arc::new(autumn_harvest::telemetry::NoOpMetrics),
            ))),
            payload_ref_scope: Some(Arc::new(FleetRefScope::new(control.clone(), fleet.clone()))),
            ..Registry::empty()
        });
        Self {
            dir,
            fleet,
            control,
            store,
            registry,
        }
    }

    /// The Harvest file of `tenant`.
    fn harvest_file(&self, tenant: &str) -> PathBuf {
        let key = self.fleet.key_for(tenant).expect("tenant key");
        tenant_harvest_file(&self.fleet.path_of(&key))
    }

    /// Install a replication on the fleet that restores a missing tenant
    /// when `restore_missing` is set.
    fn replicate(&self, restore_missing: bool) {
        let destination =
            FileDestination::new(self.dir.path().join("replicas")).expect("destination");
        let settings = ReplicationSettings {
            database_path: PathBuf::new(),
            root: "fleet".to_owned(),
            sync_interval: Duration::from_secs(3600),
            snapshot_interval: Duration::from_secs(3600),
            max_wal_bytes: 4 * 1024 * 1024,
            retention: Duration::from_hours(24),
            verify_interval: None,
        };
        let replication = FleetReplication::new(
            Arc::new(destination),
            settings,
            Duration::from_secs(30),
            restore_missing,
            Arc::new(SystemClock),
        );
        assert!(
            self.fleet
                .install_replication(Arc::new(replication))
                .is_ok()
        );
    }

    /// Open the Harvest file of `tenant` as its driver does.
    fn open(&self, tenant: &str) -> SqliteRuntime {
        Driver::open_with(&self.harvest_file(tenant), &self.registry, false).expect("open")
    }
}

/// Run `stores_items` with `n` items. Returns the run and its blob keys.
async fn keyed_run(runtime: &mut SqliteRuntime, n: u64) -> (ExecutionId, Vec<String>) {
    let exec = runtime
        .start_workflow("stores_items", json!(n))
        .expect("start");
    let state = runtime.run_until_blocked(exec).await.expect("run");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let mut keys: Vec<String> = runtime
        .load_payload_refs(exec)
        .expect("refs")
        .into_iter()
        .map(|r| r.blob_key)
        .collect();
    keys.sort();
    (exec, keys)
}

/// The blob keys that the file at `path` references.
fn file_keys(path: &Path) -> Vec<String> {
    let raw =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open");
    let mut stmt = raw
        .prepare("SELECT DISTINCT blob_key FROM harvest_payload_refs ORDER BY blob_key")
        .expect("prepare");
    stmt.query_map([], |row| row.get(0))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("keys")
}

/// One retention pass of the orphan sweep on `runtime`.
async fn sweep_pass(runtime: &mut SqliteRuntime, registry: &Registry) {
    let mut state = OrphanSweepState::default();
    runtime
        .run_orphan_sweep_pass(&registry.retention, &mut state, &CancellationToken::new())
        .await;
}

/// The control driver sweeps the shared store while a tenant driver runs.
/// Each blob of the open tenant stays, and a true orphan goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_sweep_keeps_the_blobs_of_an_open_tenant() {
    let fx = Fixture::new(&["acme", "bee"]).await;
    let harvest = HarvestFleet::new(
        fx.fleet.clone(),
        Arc::clone(&fx.registry),
        Duration::from_millis(50),
        None,
        None,
        crate::sqlite::fleet::Placement::Tenant,
    );
    harvest.install().await;
    let bee = harvest.open_for("bee").await.expect("open bee");
    bee.start("stores_items", json!(2), StartOptions::new())
        .await
        .expect("start");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let filter = autumn_harvest_sqlite::ExecutionFilter::new().state("COMPLETED");
        if !bee.list(filter).await.expect("list").executions.is_empty() {
            break;
        }
        assert!(Instant::now() < deadline, "the run did not complete");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let bee_keys = file_keys(&fx.harvest_file("bee"));
    assert_eq!(bee_keys.len(), 2);
    fx.store.age_all(GRACE * 2);
    fx.store.add_aged("orphan", GRACE * 2);

    let mut control = Driver::open(&fx.control, &fx.registry).expect("open control");
    sweep_pass(&mut control, &fx.registry).await;
    assert_eq!(fx.store.keys(), bee_keys, "the open tenant keeps its blobs");

    drop(bee);
    harvest.release();
    fx.fleet.close_all().await;
}

/// One tenant's retention spares the live results of a closed tenant.
#[tokio::test]
async fn a_tenant_sweep_keeps_the_blobs_of_a_closed_tenant() {
    let fx = Fixture::new(&["acme", "bee"]).await;
    let mut bee = fx.open("bee");
    let (_, bee_keys) = keyed_run(&mut bee, 2).await;
    drop(bee);
    fx.store.age_all(GRACE * 2);
    fx.store.add_aged("orphan", GRACE * 2);

    let mut acme = fx.open("acme");
    sweep_pass(&mut acme, &fx.registry).await;
    assert_eq!(
        fx.store.keys(),
        bee_keys,
        "the closed tenant keeps its blobs"
    );
}

/// A purge release in one tenant keeps a key that another tenant still
/// references, as a content-addressed store gives one key to equal bytes.
/// The release of the last tenant that references it deletes it.
#[tokio::test]
async fn a_purge_release_keeps_a_content_addressed_key_of_another_tenant() {
    let fx = Fixture::new(&["acme", "bee"]).await;
    let mut acme = fx.open("acme");
    let mut bee = fx.open("bee");
    let (_, acme_keys) = keyed_run(&mut acme, 1).await;
    let (bee_exec, _) = keyed_run(&mut bee, 1).await;
    let shared = acme_keys[0].clone();
    let raw = rusqlite::Connection::open(fx.harvest_file("bee")).expect("open bee");
    raw.execute(
        "INSERT INTO harvest_payload_refs (blob_key, exec_id, store_id, byte_len, created_at) \
         VALUES (?1, ?2, 'shared', 1, 0)",
        rusqlite::params![shared, bee_exec.to_string()],
    )
    .expect("share the key");
    drop(raw);
    let later = Timestamp::now() + jiff::SignedDuration::from_hours(2);
    let policy = PurgePolicy::new().max_age(GRACE);

    let released = acme
        .purge_with_as_of(later, &policy)
        .expect("purge")
        .released_blobs;
    assert_eq!(released, std::slice::from_ref(&shared));
    let deleted = acme.release_blobs(&released).await.expect("release");
    assert_eq!(deleted, 0, "bee still references the key");
    assert!(fx.store.has(&shared));

    let released = bee
        .purge_with_as_of(later, &policy)
        .expect("purge")
        .released_blobs;
    assert!(released.contains(&shared), "{released:?}");
    bee.release_blobs(&released).await.expect("release");
    assert!(!fx.store.has(&shared), "no tenant references the key now");
}

/// A tenant file that is not a database fails the sweep closed. A missing
/// tenant file references nothing, so the sweep then deletes the orphan.
#[tokio::test]
async fn an_unreadable_tenant_file_fails_the_sweep_closed() {
    let fx = Fixture::new(&["acme", "bee"]).await;
    let bee_file = fx.harvest_file("bee");
    std::fs::write(&bee_file, b"this is not a SQLite database").expect("write");
    fx.store.add_aged("orphan", GRACE * 2);
    let mut acme = fx.open("acme");
    let options = OrphanSweepOptions {
        grace: GRACE,
        page_budget: 100,
        dry_run: false,
        cursor: None,
        call_timeout: Duration::from_secs(30),
    };

    let outcome = acme
        .sweep_orphaned_blobs(&options, &CancellationToken::new())
        .await;
    let OrphanSweep::Swept(report) = outcome else {
        panic!("the store lists, so the sweep runs");
    };
    assert!(report.error.is_some(), "{report:?}");
    assert_eq!(report.deleted, 0);
    assert_eq!(fx.store.keys(), ["orphan"]);

    std::fs::remove_file(&bee_file).expect("remove");
    let outcome = acme
        .sweep_orphaned_blobs(&options, &CancellationToken::new())
        .await;
    let OrphanSweep::Swept(report) = outcome else {
        panic!("the store lists, so the sweep runs");
    };
    assert_eq!((report.deleted, report.error), (1, None));
    assert_eq!(fx.store.keys(), Vec::<String>::new());
}

/// A fleet that restores a missing tenant from its replica can bring back
/// a Harvest file that is not on disk. So the files on disk are not every
/// sharing file. The scope reports it incomplete, and a sweep deletes no
/// blob.
#[tokio::test]
async fn a_fleet_that_restores_missing_tenants_deletes_no_blob() {
    let fx = Fixture::new(&["acme"]).await;
    fx.replicate(true);
    let scope = FleetRefScope::new(fx.control.clone(), fx.fleet.clone());
    let files = scope.sharing_files().await;
    assert!(
        matches!(files, Err(PayloadScopeError::Incomplete(_))),
        "{files:?}"
    );
    fx.store.add_aged("orphan", GRACE * 2);

    let mut control = Driver::open(&fx.control, &fx.registry).expect("open control");
    sweep_pass(&mut control, &fx.registry).await;
    assert_eq!(
        fx.store.keys(),
        ["orphan"],
        "a restorable tenant can need it"
    );
    fx.fleet.close_all().await;
}

/// A replicated fleet that does not restore a missing tenant keeps its
/// files on disk only. Its scope is complete, so a true orphan goes.
#[tokio::test]
async fn a_replicated_fleet_without_restore_missing_deletes_an_orphan() {
    let fx = Fixture::new(&["acme"]).await;
    fx.replicate(false);
    fx.store.add_aged("orphan", GRACE * 2);

    let mut control = Driver::open(&fx.control, &fx.registry).expect("open control");
    sweep_pass(&mut control, &fx.registry).await;
    assert_eq!(fx.store.keys(), Vec::<String>::new());
    fx.fleet.close_all().await;
}
