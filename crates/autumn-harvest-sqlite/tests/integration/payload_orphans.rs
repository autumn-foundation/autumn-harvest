//! The orphaned payload blob sweep on the `SQLite` backend.
//!
//! Each test mirrors `payload_orphan_sweep_tests.rs` of Postgres:
//!
//! - A blob that no run references is deleted after the grace period.
//! - A blob that a run references is never deleted. An offloaded payload
//!   references its blob too.
//! - A blob younger than the grace period is never deleted, even when the
//!   store ignores the cutoff.
//! - A store without listing turns the sweep off.
//! - A page budget bounds one call, and the cursor resumes it.
//! - A dry run deletes nothing.
//! - The retention pass sweeps with the configured grace, as the Postgres
//!   retention loop does. A grace out of range turns it off.
//! - A blob that another file of a shared store references is never
//!   deleted, by the sweep or by a purge release. Postgres checks every
//!   shard in the same way.
//! - A scope that cannot be read deletes nothing.

// `#[activity]` needs an `async fn`, also for a body with no `.await`.
#![allow(clippy::unused_async)]
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::fan_out::FanOutOptions;
use autumn_harvest::payload_orphans::{
    OrphanSweep, OrphanSweepOptions, OrphanSweepReport, OrphanSweepState,
};
use autumn_harvest::payload_store::{
    BlobPage, PayloadOffloader, PayloadStore, PayloadStoreError, PayloadStoreFuture, StoredBlob,
};
use autumn_harvest::prelude::*;
use autumn_harvest::retention::RetentionConfig;
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest_sqlite::{
    PayloadRefScope, PayloadScopeError, PayloadScopeFuture, PurgePolicy, RunState, SqliteRuntime,
};
use jiff::Timestamp;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

const PAGE_SIZE: usize = 2;
const GRACE: Duration = Duration::from_hours(1);

type Blobs = HashMap<String, (Vec<u8>, Timestamp)>;

/// A store that lists. Each key names its write, and `put` refreshes the
/// creation time, as the `list` contract requires.
struct ListingStore {
    blobs: Mutex<Blobs>,
    can_list: bool,
    /// Ignore `created_before`, like a faulty backend.
    ignore_cutoff: bool,
    deletes: Mutex<Vec<String>>,
    puts: Mutex<u64>,
}

impl ListingStore {
    fn new(can_list: bool, ignore_cutoff: bool) -> Arc<Self> {
        Arc::new(Self {
            blobs: Mutex::default(),
            can_list,
            ignore_cutoff,
            deletes: Mutex::default(),
            puts: Mutex::default(),
        })
    }

    fn listing() -> Arc<Self> {
        Self::new(true, false)
    }

    /// Add a blob that is `age` old.
    fn add_aged(&self, key: &str, age: Duration) {
        let created = Timestamp::now() - jiff::SignedDuration::try_from(age).unwrap();
        self.blobs
            .lock()
            .unwrap()
            .insert(key.to_owned(), (key.as_bytes().to_vec(), created));
    }

    /// Move every blob back in time.
    fn age_all(&self, age: Duration) {
        let created = Timestamp::now() - jiff::SignedDuration::try_from(age).unwrap();
        for entry in self.blobs.lock().unwrap().values_mut() {
            entry.1 = created;
        }
    }

    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.blobs.lock().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    }

    fn delete_calls(&self) -> usize {
        self.deletes.lock().unwrap().len()
    }
}

impl PayloadStore for ListingStore {
    fn store_id(&self) -> &'static str {
        "orphans"
    }

    fn put(&self, bytes: &[u8]) -> PayloadStoreFuture<'_, String> {
        let n = {
            let mut puts = self.puts.lock().unwrap();
            *puts += 1;
            *puts
        };
        let key = format!("blob-{n:04}");
        self.blobs
            .lock()
            .unwrap()
            .insert(key.clone(), (bytes.to_vec(), Timestamp::now()));
        Box::pin(async move { Ok(key) })
    }

    fn get(&self, key: &str) -> PayloadStoreFuture<'_, Vec<u8>> {
        let found = self.blobs.lock().unwrap().get(key).map(|e| e.0.clone());
        let key = key.to_owned();
        Box::pin(async move { found.ok_or_else(|| PayloadStoreError(format!("missing {key}"))) })
    }

    fn delete(&self, key: &str) -> PayloadStoreFuture<'_, ()> {
        self.deletes.lock().unwrap().push(key.to_owned());
        self.blobs.lock().unwrap().remove(key);
        Box::pin(async move { Ok(()) })
    }

    fn list(
        &self,
        prefix: &str,
        created_before: Timestamp,
        cursor: Option<&str>,
    ) -> Option<PayloadStoreFuture<'_, BlobPage>> {
        if !self.can_list {
            return None;
        }
        let mut found: Vec<StoredBlob> = self
            .blobs
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, (_, at))| {
                key.starts_with(prefix) && (self.ignore_cutoff || *at < created_before)
            })
            .map(|(key, (_, at))| StoredBlob {
                key: key.clone(),
                created_at: *at,
            })
            .collect();
        found.sort_by(|a, b| a.key.cmp(&b.key));
        found.retain(|blob| cursor.is_none_or(|after| blob.key.as_str() > after));
        let more = found.len() > PAGE_SIZE;
        found.truncate(PAGE_SIZE);
        let next = more
            .then(|| found.last().map(|blob| blob.key.clone()))
            .flatten();
        Some(Box::pin(async move { Ok(BlobPage { blobs: found, next }) }))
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

/// Sends a padded text of `size` bytes through `echo_item`. The start
/// input, the activity input, its result and the run output each pass the
/// offload threshold of [`runtime`].
#[workflow]
async fn echoes_big(ctx: &WorkflowContext, text: String) -> Result<Value, String> {
    let echoed = ctx
        .execute_activity_raw("echo_item", json!(text), "default")
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({ "echoed": echoed }))
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

fn runtime(path: &std::path::Path, store: &Arc<ListingStore>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    let store: Arc<dyn PayloadStore> = Arc::clone(store) as Arc<dyn PayloadStore>;
    rt.set_payload_offloader(Some(Arc::new(PayloadOffloader::new(
        store,
        1024,
        Arc::new(NoOpMetrics),
    ))))
    .unwrap();
    rt.register_workflow(&stores_items_info());
    rt.register_workflow(&echoes_big_info());
    rt.register_activity(&echo_item_info());
    rt
}

const fn options() -> OrphanSweepOptions {
    OrphanSweepOptions {
        grace: GRACE,
        page_budget: 100,
        dry_run: false,
        cursor: None,
        call_timeout: Duration::from_secs(30),
    }
}

async fn sweep(rt: &mut SqliteRuntime, options: &OrphanSweepOptions) -> OrphanSweep {
    rt.sweep_orphaned_blobs(options, &CancellationToken::new())
        .await
}

fn report(outcome: OrphanSweep) -> OrphanSweepReport {
    match outcome {
        OrphanSweep::Swept(report) => report,
        OrphanSweep::Unsupported => panic!("the store lists, so the sweep must run"),
    }
}

/// Run `stores_items` with `n` items. Returns the blob keys it references.
async fn referenced_run(rt: &mut SqliteRuntime, n: u64) -> HashSet<String> {
    let exec = rt.start_workflow("stores_items", json!(n)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    rt.load_payload_refs(exec)
        .unwrap()
        .into_iter()
        .map(|r| r.blob_key)
        .collect()
}

/// A blob that no run references is deleted after the grace period. A
/// blob that a run references is never deleted.
#[tokio::test]
async fn an_unreferenced_blob_is_swept_and_a_referenced_one_stays() {
    let (_dir, path) = temp_db();
    let store = ListingStore::listing();
    let mut rt = runtime(&path, &store);
    let referenced = referenced_run(&mut rt, 2).await;
    assert_eq!(referenced.len(), 2);
    store.add_aged("orphan", Duration::ZERO);

    let young = report(sweep(&mut rt, &options()).await);
    assert_eq!((young.found, young.deleted), (0, 0), "inside the grace");
    assert_eq!(store.keys().len(), 3);

    store.age_all(GRACE * 2);
    let swept = report(sweep(&mut rt, &options()).await);
    assert_eq!((swept.found, swept.deleted, swept.failed), (1, 1, 0));
    let mut kept: Vec<String> = referenced.into_iter().collect();
    kept.sort();
    assert_eq!(store.keys(), kept);
}

/// A blob that an offloaded payload references is never deleted. Each
/// offload adds a reference row in the transaction of its event, as the
/// Postgres store does.
#[tokio::test]
async fn an_offloaded_payload_blob_is_never_swept() {
    let (_dir, path) = temp_db();
    let store = ListingStore::listing();
    let mut rt = runtime(&path, &store);
    let exec = rt
        .start_workflow("echoes_big", json!("x".repeat(4096)))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let mut referenced: Vec<String> = rt
        .load_payload_refs(exec)
        .unwrap()
        .into_iter()
        .map(|r| r.blob_key)
        .collect();
    referenced.sort();
    assert_eq!(referenced.len(), 4, "four payloads pass the threshold");
    assert_eq!(store.keys(), referenced, "each blob has a reference row");

    store.age_all(GRACE * 2);
    let swept = report(sweep(&mut rt, &options()).await);
    assert_eq!((swept.found, swept.deleted), (0, 0));
    assert_eq!(store.keys(), referenced);
}

#[tokio::test]
async fn a_blob_younger_than_the_grace_period_is_never_deleted() {
    let (_dir, path) = temp_db();
    // The faulty store lists young blobs too. The sweep checks the age.
    let store = ListingStore::new(true, true);
    let mut rt = runtime(&path, &store);
    store.add_aged("young", GRACE / 2);
    store.add_aged("old", GRACE * 2);

    let swept = report(sweep(&mut rt, &options()).await);
    assert_eq!((swept.found, swept.deleted), (1, 1));
    assert_eq!(store.keys(), ["young"]);
}

#[tokio::test]
async fn a_store_without_listing_turns_the_sweep_off() {
    let (_dir, path) = temp_db();
    let store = ListingStore::new(false, false);
    let mut rt = runtime(&path, &store);
    store.add_aged("old", GRACE * 2);

    let outcome = sweep(&mut rt, &options()).await;
    assert_eq!(outcome, OrphanSweep::Unsupported);
    assert_eq!(store.delete_calls(), 0);
}

#[tokio::test]
async fn a_runtime_without_a_store_has_no_sweep() {
    let (_dir, path) = temp_db();
    let mut rt = SqliteRuntime::open(&path).unwrap();
    let outcome = sweep(&mut rt, &options()).await;
    assert_eq!(outcome, OrphanSweep::Unsupported);
}

#[tokio::test]
async fn a_page_budget_bounds_a_call_and_the_cursor_resumes_it() {
    let (_dir, path) = temp_db();
    let store = ListingStore::listing();
    let mut rt = runtime(&path, &store);
    for key in ["a", "b", "c", "d", "e"] {
        store.add_aged(key, GRACE * 2);
    }
    let mut opts = OrphanSweepOptions {
        page_budget: 1,
        ..options()
    };

    let mut deleted = 0;
    let mut calls = 0;
    loop {
        let swept = report(sweep(&mut rt, &opts).await);
        assert!(swept.deleted <= PAGE_SIZE as u64, "one page per call");
        deleted += swept.deleted;
        calls += 1;
        assert!(calls < 10, "the cursor must advance");
        if swept.next_cursor.is_none() {
            break;
        }
        opts.cursor = swept.next_cursor;
    }
    assert_eq!(deleted, 5);
    assert_eq!(store.keys(), Vec::<String>::new());
}

#[tokio::test]
async fn a_dry_run_counts_orphans_and_deletes_nothing() {
    let (_dir, path) = temp_db();
    let store = ListingStore::listing();
    let mut rt = runtime(&path, &store);
    store.add_aged("old", GRACE * 2);

    let opts = OrphanSweepOptions {
        dry_run: true,
        ..options()
    };
    let swept = report(sweep(&mut rt, &opts).await);
    assert_eq!((swept.found, swept.deleted), (1, 0));
    assert_eq!(store.keys(), ["old"]);
}

/// The retention config with an orphan grace of `secs`.
fn grace_config(secs: Option<u64>) -> RetentionConfig {
    RetentionConfig {
        payload_orphan_grace_secs: secs,
        ..RetentionConfig::default()
    }
}

/// The retention pass sweeps with the grace of the config. A referenced
/// blob stays, as in the direct sweep.
#[tokio::test]
async fn the_retention_pass_sweeps_with_the_configured_grace() {
    let (_dir, path) = temp_db();
    let store = ListingStore::listing();
    let mut rt = runtime(&path, &store);
    let referenced = referenced_run(&mut rt, 2).await;
    store.age_all(GRACE * 2);
    store.add_aged("orphan", GRACE * 2);
    let mut state = OrphanSweepState::default();
    let shutdown = CancellationToken::new();

    rt.run_orphan_sweep_pass(&grace_config(None), &mut state, &shutdown)
        .await;
    assert_eq!(store.keys().len(), 3, "no grace, no sweep");

    let config = grace_config(Some(GRACE.as_secs()));
    rt.run_orphan_sweep_pass(&config, &mut state, &shutdown)
        .await;
    let mut kept: Vec<String> = referenced.into_iter().collect();
    kept.sort();
    assert_eq!(store.keys(), kept);
    assert!(!state.is_disabled());
}

/// A grace below the Postgres minimum turns the pass off, as on Postgres.
/// So does a runtime with no store.
#[tokio::test]
async fn a_grace_out_of_range_turns_the_retention_pass_off() {
    let (_dir, path) = temp_db();
    let store = ListingStore::listing();
    let mut rt = runtime(&path, &store);
    store.add_aged("old", GRACE * 2);
    let shutdown = CancellationToken::new();

    let mut state = OrphanSweepState::default();
    rt.run_orphan_sweep_pass(&grace_config(Some(60)), &mut state, &shutdown)
        .await;
    assert!(state.is_disabled());
    assert_eq!(store.keys(), ["old"]);

    let (_bare_dir, bare_path) = temp_db();
    let mut bare = SqliteRuntime::open(&bare_path).unwrap();
    let mut state = OrphanSweepState::default();
    bare.run_orphan_sweep_pass(&grace_config(Some(GRACE.as_secs())), &mut state, &shutdown)
        .await;
    assert!(state.is_disabled(), "no store turns the pass off");
}

// ── Shared stores ────────────────────────────────────────────────────────────

/// A scope with a fixed answer.
struct StaticScope(Result<Vec<PathBuf>, PayloadScopeError>);

impl PayloadRefScope for StaticScope {
    fn sharing_files(&self) -> PayloadScopeFuture<'_> {
        let answer = self.0.clone();
        Box::pin(async move { answer })
    }
}

fn scope(answer: Result<Vec<PathBuf>, PayloadScopeError>) -> Arc<dyn PayloadRefScope> {
    Arc::new(StaticScope(answer))
}

/// Record that `exec` of the file at `path` references `key` too. A
/// content-addressed store gives two runs one key for equal bytes.
fn share_key(path: &Path, exec: ExecutionId, key: &str) {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.execute(
        "INSERT INTO harvest_payload_refs (blob_key, exec_id, store_id, byte_len, created_at) \
         VALUES (?1, ?2, 'orphans', 1, 0)",
        rusqlite::params![key, exec.to_string()],
    )
    .unwrap();
}

/// Run `stores_items` with `n` items. Returns the run and its blob keys.
async fn keyed_run(rt: &mut SqliteRuntime, n: u64) -> (ExecutionId, Vec<String>) {
    let exec = rt.start_workflow("stores_items", json!(n)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let keys = rt
        .load_payload_refs(exec)
        .unwrap()
        .into_iter()
        .map(|r| r.blob_key)
        .collect();
    (exec, keys)
}

/// A purge of every run, as of two hours on. Returns the released blobs.
fn purge_all(rt: &mut SqliteRuntime) -> Vec<String> {
    let later = Timestamp::now() + jiff::SignedDuration::from_hours(2);
    let policy = PurgePolicy::new().max_age(GRACE);
    let mut released = rt.purge_with_as_of(later, &policy).unwrap().released_blobs;
    released.sort();
    released
}

/// Two files share one store. A sweep of one file keeps each blob that the
/// other file references, and deletes a true orphan.
#[tokio::test]
async fn a_sweep_keeps_a_blob_that_a_sharing_file_references() {
    let (_a_dir, a_path) = temp_db();
    let (_b_dir, b_path) = temp_db();
    let store = ListingStore::listing();
    let files = vec![a_path.clone(), b_path.clone()];
    let mut a = runtime(&a_path, &store);
    a.set_payload_ref_scope(Some(scope(Ok(files.clone()))));
    let mut b = runtime(&b_path, &store);
    b.set_payload_ref_scope(Some(scope(Ok(files))));
    let (_, b_keys) = keyed_run(&mut b, 2).await;
    assert_eq!(b_keys.len(), 2);
    store.age_all(GRACE * 2);
    store.add_aged("orphan", GRACE * 2);

    let swept = report(sweep(&mut a, &options()).await);
    assert_eq!(store.keys(), b_keys, "the blobs of the other file stay");
    assert_eq!((swept.found, swept.deleted, swept.failed), (1, 1, 0));
}

/// A purge release keeps a key that another file of the store references.
/// The release of the last file that references it deletes it.
#[tokio::test]
async fn a_release_keeps_a_key_that_a_sharing_file_references() {
    let (_a_dir, a_path) = temp_db();
    let (_b_dir, b_path) = temp_db();
    let store = ListingStore::listing();
    let files = vec![a_path.clone(), b_path.clone()];
    let mut a = runtime(&a_path, &store);
    a.set_payload_ref_scope(Some(scope(Ok(files.clone()))));
    let mut b = runtime(&b_path, &store);
    b.set_payload_ref_scope(Some(scope(Ok(files))));
    let (_, a_keys) = keyed_run(&mut a, 1).await;
    let (b_exec, b_keys) = keyed_run(&mut b, 1).await;
    let shared = a_keys[0].clone();
    share_key(&b_path, b_exec, &shared);

    let released = purge_all(&mut a);
    assert_eq!(released, std::slice::from_ref(&shared));
    let deleted = a.release_blobs(&released).await.unwrap();
    assert_eq!(deleted, 0, "the other file still references the key");
    assert!(store.keys().contains(&shared));

    let released = purge_all(&mut b);
    assert_eq!(released.len(), 2, "{released:?}");
    let deleted = b.release_blobs(&released).await.unwrap();
    assert_eq!(deleted, 2, "no file references either key now");
    assert!(!store.keys().contains(&shared));
    assert!(!store.keys().contains(&b_keys[0]));
}

/// A scope that cannot be read now fails closed: the sweep stops with an
/// error and the release refuses. A scope that can never name every file
/// turns the sweep and the release delete off. Neither deletes a blob.
#[tokio::test]
async fn a_scope_error_deletes_nothing_and_an_incomplete_scope_turns_the_sweep_off() {
    let (_dir, path) = temp_db();
    let store = ListingStore::listing();
    let mut rt = runtime(&path, &store);
    store.add_aged("orphan", GRACE * 2);
    let orphan = vec!["orphan".to_string()];

    rt.set_payload_ref_scope(Some(scope(Err(PayloadScopeError::Unreadable(
        "listing failed".to_string(),
    )))));
    let swept = report(sweep(&mut rt, &options()).await);
    assert!(swept.error.is_some(), "{swept:?}");
    assert_eq!(swept.deleted, 0);
    assert_eq!(store.keys(), orphan);
    assert!(rt.release_blobs(&orphan).await.is_err());
    assert_eq!(store.keys(), orphan);

    rt.set_payload_ref_scope(Some(scope(Err(PayloadScopeError::Incomplete(
        "other hosts own files".to_string(),
    )))));
    let mut state = OrphanSweepState::default();
    let config = grace_config(Some(GRACE.as_secs()));
    rt.run_orphan_sweep_pass(&config, &mut state, &CancellationToken::new())
        .await;
    assert_eq!(store.keys(), orphan, "an incomplete scope sweeps nothing");
    assert_eq!(rt.release_blobs(&orphan).await.unwrap(), 0);
    assert_eq!(store.keys(), orphan);
    assert_eq!(store.delete_calls(), 0);
}

/// A scope that names the own file and a missing file still deletes a true
/// orphan. A missing file references no blob.
#[tokio::test]
async fn a_scoped_sweep_still_deletes_a_true_orphan() {
    let (dir, path) = temp_db();
    let store = ListingStore::listing();
    let mut rt = runtime(&path, &store);
    let missing = dir.path().join("gone.harvest.db");
    rt.set_payload_ref_scope(Some(scope(Ok(vec![path.clone(), missing]))));
    let referenced = referenced_run(&mut rt, 2).await;
    store.age_all(GRACE * 2);
    store.add_aged("orphan", GRACE * 2);

    let swept = report(sweep(&mut rt, &options()).await);
    assert_eq!((swept.found, swept.deleted, swept.failed), (1, 1, 0));
    let mut kept: Vec<String> = referenced.into_iter().collect();
    kept.sort();
    assert_eq!(store.keys(), kept);
}
