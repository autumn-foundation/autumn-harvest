//! Sweep of payload blobs that no execution references (issue #2123).
//!
//! A write uploads its offloaded payloads before it opens its transaction.
//! A rollback after the upload leaves blobs with no `harvest_payload_refs` row.
//! Retention finds blobs only through those rows, so it never deletes them.
//!
//! **Why not delete on rollback?** A content-addressed store can give the same
//! key to a committed run. A concurrent writer can commit a reference to that
//! key just after any check. The sweep closes the race with a grace period:
//! a blob that a writer just uploaded is too young to delete.
//!
//! **Safety rules.**
//! - The sweep deletes a blob only when it is older than the grace period.
//!   It checks the age itself and does not trust the store to filter.
//! - It deletes a blob only when no shard references it. It checks every
//!   physical database.
//! - A failed reference check stops the sweep. It never deletes on a guess.
//! - Each store call has a timeout. A hung store ends the sweep after one
//!   timeout, so it cannot hold the retention tick or its fence guards.
//! - The store must hold only harvest blobs. See [`PayloadStore::list`].
//!
//! **Limits.**
//! - The sweep checks only the databases in its own pool set. Give every
//!   retention process the full shard list. A ref on an unlisted database is
//!   invisible.
//! - A re-upload of identical bytes after the listing can race a plain
//!   delete. [`PayloadStore::delete_if_older`] closes the race with an atomic
//!   conditional delete. A store without it keeps the race open for one page of
//!   reference checks and deletes. The `list` contract requires `put` to
//!   refresh `created_at`, which closes the race for earlier uploads.

use std::collections::HashSet;
use std::future::Future;
use std::time::Duration;

use jiff::Timestamp;
use tokio_util::sync::CancellationToken;

use crate::error::{HarvestError, HarvestResult};
use crate::payload_store::{PayloadStore, PayloadStoreError, PayloadStoreFuture, StoredBlob};
#[cfg(feature = "db")]
use crate::shard::ShardedDbPool;

/// Settings for one [`sweep_orphaned_blobs`] call.
#[derive(Debug, Clone)]
pub struct OrphanSweepOptions {
    /// A blob younger than this is never deleted.
    pub grace: Duration,
    /// The most pages one call reads.
    pub page_budget: usize,
    /// Count orphans and delete nothing.
    pub dry_run: bool,
    /// Where the previous call stopped, or `None` to start from the top.
    pub cursor: Option<String>,
    /// The longest one store call may take. A call that takes longer ends the
    /// sweep with an error. Shutdown also ends a pending call.
    pub call_timeout: Duration,
}

/// What one [`sweep_orphaned_blobs`] call did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrphanSweepReport {
    /// Blobs that were old enough and that no shard references.
    pub found: u64,
    /// Blobs the call deleted.
    pub deleted: u64,
    /// Blobs whose delete failed.
    pub failed: u64,
    /// Where the next call resumes, or `None` when the listing is complete.
    pub next_cursor: Option<String>,
    /// The error that stopped the call early.
    pub error: Option<String>,
}

/// The result of [`sweep_orphaned_blobs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrphanSweep {
    /// The store cannot list, so the sweep is off for it.
    Unsupported,
    /// The sweep ran.
    Swept(OrphanSweepReport),
}

/// Delete the blobs in `store` that no execution on any shard references.
///
/// Reads at most [`OrphanSweepOptions::page_budget`] pages. Resume from
/// [`OrphanSweepReport::next_cursor`] until it is `None`. A cancelled
/// `shutdown` stops the call between pages.
#[cfg(feature = "db")]
pub async fn sweep_orphaned_blobs(
    store: &dyn PayloadStore,
    pools: &ShardedDbPool,
    options: &OrphanSweepOptions,
    shutdown: &CancellationToken,
) -> OrphanSweep {
    let referenced = |keys: Vec<String>| async move { referenced_on_any_shard(pools, &keys).await };
    sweep_orphaned_blobs_with(store, referenced, options, shutdown).await
}

/// Delete the blobs in `store` that `referenced` does not name.
///
/// This is the backend-neutral body of [`sweep_orphaned_blobs`]. Each
/// backend gives its own reference check. The check gets the keys of one
/// page that are past the grace period. It returns the keys that a
/// reference row names. A failed check stops the sweep before any delete.
pub async fn sweep_orphaned_blobs_with<F, Fut>(
    store: &dyn PayloadStore,
    mut referenced: F,
    options: &OrphanSweepOptions,
    shutdown: &CancellationToken,
) -> OrphanSweep
where
    F: FnMut(Vec<String>) -> Fut,
    Fut: Future<Output = HarvestResult<HashSet<String>>>,
{
    let mut report = OrphanSweepReport {
        next_cursor: options.cursor.clone(),
        ..OrphanSweepReport::default()
    };
    let Some(cutoff) = jiff::SignedDuration::try_from(options.grace)
        .ok()
        .and_then(|grace| Timestamp::now().checked_sub(grace).ok())
    else {
        report.error = Some("the grace period is out of range".to_owned());
        return OrphanSweep::Swept(report);
    };
    for _ in 0..options.page_budget {
        if shutdown.is_cancelled() {
            break;
        }
        let Some(listing) = store.list("", cutoff, report.next_cursor.as_deref()) else {
            return OrphanSweep::Unsupported;
        };
        let page = match bounded(listing, options.call_timeout, shutdown).await {
            Ok(Ok(page)) => page,
            Ok(Err(error)) => {
                report.error = Some(error.to_string());
                return OrphanSweep::Swept(report);
            }
            Err(CallEnd::Shutdown) => return OrphanSweep::Swept(report),
            Err(CallEnd::TimedOut) => {
                report.error = Some(timeout_message(options));
                return OrphanSweep::Swept(report);
            }
        };
        if let Err(error) = sweep_page(
            store,
            &mut referenced,
            cutoff,
            &page.blobs,
            (options, shutdown),
            &mut report,
        )
        .await
        {
            report.error = Some(error.to_string());
            return OrphanSweep::Swept(report);
        }
        // A page that shutdown cut short keeps its cursor.
        if shutdown.is_cancelled() {
            break;
        }
        report.next_cursor = page.next;
        if report.next_cursor.is_none() {
            break;
        }
    }
    OrphanSweep::Swept(report)
}

/// Sweep one page. A reference check that fails returns an error before any
/// delete, so a page is deleted whole or not at all.
async fn sweep_page<F, Fut>(
    store: &dyn PayloadStore,
    referenced: &mut F,
    cutoff: Timestamp,
    blobs: &[StoredBlob],
    (options, shutdown): (&OrphanSweepOptions, &CancellationToken),
    report: &mut OrphanSweepReport,
) -> HarvestResult<()>
where
    F: FnMut(Vec<String>) -> Fut,
    Fut: Future<Output = HarvestResult<HashSet<String>>>,
{
    let old: Vec<String> = blobs
        .iter()
        .filter(|blob| blob.created_at < cutoff)
        .map(|blob| blob.key.clone())
        .collect();
    // An empty page asks no backend.
    let referenced = if old.is_empty() {
        HashSet::new()
    } else {
        referenced(old.clone()).await?
    };
    for key in old.iter().filter(|key| !referenced.contains(*key)) {
        report.found += 1;
        if options.dry_run {
            continue;
        }
        // A conditional delete skips a blob that a writer re-uploaded after
        // the listing. A store without one falls back to a plain delete.
        let delete: PayloadStoreFuture<'_, bool> =
            store.delete_if_older(key, cutoff).unwrap_or_else(|| {
                let plain = store.delete(key);
                Box::pin(async move { plain.await.map(|()| true) })
            });
        match bounded(delete, options.call_timeout, shutdown).await {
            Ok(Ok(true)) => report.deleted += 1,
            Ok(Ok(false)) => {}
            Ok(Err(error)) => {
                report.failed += 1;
                tracing::warn!(blob_key = %key, error = %error, "harvest orphan blob delete failed");
            }
            // Shutdown is not a store failure. The caller keeps the cursor.
            Err(CallEnd::Shutdown) => return Ok(()),
            // A hung store would cost one timeout for each blob. Stop here.
            Err(CallEnd::TimedOut) => {
                report.failed += 1;
                return Err(HarvestError::PayloadOffload(timeout_message(options)));
            }
        }
    }
    Ok(())
}

/// Delete each of `keys` that `referenced` does not name, and return the
/// count of deleted blobs.
///
/// A purge of a run releases its blobs through this one rule, on each
/// backend. The check runs first, over every reference scope that can share
/// the store. A failed check returns its error and deletes nothing, because
/// a guess can delete a blob that another run still reads. The orphan sweep
/// collects a skipped blob later.
///
/// The row of the purged run is already gone. So a failed delete only leaks
/// storage. It logs a warning, and the release goes on with the next key.
/// The count does not include it.
///
/// # Errors
///
/// Returns the error of `referenced`. The call then deletes no blob.
pub async fn release_unreferenced_blobs<F, Fut, E>(
    store: &dyn PayloadStore,
    keys: &[String],
    referenced: F,
) -> Result<u64, E>
where
    F: FnOnce(Vec<String>) -> Fut,
    Fut: Future<Output = Result<HashSet<String>, E>>,
{
    if keys.is_empty() {
        return Ok(0);
    }
    let still_referenced = referenced(keys.to_vec()).await?;
    let mut deleted = 0u64;
    let mut seen = HashSet::new();
    for key in keys {
        if still_referenced.contains(key) || !seen.insert(key.as_str()) {
            continue;
        }
        match store.delete(key).await {
            Ok(()) => deleted += 1,
            Err(error) => {
                tracing::warn!(blob_key = %key, error = %error, "harvest blob release failed; a later sweep collects it");
            }
        }
    }
    Ok(deleted)
}

/// The subset of `keys` that a `harvest_payload_refs` row names on any
/// physical database. Aliased shards share a database, so one check covers
/// them.
#[cfg(feature = "db")]
pub(crate) async fn referenced_on_any_shard(
    pools: &ShardedDbPool,
    keys: &[String],
) -> HarvestResult<HashSet<String>> {
    let mut referenced = HashSet::new();
    if keys.is_empty() {
        return Ok(referenced);
    }
    for (pool, _shards) in pools.pool_groups() {
        let mut conn = crate::replication::fenced_checkout(pool).await?;
        referenced.extend(crate::store::batch_blob_keys_still_referenced(&mut conn, keys).await?);
    }
    Ok(referenced)
}

/// The most store pages one pass of the sweep reads (issue #2123). The
/// cursor carries a larger listing across passes.
pub const PAGES_PER_PASS: usize = 100;

/// State that a retention loop keeps for the orphaned-blob sweep (issue
/// #2123).
#[derive(Debug, Default)]
pub struct OrphanSweepState {
    /// Where the previous pass stopped.
    cursor: Option<String>,
    /// The sweep cannot run. The loop logged why once and skips it now.
    pub(crate) disabled: bool,
}

impl OrphanSweepState {
    /// Whether the sweep is off for good. The pass logged the reason once.
    #[must_use]
    pub const fn is_disabled(&self) -> bool {
        self.disabled
    }
}

/// One pass of the orphaned-blob sweep of a retention loop (issue #2123).
///
/// The pass reads at most [`PAGES_PER_PASS`] pages. A store that cannot
/// list, a missing store and a grace period out of range each disable the
/// pass. The pass logs the reason once. `referenced` is the reference check
/// of the backend, as [`sweep_orphaned_blobs_with`] takes it.
pub async fn run_orphan_sweep_pass<F, Fut>(
    referenced: F,
    config: &crate::retention::RetentionConfig,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    state: &mut OrphanSweepState,
    metrics: &dyn crate::telemetry::MetricsRecorder,
    shutdown: &CancellationToken,
) where
    F: FnMut(Vec<String>) -> Fut,
    Fut: Future<Output = HarvestResult<HashSet<String>>>,
{
    use crate::retention::{MAX_MAX_AGE, MIN_PAYLOAD_ORPHAN_GRACE};

    let Some(grace) = config.payload_orphan_grace() else {
        return;
    };
    if state.disabled {
        return;
    }
    let Some(offloader) = offloader else {
        tracing::warn!("harvest orphan blob sweep is off: no payload store is configured");
        state.disabled = true;
        return;
    };
    if !(MIN_PAYLOAD_ORPHAN_GRACE..=MAX_MAX_AGE).contains(&grace) {
        tracing::warn!(
            grace_secs = grace.as_secs(),
            min_secs = MIN_PAYLOAD_ORPHAN_GRACE.as_secs(),
            max_secs = MAX_MAX_AGE.as_secs(),
            "harvest orphan blob sweep is off: the grace period is out of range"
        );
        state.disabled = true;
        return;
    }
    let options = OrphanSweepOptions {
        grace,
        page_budget: PAGES_PER_PASS,
        dry_run: config.dry_run,
        cursor: state.cursor.take(),
        call_timeout: config.archival_timeout(),
    };
    match sweep_orphaned_blobs_with(offloader.store().as_ref(), referenced, &options, shutdown)
        .await
    {
        OrphanSweep::Unsupported => {
            tracing::warn!(
                store_id = offloader.store_id(),
                "harvest orphan blob sweep is off: the payload store cannot list"
            );
            state.disabled = true;
        }
        OrphanSweep::Swept(report) => {
            // A failed pass restarts from the top. The cursor may be stale.
            state.cursor = report.next_cursor.filter(|_| report.error.is_none());
            if !config.dry_run {
                for (outcome, count) in [
                    ("found", report.found),
                    ("deleted", report.deleted),
                    ("failed", report.failed),
                ] {
                    if count > 0 {
                        metrics.record_payload_orphans(offloader.store_id(), outcome, count);
                    }
                }
            }
            if let Some(error) = &report.error {
                tracing::warn!(error = %error, "harvest orphan blob sweep stopped early");
            }
            if report.found > 0 {
                tracing::info!(
                    found = report.found,
                    deleted = report.deleted,
                    failed = report.failed,
                    dry_run = config.dry_run,
                    "harvest orphan blob sweep pass"
                );
            }
        }
    }
}

/// Why a bounded store call ended without an answer.
enum CallEnd {
    /// The process is shutting down.
    Shutdown,
    /// The store did not answer in time.
    TimedOut,
}

/// Run a store call. It ends on timeout and on shutdown.
async fn bounded<T>(
    call: PayloadStoreFuture<'_, T>,
    timeout: Duration,
    shutdown: &CancellationToken,
) -> Result<Result<T, PayloadStoreError>, CallEnd> {
    tokio::select! {
        () = shutdown.cancelled() => Err(CallEnd::Shutdown),
        result = tokio::time::timeout(timeout, call) => result.map_err(|_| CallEnd::TimedOut),
    }
}

fn timeout_message(options: &OrphanSweepOptions) -> String {
    format!(
        "a store call timed out after {}s",
        options.call_timeout.as_secs_f32()
    )
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashSet};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::release_unreferenced_blobs;
    use crate::payload_store::{PayloadStore, PayloadStoreError, PayloadStoreFuture};

    /// An in-memory store. A delete of `broken` fails and keeps the blob.
    struct KeyStore {
        keys: Mutex<BTreeSet<String>>,
        deletes: AtomicUsize,
        broken: Option<String>,
    }

    impl KeyStore {
        fn new(keys: &[&str], broken: Option<&str>) -> Self {
            Self {
                keys: Mutex::new(keys.iter().map(|k| (*k).to_owned()).collect()),
                deletes: AtomicUsize::new(0),
                broken: broken.map(str::to_owned),
            }
        }

        fn keys(&self) -> Vec<String> {
            self.keys.lock().unwrap().iter().cloned().collect()
        }
    }

    impl PayloadStore for KeyStore {
        fn put(&self, bytes: &[u8]) -> PayloadStoreFuture<'_, String> {
            let key = String::from_utf8_lossy(bytes).into_owned();
            self.keys.lock().unwrap().insert(key.clone());
            Box::pin(async move { Ok(key) })
        }

        fn get(&self, key: &str) -> PayloadStoreFuture<'_, Vec<u8>> {
            let bytes = key.as_bytes().to_vec();
            Box::pin(async move { Ok(bytes) })
        }

        fn delete(&self, key: &str) -> PayloadStoreFuture<'_, ()> {
            self.deletes.fetch_add(1, Ordering::SeqCst);
            if self.broken.as_deref() == Some(key) {
                return Box::pin(async { Err(PayloadStoreError("broken".to_owned())) });
            }
            self.keys.lock().unwrap().remove(key);
            Box::pin(async { Ok(()) })
        }
    }

    fn owned(keys: &[&str]) -> Vec<String> {
        keys.iter().map(|k| (*k).to_owned()).collect()
    }

    #[tokio::test]
    async fn release_after_a_failed_check_deletes_nothing() {
        let store = KeyStore::new(&["a", "b"], None);

        let result = release_unreferenced_blobs(&store, &owned(&["a", "b"]), |_| async {
            Err::<HashSet<String>, _>("shard 1 is down")
        })
        .await;

        assert_eq!(result, Err("shard 1 is down"));
        assert_eq!(store.deletes.load(Ordering::SeqCst), 0);
        assert_eq!(store.keys(), owned(&["a", "b"]));
    }

    #[tokio::test]
    async fn release_deletes_only_unreferenced_keys() {
        let store = KeyStore::new(&["a", "b", "c", "d"], Some("c"));

        let result = release_unreferenced_blobs(&store, &owned(&["a", "b", "c", "d"]), |_| async {
            Ok::<_, String>(HashSet::from(["b".to_owned()]))
        })
        .await;

        assert_eq!(result, Ok(2), "a failed delete is not counted");
        assert_eq!(store.deletes.load(Ordering::SeqCst), 3);
        assert_eq!(store.keys(), owned(&["b", "c"]));
    }
}
