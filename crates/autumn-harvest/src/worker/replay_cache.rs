//! Replay state loads, the residency cache and the owner disk cache.

use super::commands::PreparedWorkflowTask;
use super::execution_state::load_workflow_execution;
use super::history_cap::incremental_history_bytes_base;
use super::suspended::{fail_execution_on_error, load_task_execution};
#[cfg(test)]
use super::suspended::{fence_repend_delay, load_failure_fails_task};
use super::wake_ingest::{
    WakeReads, fail_task_only, ingest_wake_reads_or_requeue, send_wake_reads,
};
use crate::error::{HarvestError, HarvestResult};
use crate::models::TaskQueueItem;
#[cfg(feature = "owner-disk-cache")]
use crate::models::WorkflowExecution;
use crate::store;
use crate::telemetry::ResidentOutcome;
use crate::types::{ExecutionId, TimerId};
use diesel_async::AsyncPgConnection;
use std::sync::Arc;
use std::time::Duration;

/// The replies of [`send_cold_reads`].
struct ColdReads {
    rows: HarvestResult<Vec<store::SizedEventRow>>,
    wakes: WakeReads,
}

/// Send the reads of a cache miss in one pipeline: the full history, then the
/// due timers and the pending signals.
///
/// The history goes first. See [`send_wake_reads`].
async fn send_cold_reads(shared: &AsyncPgConnection, exec_id: ExecutionId) -> ColdReads {
    let (rows, wakes) = futures::future::join(
        store::load_sized_rows(shared, exec_id),
        send_wake_reads(shared, exec_id),
    )
    .await;
    ColdReads { rows, wakes }
}

/// The replies of [`send_warm_reads`].
struct WarmReads {
    delta: HarvestResult<Vec<store::SizedEventRow>>,
    wakes: WakeReads,
    /// The mark that covers the cached snapshot. `None` with no byte cap.
    cached_bytes: Option<HarvestResult<crate::cache::HistoryBytesMark>>,
}

/// Send the reads of a cache hit in one pipeline.
///
/// They are the events after the cached snapshot, the due timers, the pending
/// signals and the byte sum.
///
/// The byte sum covers the events from the cached mark up to the snapshot.
/// The delta rows carry their own sizes. So no event counts twice, also when
/// a writer appends between two of these reads.
async fn send_warm_reads(
    shared: &AsyncPgConnection,
    exec_id: ExecutionId,
    cached_next_event_id: i32,
    mark: Option<crate::cache::HistoryBytesMark>,
    byte_cap_on: bool,
) -> WarmReads {
    let base = incremental_history_bytes_base(mark, cached_next_event_id);
    let cached_bytes = async {
        if !byte_cap_on {
            return None;
        }
        let from = base.map_or(0, |base| base.through);
        let sum =
            store::sum_history_bytes_between(shared, exec_id, from, cached_next_event_id).await;
        Some(sum.map(|sum| crate::cache::HistoryBytesMark {
            bytes: base.map_or(0, |base| base.bytes).saturating_add(sum),
            through: cached_next_event_id,
            warm_steps: base.map_or(0, |base| base.warm_steps.saturating_add(1)),
        }))
    };
    let (delta, wakes, cached_bytes) = futures::future::join3(
        store::load_sized_rows_since(shared, exec_id, cached_next_event_id),
        send_wake_reads(shared, exec_id),
        cached_bytes,
    )
    .await;
    WarmReads {
        delta,
        wakes,
        cached_bytes,
    }
}

/// The history reads that went out with the execution row.
enum ReadAhead {
    /// Owner mode is on, so the execution row decides the next read.
    None,
    Warm(WarmReads),
    Cold(ColdReads),
}

/// Loads the full history of a cache miss, and ingests due wakes.
///
/// One pipeline reads the history, the due timers and the pending signals.
/// With nothing due, those rows are the history. Otherwise a second pipeline
/// reads the events since then, and the wakes again. The ingest writes at the
/// event id of that second read. The transfer of a long history then does not
/// lie between that id and the ingest. A last read returns the ingested
/// events. So the full history is read once.
///
/// The rows decode after the ingest. They also give the stored bytes for the
/// history cap.
///
/// `reads` are the replies of [`send_cold_reads`], when they are in already.
///
/// Returns `(history, history bytes, fired timers, delivered signals)`.
/// `None` means that the ingest re-pended the task. A failed load fails the
/// run through `fail_execution_on_error` and returns its error.
#[allow(clippy::too_many_arguments)]
async fn load_workflow_replay_state(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    exec_id: ExecutionId,
    sticky_timeout: Duration,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    // Issue #1243: replay MUST decode with the same registry the write path
    // encoded under. Passing the identity registry here while writes are
    // encrypted hands ciphertext envelopes straight to workflow code.
    codecs: &crate::payload_codec::PayloadCodecs,
    reads: Option<ColdReads>,
) -> HarvestResult<Option<(store::EventHistory, u64, Vec<TimerId>, Vec<String>)>> {
    let ColdReads { rows, wakes } = match reads {
        Some(reads) => reads,
        None => send_cold_reads(conn, exec_id).await,
    };
    let mut rows = fail_execution_on_error(conn, task, worker_id, rows, codecs).await?;
    let (mut timers_fired, mut signals_delivered) = (vec![], vec![]);
    if !wakes.found_nothing() {
        let shared: &AsyncPgConnection = conn;
        let (newer, wakes) = futures::future::join(
            store::load_sized_rows_since(shared, exec_id, store::next_id_after(&rows, 0)),
            send_wake_reads(shared, exec_id),
        )
        .await;
        rows.extend(fail_execution_on_error(conn, task, worker_id, newer, codecs).await?);

        // Single chronological ingest: due timer fires and pending signals are
        // appended in occurrence order. A signal received before a deadline lands
        // before that TimerFired (see merge_wake_events). A transient event-id
        // conflict with a concurrent append_single_event committer re-drives the
        // task instead of failing the run (issue #779).
        let ingest_at = store::next_id_after(&rows, 0);
        let Some(ingested) = ingest_wake_reads_or_requeue(
            conn,
            task,
            worker_id,
            sticky_timeout,
            exec_id,
            ingest_at,
            wakes,
            codecs,
        )
        .await?
        else {
            return Ok(None);
        };
        (timers_fired, signals_delivered) = ingested;
        let newer = store::load_sized_rows_since(conn, exec_id, ingest_at).await;
        rows.extend(fail_execution_on_error(conn, task, worker_id, newer, codecs).await?);
    }

    // Issue #1804: the decode also sums the stored bytes for the byte cap.
    let decoded = store::decode_sized_rows(exec_id, rows, 0, codecs, offloader).await;
    let (history, history_bytes) =
        fail_execution_on_error(conn, task, worker_id, decoded, codecs).await?;
    Ok(Some((
        history,
        history_bytes,
        timers_fired,
        signals_delivered,
    )))
}

/// The cold load of a cache miss: the history and its stored bytes.
///
/// `#[doc(hidden)]`: a test seam for the read count of the cold path. Not a
/// stable API. `None` means that the wake ingest re-pended the task.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the task has no workflow execution.
/// Otherwise returns the error of the load, after it fails the run.
#[doc(hidden)]
pub async fn load_cold_replay_state_for_test(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<(store::EventHistory, u64)>> {
    let exec_uuid = task
        .workflow_exec_id
        .ok_or_else(|| HarvestError::Config("workflow task missing workflow_exec_id".into()))?;
    let loaded = load_workflow_replay_state(
        conn,
        task,
        worker_id,
        ExecutionId::from_uuid(exec_uuid),
        Duration::ZERO,
        None,
        codecs,
        None,
    )
    .await?;
    Ok(loaded.map(|(history, bytes, ..)| (history, bytes)))
}

/// Whether a delta load from `from_event_id` holds one event per event id it
/// spans, with no gap (issue #1798).
fn delta_is_contiguous(from_event_id: i32, delta: &store::EventHistory) -> bool {
    usize::try_from(i64::from(delta.next_event_id) - i64::from(from_event_id))
        .is_ok_and(|span| span == delta.events.len())
}

/// The resident outcome of a warm hit before its first drive (issue #2007).
///
/// A parked workflow counts as a hit. A decline of its resume changes the
/// outcome to [`ResidentOutcome::Declined`].
pub(super) const fn resident_outcome_before_drive(
    residency: &crate::resident::Residency,
) -> ResidentOutcome {
    match residency {
        crate::resident::Residency::Parked(_) => ResidentOutcome::Hit,
        crate::resident::Residency::Missed(reason) => *reason,
        crate::resident::Residency::Unknown => ResidentOutcome::Cold,
    }
}

/// The resident state of a suspension that cannot stay resident (issue
/// #2007).
///
/// A hot-swap module wins over `reason`, because it binds around every
/// drive.
pub(super) const fn final_miss(
    hot_swapped: bool,
    reason: ResidentOutcome,
) -> crate::resident::Residency {
    crate::resident::Residency::Missed(if hot_swapped {
        ResidentOutcome::HotSwap
    } else {
        reason
    })
}

/// Sets its flag when it drops (issue #2260). An entity query holds one, so
/// a dropped caller stops the query thread.
#[cfg(feature = "owner-disk-cache")]
#[derive(Default)]
pub(super) struct CancelOnDrop(pub(super) Arc<std::sync::atomic::AtomicBool>);

#[cfg(feature = "owner-disk-cache")]
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The cache entry of a disk hit (issue #2258): the state, no resident
/// workflow, the byte mark and the owner key.
#[cfg(feature = "owner-disk-cache")]
type DiskCacheEntry = crate::cache::TakenEntry;

/// Reads the disk entry of a memory miss (issue #2258).
///
/// Only a decision with a pinned tenure reads the disk. Returns the entry,
/// the Postgres delta after it and the outcome label. The label is `None`
/// when no disk read ran.
#[cfg(feature = "owner-disk-cache")]
async fn read_disk_entry(
    conn: &mut AsyncPgConnection,
    workflow_cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    key: crate::decision_owner::OwnerKey,
    execution: &WorkflowExecution,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
) -> (
    Option<DiskCacheEntry>,
    Option<store::EventHistory>,
    Option<&'static str>,
) {
    let Some(epoch) = crate::decision_owner::pinned_decision().map(|t| t.epoch()) else {
        return (None, None, None);
    };
    let Some(disk) = workflow_cache.lock().await.disk() else {
        return (None, None, None);
    };
    let exec_id = ExecutionId::from_uuid(execution.id);
    let read = disk
        .read(conn, key, epoch, exec_id, &execution.state, offloader)
        .await;
    let (entry, delta) = read
        .entry
        .map_or((None, None), |(state, history_bytes, delta)| {
            (
                Some((
                    state,
                    crate::resident::Residency::Unknown,
                    history_bytes,
                    Some(key),
                    None,
                )),
                Some(delta),
            )
        });
    (entry, delta, Some(read.outcome))
}

/// Writes the disk entry of a committed decision, or purges it (issue #2258).
///
/// A suspension of a held tenure writes. Any other outcome purges. Returns
/// the state for the memory cache, or `None` when the write task died.
#[cfg(feature = "owner-disk-cache")]
pub(super) async fn write_disk_entry(
    conn: &mut AsyncPgConnection,
    workflow_cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    exec_uuid: uuid::Uuid,
    suspended: bool,
    state: crate::cache::CachedWorkflowState,
    history_bytes: Option<crate::cache::HistoryBytesMark>,
    owner: CacheOwner<'_>,
) -> Option<crate::cache::CachedWorkflowState> {
    let Some(disk) = workflow_cache.lock().await.disk() else {
        return Some(state);
    };
    match owner.pinned {
        Some(epoch) if suspended && owner.may_cache() => {
            // Issue #2260: the entity projection first. The commit wrote its
            // Postgres row, so one read finds the new snapshot.
            disk.apply_entity(conn, owner.key, epoch, exec_uuid, Arc::clone(owner.owned))
                .await;
            disk.write(
                owner.key,
                epoch,
                exec_uuid,
                state,
                history_bytes,
                Arc::clone(owner.owned),
            )
            .await
        }
        _ => {
            disk.purge(exec_uuid).await;
            Some(state)
        }
    }
}

/// Deletes the disk entry of `exec_uuid`, if any (issue #2258).
#[cfg(feature = "owner-disk-cache")]
async fn purge_disk_entry(
    workflow_cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    exec_uuid: uuid::Uuid,
) {
    // Clone the tier first. The cache lock must not span the disk work.
    let disk = workflow_cache.lock().await.disk();
    if let Some(disk) = disk {
        disk.purge(exec_uuid).await;
    }
}

/// Deletes the disk file of each partition in `keys` (issue #2258).
///
/// Call it after the tenure set drops the tenures. A disk write checks the
/// tenure under the partition lock, so no write lands after the delete.
#[cfg(feature = "owner-disk-cache")]
pub(super) async fn drop_disk_partitions(
    workflow_cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    keys: &[crate::decision_owner::OwnerKey],
) {
    // Clone the tier first. The cache lock must not span the disk work.
    let disk = workflow_cache.lock().await.disk();
    if let Some(disk) = disk {
        disk.drop_partitions(keys).await;
    }
}

/// Puts a taken cache entry back, and drops any displaced entry outside the
/// lock (issue #1798).
async fn put_back_cache_entry(
    workflow_cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    exec_uuid: uuid::Uuid,
    state: crate::cache::CachedWorkflowState,
    resident: crate::resident::Residency,
    history_bytes: Option<crate::cache::HistoryBytesMark>,
    // The event count of the taken entry. The state is unchanged, so the
    // count needs no new work.
    event_bytes: Option<crate::cache::EventBytes>,
    // Issue #2251: the partition tag, so a fenced owner can drop the entry.
    owner: CacheOwner<'_>,
) {
    let event_bytes = crate::cache::EventBytes::measure(event_bytes, &state.events);
    // The tenure check runs under the cache lock, so it cannot race the
    // unload's eviction. The disk purge below reuses its result.
    // Only the disk tier reads `may_cache` after the lock.
    #[cfg_attr(not(feature = "owner-disk-cache"), allow(unused_variables))]
    let (may_cache, displaced) = {
        let mut guard = workflow_cache.lock().await;
        let may_cache = owner.may_cache();
        let displaced = if may_cache {
            guard.insert_counted(
                exec_uuid,
                state,
                resident,
                history_bytes,
                Some(owner.key),
                event_bytes,
            )
        } else {
            crate::cache::Displaced::from(guard.take(&exec_uuid))
        };
        (may_cache, displaced)
    };
    drop(displaced);
    // Issue #2258: a decision whose tenure ended keeps no disk entry.
    #[cfg(feature = "owner-disk-cache")]
    if !may_cache {
        purge_disk_entry(workflow_cache, exec_uuid).await;
    }
}

/// The owner side of a cache write (issue #2251).
///
/// The cache tags each entry with its partition. A decision whose tenure a
/// fence dropped, or a newer tenure replaced, writes no entry. The check
/// runs under the cache lock, so it cannot race the unload's eviction.
#[derive(Clone, Copy)]
pub(super) struct CacheOwner<'a> {
    /// The partition of the execution.
    pub(super) key: crate::decision_owner::OwnerKey,
    /// The epoch of the tenure that the decision pinned. `None` when it
    /// pinned no tenure.
    pub(super) pinned: Option<crate::decision_owner::OwnerEpoch>,
    /// The owner tenures of this worker.
    pub(super) owned: &'a Arc<crate::decision_owner::OwnedPartitions>,
}

impl CacheOwner<'_> {
    /// Whether the decision may still cache its state.
    ///
    /// With a pin, the live tenure of `key` must still have the pinned epoch.
    /// With no pin, the shard must not be in owner mode.
    pub(super) fn may_cache(&self) -> bool {
        self.owned.may_cache(self.key, self.pinned)
    }
}

/// Pins the owner tenure of an execution for its decision (issue #2251).
///
/// With a tenure, each history write of the decision fences it. With owner
/// mode on and no tenure, the decision must not write, so this fails closed
/// with [`HarvestError::OwnershipLost`]. With owner mode off, it pins
/// nothing and the decision runs unfenced.
///
/// # Errors
///
/// Returns [`HarvestError::OwnershipLost`] when owner mode is on and this
/// worker holds no tenure for the partition. It also returns that error when
/// a held tenure cannot be pinned, because no decision scope is open.
pub(super) fn pin_owner_tenure(
    owned: &crate::decision_owner::OwnedPartitions,
    owner_shard: crate::types::ShardId,
    workflow_id: &str,
) -> HarvestResult<()> {
    use crate::decision_owner::{DecisionPin, OwnerEpoch, OwnerKey, pin_decision};
    let key = OwnerKey::of(owner_shard, workflow_id);
    match owned.pin_for(key) {
        DecisionPin::Legacy => {
            let _ = pin_decision(None);
            Ok(())
        }
        DecisionPin::Owned(tenure) => {
            // Outside a decision scope a pin does nothing, so a held tenure
            // would decide unfenced. Fail closed instead.
            if pin_decision(Some(tenure.clone())) {
                Ok(())
            } else {
                Err(HarvestError::OwnershipLost {
                    partition: key.partition,
                    pinned: tenure.epoch(),
                    current: None,
                })
            }
        }
        DecisionPin::Unowned => Err(HarvestError::OwnershipLost {
            partition: key.partition,
            pinned: OwnerEpoch::new(0),
            current: None,
        }),
    }
}

/// Prepares the workflow task, and checks the in-process LRU cache first.
///
/// On a cache **hit**, the worker already holds the event history snapshot
/// from the previous suspension in its local `WorkflowCache`. Only delta
/// events (timer firings and signals appended since the last suspension) come
/// from Postgres. The full history is `cached_events + delta_events`. So a
/// warm execution reads `O(new_events)` from the event store, not
/// `O(history_size)`.
///
/// On a cache **miss** (first task, evicted entry, or cache disabled when
/// `sticky_timeout == 0`), the function loads the full history.
///
/// A hit takes the entry out of the cache (issue #1798). Only a committed
/// suspension or an ingest re-drive puts it back. An entry therefore never
/// outlives an ND block, a panic, a deadlock, a pause park or a rolled-back
/// cycle. The take also moves the snapshot instead of cloning it.
///
/// A hit keeps its resident workflow only when the delta event ids run on
/// from the cached `next_event_id` with no gap.
///
/// In owner mode, a hit replays cold when its delta holds a state change,
/// such as a pause (issue #2253). It also replays cold when its entry has
/// another owner key. A foreign writer made that change. The owner wake was
/// lost, or it came while a decision held the entry.
///
/// `None` means that the task re-pends or re-drives, and this cycle does
/// nothing more.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the task has no `workflow_exec_id`,
/// after it fails the task. Returns [`HarvestError::OwnershipLost`] from
/// [`pin_owner_tenure`]. A failed history load fails the run and returns its
/// error. Other database failures return a database error.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) async fn prepare_workflow_task_with_cache(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    workflow_cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    sticky_timeout: Duration,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    // Issue #1243: see `load_workflow_replay_state`.
    codecs: &crate::payload_codec::PayloadCodecs,
    // Issue #2251: the owner tenures of this worker, and the shard of the
    // claim's pool that keys them.
    owned: &Arc<crate::decision_owner::OwnedPartitions>,
    owner_shard: crate::types::ShardId,
    // Issue #1804: whether the byte cap is on, so a hit sums its bytes.
    byte_cap_on: bool,
) -> HarvestResult<Option<PreparedWorkflowTask>> {
    let Some(exec_uuid) = task.workflow_exec_id else {
        let error = HarvestError::Config("workflow task missing workflow_exec_id".into());
        fail_task_only(conn, task.id, &error.to_string()).await?;
        return Err(error);
    };
    let exec_id = ExecutionId::from_uuid(exec_uuid);

    // Only probe the cache when sticky routing is enabled (lease_ttl > 0).
    // With sticky_timeout == 0 the cache is permanently disabled: no lookups,
    // no inserts, no memory consumed — the whole warm-cache path is skipped.
    let (cached, resident_enabled) = if sticky_timeout.is_zero() {
        (None, false)
    } else {
        // Brief lock to take the entry without holding it during DB work.
        let mut guard = workflow_cache.lock().await;
        (guard.take_entry(&exec_uuid), guard.resident_enabled())
    };

    // Issue #2251: in owner mode, a load failure re-pends instead of failing.
    let owner_mode = owned.owner_mode(owner_shard);
    // With owner mode off, no read below depends on the execution row. So
    // they all go in one pipeline. The execution row goes first.
    let (loaded, ahead) = if owner_mode {
        (
            load_workflow_execution(conn, exec_id).await,
            ReadAhead::None,
        )
    } else {
        let snapshot = cached
            .as_ref()
            .map(|(state, _, mark, _, _)| (state.next_event_id, *mark));
        let shared: &AsyncPgConnection = conn;
        let execution = load_workflow_execution(shared, exec_id);
        if let Some((next_event_id, mark)) = snapshot {
            let reads = send_warm_reads(shared, exec_id, next_event_id, mark, byte_cap_on);
            let (loaded, reads) = futures::future::join(execution, reads).await;
            (loaded, ReadAhead::Warm(reads))
        } else {
            let reads = send_cold_reads(shared, exec_id);
            let (loaded, reads) = futures::future::join(execution, reads).await;
            (loaded, ReadAhead::Cold(reads))
        }
    };
    let Some(execution) = load_task_execution(conn, task, loaded, owner_mode).await? else {
        // A taken entry never outlives a cycle that did not commit.
        drop(cached);
        return Ok(None);
    };
    // Issue #2251: pin the tenure before the first history write. The wake
    // ingest below then fences it too.
    pin_owner_tenure(owned, owner_shard, &execution.workflow_id)?;
    let key = crate::decision_owner::OwnerKey::of(owner_shard, &execution.workflow_id);
    // Issue #2253: in owner mode, a foreign writer can leave an entry stale.
    // With owner mode off, the owner key does not filter a hit.
    // An entry of another database is stale. The run moved.
    let cached = cached.filter(|(_, _, _, entry_key, _)| {
        !owner_mode || entry_key.is_none_or(|entry| entry == key)
    });
    // Issue #2258: on a memory miss, an owner reads its disk cache. A disk
    // entry holds no resident workflow, so the decision replays it cold.
    // The disk read also loads the delta, so the hit path skips that query.
    #[cfg(feature = "owner-disk-cache")]
    let (cached, mut disk_delta, disk_outcome) = match cached {
        Some(entry) => (Some(entry), None, None),
        None => read_disk_entry(conn, workflow_cache, key, &execution, offloader).await,
    };
    #[cfg(not(feature = "owner-disk-cache"))]
    let (mut disk_delta, disk_outcome): (Option<store::EventHistory>, _) = (None, None);

    let (warm_reads, cold_reads) = match ahead {
        ReadAhead::None => (None, None),
        ReadAhead::Warm(reads) => (Some(reads), None),
        ReadAhead::Cold(reads) => (None, Some(reads)),
    };

    // Cache hit path. Load the delta first: other writers can append after
    // the snapshot. Then ingest timers and signals at the real
    // `next_event_id`. This avoids a unique-key collision on `event_id`.
    let mut hit = None;
    if let Some((cached_state, resident, cached_history_bytes, _, cached_event_bytes)) = cached {
        let (existing_delta, wakes, warm_bytes) = if let Some(delta) = disk_delta.take() {
            // The disk read gives no row sizes, so the byte sum runs later.
            (delta, send_wake_reads(conn, exec_id).await, None)
        } else {
            let from = cached_state.next_event_id;
            let reads = match warm_reads {
                Some(reads) => reads,
                None => {
                    send_warm_reads(conn, exec_id, from, cached_history_bytes, byte_cap_on).await
                }
            };
            let rows = fail_execution_on_error(conn, task, worker_id, reads.delta, codecs).await?;
            let decoded = store::decode_sized_rows(exec_id, rows, from, codecs, offloader).await;
            let (delta, delta_bytes) =
                fail_execution_on_error(conn, task, worker_id, decoded, codecs).await?;
            let through = delta.next_event_id;
            let warm_bytes = reads.cached_bytes.map(|mark| {
                mark.map(|mark| crate::cache::HistoryBytesMark {
                    bytes: mark.bytes.saturating_add(delta_bytes),
                    through,
                    ..mark
                })
            });
            (delta, reads.wakes, warm_bytes)
        };
        // Issue #2253: a foreign writer changed the state of the run, for
        // example a pause. The wake was lost, or it came while this decision
        // held the entry. The decision drops the entry and replays cold.
        if owner_mode
            && existing_delta
                .events
                .iter()
                .any(crate::event::WorkflowEvent::evicts_owner_cache)
        {
            drop((cached_state, resident));
        } else {
            hit = Some((
                cached_state,
                resident,
                cached_history_bytes,
                cached_event_bytes,
                existing_delta,
                wakes,
                warm_bytes,
            ));
        }
    }

    if let Some((
        cached_state,
        mut resident,
        cached_history_bytes,
        cached_event_bytes,
        existing_delta,
        wakes,
        mut warm_bytes,
    )) = hit
    {
        let nothing_due = wakes.found_nothing();
        // Single chronological ingest of due timers + pending signals (see
        // merge_wake_events for the occurrence-order contract). A transient
        // event-id conflict with a concurrent append_single_event committer
        // re-drives the task instead of failing the run (issue #779).
        let Some((timers_fired, signals_delivered)) = ingest_wake_reads_or_requeue(
            conn,
            task,
            worker_id,
            sticky_timeout,
            exec_id,
            existing_delta.next_event_id,
            wakes,
            codecs,
        )
        .await?
        else {
            // Nothing was appended for this task, so the entry is still
            // valid. Put it back for the re-driven task (issue #1798).
            put_back_cache_entry(
                workflow_cache,
                exec_uuid,
                cached_state,
                resident,
                cached_history_bytes,
                cached_event_bytes,
                CacheOwner {
                    key,
                    pinned: crate::decision_owner::pinned_decision().map(|t| t.epoch()),
                    owned,
                },
            )
            .await;
            return Ok(None);
        };

        // Load events appended by the ingest. With nothing due, the delta above
        // is already the newest read. An offloader can fetch a payload after
        // that read, which takes long. So the second read stays for it.
        let after_ingest = if nothing_due && offloader.is_none() {
            store::EventHistory {
                exec_id,
                events: Vec::new(),
                next_event_id: existing_delta.next_event_id,
            }
        } else {
            // The mark does not cover these events, so the byte sum runs later.
            warm_bytes = None;
            let after_ingest_result = store::load_history_since_inflated(
                conn,
                exec_id,
                existing_delta.next_event_id,
                codecs,
                offloader,
            )
            .await;
            fail_execution_on_error(conn, task, worker_id, after_ingest_result, codecs).await?
        };

        // Validate the snapshot against `next_event_id` (issue #1798). Each
        // load must hold one event per id it spans. A gap means that the
        // delta is not the plain run of events the snapshot expects.
        let contiguous = delta_is_contiguous(cached_state.next_event_id, &existing_delta)
            && delta_is_contiguous(existing_delta.next_event_id, &after_ingest);
        if !contiguous && resident.is_parked() {
            resident = crate::resident::Residency::Missed(ResidentOutcome::Declined);
        }

        // Reconstruct full history: cached snapshot + any pre-existing delta +
        // ingested timer/signal events.
        let mut history_events = cached_state.events;
        let delta_start = history_events.len();
        history_events.extend(existing_delta.events);
        history_events.extend(after_ingest.events);
        let next_event_id = after_ingest.next_event_id;

        Ok(Some(PreparedWorkflowTask {
            execution,
            exec_id,
            history_events,
            next_event_id,
            timers_fired,
            signals_delivered,
            was_cache_hit: true,
            cold_history_bytes: None,
            warm_history_bytes: warm_bytes,
            cached_history_bytes,
            cached_event_bytes,
            resident,
            delta_start,
            resident_enabled,
            disk_outcome,
        }))
    } else {
        // Cache miss path: full history load. A transient event-id conflict
        // re-drives the task (issue #779), surfaced here as `None`.
        let Some((history, history_bytes, timers_fired, signals_delivered)) =
            load_workflow_replay_state(
                conn,
                task,
                worker_id,
                exec_id,
                sticky_timeout,
                offloader,
                codecs,
                cold_reads,
            )
            .await?
        else {
            return Ok(None);
        };

        let delta_start = history.events.len();
        Ok(Some(PreparedWorkflowTask {
            execution,
            exec_id,
            history_events: history.events,
            next_event_id: history.next_event_id,
            timers_fired,
            signals_delivered,
            was_cache_hit: false,
            cold_history_bytes: Some(history_bytes),
            warm_history_bytes: None,
            cached_history_bytes: None,
            cached_event_bytes: None,
            resident: crate::resident::Residency::Unknown,
            delta_start,
            resident_enabled,
            disk_outcome,
        }))
    }
}

#[cfg(test)]
mod owner_load_failure_tests {
    use super::{HarvestError, fence_repend_delay, load_failure_fails_task};
    use crate::decision_owner::OwnerEpoch;

    #[test]
    fn a_legacy_load_failure_fails_the_task() {
        assert!(load_failure_fails_task(
            false,
            &HarvestError::Config("boom".into())
        ));
        assert!(load_failure_fails_task(
            false,
            &HarvestError::NotFound("run".into())
        ));
    }

    #[test]
    fn an_owner_mode_load_failure_repends_the_task() {
        assert!(!load_failure_fails_task(
            true,
            &HarvestError::Config("boom".into())
        ));
    }

    #[test]
    fn an_owner_mode_missing_run_still_fails_its_task() {
        assert!(load_failure_fails_task(
            true,
            &HarvestError::NotFound("run".into())
        ));
    }

    #[test]
    fn only_an_ownerless_fence_waits_before_the_repend() {
        assert_eq!(
            fence_repend_delay(OwnerEpoch::new(0)),
            jiff::SignedDuration::from_secs(1)
        );
        assert_eq!(
            fence_repend_delay(OwnerEpoch::new(7)),
            jiff::SignedDuration::ZERO
        );
    }
}
