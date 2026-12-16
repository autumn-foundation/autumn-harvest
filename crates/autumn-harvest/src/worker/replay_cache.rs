//! Replay state loads, the residency cache and the owner disk cache.

use super::commands::PreparedWorkflowTask;
use super::suspended::{fail_execution_on_error, load_task_execution};
#[cfg(test)]
use super::suspended::{fence_repend_delay, load_failure_fails_task};
use super::wake_ingest::{fail_task_only, ingest_wake_events_or_requeue};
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

/// Loads the full history of a cache miss, after it ingests due wakes.
///
/// The ingest needs only the next event id, so a one-row probe gives it.
/// The one full read runs after the ingest. It returns the ingested events
/// and sums the stored bytes for the history cap.
///
/// Returns `(history, history bytes, fired timers, delivered signals)`.
/// `None` means that the ingest re-pended the task. A failed load fails the
/// run through `fail_execution_on_error` and returns its error.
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
) -> HarvestResult<Option<(store::EventHistory, u64, Vec<TimerId>, Vec<String>)>> {
    let probe = super::activity_start::load_next_event_id(conn, exec_id).await;
    let next_event_id = fail_execution_on_error(conn, task, worker_id, probe, codecs).await?;

    // Single chronological ingest: due timer fires and pending signals are
    // appended in occurrence order. A signal received before a deadline lands
    // before that TimerFired (see merge_wake_events). A transient event-id
    // conflict with a concurrent append_single_event committer re-drives the
    // task instead of failing the run (issue #779).
    let Some((timers_fired, signals_delivered)) = ingest_wake_events_or_requeue(
        conn,
        task,
        worker_id,
        sticky_timeout,
        exec_id,
        next_event_id,
        codecs,
    )
    .await?
    else {
        return Ok(None);
    };

    // Issue #1804: this load also sums the stored bytes for the byte cap.
    let final_history_result =
        store::load_history_inflated_with_bytes(conn, exec_id, codecs, offloader).await;
    let (final_history, history_bytes) =
        fail_execution_on_error(conn, task, worker_id, final_history_result, codecs).await?;
    Ok(Some((
        final_history,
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
    let Some(execution) =
        load_task_execution(conn, task, exec_id, owned.owner_mode(owner_shard)).await?
    else {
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
    let owner_mode = owned.owner_mode(owner_shard);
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

    // Cache hit path. Load the delta first: other writers can append after
    // the snapshot. Then ingest timers and signals at the real
    // `next_event_id`. This avoids a unique-key collision on `event_id`.
    let mut hit = None;
    if let Some((cached_state, resident, cached_history_bytes, _, cached_event_bytes)) = cached {
        let existing_delta_result = match disk_delta.take() {
            Some(delta) => Ok(delta),
            None => {
                store::load_history_since_inflated(
                    conn,
                    exec_id,
                    cached_state.next_event_id,
                    codecs,
                    offloader,
                )
                .await
            }
        };
        let existing_delta =
            fail_execution_on_error(conn, task, worker_id, existing_delta_result, codecs).await?;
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
            ));
        }
    }

    if let Some((
        cached_state,
        mut resident,
        cached_history_bytes,
        cached_event_bytes,
        existing_delta,
    )) = hit
    {
        // Single chronological ingest of due timers + pending signals (see
        // merge_wake_events for the occurrence-order contract). A transient
        // event-id conflict with a concurrent append_single_event committer
        // re-drives the task instead of failing the run (issue #779).
        let Some((timers_fired, signals_delivered)) = ingest_wake_events_or_requeue(
            conn,
            task,
            worker_id,
            sticky_timeout,
            exec_id,
            existing_delta.next_event_id,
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

        // Load events appended by the ingest.
        let after_ingest_result = store::load_history_since_inflated(
            conn,
            exec_id,
            existing_delta.next_event_id,
            codecs,
            offloader,
        )
        .await;
        let after_ingest =
            fail_execution_on_error(conn, task, worker_id, after_ingest_result, codecs).await?;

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
