//! Owner wake channels and owner hints.

use super::registry::HandlerRegistry;
use super::suspended::fence_repend_delay;
use super::task_dispatch::{TaskDispatchOutcome, drop_fenced_tenure};
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use crate::queue;
use diesel_async::AsyncPgConnection;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The longest single wait of the owner wake task for a wake (issue #2253).
/// A tenure change ends the wait sooner.
const OWNER_WAKE_TICK: Duration = Duration::from_secs(1);

/// How long the owner wake task waits after a failed connection.
const OWNER_WAKE_RETRY: Duration = Duration::from_secs(1);

/// What the owner wake task of one shard pool needs (issue #2253).
pub(super) struct OwnerWakes {
    pub(super) url: String,
    pub(super) shard: crate::types::ShardId,
    pub(super) owned: Arc<crate::decision_owner::OwnedPartitions>,
    pub(super) workflow_cache: Arc<tokio::sync::Mutex<crate::cache::WorkflowCache>>,
    /// Wakes the poll loop when no owner decider takes the woken run.
    pub(super) woken: Arc<tokio::sync::Notify>,
    /// The hints of the owner decider of `shard` (issue #2255).
    pub(super) hints: Arc<OwnerHints>,
    /// The worker runs owner deciders. See `Worker::deciders_enabled`.
    pub(super) deciders: bool,
    pub(super) metrics: Arc<dyn crate::telemetry::MetricsRecorder>,
    pub(super) shutdown: CancellationToken,
    /// The owner keys that the listener listens on, shared by every shard
    /// task of the worker. Tests read it.
    pub(super) listening:
        Arc<std::sync::Mutex<std::collections::BTreeSet<crate::decision_owner::OwnerKey>>>,
}

impl OwnerWakes {
    /// Listen on the owner channel of each partition that this worker owns
    /// on `shard`, until shutdown (issue #2253).
    ///
    /// The task connects only while the worker holds a tenure on the shard.
    /// With no tenure, it waits for a tenure change and does not poll. A
    /// wake that it misses while it reconnects costs latency only. The poll
    /// loop still claims, and a cache hit checks its delta.
    pub(super) async fn run(self) {
        let mut listener: Option<crate::notify::OwnerWakeListener> = None;
        let mut synced: Option<u64> = None;
        while !self.shutdown.is_cancelled() {
            // Arm the change wait first, then read the version. A change
            // after the read still ends the wait below.
            let changed = self.owned.changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let version = self.owned.version();
            let wanted = self.owned.partitions_on(self.shard);
            if wanted.is_empty() {
                listener = None;
                synced = None;
                self.set_listening(&[]);
                // No tenure: wait for one, with no poll.
                tokio::select! {
                    () = self.shutdown.cancelled() => break,
                    () = changed => {}
                }
                continue;
            }
            let Some(open) = listener.as_mut() else {
                match crate::notify::OwnerWakeListener::connect(&self.url).await {
                    Ok(open) => listener = Some(open),
                    Err(error) => {
                        tracing::warn!(
                            shard = self.shard.as_i32(),
                            error = %error,
                            "harvest: the owner wake listener cannot connect; retrying"
                        );
                        self.pause(OWNER_WAKE_RETRY).await;
                    }
                }
                synced = None;
                continue;
            };
            if synced != Some(version) {
                if let Err(error) = sync_owner_channels(open, &wanted).await {
                    tracing::warn!(
                        shard = self.shard.as_i32(),
                        error = %error,
                        "harvest: the owner wake listener failed; reconnecting"
                    );
                    listener = None;
                    self.set_listening(&[]);
                    self.pause(OWNER_WAKE_RETRY).await;
                    continue;
                }
                synced = Some(version);
                self.set_listening(&wanted);
            }
            let wait = tokio::select! {
                () = self.shutdown.cancelled() => break,
                // A tenure change syncs the channels at once.
                () = changed.as_mut() => continue,
                wait = open.wait(OWNER_WAKE_TICK) => wait,
            };
            match wait {
                crate::notify::OwnerWakeWait::Woken(wake) => self.handle(&wake).await,
                crate::notify::OwnerWakeWait::TimedOut => {}
                // A server that drops each connection must not cause a
                // reconnect loop, so the retry waits first.
                crate::notify::OwnerWakeWait::ChannelClosed => {
                    listener = None;
                    self.set_listening(&[]);
                    self.pause(OWNER_WAKE_RETRY).await;
                }
            }
        }
    }

    /// Publish the partitions that the listener listens on, for tests.
    fn set_listening(&self, partitions: &[crate::decision_owner::DecisionPartition]) {
        let mut listening = self
            .listening
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        listening.retain(|key| key.shard != self.shard);
        listening.extend(
            partitions
                .iter()
                .map(|&partition| crate::decision_owner::OwnerKey {
                    shard: self.shard,
                    partition,
                }),
        );
    }

    /// Sleep for `wait`, or less at shutdown.
    async fn pause(&self, wait: Duration) {
        tokio::select! {
            () = self.shutdown.cancelled() => {}
            () = tokio::time::sleep(wait) => {}
        }
    }

    /// Evict the entry of an evict wake, count the wake and hand the
    /// execution to the owner decider. With owner mode off, wake the poll
    /// loop too.
    async fn handle(&self, wake: &crate::notify::OwnerWake) {
        let kind = if wake.payload.evict {
            // Drop the parked future outside the cache lock.
            let taken = self
                .workflow_cache
                .lock()
                .await
                .take(&wake.payload.workflow_exec_id);
            drop(taken);
            // Issue #2258: a state change, a terminal one included, purges
            // the disk entry. An erasure then finds no local copy.
            #[cfg(feature = "owner-disk-cache")]
            {
                let disk = self.workflow_cache.lock().await.disk();
                if let Some(disk) = disk {
                    disk.purge_evicted(wake.payload.workflow_exec_id).await;
                }
            }
            "evict"
        } else {
            "wake"
        };
        self.metrics
            .record_decision_owner_woken(&self.shard.as_i32().to_string(), kind);
        // Issue #2255: the decider takes the task of a woken run. An evict
        // wake can mark a state change that needs a decision, such as a
        // resume, so it is a hint too. Where the decider runs, the claim
        // loops claim activities only, so the wake does not reach them.
        self.hints.push(self.shard, wake.payload.workflow_exec_id);
        if !self.deciders || self.owned.owned_claim(self.shard).is_none() {
            self.woken.notify_one();
        }
    }
}

/// The execution ids that owner wakes name, per owner shard (issue #2255).
///
/// A hint is a reason to look, never a record of work. The durable record
/// is the `PENDING` task row, and each signal is a `harvest_signals` row
/// before its acknowledgement. A lost hint costs latency only, because the
/// decider scans its partitions too. So the set is bounded, and a full set
/// drops new hints.
#[derive(Debug, Default)]
pub(super) struct OwnerHints {
    pending: std::sync::Mutex<HashMap<crate::types::ShardId, HashSet<uuid::Uuid>>>,
    /// Wakes the deciders. Each decider arms it before it reads the set.
    pub(super) pushed: tokio::sync::Notify,
}

/// The most hints that one owner shard keeps (issue #2255).
pub(super) const OWNER_HINTS_MAX: usize = 4096;

impl OwnerHints {
    fn lock(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<crate::types::ShardId, HashSet<uuid::Uuid>>> {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Add the hint `exec_id` for the decider of `shard`.
    pub(super) fn push(&self, shard: crate::types::ShardId, exec_id: uuid::Uuid) {
        let mut pending = self.lock();
        let set = pending.entry(shard).or_default();
        if set.len() < OWNER_HINTS_MAX {
            set.insert(exec_id);
        }
        drop(pending);
        self.pushed.notify_waiters();
    }

    /// Take every hint of `shard`.
    pub(super) fn take(&self, shard: crate::types::ShardId) -> Vec<uuid::Uuid> {
        self.lock()
            .get_mut(&shard)
            .map(|set| set.drain().collect())
            .unwrap_or_default()
    }
}

/// Make `listener` listen on exactly the channels of `wanted`.
async fn sync_owner_channels(
    listener: &mut crate::notify::OwnerWakeListener,
    wanted: &[crate::decision_owner::DecisionPartition],
) -> HarvestResult<()> {
    for stale in listener.partitions() {
        if !wanted.contains(&stale) {
            listener.unlisten(stale).await?;
        }
    }
    for &partition in wanted {
        listener.listen(partition).await?;
    }
    Ok(())
}

/// Unload a fenced partition and re-pend its task (issue #2251).
///
/// The decision transaction rolled back, so it wrote nothing. The worker
/// drops its tenure when the tenure still pins `pinned`. It drops every
/// cache entry of the partition unless a newer tenure holds it. A new
/// tenure then starts cold. The task goes back to `PENDING` under its
/// claim, so the new owner can take it. A stale claim writes nothing.
///
/// Returns [`TaskDispatchOutcome::Fenced`] when the task goes back to
/// `PENDING`. Returns [`TaskDispatchOutcome::ClaimLostAfterFailure`] when
/// `task` carries no claim or the claim is lost.
///
/// # Errors
///
/// Returns a database error when the requeue fails.
pub(super) async fn unload_fenced_partition(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    workflow_cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    task: &TaskQueueItem,
    key: crate::decision_owner::OwnerKey,
    pinned: crate::decision_owner::OwnerEpoch,
) -> HarvestResult<TaskDispatchOutcome> {
    let unloaded = drop_fenced_tenure(
        &registry.decision_owner(),
        workflow_cache,
        &*registry.telemetry().metrics,
        key,
        pinned,
    )
    .await;
    tracing::warn!(
        task_id = %task.id,
        %key,
        %pinned,
        unloaded,
        "harvest: a decision lost its owner fence; the partition is unloaded and the task is \
         re-pended (issue #2251)"
    );
    let Some(claim) = queue::TaskClaim::of(task) else {
        return Ok(TaskDispatchOutcome::ClaimLostAfterFailure);
    };
    let delay = fence_repend_delay(pinned);
    // Issue #2252: an owned claim may take an unstamped row. Stamp it, so
    // the owner of its partition takes it next.
    if queue::requeue_unowned_workflow_task(conn, &claim, key.partition, delay).await? {
        Ok(TaskDispatchOutcome::Fenced)
    } else {
        Ok(TaskDispatchOutcome::ClaimLostAfterFailure)
    }
}
