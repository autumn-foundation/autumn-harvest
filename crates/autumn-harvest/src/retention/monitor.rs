//! The tick outcomes and the shared retention monitor.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use jiff::Timestamp;
use serde::Serialize;

use crate::types::ShardId;

use super::config::RetentionConfig;

/// The result of a single execution tick of the retention job on a specific shard.
///
/// Operators read it to monitor the background cleanup: records evaluated,
/// records deleted, and errors.
#[derive(Debug, Clone, Serialize, Default)]
pub struct RetentionTickResult {
    /// The ID of the shard this retention tick operated on.
    pub shard: u16,
    /// The timestamp when this retention tick started.
    pub ran_at: Option<Timestamp>,
    /// The number of expired candidate records identified during the tick.
    pub candidate_count: usize,
    /// The actual number of records successfully deleted during the tick.
    pub deleted_count: usize,
    /// The age (in seconds) of the oldest closed workflow that was skipped (not yet expired).
    /// Used for tuning the `max_age_secs` configuration.
    pub oldest_age_secs_skipped: Option<u64>,
    /// The duration of the retention tick in milliseconds.
    pub duration_ms: u128,
    /// The last error encountered during the tick, if any.
    pub last_error: Option<String>,
    /// Per-workflow-type deletion counts for this tick (issue #737).
    ///
    /// In dry-run mode these are the counts the janitor *would* delete under
    /// each type's resolved retention age. In a real run they are the counts
    /// actually deleted. Surfaced via `GET /admin/retention` for per-type
    /// reporting.
    pub deleted_by_workflow: BTreeMap<String, u64>,
    /// Number of execution summaries created (demoted) during this tick (issue
    /// #752). Surfaced via `GET /admin/retention` for creation observability.
    /// Real deletes only — a `dry_run` tick creates no summaries.
    pub summarized_count: usize,
    /// Partition maintenance performed on this shard this tick (issue #958).
    ///
    /// `None` on an unpartitioned shard — which is every deployment that has
    /// not opted in. When `Some`, [`crate::partition::SweepOutcome::blocked`]
    /// answers the operator question "why has space not come back?". It names
    /// each cohort that was considered and the reason it was left alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_maintenance: Option<crate::partition::MaintenanceOutcome>,
    /// Idle rate-limit-bucket GC outcome for this shard this tick (issue
    /// #1127).
    ///
    /// `None` when the GC is disabled. That is deliberately distinct from
    /// `Some(collected: 0)` ("it ran and everything was live or pinned") and
    /// from `Some(error: ...)` ("it could not run"). A bare counter collapses
    /// all three into one zero. Same shape and same reason as
    /// `partition_maintenance`. Reported through `GET /admin/retention`, so "is
    /// the table still growing, and why?" has an answer that needs no metrics
    /// pipeline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limit_bucket_gc: Option<RateLimitBucketGcOutcome>,
    /// Terminal-task janitor outcome for this shard this tick (issue #1811).
    ///
    /// `None` means the janitor is off or has not run on this shard yet.
    /// Shards that share one database report the same database-wide pass.
    /// `Some` with a zero count means it ran and found nothing. `Some` with an
    /// `error` means the pass failed; the counts are the rows deleted before
    /// the failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_task_gc: Option<TerminalTaskGcOutcome>,
}

/// One shard's terminal-task janitor result for one tick (issue #1811).
#[derive(Debug, Clone, Serialize, Default, PartialEq, Eq)]
pub struct TerminalTaskGcOutcome {
    /// Rows deleted per task state. Under `dry_run`, rows the pass would
    /// delete.
    pub deleted_by_state: BTreeMap<String, u64>,
    /// Total across states.
    pub deleted: u64,
    /// Whether this was a read-only `dry_run` preview.
    pub dry_run: bool,
    /// Why the pass did not run on this shard, when it did not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Constructors for the janitor loop, which is `db`-gated. They stay private
/// so the public API does not grow, as for [`RateLimitBucketGcOutcome`].
#[cfg(any(feature = "db", test))]
impl TerminalTaskGcOutcome {
    /// A completed pass, real or a `dry_run` preview.
    #[must_use]
    pub(super) fn deleted(deleted_by_state: BTreeMap<String, u64>, dry_run: bool) -> Self {
        Self {
            deleted: deleted_by_state.values().sum(),
            deleted_by_state,
            dry_run,
            error: None,
        }
    }

    /// A pass that could not run on this shard.
    ///
    /// Takes `dry_run` from the config, so a failed preview still reads as a
    /// preview (issue #1316).
    #[must_use]
    pub(super) fn failed(error: String, dry_run: bool) -> Self {
        Self {
            error: Some(error),
            dry_run,
            ..Self::default()
        }
    }

    /// A pass that failed after some batches committed. The counts are the
    /// rows those batches deleted.
    #[must_use]
    pub(super) fn partial(
        deleted_by_state: BTreeMap<String, u64>,
        error: String,
        dry_run: bool,
    ) -> Self {
        Self {
            error: Some(error),
            ..Self::deleted(deleted_by_state, dry_run)
        }
    }
}

/// One shard's idle rate-limit-bucket GC result for one tick (issue #1127).
#[derive(Debug, Clone, Serialize, Default, PartialEq, Eq)]
pub struct RateLimitBucketGcOutcome {
    /// Buckets collected, per bounded key family (`dyn-rate` /
    /// `start-throttle`). Under `dry_run` these are would-collect counts.
    pub collected_by_family: BTreeMap<String, u64>,
    /// Total across families — the number an operator watches.
    pub collected: u64,
    /// Whether this was a read-only `dry_run` preview rather than a real pass.
    /// A preview reports what a real pass *would* collect and deletes nothing,
    /// so a non-zero `collected` here is a forecast, not work done.
    pub dry_run: bool,
    /// Why the pass of this shard did not run, when it did not. An operator
    /// needs to see a shard that keeps reporting an error. Without this, it
    /// looks the same as a shard with nothing to do.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Constructors used only by the janitor loop, which is itself `db`-gated —
/// without this the no-`db` build (linted through `autumn-harvest-sqlite`) sees
/// them as dead code. The struct stays ungated: it is a field of
/// [`RetentionTickResult`], which every build can serialize.
#[cfg(feature = "db")]
impl RateLimitBucketGcOutcome {
    /// A completed pass (real, or a `dry_run` preview).
    #[must_use]
    pub(super) fn collected(collected_by_family: BTreeMap<String, u64>, dry_run: bool) -> Self {
        Self {
            collected: collected_by_family.values().sum(),
            collected_by_family,
            dry_run,
            error: None,
        }
    }

    /// A pass that could not run on this shard.
    ///
    /// Takes `dry_run` from the config, the way `collected` already does.
    /// Issue #1316: `..Self::default()` alone leaves `dry_run` at `false`, so
    /// a failed dry-run preview would report as a failed REAL pass.
    #[must_use]
    pub(super) fn failed(error: String, dry_run: bool) -> Self {
        Self {
            error: Some(error),
            dry_run,
            ..Self::default()
        }
    }
}

/// The current overall status of the retention subsystem.
///
/// **Why does this exist?**
/// Aggregates the static configuration and the dynamic runtime state (per-shard results)
/// to provide a comprehensive snapshot of the retention process for diagnostic APIs.
#[derive(Debug, Clone, Serialize, Default)]
pub struct RetentionStatus {
    /// The active retention configuration.
    pub config: RetentionConfig,
    /// The latest execution results for each active shard.
    pub per_shard: Vec<RetentionTickResult>,
}

/// A thread-safe monitor for observing the background retention process.
///
/// The background job reports its results here. Admin APIs and telemetry read
/// the latest status without blocking or tearing.
#[derive(Debug, Clone)]
pub struct RetentionMonitor {
    pub(super) inner: Arc<Mutex<RetentionStatus>>,
    /// Count of full main-loop iterations completed.
    ///
    /// One iteration covers history retention, partition maintenance, the
    /// audit, schedule, summary and rate-limit-bucket GC passes, and the
    /// terminal-task janitor (issue #1811). This
    /// counter advances once, at the same point as the unconditional
    /// end-of-iteration liveness tick from issue #797.
    ///
    /// This counter is separate from that liveness tick's own counter,
    /// `crate::scanner_health::record_scanner_tick`. That counter advances
    /// more than once per iteration under partitioned layout. It advances
    /// once per shard inside `run_partition_maintenance_pass`, and again
    /// before the main loop even starts. Crossing a baseline on that
    /// counter proves only that some scanner tick happened somewhere. It
    /// does not prove the whole iteration, GC phases included, finished. A
    /// caller that needs that stronger guarantee must watch this counter
    /// instead.
    iterations_completed: Arc<AtomicU64>,
}

impl RetentionMonitor {
    /// Boots up a clean monitoring tracker that acts as the initial blank canvas before shards report results.
    #[must_use]
    pub fn new(config: RetentionConfig, shards: impl Iterator<Item = ShardId>) -> Self {
        let per_shard = shards
            .map(|shard| RetentionTickResult {
                shard: u16::try_from(shard.as_i32()).unwrap_or(0),
                ..RetentionTickResult::default()
            })
            .collect();
        Self {
            inner: Arc::new(Mutex::new(RetentionStatus { config, per_shard })),
            iterations_completed: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Returns the count of full main-loop iterations completed so far.
    /// See the `iterations_completed` field above for the exact guarantee.
    #[must_use]
    pub fn iterations_completed(&self) -> u64 {
        // Fully qualified: `diesel_async::RunQueryDsl::load` is in scope
        // and, resolved by receiver-type autoderef, wins over the inherent
        // `AtomicU64::load` on plain `.load(...)` syntax.
        AtomicU64::load(&self.iterations_completed, Ordering::Relaxed)
    }

    /// Marks one full main-loop iteration as finished. Call this once, at
    /// the same point as the unconditional end-of-iteration liveness tick.
    #[cfg(feature = "db")]
    pub(super) fn record_iteration_complete(&self) {
        AtomicU64::fetch_add(&self.iterations_completed, 1, Ordering::Relaxed);
    }

    /// Returns a copy of the current retention status.
    #[must_use]
    pub fn snapshot(&self) -> RetentionStatus {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Record this shard's partition-maintenance outcome (issue #958) without
    /// disturbing the history-retention counters already reported for the tick.
    ///
    /// Maintenance runs after the candidate loop. A cohort becomes droppable
    /// only once the loop has archived and deleted its executions. So it cannot
    /// ride along in the same `update`.
    #[cfg(feature = "db")]
    pub(super) fn update_partitions(
        &self,
        shard: ShardId,
        outcome: crate::partition::MaintenanceOutcome,
    ) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard
            .per_shard
            .iter_mut()
            .find(|x| x.shard == u16::try_from(shard.as_i32()).unwrap_or(0))
        {
            existing.partition_maintenance = Some(outcome);
        }
    }

    /// Clear this shard's partition-maintenance outcome (review finding on
    /// issue #1270 item 6).
    ///
    /// `update_partitions` only ever sets the field. A shard that reports a
    /// real outcome and later reverts to unpartitioned (`harvest partition
    /// disable`) would then keep showing its last outcome forever. Call
    /// this when the layout probe finds a shard unpartitioned, so the field
    /// returns to `None` instead of going stale.
    #[cfg(feature = "db")]
    pub(super) fn clear_partitions(&self, shard: ShardId) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard
            .per_shard
            .iter_mut()
            .find(|x| x.shard == u16::try_from(shard.as_i32()).unwrap_or(0))
        {
            existing.partition_maintenance = None;
        }
    }

    /// Record this shard's rate-limit bucket GC count (issue #1127) without
    /// disturbing the history-retention counters already reported this tick.
    ///
    /// A separate updater for the same reason as
    /// [`Self::update_partitions`]. The GC pass runs outside the
    /// history-retention phase gate: a deployment with no history horizon must
    /// still collect buckets. So it cannot ride along in the `update` of that
    /// phase.
    #[cfg(feature = "db")]
    pub(super) fn update_rate_limit_buckets(
        &self,
        shard: ShardId,
        outcome: RateLimitBucketGcOutcome,
    ) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard
            .per_shard
            .iter_mut()
            .find(|x| x.shard == u16::try_from(shard.as_i32()).unwrap_or(0))
        {
            existing.rate_limit_bucket_gc = Some(outcome);
        }
    }

    /// Record this shard's terminal-task janitor outcome (issue #1811).
    ///
    /// The janitor runs outside the history-retention phase, so its outcome
    /// cannot ride along in that phase's `update`.
    #[cfg(feature = "db")]
    pub(super) fn update_terminal_tasks(&self, shard: ShardId, outcome: TerminalTaskGcOutcome) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard
            .per_shard
            .iter_mut()
            .find(|x| x.shard == u16::try_from(shard.as_i32()).unwrap_or(0))
        {
            existing.terminal_task_gc = Some(outcome);
        }
    }

    #[cfg(feature = "db")]
    pub(super) fn update(&self, shard: ShardId, result: RetentionTickResult) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard
            .per_shard
            .iter_mut()
            .find(|x| x.shard == u16::try_from(shard.as_i32()).unwrap_or(0))
        {
            *existing = result;
        }
    }
}
