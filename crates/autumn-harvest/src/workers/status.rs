//! Worker lifecycle status, health classification and status transitions.

use crate::error::HarvestResult;
use crate::schema::harvest_workers;
use diesel::prelude::*;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use std::time::Duration;

/// Lifecycle status of a worker process.
///
/// **Why does this exist?**
/// Tracks whether a worker is actively picking up tasks, finishing its current tasks before
/// shutdown, or completely halted. This affects routing decisions by the scheduler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerStatus {
    /// The worker is actively polling queues and accepting new tasks.
    Active,
    /// The worker is finishing existing tasks but not accepting new ones.
    Draining,
    /// The worker has stopped polling completely.
    Stopped,
}

impl WorkerStatus {
    /// Converts the enum variant to its exact canonical string identifier used by the database API.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "Active",
            Self::Draining => "Draining",
            Self::Stopped => "Stopped",
        }
    }

    /// Parse a status string from an API request. An unknown string gives `None`.
    #[must_use]
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "Active" => Some(Self::Active),
            "Draining" => Some(Self::Draining),
            "Stopped" => Some(Self::Stopped),
            _ => None,
        }
    }
}

impl std::fmt::Display for WorkerStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

// ---------------------------------------------------------------------------
// WorkerHealth (derived from last_heartbeat_at)
// ---------------------------------------------------------------------------

/// Health classification derived from `last_heartbeat_at`.
///
/// **Why does this exist?**
/// Allows the scheduler to differentiate between workers that are currently
/// connected and functioning normally versus those that might have crashed
/// or disconnected silently.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerHealth {
    /// The worker has sent a heartbeat recently enough to be considered active.
    Healthy,
    /// The worker has not sent a heartbeat within the expected threshold.
    Stale,
}

impl WorkerHealth {
    /// Classify a worker as healthy or stale given the threshold.
    ///
    /// A worker is considered stale when it has not sent a heartbeat within
    /// `stale_threshold` (typically `2 × heartbeat_interval`).
    #[must_use]
    pub fn classify(last_heartbeat_at: Timestamp, stale_threshold: Duration) -> Self {
        // Negative durations arise from clock skew (worker host slightly ahead of
        // the API host). Treat them as zero elapsed time so a freshly-heartbeating
        // worker is never misclassified as stale.
        let elapsed =
            std::time::Duration::try_from(Timestamp::now().duration_since(last_heartbeat_at))
                .unwrap_or(Duration::ZERO);
        if elapsed > stale_threshold {
            Self::Stale
        } else {
            Self::Healthy
        }
    }
}

/// Transition a worker's lifecycle status.
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure.
pub async fn transition_status(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    status: WorkerStatus,
) -> HarvestResult<()> {
    diesel::update(harvest_workers::table.find(worker_id))
        .set(harvest_workers::status.eq(status.as_str()))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(())
}

/// Transition a worker row from `Active` to `Draining`, leaving rows that are
/// already `Draining` or `Stopped` untouched.
///
/// The heartbeat task uses it to repair shard rows that stay `Active` because
/// the drain fan-out missed the shard (partition or transient unavailability). The `Active`-only guard never reverts a row that a
/// concurrent path already advanced.
///
/// The same statement writes `drain_deadline` to `drain_deadline_at`. So the
/// deduplication layer (`dedup_workers_by_freshest`) sees the correct drain
/// window when this repaired row becomes the freshest snapshot (issue #522).
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure.
pub(super) async fn transition_active_to_draining(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    drain_deadline: Option<Timestamp>,
) -> HarvestResult<()> {
    diesel::update(
        harvest_workers::table
            .find(worker_id)
            .filter(harvest_workers::status.eq(WorkerStatus::Active.as_str())),
    )
    .set((
        harvest_workers::status.eq(WorkerStatus::Draining.as_str()),
        harvest_workers::drain_deadline_at.eq(drain_deadline.to_diesel()),
    ))
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;
    Ok(())
}
