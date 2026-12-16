//! Fleet list filters and the shard-membership predicate.

use super::fleet::WorkerRow;
use super::status::{WorkerHealth, WorkerStatus};

/// Filters for `list_workers` queries from the management API.
///
/// **Why does this exist?**
/// Provides structured search criteria when requesting lists of workers from the database,
/// allowing operators to filter by queue, shard, or current health status.
#[derive(Debug, Default, Clone)]
pub struct WorkerFilters {
    /// Filter workers that are polling this specific queue.
    pub queue: Option<String>,
    /// Filter workers that are assigned to this shard.
    pub shard_id: Option<i32>,
    /// Filter workers by their current lifecycle status (e.g., "Active").
    pub status: Option<String>,
    /// Filter workers by their derived health classification.
    pub health: Option<WorkerHealth>,
    /// The maximum number of workers to return in the result set.
    pub limit: i64,
    /// Filter workers by build ID (issue #171).
    pub build_id: Option<String>,
    /// Filter workers by deployment name (issue #171).
    pub deployment_name: Option<String>,
}

impl WorkerFilters {
    /// Protects the API layer against runaway unbounded queries by setting a safe baseline limit.
    pub const DEFAULT_LIMIT: i64 = 100;
    /// Prevent abusive or excessively large requests from crashing the database worker.
    pub const MAX_LIMIT: i64 = 500;

    /// Initializes a blank query filter that inherits the safe system baseline `DEFAULT_LIMIT`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            limit: Self::DEFAULT_LIMIT,
            ..Default::default()
        }
    }
}

/// Parse management API query parameters into `WorkerFilters`.
///
/// Accepts `queue=`, `shard_id=`, `status=`, `health=` and `limit=` keys.
/// Unknown keys are silently ignored for forward compatibility.
///
/// # Errors
///
/// Returns a descriptive error string when:
/// - `status` is not one of `Active`, `Draining`, or `Stopped`
/// - `health` is not one of `healthy` or `stale`
/// - `shard_id` is not a valid i32
/// - `limit` is not a valid positive integer
pub fn parse_worker_filters(pairs: &[(String, String)]) -> Result<WorkerFilters, String> {
    let mut filters = WorkerFilters::new();
    let mut limit_raw: Option<i64> = None;

    for (key, value) in pairs {
        match key.as_str() {
            "queue" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.queue = Some(trimmed.to_string());
                }
            }
            "shard_id" => {
                let parsed = value
                    .trim()
                    .parse::<i32>()
                    .map_err(|_| format!("invalid shard_id '{value}'; expected integer"))?;
                filters.shard_id = Some(parsed);
            }
            "status" => {
                let trimmed = value.trim();
                if WorkerStatus::from_str(trimmed).is_none() {
                    return Err(format!(
                        "unknown status '{trimmed}'; expected one of Active, Draining, Stopped"
                    ));
                }
                filters.status = Some(trimmed.to_string());
            }
            "health" => {
                let trimmed = value.trim();
                filters.health = Some(match trimmed {
                    "healthy" => WorkerHealth::Healthy,
                    "stale" => WorkerHealth::Stale,
                    other => {
                        return Err(format!(
                            "unknown health '{other}'; expected one of healthy, stale"
                        ));
                    }
                });
            }
            "limit" => {
                let parsed = value
                    .trim()
                    .parse::<i64>()
                    .map_err(|_| format!("invalid limit '{value}'; expected integer"))?;
                limit_raw = Some(parsed);
            }
            "build_id" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.build_id = Some(trimmed.to_string());
                }
            }
            "deployment_name" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.deployment_name = Some(trimmed.to_string());
                }
            }
            _ => {}
        }
    }

    filters.limit = limit_raw
        .unwrap_or(WorkerFilters::DEFAULT_LIMIT)
        .clamp(1, WorkerFilters::MAX_LIMIT);
    Ok(filters)
}

/// Does a worker advertising `assignments` cover `shard_id`?
///
/// **The canonical shard-membership predicate for the whole workspace.** It
/// lives in core, not beside its first plugin caller. `autumn-harvest` itself
/// has consumers, such as `apply_worker_filters` below, that cannot reach into
/// `autumn-harvest-plugin`. Every independent re-implementation of this rule
/// has so far drifted.
///
/// The rule: an **empty** assignment array means *"covers whatever shard the
/// row was read from"*, not *"covers nothing"*. A worker registers an empty
/// array in two situations that are both legitimate coverage:
///
/// * it is a legacy row written before per-shard assignments existed, and
/// * since issue #961 it is a worker with **no sharded pool**. It has no shard
///   identity to advertise. So the empty list stays, and no `0` is fabricated
///   that the process never established.
///
/// Hardcoding `shard_id == 0` instead would falsely report such a worker
/// uncovered on a non-zero-numbered single shard, since [`ShardRouter`] accepts
/// an arbitrary default shard.
///
/// A non-array value (malformed row) covers nothing — it is not a legacy shape,
/// it is corrupt.
///
/// [`ShardRouter`]: crate::shard::ShardRouter
///
/// This is the single-shard convenience form. It assumes the row was read
/// from the exact shard being asked about. That holds for every consumer
/// that queries one shard's own connection (fleet health's `by_shard`, queue
/// coverage, preflight). A cross-shard fan-out can read a row from one shard
/// while it evaluates coverage for a *different* requested shard. That
/// fan-out must use [`shard_assignments_cover_from_source`] instead. Issue
/// #1213 was a call site (`GET /workers?shard_id=`) that used this form
/// across a fan-out. It let an empty-array row registered on shard A falsely
/// cover a request for shard B.
#[must_use]
pub fn shard_assignments_cover(assignments: &serde_json::Value, shard_id: i32) -> bool {
    shard_assignments_cover_from_source(assignments, shard_id, shard_id)
}

/// Does a worker advertising `assignments`, read from `source_shard_id`,
/// cover a caller's `requested_shard_id`?
///
/// The empty-array auto/legacy shape (see [`shard_assignments_cover`]) means
/// "covers whatever shard the row was read from", so it covers the request
/// only when `source_shard_id == requested_shard_id`. A non-empty list is the
/// worker's own explicit claim. It is evaluated by membership against
/// `requested_shard_id` regardless of `source_shard_id`. A multi-shard
/// worker's row is replicated identically into every shard it is assigned to.
/// So the shard that the row happened to be read from does not change what it
/// claims (issue #1213).
#[must_use]
pub fn shard_assignments_cover_from_source(
    assignments: &serde_json::Value,
    source_shard_id: i32,
    requested_shard_id: i32,
) -> bool {
    assignments.as_array().is_some_and(|shards| {
        if shards.is_empty() {
            source_shard_id == requested_shard_id
        } else {
            shards
                .iter()
                .any(|value| value.as_i64() == Some(i64::from(requested_shard_id)))
        }
    })
}

/// Apply queue, shard, health, and limit filters to an already-loaded worker list.
///
/// The limit applies **after** the in-process `retain` passes. A SQL-level page
/// size could otherwise exclude matching rows beyond the first N rows of the
/// unfiltered table.
pub(super) fn apply_worker_filters(
    mut results: Vec<WorkerRow>,
    filters: &WorkerFilters,
) -> Vec<WorkerRow> {
    if let Some(ref queue) = filters.queue {
        results.retain(|r| {
            r.worker
                .queues
                .as_array()
                .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(queue.as_str())))
        });
    }
    if let Some(shard_val) = filters.shard_id {
        // Issue #1150 / #961: use the canonical predicate. A worker with the
        // empty (auto / legacy) assignment shape then stays in
        // `GET /workers?shard_id=N`. Shard health, queue coverage and preflight
        // all report it as covering that shard.
        results.retain(|r| shard_assignments_cover(&r.worker.shard_assignments, shard_val));
    }
    if let Some(health_filter) = filters.health {
        results.retain(|r| r.health == health_filter);
    }
    if let Some(ref build_id) = filters.build_id {
        results.retain(|r| &r.worker.build_id == build_id);
    }
    if let Some(ref deployment_name) = filters.deployment_name {
        results.retain(|r| r.worker.deployment_name.as_deref() == Some(deployment_name.as_str()));
    }
    results.truncate(usize::try_from(filters.limit).unwrap_or(usize::MAX));
    results
}
