//! Concurrency, debounce and start throttle status routes.

use super::db_access::acquire_conn;
use super::errors::map_error;
use super::state::HarvestApiState;
use autumn_harvest::queue::{self, ConcurrencyKeyStats};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::{Extension, Json};

pub(super) async fn concurrency_status(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Vec<ConcurrencyKeyStats>>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let pool = api_state.storage_pool().map_err(map_error)?;

    // Keyed by (concurrency_key, task_type) — same granularity as the claim
    // query — so workflow and activity caps for the same key are not collapsed.
    let mut merged: std::collections::HashMap<(String, String), ConcurrencyKeyStats> =
        std::collections::HashMap::new();

    // The stored limit overrides. The read takes the table, not the cache, so this view never shows
    // a stale override.
    let overrides = {
        let mut conn = acquire_conn(pool.default_pool()).await?;
        concurrency_overrides(
            autumn_harvest::run_defaults::load_run_default_overrides(&mut conn)
                .await
                .map_err(map_error)?,
        )
    };

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let stats = queue::concurrency_key_stats(&mut conn, &runtime.queues)
            .await
            .map_err(map_error)?;
        for stat in stats {
            let merge_key = (stat.key.clone(), stat.task_type.clone());
            let entry = merged
                .entry(merge_key)
                .or_insert_with(|| ConcurrencyKeyStats {
                    key: stat.key.clone(),
                    task_type: stat.task_type.clone(),
                    max_concurrent: stat.max_concurrent,
                    in_flight: 0,
                    pending: 0,
                    workflows: Vec::new(),
                });
            // Take the highest cap seen across shards, matching what
            // concurrency_key_stats() does within a shard (MAX(concurrency_cap)).
            entry.max_concurrent = entry.max_concurrent.max(stat.max_concurrent);
            entry.in_flight += stat.in_flight;
            entry.pending += stat.pending;
        }

        // Attribute each key to the workflow type(s) on it, so the declared overflow strategy is
        // visible next to the live counters. Resolved against the registry here rather than in the
        // core stats query: the worker's sampler has no registry and must not pay for the join.
        let attributions = queue::concurrency_key_workflows(&mut conn, &runtime.queues)
            .await
            .map_err(map_error)?;
        for attribution in attributions {
            let Some(entry) =
                merged.get_mut(&(attribution.key.clone(), attribution.task_type.clone()))
            else {
                // A row that appeared between the two reads; the next poll
                // picks it up. Never fabricate a stats row from an attribution.
                continue;
            };
            if entry
                .workflows
                .iter()
                .any(|w| w.workflow_name == attribution.workflow_name)
            {
                continue;
            }
            let code = runtime
                .registry
                .workflows
                .get(&attribution.workflow_name)
                .and_then(|info| info.concurrency);
            let declared = code.map_or_else(
                autumn_harvest::concurrency::ConcurrencyOnConflict::default,
                |policy| policy.on_conflict,
            );
            // Activity concurrency groups always defer.
            let on_conflict = effective_admin_on_conflict(&attribution.task_type, declared);
            let override_limit = overrides.get(&attribution.workflow_name).copied();
            let limits = admin_concurrency_limits(&attribution.task_type, code, override_limit);
            entry.workflows.push(queue::ConcurrencyWorkflowStrategy {
                workflow_name: attribution.workflow_name,
                on_conflict,
                limits,
            });
        }
    }

    let mut result: Vec<ConcurrencyKeyStats> = merged.into_values().collect();
    for entry in &mut result {
        entry
            .workflows
            .sort_by(|a, b| a.workflow_name.cmp(&b.workflow_name));
    }
    result.sort_by(|a, b| a.key.cmp(&b.key).then(a.task_type.cmp(&b.task_type)));
    Ok(Json(result))
}

/// The stored concurrency limit overrides, by workflow name.
///
/// Both backends read the overrides of `GET /admin/concurrency` with this
/// step. A row with no limit override is absent.
pub fn concurrency_overrides(
    rows: Vec<autumn_harvest::run_defaults::RunDefaultOverride>,
) -> std::collections::HashMap<String, u32> {
    rows.into_iter()
        .filter_map(|o| Some((o.workflow_name, o.fields.concurrency_limit?)))
        .collect()
}

/// The limits to report for one workflow type of an `/admin/concurrency` row.
///
/// Only a `workflow` group reports them, because the workflow limit caps only
/// workflow tasks. A type with no code policy reports none. The effective
/// limit follows the same rule as a start.
pub fn admin_concurrency_limits(
    task_type: &str,
    code: Option<autumn_harvest::concurrency::ConcurrencyPolicy>,
    override_limit: Option<u32>,
) -> Option<queue::ConcurrencyLimitView> {
    if task_type != "workflow" {
        return None;
    }
    let code = code?;
    let fields = autumn_harvest::run_defaults::RunDefaultFields {
        concurrency_limit: override_limit,
        ..autumn_harvest::run_defaults::RunDefaultFields::default()
    };
    let effective = fields.apply_concurrency(Some(code))?;
    Some(queue::ConcurrencyLimitView {
        code_limit: code.limit,
        override_limit,
        effective_limit: effective.limit,
    })
}

/// Effective `on_conflict` to report for one `/admin/concurrency` row.
///
/// Latest-wins is a **workflow-start admission control**. The supersede runs inside
/// `start_or_load_workflow_execution_collect` and sheds workflow *executions*. An activity task can
/// carry a `concurrency_key` too. But it is gated purely at claim time and always defers. Nothing
/// sheds an in-flight activity for a newcomer.
///
/// So a `task_type = "activity"` row reports `Defer` even when its owning
/// workflow declares `cancel_running`. Reporting the workflow's strategy there
/// would advertise behaviour that the engine does not enforce for that group.
/// Only a `task_type = "workflow"` row reports the declared policy.
pub fn effective_admin_on_conflict(
    task_type: &str,
    declared: autumn_harvest::concurrency::ConcurrencyOnConflict,
) -> autumn_harvest::concurrency::ConcurrencyOnConflict {
    if task_type == "workflow" {
        declared
    } else {
        autumn_harvest::concurrency::ConcurrencyOnConflict::Defer
    }
}

pub(super) async fn debounce_status(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Vec<autumn_harvest::debounce::PendingDebounceRecord>>, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;

    let mut all_records: Vec<autumn_harvest::debounce::PendingDebounceRecord> = Vec::new();

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let records = autumn_harvest::debounce::list_pending_debounce(&mut conn)
            .await
            .map_err(map_error)?;
        all_records.extend(records);
    }

    // Sort by workflow_name, then debounce_key for deterministic operator view.
    all_records.sort_by(|a, b| {
        a.workflow_name
            .cmp(&b.workflow_name)
            .then(a.debounce_key.cmp(&b.debounce_key))
    });

    Ok(Json(all_records))
}

/// `GET /admin/start-throttle` — per-`(workflow, throttle_key)` deferred-start backlog.
///
/// An operator can confirm a throttle is active and watch the backlog drain.
/// Cross-shard: concatenates the per-key rows of each shard and does not sum
/// them. A key's backlog on shard A and shard B stays two entries, each with
/// its own `shard_id`.
pub(super) async fn start_throttle_status(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Vec<autumn_harvest::throttle::ThrottleBacklogEntry>>, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;

    let mut all: Vec<autumn_harvest::throttle::ThrottleBacklogEntry> = Vec::new();
    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let rows = autumn_harvest::throttle::throttle_backlog_by_key(&mut conn)
            .await
            .map_err(map_error)?;
        all.extend(rows);
    }

    // Descending by backlog size, then a stable key order for a deterministic view.
    all.sort_by(|a, b| {
        b.deferred_count
            .cmp(&a.deferred_count)
            .then(a.workflow_name.cmp(&b.workflow_name))
            .then(a.throttle_key.cmp(&b.throttle_key))
    });

    Ok(Json(all))
}
