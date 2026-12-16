//! The summary and trigger-fire GC and the summary list read.

#[cfg(feature = "db")]
use jiff_diesel::ToDiesel;
#[cfg(feature = "db")]
use std::collections::BTreeMap;
#[cfg(feature = "db")]
use std::time::Duration;

#[cfg(feature = "db")]
use diesel::prelude::*;
#[cfg(feature = "db")]
use diesel::sql_types::{BigInt, Text, Timestamptz, Uuid as SqlUuid};
#[cfg(feature = "db")]
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

#[cfg(feature = "db")]
use crate::error::{HarvestResult, database_error};
#[cfg(feature = "db")]
use crate::schema::harvest_execution_summaries;

/// Garbage-collect execution summaries older than the summary horizon (issue
/// #752), returning per-workflow-type deleted counts.
///
/// Selection is by `completed_at < now - summary_age` (deterministic;
/// *not* `summarized_at`), so the summary tier's own horizon anchors on the
/// original run window exactly like history retention. Batched to bound the
/// transaction size; deletes only (a `dry_run` tick simulates by counting).
/// Shard-local: `conn` is already routed to the summary's own shard.
#[cfg(feature = "db")]
pub(super) async fn purge_expired_summaries(
    conn: &mut diesel_async::AsyncPgConnection,
    _shard: u16,
    summary_age: Duration,
    batch_size: usize,
    dry_run: bool,
    now: Timestamp,
) -> HarvestResult<BTreeMap<String, u64>> {
    #[derive(QueryableByName)]
    struct NameRow {
        #[diesel(sql_type = Text)]
        workflow_name: String,
    }

    // Issue #1317 review, P1 follow-up. A summary demoted from a row that
    // was EVER a shard-rebalance migration target
    // (`migrated_from_shards` non-empty) is excluded from this horizon's
    // DELETE entirely.
    //
    // It can still be the only surviving evidence a source shard's
    // un-reconciled `MIGRATED` seal needs to resolve
    // (`live_copy_is_terminal`). Hard-deleting it past an operator's
    // configured horizon reopens the exact "seal blocked forever" gap the
    // retention fix above exists to close. This mirrors the codebase's
    // existing rule for the row itself: retention already never
    // hard-deletes a `MIGRATED` seal row outright, for the identical
    // reason.
    const NOT_A_MIGRATION_TARGET: &str =
        "(migrated_from_shards IS NULL OR jsonb_array_length(migrated_from_shards) = 0)";

    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    let Some(cutoff) = jiff::SignedDuration::try_from(summary_age)
        .ok()
        .and_then(|age| now.checked_sub(age).ok())
    else {
        // Unrepresentable cutoff (unreachable for validated horizons, bounded
        // by MAX_MAX_AGE ≪ the range of a jiff timestamp). Fail safe toward
        // RETAINING: GC nothing this tick. A zero cutoff would delete everything.
        return Ok(counts);
    };
    let batch = i64::try_from(batch_size).unwrap_or(i64::MAX).max(1);

    if dry_run {
        let rows = diesel::sql_query(format!(
            "SELECT workflow_name FROM harvest_execution_summaries \
              WHERE completed_at < $1 AND {NOT_A_MIGRATION_TARGET}"
        ))
        .bind::<Timestamptz, _>(cutoff.to_diesel())
        .load::<NameRow>(conn)
        .await
        .map_err(database_error)?;
        for r in rows {
            *counts.entry(r.workflow_name).or_insert(0) += 1;
        }
        return Ok(counts);
    }

    loop {
        let rows = diesel::sql_query(format!(
            "DELETE FROM harvest_execution_summaries
             WHERE execution_id IN (
                 SELECT execution_id FROM harvest_execution_summaries
                 WHERE completed_at < $1 AND {NOT_A_MIGRATION_TARGET}
                 ORDER BY completed_at ASC, execution_id ASC
                 LIMIT $2
             )
             RETURNING workflow_name"
        ))
        .bind::<Timestamptz, _>(cutoff.to_diesel())
        .bind::<BigInt, _>(batch)
        .load::<NameRow>(conn)
        .await
        .map_err(database_error)?;
        let n = rows.len();
        for r in rows {
            *counts.entry(r.workflow_name).or_insert(0) += 1;
        }
        // Terminate when a batch came back short OR empty. Compare against the
        // EFFECTIVE limit `batch` (clamped `.max(1)`), not the raw `batch_size`.
        // A `batch_size` of 0 makes the LIMIT 1, and `n < 0` is impossible. So
        // the loop needs the `n == 0` early break, or it spins forever.
        if n == 0 || i64::try_from(n).unwrap_or(i64::MAX) < batch {
            break;
        }
    }

    // Issue #1317 review, P1 follow-up to the exemption above. Excluding a
    // migration-target summary from the DELETE protects the minimal
    // reconciliation evidence. It also protects that row's OPT-IN payload
    // fields (`result`/`error`/`search_attrs`) forever whenever a
    // `SummaryPolicy` captures them. That silently turns a finite,
    // operator-configured summary horizon into unbounded payload retention
    // for any execution a shard rebalance ever touched.
    //
    // Past the SAME cutoff, strip the payload fields on those rows instead
    // of leaving them untouched. `state`/`workflow_name`/`workflow_id`/
    // `migrated_from_shards`/timestamps stay, matching the exact shape
    // `retention.rs`'s own fallback-summary write already produces when
    // summary retention is disabled outright. `live_copy_is_terminal` reads
    // only those columns, never the payload ones, so reconciliation is
    // unaffected.
    loop {
        let n = diesel::sql_query(
            "UPDATE harvest_execution_summaries
             SET result = NULL, error = NULL, search_attrs = NULL
             WHERE execution_id IN (
                 SELECT execution_id FROM harvest_execution_summaries
                 WHERE completed_at < $1
                   AND NOT (migrated_from_shards IS NULL OR jsonb_array_length(migrated_from_shards) = 0)
                   AND (result IS NOT NULL OR error IS NOT NULL OR search_attrs IS NOT NULL)
                 ORDER BY completed_at ASC, execution_id ASC
                 LIMIT $2
             )",
        )
        .bind::<Timestamptz, _>(cutoff.to_diesel())
        .bind::<BigInt, _>(batch)
        .execute(conn)
        .await
        .map_err(database_error)?;
        if n == 0 || i64::try_from(n).unwrap_or(i64::MAX) < batch {
            break;
        }
    }
    Ok(counts)
}

/// Delete completion-trigger fire rows older than the summary horizon (issue
/// #1676). Returns the number of rows deleted.
///
/// `backup verify` proves a delivered fire by finding its target in
/// `harvest_execution_summaries`. That row expires at `summary_age`. An old
/// fire row with no summary makes verify use a timestamp guess. The guess can
/// report a false loss. Deleting the fire row at the same horizon removes it
/// from the verify scan.
///
/// The engine writes the fire row before its target completes. So `fired_at`
/// is normally not later than the target's `completed_at`, and the fire
/// expires no later than the target's summary. Clock skew between shards can
/// keep a fire a little longer. That error keeps data and never loses it.
///
/// A fire stays in two cases. First, its outbox row still exists: the relay
/// has not delivered it. Second, its source execution row still exists: the
/// fire row prevents a second fire for that run.
///
/// Shard-local: fires live on the source execution's shard.
#[cfg(feature = "db")]
pub(super) async fn purge_expired_trigger_fires(
    conn: &mut diesel_async::AsyncPgConnection,
    summary_age: Duration,
    batch_size: usize,
    now: Timestamp,
) -> HarvestResult<u64> {
    // An unrepresentable cutoff deletes nothing, like `purge_expired_summaries`.
    let Some(cutoff) = jiff::SignedDuration::try_from(summary_age)
        .ok()
        .and_then(|age| now.checked_sub(age).ok())
    else {
        return Ok(0);
    };
    let batch = i64::try_from(batch_size).unwrap_or(i64::MAX).max(1);

    let mut total: u64 = 0;
    loop {
        let n = diesel::sql_query(
            "DELETE FROM harvest_completion_trigger_fires
             WHERE (source_exec_id, trigger_id) IN (
                 SELECT f.source_exec_id, f.trigger_id
                 FROM harvest_completion_trigger_fires f
                 WHERE f.fired_at < $1
                   AND NOT EXISTS (
                       SELECT 1 FROM harvest_completion_trigger_outbox o
                       WHERE o.source_exec_id = f.source_exec_id
                         AND o.trigger_id = f.trigger_id)
                   AND NOT EXISTS (
                       SELECT 1 FROM harvest_workflow_executions e
                       WHERE e.id = f.source_exec_id)
                 ORDER BY f.fired_at ASC, f.source_exec_id ASC, f.trigger_id ASC
                 LIMIT $2
             )",
        )
        .bind::<Timestamptz, _>(cutoff.to_diesel())
        .bind::<BigInt, _>(batch)
        .execute(conn)
        .await
        .map_err(database_error)?;
        total += n as u64;
        // A short or empty batch ends the loop. An empty batch must end it
        // even when `batch` is 1, or the loop never stops.
        if n == 0 || i64::try_from(n).unwrap_or(i64::MAX) < batch {
            break;
        }
    }
    Ok(total)
}

/// Filter set for the read-only execution-summary list query (issue #752).
///
/// Mirrors the `GET /workflows` filter vocabulary against the summary tier:
/// `workflow_name`/`workflow_id`/`state`/completed-time-range/search-attr
/// containment, plus a keyset `cursor` over `(completed_at, execution_id)`.
/// Every field is optional; an all-default query returns the newest summaries.
#[derive(Debug, Clone, Default)]
pub struct SummaryQuery {
    /// Exact-match `workflow_name` filter.
    pub workflow_name: Option<String>,
    /// Exact-match `workflow_id` filter.
    pub workflow_id: Option<String>,
    /// Terminal-state filter (`ANY` of the listed states).
    pub states: Vec<String>,
    /// Only summaries whose `completed_at` is at/after this instant.
    pub completed_after: Option<Timestamp>,
    /// Only summaries whose `completed_at` is at/before this instant.
    pub completed_before: Option<Timestamp>,
    /// JSONB containment (`@>`) predicates over `search_attrs`; combined with
    /// `AND`.
    pub search_attrs: Vec<serde_json::Value>,
    /// Keyset cursor `(completed_at, execution_id)` — under the default
    /// descending order, return only rows strictly *older* than this pair; under
    /// ascending order (`ascending = true`), only rows strictly *newer*.
    pub cursor: Option<(Timestamp, uuid::Uuid)>,
    /// Sort direction (issue #752, AC4 parity with `GET /workflows`). `false`
    /// (the default) is `(completed_at DESC, execution_id DESC)`; `true` is the
    /// ascending order. Threaded through both the `ORDER BY` and the keyset
    /// cursor comparison so a paginated `order=asc` walk is consistent.
    pub ascending: bool,
}

/// List execution summaries matching `query`, newest-first, up to `limit` rows
/// (issue #752).
///
/// Ordered by `(completed_at DESC, execution_id DESC)` for a total, stable
/// keyset order; the caller over-fetches `limit + 1` to detect a further page.
/// Shard-local: `conn` is already routed to a single shard, and the cross-shard
/// merge happens in the management layer.
///
/// # Errors
///
/// [`HarvestError::Database`](crate::error::HarvestError::Database) on any persistence failure.
#[cfg(feature = "db")]
pub async fn list_execution_summaries(
    conn: &mut diesel_async::AsyncPgConnection,
    query: &SummaryQuery,
    limit: i64,
) -> HarvestResult<Vec<crate::models::ExecutionSummary>> {
    use diesel::dsl::sql;
    use diesel::sql_types::{Bool, Jsonb};

    let mut q = harvest_execution_summaries::table.into_boxed();
    q = if query.ascending {
        q.order(harvest_execution_summaries::completed_at.asc())
            .then_order_by(harvest_execution_summaries::execution_id.asc())
    } else {
        q.order(harvest_execution_summaries::completed_at.desc())
            .then_order_by(harvest_execution_summaries::execution_id.desc())
    };
    q = q.limit(limit.max(0));

    if let Some(cursor) = &query.cursor {
        let (ts, id) = (cursor.0, cursor.1);
        // Row-value keyset comparison: `>` walks forward under ascending order,
        // `<` under descending — matching the `GET /workflows` contract.
        q = if query.ascending {
            q.filter(
                sql::<Bool>(
                    "(harvest_execution_summaries.completed_at, \
                     harvest_execution_summaries.execution_id) > (",
                )
                .bind::<Timestamptz, _>(ts.to_diesel())
                .sql(", ")
                .bind::<SqlUuid, _>(id)
                .sql(")"),
            )
        } else {
            q.filter(
                sql::<Bool>(
                    "(harvest_execution_summaries.completed_at, \
                     harvest_execution_summaries.execution_id) < (",
                )
                .bind::<Timestamptz, _>(ts.to_diesel())
                .sql(", ")
                .bind::<SqlUuid, _>(id)
                .sql(")"),
            )
        };
    }
    if !query.states.is_empty() {
        q = q.filter(harvest_execution_summaries::state.eq_any(query.states.clone()));
    }
    if let Some(name) = &query.workflow_name {
        q = q.filter(harvest_execution_summaries::workflow_name.eq(name.clone()));
    }
    if let Some(wid) = &query.workflow_id {
        q = q.filter(harvest_execution_summaries::workflow_id.eq(wid.clone()));
    }
    if let Some(after) = query.completed_after {
        q = q.filter(harvest_execution_summaries::completed_at.ge(after.to_diesel()));
    }
    if let Some(before) = query.completed_before {
        q = q.filter(harvest_execution_summaries::completed_at.le(before.to_diesel()));
    }
    for attr in &query.search_attrs {
        q = q.filter(sql::<Bool>("search_attrs @> ").bind::<Jsonb, _>(attr.clone()));
    }

    q.select(crate::models::ExecutionSummary::as_select())
        .load(conn)
        .await
        .map_err(database_error)
}
