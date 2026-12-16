//! The skip predicates of a retention candidate.

#[cfg(feature = "db")]
use jiff_diesel::ToDiesel;
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(feature = "db")]
use diesel::prelude::*;
#[cfg(feature = "db")]
use diesel::sql_types::{BigInt, Text, Timestamptz, Uuid as SqlUuid};
#[cfg(feature = "db")]
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

#[cfg(feature = "db")]
use crate::cached_stmt::CachePreparedDsl as _;
#[cfg(feature = "db")]
use crate::error::{HarvestResult, database_error};
#[cfg(feature = "db")]
use crate::schema::harvest_workflow_executions;
#[cfg(feature = "db")]
use crate::schema::{harvest_signals, harvest_task_queue, harvest_timers};

use super::candidate::active_child_count_sql;
use super::candidate::chain_link_count_sql;
use super::scan::CandidateExecution;
use super::scan::RetentionScanCursor;
use super::scan::ShardTickOutcome;

/// Common bookkeeping for a "routine skip" of a retention candidate (issue
/// #737).
///
/// It releases the retention lease of the candidate, so a later tick can
/// revisit it. It advances the scan cursor when the tick has not already
/// failed. It drops the id from the active set of the lease guard. Every
/// non-deleting, non-failing per-candidate decision uses it: never-delete
/// type, not-old-enough for its type, and the pre-existing dependency-based
/// `should_skip_candidate`. It must NOT freeze the cursor and must NOT set
/// `has_failed`.
#[cfg(feature = "db")]
pub(super) async fn routine_skip_candidate(
    conn: &mut diesel_async::AsyncPgConnection,
    candidate_id: uuid::Uuid,
    candidate_cursor: RetentionScanCursor,
    has_failed: bool,
    outcome: &mut ShardTickOutcome,
    active_ids: &Arc<Mutex<Vec<uuid::Uuid>>>,
) -> HarvestResult<()> {
    // Release its lease immediately so it can be picked up on subsequent ticks.
    diesel::update(
        harvest_workflow_executions::table.filter(harvest_workflow_executions::id.eq(candidate_id)),
    )
    .set(harvest_workflow_executions::sticky_worker_id.eq::<Option<String>>(None))
    .execute(conn)
    .await
    .map_err(database_error)?;

    if !has_failed {
        outcome.next_cursor = Some(candidate_cursor);
    }

    release_active_id(active_ids, candidate_id);
    Ok(())
}

/// Removes `id` from the tick's lease list.
///
/// A poisoned lock still holds a valid list, so the call recovers it.
#[cfg(feature = "db")]
pub(super) fn release_active_id(active_ids: &Mutex<Vec<uuid::Uuid>>, id: uuid::Uuid) {
    let mut ids = active_ids.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(pos) = ids.iter().position(|&x| x == id) {
        ids.swap_remove(pos);
    }
}

#[cfg(feature = "db")]
pub(super) async fn should_skip_candidate(
    conn: &mut diesel_async::AsyncPgConnection,
    candidate: &CandidateExecution,
    cutoff: Timestamp,
) -> HarvestResult<bool> {
    // The candidate loop runs these probes once per candidate. Each text is
    // constant, so each stays prepared and keeps one plan.
    let active_parent_ref_count = diesel::sql_query(active_child_count_sql())
        .bind::<SqlUuid, _>(candidate.id)
        .cache_prepared()
        .get_result::<CountRow>(conn)
        .await
        .map_err(database_error)?
        .count;

    if active_parent_ref_count > 0 {
        return Ok(true);
    }

    // An open recorded fork reads its fork lineage (issue #2122).
    let exec_id = crate::types::ExecutionId::from_uuid(candidate.id);
    if crate::fork::is_pinned_by_recorded_fork(conn, exec_id).await? {
        return Ok(true);
    }

    let inflight_task_count = harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(candidate.id)))
        .filter(crate::row_guard::row_guard(
            harvest_task_queue::state.eq_any(["PENDING", "RUNNING"]),
        ))
        .count()
        .get_result::<i64>(conn)
        .await
        .map_err(database_error)?;
    if inflight_task_count > 0 {
        return Ok(true);
    }

    let pending_signal_count = harvest_signals::table
        .filter(harvest_signals::workflow_exec_id.eq(candidate.id))
        .filter(diesel::dsl::not(harvest_signals::consumed))
        .count()
        .get_result::<i64>(conn)
        .await
        .map_err(database_error)?;
    if pending_signal_count > 0 {
        return Ok(true);
    }

    let pending_timer_count = harvest_timers::table
        .filter(harvest_timers::workflow_exec_id.eq(candidate.id))
        .filter(harvest_timers::fired.eq(false))
        .count()
        .get_result::<i64>(conn)
        .await
        .map_err(database_error)?;
    if pending_timer_count > 0 {
        return Ok(true);
    }

    let chain_link_count = diesel::sql_query(chain_link_count_sql())
        .bind::<Text, _>(&candidate.workflow_name)
        .bind::<Text, _>(&candidate.workflow_id)
        .bind::<SqlUuid, _>(candidate.id)
        .bind::<Timestamptz, _>(cutoff.to_diesel())
        .cache_prepared()
        .get_result::<CountRow>(conn)
        .await
        .map_err(database_error)?
        .count;

    Ok(chain_link_count > 0)
}

#[cfg(feature = "db")]
#[derive(QueryableByName)]
struct CountRow {
    #[diesel(sql_type = BigInt)]
    count: i64,
}
