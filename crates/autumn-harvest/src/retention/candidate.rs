//! The candidate scan SQL, the hold reads and the candidate delete.

#[cfg(feature = "db")]
use crate::schema::harvest_workflow_executions_ext;

#[cfg(feature = "db")]
use diesel::prelude::*;
#[cfg(feature = "db")]
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

#[cfg(feature = "db")]
use crate::cached_stmt::CachePreparedDsl as _;
#[cfg(feature = "db")]
use crate::error::{HarvestError, HarvestResult, database_error};
#[cfg(feature = "db")]
use crate::models::NewExecutionSummary;
#[cfg(feature = "db")]
use crate::schema::harvest_workflow_executions;
#[cfg(feature = "db")]
use crate::schema::{
    harvest_completion_deliveries, harvest_dead_letters, harvest_execution_summaries,
};
use crate::types::ShardId;

use super::legal_hold::legal_hold_active;
use super::summary::SummaryPolicy;
use super::summary::cap_error_text;
use super::summary::cap_result_payload;

/// Outcome of a candidate-deletion attempt (issue #747).
///
/// A hold can commit AFTER candidate selection but before this delete
/// transaction. It must be honored. So the first statement of the delete tx
/// re-checks the legal-hold columns under a row lock. An active hold aborts
/// the delete.
#[cfg(feature = "db")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CandidateDeleteOutcome {
    /// The execution (and its dependent rows) were deleted. `summarized` is
    /// `true` when the same transaction wrote a `harvest_execution_summaries`
    /// row (issue #752). It is `false` when summary retention is disabled, or
    /// the row was already summarized (idempotent ON CONFLICT no-op).
    Deleted { summarized: bool },
    /// An active legal hold was found under the delete-tx row lock. The delete
    /// was aborted, and NOTHING was touched: no `payload_refs`, no blobs, no
    /// execution row, no summary. The caller treats this like a routine skip.
    SkippedHeld,
    /// A shard-rebalance staging vacate was found in flight under the
    /// delete-tx row lock (`staging_vacated_state` set). The delete was
    /// aborted and NOTHING was touched, for the same reason as
    /// [`Self::SkippedHeld`] (issue #1317 review, P1).
    SkippedStaging,
    /// The row is no longer in a retention candidate state under the
    /// delete-tx row lock. A DLQ redrive reopened it after the candidate
    /// scan. The delete was aborted and NOTHING was touched, for the same
    /// reason as [`Self::SkippedHeld`].
    SkippedNotTerminal,
    /// An open recorded fork has the row in its fork lineage under the
    /// delete-tx row lock (issue #2122). The delete was aborted and
    /// NOTHING was touched, for the same reason as [`Self::SkippedHeld`].
    SkippedForkSource,
}

/// The execution states the retention candidate scan selects.
///
/// The candidate SQL renders this list. `MIGRATED` is absent on purpose:
/// a sealed source row carries the forwarding pointer.
#[cfg(feature = "db")]
pub(super) const RETENTION_CANDIDATE_STATES: &[&str] =
    crate::erase::TERMINAL_STATES_WITHOUT_MIGRATED;

/// Candidate-scan template when a global age fallback is bound as `$3`.
///
/// The tenant override arrays are bound last, as `$7` and `$8` (issue #1977).
/// The tenant arm comes first in the `COALESCE`, so a tenant override wins.
#[cfg(feature = "db")]
pub(super) const CANDIDATE_SCAN_GLOBAL_TEMPLATE: &str = r"SELECT id, workflow_name, workflow_id, state, completed_at, context_headers, legal_hold_set_at, legal_hold_until, execution_timeout, deadline_at, parent_id, queue_name, start_source, continued_from_exec_id, tenant
                 FROM harvest_workflow_executions
                 WHERE state IN ({states})
                   AND completed_at IS NOT NULL
                   AND (sticky_worker_id IS NULL OR sticky_worker_id NOT LIKE 'retention-lease-%')
                   AND completed_at < COALESCE(
                       (SELECT tv.cut
                          FROM unnest($7::text[], $8::timestamptz[]) AS tv(nm, cut)
                         WHERE tv.nm = harvest_workflow_executions.tenant),
                       (SELECT ov.cut
                          FROM unnest($1::text[], $2::timestamptz[]) AS ov(nm, cut)
                         WHERE ov.nm = harvest_workflow_executions.workflow_name),
                       $3)
                   AND (
                       $4 IS NULL
                       OR completed_at > $4
                       OR (completed_at = $4 AND id > $5)
                   )
                 ORDER BY completed_at ASC, id ASC
                 LIMIT $6
                 FOR UPDATE SKIP LOCKED";

/// Candidate-scan template when no global age is set; the fallback is `-infinity`.
///
/// The tenant override arrays are bound last, as `$6` and `$7` (issue #1977).
#[cfg(feature = "db")]
pub(super) const CANDIDATE_SCAN_NO_GLOBAL_TEMPLATE: &str = r"SELECT id, workflow_name, workflow_id, state, completed_at, context_headers, legal_hold_set_at, legal_hold_until, execution_timeout, deadline_at, parent_id, queue_name, start_source, continued_from_exec_id, tenant
                 FROM harvest_workflow_executions
                 WHERE state IN ({states})
                   AND completed_at IS NOT NULL
                   AND (sticky_worker_id IS NULL OR sticky_worker_id NOT LIKE 'retention-lease-%')
                   AND completed_at < COALESCE(
                       (SELECT tv.cut
                          FROM unnest($6::text[], $7::timestamptz[]) AS tv(nm, cut)
                         WHERE tv.nm = harvest_workflow_executions.tenant),
                       (SELECT ov.cut
                          FROM unnest($1::text[], $2::timestamptz[]) AS ov(nm, cut)
                         WHERE ov.nm = harvest_workflow_executions.workflow_name),
                       '-infinity'::timestamptz)
                   AND (
                       $3 IS NULL
                       OR completed_at > $3
                       OR (completed_at = $3 AND id > $4)
                   )
                 ORDER BY completed_at ASC, id ASC
                 LIMIT $5
                 FOR UPDATE SKIP LOCKED";

#[cfg(feature = "db")]
static CANDIDATE_SCAN_GLOBAL_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    crate::erase::render_states(CANDIDATE_SCAN_GLOBAL_TEMPLATE, RETENTION_CANDIDATE_STATES)
});

#[cfg(feature = "db")]
static CANDIDATE_SCAN_NO_GLOBAL_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    crate::erase::render_states(
        CANDIDATE_SCAN_NO_GLOBAL_TEMPLATE,
        RETENTION_CANDIDATE_STATES,
    )
});

/// Returns the candidate-scan query, rendered once from `RETENTION_CANDIDATE_STATES`.
///
/// It is public for one reason. A plan gate in the integration suite checks
/// that `idx_harvest_we_retention_candidates` serves this exact text (issue #2395).
#[cfg(feature = "db")]
#[must_use]
pub fn candidate_scan_sql(has_global_age: bool) -> &'static str {
    if has_global_age {
        &CANDIDATE_SCAN_GLOBAL_SQL
    } else {
        &CANDIDATE_SCAN_NO_GLOBAL_SQL
    }
}

#[cfg(feature = "db")]
static ACTIVE_CHILD_COUNT_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    crate::erase::render_states(
        "SELECT COUNT(*) AS count
         FROM harvest_workflow_executions
         WHERE parent_id = $1
           AND state NOT IN ({states})",
        RETENTION_CANDIDATE_STATES,
    )
});

/// Returns the live-child count query. `MIGRATED` stays outside the list, so a seal blocks the parent.
#[cfg(feature = "db")]
pub(super) fn active_child_count_sql() -> &'static str {
    &ACTIVE_CHILD_COUNT_SQL
}

#[cfg(feature = "db")]
static CHAIN_LINK_COUNT_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    crate::erase::render_states(
        "SELECT COUNT(*) AS count
         FROM harvest_workflow_executions
         WHERE workflow_name = $1
           AND workflow_id = $2
           AND id <> $3
           AND (
                state NOT IN ({states})
               OR completed_at IS NULL
               OR completed_at >= $4
           )",
        crate::erase::TERMINAL_STATES,
    )
});

/// Returns the chain-link count query. It treats every terminal state, `MIGRATED` included, as settled.
#[cfg(feature = "db")]
pub(super) fn chain_link_count_sql() -> &'static str {
    &CHAIN_LINK_COUNT_SQL
}

/// The two legal-hold timestamp columns `(legal_hold_set_at, legal_hold_until)`.
#[cfg(feature = "db")]
type HoldTimestamps = (Option<Timestamp>, Option<Timestamp>);

/// [`HoldTimestamps`] as Diesel loads them.
#[cfg(feature = "db")]
type HoldTimestampsRow = (
    Option<crate::time::sql::SqlTimestamp>,
    Option<crate::time::sql::SqlTimestamp>,
);

/// Best-effort, non-locking read of a candidate's legal-hold columns, used for
/// the pre-archival re-read gate (issue #747 BLOCKER 1). A concurrently-deleted
/// row (`None`) reports "not held" — the subsequent delete of a missing row is a
/// harmless no-op.
#[cfg(feature = "db")]
pub(super) async fn read_candidate_hold(
    conn: &mut diesel_async::AsyncPgConnection,
    candidate_id: uuid::Uuid,
) -> HarvestResult<HoldTimestamps> {
    harvest_workflow_executions::table
        .find(candidate_id)
        .select((
            harvest_workflow_executions_ext::legal_hold_set_at,
            harvest_workflow_executions::legal_hold_until,
        ))
        .first::<HoldTimestampsRow>(conn)
        .await
        .optional()
        .map_err(database_error)
        .map(|opt| {
            opt.map_or((None, None), |(set_at, until)| {
                (
                    set_at.map(crate::time::sql::SqlTimestamp::to_jiff),
                    until.map(crate::time::sql::SqlTimestamp::to_jiff),
                )
            })
        })
}

#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
pub(super) async fn delete_candidate_execution(
    conn: &mut diesel_async::AsyncPgConnection,
    candidate_id: uuid::Uuid,
    now: Timestamp,
    summary: Option<&SummaryPolicy>,
    fence_key: ShardId,
) -> HarvestResult<CandidateDeleteOutcome> {
    // Copy the policy into the transaction closure (it is `Copy`).
    let summary = summary.copied();
    // The fork re-check below must see a fork that committed during the row
    // lock wait (issue #2122). A `REPEATABLE READ` session default would read
    // an older snapshot, so the level is pinned on the `BEGIN`.
    let mut tx = conn.build_transaction().read_committed();
    Box::pin(tx.run::<_, HarvestError, _>(async |conn| {
        // Issue #1823: the delete asserts the fence in its own transaction.
        // A bump then waits for it, even when the tick's guard session ends
        // first. The legal-hold read below is still in this transaction.
        crate::replication::assert_fence_group(conn, fence_key).await?;
        let mut summarized = false;
        // Set alongside `summarized` when this candidate hits the forced
        // migration-target tombstone below. It is set even on the `ON
        // CONFLICT DO NOTHING` path, where `summarized` itself stays
        // `false` (issue #1317 review, P1 follow-up). The child-lineage
        // check near the end of this function needs to know a summary row
        // exists for this row. It is not enough to know THIS call
        // inserted one.
        let mut preserve_child_lineage_for_migration_tombstone = false;
        // ── Authoritative legal-hold re-check under a row lock (issue #747) ──
        //
        // The candidate SELECT read the hold columns, then committed and
        // released its lock BEFORE archival + delete. A hold placed via
        // `set_legal_hold` in that window would otherwise be missed, and the
        // held execution deleted. This FOR UPDATE read of the hold columns is
        // the FIRST statement of the delete transaction. It closes that
        // window absolutely. It serializes against the locking read/update
        // of `set_legal_hold`. A hold committed before this SELECT is seen
        // (→ abort the delete). A hold that commits after must wait for this
        // delete tx to finish. By then the row is gone, and the
        // `set_legal_hold` of the operator observes a missing row (404). If
        // the hold is active, abort the delete entirely: do NOT touch
        // payload_refs or blobs.
        //
        // Tiered/summary retention (issue #752): when a summary policy is
        // set, the SAME FOR UPDATE row lock loads the demotion source
        // columns. Those are identity, timing, shard, search-attrs, and the
        // opt-in result/error payload. So the summary INSERT is atomic with
        // the legal-hold re-check and the delete. There is never a window
        // where both the execution and its summary are absent. A rollback
        // (e.g. a delete error below) discards the summary too, so no
        // orphan can result. The summary INSERT happens AFTER the hold
        // re-check (a held row is never summarized) and BEFORE the deletes.
        // The row read and hold re-check are unconditional (issue #1317).
        // A summary write now has TWO independent triggers, not one.
        // Configured summary retention is the original (#752) trigger.
        //
        // The other trigger is new. `migrated_from_shards` non-empty means
        // this row was itself the TARGET of a shard-rebalance migration at
        // some point. A source shard elsewhere can still hold a `MIGRATED`
        // seal whose forwarding chain resolves here, not yet observed
        // terminal (`reconcile_migrated_seal_terminality` /
        // `live_copy_is_terminal`).
        //
        // Hard-deleting this row with no trace at all breaks reconciliation
        // for that seal permanently. Every future attempt would fail with
        // "neither its execution row nor its summary exists" forever. The
        // seal's business key would stay blocked past any operator's reach.
        //
        // So this one case gets a minimal, payload-free summary even when
        // summary retention is otherwise disabled. That is just enough for
        // reconciliation to read a terminal state. Every other row's
        // behavior, and this row's own retention age/eligibility, is
        // unchanged.
        let row: Option<SummarySourceRow> = harvest_workflow_executions::table
            .find(candidate_id)
            .select((
                harvest_workflow_executions_ext::legal_hold_set_at,
                harvest_workflow_executions::legal_hold_until,
                harvest_workflow_executions::workflow_name,
                harvest_workflow_executions::workflow_id,
                harvest_workflow_executions::state,
                harvest_workflow_executions::started_at,
                harvest_workflow_executions::completed_at,
                harvest_workflow_executions::shard_id,
                harvest_workflow_executions::output,
                harvest_workflow_executions::error,
                harvest_workflow_executions::search_attrs,
                harvest_workflow_executions::parent_id,
                crate::schema::harvest_workflow_executions_unmapped::migrated_from_shards(),
                crate::schema::harvest_workflow_executions_unmapped::staging_vacated_state(),
            ))
            .for_update()
            // A load by primary key has one plan. `first` adds this limit.
            .limit(1)
            .cache_prepared()
            .get_result::<SummarySourceRow>(conn)
            .await
            .optional()
            .map_err(database_error)?;

        // `None` = row concurrently deleted: nothing to summarize; the
        // deletes below are harmless no-ops (matches the pre-#752 missing-
        // row behavior).
        if let Some((
            set_at,
            until,
            workflow_name,
            workflow_id,
            state,
            started_at,
            completed_at,
            shard_id,
            output,
            error,
            search_attrs,
            parent_id,
            migrated_from_shards,
            staging_vacated_state,
        )) = row
        {
            let set_at = set_at.map(crate::time::sql::SqlTimestamp::to_jiff);
            let until = until.map(crate::time::sql::SqlTimestamp::to_jiff);
            let started_at = started_at.to_jiff();
            let completed_at = completed_at.map(crate::time::sql::SqlTimestamp::to_jiff);
            if legal_hold_active(set_at, until, now) {
                return Ok(CandidateDeleteOutcome::SkippedHeld);
            }
            // A shard-rebalance staging vacate re-check under the SAME row
            // lock (issue #1317 review, P1). `stage_copy` can seal this row
            // `CONTINUED_AS_NEW` mid-flight to free its business key for a
            // copy being staged elsewhere. It records the row's real prior
            // state in `staging_vacated_state`, so an abort can restore it.
            // The candidate SELECT that chose this row for deletion ran
            // before that vacate, released its lock, and never saw it. If
            // the delete proceeded here, the row would vanish before
            // `discard_staged_copy_restoring_seal` could restore it on
            // abort. Any summary would record the transient
            // `CONTINUED_AS_NEW` instead of the run's real outcome.
            // Abort exactly like an active legal hold: touch nothing.
            if staging_vacated_state.is_some() {
                return Ok(CandidateDeleteOutcome::SkippedStaging);
            }
            // The candidate scan read the state before this lock. A DLQ redrive
            // can move a FAILED run back to RUNNING in that window. Deleting it
            // would destroy a live run and its history, so check the state again
            // under the lock.
            if !RETENTION_CANDIDATE_STATES.contains(&state.as_str()) {
                return Ok(CandidateDeleteOutcome::SkippedNotTerminal);
            }
            // A fork made after the gate keeps its lineage too (issue #2122).
            // Each new lineage member locks this row, `FOR SHARE` or `FOR
            // UPDATE`. A fork that holds that lock commits before the lock
            // above is granted. A later fork waits for this delete. This is a
            // new statement, and the transaction is `READ COMMITTED`. So it
            // sees a fork that committed during the wait.
            let exec_id = crate::types::ExecutionId::from_uuid(candidate_id);
            if crate::fork::is_pinned_by_recorded_fork(conn, exec_id).await? {
                return Ok(CandidateDeleteOutcome::SkippedForkSource);
            }
            let was_ever_migrated_here = migrated_from_shards
                .as_ref()
                .and_then(serde_json::Value::as_array)
                .is_some_and(|hops| !hops.is_empty());
            if summary.is_some() || was_ever_migrated_here {
                preserve_child_lineage_for_migration_tombstone = was_ever_migrated_here;
                // completed_at is NOT NULL by the candidate query's WHERE
                // clause; fall back to started_at defensively so the NOT
                // NULL summary column always has a value.
                let completed = completed_at.unwrap_or(started_at);
                // Clamp at 0: a `completed_at` before `started_at` (clock
                // skew across nodes) must never produce a negative duration.
                let duration_ms =
                    Some(crate::time::num_milliseconds(completed - started_at).max(0));
                // Payload capture is opt-in (AC3), and only ever happens
                // under an explicit policy that asked for it. The
                // migration-target tombstone case has no policy, so it
                // always leaves result/error NULL -- identity and timing
                // only, exactly like a `capture_payload: false` policy.
                let (result, error_out) = match summary {
                    Some(policy) if policy.capture_payload => (
                        cap_result_payload(output, policy.max_payload_bytes),
                        cap_error_text(error.as_deref(), policy.max_payload_bytes),
                    ),
                    _ => (None, None),
                };
                // Codec caveat (issue #752): the summary stores the
                // `output`/`search_attrs` COLUMNS verbatim — these are
                // codec-ENCODED at rest (the same columns #608's
                // `decode_workflow_execution_fields` decodes on read). So
                // encryption-at-rest is preserved: the longer-retained
                // summary tier can never hold plaintext that the event
                // history encrypts.
                //
                // The forced migration-target tombstone (no `SummaryPolicy`
                // configured) drops `search_attrs` too, not just the
                // result/error payload above (issue #1317 review, P1
                // follow-up). Those attributes can carry plaintext
                // business/PII data. This row's whole purpose is to be the
                // minimum an un-reconciled seal needs -- identity, state,
                // and timing. An explicit policy's own choice to capture
                // search attrs is unaffected; this only strips the forced
                // case that never opted into anything.
                let search_attrs = if summary.is_some() {
                    search_attrs
                } else {
                    None
                };
                let new_summary = NewExecutionSummary {
                    execution_id: candidate_id,
                    workflow_name,
                    workflow_id,
                    state,
                    started_at,
                    completed_at: completed,
                    duration_ms,
                    shard_id,
                    search_attrs,
                    result,
                    error: error_out,
                    parent_id,
                    // Issue #964: the residence history must outlive the
                    // execution row. Sealed source copies are NOT collected
                    // with it. Retention deliberately never purges a
                    // `MIGRATED` row, because that destroys the forwarding
                    // pointer. A summary without this array makes a later
                    // erasure read "never migrated". The erasure then reports
                    // success over copies it never touched.
                    migrated_from_shards,
                };
                // ON CONFLICT DO NOTHING makes the demotion idempotent
                // across a retried delete tx.
                let inserted = diesel::insert_into(harvest_execution_summaries::table)
                    .values(new_summary)
                    .on_conflict(harvest_execution_summaries::execution_id)
                    .do_nothing()
                    .execute(conn)
                    .await
                    .map_err(database_error)?;
                summarized = inserted > 0;
                // The purge removes the history, which names each started
                // child. Keep the children on other shards with the summary,
                // so an erasure of the summary still reaches them.
                crate::summary_child_links::keep(
                    conn,
                    exec_id,
                    crate::types::ShardId::new(shard_id),
                )
                .await?;
            }
        }

        // Orphan the deleted parent's terminal children so their `parent_id`
        // does not dangle to a gone row. Tiered/summary retention (issue
        // #752): when a summary policy is set, this null-out is SKIPPED so
        // the child→parent lineage survives deletion. A terminal child is
        // independently retention-eligible. It can be summarized in a LATER
        // transaction than its parent. A null `parent_id` here makes its own
        // demotion capture a NULL parent. The #495 PII-erase cascade reaches
        // a demoted child summary via `harvest_execution_summaries.parent_id`,
        // so it could never find that child. The preserved link makes the
        // cascade order-independent, whether the parent or child goes first.
        // The retained `parent_id` on a to-be-deleted terminal child is
        // harmless (no FK; `should_skip_candidate` only reads `parent_id`
        // downward).
        //
        // The forced migration-target tombstone above is a THIRD trigger
        // for a surviving summary row, besides `summary` being configured
        // (issue #1317). `summary.is_none()` alone
        // does not see it, so this null-out ran even when a summary row
        // for this exact candidate had just been inserted. A later #495
        // erase of that summary would then find no child to cascade to.
        // It could report success over a child payload it never reached.
        if summary.is_none() && !preserve_child_lineage_for_migration_tombstone {
            diesel::update(
                harvest_workflow_executions::table
                    .filter(harvest_workflow_executions::parent_id.eq(Some(candidate_id)))
                    .filter(harvest_workflow_executions::state.eq_any([
                        "COMPLETED",
                        "FAILED",
                        "CANCELLED",
                        "TIMED_OUT",
                        "CONTINUED_AS_NEW",
                        "TERMINATED",
                    ])),
            )
            .set(harvest_workflow_executions::parent_id.eq::<Option<uuid::Uuid>>(None))
            // The state list is a fixed array, so the text is constant.
            .cache_prepared()
            .execute(conn)
            .await
            .map_err(database_error)?;
        }

        // `task_type = 'CALLBACK'` dead letters (issue #605) are
        // excluded here (issue #921). A CALLBACK dead-letter row exists
        // only for a delivery that reached `FAILED`. The
        // completion-deliveries delete just below deliberately keeps
        // every non-`DELIVERED` (i.e. `FAILED`) delivery row for redrive.
        // A delete of its DLQ entry here drops it from the
        // `GET /dead-letters` / aggregate discovery surface. The delivery
        // row and its redrive path still exist. That breaks the advertised
        // "find failures via DLQ" operator workflow for a callback failure
        // that outlives the retention window of the owning workflow. A
        // redrive already deletes its own DLQ row on success, so this
        // exclusion cannot leak an entry whose delivery was resolved.
        diesel::delete(
            harvest_dead_letters::table
                .filter(harvest_dead_letters::workflow_exec_id.eq(Some(candidate_id)))
                .filter(harvest_dead_letters::task_type.ne("CALLBACK")),
        )
        .execute(conn)
        .await
        .map_err(database_error)?;

        // `harvest_completion_deliveries.workflow_exec_id` has no `ON
        // DELETE CASCADE` (issue #605). Only `DELIVERED` rows are
        // deleted here. A fully successful delivery has nothing left to
        // do, so it is safe cleanup exactly like `harvest_dead_letters`
        // above. A `PENDING`/`INFLIGHT`/`FAILED` row is deliberately
        // left alone (PR #921). Its `payload` is frozen so that delivery
        // does not depend on the execution row surviving. The retention
        // age of this execution has no bearing on whether its callback
        // still needs a retry or awaits an operator's redrive.
        //
        // Known limitation: after its owning execution is collected, a
        // surviving non-`DELIVERED` row references a `workflow_exec_id`
        // that no longer exists. There is no FK to violate, so this is
        // safe. This retention pass never revisits that execution. So
        // if the delivery later resolves to `DELIVERED`, nothing
        // currently deletes it. Reclaiming those rows needs a dedicated
        // delivery-retention policy, scoped to this table's own
        // age/state and not its owning execution's. That is out of scope
        // here. The goal here is only to stop retention from destroying
        // a delivery that has not finished yet.
        diesel::delete(
            harvest_completion_deliveries::table
                .filter(harvest_completion_deliveries::workflow_exec_id.eq(candidate_id))
                .filter(harvest_completion_deliveries::state.eq("DELIVERED")),
        )
        .execute(conn)
        .await
        .map_err(database_error)?;

        // Issue #3075: the write ledger digest key goes with the run, on a
        // purge and on a demotion to a summary. The key table has no
        // foreign key to this hot table, so no cascade removes it. Each
        // ledger row stays, because the keyed chain covers it.
        crate::write_ledger::pg::delete_keys_of_run(
            conn,
            crate::types::ExecutionId::from_uuid(candidate_id),
        )
        .await?;

        diesel::delete(
            harvest_workflow_executions::table
                .filter(harvest_workflow_executions::id.eq(candidate_id)),
        )
        .execute(conn)
        .await
        .map_err(database_error)?;
        Ok(CandidateDeleteOutcome::Deleted { summarized })
    }))
    .await
}

/// Columns loaded FOR UPDATE to build a summary alongside the delete (issue
/// #752): the two legal-hold columns plus the demotion source columns.
#[cfg(feature = "db")]
type SummarySourceRow = (
    Option<crate::time::sql::SqlTimestamp>, // legal_hold_set_at
    Option<crate::time::sql::SqlTimestamp>, // legal_hold_until
    String,                                 // workflow_name
    String,                                 // workflow_id
    String,                                 // state
    crate::time::sql::SqlTimestamp,         // started_at
    Option<crate::time::sql::SqlTimestamp>, // completed_at
    i32,                                    // shard_id
    Option<serde_json::Value>,              // output
    Option<String>,                         // error
    Option<serde_json::Value>,              // search_attrs
    Option<uuid::Uuid>,                     // parent_id
    Option<serde_json::Value>,              // migrated_from_shards
    Option<String>,                         // staging_vacated_state
);
