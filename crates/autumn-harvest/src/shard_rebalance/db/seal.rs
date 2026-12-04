//! Seal reconciliation.

use diesel::sql_types::{BigInt, Bool, Nullable, Text, Timestamptz, Uuid as SqlUuid};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use serde::Serialize;
use uuid::Uuid;

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::shard::ShardedDbPool;
use crate::types::{ExecutionId, ShardId};

use super::candidates::MigrationScanCursor;
use super::conn::read_forward;
use super::discard::existing_seal;
use super::observe::OptionalRow;
use super::target::checkout;
use crate::shard_rebalance::MAX_FORWARD_HOPS;

// ── Seal reconciliation ──────────────────────────────────────────────────

#[derive(diesel::QueryableByName)]
struct LiveStateRow {
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Text)]
    workflow_name: String,
    #[diesel(sql_type = Text)]
    workflow_id: String,
    #[diesel(sql_type = Bool)]
    from_execution_row: bool,
}

#[derive(diesel::QueryableByName)]
struct ExistsRow {
    #[diesel(sql_type = Bool)]
    value: bool,
}

/// A forwarding hop that would deadlock the chain walk below, or
/// `None` if `next` is safe to check out.
///
/// `current` is `None` for the very first hop. It has no
/// already-checked-out connection of its own to conflict with yet
/// (issue #1317 review, P2 follow-up; fresh review, P2 follow-up).
pub fn forwarding_hop_conflict(
    pool: &ShardedDbPool,
    next: ShardId,
    current: Option<ShardId>,
    source_shard: ShardId,
    exec_id: ExecutionId,
) -> Option<HarvestError> {
    let held = if next == source_shard || pool.same_physical_pool(next, source_shard) {
        Some(source_shard)
    } else {
        current.filter(|&current| next == current || pool.same_physical_pool(next, current))
    }?;
    let relation = if next == held {
        format!("loops back to shard {held}")
    } else {
        format!("shares a physical pool with shard {held}")
    };
    Some(HarvestError::ShardUnavailable {
        shard_id: next.as_i32(),
        reason: format!(
            "execution forwarding chain for {exec_id} {relation}, already held for this \
             reconciliation; this is the committed window of an in-progress reverse \
             migration, not a resolvable live copy yet"
        ),
    })
}

/// Has the live copy behind a forwarding seal reached a real terminal
/// state (issue #1317)? Returns that state when it has.
///
/// `is_active_conflict_state` treats a `MIGRATED` seal as active
/// forever, on purpose: the run is still live, just on another shard.
/// Nothing else checks the other side of that trade. This reads the
/// live copy's current state. The source is its execution row, or its
/// retention-demoted summary once the row itself is gone. It reports
/// that state when it is terminal. The caller can then record WHICH
/// terminal state was observed, not merely THAT one was (fresh
/// review, P2 follow-up). `AllowDuplicateFailedOnly` needs to tell a
/// failed live copy from a successful one once this seal reconciles.
///
/// `MIGRATED` itself does not count as terminal here: a live copy that
/// has since been rebalanced again is still live, one more hop away.
///
/// `CONTINUED_AS_NEW` gets the same treatment, for the same reason
/// (fresh review, P1 follow-up). It is terminal for the row, but a
/// successor was inserted under the same business key. The returned
/// state names that successor's own eventual outcome, resolved via
/// [`resolve_continuation_outcome`]. It is never the predecessor's
/// stale `CONTINUED_AS_NEW` seal.
///
/// # Errors
///
/// [`HarvestError::ShardUnavailable`] when the live shard has no pool
/// here, or the forwarding chain exceeds [`MAX_FORWARD_HOPS`].
/// [`HarvestError::Database`] when neither the execution row nor its
/// summary exists there. A seal whose live copy is simply absent is a
/// different bug. It must not be silently reported terminal.
///
/// `first_hop` is the shard `source`'s own forwarding pointer already named
/// (issue #1317 review). Starting there, instead of re-deriving `exec_id`'s
/// origin shard via
/// [`resolve_execution_shard`](crate::shard_rebalance::resolve_execution_shard)
/// and re-checking it out, never checks out `source`'s own pool again. On a
/// pool-size-one shard, re-checking it out would deadlock against the
/// connection the caller still holds.
///
/// `source_shard` is that same held shard, checked against every LATER
/// hop too (issue #1317 review). A reverse migration's committed window
/// can leave a forwarding chain that returns to `source_shard` after
/// more than one hop. An example: A -> B staged while B -> A is
/// mid-cutover. A hop landing back on `source_shard` would deadlock the
/// same way the first hop does, so it is refused instead of attempted.
///
/// Every one of those checks also treats an aliasing hop as the same
/// refusal (issue #1317 review, P2 follow-up). A hop into a DIFFERENT
/// shard id that aliases `source_shard`'s own physical pool counts
/// too, including `first_hop` itself before its very first checkout.
/// A pre-split staging rollout can alias two shard ids to one
/// size-one pool; a shard-id comparison alone cannot see that.
///
/// The same aliasing hazard applies to every LATER hop against its
/// own immediately preceding one, not only against `source_shard`
/// (fresh review, P2 follow-up). This loop already checks out one
/// hop's connection before moving to the next. It holds that
/// connection open the same way `source_shard`'s caller holds theirs.
/// A chain can reach shard B and then point to shard C, with B and C
/// aliasing one physical pool. Checking out C would then wait on B's
/// own connection on that same pool, still held here. That is the
/// same deadlock the `source_shard` guard exists to prevent, just
/// one hop later. Each hop is checked against both `source_shard` and the
/// immediately preceding hop.
async fn live_copy_is_terminal(
    pool: &ShardedDbPool,
    exec_id: ExecutionId,
    first_hop: ShardId,
    source_shard: ShardId,
) -> HarvestResult<Option<String>> {
    // Aliased-pool guard (issue #1317 review, P2 follow-up). A
    // shard-id comparison alone (`next == source_shard`, below) cannot
    // catch two DISTINCT shard ids backed by the SAME physical
    // size-one pool. That is a supported configuration during a
    // pre-split staging rollout (`ShardedDbPool::same_physical_pool`).
    // Checking out that pool again here would wait forever.
    // `source`'s connection for it is still held by the caller, and
    // the pool can never hand out a second one until that checkout
    // times out. `first_hop` gets this check before its very first
    // checkout below. The loop's own per-iteration guard only runs on
    // a LATER hop's forwarding pointer, never on the first one.
    if let Some(err) = forwarding_hop_conflict(pool, first_hop, None, source_shard, exec_id) {
        return Err(err);
    }
    let mut current = first_hop;
    let mut conn = checkout(pool, current).await?;
    let mut resolved = None::<ShardId>;
    for _ in 1..MAX_FORWARD_HOPS {
        match read_forward(&mut conn, exec_id).await? {
            None => {
                resolved = Some(current);
                break;
            }
            Some(next) => {
                // Checked against `source_shard` (the caller's own held
                // connection) and `current` (this loop's own, about to
                // be replaced), in that order. Both are checked out
                // right now. Either would deadlock a re-entry.
                if let Some(err) =
                    forwarding_hop_conflict(pool, next, Some(current), source_shard, exec_id)
                {
                    return Err(err);
                }
                current = next;
                conn = checkout(pool, current).await?;
            }
        }
    }
    let Some(live_shard) = resolved else {
        return Err(HarvestError::ShardUnavailable {
            shard_id: current.as_i32(),
            reason: format!(
                "execution forwarding chain for {exec_id} exceeded {MAX_FORWARD_HOPS} \
                 hops; this is a forwarding cycle or an unresolvably long migration chain"
            ),
        });
    };
    let row: Option<LiveStateRow> = diesel::sql_query(
        "SELECT COALESCE(e.state, s.state) AS state, \
                COALESCE(e.workflow_name, s.workflow_name) AS workflow_name, \
                COALESCE(e.workflow_id, s.workflow_id) AS workflow_id, \
                (e.id IS NOT NULL) AS from_execution_row \
           FROM (SELECT $1::uuid AS id) k \
           LEFT JOIN harvest_workflow_executions e ON e.id = k.id \
           LEFT JOIN harvest_execution_summaries s ON s.execution_id = k.id \
          WHERE e.id IS NOT NULL OR s.execution_id IS NOT NULL",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .get_result(&mut *conn)
    .await
    .optional_row()?;
    let Some(row) = row else {
        return Err(HarvestError::Database(format!(
            "execution {exec_id} resolves to live shard {live_shard} but neither its \
             execution row nor its summary exists there"
        )));
    };
    // `FAILED`/`CANCELLED`/`TIMED_OUT` are terminal for erasure purposes
    // (issue #495's `is_terminal_state`) but NOT final here (issue
    // #1317 review). `reset.rs`'s `validate_source_execution` permits
    // resetting a row in any of those three states. A reset forks a
    // fresh same-key execution, at an arbitrary future time, and only
    // then seals the old row `TERMINATED`. Releasing this seal while
    // the target sits at one of them would leave a standing window.
    // A later reset creates a live fork on the target shard. No seal
    // is left on the source shard to stop a normal start from also
    // succeeding there. Only `COMPLETED`/`TERMINATED` (rejected by
    // `validate_source_execution` as "nothing to retry") are genuinely
    // final, so this predicate waits for one of those instead.
    //
    // That resettability rationale only holds while an execution row
    // still exists (issue #1317 review, P1 follow-up). `reset.rs`'s
    // `load_source_execution` loads a full `WorkflowExecution` row and
    // returns `NotFound` on a summary-only tombstone; it cannot reset
    // one. Once retention has demoted this row to a summary, a stored
    // `FAILED`/`CANCELLED`/`TIMED_OUT` state can never be reset again.
    // `from_execution_row` gates the hold on that: it no longer blocks
    // release once the row itself is gone. Without this gate,
    // retention deleting the row would strand the seal on the source
    // shard forever, since a summary's `state` never changes either.
    if row.state == "MIGRATED"
        || (row.from_execution_row
            && matches!(row.state.as_str(), "FAILED" | "CANCELLED" | "TIMED_OUT"))
        || !crate::erase::is_terminal_state(&row.state)
    {
        return Ok(None);
    }
    // A terminal row's OWN state is not the whole answer (issue #1317
    // review). `CONTINUED_AS_NEW` is terminal for this row, but its
    // continuation inserts a successor under the SAME business key in
    // the same transaction. That successor can itself run, migrate, or
    // continue again. Releasing the seal on this row's state alone
    // would drop the only cross-shard uniqueness guard while the
    // business key is still live under a successor. Confirm no active
    // occupant remains for `(workflow_name, workflow_id)` here first.
    //
    // `TERMINATED` forks a successor exactly the same way (issue #1596
    // review, comment_id 4055896564). `reset.rs` seals its source row
    // `TERMINATED` and inserts a fresh same-key execution in the same
    // transaction. That fork can itself become non-occupied later --
    // COMPLETED immediately, or FAILED/CANCELLED after retention
    // demotes it to a summary. Treating this row's own `TERMINATED` as
    // the answer would then report the STALE seal's outcome instead of
    // the fork's. A later `AllowDuplicateFailedOnly` start would attach
    // to the old seal instead of retrying the fork's own latest
    // failure.
    //
    // "Active" is close to `is_active_conflict_state`, but not
    // identical (issue #1317 review, P1 follow-up). A COMPLETED
    // successor is genuinely final, so it does not occupy this check.
    // A FAILED/CANCELLED/TIMED_OUT successor is different: it still
    // occupies, for exactly the reason the own-row check above holds
    // the seal on those same three states. `reset.rs`'s
    // `validate_source_execution` permits resetting a row in any of
    // them. A reset forks a fresh same-key execution on the
    // successor's shard at an arbitrary future time. Releasing this
    // seal first would leave no guard on the source shard against an
    // ordinary start succeeding there too, once that reset lands.
    // A `MIGRATED` successor counts as active while UNRECONCILED, so
    // this seal waits for that seal's own reconciliation rather than
    // racing it. Once that successor's `migrated_run_terminal_at` is
    // set, its own live copy has already been confirmed terminal. It no
    // longer blocks this seal (issue #1317). Without this exclusion, a
    // reconciled successor blocks its predecessor forever, since
    // reconciliation never changes `state`.
    let occupied: ExistsRow = diesel::sql_query(
        "SELECT EXISTS ( \
             SELECT 1 FROM harvest_workflow_executions \
              WHERE workflow_name = $1 AND workflow_id = $2 \
                AND ( \
                    state IN ('RUNNING', 'PAUSED', 'MIGRATING', \
                              'FAILED', 'CANCELLED', 'TIMED_OUT') \
                    OR (state = 'MIGRATED' AND migrated_run_terminal_at IS NULL) \
                ) \
         ) AS value",
    )
    .bind::<Text, _>(&row.workflow_name)
    .bind::<Text, _>(&row.workflow_id)
    .get_result(&mut *conn)
    .await
    .map_err(database_error)?;
    if occupied.value {
        return Ok(None);
    }
    // Not occupied does not mean this row's OWN state is the answer
    // (fresh review, P1 follow-up). `CONTINUED_AS_NEW` and `TERMINATED`
    // both mean a successor MAY have been inserted under this key, by
    // a continuation or a reset respectively. Both therefore chase to
    // the chain's actual newest row, rather than trusting this row's
    // own state. Every OTHER terminal state here genuinely belongs to
    // THIS row, whether it is `COMPLETED` or a resettable state already
    // demoted to a summary above. Report it as-is.
    if !matches!(row.state.as_str(), "CONTINUED_AS_NEW" | "TERMINATED") {
        return Ok(Some(row.state));
    }
    resolve_continuation_outcome(&mut conn, &row.workflow_name, &row.workflow_id).await
}

#[derive(diesel::QueryableByName)]
struct ContinuationOutcomeRow {
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Nullable<Text>)]
    migrated_run_terminal_state: Option<String>,
}

/// Resolve what a `(workflow_name, workflow_id)` chain actually
/// finished as (issue #1317 review, P1 follow-up; extended to reset
/// chains, issue #1596 review, `comment_id` 4055896564). Chases past both
/// kinds of link that never block the key by themselves.
///
/// Neither `CONTINUED_AS_NEW` nor `TERMINATED` blocks the business key
/// on its own. Each names a row whose successor was inserted under the
/// SAME key, in the SAME transaction that sealed it. That successor is
/// a continuation for the former, a reset fork for the latter. The
/// `occupied` check in [`live_copy_is_terminal`] already confirmed no
/// row under this key
/// is still active, resettable, or an unreconciled `MIGRATED` seal.
/// Every remaining row is therefore safe to read at face value.
/// `COMPLETED` is final in itself, and so is a `TERMINATED` row with no
/// fork of its own. A `MIGRATED` row reached here is reconciled by
/// construction, so its sibling `migrated_run_terminal_state` column
/// already carries the real answer. This reads that column directly,
/// instead of chasing `migrated_to_shard` again. A chased hop can land
/// on a shard an operator has since decommissioned. The cached column
/// survives that case; it never depends on the target shard being
/// reachable.
///
/// A chain can hold any number of `CONTINUED_AS_NEW` and `TERMINATED`
/// links before its true final node, including one itself later
/// migrated and reconciled. The partial unique index on
/// `(workflow_name, workflow_id)` allows at most one row outside
/// `CONTINUED_AS_NEW`/`TERMINATED` at a time. Each fork's `started_at`
/// is also later than the row it replaces. So the newest row under the
/// key that is not itself `CONTINUED_AS_NEW` is always that true final
/// node. That holds whether the chain reached it through continuations,
/// resets, or a mix of both. Reading it directly resolves the whole
/// chain in one query, with no need to walk it link by link. This also
/// reaches a successor retention already demoted to a
/// `harvest_execution_summaries` row, which carries no forward link of
/// its own to walk.
///
/// Returns `None` when no such row exists yet. A well-formed chain
/// should never reach this: the `occupied` check already proved the
/// key is not still forming. Defensively, the seal simply stays held
/// for a later sweep to retry, rather than reporting a fabricated
/// answer.
async fn resolve_continuation_outcome(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<Option<String>> {
    let outcome: Option<ContinuationOutcomeRow> = diesel::sql_query(
        "SELECT state, migrated_run_terminal_state FROM ( \
             SELECT state, migrated_run_terminal_state, started_at \
               FROM harvest_workflow_executions \
              WHERE workflow_name = $1 AND workflow_id = $2 \
                AND state <> 'CONTINUED_AS_NEW' \
                AND (state <> 'MIGRATED' OR migrated_run_terminal_at IS NOT NULL) \
             UNION ALL \
             SELECT state, NULL::text AS migrated_run_terminal_state, started_at \
               FROM harvest_execution_summaries \
              WHERE workflow_name = $1 AND workflow_id = $2 \
                AND state <> 'CONTINUED_AS_NEW' \
         ) chain \
         ORDER BY started_at DESC \
         LIMIT 1",
    )
    .bind::<Text, _>(workflow_name)
    .bind::<Text, _>(workflow_id)
    .get_result(conn)
    .await
    .optional_row()?;
    let Some(outcome) = outcome else {
        return Ok(None);
    };
    // `state = 'MIGRATED'` here is reconciled by construction (the
    // query excludes an unreconciled one), so its sibling column names
    // the real outcome. The fallback to the row's own `state` guards
    // only a hand-seeded `migrated_run_terminal_at` with no matching
    // `migrated_run_terminal_state`. [`reconcile_migrated_seal_terminality`]
    // itself never produces that shape; it always writes both columns
    // together.
    Ok(Some(
        outcome.migrated_run_terminal_state.unwrap_or(outcome.state),
    ))
}

/// Release a rebalanced source seal's uniqueness slot once its live copy
/// is done (issue #1317).
///
/// Idempotent: a no-op when `exec_id` does not name a seal on `source`.
/// Also a no-op when it is already marked, or when the live copy has
/// not finished yet. Safe to call from an operator sweep or on demand.
///
/// Records the live copy's own terminal state alongside the
/// wall-clock marker (fresh review, P2 follow-up). A later
/// reuse-policy decision can then tell a failed live copy from a
/// successful one — see
/// [`crate::models::WorkflowExecution::effective_terminal_state`].
///
/// `source_shard` is the shard `source` connects to (issue #1317
/// review). It lets [`live_copy_is_terminal`] refuse a hop that loops
/// back to the connection this call already holds, instead of
/// deadlocking a pool-size-one shard against itself.
///
/// # A residual cross-shard race (issue #1317 review, P1 follow-up)
///
/// [`live_copy_is_terminal`] reads the target shard's occupancy on one
/// connection, then this function's `UPDATE` commits on `source`'s
/// separate connection. Postgres offers no cross-shard transaction, and
/// this engine deliberately adds no coordinator (`docs/sharding.md`,
/// *Cross-shard global limits — explicit out of scope*). A target-side
/// restart can therefore replace the terminal row between the read and
/// the commit. A later start pinned back to `source` can then create a
/// second live run under the same business key. The same is true of a
/// start whose routing view has not yet observed a completed rebalance.
///
/// This is the same architectural gap issue #1313 already tracks for
/// [`crate::external_target_location`]'s by-id fan-out.
/// `(workflow_name, workflow_id)` uniqueness is shard-local, so two live
/// runs of one key require mixing pinned and unpinned starts of it.
/// `docs/sharding.md`'s pinning-discipline caveat already asks
/// operators to avoid exactly that mix. Issue #1313 records the
/// project's own inclination as accept-and-name-it, over building a
/// coordination primitive for one caller. This function follows that
/// precedent instead of repeating the design discussion here.
///
/// # Errors
///
/// Same as [`live_copy_is_terminal`], plus [`HarvestError::Database`] on
/// the update.
pub async fn reconcile_migrated_seal_terminality(
    source: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    exec_id: ExecutionId,
    source_shard: ShardId,
) -> HarvestResult<bool> {
    let Some((forward, _)) = existing_seal(source, exec_id).await? else {
        return Ok(false);
    };
    let Some(observed_state) =
        live_copy_is_terminal(pool, exec_id, ShardId::new(forward), source_shard).await?
    else {
        return Ok(false);
    };
    let updated = diesel::sql_query(
        "UPDATE harvest_workflow_executions \
            SET migrated_run_terminal_at = NOW(), migrated_run_terminal_state = $2 \
          WHERE id = $1 AND state = 'MIGRATED' AND migrated_run_terminal_at IS NULL",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Text, _>(&observed_state)
    .execute(source)
    .await
    .map_err(database_error)?;
    Ok(updated > 0)
}

#[derive(diesel::QueryableByName)]
struct SealCandidateRow {
    #[diesel(sql_type = SqlUuid)]
    id: Uuid,
    #[diesel(sql_type = Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    migrated_at: Timestamp,
}

/// A seal a reconciliation sweep could not resolve (issue #1317 review).
///
/// Distinct from a seal that simply is not yet terminal: this is a
/// database or unreachable-target error. It is the same class
/// `resume_incomplete_migrations` already reports per-record rather
/// than losing. An operator advancing `next_scan_cursor` alone would
/// otherwise never revisit this seal once the cursor moves past it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SealReconciliationFailure {
    /// The seal that could not be resolved.
    pub execution_id: ExecutionId,
    /// What went wrong, in operator-readable words.
    pub reason: String,
}

/// Sweep `shard` for `MIGRATED` seals whose live copy may have finished,
/// and reconcile each one (issue #1317).
///
/// One bad target must not starve the batch, the same lesson
/// `resume_incomplete_migrations` already learned: a per-row failure is
/// recorded and the sweep continues.
///
/// Returns the number of seals newly marked observed-terminal. Per-seal
/// failures are discarded here; call [`reconcile_migrated_seals_after`]
/// directly to see them.
///
/// # Errors
///
/// [`HarvestError::Database`] on the candidate scan itself.
pub async fn reconcile_migrated_seals(
    pool: &ShardedDbPool,
    shard: ShardId,
    limit: i64,
) -> HarvestResult<usize> {
    reconcile_migrated_seals_after(pool, shard, limit, None)
        .await
        .map(|(reconciled, _, _)| reconciled)
}

/// [`reconcile_migrated_seals`], resuming the scan past `after` and
/// reporting per-seal failures (issue #1317 review).
///
/// Without the cursor, a shard whose oldest `limit` seals are still live, or
/// point to an unreachable target, fills the whole window on every call. Later
/// seals whose live copies already finished are never reached -- the same
/// permanently-blocked-prefix problem
/// [`migrate_quiescent_executions_after`](crate::shard_rebalance::migrate_quiescent_executions_after)
/// exists to fix for migration candidates.
///
/// Returns the number newly marked observed-terminal. Returns the
/// seals a database or unreachable-target error left unresolved.
/// Returns a cursor to pass as `after` on the next call when the
/// window was full (there may be more).
///
/// # Errors
///
/// [`HarvestError::Database`] on the candidate scan itself.
pub async fn reconcile_migrated_seals_after(
    pool: &ShardedDbPool,
    shard: ShardId,
    limit: i64,
    after: Option<MigrationScanCursor>,
) -> HarvestResult<(
    usize,
    Vec<SealReconciliationFailure>,
    Option<MigrationScanCursor>,
)> {
    let mut source = checkout(pool, shard).await?;
    let (cursor_at, cursor_id): (Option<Timestamp>, Option<Uuid>) = match after {
        Some((at, id)) => (Some(at), Some(id.as_uuid())),
        None => (None, None),
    };
    let rows: Vec<SealCandidateRow> = diesel::sql_query(
        "SELECT id, migrated_at FROM harvest_workflow_executions \
          WHERE state = 'MIGRATED' AND migrated_to_shard IS NOT NULL \
            AND migrated_run_terminal_at IS NULL \
            AND ($2::timestamptz IS NULL OR (migrated_at, id) > ($2, $3)) \
          ORDER BY migrated_at ASC, id ASC \
          LIMIT $1",
    )
    .bind::<BigInt, _>(limit)
    .bind::<Nullable<Timestamptz>, _>(cursor_at.to_diesel())
    .bind::<Nullable<SqlUuid>, _>(cursor_id)
    .load(&mut *source)
    .await
    .map_err(database_error)?;

    let examined = rows.len();
    let next_cursor = (examined == usize::try_from(limit).unwrap_or(usize::MAX))
        .then(|| {
            rows.last()
                .map(|r| (r.migrated_at, ExecutionId::from_uuid(r.id)))
        })
        .flatten();

    let mut reconciled = 0usize;
    let mut failures = Vec::new();
    for row in rows {
        let exec_id = ExecutionId::from_uuid(row.id);
        // `Ok(false)`: not yet terminal, try again next sweep, a silent
        // no-op. `Err`: a single unreachable target names a database
        // problem, not this seal's (issue #1317). It must not stop the
        // sweep -- the same lesson `resume_incomplete_migrations`
        // learned. Reporting it is what lets an operator notice and
        // retry, rather than trusting a cursor that has already moved
        // past it.
        match reconcile_migrated_seal_terminality(&mut source, pool, exec_id, shard).await {
            Ok(true) => reconciled += 1,
            Ok(false) => {}
            Err(e) => failures.push(SealReconciliationFailure {
                execution_id: exec_id,
                reason: e.to_string(),
            }),
        }
    }
    Ok((reconciled, failures, next_cursor))
}
