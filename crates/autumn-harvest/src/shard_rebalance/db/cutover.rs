//! Phase 3: the single atomic cutover commit.

use diesel::sql_types::{BigInt, Bool, Integer, Nullable, Timestamptz, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::types::{ExecutionId, ShardId};

use super::observe::OptionalRow;
use super::observe::{HISTORY_UNCHANGED_SQL, LEGAL_HOLD_UNCHANGED_SQL, QUIESCENCE_SQL};

// ── Phase 3: the single atomic cutover commit ────────────────────────────

#[derive(diesel::QueryableByName)]
struct CutoverRow {
    #[diesel(sql_type = BigInt)]
    sealed_rows: i64,
}

/// Seal the source and hand authority to the target, in one commit on one
/// database.
///
/// This is the **only** step that changes who is authoritative, and it is a
/// single statement on the source shard. Its `WHERE` clause re-evaluates the
/// full quiescence predicate. So a wake that landed at any point since the
/// candidate scan makes it match zero rows. The migration aborts, and the
/// untouched source processes the wake normally. So a mid-migration signal
/// *aborts* the migration and is not *lost*.
///
/// In the same statement the source's parked workflow task row is
/// `CANCELLED`. That is not belt-and-braces. The claim query filters on the
/// *task's* state, not the execution's. So a sealed `MIGRATED` execution
/// with a live parked row would still be claimable on the source.
///
/// Returns `true` when the cutover committed, `false` when the source was no
/// longer quiescent (in which case nothing was written).
///
/// # Errors
///
/// [`HarvestError::Database`] on failure.
pub async fn commit_cutover(
    source: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    target_shard: ShardId,
) -> HarvestResult<bool> {
    // NOTE: no `--` comments inside this literal. Every line ends in `\`,
    // which strips the newline, so the whole statement is ONE line. A `--`
    // would comment out everything after it, including the final SELECT.
    // Postgres would answer `syntax error at end of input`. Explanations go
    // here instead.
    //
    // `cancelled` and `advanced` are data-modifying CTEs. Postgres always
    // executes them to completion, whether or not the primary query reads
    // them. Only the seal's row count answers "did the cutover happen?".
    //
    // `forgotten` removes the entity state row of the sealed run (issue
    // #2259). The target now holds the live row. A stale copy here would
    // answer a read on this shard.
    //
    // `unclaimed` removes the outbox rows of the sealed run. The target
    // copy holds the same requests and claims them. A stale row here
    // would cost each later claim on this shard one probe.
    let sql = format!(
        concat!(
            "WITH sealed AS ( \
             UPDATE harvest_workflow_executions e \
                SET state = 'MIGRATED', migrated_to_shard = $2, migrated_at = NOW(), \
                    completed_at = COALESCE(e.completed_at, NOW()) \
              WHERE e.id = $1 AND {QUIESCENCE_SQL} AND {HISTORY_UNCHANGED_SQL} \
                    AND {LEGAL_HOLD_UNCHANGED_SQL} \
             RETURNING e.id \
         ), cancelled AS ( \
             UPDATE harvest_task_queue t \
                SET state = 'CANCELLED', worker_id = NULL, completed_at = NOW(), \
                    error = 'execution migrated to shard ' || $2::text \
              WHERE t.workflow_exec_id = $1 AND t.task_type = 'workflow' AND ",
            crate::row_guard::row_guard_sql!("t.state IN ('PENDING', 'RUNNING')"),
            " AND EXISTS (SELECT 1 FROM sealed) \
             RETURNING t.id \
         ), forgotten AS ( \
             DELETE FROM harvest_entity_state s \
              WHERE s.execution_id = $1 AND EXISTS (SELECT 1 FROM sealed) \
             RETURNING s.id \
         ), unclaimed AS ( \
             DELETE FROM harvest_external_outbox_pending p \
              WHERE p.workflow_exec_id = $1 AND EXISTS (SELECT 1 FROM sealed) \
             RETURNING p.event_row_id \
         ) \
         SELECT (SELECT count(*) FROM sealed)::BIGINT AS sealed_rows"
        ),
        QUIESCENCE_SQL = QUIESCENCE_SQL,
        HISTORY_UNCHANGED_SQL = HISTORY_UNCHANGED_SQL,
        LEGAL_HOLD_UNCHANGED_SQL = LEGAL_HOLD_UNCHANGED_SQL,
    );

    // The re-check and the seal run inside an EXPLICIT transaction that
    // takes the execution row `FOR UPDATE` first.
    //
    // Without that lock the re-check is a single autocommit statement under
    // READ COMMITTED. Its cross-table `EXISTS (... harvest_signals ...)`
    // subqueries read the statement snapshot. Postgres re-evaluates a qual
    // only when the *target tuple* was updated.
    // `signal::send_signal_idempotent` only takes `SELECT ... FOR UPDATE`
    // on the execution row: a lock, not an update. So this statement would
    // miss a signal that commits between its snapshot and its write. It
    // would seal a run that was just woken, and cancel the task row the
    // wake just re-pended. The same lock as the signal path makes "aborts
    // cleanly rather than losing the wake" true.
    let row: CutoverRow = Box::pin(source.transaction::<CutoverRow, HarvestError, _>(
        async |conn| {
            diesel::sql_query(
                "SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE",
            )
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .execute(&mut *conn)
            .await
            .map_err(database_error)?;

            let row: CutoverRow = diesel::sql_query(&sql)
                .bind::<SqlUuid, _>(exec_id.as_uuid())
                .bind::<Integer, _>(target_shard.as_i32())
                .get_result(&mut *conn)
                .await
                .map_err(database_error)?;

            if row.sealed_rows > 0 {
                // The seal happened, so the phase MUST advance with it:
                // they are the same commit. A zero here means a concurrent
                // abort claimed the record first. It takes the same row
                // lock above, so it cannot interleave *within* this
                // transaction, only before it. Fail, which rolls the seal
                // back. Otherwise a sealed row would keep a record that
                // says it was never cut over.
                let advanced = diesel::sql_query(
                    "UPDATE harvest_shard_migrations \
                        SET phase = 'COMMITTED', updated_at = NOW() \
                      WHERE execution_id = $1 AND phase = 'VERIFIED'",
                )
                .bind::<SqlUuid, _>(exec_id.as_uuid())
                .execute(&mut *conn)
                .await
                .map_err(database_error)?;
                if advanced == 0 {
                    return Err(HarvestError::Config(format!(
                        "cutover of {exec_id} sealed the source but its migration \
                         record was no longer VERIFIED; rolling back"
                    )));
                }
                // Issue #2253: the run left this database. The owner of
                // its partition here drops its cache entry. The seal
                // appends no event, so the store sends no owner wake.
                crate::notify::notify_owner(conn, exec_id.as_uuid(), true).await?;
            }
            Ok(row)
        },
    ))
    .await?;

    Ok(row.sealed_rows > 0)
}

/// The reason to report for a declined `commit_cutover` (issue #1317).
///
/// A generic "the execution woke up" reason was accurate for the guard's
/// original two conditions, quiescence and history. It is wrong for the
/// third: a hold placed or released after verification. Reporting a wake
/// that never happened sends an operator toward the wrong diagnosis. It
/// is exactly the kind of change a compliance audit trail must get right.
///
/// Best-effort and read after the fact, so a fast-moving second race
/// between the decline and this read can still fall through to the
/// generic reason. That is the safe direction: it never blames a hold
/// change that is not there anymore.
pub(super) async fn cutover_decline_reason(
    source: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<&'static str> {
    const WOKE: &str = "the execution was no longer quiescent at cutover time \
                         (a wake arrived mid-migration); the source is untouched";
    const HOLD_DRIFTED: &str = "a legal hold was placed or released after \
                                 verification; the source is untouched";

    #[derive(diesel::QueryableByName)]
    struct DeclineRow {
        #[diesel(sql_type = Nullable<Timestamptz>)]
        #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
        verified_legal_hold_set_at: Option<Timestamp>,
        #[diesel(sql_type = Bool)]
        legal_hold_verified: bool,
        #[diesel(sql_type = Nullable<Timestamptz>)]
        #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
        legal_hold_set_at: Option<Timestamp>,
    }
    let row: Option<DeclineRow> = diesel::sql_query(
        "SELECT m.verified_legal_hold_set_at, m.legal_hold_verified, \
                e.legal_hold_set_at \
           FROM harvest_shard_migrations m \
           JOIN harvest_workflow_executions e ON e.id = m.execution_id \
          WHERE m.execution_id = $1",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .get_result(&mut *source)
    .await
    .optional_row()?;
    let Some(row) = row else {
        return Ok(WOKE);
    };
    let hold_drifted =
        !row.legal_hold_verified || row.verified_legal_hold_set_at != row.legal_hold_set_at;
    Ok(if hold_drifted { HOLD_DRIFTED } else { WOKE })
}
