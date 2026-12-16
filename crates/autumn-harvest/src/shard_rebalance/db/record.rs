//! The durable migration record.

use diesel::sql_types::{Integer, Nullable, Text, Timestamptz, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;

use serde::Serialize;
use uuid::Uuid;

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::types::{ExecutionId, ShardId};

use super::observe::OptionalRow;
use crate::shard_rebalance::MigrationPhase;

// ── The durable migration record ─────────────────────────────────────────

/// One row of `harvest_shard_migrations`, on the source shard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MigrationRecord {
    /// The execution being moved. Never re-minted by a migration.
    pub execution_id: ExecutionId,
    /// The shard the run is moving off.
    pub source_shard: ShardId,
    /// The shard the run is moving to.
    pub target_shard: ShardId,
    /// How far the migration has got.
    pub phase: MigrationPhase,
    /// The replay fingerprint the staged copy produced, once verified.
    pub verified_fingerprint: Option<String>,
    /// Why an aborted migration aborted.
    pub abort_reason: Option<String>,
    /// Non-progress attempts, which also drive the resume backoff.
    pub attempts: i32,
    /// The last failure this row saw, verbatim.
    pub last_error: Option<String>,
    /// When the row was opened.
    pub created_at: Timestamp,
    /// When the row last advanced.
    pub updated_at: Timestamp,
}

#[derive(diesel::QueryableByName)]
pub(super) struct MigrationRow {
    #[diesel(sql_type = SqlUuid)]
    execution_id: Uuid,
    #[diesel(sql_type = Integer)]
    source_shard: i32,
    #[diesel(sql_type = Integer)]
    target_shard: i32,
    #[diesel(sql_type = Text)]
    phase: String,
    #[diesel(sql_type = Nullable<Text>)]
    verified_fingerprint: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    abort_reason: Option<String>,
    #[diesel(sql_type = Integer)]
    attempts: i32,
    #[diesel(sql_type = Nullable<Text>)]
    last_error: Option<String>,
    #[diesel(sql_type = Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    created_at: Timestamp,
    #[diesel(sql_type = Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    updated_at: Timestamp,
}

impl MigrationRow {
    pub(super) fn into_record(self) -> HarvestResult<MigrationRecord> {
        let phase = MigrationPhase::from_db(&self.phase).ok_or_else(|| {
            HarvestError::Database(format!(
                "harvest_shard_migrations row for {} carries an unrecognised phase {:?}",
                self.execution_id, self.phase
            ))
        })?;
        Ok(MigrationRecord {
            execution_id: ExecutionId::from_uuid(self.execution_id),
            source_shard: ShardId::new(self.source_shard),
            target_shard: ShardId::new(self.target_shard),
            phase,
            verified_fingerprint: self.verified_fingerprint,
            abort_reason: self.abort_reason,
            attempts: self.attempts,
            last_error: self.last_error,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

pub(super) const MIGRATION_COLUMNS: &str = "execution_id, source_shard, target_shard, phase, \
    verified_fingerprint, abort_reason, attempts, last_error, created_at, updated_at";

/// Read one migration record.
///
/// # Errors
///
/// [`HarvestError::Database`] on query failure, or when a stored phase is
/// not one this build understands.
pub async fn load_migration(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<MigrationRecord>> {
    let row: Option<MigrationRow> = diesel::sql_query(format!(
        "SELECT {MIGRATION_COLUMNS} FROM harvest_shard_migrations WHERE execution_id = $1"
    ))
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .optional_row()?;
    row.map(MigrationRow::into_record).transpose()
}

/// Open (or re-open) a migration for one execution.
///
/// The primary key on `execution_id` makes two concurrent operators safe.
/// The second `INSERT` collides, so it cannot open a second migration for
/// the same run. A previously settled row (`DONE`/`ABORTED`) is reset to
/// `PENDING`. So a run that failed verification once can be retried
/// without operator surgery.
///
/// Every field a fresh `verify_target_copy` will re-stamp must be reset
/// here alongside the phase (issue #1317). A reopened row that kept a
/// stale `legal_hold_verified = TRUE` from a PRIOR settled attempt is a
/// risk. An old-code verify on the reopened attempt could leave the flag
/// true without re-checking anything. A later cutover would then trust a
/// check that never happened for THIS attempt.
///
/// # Errors
///
/// [`HarvestError::AlreadyExists`] when a migration for this execution is
/// already in flight, [`HarvestError::Database`] on failure.
pub async fn begin_migration(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    source_shard: ShardId,
    target_shard: ShardId,
) -> HarvestResult<MigrationRecord> {
    let row: Option<MigrationRow> = diesel::sql_query(format!(
        "INSERT INTO harvest_shard_migrations \
             (execution_id, source_shard, target_shard, phase) \
         VALUES ($1, $2, $3, 'PENDING') \
         ON CONFLICT (execution_id) DO UPDATE \
             SET phase = 'PENDING', target_shard = EXCLUDED.target_shard, \
                 source_shard = EXCLUDED.source_shard, verified_fingerprint = NULL, \
                 abort_reason = NULL, attempts = 0, last_error = NULL, \
                 verified_legal_hold_set_at = NULL, legal_hold_verified = FALSE, \
                 updated_at = NOW() \
             WHERE harvest_shard_migrations.phase IN ('DONE', 'ABORTED') \
         RETURNING {MIGRATION_COLUMNS}"
    ))
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Integer, _>(source_shard.as_i32())
    .bind::<Integer, _>(target_shard.as_i32())
    .get_result(conn)
    .await
    .optional_row()?;

    // `DO UPDATE ... WHERE` matching nothing means a migration for this
    // execution is already in flight. Never silently adopt it — the
    // in-flight one may be targeting a different shard.
    row.map_or_else(
        || {
            Err(HarvestError::AlreadyExists {
                existing_exec_id: exec_id,
                existing_state: "a shard migration for this execution is already in flight"
                    .to_string(),
            })
        },
        MigrationRow::into_record,
    )
}

pub(super) async fn record_attempt(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    error: &str,
) -> HarvestResult<()> {
    diesel::sql_query(
        "UPDATE harvest_shard_migrations \
            SET attempts = attempts + 1, last_error = $2, last_attempt_at = NOW(), \
                updated_at = NOW() \
          WHERE execution_id = $1",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Text, _>(error)
    .execute(conn)
    .await
    .map_err(database_error)?;
    Ok(())
}

/// [`record_attempt`] behind the DR fence of `fence`, when given (issue
/// #1839).
///
/// The scanner passes the source shard. A node without write authority
/// there then records nothing, so it cannot move `updated_at` and delay
/// the node that has authority.
pub(super) async fn record_attempt_fenced(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    error: &str,
    fence: Option<ShardId>,
) -> HarvestResult<()> {
    let Some(shard) = fence else {
        return record_attempt(conn, exec_id, error).await;
    };
    Box::pin(conn.transaction::<(), HarvestError, _>(async |conn| {
        crate::replication::assert_fence(conn, shard).await?;
        record_attempt(conn, exec_id, error).await
    }))
    .await
}

pub(super) async fn set_phase(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    from: MigrationPhase,
    to: MigrationPhase,
) -> HarvestResult<()> {
    let updated = diesel::sql_query(
        "UPDATE harvest_shard_migrations SET phase = $3, updated_at = NOW() \
          WHERE execution_id = $1 AND phase = $2",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Text, _>(from.as_db())
    .bind::<Text, _>(to.as_db())
    .execute(conn)
    .await
    .map_err(database_error)?;
    if updated == 0 {
        return Err(HarvestError::Database(format!(
            "migration for {exec_id} was not in phase {} when advancing to {}; \
             another process is driving it",
            from.as_db(),
            to.as_db()
        )));
    }
    Ok(())
}
