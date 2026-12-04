//! Candidate discovery.

use diesel::sql_types::{BigInt, Nullable, Text, Timestamptz, Uuid as SqlUuid};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use serde::Serialize;
use uuid::Uuid;

use crate::error::{HarvestResult, database_error};
use crate::types::ExecutionId;

use super::observe::observe_quiescence;
use crate::shard_rebalance::{QuiescenceBlocker, assess_quiescence};

// ── Candidate discovery ──────────────────────────────────────────────────

/// One execution considered for migration, with the verdict that decided it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ShardMigrationCandidate {
    /// The execution examined.
    pub execution_id: ExecutionId,
    /// Its registered workflow type.
    pub workflow_name: String,
    /// Its business key.
    pub workflow_id: String,
    /// Empty when eligible; every reason it may not move otherwise.
    pub blockers: Vec<QuiescenceBlocker>,
    /// `harvest_workflow_executions.created_at`, the scan's sort key.
    /// Carried so a caller can resume the scan past this row (issue
    /// #1317) without re-deriving it with a second query.
    pub created_at: Timestamp,
}

impl ShardMigrationCandidate {
    /// Is this candidate migratable?
    #[must_use]
    pub const fn is_eligible(&self) -> bool {
        self.blockers.is_empty()
    }
}

/// Where a resumed candidate scan picks back up: the `(created_at, id)`
/// of the last row a prior call examined (issue #1317).
///
/// Two columns, not one, because `created_at` alone is not unique.
/// A keyset scan ordered by a non-unique column can re-see or skip
/// rows straddling a tie. `id` breaks every tie deterministically.
pub type MigrationScanCursor = (Timestamp, ExecutionId);

#[derive(diesel::QueryableByName)]
struct CandidateRow {
    #[diesel(sql_type = SqlUuid)]
    id: Uuid,
    #[diesel(sql_type = Text)]
    workflow_name: String,
    #[diesel(sql_type = Text)]
    workflow_id: String,
    #[diesel(sql_type = Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    created_at: Timestamp,
}

/// Find quiescent executions on a shard, oldest first.
///
/// The cheap `RUNNING` / root / not-blocked filter runs in SQL; the verdict
/// itself comes from [`assess_quiescence`] over a per-execution observation.
/// That is one query per candidate, not one query total. The trade is
/// deliberate. An operator batch tool can afford it. And the SQL scan and
/// the pure predicate then cannot disagree about what "quiescent" means.
///
/// `scan_limit` bounds how many executions are *examined*; the caller
/// decides how many of the eligible ones to actually move.
///
/// `after`, when `Some`, resumes a prior scan strictly past that
/// `MigrationScanCursor` (issue #1317). Without it, a shard whose oldest
/// `scan_limit` rows are permanently blocked (an active session, a
/// parked child) fills the whole window on every call. Repeating the
/// batch command never reaches an eligible row sitting behind that
/// prefix. The scan always restarts at the oldest row. Threading the
/// last-seen cursor forward makes repeated calls advance monotonically
/// instead.
///
/// # Errors
///
/// [`HarvestError::Database`](crate::error::HarvestError::Database) on query
/// failure.
pub async fn list_migration_candidates(
    conn: &mut AsyncPgConnection,
    scan_limit: i64,
    after: Option<MigrationScanCursor>,
) -> HarvestResult<Vec<ShardMigrationCandidate>> {
    // `$2`/`$3` bind as NULL when `after` is absent, and the leading
    // `$2::timestamptz IS NULL OR ...` short-circuits the keyset compare
    // in that case. One query shape either way, rather than two `sql_query`
    // bind chains of different arities (which cannot share a match arm).
    let (cursor_at, cursor_id): (Option<Timestamp>, Option<Uuid>) = match after {
        Some((at, id)) => (Some(at), Some(id.as_uuid())),
        None => (None, None),
    };
    let rows: Vec<CandidateRow> = diesel::sql_query(
        "SELECT e.id, e.workflow_name, e.workflow_id, e.created_at \
         FROM harvest_workflow_executions e \
         WHERE e.state = 'RUNNING' AND e.parent_id IS NULL \
           AND ($2::timestamptz IS NULL OR (e.created_at, e.id) > ($2, $3)) \
           AND NOT EXISTS (SELECT 1 FROM harvest_shard_migrations m \
                           WHERE m.execution_id = e.id \
                             AND m.phase NOT IN ('DONE', 'ABORTED')) \
         ORDER BY e.created_at ASC, e.id ASC \
         LIMIT $1",
    )
    .bind::<BigInt, _>(scan_limit)
    .bind::<Nullable<Timestamptz>, _>(cursor_at.to_diesel())
    .bind::<Nullable<SqlUuid>, _>(cursor_id)
    .load(conn)
    .await
    .map_err(database_error)?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let exec_id = ExecutionId::from_uuid(row.id);
        let observation = observe_quiescence(conn, exec_id).await?;
        out.push(ShardMigrationCandidate {
            execution_id: exec_id,
            workflow_name: row.workflow_name,
            workflow_id: row.workflow_id,
            blockers: assess_quiescence(&observation).blockers().to_vec(),
            created_at: row.created_at,
        });
    }
    Ok(out)
}
