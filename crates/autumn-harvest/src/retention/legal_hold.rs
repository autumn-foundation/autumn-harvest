//! The per-execution legal hold.

use jiff::Timestamp;

// ── Per-execution legal hold (issue #747) ─────────────────────────────────────

/// Returns `true` when a per-execution legal hold is currently ACTIVE.
///
/// This is the **single source of truth** for the active-hold predicate. The
/// retention-skip gate, the PII-erasure gate (issue #495), the describe/list
/// surfaces, and the set/release core functions share it. A hold is active
/// when it was placed (`set_at IS NOT NULL`) and has not auto-expired
/// (`until IS NULL`, i.e. indefinite, or `until > now`).
///
/// An expired hold (`until <= now`) is treated as inactive: the execution
/// becomes eligible for retention and erasure again without any explicit
/// release.
#[must_use]
pub fn legal_hold_active(
    set_at: Option<Timestamp>,
    until: Option<Timestamp>,
    now: Timestamp,
) -> bool {
    set_at.is_some() && until.is_none_or(|deadline| deadline > now)
}

/// Result of a [`set_legal_hold`] or [`release_legal_hold`] call.
///
/// Modeled on the idempotency shape of `terminate_workflow_execution`: the
/// operation is idempotent, and `newly_held` / `released` report whether this
/// call actually changed state.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LegalHoldOutcome {
    /// The execution the hold operation targeted.
    pub execution_id: String,
    /// Whether a legal hold is ACTIVE after this operation completed.
    pub held: bool,
    /// The active hold's reason, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub legal_hold_reason: Option<String>,
    /// The active hold's actor (the principal who placed it), if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub legal_hold_actor: Option<String>,
    /// When the active hold was placed, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub legal_hold_set_at: Option<Timestamp>,
    /// The active hold's auto-expiry, if any (`None` = indefinite).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub legal_hold_until: Option<Timestamp>,
    /// `true` when this `set` call actually placed a fresh hold; `false` when a
    /// hold was already active (idempotent no-op, provenance preserved).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub newly_held: bool,
    /// `true` when this `release` call actually cleared a hold; `false` when no
    /// hold was set (idempotent no-op).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub released: bool,
}

#[cfg(feature = "db")]
mod legal_hold_db {
    use crate::schema::harvest_workflow_executions_ext;
    use crate::table_split::SetExt;
    use diesel::prelude::*;
    use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
    use jiff::Timestamp;
    use jiff_diesel::ToDiesel;

    use crate::error::{HarvestError, HarvestResult, database_error};
    use crate::schema::harvest_workflow_executions;
    use crate::types::ExecutionId;

    use super::{LegalHoldOutcome, legal_hold_active};

    /// The four legal-hold columns, plus the forwarding pointer, loaded from a
    /// locked execution row.
    type HoldColumns = (
        Option<Timestamp>,
        Option<Timestamp>,
        Option<String>,
        Option<String>,
        Option<i32>,
    );

    /// [`HoldColumns`] as Diesel loads them.
    type HoldColumnsRow = (
        Option<crate::time::sql::SqlTimestamp>,
        Option<crate::time::sql::SqlTimestamp>,
        Option<String>,
        Option<String>,
        Option<i32>,
    );

    async fn load_hold_for_update(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<HoldColumns> {
        harvest_workflow_executions::table
            .find(exec_id.as_uuid())
            .select((
                harvest_workflow_executions_ext::legal_hold_set_at,
                harvest_workflow_executions::legal_hold_until,
                harvest_workflow_executions_ext::legal_hold_reason,
                harvest_workflow_executions_ext::legal_hold_actor,
                harvest_workflow_executions_ext::migrated_to_shard,
            ))
            .for_update()
            .first::<HoldColumnsRow>(conn)
            .await
            .optional()
            .map_err(database_error)?
            .map(|(set_at, until, reason, actor, migrated_to_shard)| {
                (
                    set_at.map(crate::time::sql::SqlTimestamp::to_jiff),
                    until.map(crate::time::sql::SqlTimestamp::to_jiff),
                    reason,
                    actor,
                    migrated_to_shard,
                )
            })
            .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
    }

    /// Refuse a write onto a sealed row (issue #1405).
    ///
    /// A caller resolves its connection to `exec_id`'s shard once, before the
    /// `FOR UPDATE` lock above is requested. A concurrent cutover can seal the
    /// row — set `migrated_to_shard` — in the window between that resolution
    /// and the lock grant. The lock still succeeds; a sealed row is a normal
    /// row to `SELECT ... FOR UPDATE`. Without this check the hold write lands
    /// on the forwarding tombstone. The API reports success. The live copy on
    /// the target shard never sees it.
    ///
    /// Matched on the pointer, not on `state = 'MIGRATED'`. Same reasoning as
    /// [`crate::shard_rebalance::forward_of_held_row`]: the pointer is what
    /// makes the row a tombstone, regardless of what a later forced state
    /// write does to `state` itself.
    ///
    /// # Errors
    ///
    /// [`HarvestError::ShardUnavailable`], naming the shard the row forwards
    /// to, when `migrated_to_shard` is set. The caller must re-resolve there
    /// and retry — [`crate::shard_rebalance::set_legal_hold_forwarded`] and
    /// [`crate::shard_rebalance::release_legal_hold_forwarded`] do exactly
    /// that.
    fn refuse_if_sealed(exec_id: ExecutionId, migrated_to_shard: Option<i32>) -> HarvestResult<()> {
        let Some(shard_id) = migrated_to_shard else {
            return Ok(());
        };
        Err(HarvestError::ShardUnavailable {
            shard_id,
            reason: format!(
                "workflow execution {exec_id} sealed to shard {shard_id} mid shard-rebalance; \
                 re-resolve it through its forwarding pointer and retry"
            ),
        })
    }

    /// Place (or refresh) a per-execution legal hold (issue #747). Shard-local:
    /// the caller routes `conn` to the execution's own shard.
    ///
    /// Idempotent: if an ACTIVE hold already exists, its provenance is left
    /// unchanged and `newly_held = false` is returned (no write). If there is no
    /// hold, or a previously-set hold has expired, the four columns are set and
    /// `newly_held = true` is returned.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NotFound`] when the execution does not exist (→ 404).
    /// - [`HarvestError::ShardUnavailable`] when the row was sealed by a
    ///   shard rebalance under the lock (issue #1405). Nothing is written.
    ///   Prefer [`crate::shard_rebalance::set_legal_hold_forwarded`], which
    ///   retries this for you.
    /// - [`HarvestError::Database`] on any persistence failure.
    pub async fn set_legal_hold(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        reason: &str,
        hold_until: Option<Timestamp>,
        actor: &str,
        now: Timestamp,
    ) -> HarvestResult<LegalHoldOutcome> {
        // Empty reason normalizes to NULL (issue #747). A blank hold stores
        // `NULL`, not `Some("")`, so the erase-rejection message and describe
        // field stay clean.
        let stored_reason = (!reason.is_empty()).then_some(reason);

        // The read + update run in one transaction (issue #747). So the
        // `FOR UPDATE` lock in `load_hold_for_update` serializes the
        // read-modify-write against a concurrent set/release and against the
        // retention delete-tx re-check. In autocommit mode it would release
        // at statement end.
        Box::pin(
            conn.transaction::<LegalHoldOutcome, HarvestError, _>(async |conn| {
                let (set_at, until, cur_reason, cur_actor, migrated_to_shard) =
                    load_hold_for_update(conn, exec_id).await?;
                refuse_if_sealed(exec_id, migrated_to_shard)?;

                if legal_hold_active(set_at, until, now) {
                    // Idempotent: an active hold already exists. Do NOT overwrite
                    // provenance — return the existing hold unchanged.
                    return Ok(LegalHoldOutcome {
                        execution_id: exec_id.to_string(),
                        held: true,
                        legal_hold_reason: cur_reason,
                        legal_hold_actor: cur_actor,
                        legal_hold_set_at: set_at,
                        legal_hold_until: until,
                        newly_held: false,
                        released: false,
                    });
                }

                diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                    .set((
                        SetExt(
                            harvest_workflow_executions_ext::legal_hold_set_at
                                .eq(Some(now).to_diesel()),
                        ),
                        harvest_workflow_executions::legal_hold_until.eq(hold_until.to_diesel()),
                        SetExt(
                            harvest_workflow_executions_ext::legal_hold_reason.eq(stored_reason),
                        ),
                        SetExt(harvest_workflow_executions_ext::legal_hold_actor.eq(Some(actor))),
                    ))
                    .execute(conn)
                    .await
                    .map_err(database_error)?;

                // Report held/newly_held ACCURATELY (issue #747). A
                // `hold_until` already in the past writes the columns but places
                // no ACTIVE hold. So a direct core/CLI caller never gets a false
                // `held: true`. The HTTP handler rejects a past `hold_until`
                // with 400 before this point. This is the belt-and-braces
                // core-layer guard.
                let active = legal_hold_active(Some(now), hold_until, now);

                Ok(LegalHoldOutcome {
                    execution_id: exec_id.to_string(),
                    held: active,
                    legal_hold_reason: stored_reason.map(str::to_string),
                    legal_hold_actor: Some(actor.to_string()),
                    legal_hold_set_at: Some(now),
                    legal_hold_until: hold_until,
                    newly_held: active,
                    released: false,
                })
            }),
        )
        .await
    }

    /// Release a per-execution legal hold (issue #747). Shard-local.
    ///
    /// Idempotent: NULLs all four columns. `released = true` when a hold was
    /// previously set (regardless of whether it had already expired),
    /// `released = false` when the execution carried no hold at all (no-op).
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NotFound`] when the execution does not exist (→ 404).
    /// - [`HarvestError::ShardUnavailable`] when the row was sealed by a
    ///   shard rebalance under the lock (issue #1405). Nothing is cleared.
    ///   Prefer [`crate::shard_rebalance::release_legal_hold_forwarded`],
    ///   which retries this for you.
    /// - [`HarvestError::Database`] on any persistence failure.
    pub async fn release_legal_hold(
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        _now: Timestamp,
    ) -> HarvestResult<LegalHoldOutcome> {
        // Read + update in one transaction (issue #747 MINOR 1) so the
        // `FOR UPDATE` lock holds across the clear, serializing against a
        // concurrent set/release.
        Box::pin(
            conn.transaction::<LegalHoldOutcome, HarvestError, _>(async |conn| {
                let (set_at, _until, _reason, _actor, migrated_to_shard) =
                    load_hold_for_update(conn, exec_id).await?;
                refuse_if_sealed(exec_id, migrated_to_shard)?;

                let was_set = set_at.is_some();
                if was_set {
                    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                        .set((
                            SetExt(
                                harvest_workflow_executions_ext::legal_hold_set_at.eq::<Option<
                                    crate::time::sql::SqlTimestamp,
                                >>(
                                    None
                                ),
                            ),
                            harvest_workflow_executions::legal_hold_until.eq::<Option<
                                crate::time::sql::SqlTimestamp,
                            >>(
                                None
                            ),
                            SetExt(
                                harvest_workflow_executions_ext::legal_hold_reason
                                    .eq::<Option<String>>(None),
                            ),
                            SetExt(
                                harvest_workflow_executions_ext::legal_hold_actor
                                    .eq::<Option<String>>(None),
                            ),
                        ))
                        .execute(conn)
                        .await
                        .map_err(database_error)?;
                }

                Ok(LegalHoldOutcome {
                    execution_id: exec_id.to_string(),
                    held: false,
                    legal_hold_reason: None,
                    legal_hold_actor: None,
                    legal_hold_set_at: None,
                    legal_hold_until: None,
                    newly_held: false,
                    released: was_set,
                })
            }),
        )
        .await
    }
}

#[cfg(feature = "db")]
pub use legal_hold_db::{release_legal_hold, set_legal_hold};
