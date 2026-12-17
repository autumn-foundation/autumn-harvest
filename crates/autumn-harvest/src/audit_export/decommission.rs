//! Decommission and reactivation of a shard cursor (issue #1273).

#[cfg(feature = "db")]
use jiff::Timestamp;
#[cfg(feature = "db")]
use jiff_diesel::ToDiesel;

/// Audit operation: Retired a shard's audit-export cursor, permitting
/// retention to purge its aged records (issue #953, issue #1273).
///
/// This discards the compliance guarantee over any record the shard had not
/// yet shipped. An auditor must be able to name who authorised that, so the
/// route is admin-gated and audited like every other privileged action here.
pub const OP_AUDIT_EXPORT_DECOMMISSION: &str = "audit_export.decommission";
/// Audit operation: Reactivated a shard's retired audit-export cursor
/// (issue #1273).
///
/// The inverse of [`OP_AUDIT_EXPORT_DECOMMISSION`]. Resuming export used to
/// be an implicit side effect of the exporter's next scanner tick. It is now
/// its own explicit, audited operator action, for the same reason
/// retirement is: an auditor must name who decided to resume it.
pub const OP_AUDIT_EXPORT_REACTIVATE: &str = "audit_export.reactivate";

/// Result of resolving a decommission or reactivate request against the live
/// cursor. The two share a shape because they are inverse transitions of the
/// same state machine — see issue #1273.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecommissionOutcome {
    /// The cursor moved from active to retired.
    Retired,
    /// The cursor was already retired. Idempotent: no write happened.
    AlreadyRetired,
    /// No cursor exists for this shard. There is nothing to retire.
    NotConfigured,
}

/// The reactivate-side counterpart of [`DecommissionOutcome`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReactivateOutcome {
    /// The cursor moved from retired back to active.
    Reactivated,
    /// The cursor was already active. Idempotent: no write happened.
    AlreadyActive,
    /// No cursor exists for this shard. There is nothing to reactivate.
    NotConfigured,
}

/// Retire a shard's export cursor, re-enabling audit retention there.
///
/// Opens its own transaction. The management route pairs the retirement with
/// its own audit record, so it uses [`decommission_cursor_locked`] instead —
/// see that function.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn decommission_cursor(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    now: Timestamp,
) -> crate::error::HarvestResult<DecommissionOutcome> {
    use diesel_async::AsyncConnection;

    Box::pin(
        conn.transaction::<DecommissionOutcome, crate::error::HarvestError, _>(async |conn| {
            decommission_cursor_locked(conn, shard_id, now).await
        }),
    )
    .await
}

/// [`decommission_cursor`] without the surrounding transaction.
///
/// The **explicit decommission step** for audit export (issue #953). While a
/// cursor row exists, [`crate::audit::purge_old_audit_records`] will not
/// delete a record that shard still owes the sink. The row's presence, not a
/// timeout, says "an exporter is responsible for this shard".
///
/// This replaced a 24-hour heartbeat TTL. A TTL cannot tell "export was
/// intentionally removed" from "the worker has been down since Friday". It
/// used to resolve that ambiguity by *deleting audit records*. That is the one
/// outcome this feature exists to prevent, and it arrived precisely during an
/// outage. Unbounded table growth is the strictly better failure. It is loud
/// (`harvest.audit.export_lag`, the `last_error` on `GET /admin/audit-export`).
/// The genuine unexported backlog bounds it, not the whole table, because
/// fully-acknowledged records are purged normally. And it is *reversible*;
/// deleted audit records are not.
///
/// So retiring an export configuration is an operator action, not an inferred
/// one. See `docs/audit-export.md`.
///
/// The row is **retired, never deleted** (issue #953).
/// `last_assigned_seq` has to outlive the audit rows themselves, and retiring
/// the cursor is precisely what lets retention purge them. A recreated cursor
/// seeds from `MAX(export_seq)`. That preserves the counter only while at
/// least one stamped row survives. So a decommission followed by a full purge
/// would reset it to 0. It would then re-issue `(shard, seq)` pairs the SIEM
/// still holds against different records. Keeping the row makes the
/// high-water mark durable independently of retention.
///
/// Reversible via [`reactivate_cursor`], an explicit, audited operator action
/// that resumes from the preserved `last_assigned_seq`. Records purged while
/// retired are gone and are not re-delivered — `last_acked_seq` is preserved
/// too.
///
/// **Must be called inside a transaction.** On an autocommit connection the
/// row lock below is released before the caller can pair it with anything.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn decommission_cursor_locked(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    now: Timestamp,
) -> crate::error::HarvestResult<DecommissionOutcome> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_export_cursor::dsl as cur;

    let cursor: Option<crate::models::AuditExportCursor> = cur::harvest_audit_export_cursor
        .find(shard_id)
        .select(crate::models::AuditExportCursor::as_select())
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    let Some(cursor) = cursor else {
        return Ok(DecommissionOutcome::NotConfigured);
    };
    if cursor.retired_at.is_some() {
        return Ok(DecommissionOutcome::AlreadyRetired);
    }

    // Bumping `claim_epoch` invalidates any delivery still in flight (issue
    // #953). `apply_outcome` is guarded on `(shard_id, claim_epoch)` alone.
    // Without this bump, an attempt claimed before the retirement could land
    // after it. It could advance the cursor or write backoff state onto a row
    // that the status route reports as a frozen `RETIRED` snapshot. It would
    // also race retention, which may purge the shard the moment it is retired.
    // Clearing `lease_until` in the same statement means the row does not also
    // read as mid-delivery.
    diesel::update(cur::harvest_audit_export_cursor.find(shard_id))
        .set((
            cur::retired_at.eq(Some(now).to_diesel()),
            cur::updated_at.eq(now.to_diesel()),
            cur::claim_epoch.eq(cursor.claim_epoch + 1),
            cur::lease_until.eq(None::<crate::time::sql::SqlTimestamp>),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(DecommissionOutcome::Retired)
}

/// Reactivate a shard's retired export cursor.
///
/// Opens its own transaction. The management route pairs the reactivation
/// with its own audit record, so it uses [`reactivate_cursor_locked`] instead
/// — see that function.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn reactivate_cursor(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    now: Timestamp,
) -> crate::error::HarvestResult<ReactivateOutcome> {
    use diesel_async::AsyncConnection;

    Box::pin(
        conn.transaction::<ReactivateOutcome, crate::error::HarvestError, _>(async |conn| {
            reactivate_cursor_locked(conn, shard_id, now).await
        }),
    )
    .await
}

/// [`reactivate_cursor`] without the surrounding transaction.
///
/// The **explicit reactivate step** for audit export (issue #1273). It
/// resumes a shard [`decommission_cursor_locked`] retired, from the
/// preserved `last_assigned_seq`. New records continue the sequence, rather
/// than re-issuing numbers a receiver already holds against different
/// records.
///
/// This used to happen as a side effect of [`ensure_cursor_row`](super::ensure_cursor_row): the next
/// scanner tick after a re-enable un-retired the row on its own. That made
/// resumption racy and silent. A scanner tick already under way when an
/// operator retired a shard could un-retire it moments later. Neither
/// transition left a record of who asked for it. Reactivation is now its
/// own operator action, audited exactly like [`decommission_cursor_locked`].
///
/// **Must be called inside a transaction.** On an autocommit connection the
/// row lock below is released before the caller can pair it with anything.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn reactivate_cursor_locked(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    now: Timestamp,
) -> crate::error::HarvestResult<ReactivateOutcome> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_export_cursor::dsl as cur;

    let cursor: Option<crate::models::AuditExportCursor> = cur::harvest_audit_export_cursor
        .find(shard_id)
        .select(crate::models::AuditExportCursor::as_select())
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    let Some(cursor) = cursor else {
        return Ok(ReactivateOutcome::NotConfigured);
    };
    if cursor.retired_at.is_none() {
        return Ok(ReactivateOutcome::AlreadyActive);
    }

    // Bumps `claim_epoch` for the same reason decommission does: every
    // lifecycle transition invalidates a delivery attempt claimed under an
    // older one. No claim can be outstanding on a retired row today, since
    // a retired cursor is not claimable. So this guards a future change to
    // that rule, not a live hazard.
    diesel::update(cur::harvest_audit_export_cursor.find(shard_id))
        .set((
            cur::retired_at.eq(None::<crate::time::sql::SqlTimestamp>),
            cur::updated_at.eq(now.to_diesel()),
            cur::claim_epoch.eq(cursor.claim_epoch + 1),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(ReactivateOutcome::Reactivated)
}
