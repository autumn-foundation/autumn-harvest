//! Redrive: rewind the cursor and count what it can recover.

#[cfg(feature = "db")]
use super::decisions::RewindOutcome;
#[cfg(feature = "db")]
use super::decisions::resolve_rewind;
use jiff::Timestamp;
#[cfg(feature = "db")]
use jiff_diesel::ToDiesel;

/// Audit operation: Rewound a shard's audit-export cursor so already-delivered
/// audit records are re-exported to the SIEM sink (issue #953).
///
/// The redrive is itself a privileged action, so it produces an audit record.
/// It re-ships records, and an auditor will ask about a cursor an operator can
/// move. A rewind only moves a cursor BACKWARDS. The route refuses a forward
/// request rather than recording one.
pub const OP_AUDIT_EXPORT_REDRIVE: &str = "audit_export.redrive";

/// What an operator asked the cursor to be rewound to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RewindRequest {
    /// Rewind to an explicit sequence: records with `seq > n` re-export.
    Seq(i64),
    /// Rewind so that every record that occurred at or after this instant
    /// re-exports.
    Before(Timestamp),
}

/// Rewind a shard's export cursor so already-delivered records re-export
/// (AC6), after sink-side data loss.
///
/// Re-exported records are **byte-identical**. `export_seq` is never
/// re-stamped. So a record carries the same `(shard, seq)` and the same JSON
/// on every delivery, and the receiver dedupes.
///
/// The cursor may only ever move **backwards** — see [`resolve_rewind`].
/// Bumps `claim_epoch` and clears the lease, so a delivery already in flight
/// when the rewind lands cannot acknowledge over it.
///
/// Opens its own transaction. A caller that must commit the rewind together
/// with something else should open the transaction itself and call
/// [`rewind_cursor_locked`]. The management route does this to pair the
/// rewind with its own audit record. So a rewind can never be applied
/// unaudited.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn rewind_cursor(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    request: RewindRequest,
    now: Timestamp,
) -> crate::error::HarvestResult<RewindOutcome> {
    use diesel_async::AsyncConnection;

    Box::pin(
        conn.transaction::<RewindOutcome, crate::error::HarvestError, _>(async |conn| {
            rewind_cursor_locked(conn, shard_id, request, now).await
        }),
    )
    .await
}

/// [`rewind_cursor`] without the surrounding transaction.
///
/// Takes the cursor row's `FOR UPDATE` lock and applies the rewind, but leaves
/// the commit to the caller. So a caller can bind the rewind to another write
/// in the same unit. The management route uses this to write its
/// `audit_export.redrive` record *before* committing, which makes an applied
/// but unaudited redrive unrepresentable rather than merely unlikely.
///
/// **Must be called inside a transaction.** On an autocommit connection each
/// statement commits independently and the atomicity this exists to provide is
/// gone.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn rewind_cursor_locked(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    request: RewindRequest,
    now: Timestamp,
) -> crate::error::HarvestResult<RewindOutcome> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_export_cursor::dsl as cur;
    use crate::schema::harvest_audit_log::dsl as log;

    {
        {
            let cursor: Option<crate::models::AuditExportCursor> = cur::harvest_audit_export_cursor
                .find(shard_id)
                .select(crate::models::AuditExportCursor::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?;

            // A *retired* cursor is not a rewindable one (issue #953). The row
            // now outlives a decommission so its sequence high-water mark
            // survives. But retention deliberately ignores retired cursors and
            // is free to purge the very records a rewind would target. No
            // exporter is running to ship them either.
            // Answering 200 "rewound" there is a promise the system cannot
            // keep. So a retired shard is reported exactly as an unconfigured
            // one was before the row began to persist.
            let Some(cursor) = cursor.filter(|c| c.retired_at.is_none()) else {
                return Ok(RewindOutcome::NotConfigured);
            };

            let requested = match request {
                RewindRequest::Seq(seq) => seq,
                RewindRequest::Before(instant) => {
                    // The LOWEST sequence among records that occurred at or
                    // after `instant`, minus one -- never `MAX(seq)` over the
                    // records *before* it (issue #953).
                    //
                    // The two are not equivalent, and the difference is the
                    // same hazard this whole design is built around.
                    // `occurred_at` is transaction START time. So a
                    // long-running request's audit row can carry an earlier
                    // `occurred_at` than a row that committed sooner, yet be
                    // sequenced later. Taking the max over the "before" side
                    // would then land ABOVE records the operator asked to
                    // re-export. They would silently never be re-sent. That is
                    // the exact skew the forward path is immune to,
                    // reintroduced in the recovery path.
                    //
                    // Anchoring on the "at or after" side is monotone in the
                    // safe direction. Any skew makes the rewind reach FURTHER
                    // back. That costs duplicate deliveries the receiver
                    // dedupes on `(shard, seq)`, never a missing record. No
                    // sequenced record at or after the instant means there is
                    // nothing to re-export from there, so the cursor stays put.
                    //
                    // This MIN sees only SURVIVING rows. Retention may have
                    // purged the earliest records at or after `instant`.
                    // `redrive_window_truncated` reports that case from the
                    // purge watermark (issue #1508).
                    let lowest: Option<Option<i64>> = log::harvest_audit_log
                        .filter(log::occurred_at.ge(instant.to_diesel()))
                        .filter(log::export_seq.is_not_null())
                        .select(diesel::dsl::min(log::export_seq))
                        .first(conn)
                        .await
                        .optional()
                        .map_err(crate::error::database_error)?;
                    lowest
                        .flatten()
                        .map_or(cursor.last_acked_seq, |seq| seq.saturating_sub(1))
                }
            };

            let outcome = resolve_rewind(cursor.last_acked_seq, requested);
            if let RewindOutcome::Rewound { to, .. } = outcome {
                diesel::update(cur::harvest_audit_export_cursor.find(shard_id))
                    .set((
                        cur::last_acked_seq.eq(to),
                        // Invalidate any in-flight delivery's acknowledgement.
                        cur::claim_epoch.eq(cursor.claim_epoch + 1),
                        cur::lease_until.eq(None::<crate::time::sql::SqlTimestamp>),
                        // Re-export immediately rather than serving out a backoff
                        // that belonged to a since-resolved sink failure.
                        cur::next_attempt_at.eq(now.to_diesel()),
                        cur::consecutive_failures.eq(0),
                        cur::last_error.eq(None::<String>),
                        cur::updated_at.eq(now.to_diesel()),
                    ))
                    .execute(conn)
                    .await
                    .map_err(crate::error::database_error)?;
            }
            Ok(outcome)
        }
    }
}

/// Rows still present that a [`RewindOutcome::Rewound`] window can actually
/// redeliver.
///
/// Counts `harvest_audit_log` rows with `to < export_seq <= from`. A retention
/// sweep does not take the cursor row's `FOR UPDATE` lock (issue #1267). It
/// can read the pre-rewind cursor and purge part of this window. The rewind
/// then still commits a lower one. `from - to` is the count the redrive was
/// asked for; this function is the count it can actually deliver. A caller
/// compares the two to report a gap instead of a recovery the database
/// cannot back up.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn count_redrive_recoverable(
    conn: &mut diesel_async::AsyncPgConnection,
    from: i64,
    to: i64,
) -> crate::error::HarvestResult<i64> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_log::dsl as log;

    log::harvest_audit_log
        .filter(log::export_seq.gt(to))
        .filter(log::export_seq.le(from))
        .count()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)
}

/// `(recoverable_records, already_purged_records)` for a
/// [`rewind_cursor_locked`] outcome (issue #1267).
///
/// `(0, 0)` for [`RewindOutcome::NoOp`] and [`RewindOutcome::NotConfigured`]:
/// a refused rewind moved nothing, so there is no window to measure. For
/// [`RewindOutcome::Rewound`], see [`count_redrive_recoverable`].
///
/// Exact for a [`RewindRequest::Seq`] rewind: `to` is the operator's own
/// number, independent of what still exists. For a [`RewindRequest::Before`]
/// rewind, `to` comes from surviving rows, so this count misses a purged
/// prefix. [`redrive_window_truncated`] covers that case (issue #1508).
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn redrive_recovery_counts(
    conn: &mut diesel_async::AsyncPgConnection,
    outcome: RewindOutcome,
) -> crate::error::HarvestResult<(i64, i64)> {
    let RewindOutcome::Rewound { from, to } = outcome else {
        return Ok((0, 0));
    };
    let recoverable = count_redrive_recoverable(conn, from, to).await?;
    Ok((recoverable, (from - to - recoverable).max(0)))
}

/// Whether retention already purged records the redrive named (issue #1508).
///
/// A [`RewindRequest::Before`] window comes from surviving rows only. A purged
/// row leaves nothing to count. Retention therefore records the latest
/// `occurred_at` it purged in `harvest_audit_purge_watermark`. The window is
/// truncated when that value is at or after the requested instant.
///
/// The watermark is database-wide, like the `Before` resolver. Shards that
/// share a database share it, so the flag can be `true` for a shard that
/// lost nothing. A purge that commits after this check is not seen. A purge
/// from before the migration left no trace.
///
/// Always `false` for [`RewindRequest::Seq`]: `to` there is the operator's own
/// number, so `already_purged_records` is exact. Always `false` for
/// [`RewindOutcome::NotConfigured`], which has no window.
///
/// The watermark shows that a record at or after the instant is gone. It does
/// not show where that record sat in the window, and it does not count them.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn redrive_window_truncated(
    conn: &mut diesel_async::AsyncPgConnection,
    request: RewindRequest,
    outcome: RewindOutcome,
) -> crate::error::HarvestResult<bool> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_purge_watermark::dsl as mark;

    let RewindRequest::Before(instant) = request else {
        return Ok(false);
    };
    if matches!(outcome, RewindOutcome::NotConfigured) {
        return Ok(false);
    }
    mark::harvest_audit_purge_watermark
        .filter(mark::max_purged_occurred_at.ge(instant.to_diesel()))
        .count()
        .get_result::<i64>(conn)
        .await
        .map(|n| n > 0)
        .map_err(crate::error::database_error)
}
