//! Apply a delivery outcome to the cursor (transaction 2).

use super::decisions::ExportOutcome;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

/// Apply a delivery outcome to a shard's cursor.
///
/// Every write is guarded on `claim_epoch = $epoch`. Take an attempt whose
/// sink call outlived its lease, and whose batch a later claim already
/// re-delivered. It can never apply a stale outcome over the fresher one. A
/// redrive that ran mid-flight bumps the epoch. So the in-flight batch's
/// acknowledgement can never silently undo it.
///
/// Returns `true` when the guarded write applied.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn apply_outcome(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    claim_epoch: i64,
    outcome: &ExportOutcome,
    now: Timestamp,
) -> crate::error::HarvestResult<bool> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_export_cursor::dsl as cur;

    let target = cur::harvest_audit_export_cursor
        .find(shard_id)
        .filter(cur::claim_epoch.eq(claim_epoch));

    let updated = match outcome {
        ExportOutcome::Advance {
            through_seq,
            status,
        } => {
            // Plain assignment, not `GREATEST(...)`. The epoch guard already
            // rules out a stale attempt writing here. A `GREATEST` would defeat
            // a legitimate redrive by re-raising a cursor an operator rewound.
            diesel::update(target)
                .set((
                    cur::last_acked_seq.eq(*through_seq),
                    cur::lease_until.eq(None::<crate::time::sql::SqlTimestamp>),
                    cur::next_attempt_at.eq(now.to_diesel()),
                    cur::consecutive_failures.eq(0),
                    cur::last_status.eq(Some(i32::from(*status))),
                    cur::last_error.eq(None::<String>),
                    cur::last_delivered_at.eq(Some(now).to_diesel()),
                    cur::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?
        }
        ExportOutcome::Backoff {
            next_attempt_at,
            last_status,
            last_error,
            consecutive_failures,
        } => {
            // `last_acked_seq` is deliberately untouched: a failed delivery
            // never advances the cursor, so the same records are re-sent on
            // the next attempt. This is the AC2 "never advances past the
            // failure" invariant, enforced by simply not writing the column.
            diesel::update(target)
                .set((
                    cur::lease_until.eq(None::<crate::time::sql::SqlTimestamp>),
                    cur::next_attempt_at.eq((*next_attempt_at).to_diesel()),
                    cur::consecutive_failures.eq(*consecutive_failures),
                    cur::last_status.eq(last_status.map(i32::from)),
                    cur::last_error.eq(last_error.clone()),
                    cur::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?
        }
    };

    Ok(updated > 0)
}

/// Drop a claim without changing the cursor (nothing was delivered).
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn release_claim(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    claim_epoch: i64,
    now: Timestamp,
) -> crate::error::HarvestResult<()> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_export_cursor::dsl as cur;

    diesel::update(
        cur::harvest_audit_export_cursor
            .find(shard_id)
            .filter(cur::claim_epoch.eq(claim_epoch)),
    )
    .set((
        cur::lease_until.eq(None::<crate::time::sql::SqlTimestamp>),
        cur::updated_at.eq(now.to_diesel()),
    ))
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;
    Ok(())
}
