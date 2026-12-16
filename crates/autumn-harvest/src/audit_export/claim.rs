//! The cursor row and the claim of a batch (transaction 1).
//!
//! The claim does no network I/O and holds no lock across it.

use super::wire::AuditExportRecord;
use super::wire::MAX_EXPORT_BATCH_SIZE;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

/// What a successful claim hands back to the delivery step.
#[cfg(feature = "db")]
#[derive(Debug, Clone)]
pub struct ClaimedBatch {
    /// The shard this batch belongs to.
    pub shard: i32,
    /// The epoch the post-delivery write must be guarded on.
    pub claim_epoch: i64,
    /// Failure count before this attempt, threaded into
    /// [`classify_export_outcome`](super::classify_export_outcome).
    pub consecutive_failures: i32,
    /// Records to deliver, ascending by `seq`. Never empty — a claim with
    /// nothing to send is released instead.
    pub records: Vec<AuditExportRecord>,
    /// When this claim's database lease expires — the same `lease_until`
    /// written to the cursor row inside the claim transaction.
    ///
    /// Delivery is bounded by what **remains** of this, not by the full lease
    /// (issue #953). The lease starts running when the claim commits.
    /// Serializing the batch and reaching the sink consume some of it. A sink
    /// call bounded by the whole lease can outlive the row lease. Another
    /// exporter can then reclaim the shard and bump the epoch, so this
    /// attempt's acknowledgement is refused. With sink latency near the lease,
    /// that repeats indefinitely. The cursor never advances and the sink gets
    /// the same batch over and over.
    pub lease_until: Timestamp,
}

/// Create this shard's cursor row if it does not exist, and heartbeat it if it
/// does. **Never reactivates a retired cursor** — see issue #1273.
///
/// Not seeded by the migration, because a shard's database cannot know its
/// own shard id. See the migration's comment, and
/// `replication::ensure_generation_row` for the same pattern in #954.
///
/// **`updated_at` doubles as an exporter heartbeat** (issue #953). It is
/// written on every scanner tick, including ticks that claim nothing. So a
/// fresh `updated_at` means "an exporter is running against this shard right
/// now". That is durable, shared state that a *different process* can read.
/// It lets [`crate::audit::purge_old_audit_records`] protect unexported rows
/// in a split web/worker deployment. There the process running retention may
/// have no sink configured, so it cannot answer the question locally.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn ensure_cursor_row(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
) -> crate::error::HarvestResult<()> {
    use diesel_async::RunQueryDsl;

    // Two defences for the sequence high-water mark. A receiver dedupes on
    // `(shard, seq)`. Re-issuing a pair that names a *different* record is the
    // one way to make it discard genuine audit events.
    //
    // 1. The row is retired rather than deleted ([`decommission_cursor`]), so
    //    `last_assigned_seq` survives even when retention later purges every
    //    stamped row (issue #953).
    // 2. The INSERT arm still seeds from `MAX(export_seq)` rather than 0. That
    //    covers the paths where the row genuinely went missing anyway: a
    //    manual DELETE, a partial restore. Restarting at 0 there would also violate
    //    the cursor's `last_acked_seq <= last_assigned_seq` CHECK the moment a
    //    retained batch is acknowledged.
    //
    // On a fresh INSERT `last_acked_seq` stays 0. So a cursor rebuilt from
    // stamped rows re-delivers them rather than assuming they shipped. That is
    // at-least-once, deduped by the receiver on a now-stable pair. It errs
    // toward re-export over silent loss.
    //
    // The ON CONFLICT arm is guarded by `WHERE retired_at IS NULL` (issue
    // #1273). This call used to clear `retired_at` unconditionally.
    //
    // That was a race. A scanner tick reads its config, then calls this
    // function, with no lock held in between. A tick already under way when
    // an operator runs [`decommission_cursor`] can still reach this call
    // afterwards, and used to silently un-retire the shard.
    //
    // Postgres checks an `ON CONFLICT DO UPDATE ... WHERE` predicate under
    // the same lock that resolves the conflict. So this is race-free by
    // construction: whichever of this call and a decommission commits first
    // wins, and a retired row is now a no-op here. It gets no heartbeat and
    // no un-retire.
    //
    // Resuming a retired shard is [`reactivate_cursor`]: an explicit, audited
    // operator action, not a side effect of the exporter noticing new work.
    //
    // A rebuilt row has no chain state. The next keyed claim seeds it from the
    // stored rows, inside its own transaction (issue #1838).
    diesel::sql_query(
        "INSERT INTO harvest_audit_export_cursor (shard_id, last_assigned_seq) \
         SELECT $1, COALESCE(MAX(export_seq), 0) FROM harvest_audit_log \
         ON CONFLICT (shard_id) DO UPDATE SET updated_at = NOW() \
         WHERE harvest_audit_export_cursor.retired_at IS NULL",
    )
    .bind::<diesel::sql_types::Integer, _>(shard_id)
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;
    Ok(())
}

/// The `MAX(export_seq)` read back from the sequence-assignment statement —
/// the high-water mark of sequences actually handed out.
#[cfg(feature = "db")]
#[derive(diesel::QueryableByName)]
struct HighWater {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    high_water: i64,
}

/// Claim a shard for export: assign sequences to newly-visible audit rows and
/// load the next batch, all under the cursor row's lock.
///
/// This is transaction 1 of the two-transaction shape (#605). It takes the
/// cursor row lock, does only local work, and commits **before** any network
/// I/O. No row lock is ever held across a sink call.
///
/// Returns `Ok(None)` when the shard is not due (backing off), is already
/// leased by another exporter, or has nothing to deliver.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn claim_shard(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    batch_size: i64,
    lease: std::time::Duration,
    now: Timestamp,
) -> crate::error::HarvestResult<Option<ClaimedBatch>> {
    claim_shard_chained(conn, shard_id, batch_size, lease, now, None).await
}

/// [`claim_shard`], and stamp the audit hash chain with `chain_key`
/// (issue #1838).
///
/// The chain covers exactly the rows this claim sequences. It is stamped in
/// the same transaction, under the same cursor row lock, so two exporters
/// can never fork the chain. `None` stamps no chain, as [`claim_shard`].
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)] // claim + assign + load is one atomic unit
pub async fn claim_shard_chained(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    batch_size: i64,
    lease: std::time::Duration,
    now: Timestamp,
    chain_key: Option<&crate::audit_chain::AuditChainKey>,
) -> crate::error::HarvestResult<Option<ClaimedBatch>> {
    use diesel::prelude::*;
    use diesel_async::AsyncConnection;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_export_cursor::dsl as cur;
    use crate::schema::harvest_audit_log::dsl as log;

    let batch_size = batch_size.clamp(1, MAX_EXPORT_BATCH_SIZE);
    let lease = jiff::SignedDuration::try_from(lease)
        .unwrap_or_else(|_| jiff::SignedDuration::from_secs(60));
    let lease_until = now.checked_add(lease).unwrap_or(Timestamp::MAX);

    Box::pin(
        conn.transaction::<Option<ClaimedBatch>, crate::error::HarvestError, _>(async |conn| {
            let cursor: Option<crate::models::AuditExportCursor> = cur::harvest_audit_export_cursor
                .find(shard_id)
                .select(crate::models::AuditExportCursor::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?;

            let Some(cursor) = cursor else {
                return Ok(None);
            };

            // A retired cursor is inert (issue #953; issue #1273).
            // `export_once_on_conn` calls `ensure_cursor_row` first. That
            // call never un-retires a row. So a decommissioned shard reaches
            // this check on every tick, not just in a narrow race window.
            //
            // A decommission that commits between `ensure_cursor_row` and
            // this locked read hits the same check. Without it, the scanner
            // would take a new claim and deliver a batch after the
            // retirement. Bumping the epoch on retirement only invalidates
            // claims taken *before* it. So this is the other half of that
            // fix. It matters because retention may purge the shard's
            // records the moment it is retired.
            if cursor.retired_at.is_some() {
                return Ok(None);
            }

            // The shard backs off after a sink failure, or an exporter holds a
            // live lease. That exporter may be this one, on a previous tick
            // whose HTTP call has not returned. Either way this shard is not
            // ours right now.
            if cursor.next_attempt_at > now {
                return Ok(None);
            }
            if cursor.lease_until.is_some_and(|until| until > now) {
                return Ok(None);
            }

            // ── Assign sequences to rows that are now visible ──────────────
            //
            // Ordered by `(occurred_at, id)` only for a stable, index-backed
            // scan. Correctness does NOT depend on that order matching commit
            // order. A row that commits later is still `NULL` here and gets a
            // later sequence on a later tick. That is why the exporter stamps
            // the sequence, not a `BIGSERIAL` before commit. See the module
            // docs.
            //
            // The high-water mark is read back from the rows actually stamped
            // (`MAX(export_seq)`), never inferred from the affected row count
            // (issue #953). The two diverge if a row in the CTE's snapshot
            // disappears before the UPDATE takes its lock. A high-water mark
            // one short of the highest sequence would let the NEXT tick
            // reissue that sequence to a different record. Two audit records
            // would then share a `(shard, seq)`, and a receiver deduping on
            // that key silently drops one.
            //
            // The outer `AND a.export_seq IS NULL` repeats the CTE's
            // predicate under the row lock for the same reason. Without it,
            // the UPDATE would overwrite a sequence another writer assigned
            // between the CTE's evaluation and the lock.
            let assigned: HighWater = diesel::sql_query(
                "WITH claimed AS ( \
                     SELECT id, row_number() OVER (ORDER BY occurred_at, id) AS rn \
                     FROM harvest_audit_log \
                     WHERE export_seq IS NULL \
                     ORDER BY occurred_at, id \
                     LIMIT $2 \
                 ), stamped AS ( \
                     UPDATE harvest_audit_log a \
                     SET export_seq = $1 + claimed.rn \
                     FROM claimed \
                     WHERE a.id = claimed.id AND a.export_seq IS NULL \
                     RETURNING a.export_seq \
                 ) \
                 SELECT COALESCE(MAX(export_seq), $1) AS high_water FROM stamped",
            )
            .bind::<diesel::sql_types::BigInt, _>(cursor.last_assigned_seq)
            .bind::<diesel::sql_types::BigInt, _>(batch_size)
            .get_result(conn)
            .await
            .map_err(crate::error::database_error)?;

            let last_assigned_seq = assigned.high_water.max(cursor.last_assigned_seq);

            // ── Stamp the hash chain over the rows just sequenced ─────────
            //
            // Rows sequenced on an earlier tick keep whatever they had. So a
            // key set later starts the chain at the next sequence.
            let stamped = match chain_key {
                Some(key) if last_assigned_seq > cursor.last_assigned_seq => {
                    // Extend only a checkpoint the key accepts. Otherwise a
                    // writer could move the head and have it re-signed.
                    match crate::audit_chain::chain_anchor(conn, &cursor, key).await? {
                        Ok(anchor) => crate::audit_chain::stamp_chain(
                            conn,
                            shard_id,
                            key.secret(),
                            cursor.last_assigned_seq,
                            last_assigned_seq,
                            &anchor,
                        )
                        .await?
                        .map(|stamped| (key, stamped, anchor.start_seq)),
                        Err(crate::audit_chain::ChainRefusal::Checkpoint) => {
                            tracing::error!(
                                shard_id,
                                "the audit chain checkpoint is missing or does not verify; \
                                 new rows stay unchained until an operator calls \
                                 audit_chain::reanchor_shard_chain"
                            );
                            None
                        }
                        Err(crate::audit_chain::ChainRefusal::SharedDatabase) => {
                            tracing::error!(
                                shard_id,
                                "the audit chain is off: another shard's live export cursor \
                                 shares this database, so the two share the export_seq space"
                            );
                            None
                        }
                    }
                }
                _ => None,
            };
            // The keyed checkpoint moves with the head (issue #1838).
            let checkpoint = stamped.map(|(key, stamped, start_seq)| {
                let checkpoint = crate::audit_chain::ChainCheckpoint {
                    start_seq: start_seq.unwrap_or(stamped.first_seq),
                    head_seq: stamped.head_seq,
                    head: stamped.head,
                    newest_at: stamped.newest_at,
                };
                (checkpoint, key)
            });

            // ── Load the batch to deliver ─────────────────────────────────
            //
            // Everything above the cursor, not merely what was just assigned.
            // A retry after a failed delivery and a redrive that rewound the
            // cursor both re-send already-sequenced records. Reading by
            // `export_seq` (never re-stamping) is what makes a re-export
            // byte-identical (AC6).
            let rows: Vec<crate::models::AuditExportRow> = log::harvest_audit_log
                .filter(log::export_seq.gt(cursor.last_acked_seq))
                .select(crate::models::AuditExportRow::as_select())
                .order(log::export_seq.asc())
                .limit(batch_size)
                .load(conn)
                .await
                .map_err(crate::error::database_error)?;

            if last_assigned_seq != cursor.last_assigned_seq {
                diesel::update(cur::harvest_audit_export_cursor.find(shard_id))
                    .set((
                        cur::last_assigned_seq.eq(last_assigned_seq),
                        cur::updated_at.eq(now.to_diesel()),
                    ))
                    .execute(conn)
                    .await
                    .map_err(crate::error::database_error)?;
                if let Some((checkpoint, key)) = checkpoint {
                    crate::audit_chain::write_checkpoint(conn, shard_id, &checkpoint, key).await?;
                }
            }

            if rows.is_empty() {
                return Ok(None);
            }

            let claim_epoch = cursor.claim_epoch + 1;
            diesel::update(cur::harvest_audit_export_cursor.find(shard_id))
                .set((
                    cur::claim_epoch.eq(claim_epoch),
                    cur::lease_until.eq(Some(lease_until).to_diesel()),
                    cur::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;

            // `export_seq` is non-NULL by the filter above. A row without one
            // is skipped, not exported with a fabricated sequence.
            let records = rows
                .into_iter()
                .filter_map(|row| AuditExportRecord::from_row(shard_id, row))
                .collect::<Vec<_>>();

            if records.is_empty() {
                return Ok(None);
            }

            Ok(Some(ClaimedBatch {
                shard: shard_id,
                claim_epoch,
                consecutive_failures: cursor.consecutive_failures,
                records,
                lease_until,
            }))
        }),
    )
    .await
}
