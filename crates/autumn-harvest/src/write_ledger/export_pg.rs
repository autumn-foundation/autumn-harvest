//! The write ledger export on Postgres (issue #3074).
//!
//! This is the claim and the apply of the ledger stream. The shared code in
//! [`super::chain`] and [`super::export`] stamps the chain and delivers a
//! batch, so this module only reads and writes rows. The `SQLite` twin is
//! `autumn_harvest_sqlite::write_ledger`.
//!
//! The shape is the two-transaction shape of `audit_export`:
//!
//! 1. The claim takes the cursor row `FOR UPDATE`. It stamps a dense seq and
//!    a chain link on the unstamped rows, signs the new checkpoint, takes the
//!    next epoch and sets the lease. It does no network I/O.
//! 2. The delivery holds no lock and no connection.
//! 3. The apply moves the cursor, guarded on the epoch of the claim.
//!
//! The claim locks the rows that it stamps. So a row cannot vanish between
//! the read and the write, and a seq never leaves a hole. A table check
//! sets the seq and the two links together, so a row never has a seq with
//! no link.
//!
//! A ledger row has no shard, so the seq space belongs to the database. So
//! one live cursor exports each database. A shard creates its cursor only
//! when no other live cursor is there. An advisory lock serializes that
//! check, so two first ticks never both create a cursor. An operator insert
//! can still leave two live cursors. The one that sorts first by stream and
//! shard exports, and the other sends nothing. So two shards that share a
//! database never send a row twice, and the stream never stops while the
//! first exporter runs.

use diesel::{
    ExpressionMethods as _, OptionalExtension as _, QueryDsl as _, Queryable, Selectable,
    SelectableHelper as _,
};
use diesel_async::{AsyncConnection as _, AsyncPgConnection, RunQueryDsl as _};
use jiff_diesel::ToDiesel as _;
use uuid::Uuid;

use super::WriteLedgerError;
use super::chain::{
    LedgerChainFold, LedgerChainRefusal, LedgerChainRow, LedgerChainVerifier, LedgerCursorChain,
    add_cursor_findings, ledger_anchor, reanchored_checkpoint,
};
use super::code::LedgerCode;
use super::export::{
    LedgerClaim, LedgerCursorState, WriteLedgerExport, apply_reserve, deliver_ledger_claim,
    ledger_record,
};
use super::pg::{ReadRow, WriteLedgerStoreError};
use crate::audit_chain::{AuditChainKey, ChainCheckpoint, ChainReport, KnownLink};
use crate::audit_export::{ACK_QUERY_BOUND, ExportOutcome, SHARD_ACQUIRE_BOUND};
use crate::completion_callback::CallbackSecret;
use crate::schema::{harvest_write_ledger, harvest_write_ledger_cursor};
use crate::time::Timestamp;

/// Rows that the verifier reads per query.
const VERIFY_PAGE_ROWS: i64 = 1_000;

#[derive(Queryable, Selectable)]
#[diesel(table_name = harvest_write_ledger_cursor)]
#[diesel(check_for_backend(diesel::pg::Pg))]
struct CursorRow {
    last_assigned_seq: i64,
    last_acked_seq: i64,
    claim_epoch: i64,
    lease_until: Option<jiff_diesel::Timestamp>,
    next_attempt_at: jiff_diesel::Timestamp,
    consecutive_failures: i32,
    retired_at: Option<jiff_diesel::Timestamp>,
    chain_head: Option<Vec<u8>>,
    chain_start_seq: Option<i64>,
    chain_head_seq: Option<i64>,
    chain_newest_at: Option<jiff_diesel::Timestamp>,
    chain_mac: Option<Vec<u8>>,
}

impl CursorRow {
    fn into_state(self) -> LedgerCursorState {
        LedgerCursorState {
            last_assigned_seq: self.last_assigned_seq,
            last_acked_seq: self.last_acked_seq,
            claim_epoch: self.claim_epoch,
            lease_until: self.lease_until.map(jiff_diesel::Timestamp::to_jiff),
            next_attempt_at: self.next_attempt_at.to_jiff(),
            consecutive_failures: self.consecutive_failures,
            retired: self.retired_at.is_some(),
            chain: LedgerCursorChain {
                start_seq: self.chain_start_seq,
                head_seq: self.chain_head_seq,
                head: self.chain_head,
                newest_at: self.chain_newest_at.map(jiff_diesel::Timestamp::to_jiff),
                mac: self.chain_mac,
            },
        }
    }
}

/// The cursor of `stream_id` on `shard`, locked when `lock` is set.
async fn read_cursor(
    conn: &mut AsyncPgConnection,
    stream_id: &LedgerCode,
    shard: i32,
    lock: bool,
) -> Result<Option<LedgerCursorState>, WriteLedgerStoreError> {
    use harvest_write_ledger_cursor::dsl as c;
    let query = c::harvest_write_ledger_cursor
        .filter(c::stream_id.eq(stream_id.as_str()))
        .filter(c::shard_id.eq(shard))
        .select(CursorRow::as_select());
    let row = if lock {
        query.for_update().first(conn).await.optional()?
    } else {
        query.first(conn).await.optional()?
    };
    Ok(row.map(CursorRow::into_state))
}

#[derive(diesel::QueryableByName)]
struct Present {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    present: bool,
}

/// Whether a live cursor other than `stream_id` on `shard` is in this
/// database, of any stream. Two such cursors would share the seq space of
/// one table.
async fn other_live_cursor(
    conn: &mut AsyncPgConnection,
    stream_id: &LedgerCode,
    shard: i32,
) -> Result<bool, WriteLedgerStoreError> {
    let row: Present = diesel::sql_query(
        "SELECT EXISTS ( \
             SELECT 1 FROM harvest_write_ledger_cursor \
             WHERE NOT (stream_id = $1 AND shard_id = $2) AND retired_at IS NULL \
         ) AS present",
    )
    .bind::<diesel::sql_types::Text, _>(stream_id.as_str())
    .bind::<diesel::sql_types::Integer, _>(shard)
    .get_result(conn)
    .await?;
    Ok(row.present)
}

/// Whether a live cursor that sorts before `stream_id` on `shard` is in
/// this database. That cursor exports the database, so this one defers.
async fn earlier_live_cursor(
    conn: &mut AsyncPgConnection,
    stream_id: &LedgerCode,
    shard: i32,
) -> Result<bool, WriteLedgerStoreError> {
    let row: Present = diesel::sql_query(
        "SELECT EXISTS ( \
             SELECT 1 FROM harvest_write_ledger_cursor \
             WHERE (stream_id, shard_id) < ($1, $2) AND retired_at IS NULL \
         ) AS present",
    )
    .bind::<diesel::sql_types::Text, _>(stream_id.as_str())
    .bind::<diesel::sql_types::Integer, _>(shard)
    .get_result(conn)
    .await?;
    Ok(row.present)
}

/// Create the cursor of `stream_id` on `shard`, or heartbeat a live one.
///
/// It creates no cursor while another live cursor is in this database. That
/// cursor exports every row, because a row has no shard.
///
/// A new row starts at the highest stamped seq of this database, so a
/// rebuilt cursor never hands out a used seq. Its acknowledged seq starts
/// there too. So it never sends a row that another cursor stamped, under a
/// label that the link of the row does not bind. A retired row stays
/// retired.
///
/// A database-wide advisory lock serializes the provisioning. Two inserts
/// of different shards could each see no live cursor, and both commit. The
/// lock makes the second insert wait for the first commit. Its snapshot
/// then sees the first cursor, so it inserts nothing.
///
/// The snapshot must come after the lock wait, so the provisioning needs
/// READ COMMITTED. With no open transaction, it pins that level on its own
/// `BEGIN`, so a database default of REPEATABLE READ cannot disable the
/// guarantee. Inside a caller transaction, it refuses any other level.
///
/// # Errors
///
/// - [`WriteLedgerStoreError::Database`] when a statement fails.
/// - [`WriteLedgerError::ProvisionIsolation`] when a caller transaction is
///   not READ COMMITTED.
pub async fn ensure_export_cursor(
    conn: &mut AsyncPgConnection,
    stream_id: &LedgerCode,
    shard: i32,
) -> Result<(), WriteLedgerStoreError> {
    if at_top_level(conn) {
        let mut tx = conn.build_transaction().read_committed();
        Box::pin(tx.run::<_, WriteLedgerStoreError, _>(async move |conn| {
            provision_cursor(conn, stream_id, shard).await
        }))
        .await
    } else {
        Box::pin(
            conn.transaction::<_, WriteLedgerStoreError, _>(async move |conn| {
                provision_cursor(conn, stream_id, shard).await
            }),
        )
        .await
    }
}

/// Whether `conn` has no open transaction.
fn at_top_level(conn: &mut AsyncPgConnection) -> bool {
    use diesel_async::{AnsiTransactionManager, TransactionManager};
    matches!(
        <AnsiTransactionManager as TransactionManager<AsyncPgConnection>>::transaction_manager_status_mut(conn)
            .transaction_depth(),
        Ok(None)
    )
}

#[derive(diesel::QueryableByName)]
struct Isolation {
    #[diesel(sql_type = diesel::sql_types::Text)]
    isolation: String,
}

/// Take the provisioning lock. Returns the isolation level of the open
/// transaction.
///
/// The same lock comes first in [`ensure_export_cursor`] and in
/// [`retire_export_cursor`]. Each takes a cursor row only after it. So an
/// operator transaction that retires and then provisions cannot deadlock
/// with a tick.
async fn lock_provisioning(conn: &mut AsyncPgConnection) -> Result<String, WriteLedgerStoreError> {
    let row: Isolation = diesel::sql_query(
        "SELECT current_setting('transaction_isolation') AS isolation \
         FROM (SELECT pg_advisory_xact_lock( \
                   hashtextextended('harvest_write_ledger_cursor:provision', 0))) l",
    )
    .get_result(conn)
    .await?;
    Ok(row.isolation)
}

/// The body of [`ensure_export_cursor`], inside its transaction.
async fn provision_cursor(
    conn: &mut AsyncPgConnection,
    stream_id: &LedgerCode,
    shard: i32,
) -> Result<(), WriteLedgerStoreError> {
    // The lock and the insert are two statements. So the insert reads a
    // snapshot that it takes after the lock.
    if lock_provisioning(conn).await? != "read committed" {
        return Err(WriteLedgerError::ProvisionIsolation.into());
    }
    diesel::sql_query(
        "INSERT INTO harvest_write_ledger_cursor \
             (stream_id, shard_id, last_assigned_seq, last_acked_seq) \
         SELECT $1, $2, m.seq, m.seq \
         FROM (SELECT COALESCE(MAX(export_seq), 0) AS seq FROM harvest_write_ledger) m \
         WHERE NOT EXISTS ( \
             SELECT 1 FROM harvest_write_ledger_cursor \
             WHERE NOT (stream_id = $1 AND shard_id = $2) AND retired_at IS NULL \
         ) \
         ON CONFLICT (stream_id, shard_id) DO UPDATE SET updated_at = NOW() \
         WHERE harvest_write_ledger_cursor.retired_at IS NULL",
    )
    .bind::<diesel::sql_types::Text, _>(stream_id.as_str())
    .bind::<diesel::sql_types::Integer, _>(shard)
    .execute(conn)
    .await?;
    Ok(())
}

/// The primary key and the stamp of one row, as the stamp write binds them.
#[derive(Default)]
struct StampBatch {
    executions: Vec<Uuid>,
    activities: Vec<Uuid>,
    attempts: Vec<i64>,
    indexes: Vec<i32>,
    seqs: Vec<i64>,
    prevs: Vec<Vec<u8>>,
    hashes: Vec<Vec<u8>>,
}

/// Stamp the unstamped rows, oldest first, up to the batch size.
///
/// The caller holds the cursor lock. Returns the new `last_assigned_seq` and
/// the checkpoint, or `None` when no row was stamped.
async fn stamp_rows(
    conn: &mut AsyncPgConnection,
    export: &WriteLedgerExport,
    stream_id: &LedgerCode,
    shard: i32,
    state: &LedgerCursorState,
) -> Result<Option<(i64, ChainCheckpoint)>, WriteLedgerStoreError> {
    use harvest_write_ledger::dsl as l;

    let key = export.chain_key();
    let anchor = match ledger_anchor(key, stream_id, shard, state.last_assigned_seq, &state.chain) {
        Ok(anchor) => anchor,
        Err(refusal) => {
            tracing::error!(
                shard,
                stream = stream_id.as_str(),
                ?refusal,
                "the write ledger chain refuses this claim; new rows stay unstamped until \
                 an operator re-anchors the chain"
            );
            return Ok(None);
        }
    };

    // The rows are locked, so none vanishes between this read and the
    // write. A vanished row would leave a hole in the seq.
    let rows: Vec<ReadRow> = l::harvest_write_ledger
        .filter(l::export_seq.is_null())
        .order((
            l::occurred_at,
            l::workflow_exec_id,
            l::activity_id,
            l::attempt,
            l::entry_index,
        ))
        .limit(export.batch_size())
        .select(ReadRow::as_select())
        .for_update()
        .load(conn)
        .await?;
    if rows.is_empty() {
        return Ok(None);
    }

    let mut fold = LedgerChainFold::new(key, stream_id, shard, state.last_assigned_seq, anchor);
    let mut batch = StampBatch::default();
    for row in rows {
        let stored = row.into_stored()?;
        let link = fold.push(&stored.entry)?;
        batch.executions.push(stored.entry.execution_id.as_uuid());
        batch.activities.push(stored.entry.activity_id.as_uuid());
        batch.attempts.push(i64::from(stored.entry.attempt));
        batch.indexes.push(
            i32::try_from(stored.entry_index).map_err(|_| WriteLedgerError::Row("entry_index"))?,
        );
        batch.seqs.push(link.seq);
        batch.prevs.push(link.prev.to_vec());
        batch.hashes.push(link.hash.to_vec());
    }
    let Some(checkpoint) = fold.checkpoint() else {
        return Ok(None);
    };

    let written = write_stamps(conn, &batch).await?;
    if written != batch.seqs.len() {
        // A row that is gone or stamped would leave a hole. The caller rolls
        // the whole claim back.
        return Err(WriteLedgerError::Row("stamp_count").into());
    }
    write_checkpoint(conn, key, stream_id, shard, fold.last_seq(), &checkpoint).await?;
    Ok(Some((fold.last_seq(), checkpoint)))
}

/// Write the stamps of `batch`. Returns the count of rows written.
async fn write_stamps(
    conn: &mut AsyncPgConnection,
    batch: &StampBatch,
) -> Result<usize, WriteLedgerStoreError> {
    use diesel::sql_types::{Array, BigInt, Bytea, Integer, Uuid as SqlUuid};
    let written = diesel::sql_query(
        "UPDATE harvest_write_ledger l \
         SET export_seq = v.seq, chain_prev = v.prev, chain_hash = v.hash \
         FROM unnest($1, $2, $3, $4, $5, $6, $7) \
              AS v(exec_id, activity_id, attempt, entry_index, seq, prev, hash) \
         WHERE l.workflow_exec_id = v.exec_id AND l.activity_id = v.activity_id \
           AND l.attempt = v.attempt AND l.entry_index = v.entry_index \
           AND l.export_seq IS NULL",
    )
    .bind::<Array<SqlUuid>, _>(&batch.executions)
    .bind::<Array<SqlUuid>, _>(&batch.activities)
    .bind::<Array<BigInt>, _>(&batch.attempts)
    .bind::<Array<Integer>, _>(&batch.indexes)
    .bind::<Array<BigInt>, _>(&batch.seqs)
    .bind::<Array<Bytea>, _>(&batch.prevs)
    .bind::<Array<Bytea>, _>(&batch.hashes)
    .execute(conn)
    .await?;
    Ok(written)
}

/// Move the cursor to `last_assigned_seq` and write `checkpoint` under the
/// active key.
async fn write_checkpoint(
    conn: &mut AsyncPgConnection,
    key: &AuditChainKey,
    stream_id: &LedgerCode,
    shard: i32,
    last_assigned_seq: i64,
    checkpoint: &ChainCheckpoint,
) -> Result<(), WriteLedgerStoreError> {
    use harvest_write_ledger_cursor::dsl as c;
    let chain = LedgerCursorChain::signed(key, stream_id, shard, checkpoint);
    diesel::update(
        c::harvest_write_ledger_cursor
            .filter(c::stream_id.eq(stream_id.as_str()))
            .filter(c::shard_id.eq(shard)),
    )
    .set((
        c::last_assigned_seq.eq(last_assigned_seq),
        c::chain_start_seq.eq(chain.start_seq),
        c::chain_head_seq.eq(chain.head_seq),
        c::chain_head.eq(chain.head),
        c::chain_newest_at.eq(chain.newest_at.map(jiff_diesel::ToDiesel::to_diesel)),
        c::chain_mac.eq(chain.mac),
        c::updated_at.eq(Timestamp::now().to_diesel()),
    ))
    .execute(conn)
    .await?;
    Ok(())
}

/// Claim a batch of `stream_id` on `shard`: transaction 1.
///
/// It stamps a seq and a link on the unstamped rows, then loads the rows
/// above the acknowledged seq. A retry and a redrive read stamped rows, so
/// they send the same bytes. Returns `None` when the cursor is missing,
/// retired, in backoff, leased, or has nothing to send.
///
/// # Errors
///
/// - [`WriteLedgerStoreError::Database`] when a statement fails.
/// - [`WriteLedgerStoreError::Invalid`] when a stored row breaks a rule, or
///   when a stamp would leave a hole. The claim then writes nothing.
pub async fn claim_export_batch(
    conn: &mut AsyncPgConnection,
    export: &WriteLedgerExport,
    stream_id: &LedgerCode,
    shard: i32,
    now: Timestamp,
) -> Result<Option<LedgerClaim>, WriteLedgerStoreError> {
    let lease = jiff::SignedDuration::try_from(export.lease())
        .unwrap_or_else(|_| jiff::SignedDuration::from_secs(60));
    let lease_until = now.checked_add(lease).unwrap_or(Timestamp::MAX);
    Box::pin(
        conn.transaction::<_, WriteLedgerStoreError, _>(async move |conn| {
            use harvest_write_ledger::dsl as l;
            use harvest_write_ledger_cursor::dsl as c;

            let Some(state) = read_cursor(conn, stream_id, shard, true).await? else {
                return Ok(None);
            };
            if !state.is_due(now) {
                return Ok(None);
            }
            if earlier_live_cursor(conn, stream_id, shard).await? {
                // That cursor exports every row of this database. This one
                // stamps and sends nothing, so no row goes out twice.
                tracing::warn!(
                    shard,
                    stream = stream_id.as_str(),
                    refusal = ?LedgerChainRefusal::SharedDatabase,
                    "another live write ledger cursor exports this database, so this one \
                     sends nothing; retire the other cursor if its exporter is gone"
                );
                return Ok(None);
            }
            stamp_rows(conn, export, stream_id, shard, &state).await?;

            let rows: Vec<ReadRow> = l::harvest_write_ledger
                .filter(l::export_seq.gt(state.last_acked_seq))
                .order(l::export_seq.asc())
                .limit(export.batch_size())
                .select(ReadRow::as_select())
                .load(conn)
                .await?;
            if rows.is_empty() {
                return Ok(None);
            }
            let mut records = Vec::with_capacity(rows.len());
            for row in rows {
                records.push(ledger_record(stream_id, shard, row.into_stored()?)?);
            }

            let claim_epoch = state.claim_epoch + 1;
            diesel::update(
                c::harvest_write_ledger_cursor
                    .filter(c::stream_id.eq(stream_id.as_str()))
                    .filter(c::shard_id.eq(shard)),
            )
            .set((
                c::claim_epoch.eq(claim_epoch),
                c::lease_until.eq(Some(lease_until.to_diesel())),
                c::updated_at.eq(now.to_diesel()),
            ))
            .execute(conn)
            .await?;
            Ok(Some(LedgerClaim {
                stream_id: stream_id.clone(),
                shard,
                claim_epoch,
                consecutive_failures: state.consecutive_failures,
                records,
                lease_until,
            }))
        }),
    )
    .await
}

/// Apply a delivery outcome to the cursor: transaction 2.
///
/// Every write is guarded on `claim_epoch`. So an attempt that outlived its
/// lease never applies over a fresher claim. Returns `true` when the write
/// applied.
///
/// # Errors
///
/// [`WriteLedgerStoreError::Database`] when the statement fails.
pub async fn apply_export_outcome(
    conn: &mut AsyncPgConnection,
    stream_id: &LedgerCode,
    shard: i32,
    claim_epoch: i64,
    outcome: &ExportOutcome,
    now: Timestamp,
) -> Result<bool, WriteLedgerStoreError> {
    use harvest_write_ledger_cursor::dsl as c;
    let target = c::harvest_write_ledger_cursor
        .filter(c::stream_id.eq(stream_id.as_str()))
        .filter(c::shard_id.eq(shard))
        .filter(c::claim_epoch.eq(claim_epoch));
    let updated = match outcome {
        ExportOutcome::Advance {
            through_seq,
            status,
        } => {
            diesel::update(target)
                .set((
                    c::last_acked_seq.eq(*through_seq),
                    c::lease_until.eq(None::<jiff_diesel::Timestamp>),
                    c::next_attempt_at.eq(now.to_diesel()),
                    c::consecutive_failures.eq(0),
                    c::last_status.eq(Some(i32::from(*status))),
                    c::last_error.eq(None::<String>),
                    c::last_delivered_at.eq(Some(now.to_diesel())),
                    c::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await?
        }
        ExportOutcome::Backoff {
            next_attempt_at,
            last_status,
            last_error,
            consecutive_failures,
        } => {
            // A failure never moves `last_acked_seq`, so the batch goes again.
            diesel::update(target)
                .set((
                    c::lease_until.eq(None::<jiff_diesel::Timestamp>),
                    c::next_attempt_at.eq(next_attempt_at.to_diesel()),
                    c::consecutive_failures.eq(*consecutive_failures),
                    c::last_status.eq(last_status.map(i32::from)),
                    c::last_error.eq(last_error.clone()),
                    c::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await?
        }
    };
    Ok(updated > 0)
}

/// Drop a claim and keep the cursor where it is.
///
/// # Errors
///
/// [`WriteLedgerStoreError::Database`] when the statement fails.
pub async fn release_export_claim(
    conn: &mut AsyncPgConnection,
    stream_id: &LedgerCode,
    shard: i32,
    claim_epoch: i64,
    now: Timestamp,
) -> Result<(), WriteLedgerStoreError> {
    use harvest_write_ledger_cursor::dsl as c;
    diesel::update(
        c::harvest_write_ledger_cursor
            .filter(c::stream_id.eq(stream_id.as_str()))
            .filter(c::shard_id.eq(shard))
            .filter(c::claim_epoch.eq(claim_epoch)),
    )
    .set((
        c::lease_until.eq(None::<jiff_diesel::Timestamp>),
        c::updated_at.eq(now.to_diesel()),
    ))
    .execute(conn)
    .await?;
    Ok(())
}

/// Retire the cursor of `stream_id` on `shard`.
///
/// A retired cursor never claims again, and no tick revives it. Retire the
/// cursor of an exporter that is gone, such as an unsharded cursor 0 left
/// in a database that became another shard. Drain it first when you can.
/// A new cursor starts after every stamped row. So it never sends a row
/// that the old cursor did not acknowledge. The new cursor then needs a
/// re-anchor before it stamps (see [`reanchor_export_chain`]).
///
/// Returns `true` when a live cursor was retired.
///
/// It takes the provisioning lock of [`ensure_export_cursor`] before the
/// cursor row. So a retire and a provisioning in one operator transaction
/// cannot deadlock with a tick.
///
/// # Errors
///
/// [`WriteLedgerStoreError::Database`] when a statement fails.
pub async fn retire_export_cursor(
    conn: &mut AsyncPgConnection,
    stream_id: &LedgerCode,
    shard: i32,
) -> Result<bool, WriteLedgerStoreError> {
    Box::pin(
        conn.transaction::<_, WriteLedgerStoreError, _>(async move |conn| {
            use harvest_write_ledger_cursor::dsl as c;
            lock_provisioning(conn).await?;
            let now = Timestamp::now().to_diesel();
            let retired = diesel::update(
                c::harvest_write_ledger_cursor
                    .filter(c::stream_id.eq(stream_id.as_str()))
                    .filter(c::shard_id.eq(shard))
                    .filter(c::retired_at.is_null()),
            )
            .set((
                c::retired_at.eq(Some(now)),
                c::lease_until.eq(None::<jiff_diesel::Timestamp>),
                c::updated_at.eq(now),
            ))
            .execute(conn)
            .await?;
            Ok(retired > 0)
        }),
    )
    .await
}

/// Start a new chain of `stream_id` on `shard` after its stamped rows.
///
/// The claim stops stamping when the checkpoint is missing, does not verify
/// or lags. An operator calls this to recover. It never changes a stamped
/// row: those rows may be delivered already. The verifier then counts the
/// rows before the new start as the unchained prefix. Compare them with the
/// copy of the receiver first.
///
/// Returns the new checkpoint, or `None` when the cursor is missing.
///
/// # Errors
///
/// [`WriteLedgerStoreError::Database`] when a statement fails.
pub async fn reanchor_export_chain(
    conn: &mut AsyncPgConnection,
    stream_id: &LedgerCode,
    shard: i32,
    key: &AuditChainKey,
) -> Result<Option<ChainCheckpoint>, WriteLedgerStoreError> {
    Box::pin(
        conn.transaction::<_, WriteLedgerStoreError, _>(async move |conn| {
            let Some(state) = read_cursor(conn, stream_id, shard, true).await? else {
                return Ok(None);
            };
            let checkpoint = reanchored_checkpoint(state.last_assigned_seq, Timestamp::now());
            write_checkpoint(
                conn,
                key,
                stream_id,
                shard,
                state.last_assigned_seq,
                &checkpoint,
            )
            .await?;
            Ok(Some(checkpoint))
        }),
    )
    .await
}

/// Verify the chain of `stream_id` on `shard` under any of `keys`.
///
/// It reads the cursor first, then pages the rows up to its
/// `last_assigned_seq` in short reads, so a long scan holds no snapshot.
/// Pass `known_head`, the newest link that a check outside the database
/// saw, to detect a restored older state.
///
/// # Errors
///
/// [`WriteLedgerStoreError::Database`] when a query fails.
pub async fn verify_export_chain(
    conn: &mut AsyncPgConnection,
    stream_id: &LedgerCode,
    shard: i32,
    keys: &[CallbackSecret],
    known_head: Option<KnownLink>,
) -> Result<ChainReport, WriteLedgerStoreError> {
    use harvest_write_ledger::dsl as l;

    let cursor = read_cursor(conn, stream_id, shard, false).await?;
    let bound = cursor.as_ref().map(|c| c.last_assigned_seq);
    let (checkpoint, finding) = cursor
        .as_ref()
        .map_or((None, None), |c| c.chain.verified(keys, stream_id, shard));
    let mut verifier = LedgerChainVerifier::new(keys, stream_id, shard)
        .with_start_seq(checkpoint.map(|c| c.start_seq))
        .with_known_head(known_head);
    let mut after_seq = 0_i64;
    loop {
        let rows: Vec<ReadRow> = l::harvest_write_ledger
            .filter(l::export_seq.gt(after_seq))
            .filter(l::export_seq.le(bound.unwrap_or(i64::MAX)))
            .order(l::export_seq.asc())
            .limit(VERIFY_PAGE_ROWS)
            .select(ReadRow::as_select())
            .load(conn)
            .await?;
        let Some(last) = rows.last().and_then(|row| row.export_seq) else {
            break;
        };
        for row in rows {
            push_row(&mut verifier, row);
        }
        after_seq = last;
    }
    let mut report = verifier.finish(checkpoint.as_ref());
    let shared_database = other_live_cursor(conn, stream_id, shard).await?;
    add_cursor_findings(
        &mut report,
        checkpoint.as_ref(),
        finding,
        bound,
        shared_database,
    );
    Ok(report)
}

/// Push one stored row to `verifier`. A row that breaks a rule pushes no
/// entry, so the verifier reports it as tampered.
fn push_row(verifier: &mut LedgerChainVerifier<'_>, row: ReadRow) {
    let Some(seq) = row.export_seq else {
        return;
    };
    let prev = row
        .chain_prev
        .as_deref()
        .and_then(crate::audit_chain::from_bytes);
    let hash = row
        .chain_hash
        .as_deref()
        .and_then(crate::audit_chain::from_bytes);
    let stored = row.into_stored().ok();
    verifier.push(LedgerChainRow {
        seq,
        entry: stored.as_ref().map(|s| &s.entry),
        prev,
        hash,
    });
}

/// Export one batch of the ledger stream on `shard`, on one connection.
///
/// It provisions the cursor, claims, delivers and applies. It holds `conn`
/// through the delivery, so an embedder that drives it by hand owns that
/// cost. The checker task uses a pool instead. Returns the count of records
/// that the sink acknowledged.
///
/// # Errors
///
/// The errors of [`claim_export_batch`] and [`apply_export_outcome`]. A
/// sink failure is no error: it becomes a backoff of the cursor.
pub async fn export_once(
    conn: &mut AsyncPgConnection,
    export: &WriteLedgerExport,
    shard: i32,
) -> Result<usize, WriteLedgerStoreError> {
    let stream = super::export::LEDGER_STREAM;
    ensure_export_cursor(conn, &stream, shard).await?;
    let Some(claim) = claim_export_batch(conn, export, &stream, shard, Timestamp::now()).await?
    else {
        return Ok(0);
    };
    let reserve = apply_reserve(export.lease(), ACK_QUERY_BOUND);
    let outcome = deliver_ledger_claim(export, &claim, reserve).await;
    let applied = apply_export_outcome(
        conn,
        &stream,
        shard,
        claim.claim_epoch,
        &outcome,
        Timestamp::now(),
    )
    .await?;
    Ok(delivered(&claim, &outcome, applied))
}

/// The count of records that an applied success moved past.
fn delivered(claim: &LedgerClaim, outcome: &ExportOutcome, applied: bool) -> usize {
    match outcome {
        ExportOutcome::Advance { .. } if applied => claim.records.len(),
        ExportOutcome::Advance { .. } => {
            tracing::warn!(
                shard = claim.shard,
                claim_epoch = claim.claim_epoch,
                "a write ledger batch was acknowledged after its claim was superseded; the \
                 cursor did not move and the batch goes again"
            );
            0
        }
        ExportOutcome::Backoff {
            last_status,
            last_error,
            consecutive_failures,
            ..
        } => {
            tracing::warn!(
                shard = claim.shard,
                status = ?last_status,
                error = ?last_error,
                consecutive_failures,
                "write ledger delivery failed; the cursor holds"
            );
            0
        }
    }
}

/// Export one batch of the ledger stream on `shard` through `pool`.
///
/// It checks a connection out for the claim, returns it before the
/// delivery, and checks one out again for the apply. So a slow sink holds
/// no pooled connection. It mirrors the audit pass of
/// `audit_export::checker`:
///
/// - A pass that starts after `cancel` fired sends no query.
/// - `cancel` races the claim. The claim waits on the cursor row lock, so a
///   bare await would hold a shutdown for as long as another session holds
///   that lock. A cancelled claim detaches its connection, so Postgres rolls
///   the open transaction back.
/// - `cancel` races the delivery wait. A shutdown leaves the claim for the
///   next attempt.
/// - The apply runs under the acknowledgement share of the reserve, so it
///   ends inside the lease.
///
/// # Errors
///
/// The errors of [`claim_export_batch`] and [`apply_export_outcome`]. A
/// checkout that fails or runs out of time is no error: the tick skips.
pub async fn export_once_via_pool(
    pool: &crate::worker::DbPool,
    export: &WriteLedgerExport,
    shard: i32,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<usize, WriteLedgerStoreError> {
    if cancel.is_cancelled() {
        return Ok(0);
    }
    let stream = super::export::LEDGER_STREAM;
    let reserve = apply_reserve(export.lease(), SHARD_ACQUIRE_BOUND + ACK_QUERY_BOUND);
    let (checkout_bound, ack_bound) = crate::audit_export::split_reserve(reserve);
    let claim = {
        let Some(mut conn) = checkout(pool, shard, SHARD_ACQUIRE_BOUND).await else {
            return Ok(0);
        };
        let claimed = tokio::select! {
            result = async {
                ensure_export_cursor(&mut conn, &stream, shard).await?;
                claim_export_batch(&mut conn, export, &stream, shard, Timestamp::now()).await
            } => result?,
            () = cancel.cancelled() => {
                tracing::warn!(
                    shard,
                    "[write_ledger] shutdown requested while claiming a batch; the connection \
                     is discarded and the next attempt retries"
                );
                // The claim runs in its own transaction. A dropped future
                // sends no ROLLBACK, so the connection must not go back to
                // the pool with the cursor row locked.
                drop(deadpool::managed::Object::take(conn.into_pooled()));
                return Ok(0);
            }
        };
        let Some(claim) = claimed else {
            return Ok(0);
        };
        claim
    };
    let outcome = tokio::select! {
        () = cancel.cancelled() => return Ok(0),
        outcome = deliver_ledger_claim(export, &claim, reserve) => outcome,
    };
    let Some(mut conn) = checkout(pool, shard, checkout_bound).await else {
        return Ok(0);
    };
    let applied = match tokio::time::timeout(
        ack_bound,
        apply_export_outcome(
            &mut conn,
            &stream,
            shard,
            claim.claim_epoch,
            &outcome,
            Timestamp::now(),
        ),
    )
    .await
    {
        Ok(applied) => applied?,
        Err(_elapsed) => {
            tracing::error!(
                shard,
                bound = ?ack_bound,
                "[write_ledger] timed out acknowledging a batch; the next claim sends it again"
            );
            // The dispatched `UPDATE` can still hold the cursor row, so the
            // connection must not go back to the pool.
            drop(deadpool::managed::Object::take(conn.into_pooled()));
            return Ok(0);
        }
    };
    Ok(delivered(&claim, &outcome, applied))
}

/// A bounded checkout of `pool`. A failure or a timeout logs and returns
/// `None`.
async fn checkout(
    pool: &crate::worker::DbPool,
    shard: i32,
    bound: std::time::Duration,
) -> Option<crate::replication::FencedConn> {
    match crate::replication::fenced_get_within(pool, bound).await {
        Ok(Ok(conn)) => Some(conn),
        Ok(Err(error)) => {
            tracing::error!(shard, error = %error, "[write_ledger] no connection for the export tick");
            None
        }
        Err(_elapsed) => {
            tracing::error!(shard, bound = ?bound, "[write_ledger] the export tick timed out on a checkout");
            None
        }
    }
}

/// Export due ledger batches across every assigned shard.
///
/// It returns `Ok(0)` before any query when `config` has no export, so a
/// deployment that does not opt in sends no ledger SQL. With a sharded pool
/// it exports each shard through its own exact pool, as the audit export
/// does. `conn` serves only the unsharded case.
///
/// # Errors
///
/// None today: a shard failure is logged and skipped, so one shard never
/// stops the others. The `Result` keeps the shape of the audit export.
pub async fn fire_due_write_ledger_exports(
    conn: &mut AsyncPgConnection,
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    config: &super::WriteLedgerConfig,
) -> crate::error::HarvestResult<usize> {
    let Some(export) = config.export() else {
        return Ok(0);
    };
    let mut total = 0;
    match sharded_pool {
        Some(sp) if !shard_assignments.is_empty() => {
            for shard in shard_assignments {
                let Some(pool) = sp.exact_pool_for(*shard).cloned() else {
                    tracing::error!(shard = shard.as_i32(), "[write_ledger] no exact pool");
                    continue;
                };
                let Some(mut shard_conn) =
                    checkout(&pool, shard.as_i32(), SHARD_ACQUIRE_BOUND).await
                else {
                    continue;
                };
                match export_once(&mut shard_conn, export, shard.as_i32()).await {
                    Ok(sent) => total += sent,
                    Err(error) => tracing::error!(
                        shard = shard.as_i32(),
                        error = %error,
                        "[write_ledger] shard export failed"
                    ),
                }
            }
        }
        _ => {
            let shard = sharded_pool
                .as_ref()
                .map_or(0, |sp| sp.default_shard().as_i32());
            match export_once(conn, export, shard).await {
                Ok(sent) => total += sent,
                Err(error) => {
                    tracing::error!(shard, error = %error, "[write_ledger] export failed");
                }
            }
        }
    }
    Ok(total)
}
