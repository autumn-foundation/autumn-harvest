//! Observability primitives: delivery state, lag and status.

use jiff::Timestamp;
use serde::Deserialize;
use serde::Serialize;

/// Delivery state reported by `GET /admin/audit-export`.
///
/// Derived from the cursor row rather than stored, so it can never disagree
/// with the columns it summarizes.
#[must_use]
pub fn delivery_state(
    lease_until: Option<Timestamp>,
    consecutive_failures: i32,
    next_attempt_at: Timestamp,
    now: Timestamp,
    retired_at: Option<Timestamp>,
) -> &'static str {
    // A retired cursor's other columns are a frozen snapshot of whatever the
    // exporter last did (issue #953). Deriving IDLE, BACKOFF or RETRYING from
    // them would tell an operator that records are pending delivery. In fact
    // no exporter owes them, and retention may purge them. `RETIRED` is
    // checked first because it overrides every other reading of those
    // columns.
    if retired_at.is_some() {
        return "RETIRED";
    }
    if lease_until.is_some_and(|until| until > now) {
        return "DELIVERING";
    }
    if consecutive_failures > 0 && next_attempt_at > now {
        return "BACKOFF";
    }
    if consecutive_failures > 0 {
        return "RETRYING";
    }
    "IDLE"
}

/// One shard's export status.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuditExportShardStatus {
    pub shard: i32,
    /// The cursor: every record at or below this sequence has been
    /// acknowledged by the sink at least once.
    pub cursor_seq: i64,
    /// High-water mark of sequences handed out.
    pub last_assigned_seq: i64,
    /// Records not yet acknowledged (assigned-but-unacked plus not-yet-assigned).
    pub pending_records: i64,
    /// Age in seconds of the oldest record not yet acknowledged; `0.0` when
    /// nothing is pending. This is `harvest.audit.export_lag`.
    pub lag_seconds: f64,
    /// `IDLE` | `DELIVERING` | `BACKOFF` | `RETRYING` | `RETIRED`, from
    /// [`delivery_state`]. `GET /admin/audit-export` additionally synthesizes
    /// `NOT_STARTED` for a shard with no cursor row at all, which this struct
    /// cannot represent (there is no cursor to describe).
    ///
    /// `RETIRED` means an operator ran `decommission_cursor`. The row survives
    /// only to preserve the sequence high-water mark. No exporter owes this
    /// shard records, and retention may purge them. The remaining fields are a
    /// frozen snapshot of the last export activity, not a live one.
    pub delivery_state: String,
    pub consecutive_failures: i32,
    pub last_status: Option<i32>,
    pub last_error: Option<String>,
    pub last_delivered_at: Option<Timestamp>,
    pub next_attempt_at: Timestamp,
}

/// How many of the lowest-sequence pending rows [`export_lag_seconds`] scans
/// for the true oldest `occurred_at` (issue #1271).
///
/// `occurred_at` is transaction start time. A long transaction can commit
/// after a shorter one that started later. The exporter then sees the long
/// transaction later and assigns it a higher sequence. Its `occurred_at`
/// stays older than the short transaction's.
///
/// A lookup over only the single lowest-sequence pending row misses this
/// skew. It reports the short transaction's age instead of the true lag.
///
/// This bound trades exactness for a fixed cost. It scans the lowest
/// [`EXPORT_LAG_LOOKBACK_ROWS`] pending rows and takes their minimum
/// `occurred_at`. This finds the true oldest row whenever the skew resolves
/// within that many rows, which covers every ordinary case. The scan cost
/// never grows with the total backlog.
pub const EXPORT_LAG_LOOKBACK_ROWS: i64 = 1000;

/// The bounded pending-window scan's single output column.
#[cfg(feature = "db")]
#[derive(diesel::QueryableByName)]
struct OldestInWindow {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    oldest: Option<Timestamp>,
}

/// Age in seconds of the oldest audit record the sink has not acknowledged,
/// or `0.0` when nothing is pending. This is `harvest.audit.export_lag`.
///
/// Deliberately **two bounded lookups**, not the single query the admin
/// view uses: `MIN(occurred_at) WHERE export_seq IS NULL OR export_seq > $1`
/// (issue #953 review). That disjunction spans both partial indexes. It
/// degenerates into visiting every pending heap tuple. This runs on every
/// scanner tick. The pending set grows largest during a sink outage, when
/// the database is already under stress. So the per-tick query must not
/// scale with the backlog.
///
/// - Not-yet-sequenced rows: `MIN(occurred_at) WHERE export_seq IS NULL`.
///   An index-min on `harvest_audit_log_unexported_idx` serves this once export runs.
/// - Sequenced-but-unacknowledged rows: `MIN(occurred_at)` over the lowest
///   [`EXPORT_LAG_LOOKBACK_ROWS`] pending sequences (issue #1271). The
///   covering index `harvest_audit_log_export_seq_idx` on
///   `(export_seq, occurred_at)` serves this without a heap fetch, on a
///   page whose visibility map bit is already set. An unvacuumed page
///   still costs one fetch. Sequences are assigned in `(occurred_at, id)` order
///   within one exporter tick. So skew between sequence and `occurred_at`
///   comes only from a row a later tick sequenced, while an earlier tick's
///   row stayed invisible. See [`EXPORT_LAG_LOOKBACK_ROWS`] for the
///   accepted bound.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
#[allow(clippy::cast_precision_loss)] // millisecond lag never approaches 2^53
pub async fn export_lag_seconds(
    conn: &mut diesel_async::AsyncPgConnection,
    last_acked_seq: i64,
    now: Timestamp,
) -> crate::error::HarvestResult<f64> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_log::dsl as log;

    let unsequenced: Option<Timestamp> = log::harvest_audit_log
        .filter(log::export_seq.is_null())
        .select(diesel::dsl::min(log::occurred_at))
        .first::<Option<crate::time::sql::SqlTimestamp>>(conn)
        .await
        .map_err(crate::error::database_error)?
        .map(crate::time::sql::SqlTimestamp::to_jiff);

    // The oldest `occurred_at` among the lowest `EXPORT_LAG_LOOKBACK_ROWS`
    // pending sequences, not merely the single lowest one. See the module
    // doc above and issue #1271.
    let window: OldestInWindow = diesel::sql_query(
        "SELECT MIN(occurred_at) AS oldest FROM ( \
             SELECT occurred_at FROM harvest_audit_log \
             WHERE export_seq > $1 \
             ORDER BY export_seq ASC \
             LIMIT $2 \
         ) AS pending_window",
    )
    .bind::<diesel::sql_types::BigInt, _>(last_acked_seq)
    .bind::<diesel::sql_types::BigInt, _>(EXPORT_LAG_LOOKBACK_ROWS)
    .get_result(conn)
    .await
    .map_err(crate::error::database_error)?;

    let oldest = match (unsequenced, window.oldest) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) | (None, Some(a)) => Some(a),
        (None, None) => None,
    };

    Ok(oldest.map_or(0.0, |oldest| {
        let secs = crate::time::num_milliseconds(now - oldest) as f64 / 1000.0;
        if secs.is_finite() && secs > 0.0 {
            secs
        } else {
            0.0
        }
    }))
}

/// Pending-record count and lag for one shard.
///
/// "Pending" is `export_seq IS NULL OR export_seq > last_acked_seq` — both a
/// record the exporter has not sequenced yet and one it sequenced but has not
/// had acknowledged are equally undelivered.
///
/// The `COUNT(*)` makes this **O(backlog)**, so it is deliberately confined to
/// the operator-triggered `GET /admin/audit-export` read. The scanner's
/// per-tick gauge uses [`export_lag_seconds`], which is not.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
#[allow(clippy::cast_precision_loss)] // millisecond lag never approaches 2^53
pub async fn pending_and_lag(
    conn: &mut diesel_async::AsyncPgConnection,
    last_acked_seq: i64,
    now: Timestamp,
) -> crate::error::HarvestResult<(i64, f64)> {
    use diesel_async::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct PendingRow {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        pending: i64,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
        #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
        oldest: Option<Timestamp>,
    }

    let row: PendingRow = diesel::sql_query(
        "SELECT COUNT(*)::BIGINT AS pending, MIN(occurred_at) AS oldest \
         FROM harvest_audit_log \
         WHERE export_seq IS NULL OR export_seq > $1",
    )
    .bind::<diesel::sql_types::BigInt, _>(last_acked_seq)
    .get_result(conn)
    .await
    .map_err(crate::error::database_error)?;

    let lag = row.oldest.map_or(0.0, |oldest| {
        let secs = crate::time::num_milliseconds(now - oldest) as f64 / 1000.0;
        if secs.is_finite() && secs > 0.0 {
            secs
        } else {
            0.0
        }
    });
    Ok((row.pending, lag))
}

/// Read one shard's export status.
///
/// Returns `Ok(None)` when this shard has no cursor row — audit export has
/// never run here.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn export_status(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    now: Timestamp,
) -> crate::error::HarvestResult<Option<AuditExportShardStatus>> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_export_cursor::dsl as cur;

    let cursor: Option<crate::models::AuditExportCursor> = cur::harvest_audit_export_cursor
        .find(shard_id)
        .select(crate::models::AuditExportCursor::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    let Some(cursor) = cursor else {
        return Ok(None);
    };

    // A retired cursor owes nothing, so there is no backlog to report (issue
    // #953). A recompute from the live audit table would keep `pending_records`
    // and `lag_seconds` climbing for a shard no exporter owes. That fires
    // backlog alerts no action can clear. It also breaks the contract's promise
    // that a retired entry's fields are a frozen snapshot. Skipping the query
    // is also the honest answer to what the fields mean: how much the exporter
    // still owes.
    let (pending_records, lag_seconds) = if cursor.retired_at.is_some() {
        (0, 0.0)
    } else {
        pending_and_lag(conn, cursor.last_acked_seq, now).await?
    };

    Ok(Some(AuditExportShardStatus {
        shard: shard_id,
        cursor_seq: cursor.last_acked_seq,
        last_assigned_seq: cursor.last_assigned_seq,
        pending_records,
        lag_seconds,
        delivery_state: delivery_state(
            cursor.lease_until,
            cursor.consecutive_failures,
            cursor.next_attempt_at,
            now,
            cursor.retired_at,
        )
        .to_string(),
        consecutive_failures: cursor.consecutive_failures,
        last_status: cursor.last_status,
        last_error: cursor.last_error,
        last_delivered_at: cursor.last_delivered_at,
        next_attempt_at: cursor.next_attempt_at,
    }))
}
