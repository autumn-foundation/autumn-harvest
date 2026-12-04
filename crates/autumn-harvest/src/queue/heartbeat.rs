//! Activity heartbeats.

use super::claim_lock::ClaimWrite;
use super::claim_lock::TaskClaim;
use super::claim_lock::claim_write;
use super::claim_lock::fence;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

/// SQL expression for the live database clock.
///
/// Use it for every value that a timeout scan compares with `NOW()`. A host
/// stamp breaks that comparison when the host clock differs from the database
/// clock (issue #1807). `clock_timestamp()` reads the real time at execution.
/// `NOW()` stays fixed at the start of the transaction.
pub fn db_clock_stamp<T: diesel::sql_types::SingleValue>() -> diesel::expression::SqlLiteral<T> {
    diesel::dsl::sql::<T>("clock_timestamp()")
}

/// Update the `last_heartbeat_at` timestamp and checkpoint payload of the
/// task that `claim` holds.
///
/// The timestamp comes from the database clock, the same clock that the
/// heartbeat-timeout scan uses (issue #1807).
///
/// `claim` fences the write (issue #1789). A stale owner cannot refresh or
/// overwrite the checkpoint of a later attempt. It gets
/// [`ClaimWrite::LeaseLost`] and must stop the activity.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn record_heartbeat(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    details: serde_json::Value,
) -> HarvestResult<ClaimWrite> {
    record_heartbeat_sent_ago(conn, claim, details, std::time::Duration::ZERO).await
}

/// [`record_heartbeat`] for a heartbeat that the activity sent `age` ago
/// (issue #1788).
///
/// The stamp is the database clock minus `age`. A retry after a failed flush
/// passes the full age, so a stalled handler cannot look alive. The worker
/// measures `age` on its monotonic clock. A host clock that differs from the
/// database clock thus does not move the stamp (issue #1807).
///
/// A DR fence also guards the write (issue #1823). With fencing on, the beat
/// asserts the fence in its own transaction, so a bump cannot commit in
/// between. A process that lost write authority then refreshes no claim,
/// even before the sampler cancels the activity.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
/// Returns the fence's error when this process lost write authority.
pub async fn record_heartbeat_sent_ago(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    details: serde_json::Value,
    age: std::time::Duration,
) -> HarvestResult<ClaimWrite> {
    record_heartbeat_inner(conn, claim, Some(details), age).await
}

/// [`record_heartbeat_sent_ago`] for a heartbeat that holds no details
/// (issue #2043).
///
/// It refreshes `last_heartbeat_at` and leaves the stored checkpoint as it
/// is. The heartbeat flusher uses it when a checkpoint does not encode, and
/// when a checkpoint nests past the depth cap (issue #2225). The previous
/// checkpoint survives in both cases.
///
/// # Errors
///
/// As [`record_heartbeat_sent_ago`].
pub async fn record_heartbeat_liveness_sent_ago(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    age: std::time::Duration,
) -> HarvestResult<ClaimWrite> {
    record_heartbeat_inner(conn, claim, None, age).await
}

/// The shared body of the two heartbeat writes. `None` keeps the checkpoint.
async fn record_heartbeat_inner(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    details: Option<serde_json::Value>,
    age: std::time::Duration,
) -> HarvestResult<ClaimWrite> {
    use diesel_async::AsyncConnection as _;
    if !crate::replication::FenceRegistry::is_enabled() {
        return write_heartbeat(conn, claim, details, age).await;
    }
    Box::pin(
        conn.transaction::<_, crate::error::HarvestError, _>(async move |conn| {
            crate::replication::assert_database_fence(conn).await?;
            write_heartbeat(conn, claim, details, age).await
        }),
    )
    .await
}

/// The update of [`record_heartbeat_sent_ago`], with no DR fence check.
async fn write_heartbeat(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    details: Option<serde_json::Value>,
    age: std::time::Duration,
) -> HarvestResult<ClaimWrite> {
    use crate::schema::harvest_task_queue::dsl;

    let stamp = diesel::dsl::sql::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>>(
        "clock_timestamp() - make_interval(secs => ",
    )
    .bind::<diesel::sql_types::Double, _>(age.as_secs_f64())
    .sql(")");
    let target = diesel::update(dsl::harvest_task_queue.find(claim.task_id));
    let updated = if let Some(details) = details {
        let update = target
            .set((
                dsl::last_heartbeat_at.eq(stamp),
                dsl::heartbeat_details.eq(Some(details)),
            ))
            .into_boxed();
        fence(update, Some(claim))
            .cache_prepared()
            .execute(conn)
            .await
    } else {
        let update = target.set(dsl::last_heartbeat_at.eq(stamp)).into_boxed();
        fence(update, Some(claim))
            .cache_prepared()
            .execute(conn)
            .await
    }
    .map_err(crate::error::database_error)?;
    Ok(claim_write(updated > 0))
}
