//! Completion, failure, deferral and release of a claimed task.

use super::claim_lock::ClaimWrite;
use super::claim_lock::TaskClaim;
use super::claim_lock::claim_write;
use super::claim_lock::fence;
use super::complete::complete_task_inner;
use super::complete::fail_task_inner;
use super::heartbeat::db_clock_stamp;
use super::requeue::requeue_for_retry_inner;
use super::reschedule::BudgetDeferralChangeset;
use super::reschedule::announce_deferred_task;
use super::reschedule::defer_rate_limited_task_inner;
use super::task_type::delay_secs;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::SignedDuration;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

/// An activity result as its task row stores it (issue #2043).
///
/// The row holds the result in the column form. A stored-result reference
/// holds no payload, only a pointer to the blob, so it stays as it is.
///
/// # Errors
///
/// [`crate::error::HarvestError`] when the codec fails to encode.
pub fn activity_row_output(
    codecs: &crate::payload_codec::PayloadCodecs,
    output: &serde_json::Value,
    is_stored_reference: bool,
) -> crate::error::HarvestResult<serde_json::Value> {
    if is_stored_reference {
        return Ok(output.clone());
    }
    codecs.encode_column(output)
}

/// Complete the task that `claim` holds. A stale claim changes nothing.
///
/// Returns [`ClaimWrite::LeaseLost`] for a stale claim. [`complete_task`] is
/// the same write, but returns `NotFound` for a stale claim.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn complete_claimed_task(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    output: serde_json::Value,
) -> HarvestResult<ClaimWrite> {
    complete_task_inner(conn, claim, output)
        .await
        .map(claim_write)
}

/// Fail the task that `claim` holds. A stale claim changes nothing.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn fail_claimed_task(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    error: &str,
) -> HarvestResult<ClaimWrite> {
    fail_task_inner(conn, claim.task_id, Some(claim), error)
        .await
        .map(claim_write)
}

/// Requeue the task that `claim` holds for retry. A stale claim changes
/// nothing.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn requeue_claimed_task_for_retry(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    delay: SignedDuration,
    previous_error: &str,
) -> HarvestResult<ClaimWrite> {
    requeue_for_retry_inner(conn, claim.task_id, Some(claim), delay, previous_error, 0)
        .await
        .map(claim_write)
}

/// Requeue a timed-out attempt of `claim` for retry (issue #1809). A stale
/// claim changes nothing.
///
/// The write is [`requeue_claimed_task_for_retry`], but it sets
/// `crash_strikes` to the caller's value, not 0. A timeout does not prove that
/// the attempt ended without a crash. A reset would let a task that crashes
/// workers escape poison-pill quarantine (issue #367). The caller reads the
/// value under the row lock of the same transaction.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn requeue_claimed_task_after_timeout(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    delay: SignedDuration,
    previous_error: &str,
    crash_strikes: i32,
) -> HarvestResult<ClaimWrite> {
    requeue_for_retry_inner(
        conn,
        claim.task_id,
        Some(claim),
        delay,
        previous_error,
        crash_strikes,
    )
    .await
    .map(claim_write)
}

/// Defer the rate-limited task that `claim` holds. A stale claim changes
/// nothing.
///
/// The deferral lowers `attempt` by one. A stale owner must not do that. It
/// would let a later claim reuse an old `attempt` value and match a stale
/// claim again.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn defer_claimed_rate_limited_task(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    scheduled_at: jiff::Timestamp,
) -> HarvestResult<ClaimWrite> {
    defer_rate_limited_task_inner(conn, claim.task_id, Some(claim), scheduled_at)
        .await
        .map(claim_write)
}

/// Defer the retry that `claim` holds because the retry budget is empty
/// (issue #1793). A stale claim changes nothing.
///
/// The write is the rate-limit deferral with two differences:
///
/// - It keeps `crash_strikes`. An empty bucket says nothing about crashes. A
///   reset would let a task that crashes workers escape poison-pill
///   quarantine.
/// - It computes `scheduled_at` as `clock_timestamp() + delay` in the
///   statement (issue #1389). The claim checks `scheduled_at` on the same
///   clock, so a host clock behind Postgres cannot make the row due at once.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn defer_claimed_retry_for_budget(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    delay: SignedDuration,
) -> HarvestResult<ClaimWrite> {
    defer_claimed_task(conn, claim, delay).await
}

/// Defer the task that `claim` holds because its circuit breaker is open
/// (issue #1809). A stale claim changes nothing.
///
/// It uses the same write as the retry-budget deferral. An open breaker, like
/// an empty bucket, says nothing about this task, so the deferral uses no
/// attempt.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn defer_claimed_task_for_open_circuit(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    delay: SignedDuration,
) -> HarvestResult<ClaimWrite> {
    defer_claimed_task(conn, claim, delay).await
}

/// Put the task that `claim` holds back to `PENDING` for `delay`, on the
/// database clock. The write undoes the claim-time `attempt` increment and
/// keeps `error` and `crash_strikes`. It appends no event.
async fn defer_claimed_task(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    delay: SignedDuration,
) -> HarvestResult<ClaimWrite> {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::dsl::sql;
    use diesel::sql_types::{Double, Timestamptz};

    let update = diesel::update(
        dsl::harvest_task_queue
            .find(claim.task_id)
            .filter(crate::row_guard::row_guard(dsl::state.eq("RUNNING"))),
    )
    .set((
        BudgetDeferralChangeset::new(),
        dsl::scheduled_at.eq(
            sql::<Timestamptz>("clock_timestamp() + make_interval(secs => ")
                .bind::<Double, _>(delay_secs(delay))
                .sql(")"),
        ),
        // Undo the claim-time attempt increment. A deferral is not an
        // execution, so it must not use an attempt.
        dsl::attempt.eq(diesel::dsl::sql::<diesel::sql_types::Integer>(
            "GREATEST(attempt - 1, 0)",
        )),
    ))
    .into_boxed();
    let Some((queue_name, priority, task_type, scheduled_at)) = fence(update, Some(claim))
        .returning((
            dsl::queue_name,
            dsl::priority,
            dsl::task_type,
            dsl::scheduled_at,
        ))
        .cache_prepared()
        .get_result::<(String, i32, String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
    else {
        return Ok(ClaimWrite::LeaseLost);
    };
    let scheduled_at = scheduled_at.to_jiff();
    // The UPDATE already committed, so the row is durably deferred. The
    // NOTIFY is best-effort, as for the retry requeue: a failed wake must not
    // report the deferral as unpersisted. The poll loop still finds the row.
    if let Err(error) = announce_deferred_task(
        conn,
        claim.task_id,
        &queue_name,
        scheduled_at,
        priority,
        &task_type,
    )
    .await
    {
        tracing::warn!(
            task_id = %claim.task_id,
            %error,
            "failed to announce a deferred task; the poll loop still claims it"
        );
    }
    Ok(ClaimWrite::Applied)
}

/// Give back the claim of a task that never started (issue #1813). A stale
/// claim changes nothing.
///
/// A draining worker calls this for a task it claimed but did not start. No
/// handler ran, so the release restores `attempt`, as
/// [`crate::queue_pause::release_claim`] does. No writer for this claim
/// epoch exists, so a later claim cannot match a stale write.
///
/// The release keeps `scheduled_at`, so the row is due at once. It keeps
/// `error`, `crash_strikes` and the capability-miss counters. A task that
/// never started says nothing about them.
///
/// The release also clears a sticky pin, as [`release_worker_sticky_pins`]
/// does. A pin to the draining worker would hold the row back from its
/// peers. A session row keeps its pin.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn release_unstarted_claim(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
) -> HarvestResult<ClaimWrite> {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::dsl::sql;
    use diesel::sql_types::{Integer, Interval, Nullable, Text, Timestamptz};

    let update = diesel::update(
        dsl::harvest_task_queue
            .find(claim.task_id)
            .filter(crate::row_guard::row_guard(dsl::state.eq("RUNNING"))),
    )
    .set((
        dsl::state.eq("PENDING"),
        dsl::worker_id.eq(None::<String>),
        dsl::started_at.eq(None::<crate::time::sql::SqlTimestamp>),
        dsl::last_heartbeat_at.eq(None::<crate::time::sql::SqlTimestamp>),
        // Undo the claim-time attempt increment. The task did not run.
        dsl::attempt.eq(sql::<Integer>("GREATEST(attempt - 1, 0)")),
        dsl::sticky_worker_id.eq(sql::<Nullable<Text>>(
            "CASE WHEN session_id IS NULL THEN NULL ELSE sticky_worker_id END",
        )),
        dsl::sticky_until.eq(sql::<Nullable<Timestamptz>>(
            "CASE WHEN session_id IS NULL THEN NULL ELSE sticky_until END",
        )),
        dsl::sticky_timeout.eq(sql::<Nullable<Interval>>(
            "CASE WHEN session_id IS NULL THEN NULL ELSE sticky_timeout END",
        )),
    ))
    .into_boxed();
    let Some((queue_name, priority, task_type, scheduled_at)) = fence(update, Some(claim))
        .returning((
            dsl::queue_name,
            dsl::priority,
            dsl::task_type,
            dsl::scheduled_at,
        ))
        .cache_prepared()
        .get_result::<(String, i32, String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
    else {
        return Ok(ClaimWrite::LeaseLost);
    };
    let scheduled_at = scheduled_at.to_jiff();
    // The UPDATE already committed. A failed wake must not report the
    // release as unpersisted. The poll loop still finds the row.
    if let Err(error) = announce_deferred_task(
        conn,
        claim.task_id,
        &queue_name,
        scheduled_at,
        priority,
        &task_type,
    )
    .await
    {
        tracing::warn!(
            task_id = %claim.task_id,
            %error,
            "failed to announce a released claim; the poll loop still claims it"
        );
    }
    Ok(ClaimWrite::Applied)
}

/// The claims of the `RUNNING` rows that `worker_id` holds, each with its
/// `started_at` (issue #1813).
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn running_claims_of_worker(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
) -> HarvestResult<Vec<(TaskClaim, Option<Timestamp>)>> {
    use crate::schema::harvest_task_queue::dsl;

    let rows: Vec<(Uuid, i32, Option<crate::time::sql::SqlTimestamp>)> = dsl::harvest_task_queue
        .filter(dsl::state.eq("RUNNING"))
        .filter(dsl::worker_id.eq(worker_id))
        .select((dsl::id, dsl::attempt, dsl::started_at))
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(rows
        .into_iter()
        .map(|(task_id, attempt, started_at)| {
            (
                TaskClaim::new(task_id, worker_id, attempt),
                started_at.map(crate::time::sql::SqlTimestamp::to_jiff),
            )
        })
        .collect())
}

/// Give back a claim that no dispatch body holds (issue #1813). A stale
/// claim changes nothing.
///
/// A drained worker keeps its lease while a handler that ignores the cancel
/// runs. Orphan reclaim then skips every claim of that worker. A claim whose
/// release or result write failed would stay `RUNNING`. The lease keeper
/// gives such a claim back with this write.
///
/// The write sets the same columns as orphan reclaim. It keeps `attempt`,
/// because a handler can have run. It keeps `crash_strikes`, because a
/// failed write says nothing about the task.
///
/// The fence also matches `started_at`. [`release_unstarted_claim`]
/// restores `attempt`, so a later claim can reuse the same epoch. Each claim
/// writes a new `started_at`, so that later claim never matches.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn release_abandoned_claim(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    started_at: Timestamp,
) -> HarvestResult<ClaimWrite> {
    use crate::schema::harvest_task_queue::dsl;

    let update = diesel::update(
        dsl::harvest_task_queue
            .find(claim.task_id)
            .filter(crate::row_guard::row_guard(
                dsl::state
                    .eq("RUNNING")
                    .and(dsl::started_at.eq(started_at.to_diesel())),
            )),
    )
    .set((
        dsl::state.eq("PENDING"),
        dsl::worker_id.eq(None::<String>),
        dsl::started_at.eq(None::<crate::time::sql::SqlTimestamp>),
        dsl::sticky_worker_id.eq(None::<String>),
        dsl::sticky_until.eq(None::<crate::time::sql::SqlTimestamp>),
        dsl::last_heartbeat_at.eq(None::<crate::time::sql::SqlTimestamp>),
        dsl::error.eq(None::<String>),
        dsl::scheduled_at.eq(db_clock_stamp::<diesel::sql_types::Timestamptz>()),
    ))
    .into_boxed();
    let Some((queue_name, priority, task_type, scheduled_at)) = fence(update, Some(claim))
        .returning((
            dsl::queue_name,
            dsl::priority,
            dsl::task_type,
            dsl::scheduled_at,
        ))
        .cache_prepared()
        .get_result::<(String, i32, String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
    else {
        return Ok(ClaimWrite::LeaseLost);
    };
    let scheduled_at = scheduled_at.to_jiff();
    if let Err(error) = announce_deferred_task(
        conn,
        claim.task_id,
        &queue_name,
        scheduled_at,
        priority,
        &task_type,
    )
    .await
    {
        tracing::warn!(
            task_id = %claim.task_id,
            %error,
            "failed to announce a released claim; the poll loop still claims it"
        );
    }
    Ok(ClaimWrite::Applied)
}
