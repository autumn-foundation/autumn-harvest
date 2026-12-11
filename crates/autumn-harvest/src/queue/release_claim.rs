//! The release of a workflow claim, and sticky pins.

use super::dispatch_hints::PendingHintRow;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::time::sql::ToPgInterval;
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use std::time::Duration as StdDuration;
use uuid::Uuid;

/// SQL for [`release_suspended_workflow_claim`]. Extracted as a `const fn` so
/// its `WHERE` clause is unit-testable without a database.
///
/// Deliberately mirrors the column list of
/// [`primary_repend_workflow_task_query`]. It refreshes `created_at` for the
/// schedule-to-start latency metric. It preserves sticky affinity rather than
/// clearing it. It clears the `activity_name` sentinel. This means "the task
/// made no progress, try it again", not "this worker is incapable". Contrast
/// [`release_task_for_capability_miss_query`]. It clears sticky affinity on
/// purpose, because the worker it releases FROM cannot run the handler at all.
///
/// Resets `capability_misses = 0, capability_miss_workers = '{}'` (issue
/// #1182). That matches the `reset_capability_misses = true` precedent of
/// [`park_workflow_task_sticky_query`]. It does not match
/// [`release_task_for_capability_miss_query`], which always *increments* the
/// count. That release records the incapability of THIS worker. The caller of
/// this function reaches it only after the handler dispatch of
/// `handle_suspended_workflow` has run. The same condition makes every park
/// caller a proof of capability, except
/// [`crate::worker::requeue_parent_on_transient_ingest_conflict`]. So a
/// release here is always proof of capability too. Stale evidence from an
/// earlier, genuinely incapable worker must not survive it. Otherwise the
/// capability-miss decision of the next dispatcher undercounts the live,
/// unaccounted fleet by one. It would rest on a peer that this release just
/// proved wrong.
///
/// Preserves `activity_name` for an activity row (issue #1184). An activity
/// task's ambiguous claim also reaches this release (via
/// `release_terminal_workflow_claim`). `activity_name` identifies which handler
/// a re-dispatch must invoke. An unconditional clear left a released activity
/// row unclaimable by any worker (`process_activity_task` treats a missing name
/// as malformed). It uses the `CASE WHEN task_type = 'workflow' THEN NULL ELSE
/// activity_name END` guard of `park_workflow_task_query`/`_sticky_query`.
/// That guard does nothing on a workflow row, whose `activity_name` is
/// already `NULL`. On an activity row it is load-bearing.
///
/// Also resets `crash_strikes = 0` (issue #1182). The
/// `WHERE ... AND crash_strikes = $3` guard above still pins the update to
/// the exact claim-time snapshot. So a concurrent poison-pill reclaim that
/// bumped the strike count is treated as "the claim moved", and is not
/// silently overwritten. But the value the row is set *to* must not carry
/// that snapshot forward. This dispatch attempt ran the handler to a
/// conclusion on this worker. It only could not confirm ownership afterward.
/// The process did not crash. So the issue #367 crash streak of this row is
/// genuinely broken. The `AfterHandler` phase of
/// [`release_task_for_capability_miss_query`] resets the same column on the same justification:
/// the body reached a conclusion on this worker. A stale count would let an
/// unrelated, already-resolved crash history count against a task that just
/// proved itself dispatchable.
///
/// Also guards on `attempt = $4` (issue #1806). A stuck-task requeue keeps
/// `crash_strikes`, so the same worker can claim the row again with an equal
/// strike count. Only `attempt` tells the new claim from the old one.
///
/// Also clears `timer_fires_at` (issue #1402). This release hands the
/// row to a fresh dispatch attempt at the current instant, not to
/// whatever timer last armed it. A stale marker must not outlive it.
pub const fn release_suspended_workflow_claim_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue \
     SET state = 'PENDING', \
         worker_id = NULL, \
         started_at = NULL, \
         last_heartbeat_at = NULL, \
         scheduled_at = NOW(), \
         created_at = clock_timestamp(), \
         wake_requested = FALSE, \
         activity_name = CASE WHEN task_type = 'workflow' THEN NULL ELSE activity_name END, \
         capability_misses = 0, \
         capability_miss_workers = '{}', \
         crash_strikes = 0, \
         timer_fires_at = NULL, \
         sticky_until = CASE \
             WHEN sticky_worker_id IS NOT NULL AND sticky_timeout IS NOT NULL \
             THEN NOW() + sticky_timeout \
             ELSE sticky_until \
         END \
     WHERE id = $1 AND ",
        crate::row_guard::row_guard_sql!(
            "state = 'RUNNING' AND worker_id = $2 AND crash_strikes = $3 AND attempt = $4"
        ),
        " RETURNING id, queue_name, scheduled_at, priority, task_type"
    )
}

/// Release a still-claimed, replay-suspended-empty-handed workflow task to `PENDING`.
///
/// The task gets a fresh dispatch attempt (issue #1182 follow-up).
///
/// The `SKIP LOCKED` guard of [`claim_still_held_for_update`] cannot tell a
/// genuine ownership transfer from a concurrent, *unrelated* lock holder. An
/// example is the `wake_requested` fallback UPDATE of [`wake_workflow_task`].
/// It touches this exact row for a moment while a sibling event wakes the same
/// execution. Both cases read back as "not held by this claim now". If the
/// second case also does nothing, the row is stranded. It stays `RUNNING`
/// under a worker that has moved on. This dispatch already returned, after
/// its "no terminal decision" call. Nothing else ever re-claims a `RUNNING`
/// row. So it sits until an unrelated poison-pill/heartbeat sweep notices.
///
/// The enclosing persistence transaction holds the execution row's
/// `FOR UPDATE` lock for its whole duration. This is called only *after* that
/// entire transaction has rolled back, in response to
/// [`crate::error::HarvestError::SuspendedClaimAmbiguous`] propagating out of
/// [`crate::worker::fail_suspended_workflow_if_still_claimed`] with `?`
/// (issue #1182). A nested `SAVEPOINT` release inside that transaction does
/// not release the execution row. So this release must wait for the
/// *outermost* transaction to end. The inner transaction of
/// [`crate::worker::commit_terminal_failure_if_still_claimed`] is not enough.
/// After that, this call never holds the execution row while it waits for the
/// task row. It is a single, standalone task-row lock acquisition. So it
/// cannot join the execution-row/task-row ABBA cycle that `SKIP LOCKED`
/// avoids there (see [`claim_still_held_for_update`]). It holds no *second*
/// lock to be the other half of a cycle.
///
/// Deliberately **not** `FOR UPDATE SKIP LOCKED`. A plain `UPDATE` blocks
/// behind whatever holds the row for a moment, and does not skip it. It then
/// re-evaluates its `WHERE` clause against the *post-commit* state of the row. If
/// ownership genuinely moved in the interim, the guard no longer matches. The
/// guard checks `worker_id`, `crash_strikes` and `attempt`, as
/// [`claim_still_held_for_update`] does. This call then updates nothing, and
/// the new owner keeps the row, exactly as if this call never ran. If
/// ownership did not move, the row is released. The same write clears
/// `wake_requested`, so a wake that landed in the contention window is
/// reconciled rather than silently lost. This mirrors the established
/// [`release_task_for_capability_miss`] fallback. This crate uses that pattern
/// whenever the ambiguous "not ours" answer of a `SKIP LOCKED` guard needs an
/// authoritative, blocking follow-up. But it touches none of the
/// capability-miss bookkeeping columns of that function. The handler here DID
/// run. It only made no replay-significant progress.
///
/// Returns `true` when a row was released. Returns `false` when the claim had
/// genuinely moved by the time this ran. That is a legitimate outcome, not an
/// error: the new owner is responsible for the row.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the query fails.
pub async fn release_suspended_workflow_claim(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
) -> HarvestResult<bool> {
    release_workflow_claim_inner(conn, task_id, worker_id, crash_strikes, attempt).await
}

/// [`release_suspended_workflow_claim`] under a name that does not imply
/// suspension.
///
/// It serves the broader set of ordinary terminal-write guards of issue #1184
/// (complete/fail/pause-park). The query and the contract are identical:
/// "still-ours -> release for a fresh attempt, already-moved -> no-op". The
/// handler ran to a real conclusion this cycle either way: a completion, a
/// failure or a park. So the crash-strikes/capability-miss reset of the #1182
/// release is equally warranted here.
/// [`release_suspended_workflow_claim_query`] says why that reset is safe and
/// correct. This mirrors the
/// [`park_workflow_task`]/[`park_workflow_task_preserving_capability_misses`]
/// pair, which also share one `_inner` implementation under two names.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the query fails.
pub async fn release_terminal_workflow_claim(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
) -> HarvestResult<bool> {
    release_workflow_claim_inner(conn, task_id, worker_id, crash_strikes, attempt).await
}

async fn release_workflow_claim_inner(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
) -> HarvestResult<bool> {
    let rows: Vec<PendingHintRow> = diesel::sql_query(release_suspended_workflow_claim_query())
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .bind::<diesel::sql_types::Integer, _>(crash_strikes)
        .bind::<diesel::sql_types::Integer, _>(attempt)
        .cache_prepared()
        .get_results(conn)
        .await
        .map_err(crate::error::database_error)?;
    // Dispatch hint (issue #1312). The release leaves the row `PENDING` with no
    // owner and `scheduled_at = NOW()`, so it is claimable and no reference
    // names it. The `RETURNING` list already carries every hint column, so the
    // hint costs no extra statement.
    crate::dispatch::record_hints(rows.iter().map(PendingHintRow::to_hint).collect());
    Ok(!rows.is_empty())
}

/// Hint for sticky cross-worker routing when parking or enqueueing a task.
///
/// When both fields are set, the task is pinned to `worker_id` for `timeout`.
/// The in-process LRU cache of the worker can then serve follow-up replays
/// without reloading history from Postgres. A `None` hint leaves the task
/// unpinned.
#[derive(Debug, Clone, Copy)]
pub struct StickyHint<'a> {
    pub worker_id: &'a str,
    pub timeout: StdDuration,
}

impl<'a> StickyHint<'a> {
    /// Create a new sticky hint.
    #[must_use]
    pub const fn new(worker_id: &'a str, timeout: StdDuration) -> Self {
        Self { worker_id, timeout }
    }

    pub(super) fn chrono_timeout(self) -> HarvestResult<jiff::SignedDuration> {
        jiff::SignedDuration::try_from(self.timeout).map_err(|_| {
            crate::error::HarvestError::Config(
                "sticky_timeout exceeds the duration range".to_string(),
            )
        })
    }
}

/// Release the sticky pins of a worker that stops (issue #1798).
///
/// A pin hides a ready task from other workers until `sticky_until` passes.
/// A wake also re-arms the pin of a parked task. Without a release, each
/// execution pinned to a stopped worker waits up to one sticky window.
///
/// The release clears the pins of pending and parked rows. It does not
/// touch rows that the worker still runs. It also does not touch session
/// rows, because a session pin is a hard pin (issue #606). Returns the
/// number of released rows.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn release_worker_sticky_pins(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
) -> HarvestResult<usize> {
    diesel::sql_query(release_worker_sticky_pins_query())
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .execute(conn)
        .await
        .map_err(crate::error::database_error)
}

/// SQL for [`release_worker_sticky_pins`].
///
/// A parked row has `state = 'RUNNING'` with no `worker_id` and no
/// `started_at`. That is the shape `primary_repend_workflow_task_query`
/// re-pends.
pub(super) const fn release_worker_sticky_pins_query() -> &'static str {
    "UPDATE harvest_task_queue \
     SET sticky_worker_id = NULL, \
         sticky_until = NULL, \
         sticky_timeout = NULL \
     WHERE sticky_worker_id = $1 \
       AND session_id IS NULL \
       AND ( \
           state = 'PENDING' \
           OR (state = 'RUNNING' AND worker_id IS NULL AND started_at IS NULL) \
       )"
}

/// Pin a task row to a specific worker for best-effort sticky routing.
///
/// Overwrites any existing sticky affinity on the row with the new worker
/// and a fresh `sticky_until = NOW() + hint.timeout`. Use this after calls
/// like [`reschedule_task()`] or [`enqueue()`] when the caller wants the
/// target worker to preferentially claim the task once it becomes due.
///
/// Passing `None` clears any existing pin.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure or
/// [`crate::error::HarvestError::NotFound`] if the row does not exist.
pub async fn set_task_sticky_affinity(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    sticky: Option<StickyHint<'_>>,
) -> HarvestResult<()> {
    // Use DB NOW() for sticky_until so all rows agree on a single clock with
    // `claim_task` and `wake_workflow_task`. See `park_workflow_task` for the
    // rationale.
    let updated = if let Some(hint) = sticky {
        let timeout = hint.chrono_timeout()?;
        diesel::sql_query(
            "UPDATE harvest_task_queue \
             SET sticky_worker_id = $2, \
                 sticky_until = NOW() + $3, \
                 sticky_timeout = $3 \
             WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<diesel::sql_types::Text, _>(hint.worker_id)
        .bind::<diesel::sql_types::Interval, _>(timeout.to_pg_interval())
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?
    } else {
        use crate::schema::harvest_task_queue::dsl;
        diesel::update(dsl::harvest_task_queue.find(task_id))
            .set((
                dsl::sticky_worker_id.eq(None::<String>),
                dsl::sticky_until.eq(None::<crate::time::sql::SqlTimestamp>),
                dsl::sticky_timeout.eq(None::<crate::time::sql::PgDuration>),
            ))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?
    };

    if updated == 0 {
        return Err(crate::error::HarvestError::NotFound(format!(
            "task queue item {task_id} does not exist"
        )));
    }

    Ok(())
}
