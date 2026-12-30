//! Park and wake of workflow tasks.

use super::dispatch_hints::PendingHintRow;
use super::release_claim::StickyHint;
use super::task_type::IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::time::sql::ToPgInterval;
use crate::types::ExecutionId;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

/// Mark a running workflow task as parked while it waits on an external event.
///
/// Parked tasks stay in `RUNNING` state, so they remain attached to the same
/// workflow execution. Their worker ownership and start timestamp are cleared.
/// So wake-up paths can tell them from actively executing workflow tasks.
///
/// If `sticky` is supplied, the row is pinned to the given worker for the
/// configured duration. The next wake-up then tends to land back on the worker
/// that produced the park. The in-process LRU cache of that worker holds the
/// workflow state.
///
/// Returns `true` when a wake raced this park. The dropped-wake fallback of
/// `wake_workflow_task` requested it while the row was still claimed and
/// mid-processing. The same UPDATE that parks the row atomically reads and
/// clears the `wake_requested` flag. So this never misses a wake between the
/// terminal-state check of a caller and this call. A caller that cares about
/// dropped wakes should treat `true` like an already-observed terminal
/// sibling. It should re-wake at once via [`wake_workflow_task`]. A parked row
/// would otherwise wait for a wake that already happened.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn park_workflow_task(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    sticky: Option<StickyHint<'_>>,
) -> HarvestResult<bool> {
    park_statement(conn, task_id, sticky, true).await
}

/// [`park_workflow_task`] for the one caller whose park is **not** proof that
/// the parking worker can run this task (issue #804).
///
/// [`crate::worker::requeue_parent_on_transient_ingest_conflict`] (issue #779)
/// parks from inside the wake-event ingest, which runs *before* the handler
/// lookup in `process_workflow_task`. A worker with no handler for the type
/// reaches it too. A zero of the capability-miss accounting there would
/// restart the redelivery budget on a path that proves nothing about
/// capability. That weakens the escalation bound the release contract needs.
///
/// The preservation is the *absence* of the two SET assignments in the same
/// statement that parks the row. So the row is never observably zeroed. A
/// restore in a follow-up UPDATE would be wrong. The park commits in
/// autocommit mode. In the gap, a peer can claim the freshly parked row and
/// record its own miss. A capable peer can also park and legitimately reset
/// it. No single-statement merge of two whole snapshots is monotone against
/// both of those.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure, and
/// [`crate::error::HarvestError::NotFound`] when the task is not `RUNNING`.
pub async fn park_workflow_task_preserving_capability_misses(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    sticky: Option<StickyHint<'_>>,
) -> HarvestResult<bool> {
    park_statement(conn, task_id, sticky, false).await
}

/// [`park_workflow_task`] on a shared reference, for a pipeline.
///
/// It has no chaos point. The caller fires `QUEUE_PARK_BEFORE_UPDATE` before
/// the first send of the pipeline.
///
/// # Errors
///
/// Same as [`park_workflow_task`].
pub async fn send_park(
    shared: &AsyncPgConnection,
    task_id: Uuid,
    sticky: Option<StickyHint<'_>>,
) -> HarvestResult<bool> {
    park_statement(shared, task_id, sticky, true).await
}

/// SQL for [`send_fenced_park`].
///
/// It has the columns of [`park_workflow_task_sticky_query`]. A `NULL` worker
/// and timeout clear the pin, so one text covers both forms.
pub(super) const FENCED_PARK_SQL: &str = concat!(
    "WITH candidate AS ( \
         SELECT id, wake_requested FROM harvest_task_queue \
         WHERE id = $1 AND ",
    crate::row_guard::row_guard_sql!(
        "task_type = 'workflow' AND state = 'RUNNING' \
         AND worker_id = $4 AND attempt = $5 AND crash_strikes = $6"
    ),
    " FOR UPDATE \
     ), \
     updated AS ( \
         UPDATE harvest_task_queue t \
         SET worker_id = NULL, \
             started_at = NULL, \
             sticky_worker_id = $2, \
             sticky_until = NOW() + $3, \
             sticky_timeout = $3, \
             capability_misses = 0, \
             capability_miss_workers = '{}', \
             wake_requested = FALSE \
         FROM candidate \
         WHERE t.id = candidate.id \
         RETURNING candidate.wake_requested AS had_wake_requested \
     ) \
     SELECT had_wake_requested FROM updated"
);

/// [`send_park`] of a decision that started its activities eagerly.
///
/// It also matches the claim of the workflow task. See
/// [`ParkFence`](super::eager::ParkFence) for the reason.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::TerminalWriteClaimAmbiguous`] when
/// the worker lost the claim. The transaction must then roll back. Returns
/// [`crate::error::HarvestError::Database`] on update failure.
pub async fn send_fenced_park(
    shared: &AsyncPgConnection,
    fence: super::eager::ParkFence<'_>,
    sticky: Option<StickyHint<'_>>,
) -> HarvestResult<bool> {
    use diesel::OptionalExtension as _;
    use diesel::sql_types::{Integer, Interval, Nullable, Text};

    #[derive(diesel::QueryableByName)]
    struct Parked {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        had_wake_requested: bool,
    }

    let mut shared = shared;
    let task_id = fence.claim.task_id;
    let timeout = sticky.map(|hint| hint.chrono_timeout()).transpose()?;
    let parked: Option<Parked> = diesel::sql_query(FENCED_PARK_SQL)
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<Nullable<Text>, _>(sticky.map(|hint| hint.worker_id))
        .bind::<Nullable<Interval>, _>(timeout.map(|timeout| timeout.to_pg_interval()))
        .bind::<Text, _>(&fence.claim.worker_id)
        .bind::<Integer, _>(fence.claim.attempt)
        .bind::<Integer, _>(fence.crash_strikes)
        .cache_prepared()
        .get_result(&mut shared)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    parked
        .map(|row| row.had_wake_requested)
        .ok_or(crate::error::HarvestError::TerminalWriteClaimAmbiguous { task_id })
}

/// The park statement. A shared reference lets a caller send it in a pipeline.
async fn park_statement(
    shared: &AsyncPgConnection,
    task_id: Uuid,
    sticky: Option<StickyHint<'_>>,
    reset_capability_misses: bool,
) -> HarvestResult<bool> {
    use diesel::deserialize::QueryableByName;
    use diesel::sql_types::Bool;

    #[derive(QueryableByName)]
    struct WakeRequestedRow {
        #[diesel(sql_type = Bool)]
        had_wake_requested: bool,
    }

    // Chaos: kill/delay between the pre-park liveness check and the park's
    // atomic UPDATE — the #601 lost-wake window a concurrent wake can land in
    // (AC4). A kill here (owned conn in the reproducer's spawned task) rolls the
    // park back, leaving the task RUNNING with a dead worker.
    crate::chaos_point!(QUEUE_PARK_BEFORE_UPDATE);

    // Raw SQL computes `sticky_until` from Postgres `NOW()`, the clock of
    // `wake_workflow_task` and `claim_task`. It also captures the pre-update
    // `wake_requested` value atomically in the statement that clears it. A
    // `candidate` CTE locks the row with `FOR UPDATE` and reads its current
    // `wake_requested`. The `updated` CTE then clears it. A SELECT-then-UPDATE
    // in two round trips would race with the fallback UPDATE of
    // `wake_workflow_task`, in exactly the gap this mechanism closes.
    let mut shared = shared;
    // Issue #2252: the owner of the partition is the affinity of an owned
    // decision. Its row keeps no sticky pin, and the park clears an old one.
    let sticky = sticky.filter(|_| crate::decision_owner::pinned_decision().is_none());
    let rows: Vec<WakeRequestedRow> = if let Some(hint) = sticky {
        let timeout = hint.chrono_timeout()?;
        diesel::sql_query(park_workflow_task_sticky_query(reset_capability_misses))
            .bind::<diesel::sql_types::Uuid, _>(task_id)
            .bind::<diesel::sql_types::Text, _>(hint.worker_id)
            .bind::<diesel::sql_types::Interval, _>(timeout.to_pg_interval())
            .cache_prepared()
            .load(&mut shared)
            .await
            .map_err(crate::error::database_error)?
    } else {
        // No sticky hint: clear any stale affinity left by a previous worker
        // that ran with sticky routing enabled. Otherwise wake_workflow_task
        // refreshes sticky_until from the stored sticky_timeout column. It
        // then re-pins the execution to the old worker, although the current
        // worker runs with sticky routing disabled.
        diesel::sql_query(park_workflow_task_query(reset_capability_misses))
            .bind::<diesel::sql_types::Uuid, _>(task_id)
            .cache_prepared()
            .load(&mut shared)
            .await
            .map_err(crate::error::database_error)?
    };

    let Some(row) = rows.into_iter().next() else {
        return Err(crate::error::HarvestError::NotFound(format!(
            "workflow task queue item {task_id} is not running"
        )));
    };
    Ok(row.had_wake_requested)
}

/// Atomically read **and clear** a workflow task's `wake_requested` flag
/// (issue #950).
///
/// [`park_workflow_task`] already does this in the statement that parks the
/// row. But the timer sub-path of a suspension parks via [`reschedule_task`]
/// (`RUNNING` → `PENDING @ fires_at`), which does not touch the flag. A wake
/// can land on the still-claimed row *before* this transaction takes its lock.
/// It is then recorded only as `wake_requested = TRUE`. The reschedule would
/// silently discard it. The task would sleep until its deadline, although its
/// event already arrived. The generalized mixed-batch persist path calls this,
/// so the reschedule sub-path honours the flag too.
///
/// A wake that lands *after* this call blocks on the row lock of this
/// statement. It is then re-evaluated against the committed row. There the
/// `mixed_signal_suspension` arm of [`primary_repend_workflow_task_query`]
/// pulls the `PENDING` row forward. So no wake can fall between the two.
///
/// Returns `true` only when the flag was set; `false` both when it was already
/// clear and when the task row no longer exists.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn take_wake_requested(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
) -> HarvestResult<bool> {
    use diesel::deserialize::QueryableByName;
    use diesel::sql_types::Bool;

    #[derive(QueryableByName)]
    struct WakeRequestedRow {
        #[diesel(sql_type = Bool)]
        had_wake_requested: bool,
    }

    let rows: Vec<WakeRequestedRow> = diesel::sql_query(take_wake_requested_query())
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .cache_prepared()
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(rows
        .into_iter()
        .next()
        .is_some_and(|r| r.had_wake_requested))
}

/// SQL for [`take_wake_requested`]. Extracted as a `const fn` so the
/// `candidate`/`updated` CTE split (which captures `wake_requested` before
/// clearing it) is unit-testable without a database.
pub(super) const fn take_wake_requested_query() -> &'static str {
    "WITH candidate AS ( \
         SELECT id, wake_requested FROM harvest_task_queue \
         WHERE id = $1 AND task_type = 'workflow' \
         FOR UPDATE \
     ), \
     updated AS ( \
         UPDATE harvest_task_queue t \
         SET wake_requested = FALSE \
         FROM candidate \
         WHERE t.id = candidate.id \
         RETURNING candidate.wake_requested AS had_wake_requested \
     ) \
     SELECT had_wake_requested FROM updated"
}

/// SQL for [`park_workflow_task`] when a sticky hint is supplied. Extracted as
/// a `const fn` so its shape (the `candidate`/`updated` CTE split that captures
/// `wake_requested` before clearing it) is unit-testable without a database.
///
/// Parking resets `capability_misses` (issue #804). A workflow task row is
/// long-lived, because the entire execution reuses it. Parking is the dominant
/// suspension path: activity, signal, child workflow and mutex. Only a timer
/// suspension goes through [`reschedule_task`]. Nearly every caller runs only
/// AFTER the handler lookup in `process_workflow_task` succeeded. So a park
/// proves that a capable worker handled this row, and the consecutive-miss
/// budget must start clean. Otherwise the counter accumulates over the whole
/// life of the execution. A long-lived entity workflow would then escalate
/// during a later, unrelated deploy, while a capable worker is demonstrably
/// live. `primary_repend_workflow_task_query` needs no equivalent reset. Only
/// this statement produces the parked state it matches.
///
/// **One caller is *not* proof of capability**, so it passes
/// `reset_capability_misses = false`.
/// [`crate::worker::requeue_parent_on_transient_ingest_conflict`] (issue #779)
/// parks from inside the wake-event ingest, which runs *before* the handler
/// lookup. A worker with no handler for the type can reach it. A zero of the
/// counter there would restart the consecutive-miss budget on a path that
/// proves nothing. That weakens the escalation bound the release contract
/// needs. The preservation is the *absence* of the two SET assignments in this
/// same statement, not a follow-up restore UPDATE. The park commits in
/// autocommit mode. Before a second statement lands, a peer can claim the
/// freshly parked row and record its own miss. A capable peer can also park
/// and legitimately reset it. No single-statement merge of two whole snapshots
/// is monotone against both.
pub const fn park_workflow_task_sticky_query(reset_capability_misses: bool) -> &'static str {
    if reset_capability_misses {
        concat!(
            "WITH candidate AS ( \
             SELECT id, wake_requested FROM harvest_task_queue \
             WHERE id = $1 AND ",
            crate::row_guard::row_guard_sql!("task_type = 'workflow' AND state = 'RUNNING'"),
            " FOR UPDATE \
         ), \
         updated AS ( \
             UPDATE harvest_task_queue t \
             SET worker_id = NULL, \
                 started_at = NULL, \
                 sticky_worker_id = $2, \
                 sticky_until = NOW() + $3, \
                 sticky_timeout = $3, \
                 capability_misses = 0, \
                 capability_miss_workers = '{}', \
                 wake_requested = FALSE \
             FROM candidate \
             WHERE t.id = candidate.id \
             RETURNING candidate.wake_requested AS had_wake_requested \
         ) \
         SELECT had_wake_requested FROM updated"
        )
    } else {
        concat!(
            "WITH candidate AS ( \
             SELECT id, wake_requested FROM harvest_task_queue \
             WHERE id = $1 AND ",
            crate::row_guard::row_guard_sql!("task_type = 'workflow' AND state = 'RUNNING'"),
            " FOR UPDATE \
         ), \
         updated AS ( \
             UPDATE harvest_task_queue t \
             SET worker_id = NULL, \
                 started_at = NULL, \
                 sticky_worker_id = $2, \
                 sticky_until = NOW() + $3, \
                 sticky_timeout = $3, \
                 wake_requested = FALSE \
             FROM candidate \
             WHERE t.id = candidate.id \
             RETURNING candidate.wake_requested AS had_wake_requested \
         ) \
         SELECT had_wake_requested FROM updated"
        )
    }
}

/// SQL for [`park_workflow_task`] when no sticky hint is supplied. See
/// [`park_workflow_task_sticky_query`] for the `reset_capability_misses`
/// contract.
pub const fn park_workflow_task_query(reset_capability_misses: bool) -> &'static str {
    if reset_capability_misses {
        concat!(
            "WITH candidate AS ( \
             SELECT id, wake_requested FROM harvest_task_queue \
             WHERE id = $1 AND ",
            crate::row_guard::row_guard_sql!("task_type = 'workflow' AND state = 'RUNNING'"),
            " FOR UPDATE \
         ), \
         updated AS ( \
             UPDATE harvest_task_queue t \
             SET worker_id = NULL, \
                 started_at = NULL, \
                 sticky_worker_id = NULL, \
                 sticky_until = NULL, \
                 sticky_timeout = NULL, \
                 capability_misses = 0, \
                 capability_miss_workers = '{}', \
                 wake_requested = FALSE \
             FROM candidate \
             WHERE t.id = candidate.id \
             RETURNING candidate.wake_requested AS had_wake_requested \
         ) \
         SELECT had_wake_requested FROM updated"
        )
    } else {
        concat!(
            "WITH candidate AS ( \
             SELECT id, wake_requested FROM harvest_task_queue \
             WHERE id = $1 AND ",
            crate::row_guard::row_guard_sql!("task_type = 'workflow' AND state = 'RUNNING'"),
            " FOR UPDATE \
         ), \
         updated AS ( \
             UPDATE harvest_task_queue t \
             SET worker_id = NULL, \
                 started_at = NULL, \
                 sticky_worker_id = NULL, \
                 sticky_until = NULL, \
                 sticky_timeout = NULL, \
                 wake_requested = FALSE \
             FROM candidate \
             WHERE t.id = candidate.id \
             RETURNING candidate.wake_requested AS had_wake_requested \
         ) \
         SELECT had_wake_requested FROM updated"
        )
    }
}

/// Wake a parked workflow task for the given execution so replay can continue.
///
/// This resets any parked workflow task row for `exec_id` back to `PENDING`
/// and schedules it immediately. Only parked `RUNNING` rows with no worker
/// ownership are eligible. Actively executing `RUNNING` rows and `PENDING`
/// rows (e.g. timer-scheduled tasks) are intentionally excluded. If no parked
/// workflow task exists, this is a no-op.
///
/// If the parked row carries a `sticky_timeout`, `sticky_until` becomes
/// `NOW() + sticky_timeout`. So the pinned worker gets a fresh grace period
/// each time the task becomes claimable. Rows without a stored timeout keep
/// their existing `sticky_until` value, which simply expires if stale.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn wake_workflow_task(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<()> {
    let replies = send_wake(conn, exec_id).await;
    finish_wake(conn, exec_id, replies).await
}

/// The replies of [`send_wake`]. Hand them to [`finish_wake`].
pub struct WakeReplies {
    repended: HarvestResult<Vec<PendingHintRow>>,
    already_due: HarvestResult<Vec<PendingHintRow>>,
}

/// Send the first two statements of [`wake_workflow_task`] in one pipeline:
/// the primary re-pend, then the already-due read.
///
/// The read sees the row that the re-pend changed, as it does when the two
/// run one after the other. A caller can put this in a pipeline of its own.
pub async fn send_wake(shared: &AsyncPgConnection, exec_id: ExecutionId) -> WakeReplies {
    let (repended, already_due) = futures::future::join(
        primary_repend_workflow_task(shared, exec_id),
        load_already_due(shared, exec_id),
    )
    .await;
    WakeReplies {
        repended,
        already_due,
    }
}

/// Finish the wake that [`send_wake`] started: the fallback for a claimed
/// task, the dispatch hints and the notes.
///
/// # Errors
///
/// Same as [`wake_workflow_task`].
pub async fn finish_wake(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    replies: WakeReplies,
) -> HarvestResult<()> {
    let mut repended = replies.repended?;

    // Dropped-wake fix: this covers the case where no row was parked and
    // re-pended above. The target workflow task may then be claimed and
    // mid-processing (state = 'RUNNING', worker_id IS NOT NULL), not parked.
    // An example is an in-flight decision cycle that dispatched a fan-out and
    // still runs when a sibling child completes. The UPDATE above cannot
    // re-pend such a row, because it does not match the "parked" WHERE clause
    // yet. So this wake would be silently dropped, with no durable trace. The
    // in-flight cycle would park and wait for a wake that is already gone.
    // Only a later, unrelated wake or the next poll-interval sweep would
    // recover it. So fall back to marking the row `wake_requested = TRUE`.
    // `park_workflow_task` atomically reads and clears this flag when the
    // in-flight cycle later parks. If it was set, it re-pends at once instead
    // of parking. That closes the race, and this call never blocks or retries.
    let already_due = if repended.is_empty() {
        let fallback_updated = diesel::sql_query(wake_requested_fallback_query())
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .cache_prepared()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

        if fallback_updated == 0 {
            // Closes a residual race (PR #901 review). The
            // `candidate SELECT ... FOR UPDATE` of `park_workflow_task` can lock
            // this row before the fallback UPDATE above runs. The fallback then
            // blocks on that row lock and does not skip it. Its WHERE clause
            // matched the pre-park, still-owned snapshot of the row. Once the
            // park commits, Postgres re-checks that WHERE clause against the
            // just-committed row. That row now has `worker_id = NULL`, so it no
            // longer matches. `wake_requested` is then silently never set. Yet
            // the park that the wake raced just committed the parked target
            // row of this wake. So retry the primary re-pend query once. The
            // row is usually parked now, the common outcome of that race. The
            // retry catches it directly, without `wake_requested`.
            repended = primary_repend_workflow_task(conn, exec_id).await?;
        }
        // The fallback can wait for a park. So read again, after it. The first
        // read is not used here, so its error does not stop the fallback.
        load_already_due(conn, exec_id).await?
    } else {
        replies.already_due?
    };

    // A workflow task may already be PENDING with an elapsed `scheduled_at`.
    // For example, a timer fired while the execution was PAUSED (issue #383).
    // The task was enqueued, but the UPDATE above never re-pended it. It is
    // claimable at once when the execution is RUNNING again. But no fresh
    // NOTIFY went out for it, so a LISTEN-based worker sleeps until the next
    // poll interval. Notify those queues too, so resume re-arms promptly.
    repended.extend(already_due);

    // Dispatch hints (issue #1312), one per re-pended or already-due row. The
    // `wake_requested` fallback needs none: it leaves the row `RUNNING` with
    // its owner, so there is nothing for a channel reader to claim.
    //
    // The vector is built only when a channel is installed. A deployment
    // without one pays one atomic load rather than one allocation per wake.
    if crate::dispatch::hints_wanted() {
        crate::dispatch::record_hints(
            repended
                .iter()
                .map(PendingHintRow::to_hint)
                .collect::<Vec<_>>(),
        );
    }

    let mut queue_names: Vec<String> = repended
        .into_iter()
        .map(|row| row.queue_name)
        .collect::<Vec<_>>();
    queue_names.sort();
    queue_names.dedup();

    // Issue #2253: the owner of the run's partition wakes too.
    crate::notify::notify_workflow_task_woken(
        conn,
        None,
        &queue_names,
        Uuid::nil(),
        exec_id.as_uuid(),
    )
    .await?;

    Ok(())
}

/// Reads the workflow task of `exec_id` when it is `PENDING` and due.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] when the read fails.
async fn load_already_due(
    conn: &AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<PendingHintRow>> {
    let mut shared = conn;
    diesel::sql_query(already_due_workflow_task_query())
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .bind::<diesel::sql_types::Timestamptz, _>(Timestamp::now().to_diesel())
        .cache_prepared()
        .load(&mut shared)
        .await
        .map_err(crate::error::database_error)
}

/// Runs the primary re-pend `UPDATE` of [`wake_workflow_task`].
///
/// It resets a parked (or elapsed mixed-signal-suspension) workflow task row
/// for `exec_id` back to `PENDING`. It returns a `PendingHintRow` for each row
/// it touched. It is a separate function so the dropped-wake fallback can retry
/// it after it loses the `park_workflow_task` row-lock race.
///
/// `created_at` becomes `clock_timestamp()`, the wake instant. This re-pends
/// an *old* parked workflow task with a freshly backdated `scheduled_at`
/// (= now - skew). The stale insert-time `created_at` is older than that. So
/// without a fresh `created_at`, the floor `GREATEST(scheduled_at, created_at)`
/// picks the backdated wake timestamp. An immediately claimed follow-up task
/// would then report ~skew seconds of phantom latency (issue #501 review). The
/// wake instant is the true eligibility of this cycle. So a wake served at once
/// correctly reports ~0.
///
/// Also clears `timer_fires_at` (issue #1402). A signal, child, or
/// external handoff woke this row, not whatever timer last armed it.
/// That marker must not survive to name the wrong cause later.
///
/// The statement returns the hint columns rather than `queue_name` alone
/// (issue #1312). A re-pended row is then published to the dispatch channel
/// with its own id, due time and priority.
async fn primary_repend_workflow_task(
    conn: &AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<PendingHintRow>> {
    let mut shared = conn;
    let rows: Vec<PendingHintRow> = diesel::sql_query(primary_repend_workflow_task_query())
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .bind::<diesel::sql_types::Timestamptz, _>(
            (Timestamp::now() - IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE).to_diesel(),
        )
        .cache_prepared()
        .load(&mut shared)
        .await
        .map_err(crate::error::database_error)?;

    Ok(rows)
}

/// SQL for [`primary_repend_workflow_task`]. Extracted as a `const fn` so its
/// WHERE clause is unit-testable without a database.
///
/// The `state` and `worker_id` tests go through `row_guard_sql!`. The plain
/// `task_type` test lets the planner read the row through
/// `idx_harvest_tq_workflow_task`, which holds one row for each run.
pub const fn primary_repend_workflow_task_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue \
         SET state = 'PENDING', \
             worker_id = NULL, \
             started_at = NULL, \
             scheduled_at = $2, \
             created_at = clock_timestamp(), \
             activity_name = NULL, \
             timer_fires_at = NULL, \
             sticky_until = CASE \
                 WHEN sticky_worker_id IS NOT NULL AND sticky_timeout IS NOT NULL \
                 THEN NOW() + sticky_timeout \
                 ELSE sticky_until \
             END \
         WHERE workflow_exec_id = $1 AND task_type = 'workflow' AND ",
        crate::row_guard::row_guard_sql!(
            "(state = 'RUNNING' AND worker_id IS NULL AND started_at IS NULL) \
             OR (state = 'PENDING' AND scheduled_at > $2 \
                 AND activity_name = 'mixed_signal_suspension')"
        ),
        " RETURNING id, queue_name, scheduled_at, priority, task_type"
    )
}

/// SQL for the due-row read of [`wake_workflow_task`]: the `PENDING`
/// workflow task of `$1` that is due by `$2`. The guard goes through
/// `row_guard_sql!`, as in [`primary_repend_workflow_task_query`].
pub const fn already_due_workflow_task_query() -> &'static str {
    concat!(
        "SELECT id, queue_name, scheduled_at, priority, task_type FROM harvest_task_queue \
         WHERE workflow_exec_id = $1 AND task_type = 'workflow' AND ",
        crate::row_guard::row_guard_sql!("state = 'PENDING'"),
        " AND scheduled_at <= $2"
    )
}

/// SQL for [`wake_workflow_task`]'s dropped-wake fallback: marks a still-claimed
/// `RUNNING` row (`worker_id IS NOT NULL`) as wake-requested when the primary
/// re-pend UPDATE above matched no parked row. Extracted as a `const fn` so its
/// WHERE clause is unit-testable without a database. The guard goes through
/// `row_guard_sql!`, as in [`primary_repend_workflow_task_query`].
pub const fn wake_requested_fallback_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue \
         SET wake_requested = TRUE \
         WHERE workflow_exec_id = $1 AND task_type = 'workflow' AND ",
        crate::row_guard::row_guard_sql!("state = 'RUNNING' AND worker_id IS NOT NULL")
    )
}
