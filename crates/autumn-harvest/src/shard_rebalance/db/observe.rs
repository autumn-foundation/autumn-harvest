//! The SQL half of the quiescence predicate and its observation.

use diesel::sql_types::{BigInt, Bool, Nullable, Text, Uuid as SqlUuid};
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use uuid::Uuid;

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::types::ExecutionId;

use crate::shard_rebalance::QuiescenceObservation;

/// The SQL half of the quiescence predicate, as one AND-able fragment over
/// an alias `e` bound to `harvest_workflow_executions`.
///
/// This exists so the cutover's `WHERE` clause and the candidate re-check
/// evaluate **the same facts** the pure predicate does. It is the one place
/// SQL and Rust could drift, so it is written once and
/// `the_sql_predicate_agrees_with_the_pure_predicate` in
/// `shard_rebalance_db_tests.rs` pins them together against real rows.
pub const QUIESCENCE_SQL: &str = concat!(
    "\
    e.state = 'RUNNING' \
    AND e.parent_id IS NULL \
    AND e.schedule_id IS NULL \
    AND e.start_source IS DISTINCT FROM 'fork' \
    AND e.nd_blocked_at IS NULL \
    AND NOT EXISTS (SELECT 1 FROM harvest_task_queue t WHERE t.workflow_exec_id = e.id \
        AND t.task_type = 'workflow' AND t.state = 'RUNNING' AND t.worker_id IS NOT NULL) \
    AND NOT EXISTS (SELECT 1 FROM harvest_task_queue t WHERE t.workflow_exec_id = e.id \
        AND t.task_type = 'workflow' AND t.state = 'PENDING' AND t.scheduled_at <= NOW()) \
    AND NOT EXISTS (SELECT 1 FROM harvest_task_queue t WHERE t.workflow_exec_id = e.id \
        AND t.task_type = 'workflow' AND t.state IN ('PENDING', 'RUNNING') AND t.wake_requested) \
    AND (SELECT count(*) FROM harvest_task_queue t WHERE t.workflow_exec_id = e.id \
        AND t.task_type = 'workflow' AND ((t.state = 'RUNNING' AND t.worker_id IS NULL) \
        OR (t.state = 'PENDING' AND t.scheduled_at > NOW()))) <= 1 \
    AND NOT EXISTS (SELECT 1 FROM harvest_task_queue t WHERE t.workflow_exec_id = e.id \
        AND t.task_type <> 'workflow' AND t.state IN ('PENDING', 'RUNNING')) \
    AND NOT EXISTS (SELECT 1 FROM harvest_signals s WHERE s.workflow_exec_id = e.id \
        AND NOT s.consumed) \
    AND NOT EXISTS (SELECT 1 FROM harvest_completion_deliveries d \
        WHERE d.workflow_exec_id = e.id \
        AND d.state IN ('PENDING', 'INFLIGHT')) \
    AND NOT EXISTS (SELECT 1 FROM harvest_sessions ss WHERE ss.workflow_exec_id = e.id \
        AND ss.state = 'ACTIVE') \
    AND NOT EXISTS (SELECT 1 FROM harvest_external_tasks x WHERE x.workflow_exec_id = e.id \
        AND x.state = 'PENDING') \
    AND NOT EXISTS (SELECT 1 FROM harvest_workflow_executions c WHERE c.parent_id = e.id \
        AND c.state IN ('RUNNING', 'PAUSED', 'MIGRATING', 'MIGRATED')) \
    AND NOT EXISTS (",
    live_fork_lineage_sql!(),
    ") \
    AND NOT EXISTS (SELECT 1 FROM harvest_cross_shard_children x \
        WHERE x.parent_exec_id = e.id) \
    AND NOT EXISTS (SELECT 1 FROM harvest_mutex_locks ml \
        WHERE ml.holder_exec_id = e.id) \
    AND NOT EXISTS (SELECT 1 FROM harvest_mutex_waiters mw \
        WHERE mw.waiter_exec_id = e.id) \
    AND NOT EXISTS (SELECT 1 FROM harvest_dead_letters dl \
        WHERE dl.workflow_exec_id = e.id)"
);

/// The second half of the cutover's `WHERE`: "the source history is still
/// exactly the history verification passed on".
///
/// Quiescence alone is not enough to license a seal. Verification proves the
/// copy matches the source *as of the copy*. The cutover happens afterwards:
/// immediately in the end-to-end path, but possibly hours later on a resume
/// after a crash at `VERIFIED`. In between, the run can legitimately wake,
/// execute a full decision cycle, append events and park again on a fresh
/// timer. It is quiescent once more, and every predicate in
/// [`QUIESCENCE_SQL`] passes. A cutover that checks only quiescence would
/// seal it and activate a copy without that cycle. Lost progress, not a
/// lost wake, and invisible afterwards.
///
/// Events are append-only with a monotonic per-execution `event_id`, so the
/// `(count, max)` pair recorded at verification moves on any append. A record
/// with no recorded mark — one written before this guard existed — matches
/// nothing and declines, which is the fail-closed direction.
pub(super) const HISTORY_UNCHANGED_SQL: &str = "\
    EXISTS (SELECT 1 FROM harvest_shard_migrations m \
             WHERE m.execution_id = e.id \
               AND m.verified_event_count IS NOT NULL \
               AND m.verified_max_event_id IS NOT NULL \
               AND m.verified_event_count = (SELECT count(*) FROM harvest_events ev \
                                              WHERE ev.workflow_exec_id = e.id) \
               AND m.verified_max_event_id = \
                     COALESCE((SELECT max(ev.event_id) FROM harvest_events ev \
                                WHERE ev.workflow_exec_id = e.id), -1))";

/// The cutover guard for issue #1317's legal-hold race.
///
/// `verify_target_copy` stamps the source's `legal_hold_set_at` as it
/// stood at verification time. A hold placed or released before the
/// cutover is exactly the drift `set_legal_hold`/release leave behind:
/// `legal_hold_set_at` moves from NULL to a timestamp, or back. Requiring
/// the live value to still match here closes the window, the same way
/// `HISTORY_UNCHANGED_SQL` closes it for appended events.
///
/// `legal_hold_verified` must also be true. NULL is a valid, common
/// `verified_legal_hold_set_at` value: "verified, no hold". So it cannot
/// double as "never verified by code that knows this column exists". A
/// rolling deploy can leave a record verified by an old worker with the
/// column at its default. The flag fails that record's cutover closed
/// instead of matching it by coincidence.
pub(super) const LEGAL_HOLD_UNCHANGED_SQL: &str = "\
    EXISTS (SELECT 1 FROM harvest_shard_migrations m \
             WHERE m.execution_id = e.id AND m.legal_hold_verified \
               AND m.verified_legal_hold_set_at IS NOT DISTINCT FROM e.legal_hold_set_at)";

// One column per fact of `QuiescenceObservation`, bools included.
#[allow(clippy::struct_excessive_bools)]
#[derive(diesel::QueryableByName)]
struct QuiescenceRow {
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Nullable<SqlUuid>)]
    parent_id: Option<Uuid>,
    #[diesel(sql_type = Bool)]
    schedule_attributed: bool,
    #[diesel(sql_type = Bool)]
    fork_lineage: bool,
    #[diesel(sql_type = Bool)]
    nd_blocked: bool,
    #[diesel(sql_type = BigInt)]
    claimed_workflow_tasks: i64,
    #[diesel(sql_type = BigInt)]
    due_pending_tasks: i64,
    #[diesel(sql_type = BigInt)]
    parked_workflow_tasks: i64,
    #[diesel(sql_type = Bool)]
    wake_requested: bool,
    #[diesel(sql_type = BigInt)]
    live_activity_tasks: i64,
    #[diesel(sql_type = BigInt)]
    unconsumed_signals: i64,
    #[diesel(sql_type = BigInt)]
    inflight_completion_deliveries: i64,
    #[diesel(sql_type = BigInt)]
    active_sessions: i64,
    #[diesel(sql_type = BigInt)]
    live_external_tasks: i64,
    #[diesel(sql_type = BigInt)]
    live_children: i64,
    #[diesel(sql_type = BigInt)]
    live_forks: i64,
    #[diesel(sql_type = BigInt)]
    cross_shard_child_rows: i64,
    #[diesel(sql_type = BigInt)]
    held_mutex_locks: i64,
    #[diesel(sql_type = BigInt)]
    queued_mutex_waiters: i64,
    #[diesel(sql_type = BigInt)]
    dead_letter_rows: i64,
}

/// The facts of one execution that [`observe_quiescence`] reads. `$1` is its id.
pub const OBSERVE_SQL: &str = concat!(
    "\
    SELECT e.state, \
           e.parent_id, \
           (e.schedule_id IS NOT NULL) AS schedule_attributed, \
           (e.start_source IS NOT DISTINCT FROM 'fork') AS fork_lineage, \
           (e.nd_blocked_at IS NOT NULL) AS nd_blocked, \
           (SELECT count(*) FROM harvest_task_queue t WHERE t.workflow_exec_id = e.id \
              AND t.task_type = 'workflow' AND t.state = 'RUNNING' \
              AND t.worker_id IS NOT NULL)::BIGINT AS claimed_workflow_tasks, \
           (SELECT count(*) FROM harvest_task_queue t WHERE t.workflow_exec_id = e.id \
              AND t.task_type = 'workflow' AND t.state = 'PENDING' \
              AND t.scheduled_at <= NOW())::BIGINT AS due_pending_tasks, \
           (SELECT count(*) FROM harvest_task_queue t WHERE t.workflow_exec_id = e.id \
              AND t.task_type = 'workflow' \
              AND ((t.state = 'RUNNING' AND t.worker_id IS NULL) \
                   OR (t.state = 'PENDING' AND t.scheduled_at > NOW())))::BIGINT \
              AS parked_workflow_tasks, \
           COALESCE((SELECT bool_or(t.wake_requested) FROM harvest_task_queue t \
              WHERE t.workflow_exec_id = e.id AND t.task_type = 'workflow' \
                AND t.state IN ('PENDING', 'RUNNING')), FALSE) AS wake_requested, \
           (SELECT count(*) FROM harvest_task_queue t WHERE t.workflow_exec_id = e.id \
              AND t.task_type <> 'workflow' \
              AND t.state IN ('PENDING', 'RUNNING'))::BIGINT AS live_activity_tasks, \
           (SELECT count(*) FROM harvest_signals s WHERE s.workflow_exec_id = e.id \
              AND NOT s.consumed)::BIGINT AS unconsumed_signals, \
           (SELECT count(*) FROM harvest_completion_deliveries d \
              WHERE d.workflow_exec_id = e.id \
                AND d.state IN ('PENDING', 'INFLIGHT'))::BIGINT \
              AS inflight_completion_deliveries, \
           (SELECT count(*) FROM harvest_sessions ss WHERE ss.workflow_exec_id = e.id \
              AND ss.state = 'ACTIVE')::BIGINT AS active_sessions, \
           (SELECT count(*) FROM harvest_external_tasks x WHERE x.workflow_exec_id = e.id \
              AND x.state = 'PENDING')::BIGINT AS live_external_tasks, \
           (SELECT count(*) FROM harvest_workflow_executions c WHERE c.parent_id = e.id \
              AND c.state IN ('RUNNING', 'PAUSED', 'MIGRATING', 'MIGRATED'))::BIGINT \
              AS live_children, \
           (SELECT count(*) FROM (",
    live_fork_lineage_sql!(),
    ") AS live)::BIGINT AS live_forks, \
           (SELECT count(*) FROM harvest_cross_shard_children x \
              WHERE x.parent_exec_id = e.id)::BIGINT AS cross_shard_child_rows, \
           (SELECT count(*) FROM harvest_mutex_locks ml \
              WHERE ml.holder_exec_id = e.id)::BIGINT AS held_mutex_locks, \
           (SELECT count(*) FROM harvest_mutex_waiters mw \
              WHERE mw.waiter_exec_id = e.id)::BIGINT AS queued_mutex_waiters, \
           (SELECT count(*) FROM harvest_dead_letters dl \
              WHERE dl.workflow_exec_id = e.id)::BIGINT AS dead_letter_rows \
    FROM harvest_workflow_executions e \
    WHERE e.id = $1"
);

/// Gather the facts
/// [`assess_quiescence`](crate::shard_rebalance::assess_quiescence) needs for
/// one execution.
///
/// # Errors
///
/// [`HarvestError::NotFound`] when the execution does not exist on this
/// shard, [`HarvestError::Database`] on query failure.
pub async fn observe_quiescence(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<QuiescenceObservation> {
    let row: Option<QuiescenceRow> = diesel::sql_query(OBSERVE_SQL)
        .bind::<SqlUuid, _>(exec_id.as_uuid())
        .get_result(conn)
        .await
        .optional_row()?;

    let row = row.ok_or_else(|| HarvestError::NotFound(exec_id.to_string()))?;

    Ok(QuiescenceObservation {
        state: row.state,
        parent_id: row.parent_id.map(ExecutionId::from_uuid),
        schedule_attributed: row.schedule_attributed,
        fork_lineage: row.fork_lineage,
        claimed_workflow_tasks: row.claimed_workflow_tasks,
        due_pending_tasks: row.due_pending_tasks,
        parked_workflow_tasks: row.parked_workflow_tasks,
        wake_requested: row.wake_requested,
        live_activity_tasks: row.live_activity_tasks,
        unconsumed_signals: row.unconsumed_signals,
        inflight_completion_deliveries: row.inflight_completion_deliveries,
        active_sessions: row.active_sessions,
        live_external_tasks: row.live_external_tasks,
        live_children: row.live_children,
        live_forks: row.live_forks,
        cross_shard_child_rows: row.cross_shard_child_rows,
        held_mutex_locks: row.held_mutex_locks,
        queued_mutex_waiters: row.queued_mutex_waiters,
        dead_letter_rows: row.dead_letter_rows,
        nd_blocked: row.nd_blocked,
    })
}

pub(super) trait OptionalRow<T> {
    fn optional_row(self) -> HarvestResult<Option<T>>;
}

impl<T> OptionalRow<T> for Result<T, diesel::result::Error> {
    fn optional_row(self) -> HarvestResult<Option<T>> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(diesel::result::Error::NotFound) => Ok(None),
            Err(e) => Err(database_error(e)),
        }
    }
}
