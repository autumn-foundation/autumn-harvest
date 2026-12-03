//! SQL builders that find expired tasks, executions and outbox rows.

// ---------------------------------------------------------------------------
// SQL query builders
// ---------------------------------------------------------------------------

/// SQL query to find RUNNING tasks with expired heartbeat timeout.
///
/// A task is considered heartbeat-timed-out when:
/// - `state = 'RUNNING'`
/// - `heartbeat_timeout IS NOT NULL`
/// - `last_heartbeat_at + heartbeat_timeout < NOW()` (or `started_at` if no heartbeat yet)
#[must_use]
pub const fn heartbeat_timeout_query() -> &'static str {
    "SELECT * FROM harvest_task_queue \
     WHERE state = 'RUNNING' \
     AND heartbeat_timeout IS NOT NULL \
     AND COALESCE(last_heartbeat_at, started_at) + heartbeat_timeout < NOW()"
}

/// SQL query to find RUNNING tasks that exceeded their start-to-close timeout.
///
/// A task is considered start-to-close-timed-out when:
/// - `state = 'RUNNING'`
/// - `start_to_close IS NOT NULL`
/// - `started_at + start_to_close < NOW()`
#[must_use]
pub const fn start_to_close_timeout_query() -> &'static str {
    "SELECT * FROM harvest_task_queue \
     WHERE state = 'RUNNING' \
     AND start_to_close IS NOT NULL \
     AND started_at + start_to_close < NOW()"
}

/// SQL query to find PENDING tasks that exceeded their schedule-to-start timeout.
///
/// A task is considered schedule-to-start-timed-out when:
/// - `state = 'PENDING'`
/// - `schedule_to_start IS NOT NULL`
/// - `scheduled_at + schedule_to_start < NOW()`
/// - the task is not **frozen** by a pause (see below)
///
/// Frozen-row carve-out (issue #609): a pause can leave a PENDING row of a
/// `PAUSED` execution whose unshifted `schedule_to_close_at` has elapsed. The
/// claim query requires `schedule_to_close_at > NOW()`, so such a row is
/// unclaimable. The pause-aware `ScheduleToClose` scanner spares it, so it
/// stays frozen until resume shifts its deadline forward. While frozen, its
/// schedule-to-start clock is not a genuine worker-capacity signal. Enforcing
/// it would kill a task that the pause machinery preserves on purpose.
///
/// The exclusion covers only those frozen rows. Activities are not
/// pause-gated, so a PENDING activity of a paused execution stays claimable
/// when its `schedule_to_close_at` is NULL or still ahead. Its
/// schedule-to-start signal stays genuine and stays enforced. On resume,
/// [`crate::execution::shift_schedule_to_close_on_resume_query`] shifts
/// `scheduled_at` forward by the pause span for exactly the frozen rows. A
/// resumed row then does not die at once on a budget that the pause consumed.
///
/// Queue-pause carve-out (issue #619): a task held by a **queue** pause is not
/// a genuine worker-capacity signal either. An operator froze its queue on
/// purpose; the fleet is not short of capacity. Enforcing schedule-to-start
/// would fail exactly the work the hold protects (AC3/AC4). Unlike the
/// frozen-row carve-out, this exclusion is unconditional for the queue. Every
/// PENDING row on a paused queue is unclaimable, whatever its
/// `schedule_to_close_at`. The absolute `schedule_to_close` deadline keeps
/// ticking during a queue pause, an explicit out-of-scope decision in #619. So
/// that scanner has no matching carve-out.
///
/// Activity-pause carve-out (issue #807): the same reasoning one level down. A
/// task held because an operator paused its *activity type* is unclaimable.
/// Its schedule-to-start clock is not a genuine worker-capacity signal.
/// Enforcing it would fail the work the hold preserves, against AC3 ("remain
/// `PENDING` (not failed, not DLQ'd)"). On resume,
/// [`crate::activity_pause::resume_shift_scheduled_at_query`] credits the held
/// time back, so the thaw does not kill the released backlog at once.
///
/// The anti-join carries its own `task_type = 'activity'` scope. So a workflow
/// task keeps its schedule-to-start enforced, even with a non-NULL
/// `activity_name` (the `'mixed_signal_suspension'` sentinel).
/// [`crate::activity_pause::activity_pause_anti_join`] explains why that scope
/// is structural, not a NULL-semantics coincidence.
#[must_use]
pub const fn schedule_to_start_timeout_query() -> &'static str {
    "SELECT t.* FROM harvest_task_queue t \
     WHERE t.state = 'PENDING' \
     AND t.schedule_to_start IS NOT NULL \
     AND t.scheduled_at + t.schedule_to_start < NOW() \
     AND NOT EXISTS (SELECT 1 FROM harvest_queue_pauses qp \
         WHERE qp.queue_name = t.queue_name) \
     AND NOT EXISTS (SELECT 1 FROM harvest_activity_pauses ap \
         WHERE ap.activity_name = t.activity_name \
           AND t.task_type = 'activity') \
     AND NOT (\
         t.schedule_to_close_at IS NOT NULL \
         AND t.schedule_to_close_at <= NOW() \
         AND EXISTS (\
             SELECT 1 FROM harvest_workflow_executions e \
             WHERE e.id = t.workflow_exec_id \
             AND e.state = 'PAUSED'))"
}

/// SQL query to find RUNNING or PENDING tasks that exceeded their total
/// schedule-to-close wall-clock deadline (issue #378).
///
/// A task is considered schedule-to-close-timed-out when:
/// - `state IN ('RUNNING', 'PENDING')`
/// - `schedule_to_close_at IS NOT NULL`
/// - `schedule_to_close_at < NOW()`
/// - the owning execution is not `PAUSED`
///
/// Fires for in-flight executions (RUNNING) and tasks queued past their
/// deadline (PENDING). The partial index on `schedule_to_close_at` makes
/// this scan cheap.
///
/// Pause suspends the cross-retry deadline clock (issue #609, AC5). This scan
/// excludes a task whose owning execution is `PAUSED`. Resume shifts its
/// `schedule_to_close_at` forward by the pause span
/// ([`crate::execution::shift_schedule_to_close_on_resume_query`]).
/// Heartbeat and start-to-close enforcement stay pause-blind. Dispatched work
/// runs to completion under pause (issue #383), so a hung in-flight activity
/// of a paused execution must still time out. Schedule-to-start enforcement
/// stays pause-blind, except for the narrow frozen-row carve-out on
/// [`schedule_to_start_timeout_query`].
#[must_use]
pub const fn schedule_to_close_timeout_query() -> &'static str {
    "SELECT t.* FROM harvest_task_queue t \
     WHERE t.state IN ('RUNNING', 'PENDING') \
     AND t.schedule_to_close_at IS NOT NULL \
     AND t.schedule_to_close_at < NOW() \
     AND NOT EXISTS (\
         SELECT 1 FROM harvest_workflow_executions e \
         WHERE e.id = t.workflow_exec_id \
         AND e.state = 'PAUSED')"
}

/// SQL query behind [`enforce_workflow_history_ceiling`] (issue #493):
/// RUNNING workflow executions whose durable event count has reached the
/// operator-configured ceiling.
///
/// The per-execution event count is a correlated `COUNT(*)` against
/// `harvest_events`. `idx_harvest_events_exec_last` serves it, so each
/// evaluation is an indexed lookup, not a table scan. The query needs the
/// count in two places: the `SELECT` list reports `event_count`, and the
/// `WHERE` clause filters on it. A `SELECT`-list alias is not visible to the
/// `WHERE` clause of the same query. Two copies of the subquery make Postgres
/// evaluate it twice per row: once to filter, and again to project each
/// surviving row. `EXPLAIN` confirms this; see
/// `docs/performance-history-ceiling.md`. A plain derived-table wrap
/// (`SELECT ... FROM (SELECT ..., count) sub WHERE sub.count >= $1`) does not
/// fix this. Postgres pulls the subquery up into the outer query and copies
/// the correlated expression at each reference. That gives the same
/// two-`SubPlan` shape, also confirmed by `EXPLAIN`. A `MATERIALIZED` CTE
/// opts out of that pull-up. The count is then computed exactly once per
/// RUNNING row, and the `SELECT` list and the `WHERE` clause read the same
/// computed column.
#[must_use]
pub const fn workflow_history_ceiling_query() -> &'static str {
    "WITH oversized_candidates AS MATERIALIZED (\
         SELECT id, workflow_id, workflow_name, queue_name, parent_id, parent_close_policy, \
             (SELECT COUNT(*) FROM harvest_events \
              WHERE workflow_exec_id = harvest_workflow_executions.id)::bigint AS event_count \
         FROM harvest_workflow_executions \
         WHERE state = 'RUNNING') \
     SELECT id, workflow_id, workflow_name, queue_name, parent_id, parent_close_policy, event_count \
     FROM oversized_candidates \
     WHERE event_count >= $1"
}

/// The one query shape behind all three external-outbox scanners (issue
/// #1486). `docs/performance-external-outbox-scan.md` measures its pins.
///
/// The three scanners differ only in the request type they claim, the two
/// events that resolve it, and the payload key that correlates them. The
/// shape must stay identical across the three, so it is written once here
/// and substituted, rather than copied.
///
/// `$1` is the caller's shard assignment list. `$2` is the per-sweep list of
/// event ids this sweep already gave up on.
///
/// # Why the outer scan reads the pending table
///
/// `harvest_events` is append-only, so a request row stays there after it
/// resolves. A scan of the request rows walks each request that the
/// deployment ever made. An idle claim paid that cost on each tick: 942,191
/// buffers over 200,000 resolved requests.
///
/// A trigger keeps one row in `harvest_external_outbox_pending` for each
/// unresolved request. See [`crate::external_outbox`]. The claim reads that
/// table, so its cost follows the backlog and not the history. After a
/// vacuum, an idle claim reads no buffer.
///
/// The claim keeps each predicate of the legacy query on the event row. So
/// it selects a subset of the legacy rows. The table holds each unresolved
/// request, so the subset is the whole set. The resolution check also guards
/// against a stale row: such a row cannot cause a second delivery.
///
/// # Why both joins are a `LATERAL`, and the resolution check is not
///
/// A `LIMIT 1` inside a `LATERAL` cannot be pulled up into the outer query,
/// so a correlated probe is structural. Each probe matches one row by a
/// unique id, so the pin changes no result. On the partitioned layout the
/// event probe reads one index of each partition.
///
/// The executions pin was free when measured: 6,350 buffers as an ordinary
/// `INNER JOIN` against 6,358. It buys a plan that cannot change shape with
/// the statistics.
///
/// The event pin is load-bearing. A plain join that carries the legacy
/// predicates lets the planner read the request rows through
/// `idx_harvest_events_external_outbox_pending`. The literal `event_type`
/// makes that index usable. An equivalence class carries the literal over a
/// join qual of a plain join too. On a small fixture the planner chose that walk under a
/// `Materialize`. The walk reads the whole history again.
///
/// So the `unresolved` probe holds every legacy predicate, and returns only
/// the id. It names `running`, so it runs after the executions probe. It
/// compares the type with `p.request_type`, which is a parameter inside the
/// probe, not a literal. The planner then cannot prove the predicate of the
/// history index, so the probe reads by key. A literal there let the planner
/// scan the whole type prefix of the history index for each probe. The outer
/// `e` joins by the id alone, so the history index cannot serve it either.
///
/// `FOR UPDATE OF e` stays at the top. The lock falls only on the row that
/// the `LIMIT` returns, after each check, as in the legacy query. A lock
/// inside a subquery runs for each candidate. Under a scan and a sort, it
/// locks each pending request of the shard for the whole step.
///
/// The resolution check stays a `NOT EXISTS`. A `LEFT JOIN LATERAL ... WHERE
/// res.resolved IS NULL` selects the same rows and costs more. As an
/// anti-join the planner can discard a row before a later probe. An outer
/// join cannot be reordered, so each probe runs for each row about to be
/// discarded. Measured over a scan of 8,000 resolved requests: 24,253 buffers
/// against 48,253.
///
/// # Why the `ORDER BY`
///
/// `ORDER BY p.requested_at, p.event_row_id` is the drain order. The trigger
/// copies the request `timestamp` into `requested_at`, and `event_row_id` is
/// `e.id`. So the order is the legacy `ORDER BY e.timestamp, e.id`. The
/// oldest pending request goes first, so newer arrivals cannot starve a
/// backlog. `timestamp` is caller-settable, so this is request order and not
/// append order. `id` is append order and decides every tie.
///
/// `idx_harvest_external_outbox_pending_claim` leads with `request_type` and
/// supplies that order for a backlog. The ordered scan then stops after one
/// row. An empty or small table plans a scan and a sort, which cost almost
/// nothing: 0 buffers idle, and 13 with one request.
///
/// The result names the columns of [`crate::models::HarvestEvent`]. A cached
/// statement must name its columns, so each scanner keeps its plan prepared.
/// Each event type in the text is a literal, so a generic plan of the claim
/// index reads one prefix of it.
macro_rules! external_outbox_claim_query {
    (requested = $requested:literal, resolved = ($first:literal, $second:literal), key = $key:literal) => {
        concat!(
            "SELECT e.id, e.workflow_exec_id, e.event_id, e.event_type, e.event_data, \
                    e.timestamp \
             FROM harvest_external_outbox_pending p \
             JOIN LATERAL ( \
                 SELECT 1 AS running_exec FROM harvest_workflow_executions x \
                 WHERE x.id = p.workflow_exec_id \
                   AND x.state = 'RUNNING' \
                   AND x.shard_id = ANY($1) \
                 LIMIT 1 \
             ) running ON TRUE \
             JOIN LATERAL ( \
                 SELECT ev.id AS event_row_id \
                 FROM harvest_events ev \
                 WHERE ev.id = p.event_row_id \
                   AND running.running_exec = 1 \
                   AND ev.event_type = p.request_type \
                   AND (ev.event_data->'data'->>'",
            $key,
            "') IS NOT NULL \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM harvest_events res \
                       WHERE res.workflow_exec_id = ev.workflow_exec_id \
                         AND res.event_type IN ('",
            $first,
            "', '",
            $second,
            "') \
                         AND res.event_data->'data'->>'",
            $key,
            "' = ev.event_data->'data'->>'",
            $key,
            "' \
                   ) \
                 LIMIT 1 \
             ) unresolved ON TRUE \
             JOIN harvest_events e ON e.id = unresolved.event_row_id \
             WHERE p.request_type = '",
            $requested,
            "' \
               AND NOT (p.event_row_id = ANY($2)) \
             ORDER BY p.requested_at, p.event_row_id \
             LIMIT 1 \
             FOR UPDATE OF e SKIP LOCKED"
        )
    };
}

/// SQL behind the external-signal outbox scanner
/// ([`enforce_external_signals_outbox`], issue #1146). Shape and plan
/// rationale: [`external_outbox_claim_query`].
#[must_use]
pub const fn external_signal_outbox_claim_query() -> &'static str {
    external_outbox_claim_query!(
        requested = "ExternalSignalRequested",
        resolved = ("ExternalSignalDelivered", "ExternalSignalFailed"),
        key = "signal_id"
    )
}

/// SQL behind the external-cancel outbox scanner
/// ([`enforce_external_cancels_outbox`], issue #1146). Shape and plan
/// rationale: [`external_outbox_claim_query`].
#[must_use]
pub const fn external_cancel_outbox_claim_query() -> &'static str {
    external_outbox_claim_query!(
        requested = "ExternalCancelRequested",
        resolved = ("ExternalCancelDelivered", "ExternalCancelFailed"),
        key = "cancel_id"
    )
}

/// SQL behind the external-await outbox scanner
/// ([`enforce_external_awaits_outbox`], issue #1146). Shape and plan
/// rationale: [`external_outbox_claim_query`].
#[must_use]
pub const fn external_await_outbox_claim_query() -> &'static str {
    external_outbox_claim_query!(
        requested = "ExternalAwaitRequested",
        resolved = ("ExternalAwaitResolved", "ExternalAwaitFailed"),
        key = "await_id"
    )
}

/// SQL query to find RUNNING workflow executions that have exceeded either their
/// per-run `execution_timeout` deadline (issue #243) OR their chain-scoped
/// lifetime cap deadline (issue #617).
///
/// A workflow execution is considered timed out when `state = 'RUNNING'` and
/// EITHER deadline has fired:
/// - `deadline_at IS NOT NULL AND deadline_at < NOW()` (per-run), OR
/// - `chain_deadline_at IS NOT NULL AND chain_deadline_at < NOW()` (chain).
///
/// Both deadlines are computed at start time (`started_at + timeout`), so this is
/// an indexed range scan served by `idx_harvest_executions_deadline` and
/// `idx_harvest_executions_chain_deadline`.
///
/// This `const` renders `NOW()` for the SQL-shape unit test only. The executed
/// scanner (`enforce_workflow_execution_timeouts`) uses the equivalent Diesel
/// DSL with a Rust-captured `now`, not this string.
#[must_use]
pub const fn workflow_execution_timeout_query() -> &'static str {
    "SELECT * FROM harvest_workflow_executions \
     WHERE state = 'RUNNING' \
     AND ((deadline_at IS NOT NULL AND deadline_at < NOW()) \
       OR (chain_deadline_at IS NOT NULL AND chain_deadline_at < NOW()))"
}
