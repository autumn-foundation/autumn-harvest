//! Queue depths and the oldest pending ages.

use crate::error::HarvestResult;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

/// One row of a depth count: a queue name and its count of eligible pending
/// rows.
#[derive(diesel::QueryableByName)]
struct DepthRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    queue_name: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    depth: i64,
}

/// Count pending tasks per queue for observability / metrics.
///
/// Returns one row per queue name (unseen queues are omitted). Only tasks in
/// state `PENDING` that are already eligible (`scheduled_at <= NOW()`) are
/// counted — this matches the slice that [`claim_task`] competes over.
///
/// The count is exact, so it reads every eligible row. The depth sampler
/// calls [`bounded_queue_depths`] instead (issue #2356).
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn queue_depths(
    conn: &mut AsyncPgConnection,
    queues: &[String],
) -> HarvestResult<Vec<(String, i64)>> {
    let rows: Vec<DepthRow> = diesel::sql_query(
        "SELECT queue_name, COUNT(*)::BIGINT AS depth \
         FROM harvest_task_queue \
         WHERE queue_name = ANY($1) \
           AND state = 'PENDING' \
           AND scheduled_at <= NOW() \
         GROUP BY queue_name",
    )
    .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(queues)
    .load(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(rows.into_iter().map(|r| (r.queue_name, r.depth)).collect())
}

/// The SQL of [`bounded_queue_depths`].
///
/// The query holds two ways to count. Statistics in `pg_class` pick one per
/// run, and the planner skips the other one.
///
/// 1. **Walk.** A `LATERAL` subquery per distinct queue name walks
///    `idx_harvest_tq_coverage_sample` in key order. Its `LIMIT` stops the
///    walk after `$2` rows. A `LIMIT` on the outer query would cap the number
///    of queues instead. The walk ends at `NOW()`, so it never reads future
///    rows.
/// 2. **Pass.** One aggregate over every eligible row, capped with `LEAST`.
///    It reads each heap page once.
///
/// The walk reads at most `queues × $2` rows. Each row on a page that the
/// visibility map does not cover costs a heap visit. Queues share heap pages,
/// so each such visit can be a different page. The walk runs when its worst
/// case, `(1 − all-visible share) × queues × $2` page visits, is below the
/// page count of the table. Otherwise the pass runs. So a run reads no more
/// than the smaller of the two bounds. After a vacuum the share is high and
/// the walk runs. After an enqueue burst the share is low and the pass runs.
///
/// The count keeps the alias `depth`, because the poll-tick harness
/// `queue_age_gauge_perf` selects the statement by it.
///
/// Binds: `$1` queue names, `$2` the cap.
#[must_use]
pub const fn bounded_queue_depths_query() -> &'static str {
    "WITH queues AS ( \
         SELECT DISTINCT queue_name FROM unnest($1::text[]) AS u(queue_name) \
     ), \
     walk AS ( \
         SELECT COALESCE(( \
             SELECT (1 - c.relallvisible::float8 / GREATEST(c.relpages, 1)) \
                    * (SELECT count(*) FROM queues) * $2 < c.relpages \
             FROM pg_class c \
             WHERE c.oid = 'harvest_task_queue'::regclass \
         ), true) AS chosen \
     ) \
     SELECT q.queue_name, b.depth \
     FROM queues q \
     CROSS JOIN LATERAL ( \
         SELECT COUNT(*)::BIGINT AS depth \
         FROM ( \
             SELECT 1 \
             FROM harvest_task_queue t \
             WHERE t.queue_name = q.queue_name \
               AND t.state = 'PENDING' \
               AND t.scheduled_at <= NOW() \
             ORDER BY t.scheduled_at, t.id \
             LIMIT $2 \
         ) bounded \
     ) b \
     WHERE b.depth > 0 AND (SELECT chosen FROM walk) \
     UNION ALL \
     SELECT t.queue_name, LEAST(COUNT(*), $2)::BIGINT AS depth \
     FROM harvest_task_queue t \
     WHERE t.queue_name = ANY($1) \
       AND t.state = 'PENDING' \
       AND t.scheduled_at <= NOW() \
       AND NOT (SELECT chosen FROM walk) \
     GROUP BY t.queue_name"
}

/// The planner setting of [`bounded_queue_depths`] (issue #2356).
///
/// A walk must read `idx_harvest_tq_coverage_sample` in key order and stop at
/// the cap. A plan that sorts first reads every eligible row of the queue,
/// once per queue. The planner can pick such a plan for a queue near the cap.
/// It then sorts the output of a bitmap scan or of a sequential scan. With
/// sorts off, the ordered walk is the plan left. The pass needs no sort.
/// `SET LOCAL` ends with the transaction, so the session keeps its settings.
pub const BOUNDED_DEPTH_PLAN_SETTINGS_SQL: &str = "SET LOCAL enable_sort = off";

/// Count pending tasks per queue, up to `cap` for each queue (issue #2356).
///
/// A queue reads `min(count, cap)`, where `count` is the value that
/// [`queue_depths`] returns. A queue with no eligible row is omitted. A
/// repeated name gives one row. The depth sampler calls this with
/// [`crate::telemetry::QUEUE_DEPTH_CAP`].
///
/// A run reads no more than the smaller of two bounds: one pass over the
/// table, and `cap` rows per queue. So a deep backlog costs no more than the
/// cap. [`bounded_queue_depths_query`] states the choice.
///
/// The count runs in its own transaction under
/// [`BOUNDED_DEPTH_PLAN_SETTINGS_SQL`].
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn bounded_queue_depths(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    cap: std::num::NonZeroU32,
) -> HarvestResult<Vec<(String, i64)>> {
    use diesel_async::AsyncConnection as _;

    let rows: Vec<DepthRow> = conn
        .transaction::<_, crate::error::HarvestError, _>(async |conn| {
            diesel_async::SimpleAsyncConnection::batch_execute(
                conn,
                BOUNDED_DEPTH_PLAN_SETTINGS_SQL,
            )
            .await
            .map_err(crate::error::database_error)?;
            diesel::sql_query(bounded_queue_depths_query())
                .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(queues)
                .bind::<diesel::sql_types::BigInt, _>(i64::from(cap.get()))
                .load(conn)
                .await
                .map_err(crate::error::database_error)
        })
        .await?;

    Ok(rows.into_iter().map(|r| (r.queue_name, r.depth)).collect())
}

/// The depth total after one more shard (issue #2356).
///
/// `total` is the sum so far. `shard_depth` is the bounded depth of one
/// shard. The result is the new sum, or `cap` when the sum is larger.
/// `formal/verus/src/depth_cap.rs` proves that no step overflows. It also
/// proves that a fold over the shards gives the capped sum of the true counts.
#[must_use]
pub fn add_bounded_depth(total: u64, shard_depth: u64, cap: u32) -> u64 {
    let cap = u64::from(cap);
    let total = if total > cap { cap } else { total };
    let part = if shard_depth > cap { cap } else { shard_depth };
    let sum = total + part;
    if sum > cap { cap } else { sum }
}

/// Number of oldest eligible rows per queue that the age gauge reads first.
///
/// The SQL embeds the same number through `oldest_pending_seek_window!`. The test
/// `oldest_pending_ages_query_embeds_the_seek_window` pins the two together.
pub const OLDEST_PENDING_SEEK_WINDOW: usize = 32;

macro_rules! oldest_pending_seek_window {
    () => {
        "32"
    };
}

/// The claim gates that the age gauge mirrors, for a row aliased
/// `harvest_task_queue`.
///
/// Two scans embed it. The refine step reads it over the seek window. The
/// fallback reads it over the whole table. One text keeps both scans on the
/// same gates.
macro_rules! oldest_pending_gate_sql {
    () => {
        concat!(
            "AND NOT EXISTS (SELECT 1 FROM harvest_queue_pauses qp \
         WHERE qp.queue_name = harvest_task_queue.queue_name) \
           AND NOT EXISTS (SELECT 1 FROM harvest_activity_pauses ap \
         WHERE ap.activity_name = harvest_task_queue.activity_name \
           AND harvest_task_queue.task_type = 'activity') \
           AND ( \
               schedule_to_close_at IS NULL \
               OR schedule_to_close_at > NOW() \
           ) \
           AND ( \
               task_type <> 'workflow' \
               OR workflow_exec_id IS NULL \
               OR NOT EXISTS ( \
                   SELECT 1 FROM harvest_workflow_executions e \
                   WHERE e.id = harvest_task_queue.workflow_exec_id \
                     AND e.state = 'PAUSED' \
               ) \
           ) \
           AND ( \
               concurrency_key IS NULL \
               OR concurrency_cap IS NULL \
               OR ( \
                   SELECT COUNT(*) FROM harvest_task_queue inner_q \
                   WHERE inner_q.concurrency_key = harvest_task_queue.concurrency_key \
                     AND inner_q.task_type = harvest_task_queue.task_type \
                     AND inner_q.state = 'RUNNING' \
                     AND inner_q.worker_id IS NOT NULL \
               ) < harvest_task_queue.concurrency_cap \
           ) \
           AND ( \
               rate_limit_key IS NULL \
               OR activity_name = ANY($2) \
               OR EXISTS ( \
                   SELECT 1 FROM harvest_rate_limit_buckets b \
                   WHERE b.key = harvest_task_queue.rate_limit_key \
                     AND ",
            rate_limit_available_sql!(),
            " >= 1.0 \
               ) \
           ) \
        "
        )
    };
}

/// The `oldest_pending_ages` gauge query — extracted so its claim-gate mirror
/// (including the issue #619 queue-pause anti-join) is shape-testable.
///
/// The age of a queue is the age of its oldest claimable row. The query does
/// not read every eligible row to find it (issue #2339).
///
/// 1. **Seek.** For each queue, an ordered walk of `idx_harvest_tq_coverage_sample`
///    reads the oldest [`OLDEST_PENDING_SEEK_WINDOW`] eligible rows by
///    `scheduled_at`, with no gate.
/// 2. **Refine.** The claim gates run over those rows only. Their minimum
///    `GREATEST(scheduled_at, created_at)` is the candidate answer.
/// 3. **Check.** Every row outside the window has a `scheduled_at` no earlier
///    than the last window row. Its age value is at least that. So a candidate
///    that is not later than the last window row is exact. The same holds when
///    the window holds fewer rows than its size, since it then holds the whole
///    queue.
/// 4. **Fallback.** A queue that fails the check reads the whole queue under
///    the same gates. This happens when the oldest rows are all gated or when
///    `created_at` is later than `scheduled_at` by more than the window spans.
///
/// The result is the same as one aggregate over every eligible row. Only a
/// queue with at least one claimable row appears.
///
/// Binds: `$1` queue names, `$2` circuit-breaker-tracked activities.
#[must_use]
pub const fn oldest_pending_ages_query() -> &'static str {
    concat!(
        "WITH queues AS ( \
             SELECT DISTINCT queue_name FROM unnest($1::text[]) AS u(queue_name) \
         ), \
         seek AS ( \
             SELECT q.queue_name, c.scheduled_at, c.created_at, c.activity_name, \
                    c.task_type, c.schedule_to_close_at, c.workflow_exec_id, \
                    c.concurrency_key, c.concurrency_cap, c.rate_limit_key \
             FROM queues q \
             CROSS JOIN LATERAL ( \
                 SELECT t.scheduled_at, t.created_at, t.activity_name, t.task_type, \
                        t.schedule_to_close_at, t.workflow_exec_id, t.concurrency_key, \
                        t.concurrency_cap, t.rate_limit_key \
                 FROM harvest_task_queue t \
                 WHERE t.queue_name = q.queue_name \
                   AND t.state = 'PENDING' \
                   AND t.scheduled_at <= NOW() \
                 ORDER BY t.scheduled_at, t.id \
                 LIMIT ",
        oldest_pending_seek_window!(),
        " \
             ) c \
         ), \
         seen AS ( \
             SELECT queue_name, COUNT(*) AS n, MAX(scheduled_at) AS last_scheduled_at \
             FROM seek GROUP BY queue_name \
         ), \
         refined AS ( \
             SELECT queue_name, MIN(GREATEST(scheduled_at, COALESCE(created_at, scheduled_at))) AS oldest \
             FROM seek harvest_task_queue \
             WHERE TRUE ",
        oldest_pending_gate_sql!(),
        "     GROUP BY queue_name \
         ) \
         SELECT s.queue_name, \
                GREATEST( \
                    EXTRACT(EPOCH FROM (NOW() - COALESCE(f.oldest, r.oldest))), \
                    0 \
                )::DOUBLE PRECISION AS age_secs \
         FROM seen s \
         LEFT JOIN refined r ON r.queue_name = s.queue_name \
         LEFT JOIN LATERAL ( \
             SELECT MIN(GREATEST(scheduled_at, COALESCE(created_at, scheduled_at))) AS oldest \
             FROM harvest_task_queue \
             WHERE s.n >= ",
        oldest_pending_seek_window!(),
        " \
               AND NOT (r.oldest IS NOT NULL AND r.oldest <= s.last_scheduled_at) \
               AND queue_name = s.queue_name \
               AND state = 'PENDING' \
               AND scheduled_at <= NOW() ",
        oldest_pending_gate_sql!(),
        "     ) f ON TRUE \
         WHERE COALESCE(f.oldest, r.oldest) IS NOT NULL"
    )
}

/// Returns the age in seconds of the oldest currently-*claimable* eligible task
/// per queue.
///
/// It mirrors the part of the [`claim_task`] eligibility predicate that says
/// whether a worker is *supposed* to pick a task up: `state = 'PENDING' AND
/// scheduled_at <= NOW()`. It **excludes**:
///
/// - (a) Tasks whose `schedule_to_close_at` deadline has elapsed (issue #378).
///   `claim_task` skips them too. A past-deadline row that awaits the timeout
///   scanner is not claimable. Its age would page for work no worker may start.
/// - (b) Workflow tasks whose execution is `PAUSED` (issue #383). The parked
///   task of a paused execution is not claimable, on purpose. Its age would
///   inflate the saturation signal and fire false alerts until resume.
/// - (c) Rate-limited activity tasks whose token bucket holds less than one
///   token (issue #369). `claim_task` skips these until tokens refill. Their
///   age would page for *intended* throttling on a rate-limited queue. The
///   activities in `circuit_breaker_activities` skip the claim-time rate-limit
///   gate. So they are exempt from this exclusion, exactly as in `claim_task`.
/// - (d) Tasks behind a saturated per-key concurrency cap (issue #247).
///   `claim_task` refuses every worker while `COUNT(RUNNING) >= concurrency_cap`.
///   So the deferred rows of a capped hot tenant are not claimable. Their age
///   would page for *intended* fair-share capping until an in-flight task for
///   that key finishes.
///
/// The age runs from the *true* eligibility of each task,
/// `GREATEST(scheduled_at, COALESCE(created_at, scheduled_at))` (see
/// [`schedule_to_start_secs`]). The backdated `scheduled_at` of an immediate
/// task becomes its `created_at` insert time, so it reports ~0. A delayed or
/// retried task uses its explicit future `scheduled_at` verbatim. A fixed
/// discount would under-report a real over-SLO wait. Pre-upgrade rows with NULL
/// `created_at` fall back to `scheduled_at`. Clamped to `0`.
///
/// The finer-grained claim filters are deliberately *not* mirrored here:
/// build-id, sticky routing and capabilities. They gate *which worker* may
/// claim, not whether any worker may start the task. So they belong to
/// worker-coverage signals, not to the queue-age gauge.
///
/// Only queues with at least one eligible task appear in the result. The
/// sampler resets the gauge to `0` for queues with no eligible tasks.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn oldest_pending_ages(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    circuit_breaker_activities: &[String],
) -> HarvestResult<Vec<(String, f64)>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        queue_name: String,
        #[diesel(sql_type = diesel::sql_types::Double)]
        age_secs: f64,
    }

    let rows: Vec<Row> = diesel::sql_query(oldest_pending_ages_query())
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(queues)
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(circuit_breaker_activities)
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| (r.queue_name, r.age_secs))
        .collect())
}
