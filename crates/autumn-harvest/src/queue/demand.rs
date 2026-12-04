//! Rate-limit gauge samples and pending queue demand.

use super::rate_limit::effective_available_tokens_expr;
use super::rate_limit::effective_refill_rate_expr;
use crate::error::HarvestResult;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use uuid::Uuid;

/// `WHERE` clause that excludes *unbounded* rate-limit key families from the
/// per-key gauge sampler (issue #699).
///
/// **Cardinality rule (ADR-0001 §7):** the per-key token/refill GAUGES use
/// the bucket `key` as a metric LABEL. Two key families embed unbounded
/// tenant input: dynamic per-key limits (`dyn-rate:{expr}:{tenant}`, #699)
/// and start throttles (`start-throttle:{workflow}:{tenant}`, #607).
/// Labelling by them creates one time-series per tenant. The idle-bucket GC
/// (issue #1127) bounds the *table*, not the series. A bucket outlives its
/// traffic by the idle window of the GC. A Prometheus series outlives its
/// bucket. So the cardinality argument still holds. This filter excludes those
/// families. `GET /admin/rate-limits` shows their per-tenant state. Bounded
/// static keys (bare activity names / author strings) keep their gauges.
pub const RATE_LIMIT_GAUGE_SAMPLER_FILTER: &str =
    "WHERE key NOT LIKE 'dyn-rate:%' AND key NOT LIKE 'start-throttle:%'";

/// One sampled *bounded-key* rate-limit bucket, for the per-key gauge sampler.
#[derive(Debug, Clone, diesel::QueryableByName)]
pub struct RateLimitBucketSample {
    /// The bounded bucket key (safe to use as a metric label).
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub key: String,
    /// The bucket's refill rate (tokens/sec).
    #[diesel(sql_type = diesel::sql_types::Double)]
    pub refill_rate: f64,
    /// Estimated currently-available tokens (`LEAST(burst, tokens + elapsed*rate)`).
    #[diesel(sql_type = diesel::sql_types::Double)]
    pub estimated_tokens: f64,
}

/// Sample all *bounded-key* rate-limit buckets on one shard for the per-key gauge
/// sampler (issue #699).
///
/// Deliberately excludes the unbounded per-tenant key families
/// ([`RATE_LIMIT_GAUGE_SAMPLER_FILTER`]) so a resolved per-tenant key can never
/// become an unbounded metric label. The caller
/// ([`crate::worker`]'s rate-limit sampler) aggregates across shards and forwards
/// each row's `key` to the token/refill gauges.
///
/// Projects the *effective* refill rate/tokens (issue #945). A bucket under a
/// live TTL'd override reports the override values, not the baseline. So the
/// gauge shows what dispatch enforces.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn sample_rate_limit_buckets(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Vec<RateLimitBucketSample>> {
    let effective_refill_rate = effective_refill_rate_expr("harvest_rate_limit_buckets");
    let effective_tokens = effective_available_tokens_expr("harvest_rate_limit_buckets");
    diesel::sql_query(format!(
        "SELECT \
             key, \
             {effective_refill_rate} AS refill_rate, \
             {effective_tokens} AS estimated_tokens \
         FROM harvest_rate_limit_buckets {RATE_LIMIT_GAUGE_SAMPLER_FILTER}"
    ))
    .load(conn)
    .await
    .map_err(crate::error::database_error)
}

/// Bound on representative task/execution ids returned per queue.
///
/// Used by [`pending_queue_demand_by_queue_name`] (issue #774 AC3). It follows
/// [`crate::execution::REACHABILITY_SAMPLE_CAP`] but is a *separate* constant.
/// A change to the workflow-reachability cap must not also change this cap.
pub const QUEUE_COVERAGE_SAMPLE_CAP: usize = 5;

/// One queue's fleet-wide `PENDING` demand on a single shard: how many tasks
/// are queued, plus bounded, oldest-first representative ids for drill-down
/// (issue #774).
///
/// `sample_task_ids` chains into the per-task eligibility explainer
/// (`GET /admin/tasks/{id}/eligibility`, issues #380/#611);
/// `sample_execution_ids` chains directly into `GET /workflows/{id}`. Both are
/// **representative and bounded** — not a guaranteed global-oldest set — per
/// the same shard-then-cross-shard capping convention documented on
/// [`crate::execution::WorkflowTypeNonTerminalCount`].
#[derive(Debug, Clone)]
pub struct PendingQueueDemand {
    pub queue_name: String,
    pub pending_count: i64,
    pub sample_task_ids: Vec<Uuid>,
    pub sample_execution_ids: Vec<Uuid>,
}

/// The `pending_queue_demand_by_queue_name` query — extracted so the real
/// call site and the sample-cap drift guard test share one source of truth.
///
/// Deliberately **not** [`claimable_pending_demand_query`]. Issue #774 asks
/// for the unfiltered "does this queue have PENDING work" signal, for queue
/// coverage. `claimable_pending_demand_by_queue` computes claim eligibility
/// for worker capacity (issues #522/#531/#742, out of scope here). A filter on
/// concurrency cap, rate limit or `schedule_to_close` expiry would hide an
/// uncovered queue behind an unrelated condition with its own alert.
///
/// Samples come from a `LEFT JOIN LATERAL ... LIMIT N`, **not** an
/// `ARRAY_AGG(...)[1:N]` slice (issue #774). The `[1:N]` form bounds only
/// the *returned* array. Postgres still builds an array of every `PENDING`
/// row in the queue before the slice. A heavily stranded queue is the failure
/// this gate exists to surface, and its memory use would scale with the
/// backlog. A `LIMIT`-bounded lateral subquery allows a bounded top-N heap
/// sort. So sampling work scales with `QUEUE_COVERAGE_SAMPLE_CAP`, not the
/// backlog. `sample_task_ids` takes the first `QUEUE_COVERAGE_SAMPLE_CAP`
/// pending rows by `(scheduled_at, id)`. `sample_execution_ids` takes the first
/// `QUEUE_COVERAGE_SAMPLE_CAP` *non-null* `workflow_exec_id`s in that order.
/// A task row can have a `NULL` `workflow_exec_id`, so that sample is filtered
/// on its own, not derived from the task sample.
#[must_use]
pub const fn pending_queue_demand_query() -> &'static str {
    "SELECT q.queue_name, \
            q.pending_count, \
            COALESCE(t.sample_task_ids, ARRAY[]::UUID[]) AS sample_task_ids, \
            COALESCE(e.sample_execution_ids, ARRAY[]::UUID[]) AS sample_execution_ids \
     FROM ( \
         SELECT queue_name::TEXT AS queue_name, COUNT(*)::BIGINT AS pending_count \
         FROM harvest_task_queue \
         WHERE state = 'PENDING' \
           AND ($1::TEXT IS NULL OR queue_name = $1::TEXT) \
         GROUP BY queue_name \
     ) q \
     LEFT JOIN LATERAL ( \
         SELECT ARRAY_AGG(id ORDER BY scheduled_at ASC, id ASC) AS sample_task_ids \
         FROM ( \
             SELECT id, scheduled_at \
             FROM harvest_task_queue \
             WHERE state = 'PENDING' AND queue_name = q.queue_name \
             ORDER BY scheduled_at ASC, id ASC \
             LIMIT 5 \
         ) top_tasks \
     ) t ON TRUE \
     LEFT JOIN LATERAL ( \
         SELECT ARRAY_AGG(workflow_exec_id ORDER BY scheduled_at ASC, id ASC) AS sample_execution_ids \
         FROM ( \
             SELECT workflow_exec_id, scheduled_at, id \
             FROM harvest_task_queue \
             WHERE state = 'PENDING' \
               AND queue_name = q.queue_name \
               AND workflow_exec_id IS NOT NULL \
             ORDER BY scheduled_at ASC, id ASC \
             LIMIT 5 \
         ) top_execs \
     ) e ON TRUE \
     ORDER BY q.queue_name"
}

/// Fleet-visibility read for issue #774: every queue with `PENDING` work on
/// this shard, with bounded representative sample ids.
///
/// This is deliberately the *simple*, unfiltered PENDING count — see
/// [`pending_queue_demand_query`]'s doc comment for why it does not reuse
/// [`claimable_pending_demand_by_queue`]'s constraint-aware filtering.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn pending_queue_demand_by_queue_name(
    conn: &mut AsyncPgConnection,
    queue_name_filter: Option<&str>,
) -> HarvestResult<Vec<PendingQueueDemand>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        queue_name: String,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        pending_count: i64,
        #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Uuid>)]
        sample_task_ids: Vec<Uuid>,
        #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Uuid>)]
        sample_execution_ids: Vec<Uuid>,
    }

    let rows: Vec<Row> = diesel::sql_query(pending_queue_demand_query())
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(queue_name_filter)
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| PendingQueueDemand {
            queue_name: r.queue_name,
            pending_count: r.pending_count,
            sample_task_ids: r.sample_task_ids,
            sample_execution_ids: r.sample_execution_ids,
        })
        .collect())
}
