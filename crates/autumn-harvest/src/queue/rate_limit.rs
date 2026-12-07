//! Rate-limit pacing, tokens and buckets.

use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use diesel::OptionalExtension;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

// ---------------------------------------------------------------------------
// TTL'd rate-limit / start-throttle runtime overrides (issue #945)
// ---------------------------------------------------------------------------

/// Server-side cap on how long an operator-declared TTL'd rate-limit/throttle
/// override may live before it is force-expired, regardless of the caller's
/// requested `ttl_secs` (issue #945).
///
/// A ceiling, not a floor: a request with `ttl_secs` above this gets `400`.
/// It is not clamped, so an operator's expiry is never shortened in silence.
/// 24 hours bridges a shift change. A forgotten override still cannot outlive
/// the incident it was meant to mitigate.
pub const MAX_PACING_OVERRIDE_TTL_SECS: i64 = 24 * 60 * 60;

/// Renders the effective per-second token refill rate expression for a
/// `harvest_rate_limit_buckets` row, honoring a live TTL'd operator override
/// (issue #945).
///
/// Renders `COALESCE(CASE WHEN {alias}.override_expires_at > NOW() THEN
/// {alias}.override_refill_rate ELSE NULL END, {alias}.refill_rate)`.
/// `alias` qualifies every column reference. Pass `"b"` for the claim-time
/// gates, or `"harvest_rate_limit_buckets"` for single-table statements.
/// An override whose `override_expires_at` is `NULL` or not strictly in the
/// future falls through to the baseline `refill_rate`. The `> NOW()` check
/// runs on every access, so a revert needs no sweeper and no operator action.
#[must_use]
pub fn effective_refill_rate_expr(alias: &str) -> String {
    format!(
        "COALESCE(CASE WHEN {alias}.override_expires_at > NOW() THEN \
         {alias}.override_refill_rate ELSE NULL END, {alias}.refill_rate)"
    )
}

/// The burst-capacity sibling of [`effective_refill_rate_expr`] (issue #945).
#[must_use]
pub fn effective_burst_expr(alias: &str) -> String {
    format!(
        "COALESCE(CASE WHEN {alias}.override_expires_at > NOW() THEN \
         {alias}.override_burst ELSE NULL END, {alias}.burst)"
    )
}

/// Renders the tokens accrued since `last_refilled_at` (issue #945).
///
/// A TTL'd override can expire partway through the elapsed interval.
/// A naive `elapsed * effective_refill_rate` applies the current rate to the
/// whole interval. After an unsettled expiry, that applies the baseline rate
/// to time the override still throttled. The result is a phantom instant
/// refill the moment the TTL lapses. This expression splits the accrual at the expiry.
/// With no override, the split point is `last_refilled_at`, segment 1 is
/// empty, and the formula is the pre-#945 flat-rate shape:
///
/// ```text
/// EB      := COALESCE(override_expires_at, last_refilled_at)
/// seg1    := GREATEST(0, EXTRACT(EPOCH FROM (LEAST(EB, NOW()) - last_refilled_at))) * COALESCE(override_refill_rate, refill_rate)
/// seg2    := GREATEST(0, EXTRACT(EPOCH FROM (NOW() - GREATEST(EB, last_refilled_at)))) * refill_rate
/// accrued := seg1 + seg2
/// ```
///
/// Segment 1 accrues at the override's rate up to the earlier of now and the
/// expiry. Segment 2 accrues at the baseline rate after that boundary.
/// The `COALESCE(..., last_refilled_at)` in `EB` is load-bearing.
/// `LEAST`/`GREATEST` ignore a NULL argument instead of propagating it.
/// Without the `COALESCE`, an absent `override_expires_at` counts the elapsed
/// interval in both segments.
#[must_use]
pub(super) fn token_accrual_expr(alias: &str) -> String {
    format!(
        "GREATEST(0, EXTRACT(EPOCH FROM (LEAST(COALESCE({alias}.override_expires_at, {alias}.last_refilled_at), NOW()) - {alias}.last_refilled_at))) * COALESCE({alias}.override_refill_rate, {alias}.refill_rate) + \
         GREATEST(0, EXTRACT(EPOCH FROM (NOW() - GREATEST(COALESCE({alias}.override_expires_at, {alias}.last_refilled_at), {alias}.last_refilled_at)))) * {alias}.refill_rate"
    )
}

/// Renders the full available-tokens expression for a
/// `harvest_rate_limit_buckets` row (issue #945).
///
/// `LEAST(effective_burst, tokens + token_accrual)`, from
/// [`effective_burst_expr`] and [`token_accrual_expr`]. The claim-time gate,
/// the dispatch-time debit, the refund, the throttled-key check and the
/// operator gauge all use it, so their formulas cannot drift.
#[must_use]
pub fn effective_available_tokens_expr(alias: &str) -> String {
    format!(
        "LEAST({burst}, {alias}.tokens + {accrual})",
        burst = effective_burst_expr(alias),
        accrual = token_accrual_expr(alias),
    )
}

/// The resolved effective rate-limit parameters for one bucket at a point in
/// time (issue #945).
///
/// The *pure* (no-DB) counterpart to [`effective_available_tokens_expr`],
/// used by the override-management HTTP handlers to report `override_active`
/// and the effective values without a second query round-trip.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EffectiveRateLimit {
    /// The refill rate actually in effect: the override's, if active, else
    /// the declared baseline.
    pub refill_rate: f64,
    /// The burst actually in effect: the override's, if active, else the
    /// declared baseline.
    pub burst: f64,
    /// Whether a TTL'd override is currently in effect (`override_expires_at`
    /// is set and strictly after `now`). An override expiring at exactly
    /// `now` is NOT active -- matches the SQL `> NOW()` boundary rendered by
    /// [`effective_refill_rate_expr`]/[`effective_burst_expr`].
    pub override_active: bool,
}

/// Resolve the effective refill rate/burst for a bucket, mirroring the SQL
/// `COALESCE(CASE WHEN override_expires_at > NOW() THEN override_x ELSE NULL
/// END, x)` formula in pure Rust (issue #945).
///
/// Each field falls back to the baseline independently. An override of only
/// `refill_rate` or only `burst` leaves the other at its baseline.
#[must_use]
pub fn resolve_effective_rate_limit(
    refill_rate: f64,
    burst: f64,
    override_refill_rate: Option<f64>,
    override_burst: Option<f64>,
    override_expires_at: Option<Timestamp>,
    now: Timestamp,
) -> EffectiveRateLimit {
    let override_active = override_expires_at.is_some_and(|expires| expires > now);
    EffectiveRateLimit {
        refill_rate: if override_active {
            override_refill_rate.unwrap_or(refill_rate)
        } else {
            refill_rate
        },
        burst: if override_active {
            override_burst.unwrap_or(burst)
        } else {
            burst
        },
        override_active,
    }
}

/// Detects cross-shard pacing disagreement in resolved
/// [`EffectiveRateLimit`] snapshots for one key (issue #945).
///
/// `true` when shards disagree on whether an override is active. Also `true`
/// when every reachable shard agrees "active" but the resolved
/// `refill_rate`/`burst` differ.
///
/// The raw `override_refill_rate`/`override_burst` columns are not enough.
/// A partial fan-out of `POST /admin/rate-limits/{key}` (issue #332) can
/// leave shards with diverged baselines. Two shards with identical override
/// columns then enforce different pacing when an omitted override field
/// falls back to the diverged baseline of each shard. The resolved [`EffectiveRateLimit`] is the
/// value each shard enforces, so comparing it closes that gap by construction.
#[must_use]
pub fn pacing_shards_disagree(effective: &[EffectiveRateLimit]) -> bool {
    let any_active = effective.iter().any(|e| e.override_active);
    let any_inactive = effective.iter().any(|e| !e.override_active);
    if any_active && any_inactive {
        return true;
    }
    let active: Vec<&EffectiveRateLimit> = effective.iter().filter(|e| e.override_active).collect();
    // Exact f64 comparison. Both sides are copies of persisted DB values with
    // no arithmetic, so no imprecision exists. An epsilon would hide drift,
    // and an operator wants every divergence flagged.
    #[allow(clippy::float_cmp)]
    let disagrees = |a: &EffectiveRateLimit, b: &EffectiveRateLimit| {
        a.refill_rate != b.refill_rate || a.burst != b.burst
    };
    active
        .split_first()
        .is_some_and(|(first, rest)| rest.iter().any(|e| disagrees(first, e)))
}

/// Check which activities in the specified queues have pending tasks currently
/// throttled by rate limits.
///
/// Returns the **bounded activity names** whose saturated (`< 1.0` token) buckets
/// are blocking claimable pending tasks — deliberately *not* the raw
/// `rate_limit_key`. **Cardinality contract (team convention, ADR-0001 §7):** the
/// caller ([`crate::worker::Worker::emit_throttle_metrics`]) feeds each returned
/// value into [`crate::telemetry::MetricsRecorder::record_rate_limit_throttled`],
/// which uses it as a metric label. A dynamic key
/// (`dyn-rate:{expr}:{tenant}`, issue #699) embeds unbounded tenant input, so
/// it must never become a label. The registered activity set bounds the
/// activity name, so the function returns that.
///
/// Honors a live TTL'd override (issue #945) via
/// [`effective_available_tokens_expr`]. A raised effective rate stops the
/// "throttled" report even though the baseline row is unchanged.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn check_throttled_keys(
    conn: &mut AsyncPgConnection,
    queues: &[String],
) -> HarvestResult<Vec<String>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        activity_name: String,
    }

    let effective_tokens = effective_available_tokens_expr("b");
    let rows: Vec<Row> = diesel::sql_query(format!(
        "SELECT DISTINCT q.activity_name \
         FROM harvest_task_queue q \
         JOIN harvest_rate_limit_buckets b ON b.key = q.rate_limit_key \
         WHERE q.queue_name = ANY($1) \
           AND q.state = 'PENDING' \
           AND q.activity_name IS NOT NULL \
           AND q.scheduled_at <= NOW() \
           AND {effective_tokens} < 1.0"
    ))
    .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(queues)
    // The token expression has one text for the alias `b`, so this is one
    // constant text. Each empty poll runs it (issue #2651).
    .cache_prepared()
    .load(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(rows.into_iter().map(|r| r.activity_name).collect())
}

/// Atomically consume one rate-limit token from `key`'s bucket at dispatch time.
///
/// Returns `true` if a token was debited and the caller may make the call.
/// Returns `false` if no token was reserved, and the caller must defer.
///
/// Used by the circuit breaker (issue #369). Activities with a breaker skip the
/// claim-time rate-limit gate and debit (see [`claim_task`]). Their limit is
/// enforced here, after the authoritative `on_dispatch` decision. So a
/// `CircuitOpen` short-circuit consumes no token, and a real call reserves one.
/// The check-and-debit is one UPDATE, so two dispatches cannot both reserve the
/// last token.
///
/// **Fails closed:** returns `false` when the bucket is empty or missing.
/// This is the sole enforcement point for these activities. Treating a missing
/// bucket as "allow" lets a limit run unthrottled if registration failed or
/// the row was deleted. A `rate_limit_key` is set only with a configured
/// limit, so a bucket should exist. The old claim-time gate also refused a task
/// with no bucket row.
///
/// Mirrors the claim-time debit math (apply pending refill, then `-1.0`).
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn try_consume_rate_limit_token(
    conn: &mut AsyncPgConnection,
    key: &str,
) -> HarvestResult<bool> {
    #[derive(diesel::QueryableByName)]
    struct Outcome {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        debited: bool,
    }

    // A missing bucket row and an empty bucket both yield `debited = false`.
    //
    // Honors a live TTL'd override (issue #945). This is the sole enforcement
    // point for circuit-breaker activities, so an override must take effect
    // here with no worker restart.
    let effective_tokens = effective_available_tokens_expr("harvest_rate_limit_buckets");
    let outcome: Option<Outcome> = diesel::sql_query(format!(
        "WITH debited AS ( \
             UPDATE harvest_rate_limit_buckets \
             SET tokens = {effective_tokens} - 1.0, \
                 last_refilled_at = NOW() \
             WHERE key = $1 \
               AND {effective_tokens} >= 1.0 \
             RETURNING key \
        ) \
        SELECT EXISTS (SELECT 1 FROM debited) AS debited"
    ))
    .bind::<diesel::sql_types::Text, _>(key)
    .cache_prepared()
    .get_result(conn)
    .await
    .optional()
    .map_err(crate::error::database_error)?;

    Ok(outcome.is_some_and(|o| o.debited))
}

/// A distinct claimable-pending demand: how many claimable pending tasks share a
/// `(queue_name, required_capabilities, required_build_id)` triple.
///
/// `required_capabilities` is `None` for tasks with no label requirements and
/// `Some(json)` for tasks that `claim_task` only lets a capability-matching
/// worker take. `required_build_id` is `None` for build-unrouted tasks and
/// `Some(id)` for tasks that `claim_task` only lets a build-matching (or
/// compatible/legacy) worker take. The stranded-work sampler uses this to find
/// a polled queue with a task that no polling worker can claim. The cause is
/// the labels or the build of the task.
///
/// `sticky_owner` is `Some(worker_id)` when an unexpired sticky lease holds the
/// row (issue #235). Only that worker can claim it until `sticky_until`, so
/// coverage checks the liveness of that owner. `None` means the general pool
/// can claim the row (no lease, or an expired lease).
///
/// `activity_name` carries the row's activity (NULL for workflow tasks). It lets
/// [`apply_activity_requirements`] back-fill `required_capabilities` for activity
/// rows that did not snapshot them (legacy/manual enqueues), mirroring
/// `claim_task`'s ineligible-activities gate (`$6`).
#[derive(Debug, Clone)]
pub struct ClaimablePendingDemand {
    pub queue_name: String,
    pub required_capabilities: Option<serde_json::Value>,
    pub required_build_id: Option<String>,
    pub sticky_owner: Option<String>,
    pub activity_name: Option<String>,
    pub count: i64,
}
/// The `claimable_pending_demand_by_queue` query — extracted so the real call
/// site and the drift test share one source of truth.
///
/// Mirrors **every** claim-time gate in [`claim_task_query`], including the
/// issue #619 queue-pause and issue #807 activity-pause anti-joins. Bind: `$1`
/// circuit-breaker-tracked activities.
///
/// The `PAUSED` gate is a `NOT EXISTS` probe, as in `oldest_pending_ages`. A
/// `LEFT JOIN` on the executions let the planner pick a nested loop. That loop
/// scanned every execution for each pending row. At 100,000 pending rows one
/// call ran for more than 300 s. The probe reads `idx_harvest_we_paused`.
#[must_use]
pub fn claimable_pending_demand_query() -> String {
    // `sticky_owner` is NULL unless an unexpired lease binds the row to a
    // worker. The CASE mirrors the sticky predicate of claim_task.
    let sticky_owner_expr = "CASE WHEN tq.sticky_worker_id IS NOT NULL \
                                  AND tq.sticky_until IS NOT NULL \
                                  AND tq.sticky_until > NOW() \
                             THEN tq.sticky_worker_id ELSE NULL END";

    // Issue #619: a paused queue's backlog is held, not stalled. As unmet
    // demand it would drive a false worker-capacity alert during the hold.
    let queue_pause_gate = crate::queue_pause::queue_pause_anti_join("tq");
    // Issue #807: a paused activity type's backlog is held in the same way.
    // The `task_type = 'activity'` predicate in the anti-join is required.
    // The engine stamps the `'mixed_signal_suspension'` sentinel into a
    // workflow row's `activity_name`, so that column is not reliably NULL.
    // Without the predicate, this query under-reports demand when an activity
    // shares the sentinel name. See `activity_pause::activity_pause_anti_join`
    // and `claim_gate_mirrors_carry_the_activity_pause_predicate`.
    let activity_pause_gate = crate::activity_pause::activity_pause_anti_join("tq");
    // Issue #945: honors a live TTL'd override so this coverage/demand read
    // never disagrees with what `claim_task` (below) will actually admit.
    let effective_tokens_b = effective_available_tokens_expr("b");
    format!(
        "SELECT tq.queue_name, tq.required_capabilities, tq.required_build_id, \
                {sticky_owner_expr} AS sticky_owner, tq.activity_name, \
                COUNT(*)::BIGINT AS cnt \
         FROM harvest_task_queue tq \
         WHERE tq.state = 'PENDING' \
           AND tq.scheduled_at <= NOW() \
           AND {queue_pause_gate} \
           AND {activity_pause_gate} \
           AND ( \
               tq.schedule_to_close_at IS NULL \
               OR tq.schedule_to_close_at > NOW() \
           ) \
           AND ( \
               tq.task_type <> 'workflow' \
               OR tq.workflow_exec_id IS NULL \
               OR NOT EXISTS ( SELECT 1 FROM harvest_workflow_executions e \
                   WHERE e.id = tq.workflow_exec_id AND e.state = 'PAUSED' ) \
           ) \
           AND ( \
               tq.concurrency_key IS NULL \
               OR tq.concurrency_cap IS NULL \
               OR ( \
                   SELECT COUNT(*) FROM harvest_task_queue inner_q \
                   WHERE inner_q.concurrency_key = tq.concurrency_key \
                     AND inner_q.task_type = tq.task_type \
                     AND inner_q.state = 'RUNNING' \
                     AND inner_q.worker_id IS NOT NULL \
               ) < tq.concurrency_cap \
           ) \
           AND ( \
               tq.rate_limit_key IS NULL \
               OR tq.activity_name = ANY($1) \
               OR EXISTS ( \
                   SELECT 1 FROM harvest_rate_limit_buckets b \
                   WHERE b.key = tq.rate_limit_key \
                     AND {effective_tokens_b} >= 1.0 \
               ) \
           ) \
         GROUP BY tq.queue_name, tq.required_capabilities, tq.required_build_id, \
                  {sticky_owner_expr}, tq.activity_name"
    )
}

/// Per-queue, per-constraint claimable-demand breakdown for the stranded-work
/// sampler and the shard-health coverage gate (issue #522).
///
/// Returns one [`ClaimablePendingDemand`] per distinct
/// `(queue_name, required_capabilities, required_build_id)` triple among
/// claimable pending tasks. Mirrors **every** claim-time gate in `claim_task` so
/// the counts never include a row a worker would refuse:
///   - expired `schedule_to_close_at` (issue #378, failed by the timeout scanner);
///   - PAUSED *workflow* tasks (task_type-scoped — a paused execution's already
///     scheduled activity tasks stay claimable, so they are still counted);
///   - concurrency-cap saturation (the per-key `RUNNING` count is already at the
///     cap, so the row is throttled — the same recheck subquery `claim_task`
///     uses); and
///   - rate-limit exhaustion (the non-circuit bucket has no token). The
///     **circuit-breaker exemption** applies: activities in
///     `circuit_breaker_activities` skip the claim-time rate-limit gate, so
///     they stay claimable with an empty bucket and are still counted.
///
/// An unexpired sticky lease is reported as
/// `ClaimablePendingDemand::sticky_owner`, not excluded. The coverage check
/// then requires that owner to be live. Nobody else can claim a row leased to
/// a stale worker until the lease expires.
///
/// `circuit_breaker_activities` is the static set of activity names with a
/// circuit-breaker policy (`CircuitBreakerRegistry::tracked_activity_names`),
/// matching `claim_task`'s `$5` parameter. Pass an empty slice when no breakers
/// are configured.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn claimable_pending_demand_by_queue(
    conn: &mut AsyncPgConnection,
    circuit_breaker_activities: &[String],
) -> HarvestResult<Vec<ClaimablePendingDemand>> {
    #[derive(diesel::QueryableByName)]
    struct DemandRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        queue_name: String,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
        required_capabilities: Option<serde_json::Value>,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        required_build_id: Option<String>,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        sticky_owner: Option<String>,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        activity_name: Option<String>,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        cnt: i64,
    }

    let rows: Vec<DemandRow> = diesel::sql_query(claimable_pending_demand_query())
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(circuit_breaker_activities)
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| ClaimablePendingDemand {
            queue_name: r.queue_name,
            required_capabilities: r.required_capabilities,
            required_build_id: r.required_build_id,
            sticky_owner: r.sticky_owner,
            activity_name: r.activity_name,
            count: r.cnt,
        })
        .collect())
}

/// Back-fill effective capability requirements for un-snapshotted activity rows.
///
/// `claim_task` skips an activity row with NULL `required_capabilities` for any
/// worker that does not satisfy the *registered* `requires` of that activity
/// (its ineligible-activities gate, `$6`). Queue rows from legacy or manual
/// enqueues may carry NULL `required_capabilities` even when the activity has
/// requirements. This function reproduces the gate for coverage. A demand with
/// `None` `required_capabilities` gets the requirements of its activity from
/// `activity_requirements`. The label-match coverage check then applies the
/// same gate. Demands that already carry a snapshot, or whose activity
/// declares no `requires`, are left unchanged.
///
/// `activity_requirements` maps `activity_name` → the JSON encoding of its
/// `Vec<Requirement>` (see `HandlerRegistry::activity_requirements_json`).
pub fn apply_activity_requirements<S: std::hash::BuildHasher>(
    demands: &mut [ClaimablePendingDemand],
    activity_requirements: &std::collections::HashMap<String, serde_json::Value, S>,
) {
    if activity_requirements.is_empty() {
        return;
    }
    for demand in demands.iter_mut() {
        if demand.required_capabilities.is_some() {
            continue;
        }
        if let Some(caps) = demand
            .activity_name
            .as_ref()
            .and_then(|name| activity_requirements.get(name))
        {
            demand.required_capabilities = Some(caps.clone());
        }
    }
}

/// Return one rate-limit token reserved by [`try_consume_rate_limit_token`],
/// capped at burst.
///
/// The circuit breaker (issue #369) calls this on the rare path where a
/// reserved call does not run. Examples: the activity already has a terminal
/// event. Or a concurrent cancel or timeout moved the task row out of
/// `RUNNING` between the reservation and the append of `ActivityStarted`.
/// A call that never happened then consumes no token, like a short-circuit.
/// Mirrors the debit math (apply pending refill, then `+1.0`). A missing
/// bucket row is a no-op.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn refund_rate_limit_token(conn: &mut AsyncPgConnection, key: &str) -> HarvestResult<()> {
    // Honors a live TTL'd override (issue #945). The refund caps at the
    // effective burst and uses the same piecewise accrual as every other
    // reader and writer. So a refund never exceeds what the override allows,
    // and never applies a reverted rate across a lapsed TTL.
    let effective_burst = effective_burst_expr("harvest_rate_limit_buckets");
    let accrual = token_accrual_expr("harvest_rate_limit_buckets");
    diesel::sql_query(format!(
        "UPDATE harvest_rate_limit_buckets \
         SET tokens = LEAST({effective_burst}, tokens + {accrual} + 1.0), \
             last_refilled_at = NOW() \
         WHERE key = $1"
    ))
    .bind::<diesel::sql_types::Text, _>(key)
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;
    Ok(())
}

/// Ensure a token bucket exists for `key`, preserving any operator override.
///
/// `INSERT … ON CONFLICT (key) DO NOTHING` with the initial `tokens = burst`.
/// So a rate change across a deploy never resets a live bucket. The
/// conditional `last_registered_at` touch on
/// [`RATE_LIMIT_BUCKET_TOUCH_INTERVAL_SECS`] runs first. Static startup
/// registration and the dynamic per-key enqueue path (issue #699) share it.
/// The fail-closed `EXISTS` gate in [`claim_task`] and
/// [`try_consume_rate_limit_token`] then always has a bucket row to read.
/// It matches the bucket-ensure of [`crate::throttle`] exactly.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn ensure_rate_limit_bucket(
    conn: &mut AsyncPgConnection,
    key: &str,
    refill_rate: f64,
    burst: f64,
) -> HarvestResult<()> {
    diesel::sql_query(ensure_rate_limit_bucket_sql())
        .bind::<diesel::sql_types::Text, _>(key)
        .bind::<diesel::sql_types::Double, _>(refill_rate)
        .bind::<diesel::sql_types::Double, _>(burst)
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(())
}

/// How stale a bucket's `last_registered_at` must be before
/// [`ensure_rate_limit_bucket`] refreshes it (issue #1127).
///
/// This is a *concurrency interlock*, not a heartbeat. The idle-bucket GC
/// picks victims with `SELECT ... FOR UPDATE SKIP LOCKED`. It skips a bucket
/// row that an in-flight transaction locks. But `INSERT ... ON CONFLICT (key)
/// DO NOTHING` takes **no** lock on the conflicting row. That leaves a narrow
/// race. The anti-joins of the sweep cannot see an enqueue that had not
/// committed at its snapshot, so the sweep can collect that bucket. The
/// claim-time gate and [`try_consume_rate_limit_token`] fail *closed* on a
/// missing row, and nothing re-registers it. The task is stranded forever.
///
/// The fix is a **conditional** `UPDATE ... WHERE key = $1 AND <row is stale>`
/// run ahead of the insert in the same statement. A plain `UPDATE` locks only
/// the rows its qualification matches, so:
///
/// - a bucket registered within this interval matches nothing, and is neither
///   written **nor locked**. That is the hot path: every enqueue of a
///   rate-limited activity. `ON CONFLICT DO UPDATE` is wrong here. Postgres
///   locks the conflicting row *before* it evaluates the `WHERE` of
///   `DO UPDATE`. So even a no-op touch holds an exclusive row lock for the
///   whole (long) decision transaction. That stalls a concurrent
///   `claim_task` debit of the bucket. Two enqueues that touch the same two
///   buckets in opposite order then deadlock;
/// - a bucket stale enough for the GC to consider is locked and refreshed.
///   This interval is far shorter than
///   [`crate::retention::MIN_RATE_LIMIT_BUCKET_RETENTION`], so every such
///   bucket is also stale enough for the touch. The ensure and the sweep then serialise. The sweep
///   skips a locked row, and an ensure that lost the race re-inserts the
///   bucket behind the delete.
///
/// The ensure loop in `worker.rs` also sorts its bucket keys before it
/// registers them. So the rare stale-path locks always come in one order, as
/// with the quota advisory locks (issue #946).
pub const RATE_LIMIT_BUCKET_TOUCH_INTERVAL_SECS: u32 = 300;

/// The statement behind [`ensure_rate_limit_bucket`].
///
/// Split out so a unit test can assert the touch semantics (see
/// [`RATE_LIMIT_BUCKET_TOUCH_INTERVAL_SECS`]) without a database. The touch
/// writes **only** `last_registered_at`. It never writes `tokens`,
/// `refill_rate`/`burst` or an operator override. It also leaves `updated_at`
/// alone. That column stays the "an operator or config write changed this
/// bucket" stamp that `GET /admin/rate-limits` reports.
#[must_use]
pub(super) fn ensure_rate_limit_bucket_sql() -> String {
    format!(
        "WITH touched AS ( \
             UPDATE harvest_rate_limit_buckets \
                SET last_registered_at = NOW() \
              WHERE key = $1 \
                AND (last_registered_at IS NULL \
                     OR last_registered_at < NOW() - INTERVAL '{RATE_LIMIT_BUCKET_TOUCH_INTERVAL_SECS} seconds') \
             RETURNING key \
         ) \
         INSERT INTO harvest_rate_limit_buckets \
             (key, refill_rate, burst, tokens, last_refilled_at, last_registered_at) \
         VALUES ($1, $2, $3, $3, NOW(), NOW()) \
         ON CONFLICT (key) DO NOTHING"
    )
}
