//! Queue and task eligibility routes.

use super::db_access::{acquire_conn, db_conn_for_shard};
use super::errors::map_error;
use super::state::HarvestApiState;
use autumn_harvest::error::database_error;
use autumn_harvest::queue;
use autumn_harvest::schema::harvest_task_queue;
use autumn_harvest::time::sql::SqlTimestamp;
use autumn_harvest::types::ShardId;
use autumn_harvest::workers::{WorkerFilters, list_workers};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};
use diesel::{
    BoolExpressionMethods, ExpressionMethods, OptionalExtension, QueryDsl, SelectableHelper,
};
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use serde::{Deserialize, Serialize};

// ── Stuck-task triage eligibility explainer structures (issue #380) ──────────

#[derive(Debug, Serialize, Deserialize)]
pub struct QueueEligibilityResponse {
    pub queue_name: String,
    pub pending_count: i64,
    pub oldest_pending_age_secs: Option<i64>,
    pub required_build_ids: Vec<String>,
    pub eligible_workers: Vec<EligibleWorkerInfo>,
    pub ineligible_workers: Vec<IneligibleWorkerInfo>,
    pub summary: EligibilitySummary,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub shards: std::collections::BTreeMap<String, ShardEligibilityResponse>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shard_errors: Vec<EligibilityShardError>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ShardEligibilityResponse {
    pub pending_count: i64,
    pub oldest_pending_age_secs: Option<i64>,
    pub required_build_ids: Vec<String>,
    pub eligible_workers: Vec<EligibleWorkerInfo>,
    pub ineligible_workers: Vec<IneligibleWorkerInfo>,
    pub summary: EligibilitySummary,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EligibilityShardError {
    pub shard_id: i32,
    pub error: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct EligibleWorkerInfo {
    pub worker_id: String,
    pub build_id: String,
    pub deployment_name: Option<String>,
    pub shard_assignments: Vec<i32>,
    pub status: String,
    pub in_flight_count: i32,
    pub max_concurrency: i32,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct IneligibleWorkerInfo {
    pub worker_id: String,
    pub reason_codes: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct EligibilitySummary {
    pub diagnosis: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TaskEligibilityResponse {
    pub task_id: uuid::Uuid,
    pub queue_name: String,
    pub pending_count: i64,
    pub oldest_pending_age_secs: Option<i64>,
    pub required_build_id: Option<String>,
    pub assigned_shard: i32,
    pub concurrency_key: Option<String>,
    pub eligible_workers: Vec<EligibleWorkerInfo>,
    pub ineligible_workers: Vec<IneligibleWorkerInfo>,
    pub summary: EligibilitySummary,
}

/// Order a merged `reason_codes` array for the eligibility explainer.
///
/// The operator's own holds ([`OPERATOR_PAUSE_REASON_CODES`]) lead, and the
/// rest is alphabetical, so the array is stable across polls. The leading group
/// is alphabetical too, so a task held by *both* a queue pause and an activity
/// pause reports them deterministically.
///
/// [`task_intrinsic_impediment_reasons`] pushes the pause codes first. But
/// *both* eligibility merges collapse the per-task lists through a `HashSet`,
/// which destroys insertion order, and then re-sort. A plain `sort()` puts
/// `concurrency_saturated` ahead of `queue_paused`, so the documented priority
/// never reached the response (issue #619). Both merge sites call *this*
/// function, so they cannot drift.
pub(super) fn sort_reason_codes(reason_codes: &mut [String]) {
    reason_codes.sort_by(|a, b| {
        let rank = |code: &str| u8::from(!is_operator_pause_reason(code));
        rank(a).cmp(&rank(b)).then_with(|| a.cmp(b))
    });
}

/// The eligibility reason code for a task held by an operator queue pause.
///
/// Named so [`sort_reason_codes`] and [`task_intrinsic_impediment_reasons`]
/// cannot disagree about the string that carries the priority.
const QUEUE_PAUSED_REASON_CODE: &str = "queue_paused";

/// The eligibility reason code for a task held by an operator activity pause
/// (issue #807), the per-activity-type sibling of
/// [`QUEUE_PAUSED_REASON_CODE`].
const ACTIVITY_PAUSED_REASON_CODE: &str = "activity_paused";

/// Every reason code that is a deliberate *operator hold*, not a capacity or
/// compatibility impediment.
///
/// These codes lead [`sort_reason_codes`] and are excluded from
/// [`is_worker_draining_only`]. One list means a future third hold is added
/// in one place, not two.
const OPERATOR_PAUSE_REASON_CODES: [&str; 2] =
    [QUEUE_PAUSED_REASON_CODE, ACTIVITY_PAUSED_REASON_CODE];

/// Whether `code` is one of [`OPERATOR_PAUSE_REASON_CODES`].
fn is_operator_pause_reason(code: &str) -> bool {
    OPERATOR_PAUSE_REASON_CODES.contains(&code)
}

/// Whether an activity pause holds this task (issue #807).
///
/// **Mirrors the authoritative claim gate in `queue::claim_task` exactly.** If
/// it drifts, the explainer lies about why a task is not moving:
///
/// - Scoped by `task_type == "activity"`. A **workflow** task can carry a
///   non-NULL `activity_name`, because the engine stamps the
///   `'mixed_signal_suspension'` sentinel there. A key on `activity_name` alone
///   would report `activity_paused` on mixed-signal-suspended workflow tasks
///   that the gate never holds. The core pins this with
///   `anti_join_is_scoped_by_task_type_not_by_a_null_activity_name`.
/// - Not filtered by `scope_shard_id`. That column records operator *intent*,
///   and neither the claim gate nor the anti-join reads it. The row on *this
///   shard's database* is the hold. `evaluate_eligibility_for_shard` already
///   runs per shard on the connection of that shard.
pub(super) fn task_is_activity_paused(
    task_type: &str,
    activity_name: Option<&str>,
    paused_activities: &std::collections::HashSet<String>,
) -> bool {
    task_type == autumn_harvest::activity_pause::ACTIVITY_TASK_TYPE
        && activity_name.is_some_and(|name| paused_activities.contains(name))
}

/// Which operator holds apply to one task, for
/// [`task_intrinsic_impediment_reasons`].
///
/// A struct, not two more positional `bool`s. The helper already takes three
/// (`has_cb`, `concurrency_saturated`, and formerly `queue_paused`). A fourth
/// bare boolean in a row invites a silent transposition that no type check
/// catches. The struct also keeps the argument count at the clippy
/// `too_many_arguments` threshold, with no `allow`.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct OperatorPauseHolds {
    /// The task's queue is held by an operator queue pause (issue #619).
    pub(super) queue: bool,
    /// The task's activity type is held by an operator activity pause
    /// (issue #807).
    pub(super) activity: bool,
}

/// Whether a worker's only *worker-level* impediment is that it is draining.
///
/// The [`OPERATOR_PAUSE_REASON_CODES`] are filtered out because they describe
/// the WORK, not the worker. The `all_draining` diagnosis is about fleet state.
/// It stays true when an operator also holds the queue (issue #619) or one of
/// its activity types (issue #807). So a pause never silently downgrades the
/// diagnosis. The independent facts surface on their own channels: the
/// diagnosis and the worker's `reason_codes`.
///
/// `activity_paused` is a *task*-level fact, not a queue-level one. It is
/// filtered for the same reason as `queue_paused`. The worker-reason
/// short-circuit has no per-task context, and this predicate asks about
/// workers ("is the fleet merely draining?").
fn is_worker_draining_only(reason_codes: &[String]) -> bool {
    let worker_level: Vec<&str> = reason_codes
        .iter()
        .map(String::as_str)
        .filter(|code| !is_operator_pause_reason(code))
        .collect();
    worker_level == ["worker_draining"]
}

/// Compute the reason codes that depend only on the task and shared runtime
/// state, not on a worker (issue #611).
///
/// These impediments block *every* worker equally. They are a saturated
/// per-key concurrency cap, an exhausted rate-limit bucket, and an OPEN or
/// HALF-OPEN circuit breaker on the next activity. The caller computes the
/// worker-specific reasons (`build_incompatible`,
/// `sticky_owned_by_other_worker`, `unsatisfied_requirement:*`) and appends
/// them, which keeps the multi-reason behaviour (AC5).
///
/// Rate-limit suppression (issue #369): an activity with a circuit breaker
/// (`has_cb`) is rate-limited at dispatch, not at claim. So a stale
/// `rate_limit_exhausted` reason never surfaces for it. Its impediment is the
/// circuit reason.
///
/// Operator pauses (issues #619 and #807): a held queue reports
/// `queue_paused` and a held activity type reports `activity_paused`. They come
/// first, because they are the *operator's own deliberate action*. A triaging
/// operator should see them first. Both are reported when both apply. A pause
/// reorders the array and never suppresses a co-occurring impediment.
pub(super) fn task_intrinsic_impediment_reasons(
    activity_name: Option<&str>,
    rate_limit_key: Option<&str>,
    has_cb: bool,
    saturated_rate_limits: &std::collections::HashSet<String>,
    concurrency_saturated: bool,
    cb_phase: &std::collections::HashMap<String, &'static str>,
    pauses: OperatorPauseHolds,
) -> Vec<String> {
    let mut reasons = Vec::new();

    // Issues #619 / #807: an operator pause blocks every worker equally. Without
    // these codes, the explainer would report an EMPTY reason set for a held
    // task. That is a false "no impediment" during the idle-worker triage this
    // endpoint exists for.
    //
    // Push them in the alphabetical order that `sort_reason_codes` restores
    // after the merges. The producer and the response then agree even for a
    // task held by both.
    if pauses.activity {
        reasons.push(ACTIVITY_PAUSED_REASON_CODE.to_string());
    }
    if pauses.queue {
        reasons.push(QUEUE_PAUSED_REASON_CODE.to_string());
    }

    if concurrency_saturated {
        reasons.push("concurrency_saturated".to_string());
    }

    // CB activities are rate-limited at dispatch, not at claim (issue #369). So
    // a saturated bucket never surfaces here for them. The circuit reason below
    // is the accurate impediment.
    if !has_cb
        && let Some(rlk) = rate_limit_key
        && saturated_rate_limits.contains(rlk)
    {
        reasons.push("rate_limit_exhausted".to_string());
    }

    // An OPEN or HALF-OPEN breaker on the task's next activity blocks the claim;
    // a CLOSED (or absent) breaker contributes nothing.
    if let Some(name) = activity_name {
        match cb_phase.get(name).copied() {
            Some("open") => reasons.push("circuit_open".to_string()),
            Some("half_open") => reasons.push("circuit_half_open".to_string()),
            _ => {}
        }
    }

    reasons
}

#[allow(
    clippy::collapsible_if,
    clippy::cast_precision_loss,
    clippy::too_many_lines
)]
async fn evaluate_eligibility_for_shard(
    api_state: &HarvestApiState,
    shard_id: ShardId,
    queue_name: &str,
    target_task_id: Option<uuid::Uuid>,
) -> Result<ShardEligibilityResponse, AutumnError> {
    use std::collections::{HashMap, HashSet};
    let mut conn = db_conn_for_shard(api_state, shard_id).await?;

    let mut tasks = Vec::new();
    if let Some(task_id) = target_task_id {
        let task = harvest_task_queue::table
            .find(task_id)
            .select(autumn_harvest::models::TaskQueueItem::as_select())
            .first::<autumn_harvest::models::TaskQueueItem>(&mut conn)
            .await
            .optional()
            .map_err(database_error)?;
        if let Some(t) = task {
            tasks.push(t);
        }
    } else {
        tasks = harvest_task_queue::table
            .filter(harvest_task_queue::queue_name.eq(queue_name))
            .filter(harvest_task_queue::state.eq("PENDING"))
            .filter(harvest_task_queue::scheduled_at.le(jiff::Timestamp::now().to_diesel()))
            .filter(harvest_task_queue::schedule_to_close_at.is_null().or(
                harvest_task_queue::schedule_to_close_at.gt(jiff::Timestamp::now().to_diesel()),
            ))
            .order((
                harvest_task_queue::priority.desc(),
                harvest_task_queue::scheduled_at.asc(),
            ))
            .limit(1000)
            .select(autumn_harvest::models::TaskQueueItem::as_select())
            .load::<autumn_harvest::models::TaskQueueItem>(&mut conn)
            .await
            .map_err(database_error)?;
    }

    let pending_count = if target_task_id.is_some() {
        i64::from(tasks.iter().any(|t| {
            t.state == "PENDING"
                && t.scheduled_at <= jiff::Timestamp::now()
                && t.schedule_to_close_at
                    .is_none_or(|at| at > jiff::Timestamp::now())
        }))
    } else {
        let count: i64 = harvest_task_queue::table
            .filter(harvest_task_queue::queue_name.eq(queue_name))
            .filter(harvest_task_queue::state.eq("PENDING"))
            .filter(harvest_task_queue::scheduled_at.le(jiff::Timestamp::now().to_diesel()))
            .filter(harvest_task_queue::schedule_to_close_at.is_null().or(
                harvest_task_queue::schedule_to_close_at.gt(jiff::Timestamp::now().to_diesel()),
            ))
            .count()
            .get_result(&mut conn)
            .await
            .map_err(database_error)?;
        count
    };

    let oldest_pending_age_secs = if target_task_id.is_some() {
        tasks
            .as_slice()
            .first()
            .filter(|&t| {
                t.state == "PENDING"
                    && t.scheduled_at <= jiff::Timestamp::now()
                    && t.schedule_to_close_at
                        .is_none_or(|at| at > jiff::Timestamp::now())
            })
            .map(|t| {
                let age = jiff::Timestamp::now().duration_since(t.scheduled_at);
                age.as_secs()
            })
    } else {
        let oldest_scheduled: Option<jiff::Timestamp> = harvest_task_queue::table
            .filter(harvest_task_queue::queue_name.eq(queue_name))
            .filter(harvest_task_queue::state.eq("PENDING"))
            .filter(harvest_task_queue::scheduled_at.le(jiff::Timestamp::now().to_diesel()))
            .filter(harvest_task_queue::schedule_to_close_at.is_null().or(
                harvest_task_queue::schedule_to_close_at.gt(jiff::Timestamp::now().to_diesel()),
            ))
            .select(harvest_task_queue::scheduled_at)
            .order(harvest_task_queue::scheduled_at.asc())
            .first::<SqlTimestamp>(&mut conn)
            .await
            .optional()
            .map_err(database_error)?
            .map(SqlTimestamp::to_jiff);
        oldest_scheduled.map(|ts| {
            let age = jiff::Timestamp::now().duration_since(ts);
            age.as_secs()
        })
    };

    let mut required_build_ids = Vec::new();
    for t in tasks.iter().filter(|t| t.state == "PENDING") {
        if let Some(ref bid) = t.required_build_id {
            if !required_build_ids.contains(bid) {
                required_build_ids.push(bid.clone());
            }
        }
    }

    let stale_threshold = api_state.worker_stale_threshold();
    let workers = list_workers(
        &mut conn,
        &WorkerFilters {
            limit: i64::MAX,
            ..Default::default()
        },
        stale_threshold,
    )
    .await
    .map_err(map_error)?;

    let online_workers: Vec<_> = workers
        .into_iter()
        .filter(|w| w.health == autumn_harvest::workers::WorkerHealth::Healthy)
        .collect();

    let compat_set = autumn_harvest::build_routing::load_compat_set(&mut conn)
        .await
        .map_err(map_error)?;

    let mut keys_to_check = Vec::new();
    for t in tasks.iter().filter(|t| t.state == "PENDING") {
        if let Some(ref k) = t.concurrency_key {
            if !keys_to_check.contains(k) {
                keys_to_check.push(k.clone());
            }
        }
    }

    let mut running_map = HashMap::new();
    if !keys_to_check.is_empty() {
        #[derive(diesel::QueryableByName)]
        struct ConcurrencyRow {
            #[diesel(sql_type = diesel::sql_types::Text)]
            key: String,
            #[diesel(sql_type = diesel::sql_types::Text)]
            task_type: String,
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            running_count: i64,
        }

        let rows: Vec<ConcurrencyRow> = diesel::sql_query(
            "SELECT concurrency_key AS key, task_type, COUNT(*) AS running_count \
             FROM harvest_task_queue \
             WHERE state = 'RUNNING' \
               AND concurrency_key = ANY($1) \
               AND worker_id IS NOT NULL \
             GROUP BY concurrency_key, task_type",
        )
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(&keys_to_check)
        .load(&mut conn)
        .await
        .map_err(database_error)?;

        for r in rows {
            running_map.insert((r.key, r.task_type), r.running_count);
        }
    }

    let cb_activities = api_state
        .runtime()
        .ok()
        .map(|r| {
            r.registry()
                .circuit_breakers()
                .tracked_activity_names()
                .to_vec()
        })
        .unwrap_or_default();

    // Observable circuit-breaker phase per tracked activity (issue #611).
    // `list()` prunes the rolling failure window of each breaker and reads its
    // phase. It never transitions phase, because only dispatch drives
    // Open→HalfOpen. So an open breaker reads "open" through the cooldown until
    // a probe is admitted. This diagnostic endpoint can read it safely. It
    // calls only `list()`/`snapshot`, never `on_dispatch`/`on_result`/`force_*`.
    let cb_phase: HashMap<String, &'static str> = api_state
        .runtime()
        .ok()
        .map(|r| {
            r.registry()
                .circuit_breakers()
                .list(std::time::Instant::now())
                .into_iter()
                .map(|snap| (snap.activity_name, snap.state))
                .collect()
        })
        .unwrap_or_default();

    let mut rate_limit_keys = Vec::new();
    for t in tasks.iter().filter(|t| t.state == "PENDING") {
        if let Some(ref rlk) = t.rate_limit_key {
            let has_cb = t
                .activity_name
                .as_ref()
                .is_some_and(|act_name| cb_activities.contains(act_name));
            if !has_cb && !rate_limit_keys.contains(rlk) {
                rate_limit_keys.push(rlk.clone());
            }
        }
    }

    let mut saturated_rate_limits = HashSet::new();
    if !rate_limit_keys.is_empty() {
        #[derive(diesel::QueryableByName)]
        struct RateLimitRow {
            #[diesel(sql_type = diesel::sql_types::Text)]
            key: String,
            #[diesel(sql_type = diesel::sql_types::Double)]
            effective_tokens: f64,
        }

        // Issue #945: this used to compute "tokens available now" in Rust with
        // a flat `elapsed * effective.refill_rate`. That applies the rate in
        // effect AT THE READ to the WHOLE elapsed interval.
        // `queue::token_accrual_expr` fixes that class of bug for the claim-time
        // SQL gate. An operator override can expire mid-interval with no write
        // to settle the bucket. The baseline rate then applies retroactively to
        // the part of the interval that the override still throttled. That
        // produces a phantom refill. This diagnostic could then report a key as
        // available while `claim_task` still treats it as saturated (or the
        // reverse). So the whole computation goes to
        // `queue::effective_available_tokens_expr`. The claim-time gate, the
        // dispatch-time debit and the refund use the SAME expression. So this
        // diagnostic cannot drift from what `claim_task` enforces. That follows
        // the `check_throttled_keys` convention of doing the override and
        // accrual computation in SQL.
        let effective_tokens_expr =
            queue::effective_available_tokens_expr("harvest_rate_limit_buckets");
        let rows: Vec<RateLimitRow> = diesel::sql_query(format!(
            "SELECT key, {effective_tokens_expr} AS effective_tokens \
             FROM harvest_rate_limit_buckets \
             WHERE key = ANY($1)"
        ))
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(&rate_limit_keys)
        .load(&mut conn)
        .await
        .map_err(database_error)?;

        for r in rows {
            if r.effective_tokens < 1.0 {
                saturated_rate_limits.insert(r.key);
            }
        }
    }

    // Issue #619: an operator pause makes a queue unclaimable for a reason
    // unrelated to worker capacity. So surface it, not an empty (falsely
    // "unimpeded") reason set.
    //
    // The lookup PROPAGATES a failure and does not default to empty. This
    // explainer answers "why is nothing being claimed?" during an incident. A
    // swallowed database error would answer with a confident, wrong "nothing
    // is holding this queue". The sibling rate-limit read above does the same.
    let paused_queues: std::collections::HashSet<String> =
        autumn_harvest::queue_pause::paused_queue_names(&mut conn)
            .await
            .map_err(map_error)?
            .into_iter()
            .collect();

    // Issue #807: the per-activity-type sibling of the read above, and
    // propagating for the same reason. Unfiltered by `queue_name`, matching the
    // `paused_activities` CTE in `queue::claim_task`: an activity pause holds
    // that activity type across every queue on the shard.
    let paused_activities: std::collections::HashSet<String> =
        autumn_harvest::activity_pause::paused_activity_names(&mut conn)
            .await
            .map_err(map_error)?
            .into_iter()
            .collect();

    // Hoisted out of the worker loop. The pause is a property of the queue, so
    // the worker-reason short-circuit and the per-task loop read one answer.
    let queue_is_paused = paused_queues.contains(queue_name);

    let mut eligible_workers = Vec::new();
    let mut ineligible_workers = Vec::new();

    let registry = api_state.runtime().map(|r| r.registry().clone()).ok();

    let pending_tasks: Vec<_> = tasks
        .iter()
        .filter(|t| {
            t.state == "PENDING"
                && t.scheduled_at <= jiff::Timestamp::now()
                && t.schedule_to_close_at
                    .is_none_or(|at| at > jiff::Timestamp::now())
        })
        .collect();

    // Issue #807, for the worker-reason short-circuit below. It has no per-task
    // context, unlike the per-task loop. The queue-level form of "this task is
    // held" is "the backlog contains a held task". That is a true and
    // actionable reason why nothing dispatches.
    let any_pending_task_activity_paused = pending_tasks.iter().any(|t| {
        task_is_activity_paused(&t.task_type, t.activity_name.as_deref(), &paused_activities)
    });

    for w in &online_workers {
        let w_id = w.worker.worker_id.clone();
        let build_id = w.worker.build_id.clone();
        let deployment_name = w.worker.deployment_name.clone();
        let shard_assignments: Vec<i32> = w
            .worker
            .shard_assignments
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_i64().and_then(|n| i32::try_from(n).ok()))
                    .collect()
            })
            .unwrap_or_default();
        let status = w.worker.status.clone();

        let w_info = EligibleWorkerInfo {
            worker_id: w_id.clone(),
            build_id,
            deployment_name,
            shard_assignments: shard_assignments.clone(),
            status: status.clone(),
            in_flight_count: w.worker.in_flight_count,
            max_concurrency: w.worker.max_concurrency,
        };

        let mut worker_reasons = Vec::new();

        let subscribed_queues: Vec<String> = w
            .worker
            .queues
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(ToString::to_string))
                    .collect()
            })
            .unwrap_or_default();
        if !subscribed_queues.contains(&queue_name.to_string()) {
            worker_reasons.push("wrong_queue_subscription".to_string());
        }

        // Issue #1150 / #961: the canonical predicate, not literal membership.
        // An empty array is the auto (no sharded pool) / legacy shape. It
        // covers whatever shard the row was read from. Reading it as covering
        // nothing would report a healthy worker on this database as
        // `wrong_shard_assignment`.
        // This reads the raw JSON value, not the decoded `Vec<i32>` above. That
        // decode maps a *malformed* (non-array) value to an empty vec, which the
        // predicate would read as the permissive empty/legacy shape. The raw
        // value keeps malformed == covers nothing, like every other consumer.
        if !autumn_harvest::workers::shard_assignments_cover(
            &w.worker.shard_assignments,
            shard_id.as_i32(),
        ) {
            worker_reasons.push("wrong_shard_assignment".to_string());
        }

        if status == "Draining" {
            worker_reasons.push("worker_draining".to_string());
        }

        if status == "Stopped" {
            worker_reasons.push("worker_stopped".to_string());
        }

        if !worker_reasons.is_empty() {
            // Issue #619: a queue pause blocks every worker equally, so this
            // path reports it too. This path returns before the per-task loop
            // below. Without it, a fleet that is all unsubscribed, off-shard,
            // draining or stopped would never show the operator's own hold. That
            // fleet can be drained for the same outage the operator paused for.
            // This endpoint is the one that answers "why is nothing being claimed?".
            //
            // `queue_name` is the right key in both call paths. The queue
            // endpoint filters tasks to it, and the single-task endpoint passes
            // the `queue_name` of that task.
            if queue_is_paused {
                worker_reasons.push(QUEUE_PAUSED_REASON_CODE.to_string());
            }
            // Issue #807: same argument, one level down. A fleet drained for the
            // very outage the operator paused an *activity type* for would
            // otherwise never surface that hold either.
            if any_pending_task_activity_paused {
                worker_reasons.push(ACTIVITY_PAUSED_REASON_CODE.to_string());
            }
            // The per-task path below sorts; this one did not, so the pauses
            // would trail the worker reasons alphabetically instead of leading.
            sort_reason_codes(&mut worker_reasons);
            ineligible_workers.push(IneligibleWorkerInfo {
                worker_id: w_id,
                reason_codes: worker_reasons,
            });
            continue;
        }

        if pending_tasks.is_empty() {
            eligible_workers.push(w_info);
        } else {
            let mut eligible_for_any = false;
            let mut task_failures = Vec::new();

            for t in &pending_tasks {
                let mut reasons = Vec::new();

                if !compat_set.is_eligible(&w.worker.build_id, t.required_build_id.as_deref()) {
                    reasons.push("build_incompatible".to_string());
                }

                if let (Some(sticky_worker), Some(sticky_until)) =
                    (&t.sticky_worker_id, &t.sticky_until)
                {
                    if *sticky_until > jiff::Timestamp::now()
                        && w.worker.worker_id != *sticky_worker
                    {
                        reasons.push("sticky_owned_by_other_worker".to_string());
                    }
                }

                // Task-intrinsic impediments (issue #611): per-key concurrency
                // saturation, rate-limit exhaustion, and circuit-breaker phase.
                // These block every worker equally; they are computed once per
                // task and appended alongside the worker-specific reasons above.
                let concurrency_saturated =
                    if let (Some(key), Some(cap)) = (&t.concurrency_key, t.concurrency_cap) {
                        let running = running_map
                            .get(&(key.clone(), t.task_type.clone()))
                            .copied()
                            .unwrap_or(0);
                        running >= i64::from(cap)
                    } else {
                        false
                    };
                let has_cb = t
                    .activity_name
                    .as_ref()
                    .is_some_and(|act_name| cb_activities.contains(act_name));
                reasons.extend(task_intrinsic_impediment_reasons(
                    t.activity_name.as_deref(),
                    t.rate_limit_key.as_deref(),
                    has_cb,
                    &saturated_rate_limits,
                    concurrency_saturated,
                    &cb_phase,
                    OperatorPauseHolds {
                        queue: paused_queues.contains(&t.queue_name),
                        activity: task_is_activity_paused(
                            &t.task_type,
                            t.activity_name.as_deref(),
                            &paused_activities,
                        ),
                    },
                ));

                let parsed_reqs = if t.task_type == "activity" {
                    t.required_capabilities.as_ref().map_or_else(
                        || {
                            if let Some(ref act_name) = t.activity_name
                                && let Some(ref reg) = registry
                                && let Some(activity) = reg.activities.get(act_name)
                                && let Some(req_str) = activity.requires
                            {
                                autumn_harvest::eligibility::parse_requirements(req_str).ok()
                            } else {
                                None
                            }
                        },
                        |req_val| {
                            serde_json::from_value::<Vec<autumn_harvest::eligibility::Requirement>>(
                                req_val.clone(),
                            )
                            .ok()
                        },
                    )
                } else {
                    None
                };

                if let Some(reqs) = parsed_reqs {
                    let worker_labels =
                        autumn_harvest::payload_codec::string_valued_labels(&w.worker.labels);
                    for req in &reqs {
                        let satisfied = match req {
                            autumn_harvest::eligibility::Requirement::Exact { key, value } => {
                                worker_labels.get(key) == Some(value)
                            }
                            autumn_harvest::eligibility::Requirement::In { key, values } => {
                                worker_labels
                                    .get(key)
                                    .is_some_and(|val| values.contains(val))
                            }
                        };
                        if !satisfied {
                            match req {
                                autumn_harvest::eligibility::Requirement::Exact { key, value } => {
                                    reasons.push(format!("unsatisfied_requirement:{key}={value}"));
                                }
                                autumn_harvest::eligibility::Requirement::In { key, values } => {
                                    reasons.push(format!(
                                        "unsatisfied_requirement:{key} in [{}]",
                                        values.join(", ")
                                    ));
                                }
                            }
                        }
                    }
                }

                if reasons.is_empty() {
                    eligible_for_any = true;
                    break;
                }
                task_failures.push(reasons);
            }

            if eligible_for_any {
                eligible_workers.push(w_info);
            } else {
                let mut merged_reasons = HashSet::new();
                for tf in task_failures {
                    for r in tf {
                        merged_reasons.insert(r);
                    }
                }
                let mut reason_codes: Vec<String> = merged_reasons.into_iter().collect();
                // `merged_reasons` is a HashSet, so the producer's ordering is
                // already gone; this restores the documented queue-pause
                // priority rather than sorting plain-alphabetically (#619).
                sort_reason_codes(&mut reason_codes);
                if reason_codes.is_empty() {
                    reason_codes.push("unknown".to_string());
                }
                ineligible_workers.push(IneligibleWorkerInfo {
                    worker_id: w_id,
                    reason_codes,
                });
            }
        }
    }

    let num_online = eligible_workers.len() + ineligible_workers.len();
    let diagnosis = if num_online == 0 {
        "no_online_workers".to_string()
    } else {
        let all_draining = eligible_workers.is_empty()
            && !ineligible_workers.is_empty()
            && ineligible_workers
                .iter()
                .all(|w| is_worker_draining_only(&w.reason_codes));
        if all_draining {
            "all_draining".to_string()
        } else {
            let eligible_non_draining: Vec<_> = eligible_workers
                .iter()
                .filter(|w| w.status != "Draining")
                .collect();

            if eligible_workers.is_empty() {
                "no_eligible_workers".to_string()
            } else if !eligible_non_draining.is_empty() {
                let mut all_full = true;
                for w_info in &eligible_non_draining {
                    if w_info.in_flight_count < w_info.max_concurrency {
                        all_full = false;
                        break;
                    }
                }
                if all_full {
                    "all_capacity_full".to_string()
                } else {
                    "healthy".to_string()
                }
            } else {
                "healthy".to_string()
            }
        }
    };

    let summary = EligibilitySummary { diagnosis };

    Ok(ShardEligibilityResponse {
        pending_count,
        oldest_pending_age_secs,
        required_build_ids,
        eligible_workers,
        ineligible_workers,
        summary,
    })
}

#[allow(clippy::too_many_lines)]
pub(super) async fn get_queue_eligibility(
    Extension(api_state): Extension<HarvestApiState>,
    Path(queue_name): Path<String>,
) -> Result<Json<QueueEligibilityResponse>, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;

    let mut shards = std::collections::BTreeMap::new();
    let mut shard_errors = Vec::new();

    let mut global_pending_count = 0;
    let mut global_oldest_pending_age_secs = None;
    let mut global_required_build_ids = std::collections::HashSet::new();

    let mut shard_eligible = std::collections::HashMap::new();
    let mut shard_ineligible = std::collections::HashMap::new();
    let mut online_worker_ids = std::collections::HashSet::new();

    for (shard_id, _shard_pool) in pool.iter_shards() {
        match evaluate_eligibility_for_shard(&api_state, shard_id, &queue_name, None).await {
            Ok(res) => {
                global_pending_count += res.pending_count;
                if let Some(age) = res.oldest_pending_age_secs {
                    global_oldest_pending_age_secs = Some(
                        global_oldest_pending_age_secs
                            .map_or(age, |current| std::cmp::max(current, age)),
                    );
                }
                for bid in &res.required_build_ids {
                    global_required_build_ids.insert(bid.clone());
                }

                shards.insert(shard_id.as_i32().to_string(), res);
            }
            Err(e) => {
                shard_errors.push(EligibilityShardError {
                    shard_id: shard_id.as_i32(),
                    error: e.to_string(),
                });
            }
        }
    }

    if shards.is_empty() && !shard_errors.is_empty() {
        let first_err = shard_errors.remove(0);
        return Err(AutumnError::service_unavailable_msg(format!(
            "failed to inspect any shard. First error on shard {}: {}",
            first_err.shard_id, first_err.error
        )));
    }

    let shards_with_pending: Vec<_> = shards
        .values()
        .filter(|res| res.pending_count > 0)
        .collect();

    let target_shards = if shards_with_pending.is_empty() {
        shards.values().collect::<Vec<_>>()
    } else {
        shards_with_pending
    };

    let mut worst_rank = 0;
    let mut worst_diag = "healthy".to_string();
    for shard_res in &target_shards {
        let diag = &shard_res.summary.diagnosis;
        let rank = match diag.as_str() {
            "no_online_workers" => 4,
            "no_eligible_workers" => 3,
            "all_draining" => 2,
            "all_capacity_full" => 1,
            _ => 0,
        };
        if rank > worst_rank {
            worst_rank = rank;
            worst_diag.clone_from(diag);
        }
    }
    let diagnosis = worst_diag;

    let responsible_shards: Vec<_> = target_shards
        .into_iter()
        .filter(|res| {
            let rank = match res.summary.diagnosis.as_str() {
                "no_online_workers" => 4,
                "no_eligible_workers" => 3,
                "all_draining" => 2,
                "all_capacity_full" => 1,
                _ => 0,
            };
            rank == worst_rank
        })
        .collect();

    for res in responsible_shards {
        let has_pending_tasks = res.pending_count > 0;

        for w in &res.eligible_workers {
            if has_pending_tasks || global_pending_count == 0 {
                shard_eligible.insert(w.worker_id.clone(), w.clone());
            }
            online_worker_ids.insert(w.worker_id.clone());
        }

        for w in &res.ineligible_workers {
            shard_ineligible
                .entry(w.worker_id.clone())
                .or_insert_with(std::collections::HashSet::new)
                .extend(w.reason_codes.iter().cloned());
            online_worker_ids.insert(w.worker_id.clone());
        }
    }

    let mut eligible_workers = Vec::new();
    let mut ineligible_workers = Vec::new();

    for w_id in online_worker_ids {
        if let Some(w_info) = shard_eligible.get(&w_id) {
            eligible_workers.push(w_info.clone());
        } else if let Some(reasons_set) = shard_ineligible.get(&w_id) {
            let mut reason_codes: Vec<String> = reasons_set.iter().cloned().collect();
            // Second destructive merge (cross-shard): the per-shard arrays are
            // unioned through another HashSet, so the priority has to be
            // re-established here too (#619).
            sort_reason_codes(&mut reason_codes);
            ineligible_workers.push(IneligibleWorkerInfo {
                worker_id: w_id,
                reason_codes,
            });
        }
    }

    eligible_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
    ineligible_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));

    let mut req_builds: Vec<String> = global_required_build_ids.into_iter().collect();
    req_builds.sort();

    Ok(Json(QueueEligibilityResponse {
        queue_name,
        pending_count: global_pending_count,
        oldest_pending_age_secs: global_oldest_pending_age_secs,
        required_build_ids: req_builds,
        eligible_workers,
        ineligible_workers,
        summary: EligibilitySummary { diagnosis },
        shards,
        shard_errors,
    }))
}

pub(super) async fn get_task_eligibility(
    Extension(api_state): Extension<HarvestApiState>,
    Path(task_id_str): Path<String>,
) -> Result<Json<TaskEligibilityResponse>, AutumnError> {
    let task_id = task_id_str
        .parse::<uuid::Uuid>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid task id '{task_id_str}'")))?;

    let pool = api_state.storage_pool().map_err(map_error)?;

    for (shard_id, shard_pool) in pool.iter_shards() {
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            continue;
        };
        let Ok(Some(t)) = harvest_task_queue::table
            .find(task_id)
            .select(autumn_harvest::models::TaskQueueItem::as_select())
            .first::<autumn_harvest::models::TaskQueueItem>(&mut conn)
            .await
            .optional()
        else {
            continue;
        };

        drop(conn);

        let Ok(res) =
            evaluate_eligibility_for_shard(&api_state, shard_id, &t.queue_name, Some(task_id))
                .await
        else {
            continue;
        };

        let mut eligible_workers = res.eligible_workers;
        let mut ineligible_workers = res.ineligible_workers;
        eligible_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        ineligible_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));

        return Ok(Json(TaskEligibilityResponse {
            task_id,
            queue_name: t.queue_name,
            pending_count: res.pending_count,
            oldest_pending_age_secs: res.oldest_pending_age_secs,
            required_build_id: t.required_build_id,
            assigned_shard: shard_id.as_i32(),
            concurrency_key: t.concurrency_key,
            eligible_workers,
            ineligible_workers,
            summary: res.summary,
        }));
    }

    Err(AutumnError::not_found_msg(format!(
        "task {task_id} not found"
    )))
}

#[cfg(test)]
mod eligibility_reason_tests {
    use super::{OperatorPauseHolds, task_intrinsic_impediment_reasons};
    use std::collections::{HashMap, HashSet};

    fn saturated(keys: &[&str]) -> HashSet<String> {
        keys.iter().map(|k| (*k).to_string()).collect()
    }

    fn phases(pairs: &[(&str, &'static str)]) -> HashMap<String, &'static str> {
        pairs.iter().map(|(n, s)| ((*n).to_string(), *s)).collect()
    }

    /// Issue #619: a queue held by an operator pause surfaces first as
    /// `queue_paused`. It must not suppress the other task-intrinsic
    /// impediments.
    #[test]
    fn queue_paused_is_reported_first_and_composes_with_other_reasons() {
        let saturated = std::collections::HashSet::new();
        let cb_phase = std::collections::HashMap::new();
        let queue_held = OperatorPauseHolds {
            queue: true,
            activity: false,
        };

        let only_pause = task_intrinsic_impediment_reasons(
            None, None, false, &saturated, false, &cb_phase, queue_held,
        );
        assert_eq!(only_pause, vec!["queue_paused".to_string()]);

        let with_concurrency = task_intrinsic_impediment_reasons(
            None, None, false, &saturated, true, &cb_phase, queue_held,
        );
        assert_eq!(
            with_concurrency,
            vec![
                "queue_paused".to_string(),
                "concurrency_saturated".to_string()
            ],
            "a pause is listed first but never hides a co-occurring impediment"
        );

        let unpaused = task_intrinsic_impediment_reasons(
            None,
            None,
            false,
            &saturated,
            false,
            &cb_phase,
            OperatorPauseHolds::default(),
        );
        assert!(unpaused.is_empty(), "an unpaused queue contributes nothing");
    }

    /// Issue #807: an activity held by an operator pause surfaces as
    /// `activity_paused` and leads the array, like its queue-level sibling. It
    /// never suppresses a co-occurring impediment.
    #[test]
    fn activity_paused_is_reported_first_and_composes_with_other_reasons() {
        let saturated = std::collections::HashSet::new();
        let cb_phase = std::collections::HashMap::new();
        let activity_held = OperatorPauseHolds {
            queue: false,
            activity: true,
        };

        let only_pause = task_intrinsic_impediment_reasons(
            Some("charge_card"),
            None,
            false,
            &saturated,
            false,
            &cb_phase,
            activity_held,
        );
        assert_eq!(only_pause, vec!["activity_paused".to_string()]);

        let with_concurrency = task_intrinsic_impediment_reasons(
            Some("charge_card"),
            None,
            false,
            &saturated,
            true,
            &cb_phase,
            activity_held,
        );
        assert_eq!(
            with_concurrency,
            vec![
                "activity_paused".to_string(),
                "concurrency_saturated".to_string()
            ],
            "a pause is listed first but never hides a co-occurring impediment"
        );

        let unpaused = task_intrinsic_impediment_reasons(
            Some("charge_card"),
            None,
            false,
            &saturated,
            false,
            &cb_phase,
            OperatorPauseHolds::default(),
        );
        assert!(
            unpaused.is_empty(),
            "an unpaused activity contributes nothing"
        );
    }

    /// A task held by BOTH pauses reports BOTH codes (issue #807).
    ///
    /// The two holds are independent. An operator can pause a queue and an
    /// activity type in one incident. So one code must never mask the other.
    /// Otherwise a resume of the reported hold leaves the task stuck, with no
    /// explanation on the endpoint built to give one.
    #[test]
    fn both_pauses_report_both_codes_ahead_of_other_impediments() {
        let reasons = task_intrinsic_impediment_reasons(
            Some("charge_card"),
            None,
            false,
            &HashSet::new(),
            true,
            &phases(&[("charge_card", "open")]),
            OperatorPauseHolds {
                queue: true,
                activity: true,
            },
        );
        assert_eq!(
            reasons,
            vec![
                "activity_paused".to_string(),
                "queue_paused".to_string(),
                "concurrency_saturated".to_string(),
                "circuit_open".to_string(),
            ],
            "both deliberate holds lead (alphabetically among themselves, so the \
             producer agrees with sort_reason_codes after the merges), and \
             neither suppresses a co-occurring impediment; got {reasons:?}"
        );
    }

    /// The explainer must key on `task_type` exactly as `queue::claim_task`'s
    /// gate does (issue #807).
    ///
    /// A **workflow** task can carry a non-NULL `activity_name`, because the
    /// engine stamps the `'mixed_signal_suspension'` sentinel there. The claim
    /// gate is scoped by `task_type = 'activity'` so that a pause never holds
    /// those. An explainer keyed on `activity_name` alone would report
    /// `activity_paused` on tasks that are not held at all.
    #[test]
    fn activity_pause_predicate_matches_the_claim_gate_scoping() {
        let held: HashSet<String> = ["charge_card", "mixed_signal_suspension"]
            .iter()
            .map(|s| (*s).to_string())
            .collect();

        assert!(super::task_is_activity_paused(
            "activity",
            Some("charge_card"),
            &held
        ));
        assert!(
            !super::task_is_activity_paused("workflow", Some("mixed_signal_suspension"), &held),
            "a workflow task carrying the sentinel is never held by the claim \
             gate, so it must never be reported as activity_paused"
        );
        assert!(!super::task_is_activity_paused("activity", None, &held));
        assert!(!super::task_is_activity_paused(
            "activity",
            Some("send_email"),
            &held
        ));
        assert!(!super::task_is_activity_paused(
            "activity",
            Some("charge_card"),
            &HashSet::new()
        ));
    }

    // AC1: a task deferred solely because its rate-limit bucket is exhausted
    // reports `rate_limit_exhausted` — never `concurrency_saturated`.
    #[test]
    fn rate_limit_only_reports_rate_limit_exhausted() {
        let reasons = task_intrinsic_impediment_reasons(
            Some("send_email"),
            Some("rl-key"),
            false,
            &saturated(&["rl-key"]),
            false,
            &HashMap::new(),
            OperatorPauseHolds::default(),
        );
        assert_eq!(reasons, vec!["rate_limit_exhausted".to_string()]);
    }

    // AC2: a genuinely concurrency-capped task reports `concurrency_saturated`
    // and nothing else.
    #[test]
    fn concurrency_only_reports_concurrency_saturated() {
        let reasons = task_intrinsic_impediment_reasons(
            Some("do_work"),
            None,
            false,
            &HashSet::new(),
            true,
            &HashMap::new(),
            OperatorPauseHolds::default(),
        );
        assert_eq!(reasons, vec!["concurrency_saturated".to_string()]);
    }

    // AC3: a task whose next activity is gated by an OPEN breaker reports
    // `circuit_open` (never an empty/unknown impediment set for that cause).
    #[test]
    fn open_circuit_reports_circuit_open() {
        let reasons = task_intrinsic_impediment_reasons(
            Some("charge_card"),
            None,
            true,
            &HashSet::new(),
            false,
            &phases(&[("charge_card", "open")]),
            OperatorPauseHolds::default(),
        );
        assert!(
            reasons.contains(&"circuit_open".to_string()),
            "expected circuit_open, got {reasons:?}"
        );
    }

    // AC4: a HALF-OPEN breaker (task is not the probe) reports
    // `circuit_half_open`.
    #[test]
    fn half_open_circuit_reports_circuit_half_open() {
        let reasons = task_intrinsic_impediment_reasons(
            Some("charge_card"),
            None,
            true,
            &HashSet::new(),
            false,
            &phases(&[("charge_card", "half_open")]),
            OperatorPauseHolds::default(),
        );
        assert!(
            reasons.contains(&"circuit_half_open".to_string()),
            "expected circuit_half_open, got {reasons:?}"
        );
    }

    // AC4: a CLOSED breaker contributes no reason.
    #[test]
    fn closed_circuit_contributes_no_reason() {
        let reasons = task_intrinsic_impediment_reasons(
            Some("charge_card"),
            None,
            true,
            &HashSet::new(),
            false,
            &phases(&[("charge_card", "closed")]),
            OperatorPauseHolds::default(),
        );
        assert!(reasons.is_empty(), "expected no reasons, got {reasons:?}");
    }

    // #369 suppression preserved: a CB activity with a saturated bucket reports
    // `circuit_open` and never a stale `rate_limit_exhausted`.
    #[test]
    fn cb_activity_suppresses_rate_limit_and_reports_circuit() {
        let reasons = task_intrinsic_impediment_reasons(
            Some("charge_card"),
            Some("rl-key"),
            true,
            &saturated(&["rl-key"]),
            false,
            &phases(&[("charge_card", "open")]),
            OperatorPauseHolds::default(),
        );
        assert!(
            reasons.contains(&"circuit_open".to_string()),
            "expected circuit_open, got {reasons:?}"
        );
        assert!(
            !reasons.contains(&"rate_limit_exhausted".to_string()),
            "rate-limit reason must be suppressed for a CB activity, got {reasons:?}"
        );
    }

    // AC5: multiple impediments list all applicable reason codes.
    #[test]
    fn concurrency_and_circuit_report_both() {
        let reasons = task_intrinsic_impediment_reasons(
            Some("charge_card"),
            None,
            true,
            &HashSet::new(),
            true,
            &phases(&[("charge_card", "open")]),
            OperatorPauseHolds::default(),
        );
        assert!(
            reasons.contains(&"concurrency_saturated".to_string()),
            "expected concurrency_saturated, got {reasons:?}"
        );
        assert!(
            reasons.contains(&"circuit_open".to_string()),
            "expected circuit_open, got {reasons:?}"
        );
    }

    // A non-saturated rate limit and no other impediment yields no reasons.
    #[test]
    fn no_impediment_yields_no_reasons() {
        let reasons = task_intrinsic_impediment_reasons(
            Some("send_email"),
            Some("rl-key"),
            false,
            &HashSet::new(),
            false,
            &HashMap::new(),
            OperatorPauseHolds::default(),
        );
        assert!(reasons.is_empty(), "expected no reasons, got {reasons:?}");
    }

    // Documented #369 boundary: a CB activity with a CLOSED breaker and an
    // exhausted rate-limit bucket shows NO claim-time impediment. A CB activity
    // is rate-limited at dispatch, not at claim. Its stall shows on the dispatch
    // side (`GET /admin/circuits/{activity}` and the token bucket), never in
    // this explainer.
    #[test]
    fn cb_activity_closed_breaker_with_exhausted_bucket_reports_nothing() {
        let reasons = task_intrinsic_impediment_reasons(
            Some("a"),
            Some("k"),
            true,
            &saturated(&["k"]),
            false,
            &phases(&[("a", "closed")]),
            OperatorPauseHolds::default(),
        );
        assert!(reasons.is_empty(), "expected no reasons, got {reasons:?}");
    }

    /// The `all_draining` diagnosis describes the WORKER fleet, so an operator's
    /// queue hold must not downgrade it (issue #619). Surfacing `queue_paused`
    /// on the worker-reason short-circuit would otherwise flip the diagnosis to
    /// the vaguer `no_eligible_workers` for an unrelated reason.
    #[test]
    fn draining_only_ignores_a_queue_pause_but_not_a_real_worker_reason() {
        let owned =
            |codes: &[&str]| -> Vec<String> { codes.iter().map(|c| (*c).to_string()).collect() };

        assert!(super::is_worker_draining_only(&owned(&["worker_draining"])));
        // The pause rides alongside without changing the fleet verdict, in
        // either order (`sort_reason_codes` puts it first).
        assert!(super::is_worker_draining_only(&owned(&[
            "queue_paused",
            "worker_draining"
        ])));

        // Issue #807: the activity-level hold is filtered for the same reason,
        // alone and alongside its queue-level sibling.
        assert!(super::is_worker_draining_only(&owned(&[
            "activity_paused",
            "worker_draining"
        ])));
        assert!(super::is_worker_draining_only(&owned(&[
            "activity_paused",
            "queue_paused",
            "worker_draining"
        ])));

        // A genuine second worker-level condition still disqualifies it.
        assert!(!super::is_worker_draining_only(&owned(&[
            "queue_paused",
            "worker_draining",
            "wrong_shard_assignment"
        ])));
        assert!(!super::is_worker_draining_only(&owned(&[
            "activity_paused",
            "worker_draining",
            "wrong_shard_assignment"
        ])));
        assert!(!super::is_worker_draining_only(&owned(&["worker_stopped"])));
        // A hold alone is not a draining fleet.
        assert!(!super::is_worker_draining_only(&owned(&["queue_paused"])));
        assert!(!super::is_worker_draining_only(&owned(&[
            "activity_paused"
        ])));
        assert!(!super::is_worker_draining_only(&[]));
    }
}
