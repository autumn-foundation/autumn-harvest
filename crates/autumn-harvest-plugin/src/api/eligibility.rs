//! Queue and task eligibility routes.

use super::db_access::{acquire_conn, db_conn_for_shard};
use super::errors::map_error;
use super::state::HarvestApiState;
use autumn_harvest::error::database_error;
use autumn_harvest::queue;
use autumn_harvest::schema::harvest_task_queue;
use autumn_harvest::time::sql::SqlTimestamp;
use autumn_harvest::types::ShardId;
use autumn_harvest::worker::HandlerRegistry;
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
use std::collections::{HashMap, HashSet};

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
/// [`task_intrinsic_impediment_reasons`] pushes the pause codes first. But *both* eligibility
/// merges collapse the per-task lists through a `HashSet`, which destroys insertion order, and then
/// re-sort. A plain `sort()` puts `concurrency_saturated` ahead of `queue_paused`, so the
/// documented priority never reached the response. Both merge sites call *this* function, so they
/// cannot drift.
pub fn sort_reason_codes(reason_codes: &mut [String]) {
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

/// The eligibility reason code for a task held by an operator activity pause, the per-activity-type
/// sibling of [`QUEUE_PAUSED_REASON_CODE`].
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

/// Whether an activity pause holds this task.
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
pub fn task_is_activity_paused(
    task_type: &str,
    activity_name: Option<&str>,
    paused_activities: &std::collections::HashSet<String>,
) -> bool {
    task_type == autumn_harvest::activity_pause::ACTIVITY_TASK_TYPE
        && activity_name.is_some_and(|name| paused_activities.contains(name))
}

/// Which operator holds apply to one task, for [`task_intrinsic_impediment_reasons`].
///
/// A struct, not more positional `bool`s. The helper already takes two (`has_cb`,
/// `concurrency_saturated`). More bare booleans in a row invite a silent transposition that no type
/// check catches. The struct also keeps the argument count at the clippy `too_many_arguments`
/// threshold, with no `allow`.
#[derive(Debug, Clone, Copy, Default)]
pub struct OperatorPauseHolds {
    /// The task's queue is held by an operator queue pause.
    pub queue: bool,
    /// The task's activity type is held by an operator activity pause.
    pub activity: bool,
}

/// Whether a worker's only *worker-level* impediment is that it is draining.
///
/// The [`OPERATOR_PAUSE_REASON_CODES`] are filtered out because they describe the WORK, not the
/// worker. The `all_draining` diagnosis is about fleet state. It stays true when an operator also
/// holds the queue or one of its activity types. So a pause never silently downgrades the
/// diagnosis. The independent facts surface on their own channels: the diagnosis and the worker's
/// `reason_codes`.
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

/// Compute the reason codes that depend only on the task and shared runtime state, not on a worker.
///
/// These impediments block *every* worker equally. They are a saturated per-key concurrency cap, an
/// exhausted rate-limit bucket, and an OPEN or HALF-OPEN circuit breaker on the next activity. The
/// caller computes the worker-specific reasons (`build_incompatible`,
/// `sticky_owned_by_other_worker`, `unsatisfied_requirement:*`) and appends them, which keeps the
/// multi-reason behaviour.
///
/// Rate-limit suppression: an activity with a circuit breaker (`has_cb`) is rate-limited at
/// dispatch, not at claim. So a stale `rate_limit_exhausted` reason never surfaces for it. Its
/// impediment is the circuit reason.
///
/// Operator pauses: a held queue reports `queue_paused` and a held activity type reports
/// `activity_paused`. They come first, because they are the *operator's own deliberate action*. A
/// triaging operator should see them first. Both are reported when both apply. A pause reorders the
/// array and never suppresses a co-occurring impediment.
pub fn task_intrinsic_impediment_reasons(
    activity_name: Option<&str>,
    rate_limit_key: Option<&str>,
    has_cb: bool,
    saturated_rate_limits: &std::collections::HashSet<String>,
    concurrency_saturated: bool,
    cb_phase: &std::collections::HashMap<String, &'static str>,
    pauses: OperatorPauseHolds,
) -> Vec<String> {
    let mut reasons = Vec::new();

    // An operator pause blocks every worker equally. Without these codes, the explainer would
    // report an EMPTY reason set for a held task. That is a false "no impediment" during the
    // idle-worker triage this endpoint exists for.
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

    // CB activities are rate-limited at dispatch, not at claim. So a saturated bucket never
    // surfaces here for them. The circuit reason below is the accurate impediment.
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

/// One pending task, as the eligibility rule reads it.
///
/// Each backend loads its own rows into this shape. Then [`assess_shard`]
/// gives the same answer for the same facts on both backends.
#[derive(Debug, Clone, Default)]
pub struct EligibilityTask {
    /// `activity` or `workflow`.
    pub task_type: String,
    /// The activity type, or the workflow sentinel of a workflow task.
    pub activity_name: Option<String>,
    /// The queue of the task.
    pub queue_name: String,
    /// The build that must run the task. `None` lets each build run it.
    pub required_build_id: Option<String>,
    /// The sticky worker and the end of its hold.
    pub sticky: Option<(String, jiff::Timestamp)>,
    /// The concurrency key and its cap.
    pub concurrency_cap: Option<(String, i32)>,
    /// The rate limit key.
    pub rate_limit_key: Option<String>,
    /// The parsed label requirements of an activity task.
    pub requirements: Option<Vec<autumn_harvest::eligibility::Requirement>>,
}

/// One online worker, as the eligibility rule reads it.
#[derive(Debug, Clone)]
pub struct EligibilityWorker<'a> {
    /// The registry row of the worker. Its health is `Healthy`.
    pub row: &'a autumn_harvest::workers::WorkerRow,
    /// Whether the worker covers the shard of the facts.
    pub covers_shard: bool,
    /// Whether the worker claims each queue, also a queue that its row
    /// does not list. A SQLite driver with no queue list does. A Postgres
    /// worker never does.
    pub serves_every_queue: bool,
    /// The activity types that the worker can run. `None` counts for each
    /// type: a Postgres row, or a SQLite row of an older build.
    pub activities: Option<&'a std::collections::BTreeSet<String>>,
}

/// The reason code for a task whose activity type the worker does not
/// register. The worker claims only the types that it registers.
const HANDLER_NOT_REGISTERED_REASON_CODE: &str = "handler_not_registered";

/// The facts of one shard that [`assess_shard`] reads.
#[derive(Debug)]
pub struct ShardFacts<'a> {
    /// The queue of the report.
    pub queue_name: &'a str,
    /// The time of the read.
    pub now: jiff::Timestamp,
    /// The claimable count of the queue, or of the one task.
    pub pending_count: i64,
    /// The age of the oldest claimable task, in seconds.
    pub oldest_pending_age_secs: Option<i64>,
    /// The builds that the `PENDING` tasks require, in first-seen order.
    pub required_build_ids: Vec<String>,
    /// The `PENDING` tasks that are due now.
    pub pending: Vec<EligibilityTask>,
    /// The online workers.
    pub workers: Vec<EligibilityWorker<'a>>,
    /// The build compatibility declarations of the shard.
    pub compat: &'a autumn_harvest::build_routing::BuildCompatibilitySet,
    /// The `RUNNING` count of each concurrency key and task type.
    pub running: HashMap<(String, String), i64>,
    /// The rate limit keys with less than one token.
    pub saturated_rate_limits: HashSet<String>,
    /// The activity types with a circuit breaker.
    pub cb_activities: Vec<String>,
    /// The phase of each breaker, by activity type.
    pub cb_phase: HashMap<String, &'static str>,
    /// The queues that an operator paused.
    pub paused_queues: HashSet<String>,
    /// The activity types that an operator paused.
    pub paused_activities: HashSet<String>,
}

/// The worker reasons that do not depend on a task.
fn worker_level_reasons(worker: &EligibilityWorker<'_>, queue_name: &str) -> Vec<String> {
    let mut reasons = Vec::new();
    let subscribed = worker.serves_every_queue
        || worker.row.worker.queues.as_array().is_some_and(|queues| {
            queues
                .iter()
                .any(|value| value.as_str() == Some(queue_name))
        });
    if !subscribed {
        reasons.push("wrong_queue_subscription".to_string());
    }
    if !worker.covers_shard {
        reasons.push("wrong_shard_assignment".to_string());
    }
    match worker.row.worker.status.as_str() {
        "Draining" => reasons.push("worker_draining".to_string()),
        "Stopped" => reasons.push("worker_stopped".to_string()),
        _ => {}
    }
    reasons
}

/// The reasons that keep `worker` from `task`. Empty means eligible.
fn task_reasons(
    facts: &ShardFacts<'_>,
    worker: &EligibilityWorker<'_>,
    task: &EligibilityTask,
) -> Vec<String> {
    let row = &worker.row.worker;
    let mut reasons = Vec::new();
    if !facts
        .compat
        .is_eligible(&row.build_id, task.required_build_id.as_deref())
    {
        reasons.push("build_incompatible".to_string());
    }
    if let (Some(registered), Some(name)) = (worker.activities, task.activity_name.as_deref())
        && task.task_type == autumn_harvest::activity_pause::ACTIVITY_TASK_TYPE
        && !registered.contains(name)
    {
        reasons.push(HANDLER_NOT_REGISTERED_REASON_CODE.to_string());
    }
    if let Some((sticky_worker, sticky_until)) = &task.sticky
        && *sticky_until > facts.now
        && row.worker_id != *sticky_worker
    {
        reasons.push("sticky_owned_by_other_worker".to_string());
    }
    // Task-intrinsic impediments block every worker equally.
    let concurrency_saturated = task.concurrency_cap.as_ref().is_some_and(|(key, cap)| {
        let running = facts
            .running
            .get(&(key.clone(), task.task_type.clone()))
            .copied()
            .unwrap_or(0);
        running >= i64::from(*cap)
    });
    let has_cb = task
        .activity_name
        .as_ref()
        .is_some_and(|name| facts.cb_activities.contains(name));
    reasons.extend(task_intrinsic_impediment_reasons(
        task.activity_name.as_deref(),
        task.rate_limit_key.as_deref(),
        has_cb,
        &facts.saturated_rate_limits,
        concurrency_saturated,
        &facts.cb_phase,
        OperatorPauseHolds {
            queue: facts.paused_queues.contains(&task.queue_name),
            activity: task_is_activity_paused(
                &task.task_type,
                task.activity_name.as_deref(),
                &facts.paused_activities,
            ),
        },
    ));
    if let Some(requirements) = &task.requirements {
        let labels = autumn_harvest::payload_codec::string_valued_labels(&row.labels);
        for requirement in requirements {
            match requirement {
                autumn_harvest::eligibility::Requirement::Exact { key, value } => {
                    if labels.get(key) != Some(value) {
                        reasons.push(format!("unsatisfied_requirement:{key}={value}"));
                    }
                }
                autumn_harvest::eligibility::Requirement::In { key, values } => {
                    if !labels.get(key).is_some_and(|value| values.contains(value)) {
                        reasons.push(format!(
                            "unsatisfied_requirement:{key} in [{}]",
                            values.join(", ")
                        ));
                    }
                }
            }
        }
    }
    reasons
}

/// The diagnosis of one shard from its worker lists.
fn diagnosis_of(eligible: &[EligibleWorkerInfo], ineligible: &[IneligibleWorkerInfo]) -> String {
    if eligible.is_empty() && ineligible.is_empty() {
        return "no_online_workers".to_string();
    }
    if eligible.is_empty()
        && ineligible
            .iter()
            .all(|w| is_worker_draining_only(&w.reason_codes))
    {
        return "all_draining".to_string();
    }
    if eligible.is_empty() {
        return "no_eligible_workers".to_string();
    }
    let non_draining: Vec<_> = eligible.iter().filter(|w| w.status != "Draining").collect();
    if !non_draining.is_empty()
        && non_draining
            .iter()
            .all(|w| w.in_flight_count >= w.max_concurrency)
    {
        return "all_capacity_full".to_string();
    }
    "healthy".to_string()
}

/// The eligibility answer of one shard. Both backends call it, so they
/// cannot drift on a reason code or a diagnosis.
pub fn assess_shard(facts: ShardFacts<'_>) -> ShardEligibilityResponse {
    let queue_is_paused = facts.paused_queues.contains(facts.queue_name);
    // The worker short circuit has no task context. Its form of "this task
    // is held" is "the backlog holds a held task".
    let any_pending_task_activity_paused = facts.pending.iter().any(|t| {
        task_is_activity_paused(
            &t.task_type,
            t.activity_name.as_deref(),
            &facts.paused_activities,
        )
    });
    let mut eligible_workers = Vec::new();
    let mut ineligible_workers = Vec::new();
    for worker in &facts.workers {
        let row = &worker.row.worker;
        let info = EligibleWorkerInfo {
            worker_id: row.worker_id.clone(),
            build_id: row.build_id.clone(),
            deployment_name: row.deployment_name.clone(),
            shard_assignments: row
                .shard_assignments
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_i64().and_then(|n| i32::try_from(n).ok()))
                        .collect()
                })
                .unwrap_or_default(),
            status: row.status.clone(),
            in_flight_count: row.in_flight_count,
            max_concurrency: row.max_concurrency,
        };
        let mut worker_reasons = worker_level_reasons(worker, facts.queue_name);
        if !worker_reasons.is_empty() {
            // A pause blocks every worker equally, so this path reports it
            // too. Else a fleet that is all drained or off the queue never
            // shows the hold of the operator.
            if queue_is_paused {
                worker_reasons.push(QUEUE_PAUSED_REASON_CODE.to_string());
            }
            if any_pending_task_activity_paused {
                worker_reasons.push(ACTIVITY_PAUSED_REASON_CODE.to_string());
            }
            sort_reason_codes(&mut worker_reasons);
            ineligible_workers.push(IneligibleWorkerInfo {
                worker_id: info.worker_id,
                reason_codes: worker_reasons,
            });
            continue;
        }
        if facts.pending.is_empty() {
            eligible_workers.push(info);
            continue;
        }
        let mut merged = HashSet::new();
        let mut eligible_for_any = false;
        for task in &facts.pending {
            let reasons = task_reasons(&facts, worker, task);
            if reasons.is_empty() {
                eligible_for_any = true;
                break;
            }
            merged.extend(reasons);
        }
        if eligible_for_any {
            eligible_workers.push(info);
        } else {
            let mut reason_codes: Vec<String> = merged.into_iter().collect();
            sort_reason_codes(&mut reason_codes);
            if reason_codes.is_empty() {
                reason_codes.push("unknown".to_string());
            }
            ineligible_workers.push(IneligibleWorkerInfo {
                worker_id: info.worker_id,
                reason_codes,
            });
        }
    }
    let diagnosis = diagnosis_of(&eligible_workers, &ineligible_workers);
    ShardEligibilityResponse {
        pending_count: facts.pending_count,
        oldest_pending_age_secs: facts.oldest_pending_age_secs,
        required_build_ids: facts.required_build_ids,
        eligible_workers,
        ineligible_workers,
        summary: EligibilitySummary { diagnosis },
    }
}

/// The rank of a diagnosis. A higher rank is worse.
fn diagnosis_rank(diagnosis: &str) -> u8 {
    match diagnosis {
        "no_online_workers" => 4,
        "no_eligible_workers" => 3,
        "all_draining" => 2,
        "all_capacity_full" => 1,
        _ => 0,
    }
}

/// The queue answer from the answer of each shard. Both backends call it.
///
/// The worst diagnosis of the shards with pending work wins. With no
/// pending work, the worst diagnosis of all shards wins.
///
/// # Errors
///
/// Returns a `503` when no shard answered.
pub fn merge_shards(
    queue_name: String,
    shards: std::collections::BTreeMap<String, ShardEligibilityResponse>,
    mut shard_errors: Vec<EligibilityShardError>,
) -> Result<QueueEligibilityResponse, AutumnError> {
    if shards.is_empty() && !shard_errors.is_empty() {
        let first_err = shard_errors.remove(0);
        return Err(AutumnError::service_unavailable_msg(format!(
            "failed to inspect any shard. First error on shard {}: {}",
            first_err.shard_id, first_err.error
        )));
    }
    let global_pending_count: i64 = shards.values().map(|res| res.pending_count).sum();
    let global_oldest_pending_age_secs = shards
        .values()
        .filter_map(|res| res.oldest_pending_age_secs)
        .max();
    let mut req_builds: Vec<String> = shards
        .values()
        .flat_map(|res| res.required_build_ids.iter().cloned())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    req_builds.sort();

    let with_pending: Vec<_> = shards
        .values()
        .filter(|res| res.pending_count > 0)
        .collect();
    let target_shards = if with_pending.is_empty() {
        shards.values().collect::<Vec<_>>()
    } else {
        with_pending
    };
    let mut worst_rank = 0;
    let mut diagnosis = "healthy".to_string();
    for res in &target_shards {
        let rank = diagnosis_rank(&res.summary.diagnosis);
        if rank > worst_rank {
            worst_rank = rank;
            diagnosis.clone_from(&res.summary.diagnosis);
        }
    }

    let mut shard_eligible = HashMap::new();
    let mut shard_ineligible: HashMap<String, HashSet<String>> = HashMap::new();
    let mut online_worker_ids = HashSet::new();
    for res in target_shards
        .into_iter()
        .filter(|res| diagnosis_rank(&res.summary.diagnosis) == worst_rank)
    {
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
                .or_default()
                .extend(w.reason_codes.iter().cloned());
            online_worker_ids.insert(w.worker_id.clone());
        }
    }

    let mut eligible_workers = Vec::new();
    let mut ineligible_workers = Vec::new();
    for w_id in online_worker_ids {
        if let Some(info) = shard_eligible.get(&w_id) {
            eligible_workers.push(info.clone());
        } else if let Some(reasons) = shard_ineligible.get(&w_id) {
            let mut reason_codes: Vec<String> = reasons.iter().cloned().collect();
            // The union goes through a set, so the order comes back here.
            sort_reason_codes(&mut reason_codes);
            ineligible_workers.push(IneligibleWorkerInfo {
                worker_id: w_id,
                reason_codes,
            });
        }
    }
    eligible_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
    ineligible_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));

    Ok(QueueEligibilityResponse {
        queue_name,
        pending_count: global_pending_count,
        oldest_pending_age_secs: global_oldest_pending_age_secs,
        required_build_ids: req_builds,
        eligible_workers,
        ineligible_workers,
        summary: EligibilitySummary { diagnosis },
        shards,
        shard_errors,
    })
}

/// The parsed label requirements of a Postgres task row. A task row keeps
/// them, or the registry gives the `requires` string of its activity.
fn task_requirements(
    task: &autumn_harvest::models::TaskQueueItem,
    registry: Option<&HandlerRegistry>,
) -> Option<Vec<autumn_harvest::eligibility::Requirement>> {
    if task.task_type != "activity" {
        return None;
    }
    task.required_capabilities.as_ref().map_or_else(
        || {
            let activity = registry?.activities.get(task.activity_name.as_ref()?)?;
            autumn_harvest::eligibility::parse_requirements(activity.requires?).ok()
        },
        |value| {
            serde_json::from_value::<Vec<autumn_harvest::eligibility::Requirement>>(value.clone())
                .ok()
        },
    )
}

/// One Postgres task row in the shape of [`assess_shard`].
fn eligibility_task(
    task: &autumn_harvest::models::TaskQueueItem,
    registry: Option<&HandlerRegistry>,
) -> EligibilityTask {
    EligibilityTask {
        task_type: task.task_type.clone(),
        activity_name: task.activity_name.clone(),
        queue_name: task.queue_name.clone(),
        required_build_id: task.required_build_id.clone(),
        sticky: task.sticky_worker_id.clone().zip(task.sticky_until),
        concurrency_cap: task.concurrency_key.clone().zip(task.concurrency_cap),
        rate_limit_key: task.rate_limit_key.clone(),
        requirements: task_requirements(task, registry),
    }
}

/// The circuit breaker facts of the runtime: the tracked activity types
/// and the phase of each breaker.
///
/// `list()` prunes the failure window of each breaker and reads its phase.
/// It never moves a phase, because only a dispatch does that. So this read
/// is safe for a diagnostic route.
fn breaker_facts(
    registry: Option<&HandlerRegistry>,
) -> (Vec<String>, HashMap<String, &'static str>) {
    registry.map_or_else(Default::default, |registry| {
        let breakers = registry.circuit_breakers();
        let phases = breakers
            .list(std::time::Instant::now())
            .into_iter()
            .map(|snap| (snap.activity_name, snap.state))
            .collect();
        (breakers.tracked_activity_names().to_vec(), phases)
    })
}

#[allow(clippy::too_many_lines)]
async fn evaluate_eligibility_for_shard(
    api_state: &HarvestApiState,
    shard_id: ShardId,
    queue_name: &str,
    target_task_id: Option<uuid::Uuid>,
) -> Result<ShardEligibilityResponse, AutumnError> {
    let mut conn = db_conn_for_shard(api_state, shard_id).await?;
    let now = jiff::Timestamp::now();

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
            .filter(harvest_task_queue::scheduled_at.le(now.to_diesel()))
            .filter(
                harvest_task_queue::schedule_to_close_at
                    .is_null()
                    .or(harvest_task_queue::schedule_to_close_at.gt(now.to_diesel())),
            )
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
    let claimable = |t: &autumn_harvest::models::TaskQueueItem| {
        t.state == "PENDING"
            && t.scheduled_at <= now
            && t.schedule_to_close_at.is_none_or(|at| at > now)
    };

    let (pending_count, oldest_pending_age_secs) = if target_task_id.is_some() {
        let first = tasks.first().filter(|t| claimable(t));
        (
            i64::from(first.is_some()),
            first.map(|t| now.duration_since(t.scheduled_at).as_secs()),
        )
    } else {
        let count: i64 = harvest_task_queue::table
            .filter(harvest_task_queue::queue_name.eq(queue_name))
            .filter(harvest_task_queue::state.eq("PENDING"))
            .filter(harvest_task_queue::scheduled_at.le(now.to_diesel()))
            .filter(
                harvest_task_queue::schedule_to_close_at
                    .is_null()
                    .or(harvest_task_queue::schedule_to_close_at.gt(now.to_diesel())),
            )
            .count()
            .get_result(&mut conn)
            .await
            .map_err(database_error)?;
        let oldest_scheduled: Option<jiff::Timestamp> = harvest_task_queue::table
            .filter(harvest_task_queue::queue_name.eq(queue_name))
            .filter(harvest_task_queue::state.eq("PENDING"))
            .filter(harvest_task_queue::scheduled_at.le(now.to_diesel()))
            .filter(
                harvest_task_queue::schedule_to_close_at
                    .is_null()
                    .or(harvest_task_queue::schedule_to_close_at.gt(now.to_diesel())),
            )
            .select(harvest_task_queue::scheduled_at)
            .order(harvest_task_queue::scheduled_at.asc())
            .first::<SqlTimestamp>(&mut conn)
            .await
            .optional()
            .map_err(database_error)?
            .map(SqlTimestamp::to_jiff);
        (
            count,
            oldest_scheduled.map(|ts| now.duration_since(ts).as_secs()),
        )
    };

    let mut required_build_ids = Vec::new();
    for t in tasks.iter().filter(|t| t.state == "PENDING") {
        if let Some(ref bid) = t.required_build_id
            && !required_build_ids.contains(bid)
        {
            required_build_ids.push(bid.clone());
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

    let compat_set = autumn_harvest::build_routing::load_compat_set(&mut conn)
        .await
        .map_err(map_error)?;

    let mut keys_to_check = Vec::new();
    for t in tasks.iter().filter(|t| t.state == "PENDING") {
        if let Some(ref k) = t.concurrency_key
            && !keys_to_check.contains(k)
        {
            keys_to_check.push(k.clone());
        }
    }

    let mut running = HashMap::new();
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
            running.insert((r.key, r.task_type), r.running_count);
        }
    }

    let registry = api_state.runtime().map(|r| r.registry().clone()).ok();
    let (cb_activities, cb_phase) = breaker_facts(registry.as_deref());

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

        // The claim gate, the dispatch debit and the refund use this same
        // SQL expression. So this read cannot drift from what `claim_task`
        // enforces, also when an override ends between two writes.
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

    // A failed read of a pause propagates. This route answers "why is
    // nothing claimed?", and a swallowed error would answer "nothing holds
    // this queue" with confidence.
    let paused_queues: HashSet<String> = autumn_harvest::queue_pause::paused_queue_names(&mut conn)
        .await
        .map_err(map_error)?
        .into_iter()
        .collect();
    // An activity pause holds its type on each queue of the shard, as the
    // `paused_activities` CTE of `queue::claim_task` reads it.
    let paused_activities: HashSet<String> =
        autumn_harvest::activity_pause::paused_activity_names(&mut conn)
            .await
            .map_err(map_error)?
            .into_iter()
            .collect();

    let pending = tasks
        .iter()
        .filter(|t| claimable(t))
        .map(|t| eligibility_task(t, registry.as_deref()))
        .collect();
    // The canonical predicate reads the raw value. An empty array is the
    // legacy shape and covers the shard of the row. A malformed value
    // covers nothing.
    let workers = workers
        .iter()
        .filter(|w| w.health == autumn_harvest::workers::WorkerHealth::Healthy)
        .map(|row| EligibilityWorker {
            row,
            covers_shard: autumn_harvest::workers::shard_assignments_cover(
                &row.worker.shard_assignments,
                shard_id.as_i32(),
            ),
            // The Postgres registry lists each queue and stores no handler
            // set. Each worker claims its listed queues, and the claim does
            // not filter by handler.
            serves_every_queue: false,
            activities: None,
        })
        .collect();

    Ok(assess_shard(ShardFacts {
        queue_name,
        now,
        pending_count,
        oldest_pending_age_secs,
        required_build_ids,
        pending,
        workers,
        compat: &compat_set,
        running,
        saturated_rate_limits,
        cb_activities,
        cb_phase,
        paused_queues,
        paused_activities,
    }))
}

pub(super) async fn get_queue_eligibility(
    Extension(api_state): Extension<HarvestApiState>,
    Path(queue_name): Path<String>,
) -> Result<Json<QueueEligibilityResponse>, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut shards = std::collections::BTreeMap::new();
    let mut shard_errors = Vec::new();
    for (shard_id, _shard_pool) in pool.iter_shards() {
        match evaluate_eligibility_for_shard(&api_state, shard_id, &queue_name, None).await {
            Ok(res) => {
                shards.insert(shard_id.as_i32().to_string(), res);
            }
            Err(e) => shard_errors.push(EligibilityShardError {
                shard_id: shard_id.as_i32(),
                error: e.to_string(),
            }),
        }
    }
    merge_shards(queue_name, shards, shard_errors).map(Json)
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

    /// A queue held by an operator pause surfaces first as `queue_paused`. It must not suppress the
    /// other task-intrinsic impediments.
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

    /// An activity held by an operator pause surfaces as `activity_paused` and leads the array,
    /// like its queue-level sibling. It never suppresses a co-occurring impediment.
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

    /// A task held by BOTH pauses reports BOTH codes.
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

    /// The explainer must key on `task_type` exactly as `queue::claim_task`'s gate does.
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

    // A task deferred solely because its rate-limit bucket is exhausted reports
    // `rate_limit_exhausted` — never `concurrency_saturated`.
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

    // A genuinely concurrency-capped task reports `concurrency_saturated` and nothing else.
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

    // A task whose next activity is gated by an OPEN breaker reports `circuit_open` (never an
    // empty/unknown impediment set for that cause).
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

    // A HALF-OPEN breaker (task is not the probe) reports `circuit_half_open`.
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

    // A CLOSED breaker contributes no reason.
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

    // Rate-limit suppression holds: a CB activity with a saturated bucket reports `circuit_open`
    // and never a stale `rate_limit_exhausted`.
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

    // Multiple impediments list all applicable reason codes.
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

    // Documented boundary: a CB activity with a CLOSED breaker and an exhausted rate-limit bucket
    // shows NO claim-time impediment. A CB activity is rate-limited at dispatch, not at claim. Its
    // stall shows on the dispatch side (`GET /admin/circuits/{activity}` and the token bucket),
    // never in this explainer.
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

    /// The `all_draining` diagnosis describes the WORKER fleet, so an operator's queue hold must
    /// not downgrade it. Surfacing `queue_paused` on the worker-reason short-circuit would
    /// otherwise flip the diagnosis to the vaguer `no_eligible_workers` for an unrelated reason.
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

        // The activity-level hold is filtered for the same reason, alone and alongside its
        // queue-level sibling.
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
