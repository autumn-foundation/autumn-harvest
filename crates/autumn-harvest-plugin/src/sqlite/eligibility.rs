//! The queue and task eligibility routes on SQLite.
//!
//! - `GET /admin/queues/{queue_name}/eligibility`
//! - `GET /admin/tasks/{id}/eligibility`
//!
//! Both need harvest admin, as on Postgres. Each Harvest file is one shard,
//! as [`super::fanout`] names it. The route reads the facts of each file,
//! the worker registry on the control database and the breakers of the
//! driver. Then it calls the rule of the
//! Postgres route, so both backends give one reason code for one fact.
//!
//! - A registry row is online when its heartbeat is fresh. It covers a
//!   file as the queue coverage report decides it. In a slot fleet, each
//!   row covers each slot.
//! - A row that claims each queue (`every_queue`) serves each queue, also
//!   a queue that the row does not list.
//! - A row with a handler set serves only the activity types in it. It
//!   reports `handler_not_registered` for a task of another type. A row of
//!   an older build has no handler set and serves each type.
//! - A task that the driver handed to the task market is pending while it
//!   waits in the market, as the coverage report counts it.
//! - A task of this backend is always an activity task. The backend has no
//!   sticky worker, so no row reports `sticky_owned_by_other_worker`.
//! - The registry lives on the control database. With no control
//!   database, no file can answer, and the queue route is a `503`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use autumn_harvest::build_routing::BuildCompatibilitySet;
use autumn_harvest::workers::WorkerHealth;
use autumn_harvest_sqlite::{EligibilityFacts, EligibilityTaskRow};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, State};
use axum::middleware;
use axum::routing::get;
use axum::{Json, Router};
use jiff::Timestamp;
use serde_json::Value;

use super::api::ApiState;
use super::fanout::ShardFile;
use super::forwarded::ReadCircuits;
use super::market::claim_state::{self, ClaimStates};
use super::shards::Fleet;
use super::workers::OwnedRow;
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::{
    EligibilityShardError, EligibilityTask, EligibilityWorker, HarvestApiState,
    QueueEligibilityResponse, ShardEligibilityResponse, ShardFacts, TaskEligibilityResponse,
    assess_shard, merge_shards,
};

/// The two routes. See the module docs for the admin gate.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/admin/queues/{queue_name}/eligibility",
            get(queue_eligibility).route_layer(admin.clone()),
        )
        .route(
            "/admin/tasks/{id}/eligibility",
            get(task_eligibility).route_layer(admin),
        )
}

/// The registry facts that each file reads.
struct Registry {
    rows: Result<Vec<OwnedRow>, String>,
    fleet: Fleet,
    slot_fleet: bool,
}

impl Registry {
    async fn of(state: &ApiState) -> Self {
        let rows = match state.workers.get() {
            Some(workers) => workers.health_rows(state).await,
            None => Err("the Harvest SQLite worker registry is not running yet".to_owned()),
        };
        Self {
            rows,
            fleet: Fleet::of(state),
            slot_fleet: super::fanout::slot_mode(state),
        }
    }
}

/// The breaker facts of the driver of `file`: the activity types with a
/// breaker, and the phase of each one.
async fn breakers_of(
    file: &HarvestSqlite,
) -> Result<(Vec<String>, HashMap<String, &'static str>), HarvestSqliteError> {
    let snapshots = file.forward(ReadCircuits { activity: None }).await?;
    let mut names = Vec::new();
    let mut phases = HashMap::new();
    for snapshot in &snapshots {
        let Some(name) = snapshot.get("activity_name").and_then(Value::as_str) else {
            continue;
        };
        names.push(name.to_owned());
        let phase = match snapshot.get("state").and_then(Value::as_str) {
            Some("open") => "open",
            Some("half_open") => "half_open",
            _ => "closed",
        };
        phases.insert(name.to_owned(), phase);
    }
    Ok((names, phases))
}

/// One task row in the shape of the shared rule.
fn eligibility_task(task: &EligibilityTaskRow) -> EligibilityTask {
    EligibilityTask {
        task_type: autumn_harvest::activity_pause::ACTIVITY_TASK_TYPE.to_owned(),
        activity_name: Some(task.name.clone()),
        queue_name: task.queue.clone(),
        required_build_id: task.required_build_id.clone(),
        sticky: None,
        concurrency_cap: task
            .concurrency_cap
            .as_ref()
            .map(|(key, cap)| (key.clone(), i32::try_from(*cap).unwrap_or(i32::MAX))),
        rate_limit_key: task.rate_limit_key.clone(),
        requirements: task
            .required_capabilities
            .as_deref()
            .and_then(|raw| autumn_harvest::eligibility::parse_requirements(raw).ok()),
    }
}

/// The facts of one file, with each remote task that waits moved into the
/// pending tasks.
#[derive(Default)]
struct FileFacts {
    facts: EligibilityFacts,
    breakers: (Vec<String>, HashMap<String, &'static str>),
}

/// Read the facts of `file`. `read` picks the queue read or the task read.
async fn read_file<F>(
    state: &ApiState,
    file: &HarvestSqlite,
    read: F,
) -> Result<Option<FileFacts>, String>
where
    F: FnOnce(
            &autumn_harvest_sqlite::SqliteReader,
        ) -> Result<Option<EligibilityFacts>, autumn_harvest_sqlite::SqliteError>
        + Send
        + 'static,
{
    let Some(mut facts) = file.read(read).await.map_err(|error| error.to_string())? else {
        return Ok(None);
    };
    let key = claim_state::key_of(file);
    let remote = std::mem::take(&mut facts.remote);
    let backlog = std::mem::take(&mut facts.remote_backlog);
    if !remote.is_empty() || !backlog.is_empty() {
        let states = match state.workers.get() {
            Some(workers) => {
                let threshold = state.flags.worker_stale_threshold();
                ClaimStates::of_files(workers, &BTreeSet::from([key.clone()]), threshold).await?
            }
            None => ClaimStates::default(),
        };
        // The backlog has every due remote task, so the count and the
        // oldest due time do not stop at the sample limit.
        for (task, run_at) in &backlog {
            if states.of_task(&key, task).waits() {
                facts.pending_count += 1;
                facts.oldest_pending_at = Some(
                    facts
                        .oldest_pending_at
                        .map_or(*run_at, |at| at.min(*run_at)),
                );
            }
        }
        for task in remote {
            if states.of_task(&key, &task.key).waits() {
                facts.tasks.push(EligibilityTaskRow {
                    state: "PENDING".to_owned(),
                    ..task
                });
            } else {
                facts.tasks.push(task);
            }
        }
    }
    let breakers = breakers_of(file).await.map_err(|error| error.to_string())?;
    Ok(Some(FileFacts { facts, breakers }))
}

/// The answer of one file. `single` marks a task read: it counts the one
/// task, as the Postgres task route does.
fn assess_file(
    registry: &Registry,
    shard_id: i32,
    queue_name: &str,
    file: FileFacts,
    single: bool,
) -> Result<ShardEligibilityResponse, String> {
    let rows = registry.rows.as_ref().map_err(Clone::clone)?;
    let now = Timestamp::now();
    let FileFacts { facts, breakers } = file;
    let pending_rows: Vec<&EligibilityTaskRow> = facts
        .tasks
        .iter()
        .filter(|task| task.state == "PENDING" && task.due(now))
        .collect();
    let (pending_count, oldest) = if single {
        let first = pending_rows.first();
        (i64::from(first.is_some()), first.map(|task| task.run_at))
    } else {
        (facts.pending_count, facts.oldest_pending_at)
    };
    let mut required_build_ids = Vec::new();
    for task in facts.tasks.iter().filter(|task| task.state == "PENDING") {
        if let Some(build) = &task.required_build_id
            && !required_build_ids.contains(build)
        {
            required_build_ids.push(build.clone());
        }
    }
    let mut compat = BuildCompatibilitySet::new();
    for (worker_build, run_build) in &facts.compat {
        compat.add_declaration(worker_build, run_build);
    }
    let workers = rows
        .iter()
        .filter(|row| row.row.health == WorkerHealth::Healthy)
        .map(|row| EligibilityWorker {
            row: &row.row,
            covers_shard: registry.slot_fleet || registry.fleet.covers(row, shard_id),
            serves_every_queue: row.every_queue,
            activities: row.handlers.as_ref().map(|handlers| &handlers.activities),
        })
        .collect();
    let (cb_activities, cb_phase) = breakers;
    Ok(assess_shard(ShardFacts {
        queue_name,
        now,
        pending_count,
        oldest_pending_age_secs: oldest.map(|at| now.duration_since(at).as_secs()),
        required_build_ids,
        pending: pending_rows.into_iter().map(eligibility_task).collect(),
        workers,
        compat: &compat,
        running: facts
            .running
            .into_iter()
            .map(|(key, count)| {
                let task_type = autumn_harvest::activity_pause::ACTIVITY_TASK_TYPE.to_owned();
                ((key, task_type), count)
            })
            .collect(),
        saturated_rate_limits: facts.saturated_rate_limits.into_iter().collect(),
        cb_activities,
        cb_phase,
        paused_queues: facts.paused_queues.into_iter().collect::<HashSet<_>>(),
        paused_activities: facts.paused_activities.into_iter().collect::<HashSet<_>>(),
    }))
}

/// `GET /admin/queues/{queue_name}/eligibility`.
async fn queue_eligibility(
    State(state): State<ApiState>,
    Path(queue_name): Path<String>,
) -> Result<Json<QueueEligibilityResponse>, AutumnError> {
    let registry = Registry::of(&state).await;
    let mut shards = BTreeMap::new();
    let mut shard_errors = Vec::new();
    let mut files = super::fanout::files(&state, false);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
        let answer = match file {
            Err(error) => Err(error.to_string()),
            // A slot with no file holds no task.
            Ok(None) => Ok(FileFacts::default()),
            Ok(Some(handle)) => {
                let queue = queue_name.clone();
                let now = Timestamp::now();
                read_file(&state, &handle, move |reader| {
                    reader.queue_eligibility_facts(&queue, now).map(Some)
                })
                .await
                .map(Option::unwrap_or_default)
            }
        }
        .and_then(|facts| assess_file(&registry, shard_id, &queue_name, facts, false));
        match answer {
            Ok(answer) => {
                shards.insert(shard_id.to_string(), answer);
            }
            Err(error) => shard_errors.push(EligibilityShardError { shard_id, error }),
        }
    }
    merge_shards(queue_name, shards, shard_errors).map(Json)
}

/// `GET /admin/tasks/{id}/eligibility`. A bad id is a `400`. No file with
/// the task is a `404`. A file that fails to read is skipped, as on
/// Postgres.
async fn task_eligibility(
    State(state): State<ApiState>,
    Path(raw_id): Path<String>,
) -> Result<Json<TaskEligibilityResponse>, AutumnError> {
    let task_id = raw_id
        .parse::<uuid::Uuid>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid task id '{raw_id}'")))?;
    let registry = Registry::of(&state).await;
    let mut files = super::fanout::files(&state, false);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
        let Ok(Some(handle)) = file else {
            continue;
        };
        let id = task_id.to_string();
        let now = Timestamp::now();
        let Ok(Some(facts)) = read_file(&state, &handle, move |reader| {
            reader.task_eligibility_facts(&id, now)
        })
        .await
        else {
            continue;
        };
        let Some(task) = facts.facts.tasks.first().cloned() else {
            continue;
        };
        let Ok(answer) = assess_file(&registry, shard_id, &task.queue, facts, true) else {
            continue;
        };
        let mut eligible_workers = answer.eligible_workers;
        let mut ineligible_workers = answer.ineligible_workers;
        eligible_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        ineligible_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        return Ok(Json(TaskEligibilityResponse {
            task_id,
            queue_name: task.queue,
            pending_count: answer.pending_count,
            oldest_pending_age_secs: answer.oldest_pending_age_secs,
            required_build_id: task.required_build_id,
            assigned_shard: shard_id,
            concurrency_key: task.concurrency_cap.map(|(key, _)| key),
            eligible_workers,
            ineligible_workers,
            summary: answer.summary,
        }));
    }
    Err(AutumnError::not_found_msg(format!(
        "task {task_id} not found"
    )))
}
