//! `GET /admin/status` on SQLite.
//!
//! The report has the Postgres shape and the Postgres verdicts. It joins
//! three reads, as the Postgres report joins its read models:
//!
//! ```text
//! the shard health report ──► the shards block
//! each Harvest file ────────► dead letters, claimable tasks, stalled runs
//! the worker registry ──────► the workers block, on the control shard
//! ```
//!
//! [`crate::status_summary`] merges the reads and classifies them, so both
//! backends apply the same thresholds in the same order. Each Harvest file
//! is a shard, as [`super::fanout`] names it. A file that this process
//! cannot read is an unavailable shard. It degrades each block except
//! `shards`, as a down Postgres shard does.
//!
//! - The claimable count is the one of `GET /admin/shards/health`: due
//!   `PENDING` tasks, inside the close deadline, not held, in a run that is
//!   not paused.
//! - The stalled count is the count of the stalled list with its default
//!   filter. It stops at the critical threshold plus one, as on Postgres.
//! - The registry is one table on the control database, so it is a read of
//!   the control shard. A failed read of it makes that shard unavailable.
//!
//! The workers block lists the outliers, as on Postgres. Each process
//! counts its activity attempts in an outlier window, and its heartbeat
//! publishes a snapshot with its cohort key in the registry. A healthy
//! `Active` row gives its snapshot. The shared merge then compares each
//! process with the peers of its cohort.

use autumn_harvest::workers::{LiveWorkerTaskStats, WorkerHealth, WorkerStatus};
use autumn_harvest_sqlite::{ExecutionFilter, StalledQuery};
use autumn_web::reexports::axum;
use axum::extract::State;
use axum::middleware;
use axum::routing::get;
use axum::{Json, Router};
use jiff::{SignedDuration, Timestamp};

use super::api::ApiState;
use super::market::claim_state;
use crate::api::HarvestApiState;
use crate::shard_fanout::ShardObservation;
use crate::status_summary::{
    HealthSummaryReport, ShardBundle, StatusThresholds, build_status_response, merge_bundle,
};

/// The route of the report. It needs harvest admin, as on Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new().route("/admin/status", get(admin_status).route_layer(admin))
}

/// `GET /admin/status`. A file that fails to read degrades the report, so
/// the route always answers `200`.
async fn admin_status(State(state): State<ApiState>) -> Json<HealthSummaryReport> {
    let thresholds = state.flags.status_thresholds();
    let as_of = Timestamp::now();
    let shard_report = super::shards::report(&state, None).await;
    let bundle = merge_bundle(bundles(&state, &thresholds).await);
    Json(build_status_response(
        as_of,
        &shard_report,
        &bundle,
        &thresholds,
    ))
}

/// One bundle for each file of the fan-out. The bundle of the control
/// shard also holds the worker registry.
async fn bundles(
    state: &ApiState,
    thresholds: &StatusThresholds,
) -> Vec<ShardObservation<ShardBundle>> {
    let now = Timestamp::now();
    let window = SignedDuration::from_mins(thresholds.stalled_no_progress_minutes.max(0));
    let stalled = StalledQuery {
        filter: ExecutionFilter::new(),
        since: now.checked_sub(window).unwrap_or(Timestamp::MIN),
        now,
        include_sleeping: false,
    };
    let cap = thresholds.stalled_critical_count.saturating_add(1);
    let mut observations = super::fanout::observe(state, |_shard, handle| {
        let stalled = stalled.clone();
        async move {
            let key = claim_state::key_of(&handle);
            let (mut bundle, claimable, remote) = handle
                .read(move |reader| {
                    let bundle = ShardBundle {
                        dlq_total: reader.dead_letter_count()?,
                        dlq_newest_age_secs: reader
                            .dead_letter_newest_age_secs(now)?
                            .map(|age| age.max(0)),
                        stalled_count: reader.count_stalled(&stalled, cap)?,
                        ..ShardBundle::default()
                    };
                    let claimable = reader.claimable_pending_by_queue(now)?;
                    Ok((bundle, claimable, reader.remote_tasks(now)?))
                })
                .await
                .map_err(|error| error.to_string())?;
            // A remote task that waits in the task market is claimable
            // demand, as its Postgres row is.
            bundle.by_queue = claim_state::claimable_with_remote(state, &key, claimable, remote)
                .await?
                .into_iter()
                .collect();
            Ok::<_, String>(vec![bundle])
        }
    })
    .await;
    with_registry(state, &mut observations).await;
    observations
}

/// Add the worker registry to the observation of the control shard. A
/// failed read makes that shard unavailable, as a failed worker read fails
/// the bundle of a Postgres shard.
async fn with_registry(state: &ApiState, observations: &mut Vec<ShardObservation<ShardBundle>>) {
    let control = super::workers::control_shard(state);
    let workers = match state.workers.get() {
        Some(workers) => workers.health_rows(state).await,
        None => Err("the Harvest SQLite worker registry is not running yet".to_owned()),
    };
    let index = observations
        .iter()
        .position(|observation| observation.shard_id == control)
        .unwrap_or_else(|| {
            observations.push(ShardObservation {
                shard_id: control,
                rows: Vec::new(),
                error: None,
            });
            observations.len() - 1
        });
    let observation = &mut observations[index];
    match workers {
        Ok(rows) if observation.error.is_none() => {
            let task_stats = live_task_stats(&rows);
            let workers = rows.into_iter().map(|row| row.row).collect();
            match observation.rows.first_mut() {
                Some(bundle) => {
                    bundle.workers = workers;
                    bundle.task_stats = task_stats;
                }
                None => observation.rows.push(ShardBundle {
                    workers,
                    task_stats,
                    ..ShardBundle::default()
                }),
            }
        }
        Ok(_) => {}
        Err(error) => {
            observation.rows.clear();
            observation.error = Some(error);
        }
    }
}

/// The published task statistics of each healthy `Active` row of `rows`, as
/// the Postgres read loads them. A `Draining` or stale row, and a row of an
/// older build, give none. The beat of the row orders two snapshots of one
/// worker, as the snapshot sequence does on Postgres.
pub(super) fn live_task_stats(rows: &[super::workers::OwnedRow]) -> Vec<LiveWorkerTaskStats> {
    rows.iter()
        .filter(|owned| {
            owned.row.health == WorkerHealth::Healthy
                && owned.row.worker.status == WorkerStatus::Active.as_str()
        })
        .filter_map(|owned| {
            let (published, beat) = owned.stats.clone()?;
            Some(LiveWorkerTaskStats {
                worker_id: owned.row.worker.worker_id.clone(),
                cohort: published.cohort,
                stats: published.stats,
                snapshot_seq: beat,
            })
        })
        .collect()
}
