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
//! is a shard, as [`super::fanout`] names it. The owner of each slot reads
//! its counts, so a slot of another host counts too. A file that no owner
//! can read is an unavailable shard. It degrades each block except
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
//! The workers block lists no outliers. This backend records no task
//! statistics of a worker, so it finds no gray failure.

use autumn_harvest_sqlite::{ExecutionFilter, StalledQuery};
use autumn_web::reexports::axum;
use axum::extract::State;
use axum::middleware;
use axum::routing::get;
use axum::{Json, Router};
use jiff::{SignedDuration, Timestamp};

use super::api::ApiState;
use super::market::claim_state;
use super::owned_reads::{FileRead, StatusCounts};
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
    let counts: Vec<ShardObservation<StatusCounts>> =
        super::fanout::observe_read(state, |_| FileRead::StatusCounts {
            now,
            stalled: stalled.clone(),
            cap,
        })
        .await;
    let mut observations = Vec::with_capacity(counts.len());
    for observation in counts {
        let mut rows = Vec::with_capacity(observation.rows.len());
        let mut error = observation.error;
        for counts in observation.rows {
            // A remote task that waits in the task market is claimable
            // demand, as its Postgres row is.
            match claim_state::claimable_with_remote(
                state,
                &counts.key,
                counts.claimable,
                counts.remote,
            )
            .await
            {
                Ok(by_queue) => rows.push(ShardBundle {
                    dlq_total: counts.dlq_total,
                    dlq_newest_age_secs: counts.dlq_newest_age_secs.map(|age| age.max(0)),
                    stalled_count: counts.stalled_count,
                    by_queue: by_queue.into_iter().collect(),
                    ..ShardBundle::default()
                }),
                Err(failed) => error = Some(failed),
            }
        }
        if error.is_some() {
            rows.clear();
        }
        observations.push(ShardObservation {
            shard_id: observation.shard_id,
            rows,
            error,
        });
    }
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
            let workers = rows.into_iter().map(|row| row.row).collect();
            match observation.rows.first_mut() {
                Some(bundle) => bundle.workers = workers,
                None => observation.rows.push(ShardBundle {
                    workers,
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
