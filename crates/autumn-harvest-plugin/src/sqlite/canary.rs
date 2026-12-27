//! `GET /admin/canary` on SQLite.
//!
//! The route keeps the Postgres path, auth and body. It reads the canary
//! runs of the control file, and the pure merge of the Postgres route builds
//! the report. So the two backends cannot drift on a field.
//!
//! The probe schedules run on the control file only, so the route reads
//! that file, as the shard of that file. Each configured queue has one
//! probe, on that shard. Each probe run starts on its probe queue. A
//! process that serves that queue decides it, through the task market.
//!
//! The probe queue is the part of the workflow name after the reserved
//! prefix, as `register_canary_on` names the probe. A run of an older file
//! can be on the `default` queue, so the route reads the name, not the
//! queue column.

use autumn_harvest::canary::probe_queue;
use autumn_harvest_sqlite::CanaryRun;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router, middleware};
use jiff::Timestamp;

use super::api::ApiState;
use crate::canary::{CanaryReport, CanaryRow, build_canary_report};
use crate::shard_fanout::ShardObservation;

/// The queue of a probe whose name has no queue part.
const QUEUE: &str = "default";

/// The most canary runs that one report reads, as on Postgres.
const ROW_CAP: u32 = 500;

/// The canary route. It needs harvest admin, as on Postgres.
pub(super) fn routes(state: &ApiState) -> Router<()> {
    let admin =
        middleware::from_fn_with_state(state.flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/admin/canary", get(canary).route_layer(admin))
        .with_state(state.clone())
}

/// `GET /admin/canary`, as on Postgres.
///
/// A disabled canary answers an empty, complete report. The probes run in
/// the control file, so the report reads that file as its one shard. A
/// failed read reports that shard as unavailable. It never answers an error
/// status, as on Postgres.
async fn canary(State(state): State<ApiState>) -> Result<Json<CanaryReport>, AutumnError> {
    let now = Timestamp::now();
    let Some(cfg) = state.flags.canary_config() else {
        return Ok(Json(CanaryReport::empty(now)));
    };
    let shard = super::fanout::request_shard(&state);
    let expected: Vec<(String, i32)> = cfg
        .queues()
        .iter()
        .map(|queue| (queue.clone(), shard))
        .collect();
    let observation = observe(&state, shard).await;
    Ok(Json(build_canary_report(
        &expected,
        &[observation],
        cfg.effective_staleness_window(),
        now,
    )))
}

/// Read the canary runs of the control file as one shard observation.
///
/// A driver that is not running yet, and a failed read, give an observation
/// with an error. The merge then names the shard as unavailable.
async fn observe(state: &ApiState, shard_id: i32) -> ShardObservation<CanaryRow> {
    let read = match state.handle.get() {
        Some(handle) => handle
            .read(|reader| reader.canary_rows(ROW_CAP))
            .await
            .map_err(|error| error.to_string()),
        None => Err("the Harvest SQLite backend is not running yet".to_owned()),
    };
    match read {
        Ok(runs) => ShardObservation {
            shard_id,
            rows: runs.into_iter().filter_map(canary_row).collect(),
            error: None,
        },
        Err(error) => ShardObservation {
            shard_id,
            rows: Vec::new(),
            error: Some(error),
        },
    }
}

/// The merge row of one canary run.
///
/// A run with no start time and no close time predates the time columns.
/// It tells nothing about freshness, so the merge does not see it.
fn canary_row(run: CanaryRun) -> Option<CanaryRow> {
    let started_at = run.started_at.or(run.closed_at)?;
    Some(CanaryRow {
        queue_name: probe_queue(&run.workflow_name).unwrap_or(QUEUE).to_owned(),
        state: run.state,
        started_at,
        completed_at: run.closed_at,
    })
}

#[cfg(test)]
mod tests {
    use super::canary_row;
    use autumn_harvest_sqlite::CanaryRun;
    use jiff::Timestamp;

    fn run(name: &str, started: Option<i64>, closed: Option<i64>) -> CanaryRun {
        CanaryRun {
            workflow_name: name.to_owned(),
            state: "COMPLETED".to_owned(),
            started_at: started.map(|s| Timestamp::from_second(s).unwrap()),
            closed_at: closed.map(|s| Timestamp::from_second(s).unwrap()),
        }
    }

    /// The row names the probe queue of the workflow name. A name with no
    /// queue part names the `default` queue.
    #[test]
    fn the_row_names_the_queue_of_the_probe() {
        let row = canary_row(run("__harvest_canary_probe__email", Some(1), Some(2))).unwrap();
        assert_eq!(row.queue_name, "email");
        assert_eq!(row.started_at, Timestamp::from_second(1).unwrap());
        assert_eq!(row.completed_at, Some(Timestamp::from_second(2).unwrap()));
        let bare = canary_row(run("__harvest_canary_probe", Some(1), None)).unwrap();
        assert_eq!(bare.queue_name, "default");
    }

    /// A run with no time columns is left out. A run with only a close
    /// time starts at its close.
    #[test]
    fn a_run_with_no_time_is_left_out() {
        assert!(canary_row(run("__harvest_canary_probe__q", None, None)).is_none());
        let closed = canary_row(run("__harvest_canary_probe__q", None, Some(5))).unwrap();
        assert_eq!(closed.started_at, Timestamp::from_second(5).unwrap());
    }
}
