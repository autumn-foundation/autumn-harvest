//! `GET /admin/canary` on SQLite.
//!
//! The route keeps the Postgres path, auth and body. It reads the canary
//! runs of each file that runs a probe, and the pure merge of the Postgres
//! route builds the report. So the two backends cannot drift on a field.
//!
//! One file runs the probes of its own shard. In slot mode each slot file
//! runs them, as a Postgres probe fires on each writable shard. The route
//! then reads each slot file, through the owner of a slot of another host.
//! The report expects one probe for each configured queue on each slot. The
//! control file runs no probe in slot mode. Each probe run starts on its
//! probe queue. A process that serves that queue decides it, through the
//! task market.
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

use serde::{Deserialize, Serialize};

use super::api::ApiState;
use super::fanout::CONTROL_SHARD;
use super::front::Forward;
use super::{HarvestSqlite, HarvestSqliteError};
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
/// A disabled canary answers an empty, complete report. Outside slot mode
/// the probes run in the file of the request, so the report reads that
/// file as its one shard. In slot mode the report reads each slot file. A
/// failed read reports its shard as unavailable. The route never answers
/// an error status, as on Postgres.
async fn canary(State(state): State<ApiState>) -> Result<Json<CanaryReport>, AutumnError> {
    let now = Timestamp::now();
    let Some(cfg) = state.flags.canary_config() else {
        return Ok(Json(CanaryReport::empty(now)));
    };
    let (shards, observations) = if super::fanout::slot_mode(&state) {
        observe_slots(&state).await
    } else {
        let shard = super::fanout::request_shard(&state);
        (vec![shard], vec![observe(&state, shard).await])
    };
    let expected: Vec<(String, i32)> = shards
        .iter()
        .flat_map(|shard| {
            cfg.queues()
                .iter()
                .map(move |queue| (queue.clone(), *shard))
        })
        .collect();
    Ok(Json(build_canary_report(
        &expected,
        &observations,
        cfg.effective_staleness_window(),
        now,
    )))
}

/// The slot shards of the fleet, and one observation of each slot file.
///
/// The control file runs no probe in slot mode, so the read leaves it out.
/// A slot of another host answers through its owner.
async fn observe_slots(state: &ApiState) -> (Vec<i32>, Vec<ShardObservation<CanaryRow>>) {
    let shards: Vec<i32> = super::fanout::expected(state)
        .into_iter()
        .filter(|shard| *shard != CONTROL_SHARD)
        .collect();
    let observations = super::fanout::observe_owned(state, |_| ReadCanaryRuns)
        .await
        .into_iter()
        .filter(|observation| observation.shard_id != CONTROL_SHARD)
        .map(|observation| ShardObservation {
            shard_id: observation.shard_id,
            rows: observation
                .rows
                .into_iter()
                .filter_map(ProbeRun::into_row)
                .collect(),
            error: observation.error,
        })
        .collect();
    (shards, observations)
}

/// One canary run of a file, as a front op carries it. Times are in
/// microseconds since the Unix epoch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeRun {
    pub workflow_name: String,
    pub state: String,
    pub started_us: Option<i64>,
    pub closed_us: Option<i64>,
}

impl ProbeRun {
    fn of(run: CanaryRun) -> Self {
        Self {
            workflow_name: run.workflow_name,
            state: run.state,
            started_us: run.started_at.map(Timestamp::as_microsecond),
            closed_us: run.closed_at.map(Timestamp::as_microsecond),
        }
    }

    /// The merge row of the run. A time that does not convert reads as no
    /// time.
    fn into_row(self) -> Option<CanaryRow> {
        let time = |us: Option<i64>| us.and_then(|us| Timestamp::from_microsecond(us).ok());
        canary_row(CanaryRun {
            workflow_name: self.workflow_name,
            state: self.state,
            started_at: time(self.started_us),
            closed_at: time(self.closed_us),
        })
    }
}

/// The canary runs of one file, as a read-only front op. The owner of a
/// slot of another host answers it through the inbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadCanaryRuns;

impl Forward for ReadCanaryRuns {
    type Output = Vec<ProbeRun>;

    const READ: bool = true;

    /// A missing slot file holds no probe run.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let runs = file.read(|reader| reader.canary_rows(ROW_CAP)).await?;
        Ok(runs.into_iter().map(ProbeRun::of).collect())
    }
}

/// Read the canary runs of the file of the request as one shard observation.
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
