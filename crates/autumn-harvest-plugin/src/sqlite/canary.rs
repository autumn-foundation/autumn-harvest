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
//! A tenant file runs the probes while it is open. A probe is no wake
//! deadline there, so it never opens a closed tenant. The tenant route
//! `{api}/tenants/{key}/admin/canary` reads the probes of that tenant file
//! as its one shard. The control route reads the control file.
//!
//! The probe queue is the part of the workflow name after the reserved
//! prefix, as `register_canary_on` names the probe. A run of an older file
//! can be on the `default` queue, so the route reads the name, not the
//! queue column.

use autumn_harvest::canary::{is_canary_workflow, probe_queue};
use autumn_harvest_sqlite::{CanaryRun, SqliteError, SqliteRuntime};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router, middleware};
use jiff::Timestamp;

use serde::{Deserialize, Serialize};

use super::api::ApiState;
use super::driver::Registry;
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
///
/// The control router and the tenant router both serve it. On a tenant
/// route the report reads the file of that tenant.
pub(super) fn routes(state: &ApiState) -> Router<ApiState> {
    let admin =
        middleware::from_fn_with_state(state.flags.clone(), crate::api::require_harvest_admin);
    Router::new().route("/admin/canary", get(canary).route_layer(admin))
}

/// Give the runtime of a tenant file the probe schedules, before its
/// driver runs.
///
/// The file fires each probe while the tenant is open. A probe is no wake
/// deadline, so the wake sweep never opens a closed tenant for a probe. A
/// probe schedule that the canary no longer has leaves the file. A disabled
/// scheduler registers none, as for the control file.
///
/// # Errors
///
/// Returns a message that names the probe and the refusal.
pub(super) fn sync_tenant_probes(
    runtime: &mut SqliteRuntime,
    registry: &Registry,
) -> Result<(), String> {
    runtime.set_wake_skips_canary(true);
    if !registry.scheduler_enabled {
        return Ok(());
    }
    let probes: Vec<_> = registry
        .schedules
        .iter()
        .filter(|schedule| is_canary_workflow(&schedule.workflow_name))
        .collect();
    let stored = runtime
        .list_schedules()
        .map_err(|error| format!("cannot read the probe schedules: {error}"))?;
    for old in stored.iter().filter(|row| {
        is_canary_workflow(&row.workflow_name)
            && !probes
                .iter()
                .any(|probe| probe.workflow_name == row.workflow_name)
    }) {
        match runtime.delete_schedule(&old.workflow_name) {
            Ok(()) | Err(SqliteError::ScheduleNotFound(_)) => {}
            Err(error) => {
                return Err(format!(
                    "cannot delete the old probe schedule {}: {error}",
                    old.workflow_name
                ));
            }
        }
    }
    for probe in probes {
        runtime.upsert_schedule(probe).map_err(|error| {
            format!(
                "cannot register the probe schedule of {} on SQLite: {error}",
                probe.workflow_name
            )
        })?;
    }
    Ok(())
}

/// `GET /admin/canary`, as on Postgres.
///
/// A disabled canary answers an empty, complete report. Outside slot mode
/// the probes run in the file of the request. The report reads that file
/// as its one shard. It is a tenant file on a tenant route, else the
/// control file. In slot mode the report reads each slot file. A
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
/// The file of a tenant route is the tenant file, else the control file. A
/// driver that is not running yet, and a failed read, give an observation
/// with an error. The merge then names the shard as unavailable.
async fn observe(state: &ApiState, shard_id: i32) -> ShardObservation<CanaryRow> {
    let read = match super::api::request_file().or_else(|| state.handle.get()) {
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
