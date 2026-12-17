//! `GET` and `PATCH /admin/workflow-types/{workflow_name}/run-defaults` on
//! SQLite.
//!
//! The routes keep the Postgres paths, bodies, status codes and audit rows
//! of `run_defaults_api.rs`. Both backends use the same request, view and
//! refusal code. The override lives in the control file, as it lives on the
//! default shard of Postgres. So only the control router serves the routes.
//!
//! Each change and its success audit row commit in one writer turn of the
//! token and audit store. A failed audit insert rolls the change back. The
//! route writes the change through to the run-default cache of the app only
//! after the commit. A refused request writes one failed audit row, best
//! effort, as on Postgres.
//!
//! `recompute_in_flight` moves the SLA of the in-flight runs on the control
//! file, as shard `0`, and on each tenant file. A tenant file reports the
//! routing slot of its tenant as its shard. A file that does not open is an
//! unavailable shard, and its runs keep the old SLA. In slot mode the
//! recompute moves the runs of the control file only. It names each slot as
//! an unavailable shard, because no route fans out over the slots yet.
//!
//! A change to the concurrency limit needs no raise of a waiting start on
//! SQLite. The file defers one workflow task at a time and reads the limit
//! at each claim. The report keeps the Postgres shape, with no raised task.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::audit::{
    OP_WORKFLOW_TYPE_RUN_DEFAULTS, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKFLOW_TYPE,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::run_defaults::{RECOMPUTE_BATCH, Recompute};
use autumn_harvest_sqlite::{NewAuditRow, SqliteAuthStore, SqliteError, insert_audit_row};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router, middleware};
use jiff::Timestamp;

use super::api::ApiState;
use super::{HarvestSqlite, HarvestSqliteError};
use crate::run_defaults_api::{
    CodePolicies, ROUTE, RecomputeReport, Reports, RunDefaultsPatchRequest, RunDefaultsView,
    attempts_ceiling, code_fields, effective_fields, no_raise, not_registered, parse_request,
    raises_concurrency, refusal, view, write_error,
};
use crate::shard_fanout::UnavailableShard;

/// The shard of the control file.
const CONTROL_SHARD: i32 = 0;

/// Why a slot file is an unavailable shard of a recompute.
const SLOT_REASON: &str = "the SQLite slot fleet does not fan out a recompute over the slots \
                           yet; the runs of this slot keep the old SLA";

/// The two routes. Each needs harvest admin, as on Postgres.
pub(super) fn routes(state: &ApiState) -> Router<()> {
    let admin =
        middleware::from_fn_with_state(state.flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/admin/workflow-types/{workflow_name}/run-defaults",
            get(get_run_defaults)
                .patch(patch_run_defaults)
                .route_layer(admin),
        )
        .with_state(state.clone())
}

/// The store of the control file, or the Postgres `503` of a missing pool.
fn store(state: &ApiState) -> Result<Arc<SqliteAuthStore>, AutumnError> {
    state.flags.sqlite_auth_store().ok_or_else(|| {
        AutumnError::service_unavailable_msg("harvest storage pool is not configured")
    })
}

/// The control Harvest, or a `503` before the startup hook filled it.
fn control(state: &ApiState) -> Result<HarvestSqlite, AutumnError> {
    state.handle.get().cloned().ok_or_else(|| {
        AutumnError::service_unavailable_msg("the Harvest SQLite backend is not running yet")
    })
}

/// The Postgres error of a store error.
///
/// A rule refusal and a row that does not decode are `Config`, as on
/// Postgres. Each other error is a storage error.
fn harvest_error(error: SqliteError) -> HarvestError {
    match error {
        SqliteError::InvalidRunDefault(text) | SqliteError::Corrupt(text) => {
            HarvestError::Config(text)
        }
        other => HarvestError::Database(other.to_string()),
    }
}

/// Run `f` on `store` on the blocking pool.
async fn blocking<T: Send + 'static>(
    store: &Arc<SqliteAuthStore>,
    f: impl FnOnce(&SqliteAuthStore) -> Result<T, HarvestError> + Send + 'static,
) -> Result<T, HarvestError> {
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || f(&store))
        .await
        .map_err(|error| HarvestError::Database(format!("a store task: {error}")))?
}

/// Every stored run-default override of the control file, by workflow
/// name.
///
/// The admin reads use it. The overrides live in the control file, as they
/// live on the default shard of Postgres.
///
/// # Errors
///
/// A `Database` error when the read fails, and a `Config` error for a row
/// that does not decode, as on Postgres.
pub(super) async fn stored_overrides(
    state: &ApiState,
) -> Result<Vec<autumn_harvest::run_defaults::RunDefaultOverride>, HarvestError> {
    let store = state.flags.sqlite_auth_store().ok_or_else(|| {
        HarvestError::Database("harvest storage pool is not configured".to_owned())
    })?;
    blocking(&store, |store| {
        store.run_default_overrides().map_err(harvest_error)
    })
    .await
}

/// The registered definitions of `workflow_name` in the catalog of
/// `handle`: the code values, the code policies and whether a DAG has the
/// name. `None` when the app does not register the name.
fn registered(
    handle: &HarvestSqlite,
    workflow_name: &str,
) -> Option<(
    autumn_harvest::run_defaults::RunDefaultFields,
    CodePolicies,
    bool,
)> {
    let catalog = handle.catalog();
    let info = catalog
        .workflows
        .iter()
        .find(|info| info.name == workflow_name);
    let is_dag = catalog.dags.iter().any(|dag| dag.name == workflow_name);
    let code = code_fields(info, is_dag)?;
    Some((code, CodePolicies::of(info), is_dag))
}

/// `GET /admin/workflow-types/{workflow_name}/run-defaults`.
async fn get_run_defaults(
    State(state): State<ApiState>,
    Path(workflow_name): Path<String>,
) -> Result<Json<RunDefaultsView>, AutumnError> {
    let handle = control(&state)?;
    let (code, policies, _) =
        registered(&handle, &workflow_name).ok_or_else(|| not_registered(&workflow_name))?;
    let store = store(&state)?;
    let name = workflow_name.clone();
    let stored = blocking(&store, move |store| {
        store.run_default_override(&name).map_err(harvest_error)
    })
    .await
    .map_err(crate::api::map_error)?;
    Ok(Json(view(
        &workflow_name,
        code,
        &policies,
        stored,
        Reports::default(),
    )))
}

/// The audit fields of one request.
struct Caller {
    actor: String,
    source: String,
    request_id: Option<String>,
    workflow_name: String,
}

impl Caller {
    /// The audit row of this request. `summary` is `None` for a success.
    fn row<'a>(&'a self, status: &'a str, summary: Option<&'a str>) -> NewAuditRow<'a> {
        NewAuditRow {
            occurred_at: Timestamp::now(),
            actor: &self.actor,
            operation: OP_WORKFLOW_TYPE_RUN_DEFAULTS,
            target_type: TARGET_WORKFLOW_TYPE,
            target_id: Some(&self.workflow_name),
            route_or_command: ROUTE,
            request_id: self.request_id.as_deref(),
            idempotency_key: None,
            status,
            error_summary: summary,
            shard_id: None,
            source: &self.source,
        }
    }
}

/// Insert the audit row of a refused request.
///
/// The request keeps its own error. An audit error is logged only.
async fn audit_refusal(store: &Arc<SqliteAuthStore>, caller: &Arc<Caller>, summary: String) {
    let caller = Arc::clone(caller);
    let inserted = blocking(store, move |store| {
        store
            .insert_audit(&caller.row(STATUS_FAILED, Some(&summary)))
            .map(|_| ())
            .map_err(harvest_error)
    })
    .await;
    if let Err(error) = inserted {
        tracing::warn!(error = %error, "audit insert failed for run defaults");
    }
}

/// Store the change of `request` and its success audit row in one writer
/// turn. A failed audit insert rolls the change back.
fn commit_change(
    store: &SqliteAuthStore,
    caller: &Caller,
    request: &RunDefaultsPatchRequest,
) -> Result<Option<autumn_harvest::run_defaults::RunDefaultOverride>, HarvestError> {
    let change = request.change(&caller.workflow_name, &caller.actor);
    let mut stored = None;
    store
        .write_tx(|conn| {
            stored = autumn_harvest_sqlite::run_defaults::write(conn, &change)?;
            insert_audit_row(conn, &caller.row(STATUS_SUCCEEDED, None))?;
            Ok(())
        })
        .map_err(harvest_error)?;
    Ok(stored)
}

/// `PATCH /admin/workflow-types/{workflow_name}/run-defaults`.
async fn patch_run_defaults(
    State(state): State<ApiState>,
    Path(workflow_name): Path<String>,
    headers: HeaderMap,
    request: Result<Json<RunDefaultsPatchRequest>, JsonRejection>,
) -> Result<Json<RunDefaultsView>, AutumnError> {
    let handle = control(&state)?;
    let store = store(&state)?;
    let (actor, source, request_id) = crate::api::audit_context(&headers, &state.flags);
    let caller = Arc::new(Caller {
        actor,
        source,
        request_id,
        workflow_name: workflow_name.clone(),
    });

    let request = match parse_request(request) {
        Ok(request) => Arc::new(request),
        Err(summary) => {
            audit_refusal(&store, &caller, summary.clone()).await;
            return Err(AutumnError::bad_request_msg(summary));
        }
    };
    let Some((code, policies, is_dag)) = registered(&handle, &workflow_name) else {
        audit_refusal(&store, &caller, "workflow type not registered".to_owned()).await;
        return Err(not_registered(&workflow_name));
    };
    let ceiling = attempts_ceiling(
        state.flags.max_workflow_attempts(),
        handle.catalog().max_workflow_attempts,
    );
    if let Some(summary) = refusal(&request, is_dag, ceiling, &policies) {
        audit_refusal(&store, &caller, summary.clone()).await;
        return Err(AutumnError::bad_request_msg(summary));
    }

    let turn = (Arc::clone(&caller), Arc::clone(&request));
    let committed = blocking(&store, move |store| commit_change(store, &turn.0, &turn.1)).await;
    let stored = match committed {
        Ok(stored) => stored,
        Err(error) => {
            audit_refusal(&store, &caller, error.to_string()).await;
            return Err(write_error(error));
        }
    };
    // Write through after the commit, so this app applies the change to its
    // next start. A change that rolled back never reaches the cache.
    handle.catalog().run_defaults.write_through(
        &workflow_name,
        stored.as_ref().map(|s| s.fields).unwrap_or_default(),
    );

    let effective = effective_fields(code, &policies, stored.as_ref());
    let recompute = if request.recompute_in_flight() {
        Some(recompute(&state, &handle, &workflow_name, code.sla, effective.sla).await)
    } else {
        None
    };
    let concurrency_raise = raises_concurrency(&request, &policies, effective).map(|_| no_raise());
    let reports = Reports {
        recompute,
        concurrency_raise,
    };
    Ok(Json(view(&workflow_name, code, &policies, stored, reports)))
}

/// Move the SLA of the in-flight runs of `workflow_name` on the control
/// file and on each tenant file.
///
/// One file that does not open does not stop the others. The report names
/// it. A superseded file stops the pass, because a newer change owns the
/// runs now.
async fn recompute(
    state: &ApiState,
    control: &HarvestSqlite,
    workflow_name: &str,
    code_sla: Option<Duration>,
    sla: Option<Duration>,
) -> RecomputeReport {
    let mut report = RecomputeReport {
        moved_runs: 0,
        unavailable_shards: Vec::new(),
        superseded: false,
    };
    let job = SlaJob {
        workflow_name,
        code_sla,
        sla,
    };
    match job.on_file(control, None).await {
        Ok(done) if done.superseded => {
            report.moved_runs = done.moved;
            report.superseded = true;
            return report;
        }
        Ok(done) => report.moved_runs = done.moved,
        Err(reason) => report.unavailable_shards.push(UnavailableShard {
            shard_id: CONTROL_SHARD,
            reason,
        }),
    }
    if let Some(fleet) = state.fleet.get() {
        job.on_tenants(fleet, control.path().to_path_buf(), &mut report)
            .await;
    }
    if !report.unavailable_shards.is_empty() {
        let shard_ids: Vec<i32> = report
            .unavailable_shards
            .iter()
            .map(|shard| shard.shard_id)
            .collect();
        tracing::warn!(
            workflow_name,
            ?shard_ids,
            "run-defaults recompute could not reach every file"
        );
    }
    report
}

/// One SLA recompute of a type.
#[derive(Clone, Copy)]
struct SlaJob<'a> {
    workflow_name: &'a str,
    code_sla: Option<Duration>,
    sla: Option<Duration>,
}

impl SlaJob<'_> {
    /// Run the job on each tenant file of `fleet`.
    ///
    /// In slot mode, each slot is an unavailable shard. A file that another
    /// host owns is an unavailable shard too, because this host may not
    /// write it.
    async fn on_tenants(
        self,
        fleet: &super::HarvestFleet,
        control: PathBuf,
        report: &mut RecomputeReport,
    ) {
        if let Some((_, slots)) = fleet.slot_placement() {
            report
                .unavailable_shards
                .extend(slots.iter().map(|slot| UnavailableShard {
                    shard_id: slot.as_i32(),
                    reason: SLOT_REASON.to_owned(),
                }));
            return;
        }
        let keys = match fleet.database_fleet().list().await {
            Ok(keys) => keys,
            Err(error) => {
                report.unavailable_shards.push(UnavailableShard {
                    shard_id: CONTROL_SHARD,
                    reason: format!("the tenant files could not be listed: {error}"),
                });
                return;
            }
        };
        for key in keys {
            let shard_id = i32::from(key.routing_slot());
            let outcome = if fleet.database_fleet().owns(&key) {
                match fleet.open_existing(&key).await {
                    Ok(handle) => self.on_file(&handle, Some(control.clone())).await,
                    Err(error) => Err(error.to_string()),
                }
            } else {
                Err("another host owns the file".to_owned())
            };
            match outcome {
                Ok(done) => {
                    report.moved_runs += done.moved;
                    if done.superseded {
                        report.superseded = true;
                        return;
                    }
                }
                Err(reason) => report.unavailable_shards.push(UnavailableShard {
                    shard_id,
                    reason: format!("{key}: {reason}"),
                }),
            }
        }
    }

    /// Run the job on the file of `handle`, one batch per driver turn.
    ///
    /// `control` is the path of the control file, which holds the
    /// override. `None` means that `handle` is the control file. Each batch
    /// is one turn, so the driver runs other work between two batches.
    async fn on_file(
        self,
        handle: &HarvestSqlite,
        control: Option<PathBuf>,
    ) -> Result<Recompute, String> {
        let mut moved = 0_u64;
        loop {
            let control = control.clone();
            let name = self.workflow_name.to_owned();
            let (code_sla, sla) = (self.code_sla, self.sla);
            let batch = handle
                .run(move |runtime| {
                    runtime.recompute_sla_batch(control.as_deref(), &name, code_sla, sla)
                })
                .await
                .map_err(|error: HarvestSqliteError| error.to_string())?
                .map_err(|error| error.to_string())?;
            let Some(batch) = batch else {
                return Ok(Recompute {
                    moved,
                    superseded: true,
                });
            };
            moved += batch;
            if i64::try_from(batch).unwrap_or(i64::MAX) < RECOMPUTE_BATCH {
                return Ok(Recompute {
                    moved,
                    superseded: false,
                });
            }
        }
    }
}
