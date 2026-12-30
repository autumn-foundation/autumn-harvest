//! `GET` and `PATCH /admin/workflow-types/{workflow_name}/run-defaults` and
//! `GET` and `PATCH /admin/activity-types/{activity_name}/defaults` on
//! SQLite.
//!
//! The routes keep the Postgres paths, bodies, status codes and audit rows
//! of `run_defaults_api.rs` and `activity_defaults_api.rs`. Both backends
//! use the same request, view and refusal code. Each override lives in the
//! control file, as it lives on the default shard of Postgres. So only the
//! control router serves the routes.
//!
//! Each change and its success audit row commit in one writer turn of the
//! token and audit store. A failed audit insert rolls the change back. The
//! route writes the change through to the run-default cache of the app only
//! after the commit. A refused request writes one failed audit row, best
//! effort, as on Postgres.
//!
//! `recompute_in_flight` moves the SLA of the in-flight runs on every file,
//! as Postgres moves them on every shard:
//!
//! - Outside slot mode, it moves the runs of the control file, as shard
//!   `0`, and of each tenant file. A tenant file reports the routing slot of
//!   its tenant as its shard.
//! - In slot mode, it moves the runs of each slot file and of the control
//!   file, through the fan-out of `super::fanout`. Each file reports its
//!   shard, as each fan-out does. A slot with no file holds no run, so the
//!   job opens no missing slot file.
//!
//! A file that does not open, or a batch that fails, is an unavailable
//! shard, and its runs keep the old SLA.
//!
//! A change that can raise the concurrency limit raises the stored limit of
//! each open run of the type. It runs on the files of the recompute. Postgres
//! raises the cap of each live task row in the same way. The slot gate of a
//! workflow task reads the limit that each run stores. The raise never
//! lowers a limit, so a lower override applies to the next start only. It
//! runs again at each settle wait, as on Postgres, for a run that an app
//! with a stale cache started.
//!
//! A change of an activity cap sets the stored cap of the live task rows on
//! the same files as the recompute. It runs again at each settle wait, as on
//! Postgres, for a row that an app with a stale cache stored. One writer
//! holds a file during a batch, so no row stays unresolved.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::activity_defaults::{ActivityDefaultOverride, CAP_REWRITE_BATCH};
use autumn_harvest::audit::{
    OP_ACTIVITY_TYPE_DEFAULTS, OP_WORKFLOW_TYPE_RUN_DEFAULTS, STATUS_FAILED, STATUS_SUCCEEDED,
    TARGET_ACTIVITY_TYPE, TARGET_WORKFLOW_TYPE,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::run_defaults::RECOMPUTE_BATCH;
use autumn_harvest_sqlite::{NewAuditRow, SqliteAuthStore, SqliteError, insert_audit_row};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router, middleware};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use super::api::ApiState;
use super::front::Forward;
use super::handle::ActivityCode;
use super::{HarvestSqlite, HarvestSqliteError};
use crate::activity_defaults_api::{
    ActivityDefaultsPatchRequest, ActivityDefaultsView, CapRewriteReport, ROUTE as ACTIVITY_ROUTE,
    not_registered as activity_not_registered, parse_request as parse_activity_request,
    view as activity_view, write_error as activity_write_error,
};
use crate::run_defaults_api::{
    CodePolicies, ConcurrencyRaiseReport, ROUTE, RecomputeReport, Reports, RunDefaultsPatchRequest,
    RunDefaultsView, SETTLE_MULTIPLES, attempts_ceiling, code_fields, effective_fields,
    not_registered, parse_request, raises_concurrency, refusal, view, write_error,
};
use crate::shard_fanout::UnavailableShard;

/// The shard of the control file outside slot mode.
const CONTROL_SHARD: i32 = super::fanout::FILE_SHARD;

/// The four routes. Each needs harvest admin, as on Postgres.
pub(super) fn routes(state: &ApiState) -> Router<()> {
    let admin =
        middleware::from_fn_with_state(state.flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/admin/workflow-types/{workflow_name}/run-defaults",
            get(get_run_defaults)
                .patch(patch_run_defaults)
                .route_layer(admin.clone()),
        )
        .route(
            "/admin/activity-types/{activity_name}/defaults",
            get(get_activity_defaults)
                .patch(patch_activity_defaults)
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
    state.handle.get().ok_or_else(|| {
        AutumnError::service_unavailable_msg("the Harvest SQLite backend is not running yet")
    })
}

/// The Postgres error of a store error.
///
/// A rule refusal and a row that does not decode are `Config`, as on
/// Postgres. Each other error is a storage error.
fn harvest_error(error: SqliteError) -> HarvestError {
    match error {
        SqliteError::InvalidRunDefault(text)
        | SqliteError::InvalidActivityDefault(text)
        | SqliteError::Corrupt(text) => HarvestError::Config(text),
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

/// The control database that holds the overrides of a fleet with
/// ownership on, or `None` when the control file holds them.
fn fleet_store(state: &ApiState) -> Option<std::path::PathBuf> {
    state
        .handle
        .get()
        .and_then(|handle| handle.catalog().fleet_store.clone())
}

/// Run `f` on a connection to the fleet override store at `path`, on the
/// blocking pool.
async fn on_fleet_store<T: Send + 'static>(
    path: std::path::PathBuf,
    f: impl FnOnce(&autumn_harvest_sqlite::Connection) -> Result<T, HarvestError> + Send + 'static,
) -> Result<T, HarvestError> {
    tokio::task::spawn_blocking(move || {
        let conn =
            autumn_harvest_sqlite::run_defaults::open_fleet_store(&path).map_err(harvest_error)?;
        f(&conn)
    })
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
    if let Some(path) = fleet_store(state) {
        return on_fleet_store(path, |conn| {
            autumn_harvest_sqlite::run_defaults::load_rows(conn).map_err(harvest_error)
        })
        .await;
    }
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
    // A stored DAG type runs on its trampoline. Its overrides stay keyed by
    // the requested name.
    let handler = autumn_harvest::workflow_table::handler_name(workflow_name);
    let info = catalog.workflows.iter().find(|info| info.name == handler);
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
    let name = workflow_name.clone();
    let stored = if let Some(path) = fleet_store(&state) {
        on_fleet_store(path, move |conn| {
            autumn_harvest_sqlite::run_defaults::get_row(conn, &name).map_err(harvest_error)
        })
        .await
    } else {
        let store = store(&state)?;
        blocking(&store, move |store| {
            store.run_default_override(&name).map_err(harvest_error)
        })
        .await
    }
    .map_err(crate::api::map_error)?;
    Ok(Json(view(
        &workflow_name,
        code,
        &policies,
        stored,
        Reports::default(),
    )))
}

/// The operation, the target type and the route of one audit row.
#[derive(Clone, Copy)]
struct AuditKind {
    operation: &'static str,
    target_type: &'static str,
    route: &'static str,
}

/// The audit rows of the run-defaults route.
const RUN_DEFAULTS_AUDIT: AuditKind = AuditKind {
    operation: OP_WORKFLOW_TYPE_RUN_DEFAULTS,
    target_type: TARGET_WORKFLOW_TYPE,
    route: ROUTE,
};

/// The audit rows of the activity defaults route.
const ACTIVITY_AUDIT: AuditKind = AuditKind {
    operation: OP_ACTIVITY_TYPE_DEFAULTS,
    target_type: TARGET_ACTIVITY_TYPE,
    route: ACTIVITY_ROUTE,
};

/// The audit fields of one request. `target_id` is the workflow name or
/// the activity name.
struct Caller {
    actor: String,
    source: String,
    request_id: Option<String>,
    target_id: String,
    audit: AuditKind,
}

impl Caller {
    /// The audit row of this request. `summary` is `None` for a success.
    fn row<'a>(&'a self, status: &'a str, summary: Option<&'a str>) -> NewAuditRow<'a> {
        NewAuditRow {
            occurred_at: Timestamp::now(),
            actor: &self.actor,
            operation: self.audit.operation,
            target_type: self.audit.target_type,
            target_id: Some(&self.target_id),
            route_or_command: self.audit.route,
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
    let operation = caller.audit.operation;
    let caller = Arc::clone(caller);
    let inserted = blocking(store, move |store| {
        store
            .insert_audit(&caller.row(STATUS_FAILED, Some(&summary)))
            .map(|_| ())
            .map_err(harvest_error)
    })
    .await;
    if let Err(error) = inserted {
        tracing::warn!(error = %error, operation, "audit insert failed");
    }
}

/// Store the change of `request` and its success audit row in one writer
/// turn. A failed audit insert rolls the change back.
///
/// With a fleet store, the change goes to the control database, which every
/// host shares. Its write turn stays open while the audit row commits in the
/// control file. A failed audit insert then rolls the change back too.
fn commit_change(
    store: &SqliteAuthStore,
    fleet: Option<&std::path::Path>,
    caller: &Caller,
    request: &RunDefaultsPatchRequest,
) -> Result<Option<autumn_harvest::run_defaults::RunDefaultOverride>, HarvestError> {
    // A shared control file keeps the audit store on the control database.
    // The change and its audit row then commit in the one turn of the store.
    let fleet = fleet.filter(|path| !store.writes_file(path));
    let change = request.change(&caller.target_id, &caller.actor);
    if let Some(path) = fleet {
        return autumn_harvest_sqlite::run_defaults::write_in_fleet_store(
            path,
            |conn| autumn_harvest_sqlite::run_defaults::write(conn, &change),
            || {
                store
                    .insert_audit(&caller.row(STATUS_SUCCEEDED, None))
                    .map(|_| ())
            },
        )
        .map_err(harvest_error)?
        .map_err(harvest_error);
    }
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
        target_id: workflow_name.clone(),
        audit: RUN_DEFAULTS_AUDIT,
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

    let turn = (
        Arc::clone(&caller),
        Arc::clone(&request),
        fleet_store(&state),
    );
    let committed = blocking(&store, move |store| {
        commit_change(store, turn.2.as_deref(), &turn.0, &turn.1)
    })
    .await;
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
    let concurrency_raise = match raises_concurrency(&request, &policies, effective) {
        Some((code, limit)) => Some(raise(&state, &handle, &workflow_name, code, limit).await?),
        None => None,
    };
    let reports = Reports {
        recompute,
        concurrency_raise,
    };
    Ok(Json(view(&workflow_name, code, &policies, stored, reports)))
}

/// Move the SLA of the in-flight runs of `workflow_name` on every file.
async fn recompute(
    state: &ApiState,
    control: &HarvestSqlite,
    workflow_name: &str,
    code_sla: Option<Duration>,
    sla: Option<Duration>,
) -> RecomputeReport {
    let job = FileJob {
        name: workflow_name.to_owned(),
        kind: JobKind::Sla { code_sla, sla },
    };
    let pass = job.on_every_file(state, control).await;
    RecomputeReport {
        moved_runs: pass.changed,
        unavailable_shards: pass.unavailable_shards,
        superseded: pass.superseded,
    }
}

/// Raise the stored concurrency limit of the open runs of `workflow_name`
/// on every file, now and again at each settle wait.
async fn raise(
    state: &ApiState,
    control: &HarvestSqlite,
    workflow_name: &str,
    code: autumn_harvest::concurrency::ConcurrencyPolicy,
    limit: u32,
) -> Result<ConcurrencyRaiseReport, AutumnError> {
    let job = FileJob {
        name: workflow_name.to_owned(),
        kind: JobKind::Raise {
            code_limit: code.limit,
            on_conflict: code.on_conflict,
            limit,
        },
    };
    let pass = settle_on_every_file(state, control, job).await?;
    Ok(ConcurrencyRaiseReport {
        raised_tasks: pass.changed,
        unavailable_shards: pass.unavailable_shards,
        superseded: pass.superseded,
    })
}

/// What one [`FileJob`] changes.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(tag = "job", rename_all = "snake_case")]
pub enum JobKind {
    /// Move the SLA of the in-flight runs of a workflow type.
    Sla {
        code_sla: Option<Duration>,
        sla: Option<Duration>,
    },
    /// Set the stored cap of the live task rows of an activity.
    ActivityCaps { code_cap: u32, cap: u32 },
    /// Raise the stored concurrency limit of the open runs of a workflow
    /// type. `code_limit` and `on_conflict` are the code policy of the type.
    Raise {
        code_limit: u32,
        on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict,
        limit: u32,
    },
}

/// One change that a `PATCH` applies to the rows of a type on each file.
/// `name` is the workflow name of an SLA job and the activity name of a cap
/// job.
#[derive(Debug, Clone)]
struct FileJob {
    name: String,
    kind: JobKind,
}

/// The result of one [`FileJob`] on one file.
struct FileDone {
    changed: u64,
    superseded: bool,
}

/// The result of one [`FileJob`] on every file.
#[derive(Default)]
struct FilePass {
    changed: u64,
    unavailable_shards: Vec<UnavailableShard>,
    superseded: bool,
}

impl FileJob {
    /// The largest batch of one turn. A shorter batch ends the job on a
    /// file.
    const fn batch_size(&self) -> i64 {
        match self.kind {
            JobKind::Sla { .. } | JobKind::Raise { .. } => RECOMPUTE_BATCH,
            JobKind::ActivityCaps { .. } => CAP_REWRITE_BATCH,
        }
    }

    /// Run the job on every file: each slot file and the control file in
    /// slot mode, else the control file and each tenant file.
    ///
    /// One file that fails does not stop the others. The pass names it.
    async fn on_every_file(&self, state: &ApiState, control: &HarvestSqlite) -> FilePass {
        let pass = if super::fanout::slot_mode(state) {
            self.on_slot_files(state, control).await
        } else {
            self.on_tenant_files(state, control).await
        };
        if !pass.unavailable_shards.is_empty() {
            let shard_ids: Vec<i32> = pass
                .unavailable_shards
                .iter()
                .map(|shard| shard.shard_id)
                .collect();
            tracing::warn!(
                name = self.name,
                job = ?self.kind,
                ?shard_ids,
                "run-defaults job could not reach every file"
            );
        }
        pass
    }

    /// Run the job on each slot file and on the control file, in ascending
    /// shard order, through the fan-out of each admin write.
    ///
    /// A slot with no file holds no row, so the job opens none. A superseded
    /// file marks the pass. Each later file then reads the newer value and
    /// changes no row.
    async fn on_slot_files(&self, state: &ApiState, control: &HarvestSqlite) -> FilePass {
        let path = control.path().to_path_buf();
        let applied = super::fanout::write_every_file(state, false, |shard_id, handle| {
            let control = (shard_id != super::fanout::CONTROL_SHARD).then(|| path.clone());
            async move { self.on_file(&handle, control).await }
        })
        .await;
        FilePass {
            changed: applied.per_shard.iter().map(|(_, done)| done.changed).sum(),
            superseded: applied.per_shard.iter().any(|(_, done)| done.superseded),
            unavailable_shards: applied
                .failed
                .into_iter()
                .map(|(shard_id, error)| UnavailableShard {
                    shard_id,
                    reason: error.to_string(),
                })
                .collect(),
        }
    }

    /// Run the job on the control file and on each tenant file.
    ///
    /// A superseded file stops the pass, because a newer change owns the
    /// rows now.
    async fn on_tenant_files(&self, state: &ApiState, control: &HarvestSqlite) -> FilePass {
        let mut pass = FilePass::default();
        match self.on_file(control, None).await {
            Ok(done) if done.superseded => {
                pass.changed = done.changed;
                pass.superseded = true;
                return pass;
            }
            Ok(done) => pass.changed = done.changed,
            Err(error) => pass.unavailable_shards.push(UnavailableShard {
                shard_id: CONTROL_SHARD,
                reason: error.to_string(),
            }),
        }
        if let Some(fleet) = state.fleet.get() {
            self.on_tenants(fleet, control.path().to_path_buf(), &mut pass)
                .await;
        }
        pass
    }

    /// Run the job on each tenant file of `fleet`.
    ///
    /// A file that another host owns is an unavailable shard, because this
    /// host may not write it.
    async fn on_tenants(&self, fleet: &super::HarvestFleet, control: PathBuf, pass: &mut FilePass) {
        let keys = match fleet.database_fleet().list().await {
            Ok(keys) => keys,
            Err(error) => {
                pass.unavailable_shards.push(UnavailableShard {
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
                    Ok(handle) => self
                        .on_file(&handle, Some(control.clone()))
                        .await
                        .map_err(|error| error.to_string()),
                    Err(error) => Err(error.to_string()),
                }
            } else {
                Err("another host owns the file".to_owned())
            };
            match outcome {
                Ok(done) => {
                    pass.changed += done.changed;
                    if done.superseded {
                        pass.superseded = true;
                        return;
                    }
                }
                Err(reason) => pass.unavailable_shards.push(UnavailableShard {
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
        &self,
        handle: &HarvestSqlite,
        control: Option<PathBuf>,
    ) -> Result<FileDone, HarvestSqliteError> {
        let mut changed = 0_u64;
        loop {
            let Some(batch) = self.batch(handle, control.clone()).await? else {
                return Ok(FileDone {
                    changed,
                    superseded: true,
                });
            };
            changed += batch;
            if i64::try_from(batch).unwrap_or(i64::MAX) < self.batch_size() {
                return Ok(FileDone {
                    changed,
                    superseded: false,
                });
            }
        }
    }

    /// One batch of the job in one driver turn. `None` when a newer change
    /// replaced the value.
    ///
    /// The driver of the file runs the batch. A front sends it through the
    /// inbox, so a change on a front moves the rows of each file too.
    async fn batch(
        &self,
        handle: &HarvestSqlite,
        control: Option<PathBuf>,
    ) -> Result<Option<u64>, HarvestSqliteError> {
        let batch = TypeDefaultsBatch {
            name: self.name.clone(),
            job: self.kind,
            control,
        };
        handle.forward(batch).await
    }
}

/// One batch of a run-defaults job on one file. `control` is the path of
/// the control file, which holds the override. `None` means that the file
/// of the batch is the control file.
///
/// The field of the job is `job`, not `kind`. The tag of a front write is
/// `kind`, so a field of that name would hide the tag.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TypeDefaultsBatch {
    pub name: String,
    pub job: JobKind,
    pub control: Option<PathBuf>,
}

impl Forward for TypeDefaultsBatch {
    type Output = Option<u64>;

    /// A missing slot file holds no row, so the batch moves none.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Some(0))
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { name, job, control } = self;
        let batch = file
            .run(move |runtime| match job {
                JobKind::Sla { code_sla, sla } => {
                    runtime.recompute_sla_batch(control.as_deref(), &name, code_sla, sla)
                }
                JobKind::ActivityCaps { code_cap, cap } => {
                    runtime.activity_cap_batch(control.as_deref(), &name, code_cap, cap)
                }
                JobKind::Raise {
                    code_limit,
                    on_conflict,
                    limit,
                } => {
                    // The batch reads only the limit and the conflict rule of
                    // the code policy. The key path stays empty.
                    let code = autumn_harvest::concurrency::ConcurrencyPolicy::new("", code_limit)
                        .with_on_conflict(on_conflict);
                    runtime.concurrency_raise_batch(control.as_deref(), &name, code, limit)
                }
            })
            .await??;
        Ok(batch)
    }
}

/// Run `job` on every file, now and again at each settle wait, as on
/// Postgres.
///
/// Another app applies a change only after its cache reloads. A row that it
/// stores before then takes the old value. A settle pass sets that row. Each
/// pass runs in its own task, so a client that disconnects stops none of
/// them. The result is the first pass. A settle pass stops when a newer
/// change replaced the value.
async fn settle_on_every_file(
    state: &ApiState,
    control: &HarvestSqlite,
    job: FileJob,
) -> Result<FilePass, AutumnError> {
    let first = {
        let (state, control, job) = (state.clone(), control.clone(), job.clone());
        tokio::spawn(async move { job.on_every_file(&state, &control).await })
    };
    let base = state.flags.concurrency_raise_settle_delay();
    let (state, control) = (state.clone(), control.clone());
    tokio::spawn(async move {
        let mut waited = Duration::ZERO;
        for multiple in SETTLE_MULTIPLES {
            let at = base * multiple;
            tokio::time::sleep(at.saturating_sub(waited)).await;
            waited = at;
            if job.on_every_file(&state, &control).await.superseded {
                break;
            }
        }
    });
    first.await.map_err(|error| {
        AutumnError::internal_server_error_msg(format!("shard pass failed: {error}"))
    })
}

// ── GET and PATCH /admin/activity-types/{activity_name}/defaults ─────────────

/// Every stored activity default override of the control file.
///
/// The admin reads use it. The overrides live in the control file, as they
/// live on the default shard of Postgres.
///
/// # Errors
///
/// A `Database` error when the read fails, and a `Config` error for a row
/// that does not decode, as on Postgres.
pub(super) async fn stored_activity_overrides(
    state: &ApiState,
) -> Result<Vec<ActivityDefaultOverride>, HarvestError> {
    if let Some(path) = fleet_store(state) {
        return on_fleet_store(path, |conn| {
            autumn_harvest_sqlite::run_defaults::load_activity_rows(conn).map_err(harvest_error)
        })
        .await;
    }
    let store = state.flags.sqlite_auth_store().ok_or_else(|| {
        HarvestError::Database("harvest storage pool is not configured".to_owned())
    })?;
    blocking(&store, |store| {
        store.activity_default_overrides().map_err(harvest_error)
    })
    .await
}

/// The code defaults of `activity_name` in the catalog of `handle`, or
/// `None` when the app does not register it.
fn activity_code(handle: &HarvestSqlite, activity_name: &str) -> Option<ActivityCode> {
    handle
        .catalog()
        .activity_defaults
        .get(activity_name)
        .cloned()
}

/// `GET /admin/activity-types/{activity_name}/defaults`.
async fn get_activity_defaults(
    State(state): State<ApiState>,
    Path(activity_name): Path<String>,
) -> Result<Json<ActivityDefaultsView>, AutumnError> {
    let handle = control(&state)?;
    let code = activity_code(&handle, &activity_name)
        .ok_or_else(|| activity_not_registered(&activity_name))?;
    let name = activity_name.clone();
    let stored = if let Some(path) = fleet_store(&state) {
        on_fleet_store(path, move |conn| {
            autumn_harvest_sqlite::run_defaults::get_activity_row(conn, &name)
                .map_err(harvest_error)
        })
        .await
    } else {
        let store = store(&state)?;
        blocking(&store, move |store| {
            store
                .activity_default_override(&name)
                .map_err(harvest_error)
        })
        .await
    }
    .map_err(crate::api::map_error)?;
    Ok(Json(activity_view(
        &activity_name,
        &code.defaults,
        code.local,
        stored,
        None,
    )))
}

/// Why an activity change did not commit.
enum ChangeFailure {
    /// The store refused or failed the write.
    Write(HarvestError),
    /// The audit insert failed, so the write rolled back.
    Audit(HarvestError),
}

/// Store the change of `request` and its success audit row in one writer
/// turn. A failed audit insert rolls the change back.
///
/// With a fleet store, the change goes to the control database, as
/// [`commit_change`] describes.
fn commit_activity_change(
    store: &SqliteAuthStore,
    fleet: Option<&std::path::Path>,
    caller: &Caller,
    request: &ActivityDefaultsPatchRequest,
) -> Result<Option<ActivityDefaultOverride>, ChangeFailure> {
    // A shared control file keeps the audit store on the control database.
    // The change and its audit row then commit in the one turn of the store.
    let fleet = fleet.filter(|path| !store.writes_file(path));
    let change = request.change(&caller.target_id, &caller.actor);
    if let Some(path) = fleet {
        return autumn_harvest_sqlite::run_defaults::write_in_fleet_store(
            path,
            |conn| autumn_harvest_sqlite::run_defaults::write_activity(conn, &change),
            || {
                store
                    .insert_audit(&caller.row(STATUS_SUCCEEDED, None))
                    .map(|_| ())
            },
        )
        .map_err(|error| ChangeFailure::Write(harvest_error(error)))?
        .map_err(|error| ChangeFailure::Audit(harvest_error(error)));
    }
    let mut stored = None;
    let mut audit_failed = false;
    store
        .write_tx(|conn| {
            stored = autumn_harvest_sqlite::run_defaults::write_activity(conn, &change)?;
            insert_audit_row(conn, &caller.row(STATUS_SUCCEEDED, None))
                .inspect_err(|_| audit_failed = true)?;
            Ok(())
        })
        .map_err(|error| {
            let error = harvest_error(error);
            if audit_failed {
                ChangeFailure::Audit(error)
            } else {
                ChangeFailure::Write(error)
            }
        })?;
    Ok(stored)
}

/// `PATCH /admin/activity-types/{activity_name}/defaults`.
///
/// The steps keep the Postgres order: the body, the registry, the key
/// sharer and the refusal, then the commit, the write-through and the cap
/// rewrite.
async fn patch_activity_defaults(
    State(state): State<ApiState>,
    Path(activity_name): Path<String>,
    headers: HeaderMap,
    request: Result<Json<ActivityDefaultsPatchRequest>, JsonRejection>,
) -> Result<Json<ActivityDefaultsView>, AutumnError> {
    let handle = control(&state)?;
    let store = store(&state)?;
    let (actor, source, request_id) = crate::api::audit_context(&headers, &state.flags);
    let caller = Arc::new(Caller {
        actor,
        source,
        request_id,
        target_id: activity_name.clone(),
        audit: ACTIVITY_AUDIT,
    });

    let request = match parse_activity_request(request, &activity_name) {
        Ok(request) => Arc::new(request),
        Err(summary) => {
            audit_refusal(&store, &caller, summary.clone()).await;
            return Err(AutumnError::bad_request_msg(summary));
        }
    };
    let Some(code) = activity_code(&handle, &activity_name) else {
        audit_refusal(&store, &caller, "activity type not registered".to_owned()).await;
        return Err(activity_not_registered(&activity_name));
    };
    let sharer = handle
        .catalog()
        .key_sharer(&activity_name)
        .map(str::to_owned);
    if let Some(summary) = request.refusal(&code.defaults, code.local, sharer.as_deref()) {
        audit_refusal(&store, &caller, summary.clone()).await;
        return Err(AutumnError::bad_request_msg(summary));
    }

    let turn = (
        Arc::clone(&caller),
        Arc::clone(&request),
        fleet_store(&state),
    );
    let committed = blocking(&store, move |store| {
        Ok(commit_activity_change(
            store,
            turn.2.as_deref(),
            &turn.0,
            &turn.1,
        ))
    })
    .await
    .map_err(crate::api::map_error)?;
    let stored = match committed {
        Ok(stored) => stored,
        Err(ChangeFailure::Write(error)) => {
            audit_refusal(&store, &caller, error.to_string()).await;
            return Err(activity_write_error(error));
        }
        Err(ChangeFailure::Audit(error)) => return Err(crate::api::map_error(error)),
    };
    // Write through after the commit, so this app applies the change to its
    // next schedule. A change that rolled back never reaches the cache.
    let fields = stored.as_ref().map(|s| s.fields).unwrap_or_default();
    handle
        .catalog()
        .run_defaults
        .write_through_activity(&activity_name, fields);
    // A stored row changes its cap too, so a pending task takes the new cap.
    let cap_rewrite = match code.defaults.max_concurrent {
        Some(code_cap) if request.touches_cap() && !code.local => {
            let cap = fields.max_concurrent.unwrap_or(code_cap);
            let job = FileJob {
                name: activity_name.clone(),
                kind: JobKind::ActivityCaps { code_cap, cap },
            };
            let pass = settle_on_every_file(&state, &handle, job).await?;
            Some(CapRewriteReport {
                rewritten_tasks: pass.changed,
                unresolved_tasks: 0,
                unavailable_shards: pass.unavailable_shards,
                superseded: pass.superseded,
            })
        }
        _ => None,
    };
    Ok(Json(activity_view(
        &activity_name,
        &code.defaults,
        code.local,
        stored,
        cap_rewrite,
    )))
}
