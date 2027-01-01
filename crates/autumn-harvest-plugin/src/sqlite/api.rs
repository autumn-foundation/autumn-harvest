//! The management API on the SQLite backend (issue #2467).
//!
//! It serves the core routes with the Postgres paths, status codes and field
//! names (issue #2489). A body carries the fields this backend stores, so it
//! is a subset of the Postgres body. A route that has no SQLite port answers
//! `501` and names the epic. It never answers an empty `200`, so a client
//! cannot mistake a missing feature for an empty result.
//!
//! `tests/support/wire_contract.rs` holds the checks of the contract. The
//! SQLite suite and the Postgres integration tests both run them.
//!
//! A request option that this backend cannot honour, such as `start_at`,
//! is a `400` for the same reason.
//!
//! The #1802 mutation gate wraps the router, as on Postgres. Outside `dev`, a
//! mutating call needs a declared auth boundary, an admin session or the
//! explicit opt-out.
//!
//! `GET`/`POST /admin/tokens`, `DELETE /admin/tokens/{id}` and
//! `GET /admin/audit` are the Postgres handlers (issue #2469). They read
//! the token and audit tables of the Harvest file. `sqlite::build` wraps
//! this router in the admin-auth layer stack of `api.rs`, as on Postgres.
//!
//! The agent profile, refine policy and sampling policy routes are the
//! Postgres handlers too. Their audit rows go to the Harvest file, and the
//! sampling policy lives in it. Only the control router serves them.
//!
//! The schedule and retention admin routes are in `ops` (issue #2471).
//!
//! The admin read models are in `admin_reads` and `version_reads`. They call
//! the pure report steps of the Postgres routes.
//!
//! With `sqlite_per_tenant`, `/tenants/{key}/..` serves the same routes on
//! one fleet tenant (issue #2472). `{key}` is the app's routing key. The gate
//! covers these routes too.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use autumn_harvest::ExecutionId;
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest_sqlite::{
    Admission, ExecutionDescription, ExecutionFilter, ExecutionSummary, HistoryFilter, ListCursor,
    ListOrder, SignalWithStartOutcome, SqliteError, StartOptions, Stored,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use serde::Deserialize;
use serde_json::{Value, json};

#[cfg(any(feature = "webhooks", feature = "connectors"))]
use super::write_audit::TriggerAudit;
use super::write_audit::{
    Delivered, PlainVerb, Row, SIGNAL_SCHEMA_FAILED, WriteAudit, plain_workflow_refusal,
    signal_with_start_row, start_row,
};
use super::{
    EPIC_ISSUE, HarvestFleet, HarvestSqlite, HarvestSqliteError, SignalWithStartParams, StopAck,
};
use crate::api::HarvestApiState;

/// The issue that adds per-tenant Harvest.
const TENANT_ISSUE: u32 = 2472;

tokio::task_local! {
    /// The tenant Harvest that serves the current tenant request.
    static TENANT: HarvestSqlite;
}

tokio::task_local! {
    /// The `Retry-After` seconds of the current request, when a front write
    /// timed out or the file is between two drivers. [`map_error`] sets
    /// it, and [`front_retry_after`] reads it.
    static RETRY_AFTER: std::cell::Cell<Option<u64>>;
    /// The load shed refusal of the current request. [`map_error`] sets it,
    /// and [`front_retry_after`] answers it with the Postgres `429` body.
    static LOAD_SHED: std::cell::Cell<Option<autumn_harvest::load_shed::ShedDecision>>;
}

/// How often a `/result` long poll reads the file. SQLite has no `LISTEN`.
const RESULT_POLL: Duration = Duration::from_millis(100);

/// The time that `/health/ready` gives its read of the file, as on Postgres.
const READY_BUDGET: Duration = Duration::from_secs(1);

/// What every handler reads.
#[derive(Clone)]
pub struct ApiState {
    /// Filled by the startup hook. A request before it gets `503`.
    pub handle: Arc<super::ControlCell>,
    /// Filled by the startup hook when `sqlite_per_tenant` is on.
    pub fleet: Arc<OnceLock<HarvestFleet>>,
    /// The worker registry. The startup hook fills it.
    pub(crate) workers: Arc<OnceLock<Arc<super::workers::Workers>>>,
    /// The inbox of the control database. The startup hook fills it when
    /// the app has a control database, with one file or with many.
    pub(crate) inbox: Arc<OnceLock<Arc<super::inbox::Inbox>>>,
    /// The gate store of a fleet on the control database. The startup hook
    /// fills it when the app has a fleet and a control database file.
    pub(crate) gates: Arc<OnceLock<Arc<autumn_harvest_sqlite::FleetGateStore>>>,
    /// The circuit breakers of the serving loops of this process. The boot
    /// fills it when the process serves the task market. A force reaches
    /// them, so a remote call on this process sees the force.
    pub(crate) serving_breakers: ServingBreakers,
    /// The flags that the #1802 mutation gate reads.
    pub flags: HarvestApiState,
}

/// The circuit breakers of the serving loops of a process, once its boot
/// fills them.
pub type ServingBreakers =
    Arc<OnceLock<Arc<autumn_harvest::circuit_breaker::CircuitBreakerRegistry>>>;

/// The one file that a tenant route or a slot route gives the request, or
/// `None` when the request reads the control file.
pub(super) fn request_file() -> Option<HarvestSqlite> {
    TENANT.try_with(Clone::clone).ok()
}

impl ApiState {
    /// The tenant Harvest of a tenant request, else the control Harvest.
    pub(super) fn handle(&self) -> Result<HarvestSqlite, AutumnError> {
        if let Ok(handle) = TENANT.try_with(Clone::clone) {
            return Ok(handle);
        }
        self.handle.get().ok_or_else(no_control)
    }
}

/// The `503` of a route that needs the control Harvest. The control
/// Harvest runs here only after the boot, and only while no sibling process
/// drives the control file.
fn no_control() -> AutumnError {
    AutumnError::service_unavailable_msg("the Harvest SQLite backend is not running yet")
}

/// Run `body` with `handle` as the Harvest of the request.
///
/// A task that a handler spawns loses the task-local tenant. A stream
/// producer runs on after its handler, so it takes the tenant with it.
pub(super) fn in_request_tenant<F: std::future::Future>(
    handle: HarvestSqlite,
    body: F,
) -> impl std::future::Future<Output = F::Output> {
    TENANT.scope(handle, body)
}

/// The SQLite management router, gated like the Postgres one.
///
/// `auth` wraps a router in the admin-auth layer stack. It wraps the control
/// routes and the tenant routes apart, inside the tenant nest (issue #2469).
/// Each layer then reads the path of a core route, such as `/workflows`,
/// not `/tenants/{key}/workflows`. So a route keeps its class, its role
/// grant and its authorizer fields on a tenant.
// `{tenant}` is an axum path parameter, not a format argument.
#[allow(clippy::literal_string_with_formatting_args)]
pub fn router(state: ApiState, auth: &dyn Fn(Router<()>) -> Router<()>) -> Router<()> {
    let gate = middleware::from_fn_with_state(
        state.flags.clone(),
        crate::api::require_mutation_auth_by_method,
    );
    let scope = middleware::from_fn_with_state(state.clone(), tenant_scope);
    // The token, audit, audit export and TLS policy routes use the Harvest
    // file of the control Harvest, so no tenant route serves them (issue
    // #2469). The canary route reads the control file, or each slot file in
    // slot mode, so it is on the control router too. The run-default overrides live in the
    // control file, so their routes are on the control router as well. The
    // agent profile and sampling policy stores are global to the app, so their
    // routes are on the control router only.
    // The stored DAG writes and the schedule form create schedules on the
    // control file.
    let schedule: crate::stored_dag_api::ScheduleCreate = {
        let control = state.clone();
        std::sync::Arc::new(move |headers, body| {
            Box::pin(super::ops::create_json(control.clone(), headers, body))
        })
    };
    let admin = crate::api::auth_admin_routes(state.flags.clone())
        .merge(super::audit_export::routes(&state.flags))
        .merge(super::tls_policy::routes(&state.flags))
        .merge(super::canary::routes(&state))
        .merge(super::type_defaults::routes(&state))
        .merge(crate::api::agent_routes(&state.flags).layer(axum::Extension(state.flags.clone())))
        .merge(
            crate::api::stored_dag_routes(&state.flags, schedule.clone())
                .layer(axum::Extension(state.flags.clone())),
        );
    // The stored DAG pages use the same global store, so only the control
    // router serves them (issue #3286).
    #[cfg(feature = "stored-dags")]
    let admin = {
        admin.merge(crate::ui::stored_dag_ui_routes(
            &state.flags,
            "/ui",
            schedule,
        ))
    };
    // The gate runs inside the stack, after the token and role layers, as on
    // Postgres. A verified token or role then counts as a credential.
    let verified = middleware::from_fn_with_state(state.clone(), verified_tenant_scope);
    let control = auth(
        routes(&state.flags)
            .layer(verified)
            .with_state(state.clone())
            .merge(admin)
            .layer(gate.clone()),
    );
    let tenant = auth(
        routes(&state.flags)
            .layer(scope)
            .with_state(state)
            .layer(gate),
    )
    .layer(middleware::from_fn(bind_path_tenant));
    // A layer of `control` does not reach the routes nested after it.
    control
        .nest("/tenants/{tenant}", tenant)
        .layer(middleware::from_fn(front_retry_after))
}

/// Add `Retry-After` to a `503` of a front write that timed out, or of a
/// file between two drivers.
///
/// The error type of a route carries no header. So [`map_error`] notes the
/// seconds in a task-local of the request, and this layer reads it.
///
/// A start that load shedding refuses gets the Postgres `429` body and its
/// `Retry-After` header on each route, also when another host refused it.
async fn front_retry_after(request: axum::extract::Request, next: middleware::Next) -> Response {
    let (retry, shed, mut response) = RETRY_AFTER
        .scope(std::cell::Cell::new(None), async {
            LOAD_SHED
                .scope(std::cell::Cell::new(None), async {
                    let response = next.run(request).await;
                    let retry = RETRY_AFTER.with(std::cell::Cell::get);
                    (retry, LOAD_SHED.with(std::cell::Cell::take), response)
                })
                .await
        })
        .await;
    if let Some(shed) = shed
        && response.status() == StatusCode::TOO_MANY_REQUESTS
    {
        return crate::api::load_shed_response(
            &shed.queue,
            shed.oldest_pending_age_secs,
            shed.retry_after_secs,
        );
    }
    if let Some(secs) = retry
        && response.status() == StatusCode::SERVICE_UNAVAILABLE
    {
        response
            .headers_mut()
            .insert(axum::http::header::RETRY_AFTER, secs.into());
    }
    response
}

/// Name the path tenant in the tenant header, for the authorizer (issue
/// #2469).
///
/// The authorizer reads the tenant from `x-harvest-tenant`. On a tenant
/// route the path picks the tenant, so the header must name the same one.
/// A header that names another tenant is a `400`. With no header, the layer
/// adds one.
async fn bind_path_tenant(
    Path(TenantParams { tenant }): Path<TenantParams>,
    mut request: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    let header = autumn_harvest::audit::HEADER_TENANT;
    let other = request
        .headers()
        .get_all(header)
        .iter()
        .any(|value| value.to_str().map(str::trim).ok() != Some(tenant.as_str()));
    if other {
        return AutumnError::bad_request_msg(format!(
            "{header} names another tenant than the path"
        ))
        .into_response();
    }
    let Ok(value) = axum::http::HeaderValue::from_str(&tenant) else {
        return AutumnError::bad_request_msg(format!("{header} cannot carry the path tenant"))
            .into_response();
    };
    request.headers_mut().insert(header, value);
    next.run(request).await
}

/// The `{tenant}` segment of a tenant route. The other segments are ignored.
#[derive(Deserialize)]
struct TenantParams {
    tenant: String,
}

/// Serve one request on the tenant that `{tenant}` routes to.
///
/// The tenant handle holds a lease, so the tenant stays open until the
/// response is ready. Each handler reads it through [`ApiState::handle`].
/// A tenant that does not exist is a `404`. The API never creates one.
async fn tenant_scope(
    State(state): State<ApiState>,
    Path(TenantParams { tenant }): Path<TenantParams>,
    request: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    // Slot mode keeps no file per tenant, so it has no tenant route.
    let Some(fleet) = state
        .fleet
        .get()
        .filter(|fleet| fleet.slot_placement().is_none())
    else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({
                "error": "per-tenant Harvest is off: call HarvestPlugin::sqlite_per_tenant",
                "backend": "sqlite",
                "issue": format!("https://github.com/autumn-foundation/autumn-harvest/issues/{TENANT_ISSUE}"),
            })),
        )
            .into_response();
    };
    match fleet.open_existing_for(&tenant).await {
        Ok(handle) => TENANT.scope(handle, next.run(request)).await,
        Err(error) => map_error(error).into_response(),
    }
}

/// Serve a request of a verified tenant on the file of that tenant (issue
/// #1977).
///
/// With `sqlite_per_tenant`, the runs of a tenant live in its fleet file. So
/// a control route serves the fleet file of the verified tenant, and a
/// tenant start places its run there. A public route and a request with no
/// verified tenant keep the control file. The binding layer runs first, so a
/// verified tenant here has passed it. A tenant with no file is a `404`,
/// because the API never creates a tenant.
///
/// In slot mode the layer routes each request to its slot file instead. See
/// [`slot_scope`].
async fn verified_tenant_scope(
    State(state): State<ApiState>,
    request: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    if let Some(fleet) = state
        .fleet
        .get()
        .filter(|fleet| fleet.slot_placement().is_some())
    {
        return slot_scope(&state, fleet, request, next).await;
    }
    let tenant = request
        .extensions()
        .get::<crate::tenant::VerifiedTenant>()
        .map(|tenant| tenant.as_str().to_owned());
    let (Some(fleet), Some(tenant)) = (state.fleet.get(), tenant) else {
        return next.run(request).await;
    };
    let class = crate::api::classify_route(request.method(), request.uri().path());
    if class == autumn_harvest::audit::RouteClass::PublicSafe {
        return next.run(request).await;
    }
    match fleet.open_existing_for(&tenant).await {
        Ok(handle) => TENANT.scope(handle, next.run(request)).await,
        Err(error) => map_error(error).into_response(),
    }
}

/// The largest start body that the slot route reads to find the workflow
/// id. The start handler then applies its own body limit.
const SLOT_START_BODY_LIMIT: usize = 64 * 1024 * 1024;

/// The fields of a start body that pick its slot. These are the workflow
/// id, the idempotency key, and the input. The input resolves the key of a
/// deferred start.
#[derive(Default, Deserialize)]
struct SqliteSlotStartProbe {
    workflow_id: Option<String>,
    idempotency_key: Option<String>,
    input: Option<Value>,
    /// Whether the start handler can parse the body.
    #[serde(skip)]
    parsed: bool,
}

impl SqliteSlotStartProbe {
    /// The probe of a `start` body.
    ///
    /// A body that the start handler cannot parse routes by its header key
    /// only, as the Postgres malformed-body probe does. Its workflow id is
    /// then unknown, so a retry finds the claim of a first start that sent
    /// no id. A first start that sent an id has its claim in the file of
    /// that id. The retry misses that claim only when that file is not the
    /// file of the key. A Postgres deployment with more than one shard
    /// misses it in the same way.
    fn of_start(body: &Bytes) -> Self {
        optional_body::<SqliteStartBody>(body).map_or_else(
            |_| Self::default(),
            |body| Self {
                workflow_id: body.workflow_id,
                idempotency_key: body.idempotency_key,
                input: body.input,
                parsed: true,
            },
        )
    }

    /// Whether only a replay of a claim can serve the start. The handler
    /// answers `400` to a body that does not parse and to an empty
    /// workflow id, unless the key replays a committed start.
    fn replay_only(&self) -> bool {
        !self.parsed || self.workflow_id.as_deref() == Some("")
    }

    /// The probe of a with-start body. A body that does not parse goes to
    /// the control file, whose handler answers its `400`.
    fn of_with_start(body: &Bytes) -> Self {
        serde_json::from_slice(body).unwrap_or_default()
    }

    /// The idempotency key that routes the start. The `Idempotency-Key`
    /// header wins over the body field, as in the start handler. A key that
    /// the handler refuses routes nowhere, as its `400` writes nothing.
    fn idempotency_key(&self, headers: &axum::http::HeaderMap) -> Option<String> {
        let header = headers
            .get(autumn_harvest::audit::HEADER_IDEMPOTENCY_KEY)
            .and_then(|value| value.to_str().ok());
        header
            .or(self.idempotency_key.as_deref())
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(str::to_owned)
    }
}

/// The body of `request`, read once, with the `probe` of its slot fields.
///
/// # Errors
///
/// Returns the `413` of a body over [`SLOT_START_BODY_LIMIT`].
async fn probe_start(
    request: axum::extract::Request,
    probe: fn(&Bytes) -> SqliteSlotStartProbe,
) -> Result<(axum::extract::Request, SqliteSlotStartProbe), Box<Response>> {
    let (parts, body) = request.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, SLOT_START_BODY_LIMIT).await else {
        return Err(Box::new(
            AutumnError::bad_request_msg("the start body is too large")
                .with_status(StatusCode::PAYLOAD_TOO_LARGE)
                .into_response(),
        ));
    };
    let probe = probe(&bytes);
    Ok((
        axum::extract::Request::from_parts(parts, bytes.into()),
        probe,
    ))
}

/// The home slot file of the DAG `dag_name`.
///
/// A trigger forwards to the owner of the home slot. A patch reads the
/// schedules of the file for its answer, and a read does not cross hosts.
/// So a patch keeps the ownership refusal.
async fn dag_home_file(
    fleet: &HarvestFleet,
    control: &HarvestSqlite,
    dag_name: &str,
    trigger: bool,
) -> Result<HarvestSqlite, AutumnError> {
    super::slots::dag_file(fleet, control, dag_name)
        .await
        .or_else(|refusal| {
            if trigger {
                fleet.forward_to_owner(refusal)
            } else {
                Err(refusal)
            }
        })
        .map_err(map_error)
}

/// Serves a start that can only replay a claim.
///
/// Only the file of a claim can serve the start, so the read creates no
/// slot file. A start with no key, or a key with no slot file, gets its
/// `400` from the control file.
async fn replay_start(
    fleet: &HarvestFleet,
    workflow_name: &str,
    key: Option<String>,
    request: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    let Some(key) = key else {
        return next.run(request).await;
    };
    match super::slots::claim_file(fleet, workflow_name, &key).await {
        Ok(Some(handle)) => TENANT.scope(handle, next.run(request)).await,
        Ok(None) => next.run(request).await,
        Err(error) => map_error(error).into_response(),
    }
}

/// Serve one request of slot mode on the file that holds its run. See
/// [`super::slots`].
///
/// A route that names an exec id opens only the slot of that id, with a
/// background open, so a read never creates a file. A start opens its
/// router slot with a request open, which creates the file. A by-id route
/// and a route of one schedule fan out over the files. A token route reads
/// the slot that its token names first. Every other route reads the
/// control file.
async fn slot_scope(
    state: &ApiState,
    fleet: &HarvestFleet,
    request: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    use super::slots::{ByIdTarget, SlotRoute};
    let route = super::slots::route_of(request.method(), request.uri().path());
    if route == SlotRoute::Control {
        return next.run(request).await;
    }
    // A standby process has no control Harvest: a sibling process drives
    // the control file. It still serves a run and a start of a slot file.
    let control = state.handle();
    let (request, handle) = match route {
        SlotRoute::Control => return next.run(request).await,
        SlotRoute::Exec(exec) => {
            let handle = exec_route_file(fleet, control.as_ref().ok(), exec).await;
            (request, handle)
        }
        SlotRoute::Start(workflow_name) => {
            // An unknown type or a DAG gets its refusal from the control
            // file, so a refused start creates no slot file.
            if !fleet.has_workflow(&workflow_name) {
                return next.run(request).await;
            }
            let (request, probe) = match probe_start(request, SqliteSlotStartProbe::of_start).await
            {
                Ok(probed) => probed,
                Err(response) => return *response,
            };
            let key = probe.idempotency_key(request.headers());
            if probe.replay_only() {
                return replay_start(fleet, &workflow_name, key, request, next).await;
            }
            let input = probe.input.unwrap_or(Value::Null);
            let route = super::slots::StartRoute {
                workflow_id: probe.workflow_id.as_deref(),
                idempotency_key: key.as_deref(),
                input: Some(&input),
            };
            let handle =
                start_route_file(fleet, control.as_ref().ok(), &workflow_name, route).await;
            (request, handle)
        }
        SlotRoute::WithStart(workflow_name) => {
            let (request, probe) =
                match probe_start(request, SqliteSlotStartProbe::of_with_start).await {
                    Ok(probed) => probed,
                    Err(response) => return *response,
                };
            // The handler answers a missing id with `400`.
            let Some(workflow_id) = probe.workflow_id else {
                return next.run(request).await;
            };
            let control = match control {
                Ok(control) => control,
                Err(error) => return error.into_response(),
            };
            let handle =
                super::slots::with_start_file(fleet, &control, &workflow_name, &workflow_id).await;
            (request, handle)
        }
        SlotRoute::DagHome(dag_name) => {
            let control = match control {
                Ok(control) => control,
                Err(error) => return error.into_response(),
            };
            let trigger = request.method() == axum::http::Method::POST;
            let handle = dag_home_file(fleet, &control, &dag_name, trigger).await;
            (request, handle)
        }
        SlotRoute::ById {
            workflow_name,
            workflow_id,
        } => match control {
            Err(error) => return error.into_response(),
            Ok(control) => {
                match super::slots::locate(fleet, &control, &workflow_name, &workflow_id).await {
                    Ok(ByIdTarget::Found(handle)) => (request, Ok(handle)),
                    Ok(ByIdTarget::Absent) => return next.run(request).await,
                    Err(error) => return error.into_response(),
                }
            }
        },
        SlotRoute::Schedule(id) => match control {
            Err(error) => return error.into_response(),
            Ok(control) => match super::slots::locate_schedule(fleet, &control, id).await {
                Ok(handle) => (request, Ok(handle)),
                Err(error) => return error.into_response(),
            },
        },
        // A front reads the file of the token, then forwards the settle to
        // the driver of that file.
        SlotRoute::Token(token) => {
            match super::slots::locate_token(fleet, control.as_ref().ok(), token).await {
                Ok(Some(handle)) => (request, Ok(handle)),
                Ok(None) => return next.run(request).await,
                Err(error) => return error.into_response(),
            }
        }
    };
    match handle {
        Ok(handle) => TENANT.scope(handle, next.run(request)).await,
        Err(error) => error.into_response(),
    }
}

/// The file of the run `exec` in slot mode. A standby process has no
/// `control`, and still serves a run of a slot file.
pub(super) async fn exec_route_file(
    fleet: &HarvestFleet,
    control: Option<&HarvestSqlite>,
    exec: ExecutionId,
) -> Result<HarvestSqlite, AutumnError> {
    match control {
        Some(control) => super::slots::exec_file(fleet, control, exec).await,
        None => super::slots::exec_slot_file(fleet, exec)
            .await
            .unwrap_or_else(|| Err(no_control())),
    }
}

/// The file of a start in slot mode. A standby process has no `control`,
/// and still serves a start on a slot file.
async fn start_route_file(
    fleet: &HarvestFleet,
    control: Option<&HarvestSqlite>,
    workflow_name: &str,
    route: super::slots::StartRoute<'_>,
) -> Result<HarvestSqlite, AutumnError> {
    let opened = match control {
        Some(control) => Some(super::slots::start_file(fleet, control, workflow_name, route).await),
        None => super::slots::start_slot_file(fleet, workflow_name, route).await,
    };
    // A slot of another host takes the start through the inbox, and its
    // owner applies it, as a webhook start does. The client gets the answer
    // of the owner, so it needs no retry on another host.
    opened.map_or_else(
        || Err(no_control()),
        |opened| {
            opened
                .or_else(|refusal| fleet.forward_to_owner(refusal))
                .map_err(map_error)
        },
    )
}

/// The core routes, on the control Harvest or on one tenant.
fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    // A route that reads no query parameter refuses one. A Postgres client
    // may send `?after=` or `?event_type=` here. Answering it with the full,
    // unfiltered body would look like success (#2489).
    let no_query = middleware::from_fn(refuse_query_parameters);
    Router::new()
        .route("/health", get(health))
        .route("/health/live", get(health_live))
        .route("/health/ready", get(health_ready))
        .route("/workflows", get(list_workflows))
        .route(
            "/workflows/registered",
            get(list_registered).route_layer(no_query.clone()),
        )
        .route(
            "/workflows/{id}",
            get(get_workflow).route_layer(no_query.clone()),
        )
        .route("/workflows/{id}/history", get(get_history))
        .route("/workflows/{id}/result", get(get_result))
        .route(
            "/workflows/{id}/cancel",
            post(cancel).route_layer(no_query.clone()),
        )
        .route(
            "/workflows/{id}/terminate",
            post(terminate).route_layer(no_query.clone()),
        )
        .route("/workflows/{id}/signal/{signal_name}", post(signal))
        .route(
            "/workflows/{id}/query/{query_name}",
            get(query_get)
                .post(query_post)
                .route_layer(no_query.clone()),
        )
        .route("/workflows/{id}/update/{update_name}", post(update))
        .route(
            "/workflows/{workflow_name}/start",
            post(start).route_layer(no_query.clone()),
        )
        .route(
            "/workflows/{workflow_name}/signal-with-start",
            post(signal_with_start).route_layer(no_query.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}",
            get(get_by_id).route_layer(no_query.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/result",
            get(get_result_by_id),
        )
        // `matchit` binds no empty last segment. These two shapes reach a
        // handler only through their own routes, so they answer the Postgres
        // `400`, not the catch-all `501` (issue #1353).
        .route(
            "/workflows/by-id/{workflow_name}",
            get(by_id_without_id).post(by_id_without_id),
        )
        .route(
            "/workflows/by-id/{workflow_name}/",
            get(by_id_with_empty_id).route_layer(no_query),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}",
            post(signal_by_id),
        )
        .merge(super::answers::routes(flags))
        .merge(super::workers::routes())
        .merge(read_routes(flags))
        .merge(super::archived_history::routes(flags))
        .merge(super::streams::routes(flags))
        .merge(super::ops::routes(flags))
        .merge(super::queue_metrics::routes())
        .merge(super::admission::routes(flags))
        .merge(super::dags::routes(flags))
        .merge(super::pause::routes(flags))
        .merge(super::triage::routes(flags))
        .merge(super::dead_letters::routes(flags))
        .merge(super::activities::routes(flags))
        .merge(super::reset::routes())
        .merge(super::fork_rerun::routes(flags))
        .merge(super::batch::routes(flags))
        .merge(super::calendars::routes(flags))
        .merge(super::circuits::routes(flags))
        .merge(super::gates::routes(flags))
        .merge(super::completion_triggers::routes(flags))
        .merge(super::completion_callbacks::routes(flags))
        .merge(super::rate_limits::routes(flags))
        .merge(super::schedule_history::routes(flags))
        .merge(super::schedule_forecast::routes())
        .merge(super::schedule_backfill::routes())
        .merge(super::ui::routes(flags))
        .merge(super::handlers::routes(flags))
        .merge(super::admin_reads::routes(flags))
        .merge(super::shards::routes(flags))
        .merge(super::queues::routes(flags))
        .merge(super::task_priority::routes(flags))
        .merge(super::eligibility::routes(flags))
        .merge(super::build_routing::routes(flags))
        .merge(super::status::routes(flags))
        .merge(super::version_reads::routes(flags))
        // `AppBuilder::nest` drops a nested fallback, so a catch-all route
        // stands in for it. A static or a parameter route still wins.
        .route("/{*rest}", any(not_ported))
}

/// The read routes of issue #2468. See [`super::reads`].
///
/// Summaries, logs, awaitables and diagnose are admin routes on Postgres. The same
/// gate guards them here. A route that reads no query key refuses one, as
/// the core routes do.
fn read_routes(flags: &HarvestApiState) -> Router<ApiState> {
    use super::reads;
    let no_query = middleware::from_fn(refuse_query_parameters);
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/workflows/count", get(reads::count))
        .route(
            "/workflows/summaries",
            get(reads::summaries).route_layer(admin.clone()),
        )
        .route(
            "/workflows/registered/{name}/schema",
            get(reads::registered_schema).route_layer(no_query.clone()),
        )
        .route(
            "/workflows/registered/{name}/interface",
            get(reads::registered_interface).route_layer(no_query.clone()),
        )
        .route("/workflows/{id}/children", get(reads::children))
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/children",
            get(reads::children_by_id),
        )
        .route("/workflows/{id}/tree", get(reads::tree))
        .route(
            "/workflows/{id}/run-chain",
            get(reads::run_chain_route).route_layer(no_query.clone()),
        )
        .route(
            "/workflows/{id}/timeline",
            get(reads::timeline).route_layer(no_query.clone()),
        )
        .route(
            "/workflows/{id}/logs",
            get(reads::logs).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/awaitables",
            get(reads::awaitables)
                .route_layer(no_query.clone())
                .route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/diagnose",
            get(reads::diagnose)
                .route_layer(no_query.clone())
                .route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/stack",
            get(reads::stack).route_layer(no_query.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/stack",
            get(reads::stack_by_id).route_layer(no_query),
        )
        .route("/workflows/{id}/history/export", get(reads::history_export))
        .route("/admin/history/exports", get(reads::history_exports))
        .route(
            "/admin/history/export-sample",
            get(reads::history_sample).route_layer(admin),
        )
}

// ── Path segments ────────────────────────────────────────────────────────────
//
// Each handler names its segments. A tenant route also carries `{tenant}`,
// which a tuple extractor would count as one more segment.

#[derive(Deserialize)]
struct IdParams {
    id: String,
}

#[derive(Deserialize)]
pub(super) struct NameParams {
    pub(super) workflow_name: String,
}

#[derive(Deserialize)]
struct ByIdParams {
    workflow_name: String,
    workflow_id: String,
}

#[derive(Deserialize)]
pub(super) struct SignalParams {
    pub(super) id: String,
    pub(super) signal_name: String,
}

#[derive(Deserialize)]
struct ByIdSignalParams {
    workflow_name: String,
    workflow_id: String,
    signal_name: String,
}

#[derive(Deserialize)]
struct QueryParams {
    id: String,
    query_name: String,
}

#[derive(Deserialize)]
pub(super) struct UpdateParams {
    pub(super) id: String,
    pub(super) update_name: String,
}

// ── Errors ───────────────────────────────────────────────────────────────────

/// The HTTP form of a backend error.
pub(super) fn map_error(error: HarvestSqliteError) -> AutumnError {
    match sqlite_error(error) {
        Ok(error) => map_sqlite_error(error),
        Err(error) => error,
    }
}

/// The SQLite error inside `error`, or the HTTP form of any other error.
fn sqlite_error(error: HarvestSqliteError) -> Result<SqliteError, AutumnError> {
    Err(match error {
        HarvestSqliteError::Sqlite(error) => return Ok(error),
        HarvestSqliteError::InvalidInput(_) | HarvestSqliteError::InvalidSignal(_) => {
            AutumnError::bad_request_msg(error.to_string())
        }
        // The fleet gives the status of a tenant key and an open. A bad key
        // is `400`. A missing tenant is `404`. A tenant in a delete is `410`.
        HarvestSqliteError::Fleet(error) => {
            let status = error.http_status();
            AutumnError::service_unavailable_msg(error.to_string()).with_status(status)
        }
        // No driver answered a front write in time, or the file is between
        // two drivers. The client retries.
        // A write that waits for the replica committed here, but the replica
        // does not hold it yet. The client retries.
        HarvestSqliteError::FrontTimeout { .. }
        | HarvestSqliteError::NotDurable { .. }
        | HarvestSqliteError::DrivenElsewhere { retry: true, .. } => {
            let _ = RETRY_AFTER.try_with(|retry| retry.set(Some(super::front::RETRY_AFTER_SECS)));
            AutumnError::service_unavailable_msg(error.to_string())
        }
        // The driver of the file refused a front write with this status.
        HarvestSqliteError::Remote { status, message } => {
            let status = StatusCode::from_u16(status).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
            AutumnError::service_unavailable_msg(message).with_status(status)
        }
        other => AutumnError::service_unavailable_msg(other.to_string()),
    })
}

/// Note the shed `decision` for the route layer, and give the `429`
/// error of `message`. The layer then answers the Postgres body and
/// `Retry-After`.
fn note_shed(decision: autumn_harvest::load_shed::ShedDecision, message: String) -> AutumnError {
    let _ = LOAD_SHED.try_with(|shed| shed.set(Some(decision)));
    AutumnError::bad_request_msg(message).with_status(StatusCode::TOO_MANY_REQUESTS)
}

/// The HTTP form of a SQLite error.
fn map_sqlite_error(error: SqliteError) -> AutumnError {
    let message = error.to_string();
    match error {
        // Another host may own the slot of the file now. The fleet answers
        // its own fence with this status.
        SqliteError::Fenced { .. } => AutumnError::service_unavailable_msg(message)
            .with_status(StatusCode::MISDIRECTED_REQUEST),
        SqliteError::ExecutionNotFound(_)
        | SqliteError::WorkflowIdNotFound { .. }
        | SqliteError::UnknownWorkflow(_)
        | SqliteError::QueryNotFound { .. }
        | SqliteError::UpdateHandlerNotFound { .. }
        | SqliteError::ScheduleNotFound(_)
        | SqliteError::CalendarNotFound(_)
        | SqliteError::ActivityTaskNotFound { .. }
        | SqliteError::UnknownDag(_) => AutumnError::not_found_msg(message),
        // The Postgres activity routes answer a state conflict as a `400`
        // body with status `409`. A tenant conflict names the key that the
        // caller sent, never a run, as on Postgres (issue #1977).
        SqliteError::ActivityTaskConflict(_) | SqliteError::TenantConflict { .. } => {
            AutumnError::bad_request_msg(message).with_status(StatusCode::CONFLICT)
        }
        // Postgres answers an erase refusal and a build routing conflict
        // with the bare `Config` text and status `409`.
        SqliteError::EraseRefused(text) | SqliteError::BuildRoutingConflict(text) => {
            AutumnError::bad_request_msg(text).with_status(StatusCode::CONFLICT)
        }
        // A paused DAG schedule or a full run limit is a `409` on Postgres.
        SqliteError::AlreadyExists { .. }
        | SqliteError::WorkflowNotRunning { .. }
        | SqliteError::WorkflowPaused { .. }
        | SqliteError::UpdateBuildIncompatible { .. }
        | SqliteError::PauseRefused { .. }
        | SqliteError::CalendarExists(_)
        | SqliteError::DagTriggerRejected { .. }
        | SqliteError::FairnessCapReached(_) => AutumnError::conflict_msg(message),
        // A handler error and a replay that diverges are `400` on Postgres.
        SqliteError::BlankWorkflowId
        | SqliteError::InvalidTenant(_)
        | SqliteError::InvalidFairnessKey(_)
        | SqliteError::InvalidSignal(_)
        | SqliteError::InvalidSearchAttribute(_)
        | SqliteError::InvalidFilter(_)
        | SqliteError::UpdateInputInvalid { .. }
        | SqliteError::SignalPayloadInvalid { .. }
        | SqliteError::WorkflowInputInvalid { .. }
        | SqliteError::PayloadTooDeep { .. }
        | SqliteError::QueryFailed { .. }
        | SqliteError::NonDeterministic { .. }
        | SqliteError::RetryChainTooDeep { .. }
        | SqliteError::DeferrableStart { .. }
        | SqliteError::PauseReasonTooLong { .. }
        | SqliteError::InvalidPause(_)
        | SqliteError::InvalidBatch(_)
        | SqliteError::BuiltInCalendar(_)
        | SqliteError::InvalidGate(_)
        | SqliteError::InvalidAdmission(_) => AutumnError::bad_request_msg(message),
        // A shed start is `429` on Postgres. The route layer gives it the
        // Postgres body and `Retry-After`.
        SqliteError::LoadShed {
            queue,
            oldest_pending_age_secs,
            retry_after_secs,
        } => note_shed(
            autumn_harvest::load_shed::ShedDecision {
                queue,
                oldest_pending_age_secs,
                retry_after_secs,
            },
            message,
        ),
        // A full gate cap is `429` on Postgres.
        SqliteError::GateLimitReached { .. } => {
            AutumnError::bad_request_msg(message).with_status(StatusCode::TOO_MANY_REQUESTS)
        }
        // A route with no flat body answers a quota refusal with this 429
        // shape, as Postgres does.
        SqliteError::QuotaExceeded {
            workflow_name,
            key,
            resource,
            limit,
            current,
        } => {
            let mut details = std::collections::HashMap::new();
            details.insert("workflow_name".to_owned(), vec![workflow_name]);
            details.insert("key".to_owned(), vec![key]);
            details.insert("resource".to_owned(), vec![resource.as_str().to_owned()]);
            details.insert("limit".to_owned(), vec![limit.to_string()]);
            details.insert("current".to_owned(), vec![current.to_string()]);
            AutumnError::validation(details).with_status(StatusCode::TOO_MANY_REQUESTS)
        }
        SqliteError::PayloadTooLarge { .. } | SqliteError::BatchTooLarge(_) => {
            AutumnError::bad_request_msg(message).with_status(StatusCode::PAYLOAD_TOO_LARGE)
        }
        SqliteError::UpdateRejected { .. }
        | SqliteError::UpdateFailed { .. }
        | SqliteError::UpdateHistoryCapReached { .. } => AutumnError::unprocessable_msg(message),
        SqliteError::QueryTimedOut { .. } => {
            AutumnError::bad_request_msg(message).with_status(StatusCode::REQUEST_TIMEOUT)
        }
        // A terminal run with no stable answer is `HistoryUnavailable` on
        // Postgres (issue #612).
        SqliteError::QueryUnavailable { .. } => {
            AutumnError::bad_request_msg(message).with_status(StatusCode::GONE)
        }
        SqliteError::UpdateTimedOut { .. } => {
            AutumnError::service_unavailable_msg(message).with_status(StatusCode::GATEWAY_TIMEOUT)
        }
        // A panicked query handler is an engine fault, and a storage error
        // is safe to retry. Postgres answers both with `503`. An admission
        // gate refusal is the Postgres `503` of the manual and the DAG
        // trigger, with the text of the core error. A mint with no id of its
        // slot is the Postgres `503` of a start: a retry mints new ids.
        SqliteError::QueryPanicked { .. }
        | SqliteError::MintExhausted { .. }
        | SqliteError::AdmissionBlocked { .. }
        | SqliteError::DatabaseLocked { .. }
        | SqliteError::Sqlite(_)
        | SqliteError::TaskFailed { .. } => AutumnError::service_unavailable_msg(message),
        _ => AutumnError::internal_server_error_msg(message),
    }
}

pub(super) fn parse_exec(raw: &str) -> Result<ExecutionId, AutumnError> {
    crate::api::parse_execution_id(raw)
}

/// A JSON body that may be empty. An empty body is `T::default()`.
pub(super) fn optional_body<T: Default + for<'de> Deserialize<'de>>(
    body: &Bytes,
) -> Result<T, AutumnError> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(body)
        .map_err(|error| AutumnError::bad_request_msg(format!("invalid JSON body: {error}")))
}

/// Refuse each request field that this backend cannot honour.
pub(super) fn refuse_unsupported(fields: &[(&str, bool)]) -> Result<(), AutumnError> {
    let set: Vec<&str> = fields
        .iter()
        .filter_map(|(name, present)| present.then_some(*name))
        .collect();
    if set.is_empty() {
        return Ok(());
    }
    Err(AutumnError::bad_request_msg(format!(
        "not supported on the SQLite backend: {} (autumn-harvest#{EPIC_ISSUE})",
        set.join(", ")
    )))
}

/// Refuse a request that carries any query parameter.
pub(super) async fn refuse_query_parameters(
    request: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    let Some(query) = request.uri().query().filter(|query| !query.is_empty()) else {
        return next.run(request).await;
    };
    let keys: Vec<&str> = query
        .split('&')
        .filter_map(|pair| pair.split('=').next())
        .filter(|key| !key.is_empty())
        .collect();
    AutumnError::bad_request_msg(format!(
        "not supported on the SQLite backend: query parameter {} (autumn-harvest#2489)",
        keys.join(", ")
    ))
    .into_response()
}

pub(super) async fn not_ported() -> Response {
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(json!({
            "error": "not available on the SQLite backend yet",
            "backend": "sqlite",
            "issue": format!("https://github.com/autumn-foundation/autumn-harvest/issues/{EPIC_ISSUE}"),
        })),
    )
        .into_response()
}

// ── Health ───────────────────────────────────────────────────────────────────

async fn health(State(state): State<ApiState>) -> Response {
    match state.handle() {
        Ok(handle) => Json(json!({
            "status": "ok",
            "backend": "sqlite",
            "path": handle.path().display().to_string(),
        }))
        .into_response(),
        Err(error) => error.into_response(),
    }
}

/// `GET /health/live`. It does no I/O, as on Postgres. This backend never
/// drains.
async fn health_live() -> Json<Value> {
    Json(json!({ "alive": true, "draining": false }))
}

/// `GET /health/ready`. The replica is ready once the driver runs and the
/// Harvest file answers a read. The body keeps the Postgres fields.
async fn health_ready(State(state): State<ApiState>) -> Response {
    // A tenant route reads the tenant's own file. The control file does not
    // decide whether a tenant is ready.
    let handle = state.handle().ok();
    let reachable = match &handle {
        Some(handle) => Some(matches!(
            tokio::time::timeout(READY_BUDGET, handle.ping()).await,
            Ok(Ok(()))
        )),
        None => None,
    };
    let mut reasons = Vec::new();
    if handle.is_none() {
        reasons.push("runtime_not_started");
    }
    if reachable == Some(false) {
        reasons.push("database_unreachable");
    }
    let ready = reasons.is_empty();
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(json!({
            "ready": ready,
            "runtime_ready": handle.is_some(),
            "draining": false,
            "database_reachable": reachable,
            "shard_readiness_enforced": false,
            "shard_readiness": null,
            "reasons": reasons,
        })),
    )
        .into_response()
}

// ── Reads ────────────────────────────────────────────────────────────────────

fn stored_json<T: serde::Serialize>(value: &Stored<T>) -> Value {
    value
        .value()
        .and_then(|value| serde_json::to_value(value).ok())
        .unwrap_or(Value::Null)
}

/// One run as a listing shows it. The names follow the Postgres row.
///
/// `start_source` and `start_source_ref` keep the Postgres null rules. A run
/// with no source reads `unknown`, and a run with no reference has no
/// `start_source_ref` key.
pub(super) fn summary_json(summary: &ExecutionSummary) -> Value {
    let mut row = json!({
        "id": stored_json(&summary.exec_id),
        "workflow_name": stored_json(&summary.workflow_name),
        "workflow_id": stored_json(&summary.workflow_id),
        "state": stored_json(&summary.state),
        "started_at": stored_json(&summary.started_at),
        "completed_at": stored_json(&summary.closed_at),
        "search_attrs": stored_json(&summary.search_attributes),
        "memo": stored_json(&summary.memo),
        "nd_blocked_at": stored_json(&summary.nd_blocked_at),
        "nd_block_reason": stored_json(&summary.nd_block_reason),
        // The Postgres column is `NOT NULL DEFAULT 0`. An older file has no
        // column, so it reads `0` too.
        "nd_block_count": summary.nd_block_count.value().copied().unwrap_or(0),
        "start_source": summary.start_source.value().map_or("unknown", String::as_str),
    });
    if let (Value::Object(fields), Some(reference)) = (&mut row, summary.start_source_ref.value()) {
        fields.insert("start_source_ref".into(), Value::from(reference.clone()));
    }
    row
}

fn parse_stored_json(text: &Stored<String>) -> Value {
    text.value()
        .and_then(|text| serde_json::from_str(text).ok())
        .unwrap_or(Value::Null)
}

pub(super) fn execution_json(description: &ExecutionDescription) -> Value {
    let mut execution = summary_json(&description.summary);
    if let Value::Object(fields) = &mut execution {
        fields.insert("input".into(), parse_stored_json(&description.input_json));
        fields.insert("output".into(), parse_stored_json(&description.output_json));
        fields.insert("error".into(), stored_json(&description.error));
        // The triage tags and the hold, as the Postgres row serializes them.
        // Only `triage_note` is left out when it is not set.
        // The verified tenant, as the Postgres row serializes it: only when
        // it is set (issue #1977).
        if let Some(tenant) = description.tenant.value() {
            fields.insert("tenant".into(), Value::from(tenant.clone()));
        }
        fields.insert("owner".into(), stored_json(&description.owner));
        fields.insert("severity".into(), stored_json(&description.severity));
        // The build of the run, as the Postgres row serializes it: `null`
        // for a run that any build runs.
        fields.insert(
            "assigned_build_id".into(),
            stored_json(&description.assigned_build_id),
        );
        if let Some(note) = description.triage_note.value() {
            fields.insert("triage_note".into(), Value::from(note.clone()));
        }
        let hold = [
            (
                "legal_hold_set_at",
                stored_json(&description.legal_hold_set_at),
            ),
            (
                "legal_hold_until",
                stored_json(&description.legal_hold_until),
            ),
            (
                "legal_hold_reason",
                stored_json(&description.legal_hold_reason),
            ),
            (
                "legal_hold_actor",
                stored_json(&description.legal_hold_actor),
            ),
        ];
        for (name, value) in hold {
            fields.insert(name.into(), value);
        }
        // The SLA fields, as the Postgres row serializes them. The budget is
        // the `[seconds, nanoseconds]` pair, and an older file reads no breach.
        let sla = description.sla_ms.value().map_or(Value::Null, |ms| {
            let budget = jiff::SignedDuration::from_millis(*ms);
            autumn_harvest::time::serde_secs_nanos::serialize(
                &budget,
                serde_json::value::Serializer,
            )
            .unwrap_or(Value::Null)
        });
        let breached = description.sla_breached.value().copied().unwrap_or(false);
        let fields_of_sla = [
            ("sla", sla),
            ("sla_deadline_at", stored_json(&description.sla_deadline_at)),
            ("sla_breached", Value::Bool(breached)),
            ("sla_breached_at", stored_json(&description.sla_breached_at)),
        ];
        for (name, value) in fields_of_sla {
            fields.insert(name.into(), value);
        }
    }
    execution
}

/// Whether the legal hold of `description` is active now, as the Postgres
/// describe reports it.
fn legal_hold_now(description: &ExecutionDescription) -> bool {
    autumn_harvest::legal_hold_active(
        description.legal_hold_set_at.value().copied(),
        description.legal_hold_until.value().copied(),
        jiff::Timestamp::now(),
    )
}

/// Query parameters of `GET /workflows`. Unknown keys are refused.
// Each bool is one opt-in query flag, as in the Postgres `WorkflowFilters`.
// An enum would hide the one-to-one map from a query key to a field.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Default)]
struct ListQuery {
    workflow_name: Option<String>,
    workflow_id: Option<String>,
    workflow_id_prefix: Option<String>,
    /// One state, or several separated by commas.
    states: Vec<String>,
    owner: Option<String>,
    severity: Option<String>,
    /// Only runs under an active legal hold, as on Postgres.
    legal_hold: bool,
    /// Only runs that breached their SLA, as on Postgres.
    sla_breached: bool,
    /// Only `RUNNING` runs that a replay divergence blocks, as on Postgres.
    nd_blocked: bool,
    limit: Option<i64>,
    page_size: Option<i64>,
    cursor: Option<ListCursor>,
    /// The cursor of a fan-out list: the position in each file.
    positions: Option<std::collections::BTreeMap<i32, ListCursor>>,
    /// `cursor` or `page_size` asks for the `{ workflows, next_cursor }`
    /// envelope, as on Postgres. Otherwise the body is a bare array.
    paginated: bool,
    /// Only open runs with no event for this many minutes, as on Postgres.
    no_progress_minutes: Option<i64>,
    /// With `no_progress_minutes`, also the runs that sleep on a future
    /// timer.
    include_sleeping: bool,
    /// The keys that the Postgres list parses with the same function. See
    /// [`crate::api::list_keys::parse_list_key`].
    shared: crate::api::WorkflowFilters,
}

/// A blank value counts as absent, as on Postgres.
fn non_blank(value: &str) -> Option<String> {
    let value = value.trim();
    (!value.is_empty()).then(|| value.to_owned())
}

fn parse_count(key: &str, value: &str) -> Result<i64, AutumnError> {
    value
        .trim()
        .parse()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid {key} '{value}'")))
}

impl ListQuery {
    fn parse(raw: Option<&str>) -> Result<Self, AutumnError> {
        let mut query = Self::default();
        for (key, value) in crate::strict_query::decode_or_autumn_error(raw)? {
            match key.as_str() {
                "workflow_name" => query.workflow_name = non_blank(&value),
                "workflow_id" => query.workflow_id = non_blank(&value),
                "workflow_id_prefix" => query.workflow_id_prefix = non_blank(&value),
                "owner" => query.owner = non_blank(&value),
                "severity" => query.severity = non_blank(&value),
                "legal_hold" => query.legal_hold = value.trim().eq_ignore_ascii_case("true"),
                "sla_breached" => query.sla_breached = value.trim().eq_ignore_ascii_case("true"),
                "nd_blocked" => query.nd_blocked = value.trim().eq_ignore_ascii_case("true"),
                "no_progress_minutes" => {
                    // The Postgres parse and its error texts.
                    let minutes = value.parse::<i64>().map_err(|_| {
                        AutumnError::bad_request_msg(format!(
                            "invalid no_progress_minutes '{value}'; expected a positive integer"
                        ))
                    })?;
                    if minutes < 1 {
                        return Err(AutumnError::bad_request_msg(
                            "no_progress_minutes must be >= 1",
                        ));
                    }
                    query.no_progress_minutes = Some(minutes);
                }
                "include_sleeping" => {
                    query.include_sleeping = value.trim().eq_ignore_ascii_case("true");
                }
                "started_after"
                | "started_before"
                | "exec_id_prefix"
                | "order"
                | "failure_cause"
                | "start_source"
                | "min_history_events"
                | "history_bloat_min_events"
                | "search_attr"
                | "search_attr_filter"
                | "filter" => {
                    crate::api::list_keys::parse_list_key(&mut query.shared, &key, &value)?;
                }
                "state" => {
                    // The check is case sensitive, as on Postgres. A state that
                    // no run can have would otherwise list nothing with a `200`.
                    for state in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        if !crate::api::KNOWN_WORKFLOW_STATES.contains(&state) {
                            return Err(AutumnError::bad_request_msg(format!(
                                "unknown workflow state '{state}'; expected one of {:?}",
                                crate::api::KNOWN_WORKFLOW_STATES
                            )));
                        }
                        if !query.states.iter().any(|known| known == state) {
                            query.states.push(state.to_owned());
                        }
                    }
                }
                "limit" => query.limit = Some(parse_count(&key, &value)?),
                // `page_size` wins over `limit` in any order, as on Postgres.
                "page_size" => {
                    query.page_size = Some(parse_count(&key, &value)?);
                    query.paginated = true;
                }
                "cursor" => {
                    query.paginated = true;
                    if let Ok(raw) = value.parse::<i64>() {
                        query.cursor = Some(ListCursor::from_raw(raw));
                    } else {
                        let positions =
                            super::fanout::parse_positions(&value).ok_or_else(|| {
                                AutumnError::bad_request_msg(format!("invalid cursor '{value}'"))
                            })?;
                        query.positions = Some(positions);
                    }
                }
                other => {
                    return Err(AutumnError::bad_request_msg(format!(
                        "unknown or unsupported query parameter '{other}' on the SQLite backend"
                    )));
                }
            }
        }
        crate::api::list_keys::check_filter_anchor(&query.shared)?;
        // `order` asks for the envelope too, as on Postgres.
        query.paginated |= query.shared.paginated;
        Ok(query)
    }

    /// The page size: 50 by default, cut to the range 1 to 200, as on
    /// Postgres.
    fn page_size(&self) -> u32 {
        let size = self
            .page_size
            .or(self.limit)
            .unwrap_or(crate::api::DEFAULT_WORKFLOW_LIMIT)
            .clamp(1, crate::api::MAX_WORKFLOW_LIMIT);
        u32::try_from(size).unwrap_or(1)
    }

    fn into_filter(self) -> ExecutionFilter {
        let mut filter = ExecutionFilter::new();
        filter.limit = Some(self.page_size());
        super::list_filter::apply(&self.shared, &mut filter);
        // The list hides the canary runs unless the filter names a probe,
        // as on Postgres.
        filter.exclude_canaries =
            autumn_harvest::canary::exclude_canary_from_list(self.workflow_name.as_deref());
        filter.workflow_name = self.workflow_name;
        filter.workflow_id = self.workflow_id;
        filter.workflow_id_prefix = self.workflow_id_prefix;
        filter.states = self.states;
        filter.owner = self.owner;
        filter.severity = self.severity;
        filter.legal_hold_at = self.legal_hold.then(jiff::Timestamp::now);
        filter.sla_breached = self.sla_breached;
        filter.nd_blocked = self.nd_blocked;
        filter.before = self.cursor;
        filter.started_after = self.shared.started_after;
        // The Postgres bound is inclusive. A stored start time has whole
        // microseconds, so the next microsecond is the exclusive bound.
        filter.started_before = self.shared.started_before.map(|at| {
            jiff::Timestamp::from_microsecond(at.as_microsecond().saturating_add(1))
                .unwrap_or(jiff::Timestamp::MAX)
        });
        filter.exec_id_prefix = self.shared.exec_id_prefix;
        // The Postgres list reads the cause as a search attribute.
        if let Some(cause) = self.shared.failure_cause {
            filter
                .search_attributes
                .push(("failure_cause".to_owned(), Value::String(cause)));
        }
        filter.start_source = self.shared.start_source;
        filter.min_history_events = self.shared.min_history_events;
        filter.order = match self.shared.order {
            crate::api::WorkflowSortOrder::Desc => ListOrder::NewestFirst,
            crate::api::WorkflowSortOrder::Asc => ListOrder::OldestFirst,
        };
        filter
    }
}

async fn list_workflows(
    State(state): State<ApiState>,
    RawQuery(raw): RawQuery,
) -> Result<Response, AutumnError> {
    let query = ListQuery::parse(raw.as_deref())?;
    crate::api::list_keys::check_discovery_paths(
        query.no_progress_minutes.is_some(),
        query.shared.history_bloat_min_events.is_some(),
        query.paginated,
    )?;
    if let Some(minutes) = query.no_progress_minutes {
        return list_stalled(&state, query, minutes).await;
    }
    if let Some(min_events) = query.shared.history_bloat_min_events {
        return list_bloat(&state, query, min_events).await;
    }
    if super::fanout::expected(&state).len() > 1 {
        return list_files(&state, query).await;
    }
    if query.positions.is_some() {
        return Err(AutumnError::bad_request_msg(
            "a cursor of a slot list cannot page one Harvest file",
        ));
    }
    let paginated = query.paginated;
    let page = state
        .handle()?
        .list(query.into_filter())
        .await
        .map_err(map_error)?;
    let rows: Vec<Value> = page.executions.iter().map(summary_json).collect();
    if paginated {
        let next_cursor = page.next.map(|cursor| cursor.raw().to_string());
        // One file has no shard to miss, so the page is always complete.
        return Ok(Json(json!({
            "workflows": rows,
            "next_cursor": next_cursor,
            "status": "complete",
            "unavailable_shards": [],
        }))
        .into_response());
    }
    Ok(Json(rows).into_response())
}

/// `GET /workflows?no_progress_minutes=N`: the open runs with no event for
/// `minutes`, oldest stall first, as on Postgres.
///
/// The read has no cursor. Each file returns all its matches, and the merge
/// keeps the page size. A file that cannot be read makes the list
/// `partial`, as on Postgres.
async fn list_stalled(
    state: &ApiState,
    query: ListQuery,
    minutes: i64,
) -> Result<Response, AutumnError> {
    let size = usize::try_from(query.page_size()).unwrap_or(usize::MAX);
    let include_sleeping = query.include_sleeping;
    let now = jiff::Timestamp::now();
    let since = now
        .checked_sub(jiff::SignedDuration::from_secs(minutes.saturating_mul(60)))
        .unwrap_or(jiff::Timestamp::MIN);
    let stalled = autumn_harvest_sqlite::StalledQuery {
        filter: query.into_filter(),
        since,
        now,
        include_sleeping,
    };
    let observations = if super::fanout::expected(state).len() > 1 {
        // A slot of another host answers through its owner.
        super::fanout::observe_read(state, |_| {
            super::owned_reads::FileRead::Stalled(stalled.clone())
        })
        .await
    } else {
        let rows = state.handle()?.stalled(stalled).await.map_err(map_error)?;
        vec![crate::shard_fanout::ShardObservation {
            shard_id: 0,
            rows,
            error: None,
        }]
    };
    let mut collected = crate::shard_fanout::collect_fanout_rows(observations);
    // The oldest stall first, as the Postgres merge sorts.
    collected.rows.sort_by(|a, b| {
        a.last_event_at
            .cmp(&b.last_event_at)
            .then_with(|| a.summary.exec_id.value().cmp(&b.summary.exec_id.value()))
    });
    collected.rows.truncate(size);
    let rows: Vec<Value> = collected
        .rows
        .iter()
        .map(|run| stalled_json(run, now))
        .collect();
    Ok(crate::api::fanout_list_json(
        "workflows",
        rows,
        collected.status,
        &collected.unavailable_shards,
    )?
    .into_response())
}

/// `GET /workflows?history_bloat_min_events=N`: the live runs with at
/// least `N` events, the largest history first, as on Postgres.
///
/// The read has no cursor. Each file returns its largest histories, up to
/// the page size. The merge sorts them as one list and keeps the page size.
/// A file that cannot be read makes the list `partial`, as on Postgres.
async fn list_bloat(
    state: &ApiState,
    query: ListQuery,
    min_events: u64,
) -> Result<Response, AutumnError> {
    let size = usize::try_from(query.page_size()).unwrap_or(usize::MAX);
    let bloat = autumn_harvest_sqlite::BloatQuery {
        filter: query.into_filter(),
        min_events,
    };
    let observations = if super::fanout::expected(state).len() > 1 {
        // A slot of another host answers through its owner.
        super::fanout::observe_read(state, |_| {
            super::owned_reads::FileRead::Bloat(bloat.clone())
        })
        .await
    } else {
        let rows = state
            .handle()?
            .history_bloat(bloat)
            .await
            .map_err(map_error)?;
        vec![crate::shard_fanout::ShardObservation {
            shard_id: 0,
            rows,
            error: None,
        }]
    };
    let mut collected = crate::shard_fanout::collect_fanout_rows(observations);
    autumn_harvest_sqlite::sort_bloat_runs(&mut collected.rows);
    collected.rows.truncate(size);
    let rows: Vec<Value> = collected
        .rows
        .iter()
        .map(|run| {
            let mut row = summary_json(&run.summary);
            if let Value::Object(fields) = &mut row {
                fields.insert("history_event_count".into(), json!(run.history_event_count));
            }
            row
        })
        .collect();
    Ok(crate::api::fanout_list_json(
        "workflows",
        rows,
        collected.status,
        &collected.unavailable_shards,
    )?
    .into_response())
}

/// The list row of a stalled run: the run and the three stall fields, as
/// the Postgres `StalledWorkflowRow` serializes them.
fn stalled_json(run: &autumn_harvest_sqlite::StalledRun, now: jiff::Timestamp) -> Value {
    let mut row = summary_json(&run.summary);
    if let Value::Object(fields) = &mut row {
        if let Some(at) = run.last_event_at {
            let age = std::time::Duration::try_from(now - at).map_or(0.0, |d| d.as_secs_f64());
            fields.insert("last_event_at".into(), json!(at));
            fields.insert("last_event_age_seconds".into(), json!(age));
        }
        fields.insert("stall_reason".into(), json!(run.reason));
    }
    row
}

/// `GET /workflows` over the files of slot mode.
///
/// Each file reads one page from its own position. A merge then takes the
/// newest rows of all the pages, and keeps the order of each file. So the
/// cursor holds the position of each file, and a page walk returns each
/// run once. A file that cannot be read makes the list `partial`, as on
/// Postgres. Its position stays, so a later page reads it again.
async fn list_files(state: &ApiState, query: ListQuery) -> Result<Response, AutumnError> {
    if query.cursor.is_some() {
        return Err(AutumnError::bad_request_msg(
            "a cursor of one Harvest file cannot page the slot files",
        ));
    }
    let paginated = query.paginated;
    let size = usize::try_from(query.page_size()).unwrap_or(usize::MAX);
    let positions = query.positions.clone().unwrap_or_default();
    let base = query.into_filter();
    let order = base.order;
    // A slot of another host answers through its owner.
    let pages = super::fanout::observe_read(state, |shard| {
        let mut filter = base.clone();
        filter.before = positions.get(&shard).copied();
        super::owned_reads::FileRead::List(filter)
    })
    .await;
    let observations = super::fanout::map_rows(pages, |shard, page| (shard, page));
    let collected = crate::shard_fanout::collect_fanout_rows(observations);
    let (rows, next) = super::fanout::merge_pages(collected.rows, positions, size, order);
    let rows: Vec<Value> = rows.iter().map(summary_json).collect();
    if paginated {
        return Ok(Json(json!({
            "workflows": rows,
            "next_cursor": next,
            "status": collected.status,
            "unavailable_shards": collected.unavailable_shards,
        }))
        .into_response());
    }
    Ok(crate::api::fanout_list_json(
        "workflows",
        rows,
        collected.status,
        &collected.unavailable_shards,
    )?
    .into_response())
}

/// `GET /workflows/registered`: the Postgres record of each workflow, sorted
/// by name.
async fn list_registered(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    let records: Vec<autumn_harvest::info::RegisteredWorkflowRecord> = handle
        .workflow_names()
        .iter()
        .filter_map(|name| handle.workflow_info(name))
        .map(autumn_harvest::info::RegisteredWorkflowRecord::from_info)
        .collect();
    serde_json::to_value(records)
        .map(Json)
        .map_err(|error| AutumnError::internal_server_error_msg(error.to_string()))
}

/// The route template of the describe read, for its decode audit row.
const DESCRIBE_ROUTE: &str = "GET /workflows/{id}";

/// The route template of the history page, for its decode audit row.
const HISTORY_ROUTE: &str = "GET /workflows/{id}/history";

/// The audit route of a decoded result read, as on Postgres.
const RESULT_ROUTE: &str = "GET /workflows/{id}/result";

/// `GET /workflows/{id}`: the run and its first 100 events, as on Postgres.
///
/// With `decoder`, the events and the carry-over decode, and the outcome
/// counts each envelope.
async fn describe_json(
    handle: &HarvestSqlite,
    exec: ExecutionId,
    decoder: Option<&PayloadCodecs>,
) -> Result<(Value, LossyDecodeOutcome), AutumnError> {
    let description = handle.describe(exec).await.map_err(map_error)?;
    let page_size = u32::try_from(crate::api::DEFAULT_HISTORY_PAGE).unwrap_or(u32::MAX);
    let page = handle
        .history_page(exec, HistoryFilter::new().limit(page_size))
        .await
        .map_err(map_error)?;
    let parent = handle.parent(exec).await.map_err(map_error)?;
    let mut outcome = LossyDecodeOutcome::default();
    let mut events: Vec<Value> = page
        .events
        .iter()
        .filter_map(|paged| serde_json::to_value(&paged.event).ok())
        .collect();
    if let Some(codecs) = decoder {
        for event in &mut events {
            outcome = outcome.merged(codecs.decode_value_lossy(event));
        }
    }
    let mut execution = execution_json(&description);
    if let Some(codecs) = decoder {
        outcome = outcome.merged(decode_execution_fields(codecs, &mut execution));
    }
    let mut body = json!({
        "parent_id": parent.map(|parent| parent.to_string()),
        "execution": execution,
        "history": events,
        "external_handoffs": [],
        "history_truncated": page.next.is_some(),
        "history_endpoint": format!("/workflows/{exec}/history"),
        "legal_hold": legal_hold_now(&description),
    });
    // The first event carries the schedule carry-over, as on Postgres.
    if let Some(autumn_harvest::WorkflowEvent::WorkflowStarted {
        last_completion_result,
        last_error,
        scheduled_time,
        ..
    }) = page.events.first().map(|paged| &paged.event)
        && let Value::Object(fields) = &mut body
    {
        let mut carryover = last_completion_result.clone();
        let mut last_error = last_error.clone();
        if let Some(codecs) = decoder {
            if let Some(value) = carryover.as_mut() {
                outcome = outcome.merged(codecs.decode_value_lossy(value));
            }
            if let Some(error) = last_error.as_mut() {
                outcome = outcome.merged(crate::api::decode_error_field(codecs, error));
            }
        }
        let optional = [
            ("last_completion_result", carryover),
            ("last_error", last_error.map(Value::from)),
            (
                "scheduled_time",
                scheduled_time.and_then(|at| serde_json::to_value(at).ok()),
            ),
        ];
        for (name, value) in optional {
            if let Some(value) = value {
                fields.insert(name.into(), value);
            }
        }
    }
    Ok((body, outcome))
}

/// The run fields of a describe body, as the shared decode reads them.
///
/// A `null` cell is a field that the run does not have, so it skips the
/// decode. An error that is not text is no error string.
pub(super) struct ExecutionBody<'a>(pub(super) &'a mut Value);

impl ExecutionBody<'_> {
    fn cell(&mut self, name: &str) -> Option<&mut Value> {
        self.0.get_mut(name).filter(|cell| !cell.is_null())
    }
}

impl crate::api::RunPayloadFields for ExecutionBody<'_> {
    fn input_cell(&mut self) -> Option<&mut Value> {
        self.cell("input")
    }

    fn output_cell(&mut self) -> Option<&mut Value> {
        self.cell("output")
    }

    fn memo_cell(&mut self) -> Option<&mut Value> {
        self.cell("memo")
    }

    fn search_attrs_value(&mut self) -> Option<&mut Value> {
        self.cell("search_attrs")
    }

    fn error_text(&mut self) -> Option<&mut String> {
        match self.0.get_mut("error") {
            Some(Value::String(error)) => Some(error),
            _ => None,
        }
    }
}

/// Decode the response copy of the run fields of a describe body with the
/// shared rule of both backends. See [`crate::api::decode_run_payload_fields`].
pub(super) fn decode_execution_fields(
    codecs: &PayloadCodecs,
    execution: &mut Value,
) -> LossyDecodeOutcome {
    crate::api::decode_run_payload_fields(&mut ExecutionBody(execution), codecs)
}

/// The describe body of `exec`. A decoded read writes its audit row.
async fn describe_audited(
    state: &ApiState,
    handle: &HarvestSqlite,
    exec: ExecutionId,
    headers: &HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Value, AutumnError> {
    let decoder = super::decode::decoder(state, session).await;
    let (body, outcome) = describe_json(handle, exec, decoder.as_ref()).await?;
    super::decode::audit_decoded(state, headers, exec, DESCRIBE_ROUTE, outcome).await;
    Ok(body)
}

async fn get_workflow(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Json<Value>, AutumnError> {
    let exec = parse_exec(&id)?;
    let handle = state.handle()?;
    Ok(Json(
        describe_audited(&state, &handle, exec, &headers, session).await?,
    ))
}

/// Set `X-Harvest-Execution-Id` to the run that a by-id route resolved, as
/// on Postgres. It is set on an error too.
pub(super) fn with_execution_id(mut response: Response, exec: ExecutionId) -> Response {
    if let Ok(value) = axum::http::HeaderValue::from_str(&exec.to_string()) {
        response.headers_mut().insert(
            axum::http::HeaderName::from_static(crate::api::HEADER_EXECUTION_ID),
            value,
        );
    }
    response
}

/// The response of a by-id route: the delegate's answer with the header.
pub(super) fn by_id_response<T: IntoResponse>(
    out: Result<T, AutumnError>,
    exec: ExecutionId,
) -> Response {
    with_execution_id(
        out.map_or_else(IntoResponse::into_response, IntoResponse::into_response),
        exec,
    )
}

/// Resolve a business key for a by-id route. An empty id is the Postgres
/// `400`, before any lookup (issue #1353).
pub(super) async fn resolve_key(
    handle: &HarvestSqlite,
    workflow_name: &str,
    workflow_id: &str,
) -> Result<ExecutionId, AutumnError> {
    if workflow_id.is_empty() {
        return Err(AutumnError::bad_request_msg(
            "workflow_id must not be empty",
        ));
    }
    handle
        .resolve_by_id(workflow_name, workflow_id)
        .await
        .map_err(map_error)
}

async fn get_by_id(
    State(state): State<ApiState>,
    Path(ByIdParams {
        workflow_name,
        workflow_id,
    }): Path<ByIdParams>,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    let exec = resolve_key(&handle, &workflow_name, &workflow_id).await?;
    // The Postgres by-id route delegates to the describe route, so its
    // audit row names that route.
    Ok(by_id_response(
        describe_audited(&state, &handle, exec, &headers, session)
            .await
            .map(Json),
        exec,
    ))
}

/// `/workflows/by-id/{workflow_name}` with no id segment. The body is the
/// Postgres guard body.
async fn by_id_without_id() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "error": "workflow_id is required",
            "detail": "address the business-id form as /workflows/by-id/{workflow_name}/{workflow_id}",
        })),
    )
        .into_response()
}

/// `/workflows/by-id/{workflow_name}/`: an empty id, as on Postgres.
async fn by_id_with_empty_id() -> AutumnError {
    AutumnError::bad_request_msg("workflow_id must not be empty")
}

/// `GET /workflows/{id}/history`. It follows the Postgres cursor contract:
/// `after`, `limit` and `event_type`. Like Postgres, it ignores other keys.
async fn get_history(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Json<Value>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw.as_deref())?;
    let exec = parse_exec(&id)?;
    let (limit, after, event_types) = crate::api::parse_workflow_history_query(&pairs)?;
    let decoder = super::decode::decoder(&state, session).await;
    let mut filter = HistoryFilter::new()
        .after(after)
        .limit(u32::try_from(limit).unwrap_or(u32::MAX));
    filter.event_types = event_types;
    let page = state
        .handle()?
        .history_page(exec, filter)
        .await
        .map_err(map_error)?;
    let mut outcome = LossyDecodeOutcome::default();
    let events: Vec<Value> = page
        .events
        .iter()
        .map(|paged| {
            let (event_type, mut data) = match serde_json::to_value(&paged.event) {
                Ok(Value::Object(mut fields)) => (
                    fields.remove("type").unwrap_or(Value::Null),
                    fields.remove("data").unwrap_or_else(|| json!({})),
                ),
                _ => (Value::Null, json!({})),
            };
            // One bad envelope degrades to a marker, and the page still
            // answers `200`, as on Postgres.
            if let Some(codecs) = decoder.as_ref() {
                outcome = outcome.merged(codecs.decode_value_lossy(&mut data));
            }
            json!({
                "id": paged.id,
                "event_id": paged.event_id,
                "timestamp": paged.recorded_at,
                "type": event_type,
                "data": data,
            })
        })
        .collect();
    super::decode::audit_decoded(&state, &headers, exec, HISTORY_ROUTE, outcome).await;
    Ok(Json(json!({
        "events": events,
        "next_cursor": page.next.map(|cursor| cursor.to_string()),
        "total_events": page.total_events,
        "last_event_id": page.last_event_id,
    })))
}

/// `GET /workflows/{id}/result`. It keeps the Postgres polling contract.
///
/// A run that is not terminal answers `204` with `Retry-After: 1`. A
/// terminal run answers the compact form. The read follows the
/// continue-as-new chain and the workflow retry chain. `wait` polls the file,
/// because SQLite has no `LISTEN`.
async fn get_result(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Response, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw.as_deref())?;
    let exec = parse_exec(&id)?;
    let wait = crate::api::parse_workflow_result_wait_query(
        &pairs,
        state.flags.workflow_result_max_wait(),
    )?;
    let decoder = super::decode::decoder(&state, session).await;
    let read = ResultRead {
        exec,
        wait,
        decoder: decoder.as_ref(),
    };
    result_response(&state, &state.handle()?, &headers, read).await
}

/// One result read: the requested run, the wait and the codecs of the
/// caller, if it may decode.
struct ResultRead<'a> {
    exec: ExecutionId,
    wait: Duration,
    decoder: Option<&'a PayloadCodecs>,
}

/// The answer of `GET /workflows/{id}/result`.
///
/// A caller who may decode gets the output and the error decoded, as the
/// Postgres `respond_with_workflow_result` gives them. A read that meets an
/// envelope writes one audit row. Its target is the requested run, as on
/// Postgres.
async fn result_response(
    state: &ApiState,
    handle: &HarvestSqlite,
    headers: &HeaderMap,
    read: ResultRead<'_>,
) -> Result<Response, AutumnError> {
    let ResultRead {
        exec,
        wait,
        decoder,
    } = read;
    let deadline = Instant::now() + wait;
    let mut from = exec;
    loop {
        let walk = handle.chain_result(from).await.map_err(map_error)?;
        // A chain past its hop bound answers the run it reached at once, as
        // the Postgres zero-wait read does. A long poll answers `204`.
        if walk.exhausted && !wait.is_zero() {
            return Ok(crate::api::workflow_result_pending_response());
        }
        if walk.exhausted || walk.result.is_terminal() {
            let mut result = walk.result;
            if let Some(codecs) = decoder {
                let outcome = crate::api::decode_workflow_result_fields(&mut result, codecs);
                super::decode::audit_decoded(state, headers, exec, RESULT_ROUTE, outcome).await;
            }
            return Ok((StatusCode::OK, Json(result)).into_response());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(crate::api::workflow_result_pending_response());
        }
        // The next poll resumes at the run that this one reached.
        from = walk.last;
        tokio::time::sleep(remaining.min(RESULT_POLL)).await;
    }
}

async fn get_result_by_id(
    State(state): State<ApiState>,
    Path(ByIdParams {
        workflow_name,
        workflow_id,
    }): Path<ByIdParams>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Response, AutumnError> {
    // Only a bad encoding is a `400` before the lookup, as on Postgres. The
    // `wait` check runs after it, so its `400` carries the header.
    let pairs = crate::strict_query::decode_or_autumn_error(raw.as_deref())?;
    let handle = state.handle()?;
    let exec = resolve_key(&handle, &workflow_name, &workflow_id).await?;
    let answer = match crate::api::parse_workflow_result_wait_query(
        &pairs,
        state.flags.workflow_result_max_wait(),
    ) {
        Ok(wait) => {
            let decoder = super::decode::decoder(&state, session).await;
            let read = ResultRead {
                exec,
                wait,
                decoder: decoder.as_ref(),
            };
            result_response(&state, &handle, &headers, read).await
        }
        Err(error) => Err(error),
    };
    Ok(by_id_response(answer, exec))
}

// ── Writes ───────────────────────────────────────────────────────────────────

/// `POST /workflows/{workflow_name}/start`. The names follow the Postgres
/// request. Each option that this backend cannot honour is refused.
#[derive(Debug, Default, Deserialize)]
struct SqliteStartBody {
    workflow_id: Option<String>,
    input: Option<Value>,
    memo: Option<Value>,
    search_attrs: Option<serde_json::Map<String, Value>>,
    reuse_policy: Option<String>,
    queue: Option<String>,
    execution_timeout_secs: Option<i64>,
    sla_secs: Option<i64>,
    conflict_policy: Option<String>,
    start_at: Option<Value>,
    delay: Option<String>,
    batch_key: Option<String>,
    batch_max_size: Option<usize>,
    batch_max_wait: Option<String>,
    completion_callbacks: Option<Value>,
    /// The ambient headers of the run, as the Postgres body takes them.
    context_headers: Option<std::collections::HashMap<String, String>>,
    priority: Option<autumn_harvest::types::Priority>,
    fairness_key: Option<String>,
    idempotency_key: Option<String>,
    shard_id: Option<i32>,
    residency_key: Option<String>,
}

impl SqliteStartBody {
    fn refuse_unsupported(&self) -> Result<(), AutumnError> {
        refuse_unsupported(&[
            (
                "execution_timeout_secs",
                self.execution_timeout_secs.is_some(),
            ),
            ("sla_secs", self.sla_secs.is_some()),
            ("conflict_policy", self.conflict_policy.is_some()),
            ("start_at", self.start_at.is_some()),
            ("delay", self.delay.is_some()),
            ("batch_key", self.batch_key.is_some()),
            ("batch_max_size", self.batch_max_size.is_some()),
            ("batch_max_wait", self.batch_max_wait.is_some()),
            ("shard_id", self.shard_id.is_some()),
            ("residency_key", self.residency_key.is_some()),
        ])
    }
}

/// The Postgres `422` of a completion-callback target that the SSRF policy
/// refuses. A start, a live fork and a rerun answer it.
pub(super) fn rejected_callback_target(
    url: &str,
    rejection: &autumn_harvest::completion_callback::SsrfRejection,
) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({
            "error": "completion callback target rejected",
            "url": url,
            "rejection": rejection,
        })),
    )
        .into_response()
}

/// Check the per-run callback targets of a start against the allowlist of
/// the app, as the Postgres start route does.
///
/// Returns the audit summary and the Postgres answer of a refusal: `400`
/// for a list that does not decode, `422` for a refused target.
fn callback_targets_refusal(state: &ApiState, raw: Value) -> Option<(&'static str, Response)> {
    use autumn_harvest::completion_callback::{
        CallbackTargetsError, parse_and_validate_callback_targets,
    };
    let policy = state.flags.completion_callback_ssrf_policy();
    match parse_and_validate_callback_targets(raw, &policy) {
        Ok(_) => None,
        Err(CallbackTargetsError::Malformed(message)) => Some((
            "malformed completion_callbacks",
            (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "malformed completion_callbacks",
                    "message": message,
                })),
            )
                .into_response(),
        )),
        Err(CallbackTargetsError::Rejected { url, rejection }) => Some((
            "completion callback target rejected",
            rejected_callback_target(&url, &rejection),
        )),
    }
}

/// A refused write as its Postgres response.
///
/// A schema violation is the Postgres `400` with `violations`: the
/// workflow's `input_schema` (issue #373) or a signal's `arg_schema` (issue
/// #610). Every other error goes through [`map_error`].
pub(super) fn write_error(error: HarvestSqliteError) -> Response {
    let (message, violations) = match error {
        HarvestSqliteError::InvalidInput(violations) => ("input validation failed", violations),
        HarvestSqliteError::InvalidSignal(violations) => {
            ("signal payload validation failed", violations)
        }
        HarvestSqliteError::Sqlite(SqliteError::UpdateInputInvalid { violations, .. }) => {
            ("update payload validation failed", violations)
        }
        // A `reject_duplicate` start names the run it collided with.
        HarvestSqliteError::Sqlite(SqliteError::AlreadyExists {
            existing_exec_id,
            existing_state,
        }) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "existing_execution_id": existing_exec_id.to_string(),
                    "existing_state": existing_state,
                })),
            )
                .into_response();
        }
        // A quota refusal is the flat Postgres `429` body of the start route.
        HarvestSqliteError::Sqlite(SqliteError::QuotaExceeded {
            workflow_name,
            key,
            resource,
            limit,
            current,
        }) => {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                Json(crate::api::quota_exceeded_body(
                    &workflow_name,
                    &key,
                    resource,
                    limit,
                    current,
                )),
            )
                .into_response();
        }
        // Conflicting admission options get the flat Postgres `400` body.
        HarvestSqliteError::Sqlite(SqliteError::InvalidAdmission(message)) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": message }))).into_response();
        }
        // An admission gate refusal is the Postgres `503` body of the start
        // routes.
        HarvestSqliteError::Sqlite(SqliteError::AdmissionBlocked { gate_id, reason }) => {
            return admission_blocked(gate_id, &reason);
        }
        other => return map_error(other).into_response(),
    };
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": message, "violations": violations })),
    )
        .into_response()
}

/// The Postgres `503` body of a start that an admission gate refuses.
pub(super) fn admission_blocked(gate_id: uuid::Uuid, reason: &str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "error": "admission blocked",
            "gate_id": gate_id.to_string(),
            "reason": reason,
        })),
    )
        .into_response()
}

/// `terminate_if_running` ends another caller's run, so it needs an admin.
/// A caller without admin access gets the Postgres `401`.
async fn require_admin_for_policy(
    state: &ApiState,
    policy: Option<&str>,
    session: Option<Session>,
) -> Result<(), AutumnError> {
    if policy == Some("terminate_if_running")
        && !crate::api::has_harvest_admin_access(&state.flags, session).await
    {
        return Err(AutumnError::unauthorized_msg("authentication required"));
    }
    Ok(())
}

/// A signal error. A run that is not running is the Postgres `400`, not the
/// `409` of the other writes.
fn signal_error(error: HarvestSqliteError) -> Response {
    match error {
        HarvestSqliteError::Sqlite(error @ SqliteError::WorkflowNotRunning { .. }) => {
            AutumnError::bad_request_msg(error.to_string()).into_response()
        }
        other => write_error(other),
    }
}

/// `POST /workflows/{workflow_name}/start`.
///
/// A reserved workflow type gets `403` first, before the body parses and
/// before the registry check (issue #2972). Only an engine call starts such
/// a type.
///
/// Each later outcome writes the Postgres `workflow.start` row. An unknown
/// type, a DAG, an empty id, a bad reuse policy and a refused admission each
/// write a failed row. Each admission writes a succeeded row.
pub(super) async fn start(
    State(state): State<ApiState>,
    Path(NameParams { workflow_name }): Path<NameParams>,
    session: Option<axum::Extension<Session>>,
    verified: Option<axum::Extension<crate::tenant::VerifiedTenant>>,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> Result<Response, AutumnError> {
    let caller = Caller::of(&headers, &state);
    let route = audit_route(&state, START_ROUTE);
    let refusal = caller.refusal(
        autumn_harvest::audit::OP_WORKFLOW_START,
        Some(&workflow_name),
        &route,
    );
    if let Some(response) =
        crate::api::refuse_reserved_workflow_type(&state.flags, &workflow_name, &refusal).await
    {
        return Ok(response);
    }
    let tenant = verified.map(|axum::Extension(tenant)| tenant.as_str().to_owned());
    let request =
        match start_body(&state, &headers, &workflow_name, tenant.as_deref(), &body).await? {
            Ok(request) => request,
            Err(replayed) => return Ok(replayed),
        };
    let handle = state.handle()?;
    // The `Idempotency-Key` header wins over the body field. Both pass the
    // Postgres checks, so an empty, long or reserved key is a `400` (issue
    // #808). A key dedups the start on its file.
    let idempotency_key = match crate::api::extract_start_idempotency_header_key(&headers) {
        Err(response) => return Ok(response),
        Ok(Some(key)) => Some(key),
        Ok(None) => {
            match crate::api::validate_start_idempotency_key(request.idempotency_key.clone(), false)
            {
                Err(response) => return Ok(response),
                Ok(key) => key,
            }
        }
    };
    let audit = WriteAudit {
        operation: autumn_harvest::audit::OP_WORKFLOW_START,
        route: START_ROUTE,
        key: idempotency_key.as_deref(),
    };
    if let Some((summary, error)) =
        plain_workflow_refusal(&handle, &workflow_name, PlainVerb::Start)
    {
        audit
            .refuse(&state, &headers, &workflow_name, summary)
            .await;
        return Err(error);
    }
    // A retry of a committed keyed start returns its run before each check
    // of a fresh start, as the Postgres committed-replay probe does. A
    // later deployment can tighten a check, and the retry creates no work.
    let replay = Replay::new(&handle, &workflow_name, tenant.as_deref());
    if let Some(response) = replay.reply(&state, &headers, &audit).await {
        return Ok(response);
    }
    if let Err(response) = crate::api::reject_empty_workflow_id(request.workflow_id.as_deref()) {
        let summary = "empty workflow_id";
        audit
            .refuse(&state, &headers, &workflow_name, summary)
            .await;
        return Ok(response);
    }
    request.refuse_unsupported()?;
    let session = session.map(|axum::Extension(session)| session);
    require_admin_for_policy(&state, request.reuse_policy.as_deref(), session).await?;
    let reuse_policy = match crate::api::parse_reuse_policy(request.reuse_policy.as_deref()) {
        Ok(policy) => policy,
        Err(error) => {
            let summary = "invalid reuse policy";
            audit
                .refuse(&state, &headers, &workflow_name, summary)
                .await;
            return Err(error);
        }
    };
    let input = request.input.unwrap_or(Value::Null);
    // Postgres checks the callback targets after the input schema. So an
    // input that breaks its schema skips this check, and the admission
    // answers the schema `400`. The run stores the targets as given.
    if let Some(raw) = &request.completion_callbacks
        && handle.validate_input(&workflow_name, &input).is_ok()
        && let Some((summary, response)) = callback_targets_refusal(&state, raw.clone())
    {
        audit
            .refuse(&state, &headers, &workflow_name, summary)
            .await;
        return Ok(response);
    }
    let mut options = StartOptions::new().reuse_policy(reuse_policy);
    options.workflow_id = request.workflow_id;
    options.memo = request.memo;
    options.search_attributes = request.search_attrs.unwrap_or_default();
    options.completion_callbacks = request.completion_callbacks;
    options.context_headers = request.context_headers;
    // The run stores the queue of the body. A body with no queue runs on
    // `default`. A Postgres start takes the first declared queue, which is
    // `default` unless the code declares another queue first.
    options.queue = request.queue;
    // The run stores its priority and fairness key, as on Postgres. Each
    // activity task copies the priority, and the task market claims by
    // both. The runtime checks the key with the Postgres rules.
    options.priority = request.priority;
    options.fairness_key = request.fairness_key;
    // The binding layer sets the verified tenant, and the new run keeps it.
    // The body cannot set a tenant (issue #1977).
    options.tenant = tenant;
    // The route records the `api` source, as the Postgres start route does.
    // A held start keeps it until its fire.
    options.start_source = Some(autumn_harvest::StartSource::Api);
    // An API create sheds on load, as on Postgres. The webhook and connector
    // triggers keep the default, so they never shed.
    options.load_shed = true;
    let keyed = idempotency_key.is_some();
    options.idempotency_key = idempotency_key.clone();
    let admitted = handle
        .admit_with_state(&workflow_name, input, options)
        .await;
    if let Some(row) = start_row(&workflow_name, &admitted) {
        audit.write(&state, &headers, &row).await?;
    }
    Ok(admitted_reply(&workflow_name, admitted, keyed))
}

/// The body of a start request.
///
/// A body that does not parse still replays the committed run of its
/// header key, as on Postgres. Only the header can name the key of a
/// malformed body. `Ok(Err)` holds the answer of that replay. `Err` is the
/// body error.
async fn start_body(
    state: &ApiState,
    headers: &axum::http::HeaderMap,
    workflow_name: &str,
    tenant: Option<&str>,
    body: &Bytes,
) -> Result<Result<SqliteStartBody, Response>, AutumnError> {
    let error = match optional_body(body) {
        Ok(request) => return Ok(Ok(request)),
        Err(error) => error,
    };
    let (Ok(handle), Ok(Some(key))) = (
        state.handle(),
        crate::api::extract_start_idempotency_header_key(headers),
    ) else {
        return Err(error);
    };
    let audit = WriteAudit {
        operation: autumn_harvest::audit::OP_WORKFLOW_START,
        route: START_ROUTE,
        key: Some(&key),
    };
    let replay = Replay::new(&handle, workflow_name, tenant);
    replay
        .reply(state, headers, &audit)
        .await
        .map(Err)
        .ok_or(error)
}

/// The committed-replay read of one keyed start request.
struct Replay<'a> {
    handle: &'a HarvestSqlite,
    workflow_name: &'a str,
    /// The verified tenant of the caller. A claim on a run of another
    /// tenant is a miss.
    tenant: Option<&'a str>,
}

impl<'a> Replay<'a> {
    const fn new(
        handle: &'a HarvestSqlite,
        workflow_name: &'a str,
        tenant: Option<&'a str>,
    ) -> Self {
        Self {
            handle,
            workflow_name,
            tenant,
        }
    }

    /// The `200` answer of a live claim of the key of `audit`, with its
    /// `succeeded` audit row. `None` on a miss, or for a request with no
    /// key.
    ///
    /// A failed read is a miss, as on Postgres. The start then runs every
    /// check, and its own transaction reads the claim again.
    async fn reply(
        &self,
        state: &ApiState,
        headers: &axum::http::HeaderMap,
        audit: &WriteAudit<'_>,
    ) -> Option<Response> {
        let mut options = StartOptions::new();
        options.idempotency_key = Some(audit.key?.to_owned());
        options.tenant = self.tenant.map(str::to_owned);
        let started = self
            .handle
            .replayed_start(self.workflow_name, &options)
            .await
            .ok()??;
        let admitted = Ok(super::driver::Admitted::replayed(started));
        if let Some(row) = start_row(self.workflow_name, &admitted) {
            audit.record(state, headers, &row).await;
        }
        Some(admitted_reply(self.workflow_name, admitted, true))
    }
}

/// Start a run, or hold it, and answer the Postgres start response.
///
/// The webhook and connector triggers call it (issue #2471). The start
/// route shares its answer, so they answer one shape.
///
/// The start writes the `workflow.start` audit row that the Postgres start
/// route writes for the trigger. A `succeeded` row that fails to write
/// answers `503`, as on Postgres.
#[cfg(any(feature = "webhooks", feature = "connectors"))]
pub(super) async fn start_reply(
    handle: &HarvestSqlite,
    workflow_name: &str,
    input: Value,
    options: StartOptions,
    trigger: &TriggerAudit<'_>,
) -> Response {
    let keyed = options.idempotency_key.is_some();
    let key = options.idempotency_key.clone();
    let admitted = handle.admit_with_state(workflow_name, input, options).await;
    let audit = WriteAudit {
        operation: autumn_harvest::audit::OP_WORKFLOW_START,
        route: START_ROUTE,
        key: key.as_deref(),
    };
    if let Some(row) = start_row(workflow_name, &admitted)
        && let Err(error) = audit.write_trigger(trigger, &row).await
    {
        return error.into_response();
    }
    admitted_reply(workflow_name, admitted, keyed)
}

/// The Postgres start response of one admission.
///
/// A start that a debounce, a batch or a throttle holds answers `202`, with
/// the Postgres body. A `keyed` start also sends `started_fresh` and
/// `deduplicated`, as on Postgres.
fn admitted_reply(
    workflow_name: &str,
    admitted: Result<super::driver::Admitted, HarvestSqliteError>,
    keyed: bool,
) -> Response {
    let admitted = match admitted {
        Ok(admitted) => admitted,
        Err(error) => return write_error(error),
    };
    match (admitted.admission, admitted.started) {
        (Admission::Debounced(held), _) => (
            StatusCode::ACCEPTED,
            Json(json!({
                "debounced": true,
                "workflow_name": workflow_name,
                "workflow_id": held.workflow_id,
                "debounce_key": held.debounce_key,
                "fire_at": held.fire_at.to_string(),
                "pending_count": held.pending_count,
            })),
        )
            .into_response(),
        (Admission::Batched(batch), Some(started)) => (
            StatusCode::CREATED,
            Json(json!({
                "batched": true,
                "flushed": true,
                "execution_id": started.outcome.to_string(),
                "workflow_name": workflow_name,
                "workflow_id": batch.workflow_id,
                "state": started.state,
            })),
        )
            .into_response(),
        (Admission::Batched(batch), None) => (
            StatusCode::ACCEPTED,
            Json(json!({
                "batched": true,
                "flushed": false,
                "workflow_name": workflow_name,
                "workflow_id": batch.workflow_id,
                "batch_key": batch.batch_key,
                "fire_at": batch.fire_at.to_string(),
                "pending_count": batch.pending_count,
                "max_size": batch.max_size,
            })),
        )
            .into_response(),
        (Admission::Throttled(held), _) => (
            StatusCode::ACCEPTED,
            Json(json!({
                "throttled": true,
                "workflow_name": workflow_name,
                "workflow_id": held.workflow_id,
                "throttle_key": held.throttle_key,
                "deferred_at": held.deferred_at.to_string(),
            })),
        )
            .into_response(),
        (Admission::Started(outcome), started) => {
            let status = if outcome.created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            };
            let (state, workflow_id) = started.map_or_else(
                || ("RUNNING".to_owned(), None),
                |s| (s.state, s.workflow_id),
            );
            let mut body = json!({
                "execution_id": outcome.exec_id.to_string(),
                "workflow_name": workflow_name,
                "workflow_id": workflow_id,
                "state": state,
            });
            // Postgres sends `started_fresh` and `deduplicated` only for an
            // idempotency key, or `started_fresh` for a `conflict_policy`.
            // This backend refuses a `conflict_policy`, so only a key adds
            // them. A keyed attach is `false` and `false`, as on Postgres.
            if keyed {
                body["started_fresh"] = json!(outcome.created);
                body["deduplicated"] = json!(outcome.deduplicated);
            }
            (status, Json(body)).into_response()
        }
        (other, _) => {
            AutumnError::internal_server_error_msg(format!("unknown admission {other:?}"))
                .into_response()
        }
    }
}

/// The body of `POST /workflows/{workflow_name}/signal-with-start`.
#[derive(Debug, Deserialize)]
struct SignalWithStartBody {
    workflow_id: String,
    #[serde(default)]
    start_input: Option<Value>,
    signal_name: String,
    #[serde(default)]
    signal_payload: Option<Value>,
    #[serde(default)]
    id_reuse_policy: Option<String>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    queue: Option<String>,
    #[serde(default)]
    memo: Option<Value>,
    #[serde(default)]
    search_attrs: Option<Value>,
    #[serde(default)]
    execution_timeout_secs: Option<i64>,
}

/// `POST /workflows/{workflow_name}/signal-with-start`.
///
/// A reserved signal name or workflow type gets `403` first, before any
/// key check and before any start (issue #2972). The request names its run
/// by business id, so the refusal names the by-id answer route.
///
/// Each later outcome writes the Postgres `workflow.signal_with_start` row,
/// in the Postgres order of the checks.
#[allow(clippy::too_many_lines)] // each Postgres refusal runs in its own order
async fn signal_with_start(
    State(state): State<ApiState>,
    Path(NameParams { workflow_name }): Path<NameParams>,
    session: Option<axum::Extension<Session>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<SignalWithStartBody>,
) -> Result<Response, AutumnError> {
    let caller = Caller::of(&headers, &state);
    let route = audit_route(&state, SIGNAL_WITH_START_ROUTE);
    let refusal = crate::api::RefusalAudit {
        idempotency_key: body.idempotency_key.as_deref(),
        ..caller.refusal(
            autumn_harvest::audit::OP_WORKFLOW_SIGNAL_WITH_START,
            Some(&workflow_name),
            &route,
        )
    };
    if let Some(response) = crate::api::refuse_reserved_signal(
        &state.flags,
        &body.signal_name,
        crate::api::AnswerRouteForm::BusinessId,
        &refusal,
    )
    .await
    {
        return Ok(response);
    }
    if let Some(response) =
        crate::api::refuse_reserved_workflow_type(&state.flags, &workflow_name, &refusal).await
    {
        return Ok(response);
    }
    let audit = WriteAudit {
        operation: autumn_harvest::audit::OP_WORKFLOW_SIGNAL_WITH_START,
        route: SIGNAL_WITH_START_ROUTE,
        key: body.idempotency_key.as_deref(),
    };
    let session = session.map(|axum::Extension(session)| session);
    if let Err(error) =
        require_admin_for_policy(&state, body.id_reuse_policy.as_deref(), session).await
    {
        let summary = "unauthorized: terminate_if_running requires admin access";
        audit
            .refuse(&state, &headers, &workflow_name, summary)
            .await;
        return Err(error);
    }
    let handle = state.handle()?;
    if let Some((summary, error)) =
        plain_workflow_refusal(&handle, &workflow_name, PlainVerb::SignalWithStart)
    {
        audit
            .refuse(&state, &headers, &workflow_name, summary)
            .await;
        return Err(error);
    }
    if let Some(response) = body
        .idempotency_key
        .as_deref()
        .and_then(crate::api::reject_reserved_idempotency_key)
    {
        return Ok(response);
    }
    refuse_unsupported(&[
        ("memo", body.memo.is_some()),
        ("search_attrs", body.search_attrs.is_some()),
        (
            "execution_timeout_secs",
            body.execution_timeout_secs.is_some(),
        ),
    ])?;
    let reuse_policy = match crate::api::parse_reuse_policy(body.id_reuse_policy.as_deref()) {
        Ok(policy) => policy,
        Err(error) => {
            let summary = "invalid id_reuse_policy";
            audit
                .refuse(&state, &headers, &workflow_name, summary)
                .await;
            return Err(error);
        }
    };
    if let Err(response) = crate::api::reject_empty_workflow_id(Some(&body.workflow_id)) {
        let summary = "empty workflow_id";
        audit
            .refuse(&state, &headers, &workflow_name, summary)
            .await;
        return Ok(response);
    }
    let request = SignalWithStartParams {
        workflow_name: workflow_name.clone(),
        workflow_id: body.workflow_id.clone(),
        input: body.start_input.unwrap_or(Value::Null),
        reuse_policy,
        signal_name: body.signal_name,
        signal_payload: body.signal_payload.unwrap_or(Value::Null),
        idempotency_key: body.idempotency_key.clone(),
        queue: body.queue,
        start_source: None,
        start_source_ref: None,
        load_shed: true, // an API create sheds on load, as on Postgres
    };
    let result = handle.signal_with_start_state(request).await;
    if let Some(row) = signal_with_start_row(&workflow_name, &result) {
        audit.write(&state, &headers, &row).await?;
    }
    Ok(signal_with_start_answer(&workflow_name, &body.workflow_id, result).0)
}

/// Run a signal-with-start, and answer the Postgres response.
///
/// The webhook and connector triggers call it (issue #2471). The route
/// shares its answer. The runtime checks the start input when the call
/// starts a run, and the signal payload, as Postgres does.
///
/// The call writes the `workflow.signal_with_start` audit row that the
/// Postgres route writes for the trigger. A `succeeded` row that fails to
/// write answers `503`, as on Postgres.
#[cfg(any(feature = "webhooks", feature = "connectors"))]
pub(super) async fn signal_with_start_reply(
    handle: &HarvestSqlite,
    request: SignalWithStartParams,
    trigger: &TriggerAudit<'_>,
) -> Response {
    let workflow_name = request.workflow_name.clone();
    let workflow_id = request.workflow_id.clone();
    let key = request.idempotency_key.clone();
    let result = handle.signal_with_start_state(request).await;
    let audit = WriteAudit {
        operation: autumn_harvest::audit::OP_WORKFLOW_SIGNAL_WITH_START,
        route: SIGNAL_WITH_START_ROUTE,
        key: key.as_deref(),
    };
    if let Some(row) = signal_with_start_row(&workflow_name, &result)
        && let Err(error) = audit.write_trigger(trigger, &row).await
    {
        return error.into_response();
    }
    signal_with_start_answer(&workflow_name, &workflow_id, result).0
}

/// Run a signal-with-start, and answer the Postgres response with the text
/// of a failure. The post-terminal undo route audits that text (issue
/// #3049).
pub(super) async fn signal_with_start_outcome(
    handle: &HarvestSqlite,
    request: SignalWithStartParams,
) -> (Response, Option<String>) {
    let workflow_name = request.workflow_name.clone();
    let workflow_id = request.workflow_id.clone();
    let result = handle.signal_with_start_state(request).await;
    signal_with_start_answer(&workflow_name, &workflow_id, result)
}

/// The Postgres response of one signal-with-start, with the text of a
/// failure.
fn signal_with_start_answer(
    workflow_name: &str,
    workflow_id: &str,
    result: Result<super::driver::Started<SignalWithStartOutcome>, HarvestSqliteError>,
) -> (Response, Option<String>) {
    let started = match result {
        Ok(started) => started,
        Err(error) => {
            let text = error.to_string();
            return (write_error(error), Some(text));
        }
    };
    let outcome = started.outcome;
    let status = if outcome.started_fresh {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let response = (
        status,
        Json(json!({
            "execution_id": outcome.exec_id.to_string(),
            "workflow_name": workflow_name,
            "workflow_id": workflow_id,
            "state": started.state,
            "started_fresh": outcome.started_fresh,
            "signal_delivered": outcome.signal_delivered,
        })),
    )
        .into_response();
    (response, None)
}

/// The exactly-once key: the `Idempotency-Key` header, then the
/// `idempotency_key` query parameter. A blank header is a `400`, as on
/// Postgres, so a client that asked for exactly-once never silently gets
/// at-least-once.
fn idempotency_key(
    headers: &axum::http::HeaderMap,
    raw_query: Option<&str>,
) -> Result<Option<String>, Box<Response>> {
    let key =
        raw_idempotency_key(headers, raw_query).map_err(|error| Box::new(error.into_response()))?;
    // The `conn:` namespace belongs to the engine, as on Postgres.
    if let Some(response) = key
        .as_deref()
        .and_then(crate::api::reject_reserved_idempotency_key)
    {
        return Err(Box::new(response));
    }
    Ok(key)
}

/// The key as the request carries it, before the namespace check.
pub(super) fn raw_idempotency_key(
    headers: &axum::http::HeaderMap,
    raw_query: Option<&str>,
) -> Result<Option<String>, AutumnError> {
    if let Some(value) = headers.get("idempotency-key") {
        let key = value
            .to_str()
            .ok()
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .ok_or_else(|| {
                AutumnError::bad_request_msg("the Idempotency-Key header must not be blank")
            })?;
        return Ok(Some(key.to_owned()));
    }
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query)?;
    for (key, value) in pairs {
        if key != "idempotency_key" {
            return Err(AutumnError::bad_request_msg(format!(
                "unknown query parameter '{key}'"
            )));
        }
        if !value.trim().is_empty() {
            return Ok(Some(value));
        }
    }
    Ok(None)
}

/// The route template of the SQLite signal route, as on Postgres.
const SIGNAL_ROUTE: &str = "POST /workflows/{id}/signal/{signal_name}";

/// The route template of the SQLite by-id signal route, as on Postgres.
const SIGNAL_BY_ID_ROUTE: &str =
    "POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}";

/// The route template of the SQLite start route, as on Postgres.
const START_ROUTE: &str = "POST /workflows/{workflow_name}/start";

/// The route template of the SQLite signal-with-start route, as on Postgres.
const SIGNAL_WITH_START_ROUTE: &str = "POST /workflows/{workflow_name}/signal-with-start";

/// The route of an audit row. A tenant request names its tenant in the
/// route, as the schedule rows do.
pub(super) fn audit_route(state: &ApiState, route: &str) -> String {
    let tenant = state
        .handle()
        .ok()
        .and_then(|handle| handle.tenant().map(ToString::to_string));
    super::ops::tenant_route(route, tenant.as_deref())
}

/// The caller fields of an audit row: the actor, the source and the request
/// id.
pub(super) struct Caller {
    pub(super) actor: String,
    pub(super) source: String,
    pub(super) request_id: Option<String>,
}

impl Caller {
    /// The caller of `headers`, as `crate::api::audit_context` reads it.
    pub(super) fn of(headers: &axum::http::HeaderMap, state: &ApiState) -> Self {
        let (actor, source, request_id) = crate::api::audit_context(headers, &state.flags);
        Self {
            actor,
            source,
            request_id,
        }
    }

    /// The audit fields of a refusal on a workflow target.
    pub(super) fn refusal<'a>(
        &'a self,
        operation: &'a str,
        target_id: Option<&'a str>,
        route: &'a str,
    ) -> crate::api::RefusalAudit<'a> {
        crate::api::RefusalAudit {
            request_id: self.request_id.as_deref(),
            ..crate::api::RefusalAudit::workflow(
                &self.actor,
                operation,
                target_id,
                route,
                &self.source,
            )
        }
    }
}

/// `POST /workflows/{id}/signal/{signal_name}`. The MCP `signal_{wf}` tool
/// calls it too.
///
/// A reserved signal name gets `403` first, before the id parses and before
/// the key is read (issue #2972). The refusal writes one failed
/// `workflow.signal` row to the audit store of the file.
pub(super) async fn signal(
    State(state): State<ApiState>,
    Path(SignalParams { id, signal_name }): Path<SignalParams>,
    RawQuery(raw): RawQuery,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> Result<Response, AutumnError> {
    let caller = Caller::of(&headers, &state);
    let route = audit_route(&state, SIGNAL_ROUTE);
    let refusal = caller.refusal(autumn_harvest::audit::OP_WORKFLOW_SIGNAL, Some(&id), &route);
    if let Some(response) = crate::api::refuse_reserved_signal(
        &state.flags,
        &signal_name,
        crate::api::AnswerRouteForm::Execution,
        &refusal,
    )
    .await
    {
        return Ok(response);
    }
    let key = match idempotency_key(&headers, raw.as_deref()) {
        Ok(key) => key,
        Err(response) => return Ok(*response),
    };
    let payload: Value = optional_body::<Option<Value>>(&body)?.unwrap_or(Value::Null);
    let audit = WriteAudit {
        operation: autumn_harvest::audit::OP_WORKFLOW_SIGNAL,
        route: SIGNAL_ROUTE,
        key: key.as_deref(),
    };
    let exec = match parse_exec(&id) {
        Ok(exec) => exec,
        Err(error) => {
            audit
                .refuse(&state, &headers, &id, "malformed execution id")
                .await;
            return Err(error);
        }
    };
    let handle = state.handle()?;
    let delivered = deliver_to_exec(&handle, exec, &signal_name, payload, key.clone()).await;
    if let Some(row) = delivered.row() {
        audit.write(&state, &headers, &row).await?;
    }
    Ok(delivered.response)
}

/// Deliver one signal to `exec`, and answer the Postgres `SignalAck`.
///
/// The generic signal route and the answer routes share it, so both answer
/// one shape. The outcome keeps the error text of a refused delivery and
/// the run that took the signal, for an audit row. The caller checks the
/// name and the key first.
pub(super) async fn deliver_to_exec(
    handle: &HarvestSqlite,
    exec: ExecutionId,
    signal_name: &str,
    payload: Value,
    key: Option<String>,
) -> Delivered {
    let routed = match handle.signal_routed(exec, signal_name, payload, key).await {
        Ok(routed) => routed,
        Err(error) => {
            let text = delivery_error_text(&error);
            return Delivered {
                response: signal_error(error),
                error: Some(text),
                run: Some(exec),
            };
        }
    };
    // The fields of the Postgres `SignalAck`. `routed_execution_id` names the
    // live retry of a failed run (issue #843), and is absent otherwise.
    let mut ack = json!({
        "ok": true,
        "signal_delivered": routed.delivered,
    });
    if routed.exec != exec
        && let Value::Object(fields) = &mut ack
    {
        fields.insert("routed_execution_id".into(), routed.exec.to_string().into());
    }
    Delivered {
        response: (StatusCode::ACCEPTED, Json(ack)).into_response(),
        error: None,
        run: Some(routed.exec),
    }
}

/// The audit text of a refused delivery. A payload that fails its schema
/// keeps the Postgres summary.
fn delivery_error_text(error: &HarvestSqliteError) -> String {
    if matches!(error, HarvestSqliteError::InvalidSignal(_)) {
        return SIGNAL_SCHEMA_FAILED.to_owned();
    }
    error.to_string()
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}`.
///
/// A reserved signal name gets `403` first, before the business id
/// resolves (issue #2972). A forge against an unknown id then gets `403`,
/// not `404`.
async fn signal_by_id(
    State(state): State<ApiState>,
    Path(ByIdSignalParams {
        workflow_name,
        workflow_id,
        signal_name,
    }): Path<ByIdSignalParams>,
    RawQuery(raw): RawQuery,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> Result<Response, AutumnError> {
    let caller = Caller::of(&headers, &state);
    let route = audit_route(&state, SIGNAL_BY_ID_ROUTE);
    let target_id = format!("{workflow_name}/{workflow_id}");
    let refusal = caller.refusal(
        autumn_harvest::audit::OP_WORKFLOW_SIGNAL,
        Some(&target_id),
        &route,
    );
    if let Some(response) = crate::api::refuse_reserved_signal(
        &state.flags,
        &signal_name,
        crate::api::AnswerRouteForm::BusinessId,
        &refusal,
    )
    .await
    {
        return Ok(response);
    }
    let key = match idempotency_key(&headers, raw.as_deref()) {
        Ok(key) => key,
        Err(response) => return Ok(*response),
    };
    let payload: Value = optional_body::<Option<Value>>(&body)?.unwrap_or(Value::Null);
    if workflow_id.is_empty() {
        return Err(AutumnError::bad_request_msg(
            "workflow_id must not be empty",
        ));
    }
    let signal = ByIdSignal {
        workflow_name: &workflow_name,
        workflow_id: &workflow_id,
        signal_name: &signal_name,
        payload,
        key: key.clone(),
    };
    let delivered = deliver_by_key(&state.handle()?, signal).await;
    // A resolved key delivers through the execution route on Postgres, so
    // its row names that route. A key with no run names the by-id route.
    let (route, row) = delivered.row().map_or_else(
        || {
            let summary = "business-id resolution failed";
            let row = Row::failed(Some(target_id), summary, false);
            (SIGNAL_BY_ID_ROUTE, row)
        },
        |row| (SIGNAL_ROUTE, row),
    );
    let audit = WriteAudit {
        operation: autumn_harvest::audit::OP_WORKFLOW_SIGNAL,
        route,
        key: key.as_deref(),
    };
    audit.write(&state, &headers, &row).await?;
    Ok(delivered.response)
}

/// One signal to the run of a `(workflow_name, workflow_id)` key.
pub(super) struct ByIdSignal<'a> {
    pub(super) workflow_name: &'a str,
    pub(super) workflow_id: &'a str,
    pub(super) signal_name: &'a str,
    pub(super) payload: Value,
    pub(super) key: Option<String>,
}

/// Deliver one signal by business id, and answer the Postgres by-id
/// `SignalAck`.
///
/// The by-id signal route and the by-id answer routes share it. The
/// outcome keeps the error text of a refused delivery and its run, for an
/// audit row. A key with no run has no run in the outcome.
pub(super) async fn deliver_by_key(handle: &HarvestSqlite, signal: ByIdSignal<'_>) -> Delivered {
    // `execution_id` and the header name the run that the key resolves to,
    // as on Postgres (issue #805). The driver resolves it in the command that
    // delivers, so the answer names the run that governed the delivery. The
    // run that took the signal can differ: a failed run hands it to its live
    // retry (issue #843).
    let keyed = match handle
        .signal_by_key(
            signal.workflow_name,
            signal.workflow_id,
            signal.signal_name,
            signal.payload,
            signal.key,
        )
        .await
    {
        Ok(keyed) => keyed,
        Err(error) => {
            let text = error.to_string();
            return Delivered {
                response: map_error(error).into_response(),
                error: Some(text),
                run: None,
            };
        }
    };
    let delivery = match (keyed.delivery, keyed.resolved) {
        (Ok(delivery), _) => delivery,
        (Err(error), Some(resolved)) => {
            let text = delivery_error_text(&error);
            return Delivered {
                response: with_execution_id(signal_error(error), resolved),
                error: Some(text),
                run: Some(resolved),
            };
        }
        (Err(error), None) => {
            let text = error.to_string();
            return Delivered {
                response: signal_error(error),
                error: Some(text),
                run: None,
            };
        }
    };
    let resolved = keyed.resolved.unwrap_or(delivery.exec_id);
    let mut ack = json!({
        "execution_id": resolved.to_string(),
        "ok": true,
        "signal_delivered": delivery.delivered,
    });
    if delivery.delivered
        && delivery.exec_id != resolved
        && let Value::Object(fields) = &mut ack
    {
        fields.insert(
            "routed_execution_id".into(),
            delivery.exec_id.to_string().into(),
        );
    }
    let response = with_execution_id((StatusCode::ACCEPTED, Json(ack)).into_response(), resolved);
    Delivered {
        response,
        error: None,
        run: Some(delivery.exec_id),
    }
}

/// The body of cancel and terminate. Both take an optional reason.
#[derive(Debug, Default, Deserialize)]
struct ReasonBody {
    reason: Option<String>,
}

/// The reason of a cancel or terminate `body`. An empty body has none.
///
/// # Errors
///
/// Returns `400` for a body that is not the JSON object. No audit row
/// records it, as the Postgres extractor writes none.
pub(super) fn stop_reason(body: &Bytes) -> Result<Option<String>, AutumnError> {
    let ReasonBody { reason } = optional_body(body)?;
    Ok(reason)
}

/// The route template of the cancel route. The by-id cancel writes its row
/// on it too, as on Postgres.
const CANCEL_ROUTE: &str = "POST /workflows/{id}/cancel";

/// The route template of the terminate route.
const TERMINATE_ROUTE: &str = "POST /workflows/{id}/terminate";

/// Parse `raw`. A malformed id writes one failed audit row on the raw id,
/// as the Postgres cancel and terminate routes do.
async fn audited_exec(
    state: &ApiState,
    headers: &HeaderMap,
    operation: &str,
    route: &str,
    raw: &str,
) -> Result<ExecutionId, AutumnError> {
    let parsed = parse_exec(raw);
    if parsed.is_err() {
        let row = super::ops::Audit {
            operation,
            target_type: autumn_harvest::audit::TARGET_WORKFLOW,
            target_id: Some(raw),
            route,
        };
        let summary = Some("malformed execution id");
        let failed = autumn_harvest::audit::STATUS_FAILED;
        super::ops::audit_row(state, headers, &row, failed, summary, None).await;
    }
    parsed
}

/// Write the audit row of one stop of `exec`, as on Postgres.
///
/// A stop that succeeded names the run that it stopped. That can be a live
/// retry of `exec`. A failed stop names `exec` and keeps the error as its
/// summary.
///
/// # Errors
///
/// Returns the Postgres `503` when the `succeeded` row of a stop fails to
/// write. The stop took effect. The row of a failed stop is best effort.
async fn audit_stop(
    state: &ApiState,
    headers: &HeaderMap,
    (operation, route): (&str, &str),
    exec: ExecutionId,
    result: &Result<StopAck, HarvestSqliteError>,
) -> Result<(), AutumnError> {
    let target = result
        .as_ref()
        .map_or_else(|_| exec.to_string(), |ack| ack.exec.to_string());
    let row = super::ops::Audit {
        operation,
        target_type: autumn_harvest::audit::TARGET_WORKFLOW,
        target_id: Some(&target),
        route,
    };
    let error = result.as_ref().err().map(ToString::to_string);
    let outcome = super::ops::AuditOutcome {
        status: if error.is_some() {
            autumn_harvest::audit::STATUS_FAILED
        } else {
            autumn_harvest::audit::STATUS_SUCCEEDED
        },
        summary: error.as_deref(),
        ..super::ops::AuditOutcome::default()
    };
    match super::ops::try_audit_outcome(state, headers, &row, &outcome).await {
        Ok(()) => Ok(()),
        Err(failure) if error.is_none() => Err(super::ops::audit_failure(operation, &failure)),
        Err(failure) => {
            tracing::warn!(error = %failure, operation, "audit row not written");
            Ok(())
        }
    }
}

/// `POST /workflows/{id}/cancel`.
///
/// The cancel is cooperative. The next drive replays the body with the
/// reason set, so a new request leaves the run `RUNNING` and answers
/// `deferred: true`. A repeat request and a cancelled run answer as no-ops,
/// as on Postgres. Each call on a well-formed body writes one
/// `workflow.cancel` audit row.
async fn cancel(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>), AutumnError> {
    let reason = stop_reason(&body)?;
    let operation = autumn_harvest::audit::OP_WORKFLOW_CANCEL;
    let exec = audited_exec(&state, &headers, operation, CANCEL_ROUTE, &id).await?;
    cancel_exec(&state, &headers, exec, reason.as_deref()).await
}

/// Cancel `exec` with `reason`, write its audit row, and answer the
/// Postgres body. The by-id cancel route delegates here.
pub(super) async fn cancel_exec(
    state: &ApiState,
    headers: &HeaderMap,
    exec: ExecutionId,
    reason: Option<&str>,
) -> Result<(StatusCode, Json<Value>), AutumnError> {
    let reason = capped_reason(reason);
    let result = state.handle()?.cancel(exec, &reason).await;
    let operation = autumn_harvest::audit::OP_WORKFLOW_CANCEL;
    audit_stop(state, headers, (operation, CANCEL_ROUTE), exec, &result).await?;
    let ack = result.map_err(map_error)?;
    let deferred = ack.state == "RUNNING";
    Ok((
        StatusCode::ACCEPTED,
        Json(stop_json(&ack, "newly_cancelled", Some(deferred))),
    ))
}

/// `POST /workflows/{id}/terminate`. A terminal run answers as a no-op, as
/// on Postgres. Each call on a well-formed body writes one
/// `workflow.terminate` audit row.
async fn terminate(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>), AutumnError> {
    let reason = capped_reason(stop_reason(&body)?.as_deref());
    let operation = autumn_harvest::audit::OP_WORKFLOW_TERMINATE;
    let exec = audited_exec(&state, &headers, operation, TERMINATE_ROUTE, &id).await?;
    let result = state.handle()?.terminate(exec, &reason).await;
    audit_stop(
        &state,
        &headers,
        (operation, TERMINATE_ROUTE),
        exec,
        &result,
    )
    .await?;
    let ack = result.map_err(map_error)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(stop_json(&ack, "newly_terminated", None)),
    ))
}

/// The reason of a cancel or a terminate, trimmed, then cut to the
/// operator-reason cap.
///
/// The run keeps the reason in its cancel state and in history. The cap
/// bounds that storage. Postgres stores the whole reason. The trim runs
/// first, so a reason with long leading white space still keeps its text.
/// The runtime gives an empty reason its default.
fn capped_reason(reason: Option<&str>) -> String {
    crate::api::truncate_operator_reason(reason.unwrap_or_default().trim())
}

/// The Postgres body of a cancel or a terminate.
fn stop_json(ack: &StopAck, newly_field: &str, deferred: Option<bool>) -> Value {
    let mut body = json!({
        "ok": true,
        "execution_id": ack.exec.to_string(),
        "state": ack.state,
        "reason": ack.reason,
    });
    if let Value::Object(fields) = &mut body {
        fields.insert(newly_field.into(), ack.newly.into());
        if let Some(deferred) = deferred {
            fields.insert("deferred".into(), deferred.into());
        }
    }
    body
}

async fn query_get(
    State(state): State<ApiState>,
    Path(QueryParams { id, query_name }): Path<QueryParams>,
) -> Result<Json<Value>, AutumnError> {
    let exec = parse_exec(&id)?;
    let answer = state
        .handle()?
        .query(exec, &query_name, Value::Null)
        .await
        .map_err(map_error)?;
    Ok(Json(answer))
}

#[derive(Debug, Default, Deserialize)]
struct QueryBody {
    #[serde(default)]
    args: Value,
}

async fn query_post(
    State(state): State<ApiState>,
    Path(QueryParams { id, query_name }): Path<QueryParams>,
    body: Bytes,
) -> Result<Json<Value>, AutumnError> {
    let exec = parse_exec(&id)?;
    let QueryBody { args } = optional_body(&body)?;
    let result = state
        .handle()?
        .query(exec, &query_name, args)
        .await
        .map_err(map_error)?;
    Ok(Json(json!({ "result": result })))
}

#[derive(Debug, Default, Deserialize)]
struct UpdateBody {
    #[serde(default)]
    input: Value,
}

/// `POST /workflows/{id}/update/{update_name}`.
///
/// SQLite runs the handler in the request. That is the Postgres default,
/// `wait=completed`: `200` with `update_id` and `output`, or `409` with
/// `update_id` and `error`. `wait=admitted` and `timeout_secs` are refused,
/// because there is nothing to wait for.
pub(super) async fn update(
    State(state): State<ApiState>,
    Path(UpdateParams { id, update_name }): Path<UpdateParams>,
    RawQuery(raw): RawQuery,
    body: Bytes,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    for (key, value) in crate::strict_query::decode_or_autumn_error(raw.as_deref())? {
        if key != "wait" || value != "completed" {
            return Err(AutumnError::bad_request_msg(format!(
                "not supported on the SQLite backend: query parameter '{key}={value}' \
                 (autumn-harvest#{EPIC_ISSUE}). An update completes in the request"
            )));
        }
    }
    let UpdateBody { input } = optional_body(&body)?;
    let routed = match state
        .handle()?
        .update_routed(exec, &update_name, input)
        .await
    {
        Ok(routed) => routed,
        Err(HarvestSqliteError::Sqlite(error)) => {
            return Ok(update_refusal(error, autumn_harvest::UpdateId::new())
                .unwrap_or_else(|error| write_error(HarvestSqliteError::Sqlite(error))));
        }
        Err(error) => return Ok(write_error(error)),
    };
    let update_id = routed.update.update_id.to_string();
    Ok(match routed.update.result {
        Ok(output) => (
            StatusCode::OK,
            Json(json!({ "update_id": update_id, "output": output })),
        )
            .into_response(),
        Err(error) => (
            StatusCode::CONFLICT,
            Json(json!({ "update_id": update_id, "error": error })),
        )
            .into_response(),
    })
}

/// The Postgres answer of a refused update, or the error back when it is
/// not an update refusal. The update and update-with-start routes share it.
pub(super) fn update_refusal(
    error: SqliteError,
    update_id: autumn_harvest::UpdateId,
) -> Result<Response, SqliteError> {
    let response = match error {
        SqliteError::UpdateRejected { reason, .. } => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "error": "update rejected by validator", "reason": reason })),
        ),
        // Postgres admits an update with no handler, and its replay fails it.
        // This backend writes no event, but the answer is the same.
        SqliteError::UpdateHandlerNotFound { name, .. } => (
            StatusCode::CONFLICT,
            Json(json!({
                "update_id": update_id.to_string(),
                "error": format!("update handler '{name}' not found"),
            })),
        ),
        error @ SqliteError::UpdateTimedOut { .. } => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({
                "update_id": update_id.to_string(),
                "message": error.to_string(),
            })),
        ),
        other => return Err(other),
    };
    Ok(response.into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file between two drivers asks for a retry. A front that does not
    /// forward the call does not, because a retry meets the same front.
    #[tokio::test]
    async fn only_a_driven_elsewhere_that_can_succeed_asks_for_a_retry() {
        for (retry, expected) in [
            (true, Some(super::super::front::RETRY_AFTER_SECS)),
            (false, None),
        ] {
            let asked = RETRY_AFTER
                .scope(std::cell::Cell::new(None), async move {
                    let error = map_error(HarvestSqliteError::DrivenElsewhere {
                        key: "slot:00001".to_owned(),
                        retry,
                    });
                    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
                    RETRY_AFTER.with(std::cell::Cell::get)
                })
                .await;
            assert_eq!(asked, expected, "retry: {retry}");
        }
    }

    #[test]
    fn an_unknown_execution_maps_to_404() {
        let error = map_error(HarvestSqliteError::Sqlite(SqliteError::ExecutionNotFound(
            ExecutionId::new(),
        )));
        assert_eq!(error.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn a_stopped_driver_maps_to_503() {
        let error = map_error(HarvestSqliteError::Stopped);
        assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn an_unsupported_start_option_is_refused_by_name() {
        let request = SqliteStartBody {
            sla_secs: Some(5),
            shard_id: Some(1),
            ..SqliteStartBody::default()
        };
        let error = request.refuse_unsupported().unwrap_err();
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
        let message = error.to_string();
        assert!(
            message.contains("sla_secs") && message.contains("shard_id"),
            "{message}"
        );
        assert!(SqliteStartBody::default().refuse_unsupported().is_ok());
        let ordered = SqliteStartBody {
            priority: Some(autumn_harvest::types::Priority::High),
            fairness_key: Some("k".into()),
            ..SqliteStartBody::default()
        };
        assert!(
            ordered.refuse_unsupported().is_ok(),
            "a priority and a fairness key are honored"
        );
        let queued = SqliteStartBody {
            queue: Some("q".into()),
            ..SqliteStartBody::default()
        };
        assert!(
            queued.refuse_unsupported().is_ok(),
            "a start queue is honored"
        );
    }

    #[test]
    fn the_list_query_parses_the_postgres_keys() {
        let query = ListQuery::parse(Some(
            "page_size=5&workflow_name=w&state=RUNNING,FAILED,RUNNING&limit=9&cursor=9",
        ))
        .unwrap();
        assert!(query.paginated);
        let filter = query.into_filter();
        assert_eq!(filter.workflow_name.as_deref(), Some("w"));
        assert_eq!(
            filter.states,
            vec!["RUNNING".to_owned(), "FAILED".to_owned()]
        );
        // `page_size` wins over `limit` in any order, as on Postgres.
        assert_eq!(filter.limit, Some(5));
        assert_eq!(filter.before, Some(ListCursor::from_raw(9)));
        let plain = ListQuery::parse(Some("workflow_id=123&limit=2&workflow_name=+")).unwrap();
        assert!(!plain.paginated);
        assert_eq!(plain.workflow_id.as_deref(), Some("123"));
        assert_eq!(plain.workflow_name, None, "a blank name is no filter");
        let triage = ListQuery::parse(Some("owner=ops&severity=high&legal_hold=true")).unwrap();
        assert_eq!(triage.owner.as_deref(), Some("ops"));
        assert!(ListQuery::parse(Some("bogus=x")).is_err());
        assert!(ListQuery::parse(Some("limit=x")).is_err());
        // The state check is case sensitive, as on Postgres.
        assert!(ListQuery::parse(Some("state=running")).is_err());
        assert!(ListQuery::parse(Some("state=BOGUS")).is_err());
    }

    /// `nd_blocked=true` sets the block filter, as on Postgres. Any other
    /// value filters nothing.
    #[test]
    fn the_list_query_parses_nd_blocked() {
        let filter = |raw: &str| ListQuery::parse(Some(raw)).unwrap().into_filter();
        assert!(filter("nd_blocked=true").nd_blocked);
        assert!(filter("nd_blocked=TRUE").nd_blocked);
        assert!(!filter("nd_blocked=false").nd_blocked);
        assert!(!filter("limit=5").nd_blocked);
    }

    #[test]
    fn the_page_size_follows_the_postgres_bounds() {
        let size = |raw: &str| ListQuery::parse(Some(raw)).unwrap().page_size();
        assert_eq!(ListQuery::default().page_size(), 50);
        assert_eq!(size("limit=500"), 200);
        assert_eq!(size("limit=-3"), 1);
        assert_eq!(size("page_size=0"), 1);
    }

    #[test]
    fn query_errors_map_to_the_postgres_codes() {
        let exec = ExecutionId::new();
        let name = "q".to_owned();
        let status = |error: SqliteError| map_error(HarvestSqliteError::Sqlite(error)).status();
        assert_eq!(
            status(SqliteError::QueryFailed {
                execution_id: exec,
                name: name.clone(),
                details: String::new(),
            }),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            status(SqliteError::QueryTimedOut {
                execution_id: exec,
                name: name.clone(),
                timeout_ms: 1,
            }),
            StatusCode::REQUEST_TIMEOUT
        );
        assert_eq!(
            status(SqliteError::QueryUnavailable {
                execution_id: exec,
                name: name.clone(),
                details: String::new(),
            }),
            StatusCode::GONE
        );
        assert_eq!(
            status(SqliteError::QueryPanicked {
                execution_id: exec,
                name,
                details: String::new(),
            }),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn write_errors_keep_the_postgres_bodies() {
        let exec = ExecutionId::new();
        let body = |response: Response| async move {
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            serde_json::from_slice::<Value>(&bytes).unwrap()
        };
        let conflict = write_error(HarvestSqliteError::Sqlite(SqliteError::AlreadyExists {
            existing_exec_id: exec,
            existing_state: "COMPLETED".to_owned(),
        }));
        assert_eq!(conflict.status(), StatusCode::CONFLICT);
        assert_eq!(
            body(conflict).await,
            json!({ "existing_execution_id": exec.to_string(), "existing_state": "COMPLETED" })
        );
        let violation = autumn_harvest::info::SchemaViolation {
            field_path: None,
            message: "bad".to_owned(),
        };
        let invalid = write_error(HarvestSqliteError::Sqlite(
            SqliteError::UpdateInputInvalid {
                execution_id: exec,
                name: "u".to_owned(),
                violations: vec![violation],
            },
        ));
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        let invalid = body(invalid).await;
        assert_eq!(invalid["error"], "update payload validation failed");
        assert_eq!(invalid["violations"].as_array().map(Vec::len), Some(1));
        let not_running = signal_error(HarvestSqliteError::Sqlite(
            SqliteError::WorkflowNotRunning {
                execution_id: exec,
                state: "COMPLETED".to_owned(),
            },
        ));
        assert_eq!(not_running.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn a_blank_idempotency_header_is_refused() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("idempotency-key", " ".parse().unwrap());
        assert!(idempotency_key(&headers, None).is_err());
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("idempotency-key", "k1".parse().unwrap());
        assert_eq!(
            idempotency_key(&headers, Some("idempotency_key=k2"))
                .unwrap()
                .as_deref(),
            Some("k1")
        );
        let none = axum::http::HeaderMap::new();
        assert_eq!(
            idempotency_key(&none, Some("idempotency_key=k2"))
                .unwrap()
                .as_deref(),
            Some("k2")
        );
        assert!(idempotency_key(&none, Some("other=1")).is_err());
        let padded = format!("{}why", " ".repeat(600));
        assert_eq!(capped_reason(Some(&padded)), "why");
        let long = "x".repeat(600);
        assert_eq!(capped_reason(Some(&long)).chars().count(), 500);
        assert_eq!(capped_reason(None), "");
        // The engine owns the `conn:` namespace, as on Postgres.
        let reserved = idempotency_key(&none, Some("idempotency_key=conn:x")).unwrap_err();
        assert_eq!(reserved.status(), StatusCode::BAD_REQUEST);
    }
}
