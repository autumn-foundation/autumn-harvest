//! Admin authentication, route classes and the read-only and mutation gates.

#[cfg(feature = "sqlite")]
use super::audit_list::list_audit_records;
use super::errors::map_error;
use super::state::HarvestApiState;
#[cfg(feature = "sqlite")]
use super::tokens::{create_token_handler, list_tokens_handler, revoke_token_handler};
use autumn_harvest::audit::{CLASSIFIED_ROUTES, RouteClass, deny_readonly_mutation};
use autumn_harvest::batch_start::BATCH_START_BODY_HARD_LIMIT;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
#[cfg(feature = "sqlite")]
use axum::Extension;
use axum::extract::State;
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::IntoResponse;
#[cfg(feature = "sqlite")]
use axum::routing::{delete, get};
use axum::{Json, Router};
use std::collections::HashMap;

/// The token and audit routes, for the SQLite router.
///
/// They are the routes and handlers of [`harvest_api_router`], with the same
/// admin gate. The handlers reach storage through the auth store, so they
/// serve either backend.
#[cfg(feature = "sqlite")]
pub fn auth_admin_routes(api_state: HarvestApiState) -> Router<()> {
    let require_admin = middleware::from_fn_with_state(api_state.clone(), require_harvest_admin);
    Router::new()
        .route("/admin/audit", get(list_audit_records))
        .route(
            "/admin/tokens",
            get(list_tokens_handler)
                .post(create_token_handler)
                .route_layer(require_admin.clone()),
        )
        .route(
            "/admin/tokens/{id}",
            delete(revoke_token_handler).route_layer(require_admin),
        )
        .layer(Extension(api_state))
}

/// Admin-auth wiring a standalone mount declares for the management API.
///
/// [`HarvestPlugin`] installs the scoped-API-token layer, the read-only-role layer and the
/// [`HarvestApiState`] settings that `require_harvest_admin` reads. An embedder that mounts
/// [`harvest_api_router`] on a raw Axum server reached none of them. The one credential Harvest has
/// that needs no autumn-web `Session` was therefore unusable standalone. In a token-only mount,
/// every route except those classified [`RouteClass::PublicSafe`] requires a verified Harvest
/// token.
///
/// The layer ordering is load-bearing, so this type applies it rather than
/// documenting it. See [`Self::mount`].
///
/// ```rust,no_run
/// use autumn_harvest_plugin::api::{HarvestApiState, StandaloneAdminAuth, harvest_api_router};
///
/// let api_state = HarvestApiState::new();
/// let auth = StandaloneAdminAuth::new()
///     .with_api_tokens()
///     .with_deployment_profile("prod");
/// let router = auth.mount(harvest_api_router(api_state.clone()), &api_state);
/// ```
///
/// [`HarvestPlugin`]: crate::HarvestPlugin
// Each bool is an independent opt-in. A state machine would not fit them.
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Debug, Default)]
pub struct StandaloneAdminAuth {
    api_tokens: bool,
    read_only_role: bool,
    authorizer: Option<crate::authz::SharedAuthorizer>,
    admin_auth_boundary: bool,
    allow_unauthenticated_mutations: bool,
    deployment_profile: Option<String>,
    admin_auth_session_key: Option<String>,
    rate_limit: Option<crate::api_rate_limit::ApiRateLimit>,
    roles: Option<crate::roles::HarvestRoles>,
    #[cfg(feature = "oidc")]
    oidc: Option<crate::oidc::OidcLogin>,
}

impl StandaloneAdminAuth {
    /// A mount that declares nothing. [`Self::mount`] then adds only the tenant binding layer. It
    /// passes every request with no verified tenant unchanged.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Install the scoped-API-token layer.
    ///
    /// A request carrying a verified `hvst_` bearer reaches the routes its
    /// scope allows. Without a declared embedder auth boundary, requests to
    /// non-public routes must carry such a token; missing and non-Harvest
    /// credentials are rejected with 401. A `read` token is denied every
    /// mutating route with 403, before any handler runs. The layer needs a
    /// token store, so install the storage pool on the state as well.
    #[must_use]
    pub const fn with_api_tokens(mut self) -> Self {
        self.api_tokens = true;
        self
    }

    /// Install the class-aware read-only-role layer.
    ///
    /// The layer reads an autumn-web `Session` that the embedder's own auth
    /// middleware sets, so apply that middleware outside the mounted router.
    #[must_use]
    pub const fn with_read_only_role(mut self) -> Self {
        self.read_only_role = true;
        self
    }

    /// Install an authorizer hook.
    ///
    /// The hook sees each request after the token and read-only layers. It can
    /// deny by principal, route class, tenant key or shard. See
    /// [`crate::authz`] for the contract.
    #[must_use]
    pub fn with_authorizer(mut self, authorizer: impl crate::authz::HarvestAuthorizer) -> Self {
        self.authorizer = Some(crate::authz::SharedAuthorizer::new(authorizer));
        self
    }

    /// Install the per-client rate limiter.
    ///
    /// Each verified token, or each client IP without one, gets one bucket
    /// for mutating routes and one for read routes. See
    /// [`crate::api_rate_limit`].
    #[must_use]
    pub const fn with_rate_limit(
        mut self,
        rate_limit: crate::api_rate_limit::ApiRateLimit,
    ) -> Self {
        self.rate_limit = Some(rate_limit);
        self
    }

    /// Install the custom-role layer.
    ///
    /// Each request needs a role that allows its route. Roles come from a
    /// [`crate::roles::RoleGrant`] extension or the session key
    /// [`crate::roles::SESSION_ROLES_KEY`]. A verified token skips the check.
    /// See [`crate::roles`].
    #[must_use]
    pub fn with_roles(mut self, roles: crate::roles::HarvestRoles) -> Self {
        self.roles = Some(roles);
        self
    }

    /// Install OIDC login and its session boundary.
    ///
    /// This also installs the role layer with the roles of `login`, and
    /// declares the auth boundary. The roles of `login` replace any set by
    /// [`Self::with_roles`]. It turns off [`Self::with_read_only_role`]. The login routes sit outside the boundary.
    /// The host must apply an autumn-web session layer outside the mounted
    /// router. See [`crate::oidc`].
    #[cfg(feature = "oidc")]
    #[must_use]
    pub fn with_oidc(mut self, login: crate::oidc::OidcLogin) -> Self {
        self.admin_auth_boundary = true;
        // The read-only role reads host session keys. The login replaces that
        // host auth, so the custom roles decide alone.
        self.read_only_role = false;
        self.oidc = Some(login);
        self
    }

    /// Declare that the embedder authenticates admin requests itself.
    ///
    /// This is the standalone equivalent of [`HarvestPlugin::api_with_auth`].
    /// It reports a boundary to `preflight` and admits admin routes. Declare it
    /// only when an auth layer really does wrap the mounted router.
    ///
    /// [`HarvestPlugin::api_with_auth`]: crate::HarvestPlugin::api_with_auth
    #[must_use]
    pub const fn with_admin_auth_boundary(mut self) -> Self {
        self.admin_auth_boundary = true;
        self
    }

    /// Open the mutating routes to a caller with no credential.
    ///
    /// Outside the `dev` profile, a mount with no declared auth boundary refuses every mutating
    /// route with 401. This opt-out admits such a caller to every route with no admin gate.
    /// [`Self::mount`] sets the state from this declaration, the same as the boundary. See
    /// [`HarvestApiState::set_allow_unauthenticated_mutations`].
    #[must_use]
    pub const fn allow_unauthenticated_mutations(mut self) -> Self {
        self.allow_unauthenticated_mutations = true;
        self
    }

    /// Declare the deployment profile `preflight` reports.
    ///
    /// The profile is `unknown` when undeclared, which `preflight` reports as a
    /// warning. The `dev` profile allows an unauthenticated local management
    /// API. See [`HarvestApiState::set_deployment_profile`].
    #[must_use]
    pub fn with_deployment_profile(mut self, profile: impl Into<String>) -> Self {
        self.deployment_profile = Some(profile.into());
        self
    }

    /// Declare the session key the built-in guards read.
    ///
    /// Relevant only when the embedder sets an autumn-web `Session`. See
    /// [`HarvestApiState::set_admin_auth_session_key`].
    #[must_use]
    pub fn with_admin_auth_session_key(mut self, session_key: impl Into<String>) -> Self {
        self.admin_auth_session_key = Some(session_key.into());
        self
    }

    /// The declared deployment profile, if any.
    pub(crate) fn declared_deployment_profile(&self) -> Option<&str> {
        self.deployment_profile.as_deref()
    }

    /// Apply the declaration to `api_state` and wrap `router` in the declared
    /// layers.
    ///
    /// `router` is the composed Harvest router: [`harvest_api_router`], with
    /// [`harvest_ui_router`] already nested inside it when Vantage is mounted.
    /// Nesting first is what puts Vantage under the read-only-role layer, which
    /// is how [`HarvestPlugin`] composes it.
    ///
    /// When an embedder auth boundary is declared, apply it outside. The
    /// request order is then as follows. Embedder auth, the token layer, the
    /// rate limiter, tenant binding, the read-only-role layer, the
    /// authorizer, per-route `require_admin`, the handler. Without
    /// that declaration, enabling API tokens additionally installs a
    /// fail-closed token requirement on every non-public route.
    ///
    /// [`harvest_ui_router`]: crate::harvest_ui_router
    /// [`HarvestPlugin`]: crate::HarvestPlugin
    pub fn mount(&self, router: Router<()>, api_state: &HarvestApiState) -> Router<()> {
        api_state.set_admin_auth_boundary(self.admin_auth_boundary);
        api_state.set_allow_unauthenticated_mutations(self.allow_unauthenticated_mutations);
        if let Some(profile) = &self.deployment_profile {
            api_state.set_deployment_profile(profile.clone());
        }
        if let Some(session_key) = &self.admin_auth_session_key {
            api_state.set_admin_auth_session_key(session_key.clone());
        }
        #[cfg(feature = "oidc")]
        let roles = self
            .oidc
            .as_ref()
            .map(|login| login.roles().clone())
            .or_else(|| self.roles.clone());
        #[cfg(not(feature = "oidc"))]
        let roles = self.roles.clone();
        let router = apply_admin_auth_layers(
            router,
            api_state,
            &AdminAuthLayers {
                api_tokens: self.api_tokens,
                read_only_role: self.read_only_role,
                authorizer: self.authorizer.clone(),
                rate_limit: self.rate_limit.clone(),
                roles,
            },
        );
        #[cfg(feature = "oidc")]
        if let Some(login) = &self.oidc {
            return crate::oidc::apply_oidc(router, login, self.api_tokens);
        }
        if self.api_tokens && !self.admin_auth_boundary {
            router.layer(middleware::from_fn(
                crate::api_token::require_token_for_non_public,
            ))
        } else {
            router
        }
    }
}

/// The opt-in layers [`apply_admin_auth_layers`] installs.
pub struct AdminAuthLayers {
    /// The scoped-API-token layer.
    pub api_tokens: bool,
    /// The read-only-role layer.
    pub read_only_role: bool,
    /// The authorizer hook.
    pub authorizer: Option<crate::authz::SharedAuthorizer>,
    /// The per-client rate limiter.
    pub rate_limit: Option<crate::api_rate_limit::ApiRateLimit>,
    /// The custom-role layer.
    pub roles: Option<crate::roles::HarvestRoles>,
}

/// Wrap a composed Harvest router in the admin-auth layer stack.
///
/// The one place the ordering is written down. `HarvestPlugin` and
/// [`StandaloneAdminAuth::mount`] both call this, so the two mount paths cannot
/// drift.
///
/// The class-aware read-only layer is installed BEFORE the embedder's auth middleware wraps the
/// router. The request order is: embedder auth mw (sets Session), token layer, this layer,
/// per-route `require_admin`, handler. This layer reads the Session, the method and the
/// nest-stripped path. It is applied to the combined router, so it also covers a nested `/ui`
/// sub-router. Vantage carries no route class, so it fails closed and answers 403 for a read-only
/// principal.
///
/// The scoped-API-token verification and scope layer is installed OUTSIDE the read-only-class
/// layer, so it runs first. It verifies the token, sets `TokenPrincipal` and the authoritative
/// actor, then denies a read-scope mutation. It sits INSIDE the embedder's auth middleware.
///
/// The authorizer layer is installed INSIDE the read-only-class layer. It runs after both built-in
/// gates, so it can only deny. It sees the `TokenPrincipal` the token layer sets.
///
/// The custom-role layer sits INSIDE the read-only-class layer and OUTSIDE the authorizer. A
/// verified token skips it. An allowed request carries a `RolePrincipal`, which the admin gate and
/// the mutation gate admit. The authorizer can then only narrow what a role allows.
///
/// The rate-limit layer sits directly INSIDE the token layer. It keys a bucket on the verified
/// `TokenPrincipal`, so an unverified bearer cannot open a new bucket. It runs before the tenant
/// binding, read-only and authorizer layers, so a refused request reaches no handler.
///
/// The tenant binding layer sits directly INSIDE the rate-limit layer. Its refusals do a lookup and
/// an audit write, so the limiter bounds them. It is always installed. A request with no verified
/// tenant passes it unchanged.
///
/// With tokens on, a pre-auth layer of the same limiter sits OUTSIDE the token
/// layer. It charges each claimed token to its address before the lookup. A
/// flood of made-up tokens thus gets `429` and never reaches the pool. The
/// inner layer refunds that charge when the token verifies.
///
/// No other layer is installed unless asked for.
pub fn apply_admin_auth_layers(
    router: Router<()>,
    api_state: &HarvestApiState,
    layers: &AdminAuthLayers,
) -> Router<()> {
    let limiter = layers
        .rate_limit
        .clone()
        .map(crate::api_rate_limit::ApiRateLimiter::new);
    apply_admin_auth_layers_with(router, api_state, layers, limiter)
}

/// [`apply_admin_auth_layers`] with a given rate limiter.
///
/// The SQLite router applies the stack to two routers. They share one limiter, so a client gets one
/// budget across both.
pub fn apply_admin_auth_layers_with(
    router: Router<()>,
    api_state: &HarvestApiState,
    layers: &AdminAuthLayers,
    limiter: Option<crate::api_rate_limit::ApiRateLimiter>,
) -> Router<()> {
    let mut router = router;
    if let Some(authorizer) = &layers.authorizer {
        router = router.layer(middleware::from_fn_with_state(
            (api_state.clone(), authorizer.clone()),
            crate::authz::enforce_authorizer,
        ));
    }
    if let Some(roles) = &layers.roles {
        router = router.layer(middleware::from_fn_with_state(
            (api_state.clone(), roles.clone()),
            crate::roles::enforce_custom_roles,
        ));
    }
    if layers.read_only_role {
        router = router.layer(middleware::from_fn(enforce_read_only_class));
    }
    // Always installed. A request with no verified tenant passes it unchanged, so a deployment with
    // no tenants sees no change.
    router = router.layer(middleware::from_fn_with_state(
        api_state.clone(),
        crate::tenant::enforce_tenant_binding,
    ));
    if let Some(limiter) = &limiter {
        router = router.layer(middleware::from_fn_with_state(
            (api_state.clone(), limiter.clone()),
            crate::api_rate_limit::enforce_api_rate_limit,
        ));
    }
    if layers.api_tokens {
        router = router.layer(middleware::from_fn_with_state(
            api_state.clone(),
            crate::api_token::enforce_token_scope,
        ));
        if let Some(limiter) = limiter {
            router = router.layer(middleware::from_fn_with_state(
                (api_state.clone(), limiter),
                crate::api_rate_limit::enforce_pre_auth_rate_limit,
            ));
        }
    }
    router
}

pub async fn require_harvest_admin(
    State(api_state): State<HarvestApiState>,
    request: axum::extract::Request,
    next: Next,
) -> axum::response::Response {
    // Standalone-token admin mode: a request carrying a verified `TokenPrincipal` (set by
    // `enforce_token_scope`) is admitted without a session/embedder boundary. The outer
    // `enforce_token_scope` layer already enforced the scope. It denies a `read` token on a
    // mutating admin route with 403. So a principal here is authorized for its route. A standalone
    // mount installs that outer layer with `StandaloneAdminAuth::with_api_tokens`.
    if request
        .extensions()
        .get::<crate::api_token::TokenPrincipal>()
        .is_some()
    {
        return next.run(request).await;
    }
    // The role layer already allowed this route for this caller.
    if request
        .extensions()
        .get::<crate::roles::RolePrincipal>()
        .is_some()
    {
        return next.run(request).await;
    }
    let session = request.extensions().get::<Session>().cloned();
    if has_harvest_admin_access(&api_state, session).await {
        next.run(request).await
    } else {
        AutumnError::unauthorized_msg("authentication required").into_response()
    }
}

/// Whether a caller holds the admin grant of the Vantage answer form (issue #2972).
///
/// `require_harvest_admin` admits each token or role principal, because it trusts
/// the outer layers to check the scope. The answer form checks the grant again.
/// So a router that an embedder mounts without those layers stays closed.
///
/// A token passes only with the `admin` scope. Any other caller passes only
/// if [`has_harvest_admin_access`] admits it. That check refuses a role layer
/// admission that granted no `admin` role.
pub async fn has_answer_form_access(
    api_state: &HarvestApiState,
    token_scope: Option<crate::api_token::TokenScope>,
    session: Option<Session>,
) -> bool {
    if let Some(scope) = token_scope {
        return scope == crate::api_token::TokenScope::Admin;
    }
    has_harvest_admin_access(api_state, session).await
}

/// Refuse an unauthenticated call to a `Mutating` route.
///
/// The class comes from `CLASSIFIED_ROUTES`, and an unclassified route counts
/// as `Mutating`. An `OPTIONS` preflight is not a mutation, so it passes. A
/// route with an admin gate runs this check first, then its
/// own. This check admits every caller the admin gate admits, so the admin
/// gate still decides. The per-route same-origin guard on the bulk
/// dead-letter routes runs after this check, so an anonymous cross-site post
/// there gets 401, not 403.
pub async fn require_classified_mutation_auth(
    State(api_state): State<HarvestApiState>,
    request: axum::extract::Request,
    next: Next,
) -> axum::response::Response {
    if request.method() == axum::http::Method::OPTIONS
        || classify_route(request.method(), request.uri().path()) != RouteClass::Mutating
    {
        return next.run(request).await;
    }
    admit_mutation(&api_state, request, next).await
}

/// Refuse an unauthenticated mutation on a route outside `CLASSIFIED_ROUTES`.
///
/// Vantage and the MCP tool routes use it. Every method except `GET`, `HEAD`
/// and `OPTIONS` counts as a mutation.
pub async fn require_mutation_auth_by_method(
    State(api_state): State<HarvestApiState>,
    request: axum::extract::Request,
    next: Next,
) -> axum::response::Response {
    if matches!(
        *request.method(),
        axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS
    ) {
        return next.run(request).await;
    }
    admit_mutation(&api_state, request, next).await
}

async fn admit_mutation(
    api_state: &HarvestApiState,
    request: axum::extract::Request,
    next: Next,
) -> axum::response::Response {
    // A role principal counts as a credential, as a token does.
    let has_token = request
        .extensions()
        .get::<crate::api_token::TokenPrincipal>()
        .is_some()
        || request
            .extensions()
            .get::<crate::roles::RolePrincipal>()
            .is_some();
    let session = request.extensions().get::<Session>().cloned();
    if !mutation_admitted(api_state, has_token, session).await {
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }
    // A handler reads its body after the guards below are taken. A slow upload would then hold them
    // while nothing writes. So the body is read first, up to the largest limit any route allows.
    // The route's own limit still applies when its handler extracts the body.
    let request = if autumn_harvest::replication::FenceRegistry::is_enabled() {
        let (parts, body) = request.into_parts();
        let limit = usize::try_from(BATCH_START_BODY_HARD_LIMIT).unwrap_or(usize::MAX);
        match axum::body::to_bytes(body, limit).await {
            Ok(bytes) => axum::extract::Request::from_parts(parts, axum::body::Body::from(bytes)),
            Err(error) => {
                return AutumnError::bad_request_msg(error.to_string())
                    .with_status(StatusCode::PAYLOAD_TOO_LARGE)
                    .into_response();
            }
        }
    } else {
        request
    };
    // Held until the handler returns, so a bump cannot commit while the
    // handler writes. See `FencePassGuard`.
    let fence = match enforce_dr_fence(api_state).await {
        Ok(guards) => guards,
        Err(refusal) => return refusal.into_response(),
    };
    run_dr_fenced(&fence, next.run(request)).await
}

/// Run a handler under its DR fence guards.
///
/// A lost guard session frees the pass lock, so a bump can commit. The
/// handler then stops and the caller gets a `503`. The pool discards a
/// connection that the handler left in a transaction, so the server rolls
/// the transaction back.
pub async fn run_dr_fenced(
    fence: &[autumn_harvest::replication::FencePassGuard],
    handler: impl std::future::Future<Output = axum::response::Response>,
) -> axum::response::Response {
    autumn_harvest::replication::run_fenced_pass(fence, handler)
        .await
        .unwrap_or_else(|lost| {
            AutumnError::service_unavailable_msg(lost.to_string()).into_response()
        })
}

/// Refuse an admin write when this process lost write authority.
///
/// Every route that [`admit_mutation`] gates runs this after authentication:
/// the classified management API, Vantage and the MCP tools. It opens a fence
/// barrier on each shard of the storage pool, and on every pinned shard
/// colocated with it, through
/// [`autumn_harvest::replication::begin_fenced_tick`]. Each barrier is opened
/// on the database where its row lives. A failover bumps the generation, so a
/// stale node refuses each admin write before its handler runs. A process
/// that pinned nothing pays one atomic load.
///
/// A shard that cannot be checked fails closed with `503`.
///
/// The caller holds the returned guards until its handler returns. Each is
/// a commit-order barrier: a bump cannot commit while the handler writes.
/// See [`autumn_harvest::replication::FencePassGuard`].
pub async fn enforce_dr_fence(
    api_state: &HarvestApiState,
) -> Result<Vec<autumn_harvest::replication::FencePassGuard>, AutumnError> {
    use autumn_harvest::replication::{FenceRegistry, begin_fenced_tick};

    if !FenceRegistry::is_enabled() {
        return Ok(Vec::new());
    }
    let pool = api_state.storage_pool().map_err(map_error)?;
    // Every refusal here is a 503, whatever its error kind. A retry must
    // reach an authoritative node, and a webhook releases its delivery id
    // only on a 5xx.
    begin_fenced_tick(pool.sharded_pool())
        .await
        .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))
}

/// Whether the mutation gate admits a caller.
///
/// The gate is open in the `dev` profile, under a declared auth boundary, and
/// under the explicit opt-out. Otherwise the caller must present a verified
/// scoped token or pass the admin check.
async fn mutation_admitted(
    api_state: &HarvestApiState,
    has_token: bool,
    session: Option<Session>,
) -> bool {
    let auth_boundary_present = api_state.admin_auth_boundary();
    if auth_boundary_present
        || crate::boot::unauthenticated_mutations_open(
            &api_state.deployment_profile(),
            auth_boundary_present,
            api_state.allow_unauthenticated_mutations(),
        )
        || has_token
    {
        return true;
    }
    has_harvest_admin_access(api_state, session).await
}

/// Whether the request established a session principal at all.
///
/// Two different shapes mean "this caller presented no credential". A fix
/// that handles only the first leaves the reported bug in place:
///
///   1. **No `Session` extension.** No session layer ran, so nothing could ever
///      have authenticated this caller. This is what a standalone integration
///      that mounts [`harvest_api_router`] directly produces.
///   2. **A `Session` that is not cookie-backed.** autumn-web installs its
///      session layer *unconditionally*. That layer inserts a `Session` on
///      every request. Without a valid session cookie, it mints a fresh, empty
///      one. `HarvestPlugin` mounts through `app.nest(..)`, *inside* that
///      layer. So a cookieless CLI call arrives as `Some(session)`, never
///      `None`. [`Session::is_cookie_backed`] answers exactly this question.
///      Did the session id come from a valid request cookie, or was it
///      generated for this request?
///
/// A forged or stale cookie also lands here, correctly: it establishes no
/// principal either.
async fn session_principal_established(session: &Session) -> bool {
    session.is_cookie_backed().await
}

pub async fn has_harvest_admin_access(
    api_state: &HarvestApiState,
    session: Option<Session>,
) -> bool {
    // Under the role layer, only an `admin`-scope role passes. A declared boundary must not widen a
    // narrower role.
    if let Some(admin) = crate::roles::role_admin_access() {
        return admin;
    }
    if api_state.admin_auth_boundary() {
        return true;
    }

    // ── Unauthenticated local management API in the `dev` profile ────
    //
    // The contract of `set_deployment_profile` reads "`dev` allows an
    // unauthenticated local management API". `check_admin_auth_boundary`
    // reports the boundary as "optional for the dev profile". This arm makes the
    // code match that contract. A bare cookieless request, such as Step 3 of the
    // quickstart (`harvest --base-url … preflight`), passes in `dev`.
    //
    // The widening is bounded on three sides, and each bound is a test in
    // `tests/security.rs`:
    //   - `dev` only. Every other profile — including the default `unknown`
    //     that a standalone integration gets for free — falls through to the
    //     fail-closed branch below.
    //   - Callers with no established session only. A cookie-backed session is
    //     still judged by `admin_auth_session_key`, so an embedder running its
    //     own auth middleware in `dev` keeps the same gate.
    //     Read this as a compatibility bound, not a security barrier: a caller
    //     can always omit its cookie. The `dev`-only bound and the network
    //     boundary keep the posture safe. So the startup warning says "do not
    //     expose this process beyond localhost".
    //   - An embedder-declared boundary still short-circuits above, and the
    //     scoped-token path short-circuits earlier still, in
    //     `require_harvest_admin`.
    //
    // `warn_if_dev_admin_api_is_open` announces a `dev` deployment that
    // reaches this arm at startup. The `admin_auth_boundary` check of
    // `harvest preflight` reports it (`unauthenticated_access: true`). So an
    // open management API is never silent.
    let is_dev = api_state.deployment_profile() == "dev";

    let Some(session) = session else {
        return is_dev;
    };

    if is_dev {
        if !session_principal_established(&session).await {
            return true;
        }
        let session_key = api_state.admin_auth_session_key();
        session.contains_key(&session_key).await
    } else {
        let is_harvest_admin = session
            .get("is_harvest_admin")
            .await
            .is_some_and(|v| v == "true" || v == "1");
        let is_admin = session
            .get("is_admin")
            .await
            .is_some_and(|v| v == "true" || v == "1");
        let role = session.get("role").await;
        let is_admin_role =
            role.as_deref() == Some("admin") || role.as_deref() == Some("harvest_admin");

        is_harvest_admin || is_admin || is_admin_role
    }
}

// ── Read-only operator role ──────────────────────────────────────
//
// A least-privilege tier: a principal the embedder explicitly marks read-only
// may reach every `RouteClass::ReadOnly` / `PublicSafe` route but is denied
// (403) every `RouteClass::Mutating` route. Enforcement is a single, opt-in,
// class-aware tower layer ([`enforce_read_only_class`]) installed only under
// [`crate::HarvestPlugin::api_with_role_auth`]. It is driven entirely by
// [`autumn_harvest::audit::CLASSIFIED_ROUTES`] — the single source of truth —
// and fails closed: any path with no class entry resolves to `Mutating`.
//
// # This layer is the sole write boundary for read-only principals
//
// Correctness depends on two things:
//   1. `CLASSIFIED_ROUTES` completeness — but fail-closed backstops any gap
//      (an unclassified route denies read-only principals, never exposes them).
//   2. The per-method matcher's static-beats-param precedence — provided by
//      `matchit` (the crate axum uses), NOT a hand-rolled scan. Getting this
//      wrong (e.g. `/workflows/batch_start` matching `/workflows/{id}`) would
//      be a privilege-escalation bug.
//
// `MatchedPath` is deliberately NOT used. It is unreliable when read from a layer on a nested
// router (axum), which is where this layer sits. The layer keys on `request.method()` and
// `request.uri().path()` instead. Axum strips the `/api/harvest` mount prefix before the request
// reaches this nested router. So the path is concrete and mount-relative, the form that
// `CLASSIFIED_ROUTES` uses.

/// Session-claim marker keys that mark a principal as an **admin**. Any of
/// these present (role value or truthy flag) means the principal is NOT
/// read-only-restricted (admin ⊇ read-only for reads, and full access for
/// mutations). Mirrors [`has_harvest_admin_access`]'s non-dev branch.
const ADMIN_ROLE_VALUES: &[&str] = &["admin", "harvest_admin"];
const ADMIN_FLAG_KEYS: &[&str] = &["is_harvest_admin", "is_admin"];
/// Session `role` values that mark a principal as read-only.
const READONLY_ROLE_VALUES: &[&str] = &[
    "harvest_readonly",
    "harvest_operator",
    "operator",
    "readonly",
    "read_only",
];
/// Session flag keys whose truthy value marks a principal as read-only.
const READONLY_FLAG_KEYS: &[&str] = &["is_harvest_readonly", "is_harvest_operator"];

/// Normalize a Session claim VALUE for case-insensitive marker matching.
///
/// An embedder can set `role = "ReadOnly"` or `"READONLY"` for a read-only user. That user must
/// still count as read-only. A case mismatch that fell through to "unmarked → full access" would
/// fail OPEN. A principal the embedder meant to restrict would silently get admin. Trims
/// surrounding whitespace and lowercases. Marker key names match as-is, as in
/// [`has_harvest_admin_access`].
fn normalize_claim(v: &str) -> String {
    v.trim().to_ascii_lowercase()
}

fn is_truthy(v: &str) -> bool {
    matches!(normalize_claim(v).as_str(), "true" | "1" | "yes" | "on")
}

/// Whether the request's autumn-web `Session` carries an explicit read-only marker AND does not
/// carry an explicit admin marker.
///
/// Contract for embedders: a principal is subject to the read-only restriction
/// **only** when the embedder's auth middleware explicitly marks the Session
/// read-only. Semantics:
///
/// - **No session** → `false` (full access). A principal that the auth
///   boundary let through with no markers keeps the boundary semantics. The
///   read-only restriction is opt-in per principal.
/// - **Explicit admin marker present** (`role` ∈ {`admin`,`harvest_admin`} or
///   `is_harvest_admin`/`is_admin` truthy) → `false`. Admin wins: an admin is
///   never verb-restricted, even if also tagged read-only.
/// - **Explicit read-only marker present** (`role` ∈ {`harvest_readonly`,
///   `harvest_operator`, `operator`, `readonly`, `read_only`} or
///   `is_harvest_readonly`/`is_harvest_operator` truthy) → `true`.
/// - **Otherwise** → `false` (full access — preserves existing boundary
///   semantics for an unmarked principal).
pub async fn has_harvest_readonly_access(session: Option<Session>) -> bool {
    let Some(session) = session else {
        return false;
    };
    // Fetch the `role` claim once and normalize its value case-insensitively before matching the
    // lowercase marker sets.
    let role = session.get("role").await.map(|v| normalize_claim(&v));
    // Admin marker present ⇒ never read-only-restricted (admin wins).
    if let Some(role) = role.as_deref()
        && ADMIN_ROLE_VALUES.contains(&role)
    {
        return false;
    }
    for key in ADMIN_FLAG_KEYS {
        if session.get(key).await.is_some_and(|v| is_truthy(&v)) {
            return false;
        }
    }
    if let Some(role) = role.as_deref()
        && READONLY_ROLE_VALUES.contains(&role)
    {
        return true;
    }
    for key in READONLY_FLAG_KEYS {
        if session.get(key).await.is_some_and(|v| is_truthy(&v)) {
            return true;
        }
    }
    false
}

/// Rewrite a `CLASSIFIED_ROUTES` template's path parameters to positional,
/// distinct placeholders (`{p0}`, `{p1}`, …) so a single `matchit::Router`
/// accepts the full set without a param-name conflict.
///
/// `matchit` requires the same param NAME at a shared tree position across
/// routes. For example, `POST /workflows/{workflow_name}/start` and
/// `POST /workflows/{id}/cancel` both have a param at segment 2. It also
/// requires distinct names WITHIN one route, as in
/// `.../by-id/{workflow_name}/{workflow_id}/...`. Positional names satisfy
/// both. Class lookup ignores param names. Only structure and static
/// segments matter, because they decide the static-beats-param precedence.
pub(super) fn normalize_route_template(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    let mut idx = 0u32;
    for seg in path.split('/') {
        if seg.is_empty() {
            continue;
        }
        out.push('/');
        if seg.starts_with('{') && seg.ends_with('}') {
            out.push_str("{p");
            out.push_str(&idx.to_string());
            out.push('}');
            idx += 1;
        } else {
            out.push_str(seg);
        }
    }
    if out.is_empty() {
        out.push('/');
    } else if path.len() > 1 && path.ends_with('/') {
        // Preserve a literal trailing slash. `matchit` binds it as a distinct route from the
        // no-slash form. Dropping it here would collide two separately registered routes onto one
        // template (e.g. the by-id empty-`workflow_id` guard and its name-only sibling).
        out.push('/');
    }
    out
}

/// Per-method radix-tree matchers over one route table.
///
/// Keyed per HTTP method because the same path can carry a different value per
/// method (e.g. `GET /admin/schedules/{id}` is `ReadOnly`, `DELETE` is
/// `Mutating`).
pub type RouteMatchers<T> = HashMap<axum::http::Method, matchit::Router<T>>;

/// Build [`RouteMatchers`] from `(template, value)` pairs. `table` names the
/// source table in a conflict log.
pub fn build_route_matchers<T>(
    table: &str,
    entries: impl IntoIterator<Item = (&'static str, T)>,
) -> RouteMatchers<T> {
    let mut by_method: RouteMatchers<T> = HashMap::new();
    for (template, value) in entries {
        let Some((method, path)) = template.split_once(' ') else {
            debug_assert!(false, "malformed {table} template: {template}");
            continue;
        };
        let Ok(method) = method.parse::<axum::http::Method>() else {
            debug_assert!(false, "unknown method in {table}: {template}");
            continue;
        };
        let normalized = normalize_route_template(path);
        let router = by_method.entry(method).or_default();
        if let Err(e) = router.insert(normalized, value) {
            // Fail closed, never panic: a future post-normalization collision must not crash the
            // first request and poison the `OnceLock`. A skipped route stays unmatched, and every
            // caller treats unmatched as the restrictive answer. The build-time
            // `route_class_matchers_build_without_conflict` test (debug_assert active) still fails
            // CI on any conflict.
            tracing::error!(
                table = %table,
                template = %template,
                error = %e,
                "harvest: route matcher insert failed; route will fail closed"
            );
            debug_assert!(false, "matcher insert conflict for '{template}': {e}");
        }
    }
    by_method
}

/// Look up `path` for `method` in `matchers`.
///
/// `HEAD` is looked up under `GET`: axum serves `HEAD` via the `GET`
/// handler, so a `HEAD` probe inherits that route's value.
pub fn match_route<'m, T>(
    matchers: &'m RouteMatchers<T>,
    method: &axum::http::Method,
    path: &'m str,
) -> Option<matchit::Match<'m, 'm, &'m T>> {
    let lookup_method = if *method == axum::http::Method::HEAD {
        &axum::http::Method::GET
    } else {
        method
    };
    matchers.get(lookup_method)?.at(path).ok()
}

/// Per-method matchers over `CLASSIFIED_ROUTES`, built once.
pub(super) fn route_class_matchers() -> &'static RouteMatchers<RouteClass> {
    static MATCHERS: std::sync::OnceLock<RouteMatchers<RouteClass>> = std::sync::OnceLock::new();
    MATCHERS.get_or_init(|| {
        build_route_matchers("CLASSIFIED_ROUTES", CLASSIFIED_ROUTES.iter().copied())
    })
}

/// Resolve the `RouteClass` of a concrete (nest-stripped) request path for the
/// given method. **Fail closed:** an unknown method OR an unmatched path
/// resolves to [`RouteClass::Mutating`], so a read-only principal is denied a
/// route no one classified.
///
/// `HEAD` is looked up under `GET`, because axum serves `HEAD` via the `GET`
/// handler. A `HEAD` probe of a readable resource inherits the read class.
/// Otherwise it would fail closed to `Mutating`. A read-only dashboard's
/// existence or size probe would then get a 403.
pub fn classify_route(method: &axum::http::Method, path: &str) -> RouteClass {
    classified_route(method, path).unwrap_or(RouteClass::Mutating)
}

/// The `CLASSIFIED_ROUTES` class of a request, or `None` for an unclassified
/// route.
///
/// The API rate limiter classes a `None` route by its method. Use [`classify_route`] for an access
/// decision. It fails closed.
pub fn classified_route(method: &axum::http::Method, path: &str) -> Option<RouteClass> {
    match_route(route_class_matchers(), method, path).map(|m| *m.value)
}

/// Path prefixes under which every mutation is admin-only.
///
/// This catches a future token or module route that someone forgets to add to
/// [`autumn_harvest::audit::ADMIN_SCOPE_ROUTES`].
const ADMIN_SCOPE_PREFIXES: &[&str] = &["/admin/tokens", "/admin/modules", "/modules"];

/// Vantage routes that only the admin scope can reach (issue #2972).
///
/// Vantage is nested at `/ui` inside the auth layers, so those layers see the
/// `/ui` path. The API answer templates in
/// [`autumn_harvest::audit::ADMIN_SCOPE_ROUTES`] do not match it. Without this
/// entry, a `mutate` token or the `harvest-operator` role reaches the answer
/// form, and `require_harvest_admin` admits each of them.
const VANTAGE_ADMIN_SCOPE_ROUTES: &[&str] = &["POST /ui/workflows/{id}/agent-answers/{kind}"];

/// Whether only an `admin`-scoped token may call this route.
///
/// Backed by [`autumn_harvest::audit::ADMIN_SCOPE_ROUTES`] and
/// [`VANTAGE_ADMIN_SCOPE_ROUTES`], plus any mutation under
/// [`ADMIN_SCOPE_PREFIXES`]. A path that matches none of them is not
/// admin-only, but [`classify_route`] still treats it as `Mutating`.
pub fn requires_admin_scope(method: &axum::http::Method, path: &str) -> bool {
    static MATCHERS: std::sync::OnceLock<RouteMatchers<()>> = std::sync::OnceLock::new();
    let safe = matches!(
        *method,
        axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS
    );
    let under_prefix = ADMIN_SCOPE_PREFIXES.iter().any(|prefix| {
        path.strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    });
    if !safe && under_prefix {
        return true;
    }
    let matchers = MATCHERS.get_or_init(|| {
        build_route_matchers(
            "ADMIN_SCOPE_ROUTES",
            autumn_harvest::audit::ADMIN_SCOPE_ROUTES
                .iter()
                .chain(VANTAGE_ADMIN_SCOPE_ROUTES)
                .map(|route| (*route, ())),
        )
    });
    match_route(matchers, method, path).is_some()
}

/// The positional name of the execution-id parameter in a route template.
///
/// `{exec_id}` and `{run_exec_id}` are execution ids wherever they occur.
/// `{id}` is one only directly under `/workflows/`. Elsewhere `{id}` names a
/// token, gate or schedule, whose UUID bits do not encode a shard.
fn execution_param(template: &str) -> Option<String> {
    let (_, path) = template.split_once(' ')?;
    let params = path
        .split('/')
        .filter(|seg| seg.starts_with('{') && seg.ends_with('}'));
    for (idx, param) in params.enumerate() {
        let is_exec = matches!(param, "{exec_id}" | "{run_exec_id}")
            || (param == "{id}" && path.starts_with("/workflows/{id}"));
        if is_exec {
            return Some(format!("p{idx}"));
        }
    }
    None
}

/// Parse one raw path segment as an execution id.
///
/// The segment is percent-decoded first, as axum's `Path` extractor does.
fn parse_execution_segment(raw: &str) -> Option<autumn_harvest::types::ExecutionId> {
    let decoded = percent_encoding::percent_decode_str(raw)
        .decode_utf8()
        .ok()?;
    let uuid = uuid::Uuid::parse_str(&decoded).ok()?;
    Some(autumn_harvest::types::ExecutionId::from_uuid(uuid))
}

/// The execution id a Vantage route under `/ui` names, if any.
///
/// Vantage names an execution as `/ui/workflows/{id}/...` or
/// `/ui/dags/{dag_name}/runs/{run_exec_id}/...`.
fn ui_execution_id(path: &str) -> Option<autumn_harvest::types::ExecutionId> {
    let mut segments = path.strip_prefix("/ui/")?.split('/');
    match (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) {
        (Some("workflows"), Some(id), _, _) | (Some("dags"), Some(_), Some("runs"), Some(id)) => {
            parse_execution_segment(id)
        }
        _ => None,
    }
}

/// The execution id a route names in its path, if any.
///
/// A management route is matched against `CLASSIFIED_ROUTES`. Only the
/// parameter [`execution_param`] picks is decoded, so a token or gate UUID
/// never yields a shard. A Vantage route under `/ui` uses
/// [`ui_execution_id`].
pub fn execution_id_in_path(
    method: &axum::http::Method,
    path: &str,
) -> Option<autumn_harvest::types::ExecutionId> {
    static MATCHERS: std::sync::OnceLock<RouteMatchers<Option<String>>> =
        std::sync::OnceLock::new();
    if path.starts_with("/ui/") {
        return ui_execution_id(path);
    }
    let matchers = MATCHERS.get_or_init(|| {
        build_route_matchers(
            "CLASSIFIED_ROUTES",
            CLASSIFIED_ROUTES
                .iter()
                .map(|(template, _)| (*template, execution_param(template))),
        )
    });
    let matched = match_route(matchers, method, path)?;
    let param = matched.value.as_deref()?;
    parse_execution_segment(matched.params.get(param)?)
}

/// A `403 Forbidden` for a read-only principal that attempted a mutation. It is distinct from the
/// anonymous `401` the admin gate emits.
///
/// Built directly rather than via an `AutumnError` constructor so it does not depend on an
/// autumn-web `forbidden` helper.
pub fn read_only_forbidden_response() -> axum::response::Response {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "error": "read-only principal: mutation not permitted"
        })),
    )
        .into_response()
}

/// The opt-in, class-aware enforcement layer.
///
/// Installed on `harvest_api_router` **only** under [`crate::HarvestPlugin::api_with_role_auth`].
/// The default and `api_with_auth` paths never see it.
///
/// Request order under the role-auth mount:
///
/// 1. Embedder auth middleware. It sets the `Session` extension.
/// 2. **This layer**. It reads Session, method and path.
/// 3. Per-route `require_admin`. It is a no-op under the auth boundary.
/// 4. The handler.
///
/// So this layer stops a read-only principal at the route boundary. That happens before the admin
/// write-gate inside any handler runs. This is why the admin auth boundary is safe to enable. It
/// lets read-only principals reach admin-gated `ReadOnly` routes and the SSE stream. Its only extra
/// grant to them is READS. Every state-writing handler sits on a `Mutating` route, and this layer
/// already denies those. An unclassified route fails closed to `Mutating`.
pub async fn enforce_read_only_class(
    request: axum::extract::Request,
    next: Next,
) -> axum::response::Response {
    let session = request.extensions().get::<Session>().cloned();
    // OPTIONS is a preflight/metadata verb, never a mutation. A credential-less
    // CORS preflight carries no Session and already passes (below). This also
    // admits a rare cookie-bearing same-origin OPTIONS from a read-only
    // principal, which would otherwise fail closed to 403.
    if *request.method() != axum::http::Method::OPTIONS
        && has_harvest_readonly_access(session).await
    {
        let class = classify_route(request.method(), request.uri().path());
        if deny_readonly_mutation(true, class) {
            // A denied attempt is always logged so operators can detect a misconfigured or probing
            // client. No DB audit row is written here. This layer runs before a pooled connection
            // is acquired, and a write on every probe would be a DoS vector.
            tracing::warn!(
                method = %request.method(),
                path = %request.uri().path(),
                "harvest: read-only principal denied mutation (403)"
            );
            return read_only_forbidden_response();
        }
    }
    next.run(request).await
}

/// The class gate for a **known-mutating** generated MCP tool route.
///
/// The generated MCP tool routes are registered app-level (via `AppBuilder::routes`). That is
/// outside the nested management router that [`enforce_read_only_class`] wraps. Without this gate,
/// a read-only principal could reach them as an unguarded write surface. That layer resolves the
/// class from `CLASSIFIED_ROUTES` by path. Here the caller ([`crate::mcp_tools::build_tool_route`])
/// already knows the route is a mutation ([`crate::mcp_tools::ToolKind::is_mutation`]). So this
/// denies a read-only principal with `403`, with no path lookup. Installed **only** on mutating
/// tools and **only** under `api_with_role_auth`. Read tools (`status`/`watch`) never carry it.
///
/// This one gate closes both invocation paths. One is the direct HTTP path of the tool. The other
/// is the `/mcp` JSON-RPC `tools/call` envelope. autumn-web re-dispatches that envelope through
/// this route with the forwarded credential of the caller.
pub async fn enforce_read_only_mcp_mutation(
    request: axum::extract::Request,
    next: Next,
) -> axum::response::Response {
    let session = request.extensions().get::<Session>().cloned();
    if has_harvest_readonly_access(session).await {
        tracing::warn!(
            method = %request.method(),
            path = %request.uri().path(),
            "harvest: read-only principal denied MCP mutation tool (403)"
        );
        return read_only_forbidden_response();
    }
    next.run(request).await
}
