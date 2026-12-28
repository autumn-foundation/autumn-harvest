//! The builder options of [`HarvestPlugin`].

use std::any::Any;
use std::sync::Arc;

use autumn_harvest::builder::{HarvestBuilder, WorkerConfig};
use autumn_harvest::info::{ActivityInfo, DagInfo, WorkflowInfo};

use super::HarvestPlugin;
#[cfg(feature = "connectors")]
use super::connectors::ConnectorRegistration;

impl HarvestPlugin {
    /// Create a plugin with no workflows, activities, dags, or API mount.
    #[must_use]
    pub fn new() -> Self {
        Self {
            builder: HarvestBuilder::default(),
            api_path: None,
            api_middleware: None,
            mcp_tool_middleware: None,
            mcp_tools_enabled: false,
            mcp_tools_prefix: None,
            mcp_tasks_enabled: false,
            mcp_tasks_path: None,
            decode_payloads_on_read: false,
            role_auth_enabled: false,
            api_tokens_enabled: false,
            authorizer: None,
            api_rate_limit: None,
            roles: None,
            #[cfg(feature = "oidc")]
            oidc: None,
            allow_unauthenticated_mutations: false,
            status_thresholds: crate::status_summary::StatusThresholds::default(),
            canary_config: None,
            agent_overlay_store: None,
            #[cfg(feature = "webhooks")]
            webhook_triggers: Vec::new(),
            #[cfg(feature = "connectors")]
            connectors: Vec::new(),
            #[cfg(feature = "metrics")]
            metrics_scrape_enabled: false,
            require_embedded_harvest_mode: false,
            durable_route_max_waiters: crate::durable_route::DEFAULT_MAX_WAITERS,
            durable_route_max_chain_steps: crate::durable_route::DEFAULT_MAX_CHAIN_STEPS,
            durable_route_max_streams: crate::durable_route::DEFAULT_MAX_STREAMS,
            cost_deferral: crate::cost::CostDeferral::default(),
            concurrency_raise_settle_delay: None,
            #[cfg(feature = "sqlite")]
            sqlite_path: None,
            #[cfg(feature = "sqlite")]
            sqlite_per_tenant: false,
            #[cfg(feature = "sqlite")]
            sqlite_tenant_replica: None,
            #[cfg(feature = "sqlite")]
            sqlite_slots: None,
        }
    }

    /// Register workflow definitions produced by `autumn_harvest::workflows!`.
    #[must_use]
    pub fn workflows(mut self, workflows: Vec<WorkflowInfo>) -> Self {
        self.builder = self.builder.workflows(workflows);
        self
    }

    /// Register activity definitions produced by `autumn_harvest::activities!`.
    #[must_use]
    pub fn activities(mut self, activities: Vec<ActivityInfo>) -> Self {
        self.builder = self.builder.activities(activities);
        self
    }

    /// Register DAG definitions produced by `autumn_harvest::dags!`.
    #[must_use]
    pub fn dags(mut self, dags: Vec<DagInfo>) -> Self {
        self.builder = self.builder.dags(dags);
        self
    }

    /// Register declarative update handlers produced by `autumn_harvest::updates!`.
    #[must_use]
    pub fn updates(mut self, updates: Vec<autumn_harvest::UpdateHandlerInfo>) -> Self {
        self.builder = self.builder.updates(updates);
        self
    }

    /// Register declarative query handlers produced by `autumn_harvest::queries!`.
    #[must_use]
    pub fn queries(mut self, queries: Vec<autumn_harvest::QueryHandlerInfo>) -> Self {
        self.builder = self.builder.queries(queries);
        self
    }

    /// Register declarative signal handlers produced by `autumn_harvest::signals!`.
    #[must_use]
    pub fn signals(mut self, signals: Vec<autumn_harvest::SignalHandlerInfo>) -> Self {
        self.builder = self.builder.signals(signals);
        self
    }

    /// Register typed shared state visible to workflow and activity handlers.
    #[must_use]
    pub fn state<T: Any + Send + Sync>(mut self, value: T) -> Self {
        self.builder = self.builder.state(value);
        self
    }

    /// Host the durable agent: its workflows, its activities and `harness`.
    ///
    /// It calls `autumn_harvest_agent::register`, so it works on both
    /// backends. On SQLite the driver of the plugin runs the agent, and the
    /// app needs no `SqliteRuntime` of its own. Send ops through
    /// `sqlite::agent`. On Postgres, send them through
    /// `autumn_harvest_agent::postgres`. Call it once.
    #[must_use]
    pub fn agent(mut self, harness: autumn_harvest_agent::AgentHarness) -> Self {
        self.builder = autumn_harvest_agent::register(self.builder, harness);
        self
    }

    /// Configure the worker runtime.
    #[must_use]
    pub fn worker(mut self, config: WorkerConfig) -> Self {
        self.builder = self.builder.worker(config);
        self
    }

    /// Register the payload codec `codec` under `key_id`.
    ///
    /// It calls `HarvestBuilder::payload_codec_key`, so it works on both
    /// backends. The first key that is registered is the active key until
    /// [`active_payload_codec_key`](Self::active_payload_codec_key) names
    /// another one.
    ///
    /// # Panics
    ///
    /// Panics on an invalid key id, as the builder does.
    #[must_use]
    pub fn payload_codec_key(
        mut self,
        key_id: &str,
        codec: impl autumn_harvest::payload_codec::PayloadCodec + 'static,
    ) -> Self {
        self.builder = self.builder.payload_codec_key(key_id, codec);
        self
    }

    /// Make the registered key `key_id` the key of each new encode.
    ///
    /// It calls `HarvestBuilder::active_payload_codec_key`, so it works on
    /// both backends.
    ///
    /// # Panics
    ///
    /// Panics on a key id that is not registered, as the builder does.
    #[must_use]
    pub fn active_payload_codec_key(mut self, key_id: &str) -> Self {
        self.builder = self.builder.active_payload_codec_key(key_id);
        self
    }

    /// Encode the payload columns at rest, as well as the history.
    ///
    /// It calls `HarvestBuilder::encode_payload_columns`, so it works on
    /// both backends.
    #[must_use]
    pub fn encode_payload_columns(mut self) -> Self {
        self.builder = self.builder.encode_payload_columns();
        self
    }

    /// Add a workflow schedule in code (issue #2471).
    ///
    /// The scheduler upserts it at boot on both backends. An operator
    /// override from `PATCH /admin/schedules/{id}` wins over it. With
    /// `harvest.scheduler_enabled = false` it never fires. A schedule of an
    /// unknown workflow fails the build on Postgres and the boot on SQLite.
    #[must_use]
    pub fn workflow_schedule(mut self, schedule: autumn_harvest::policy::WorkflowSchedule) -> Self {
        self.builder = self.builder.workflow_schedule(schedule);
        self
    }

    /// Add completion triggers in code.
    ///
    /// It calls `HarvestBuilder::completion_triggers`, so it works on both
    /// backends. Each start syncs them as static rows: Postgres into each
    /// shard, SQLite into each Harvest file. A trigger with an unknown
    /// workflow fails the build on both backends.
    #[must_use]
    pub fn completion_triggers(
        mut self,
        triggers: Vec<autumn_harvest::completion_trigger::CompletionTrigger>,
    ) -> Self {
        self.builder = self.builder.completion_triggers(triggers);
        self
    }

    /// Turn on the opt-in write ledger of agent writes (issue #3073).
    ///
    /// It calls `HarvestBuilder::write_ledger`, so it works on both
    /// backends. On SQLite the driver passes the config to each runtime, a
    /// tenant runtime included. The ledger is off by default.
    #[must_use]
    pub fn write_ledger(mut self, config: autumn_harvest::write_ledger::WriteLedgerConfig) -> Self {
        self.builder = self.builder.write_ledger(config);
        self
    }

    /// Export the audit rows to a sink (issue #953).
    ///
    /// It calls `HarvestBuilder::audit_export`, so it works on both
    /// backends. The fields are the `audit_export_*` options of the
    /// builder. A bad webhook, a webhook with no secret or a short chain key
    /// fails the start. See `docs/audit-export.md`.
    #[must_use]
    pub fn audit_export(
        mut self,
        config: autumn_harvest::audit_export::AuditExportBuilderConfig,
    ) -> Self {
        self.builder = self.builder.audit_export(config);
        self
    }

    /// Configure the background retention job (history/audit pruning).
    #[must_use]
    pub fn retention(mut self, config: autumn_harvest::retention::RetentionConfig) -> Self {
        self.builder = self.builder.retention(config);
        self
    }

    /// Ship the history of each run to `archiver` before retention removes
    /// the run.
    ///
    /// It calls `HarvestBuilder::history_archiver`, so it works on both
    /// backends. A failed or a timed-out archive keeps the run until the next
    /// pass. `RetentionConfig::archival_timeout_secs` bounds each archive.
    #[must_use]
    pub fn history_archiver(mut self, archiver: impl autumn_harvest::HistoryArchiver) -> Self {
        self.builder = self.builder.history_archiver(archiver);
        self
    }

    /// Set the completion-callback config: the host allowlist, the secret,
    /// the default targets, the retry policy and the deliverer.
    ///
    /// It calls `HarvestBuilder::completion_callback_settings`, so it works
    /// on both backends. The start route checks each per-run target against
    /// its allowlist. See `docs/completion-callbacks.md`.
    #[must_use]
    pub fn completion_callbacks(
        mut self,
        config: autumn_harvest::completion_callback::CompletionCallbackBuilderConfig,
    ) -> Self {
        self.builder = self.builder.completion_callback_settings(config);
        self
    }

    /// Turn on automatic load shedding for the queues in `config` (issue #1794).
    ///
    /// A queue with an old backlog then refuses new starts with `429` and
    /// `Retry-After`. See `docs/operations/load-shedding.md`. On SQLite the
    /// option sheds no start yet. That is a gap, which the same page states.
    #[must_use]
    pub fn load_shed(mut self, config: autumn_harvest::load_shed::LoadShedConfig) -> Self {
        self.builder = self.builder.load_shed(config);
        self
    }

    /// Turn on the build ramp guard (issue #1814).
    ///
    /// The guard aborts a build ramp when the target build fails or ND-blocks
    /// more runs than the base build. It runs on both backends. See
    /// `docs/operations/build-ramp-guard.md`.
    #[must_use]
    pub fn ramp_guard(mut self, config: autumn_harvest::ramp_guard::RampGuardConfig) -> Self {
        self.builder = self.builder.ramp_guard(config);
        self
    }

    /// How long a keyed workflow start's idempotency claim is retained
    /// (issue #808; default 24 h).
    ///
    /// Broker connectors (issue #944) rely on it. A `BrokerCoordinates`
    /// binding dedupes through this claim. So "one execution per message"
    /// lasts exactly as long as the window. Brokers can replay much older than
    /// a day: a Kafka consumer-group reset or topic replay, or an SQS message
    /// redelivered across many receives. A redelivery after the claim is
    /// purged reserves the key as *fresh* and starts a second execution.
    /// Size this to how far back your broker can replay. Harvest warns at
    /// startup when a coordinate-dedupe binding keeps the default.
    #[must_use]
    pub fn start_idempotency_window(mut self, window: std::time::Duration) -> Self {
        self.builder = self.builder.start_idempotency_window(window);
        self
    }

    /// Cap the durable-route requests that wait for a result at the same time
    /// in this process. The default is
    /// [`DEFAULT_MAX_WAITERS`](crate::durable_route::DEFAULT_MAX_WAITERS).
    ///
    /// Each waiting request holds one Postgres `LISTEN` connection. A request
    /// that finds the cap full answers pending at once. `0` means that no
    /// request waits. A completed run needs no wait, so its retry still gets
    /// the result.
    #[must_use]
    pub const fn durable_route_max_waiters(mut self, max_waiters: usize) -> Self {
        self.durable_route_max_waiters = max_waiters;
        self
    }

    /// Cap the continue-as-new steps that one durable-route request follows.
    /// The default is
    /// [`DEFAULT_MAX_CHAIN_STEPS`](crate::durable_route::DEFAULT_MAX_CHAIN_STEPS).
    ///
    /// Each step is one successor lookup. A step follows a chain to its newest
    /// run of the same type, or across one change of workflow type or one
    /// workflow-level retry. A chain needs at most one step more than its
    /// changes of type and its retries. Past the cap, a walk that met a live
    /// run answers pending. A walk that read only ended runs answers `500`
    /// `result-unavailable`, because every retry repeats it. A value below 1
    /// counts as 1, so a finished chain of one type resolves.
    ///
    /// A durable stream counts one step for each run of the lineage, a
    /// same-type successor too. Past the cap, the stream ends with
    /// `result-unavailable`.
    #[must_use]
    pub const fn durable_route_max_chain_steps(mut self, steps: usize) -> Self {
        self.durable_route_max_chain_steps = if steps == 0 { 1 } else { steps };
        self
    }

    /// Cap the durable streams in this process. The default is
    /// [`DEFAULT_MAX_STREAMS`](crate::durable_route::DEFAULT_MAX_STREAMS).
    ///
    /// Each stream takes a slot, and a stream of a live run also holds one
    /// Postgres `LISTEN` connection. A stream request that finds the cap
    /// full answers `202` pending with `Retry-After: 1`. `0` turns streams
    /// off. The cap is for each process, not for each principal.
    #[must_use]
    pub const fn durable_route_max_streams(mut self, max_streams: usize) -> Self {
        self.durable_route_max_streams = max_streams;
        self
    }

    /// Defer these activity types while the autumn cost signal is high
    /// (autumn#1720).
    ///
    /// The signal is the app's `autumn_web::cost::CostSignal`. It is high
    /// while its value is above `[cost] defer_threshold`. The workers then
    /// claim no task of these types. Each task stays `PENDING`, uses no
    /// attempt and holds no slot. When the signal falls, the next poll
    /// claims it. Other activities and every workflow task run as usual.
    ///
    /// A later call replaces the list. An empty list turns the hold off.
    /// `try_build` rejects a local activity in the list. See
    /// `docs/cost-deferral.md`.
    #[must_use]
    pub fn cost_deferrable_activities<I, S>(mut self, activities: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.cost_deferral.activities = activities.into_iter().map(Into::into).collect();
        self
    }

    /// Set the time before a held dispatch reference returns to the channel
    /// (autumn#1720). Only a worker with a dispatch channel uses it. The
    /// SQLite driver also wakes at it while it holds a ready task. The
    /// default is 5 seconds. The minimum is 1 second.
    #[must_use]
    pub const fn cost_hold_recheck(mut self, recheck: std::time::Duration) -> Self {
        self.cost_deferral.recheck = Some(recheck);
        self
    }

    /// Set the base wait of the settle passes after a raise of a
    /// concurrency limit.
    ///
    /// Another process applies a new limit only after its cache reloads. A
    /// run that it starts before then stores the old limit. The settle
    /// passes raise that run later, at multiples of this wait. The default
    /// is a little more than the cache lifetime. Both backends use it.
    #[must_use]
    pub const fn concurrency_raise_settle_delay(mut self, delay: std::time::Duration) -> Self {
        self.concurrency_raise_settle_delay = Some(delay);
        self
    }

    /// Enable the **opt-in durable per-execution workflow log sink** (issue
    /// #790).
    ///
    /// With it, Harvest also persists per execution each line from the
    /// `ctx.logger()` / `ctx.log_info` / `ctx.log_warn` / `ctx.log_error`
    /// entry points (issue #379). One call reads them back, with no external
    /// log aggregation. Use `GET /api/harvest/workflows/{id}/logs`, the
    /// `harvest workflow logs` CLI command, or the Vantage **Logs** panel.
    ///
    /// **Off by default, and additive.** Without this call `ctx.logger()`
    /// behaves exactly as before (`tracing`-only), and the workflow body does
    /// not change either way.
    ///
    /// ```rust,no_run
    /// # use autumn_harvest_plugin::HarvestPlugin;
    /// # use autumn_harvest::WorkflowLogPolicy;
    /// // Defaults: 1,000 lines per execution, 4 KiB per line.
    /// let plugin = HarvestPlugin::new().workflow_log_persistence(WorkflowLogPolicy::new());
    /// ```
    ///
    /// See [`docs/workflow-logs.md`](https://github.com/autumn-foundation/autumn-harvest/blob/main/docs/workflow-logs.md)
    /// for the full contract.
    #[must_use]
    pub fn workflow_log_persistence(
        mut self,
        policy: autumn_harvest::context::WorkflowLogPolicy,
    ) -> Self {
        self.builder = self.builder.workflow_log_persistence(policy);
        self
    }

    /// Put the Harvest file of the SQLite backend at `path` (issue #2467).
    ///
    /// `[harvest.sqlite] path` and `AUTUMN_HARVEST_SQLITE__PATH` still win,
    /// so an operator can move the file without a rebuild. With none of the
    /// three, the file sits next to the app database. Each app in one
    /// process, as in a test binary, needs its own file: the runtime holds
    /// an exclusive writer lock on it.
    #[cfg(feature = "sqlite")]
    #[must_use]
    pub fn sqlite_path(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.sqlite_path = Some(path.into());
        self
    }

    /// Run one Harvest per open tenant of the app's SQLite fleet (issue
    /// #2472).
    ///
    /// Each tenant database `acme.db` gets its own Harvest file,
    /// `acme.harvest.db`, and its own driver. The fleet starts the driver
    /// when it opens the tenant and stops it when it closes the tenant. A
    /// tenant delete removes the Harvest file. The control Harvest keeps
    /// running beside them.
    ///
    /// App code reaches a tenant through
    /// [`HarvestFleet`](crate::sqlite::HarvestFleet). `.api(path)` also
    /// serves `{path}/tenants/{key}/..`. The boot fails when the app has no
    /// fleet. Split and external mode refuse it at build.
    #[cfg(feature = "sqlite")]
    #[must_use]
    pub const fn sqlite_per_tenant(mut self) -> Self {
        self.sqlite_per_tenant = true;
        self
    }

    /// Spread the runs over `shard_count` Harvest files, one for each slot of
    /// a named SQLite fleet.
    ///
    /// The count is a power of two from 1 to 16384. Each run lands on the
    /// slot that the shard router picks, as a Postgres run lands on its
    /// shard. `[harvest.sqlite.slots]` sets the same mode, and its values
    /// win. It refuses [`Self::sqlite_per_tenant`].
    #[cfg(feature = "sqlite")]
    #[must_use]
    pub const fn sqlite_slots(mut self, shard_count: u32) -> Self {
        self.sqlite_slots = Some(shard_count);
        self
    }

    /// Ship each tenant Harvest file to `replica`, with its tenant database.
    ///
    /// It needs [`Self::sqlite_per_tenant`] or [`Self::sqlite_slots`]. The
    /// files ship only when the fleet replicates. By default the plugin
    /// builds the destination from `[replication]`, as the fleet does. Set
    /// it here when app code builds the fleet replication. Give it the same
    /// destination and settings.
    ///
    /// Each file ships under
    /// [`tenant_harvest_replica_root`](crate::sqlite::tenant_harvest_replica_root).
    /// A takeover restores the file before the tenant driver starts.
    ///
    /// In slot mode the plugin installs the replication of the slot fleet
    /// from `replica`, under the root suffix `fleets/harvest`. Each slot file
    /// ships under the epoch of its slot.
    #[cfg(feature = "sqlite")]
    #[must_use]
    pub fn sqlite_tenant_replica(mut self, replica: crate::sqlite::TenantReplica) -> Self {
        self.sqlite_tenant_replica = Some(replica);
        self
    }

    /// Mount the Harvest management API under `path`.
    #[must_use]
    pub fn api(mut self, path: impl Into<String>) -> Self {
        self.api_path = Some(path.into());
        self
    }

    /// Mount the Harvest management API under `path`, protected by the given
    /// tower middleware layer.
    ///
    /// With [`Self::mcp_tools`] / [`Self::mcp_tools_at`], the same layer also
    /// wraps every generated MCP tool route (issue #597 hardening). Those
    /// routes go through `AppBuilder::routes(...)`, not `nest()`. Without
    /// this, they would skip this middleware. They would then be reachable
    /// unauthenticated at their own HTTP path, while the rest of the Harvest
    /// API requires a credential.
    #[must_use]
    pub fn api_with_auth<M>(mut self, path: impl Into<String>, middleware: M) -> Self
    where
        M: tower::Layer<autumn_web::reexports::axum::routing::Route>
            + Clone
            + Send
            + Sync
            + 'static,
        M::Service: tower::Service<autumn_web::reexports::axum::extract::Request>
            + Clone
            + Send
            + Sync
            + 'static,
        <M::Service as tower::Service<autumn_web::reexports::axum::extract::Request>>::Response:
            autumn_web::reexports::axum::response::IntoResponse + 'static,
        <M::Service as tower::Service<autumn_web::reexports::axum::extract::Request>>::Error:
            Into<std::convert::Infallible> + 'static,
        <M::Service as tower::Service<autumn_web::reexports::axum::extract::Request>>::Future:
            Send + 'static,
    {
        self.api_path = Some(path.into());
        // Issue #1978: host auth and OIDC login are alternatives. The last
        // call wins.
        #[cfg(feature = "oidc")]
        {
            self.oidc = None;
        }
        let mcp_middleware = middleware.clone();
        self.mcp_tool_middleware = Some(std::sync::Arc::new(move |method_router| {
            method_router.layer(mcp_middleware.clone())
        }));
        self.api_middleware = Some(Box::new(move |router| router.layer(middleware)));
        self
    }

    /// Mount the Harvest management API under `path`, protected by the given
    /// tower middleware layer, **with the read-only operator role enabled**
    /// (issue #776).
    ///
    /// This behaves exactly like [`Self::api_with_auth`]. `middleware` is the
    /// embedder's authentication layer. It wraps the whole management router
    /// and every generated MCP tool route. This call also installs a
    /// class-aware enforcement layer, which gives a **least-privilege
    /// read-only tier**.
    ///
    /// # The read-only principal contract
    ///
    /// The restriction applies **only** to a principal that the embedder's
    /// `middleware` explicitly marks read-only on the autumn-web `Session`.
    /// One marker is a `role` of `harvest_readonly` / `harvest_operator` /
    /// `operator` / `readonly` / `read_only`. The other is a truthy
    /// `is_harvest_readonly` / `is_harvest_operator` session value. Such a
    /// principal may reach every [`RouteClass::ReadOnly`](autumn_harvest::audit::RouteClass)
    /// route (100% of the read surface). It receives **403 Forbidden** on
    /// every mutating route.
    ///
    /// Some principals keep full access, exactly as under
    /// [`Self::api_with_auth`]. One kind carries an admin marker: a `role` in
    /// {`admin`,`harvest_admin`}, or a truthy `is_harvest_admin`/`is_admin`.
    /// The other kind has no marker at all.
    ///
    /// [`autumn_harvest::audit::CLASSIFIED_ROUTES`] is the single source of
    /// truth for enforcement. Enforcement **fails closed**. A route with no
    /// classification entry counts as a mutation, so read-only principals
    /// get a deny.
    ///
    /// Read-only principals get admin-level **reads** (payload decode, the SSE
    /// event stream) by design — this slice restricts *verbs* (read vs mutate),
    /// not *fields* or *rows*. The nested `/ui` sub-router is not classified, so
    /// read-only principals receive 403 on `/ui` (a documented follow-up).
    #[must_use]
    pub fn api_with_role_auth<M>(mut self, path: impl Into<String>, middleware: M) -> Self
    where
        M: tower::Layer<autumn_web::reexports::axum::routing::Route>
            + Clone
            + Send
            + Sync
            + 'static,
        M::Service: tower::Service<autumn_web::reexports::axum::extract::Request>
            + Clone
            + Send
            + Sync
            + 'static,
        <M::Service as tower::Service<autumn_web::reexports::axum::extract::Request>>::Response:
            autumn_web::reexports::axum::response::IntoResponse + 'static,
        <M::Service as tower::Service<autumn_web::reexports::axum::extract::Request>>::Error:
            Into<std::convert::Infallible> + 'static,
        <M::Service as tower::Service<autumn_web::reexports::axum::extract::Request>>::Future:
            Send + 'static,
    {
        self = self.api_with_auth(path, middleware);
        self.role_auth_enabled = true;
        self
    }

    /// Enable scoped API tokens for the management API (issue #942).
    ///
    /// Installs the token verification + scope-enforcement layer
    /// ([`crate::api_token::enforce_token_scope`]) on the nested
    /// `harvest_api_router`. The layer verifies a bearer that begins with
    /// `hvst_` against the `harvest_api_tokens` table. An unknown, expired or
    /// revoked token gets 401. A `read`-scoped token on a mutating route gets
    /// 403. The audit trail records its stable identity as `token:{id}`.
    ///
    /// A bearer that does **not** begin with `hvst_`, or no bearer, passes
    /// through untouched. So token auth **composes with** an embedder's own
    /// `api_with_auth` middleware and never replaces it (AC7).
    ///
    /// Default off: an embedder that never calls this sees byte-for-byte
    /// unchanged behavior (no layer installed).
    #[must_use]
    pub const fn enable_api_tokens(mut self) -> Self {
        self.api_tokens_enabled = true;
        self
    }

    /// Install an authorizer hook on the management API (issue #1803).
    ///
    /// The hook sees each request after the token and read-only layers. It can
    /// deny by principal, route class, tenant key or shard, and each deny is
    /// audited. It cannot widen a token scope. See [`crate::authz`].
    ///
    /// Default off: with no hook the router is byte-for-byte unchanged.
    #[must_use]
    pub fn with_authorizer(mut self, authorizer: impl crate::authz::HarvestAuthorizer) -> Self {
        self.authorizer = Some(crate::authz::SharedAuthorizer::new(authorizer));
        self
    }

    /// Install custom roles on the management API and Vantage (issue #1978).
    ///
    /// Each request needs a role that allows its route. Host middleware gives
    /// the roles, through a [`crate::roles::RoleGrant`] extension or the
    /// session key [`crate::roles::SESSION_ROLES_KEY`]. A verified token skips
    /// the check. See [`crate::roles`].
    ///
    /// Default off: with no roles the router is byte-for-byte unchanged.
    #[must_use]
    pub fn with_roles(mut self, roles: crate::roles::HarvestRoles) -> Self {
        self.roles = Some(roles);
        self
    }

    /// Mount the management API under `path`, with OIDC login for Vantage and
    /// the API (issue #1978).
    ///
    /// It adds the login routes under `path`, a session boundary, and the
    /// role layer with the roles of `login`. Those roles replace any set by
    /// [`Self::with_roles`]. It declares the auth boundary.
    /// The generated MCP tool routes get the same session check: a `GET`
    /// tool needs a `read` role, any other tool a `mutate` role.
    ///
    /// It replaces an earlier [`Self::api_with_auth`] or
    /// [`Self::api_with_role_auth`], read-only layer included. A later
    /// [`Self::api_with_auth`] replaces it. See [`crate::oidc`].
    #[cfg(feature = "oidc")]
    #[must_use]
    pub fn api_with_oidc(mut self, path: impl Into<String>, login: crate::oidc::OidcLogin) -> Self {
        self.api_path = Some(path.into());
        self.api_middleware = None;
        // The read-only role of `api_with_role_auth` reads host session keys.
        // The login replaces that host auth, so the custom roles decide alone.
        self.role_auth_enabled = false;
        // `build` installs the OIDC tool gate. It needs the API state.
        self.mcp_tool_middleware = None;
        self.oidc = Some(login);
        self
    }

    /// Rate-limit each client of the management API (issue #1827).
    ///
    /// Each verified API token, or each client IP without one, gets one
    /// bucket for mutating routes and one for read routes. A client over its
    /// limit gets `429` with `Retry-After`. `PublicSafe` routes and `OPTIONS`
    /// requests are exempt. See
    /// [`crate::api_rate_limit`].
    ///
    /// Default off: with no limiter the router is byte-for-byte unchanged.
    #[must_use]
    pub const fn with_api_rate_limit(
        mut self,
        rate_limit: crate::api_rate_limit::ApiRateLimit,
    ) -> Self {
        self.api_rate_limit = Some(rate_limit);
        self
    }

    /// Open the mutating routes to a caller with no credential (issue #1802).
    ///
    /// Outside the `dev` profile, a mount with no [`Self::api_with_auth`]
    /// refuses every mutating route with 401. This opt-out restores the
    /// pre-#1802 posture for routes with no admin gate. Those are workflow
    /// start, signal and update (with the with-start variants), reset, DAG
    /// trigger, patch and retry, schedule changes, external-activity
    /// callbacks and worker drain. The opt-out also opens the Vantage form
    /// posts and the mutating MCP tool routes that have no admin gate.
    /// Admin-gated routes keep their gate.
    ///
    /// Outside `dev`, startup logs a warning while the opt-out is set. Prefer
    /// [`Self::api_with_auth`] or [`Self::enable_api_tokens`]. Tokens do not
    /// cover the MCP tool routes.
    #[must_use]
    pub const fn allow_unauthenticated_mutations(mut self) -> Self {
        self.allow_unauthenticated_mutations = true;
        self
    }

    /// Expose every `#[workflow(mcp)]` workflow, and every `#[dag(mcp)]`
    /// unified DAG, as MCP tools (issue #597; DAG support added in issue #601
    /// follow-up).
    ///
    /// Generates typed `start_{wf}` / `{wf}_status` / `signal_{wf}` /
    /// `{wf}_watch` routes under `{api_path}/mcp` (default
    /// `/api/harvest/mcp`). Each `#[update(workflow = "…", mcp)]` handler adds
    /// one `{wf}_update_{name}` route. They register as app-level routes, so
    /// autumn-web's `AppBuilder::mount_mcp("/mcp")` projects them into the MCP
    /// tool catalog. The app author still mounts the MCP endpoint and secures
    /// it with `secure_mcp`.
    ///
    /// A `#[dag(mcp)]` DAG gets a reduced three-tool set instead:
    /// `start_{dag}` / `{dag}_status` / `{dag}_watch`. A DAG never consumes
    /// signals and has no update handlers, so it gets no `signal_{dag}` and no
    /// update tools. Its `start_{dag}` tool goes through the DAG trigger
    /// contract, not the generic workflow-start path. That contract enforces
    /// the admission gates, `max_active_runs` and the paused state.
    ///
    /// Opt-in only: workflows and DAGs without the `mcp` attribute never
    /// surface, and the mutating tools are never part of autumn-web's
    /// read-only `expose_all_as_mcp` hatch.
    #[cfg(feature = "mcp")]
    #[must_use]
    pub const fn mcp_tools(mut self) -> Self {
        self.mcp_tools_enabled = true;
        self
    }

    /// Like [`Self::mcp_tools`], mounting the generated tool routes under an
    /// explicit prefix instead of `{api_path}/mcp`.
    #[cfg(feature = "mcp")]
    #[must_use]
    pub fn mcp_tools_at(mut self, prefix: impl Into<String>) -> Self {
        self.mcp_tools_enabled = true;
        self.mcp_tools_prefix = Some(prefix.into());
        self
    }

    /// Serve each `#[workflow(mcp)]` workflow as an MCP Task (issue #2005).
    ///
    /// The route speaks JSON-RPC at `{tools prefix}/tasks`, default
    /// `/api/harvest/mcp/tasks`. Point an MCP client with the
    /// `io.modelcontextprotocol/tasks` extension at it. See
    /// `docs/mcp-tools.md`.
    #[cfg(feature = "mcp")]
    #[must_use]
    pub const fn mcp_tasks(mut self) -> Self {
        self.mcp_tasks_enabled = true;
        self
    }

    /// Like [`Self::mcp_tasks`], with the route at `path`.
    #[cfg(feature = "mcp")]
    #[must_use]
    pub fn mcp_tasks_at(mut self, path: impl Into<String>) -> Self {
        self.mcp_tasks_enabled = true;
        self.mcp_tasks_path = Some(path.into());
        self
    }

    /// Decode codec-encrypted payloads on the operator read path (issue #608).
    ///
    /// Explicit opt-in, default **off**. Without this call, responses are
    /// byte-for-byte identical and no handler consults the codec registry.
    ///
    /// With it, the Vantage UI and the management API read surfaces decode
    /// stored codec envelopes. The surfaces are `/result`, history export
    /// under `payload_policy=full`, describe, `/history`, `/stack`,
    /// `GET /dead-letters` and the SSE event stream. They decode **only** for
    /// a request that passes the harvest-admin predicate of the
    /// `require_admin` layer. A non-admin caller on an ungated route still sees
    /// the stored bytes.
    ///
    /// Each request that decodes or degrades at least one envelope writes a
    /// best-effort `payload.decode_read` audit record. So plaintext reads are
    /// accountable. A per-field decode failure, such as a bad key or a
    /// rotated-away codec id, degrades to an `_harvest_undecodable` marker,
    /// never a 500. Stored rows are never mutated.
    ///
    /// With [`Self::api_with_auth`], each request that reaches the API is an
    /// admin. Decode then applies to all of them, as the boundary intends.
    ///
    /// See `docs/operations/read-path-decode.md` for the full operator guide,
    /// including the provenance caveat (decoded values are not authenticated)
    /// and the deliberately-undecoded list surfaces.
    #[must_use]
    pub const fn decode_payloads_on_read(mut self) -> Self {
        self.decode_payloads_on_read = true;
        self
    }

    /// Override the thresholds for the rolled-up `GET /admin/status` verdict
    /// (issue #679).
    ///
    /// The defaults are **starter values, not universal SLOs**; tune DLQ depth,
    /// queue backlog, stalled-run, and worker-health thresholds per deployment.
    #[must_use]
    pub const fn with_status_thresholds(
        mut self,
        thresholds: crate::status_summary::StatusThresholds,
    ) -> Self {
        self.status_thresholds = thresholds;
        self
    }

    /// Enable the built-in synthetic liveness canary (issue #796).
    ///
    /// Registers a throwaway probe workflow and activity for each configured
    /// queue. It schedules them on `config`'s interval across every writable
    /// shard. So the live `start → dispatch → activity → durable-timer →
    /// complete` path runs continuously, with no operator-authored workflow
    /// code. A wedged pipeline shows within one probe interval.
    ///
    /// Off by default: without this call the canary is entirely absent and the
    /// runtime is byte-for-byte unchanged (AC1). Distinct from the #512 replay
    /// canary — see [`crate::canary`].
    #[must_use]
    pub fn synthetic_canary(mut self, config: crate::canary::CanaryConfig) -> Self {
        self.canary_config = Some(config);
        self
    }

    /// Serve the agent profile overlay routes from `store` (issue #2374).
    ///
    /// The routes list, show and diff the overlay versions of an agent kind,
    /// and activate or roll back a version. Give the store the harness as
    /// its validator, so each activation checks the overlay again. Without
    /// this call, each of those routes answers `404`.
    #[must_use]
    pub fn agent_overlay_store(
        mut self,
        store: Arc<dyn autumn_harvest_agent::ProfileOverlayStore>,
    ) -> Self {
        self.agent_overlay_store = Some(store);
        self
    }

    /// Register inbound webhook triggers produced by `autumn_harvest::webhooks!`
    /// (issue #344).
    ///
    /// Each `#[webhook]`-annotated function mounts as an app-level route at
    /// its declared `path`. Autumn-web's `[security.webhooks]` signed-webhook
    /// layer (`SignedWebhook`) verifies each request before this crate's
    /// dispatch code runs. Call `.workflows(...)` with every trigger's target
    /// workflow *before* this method. `HarvestPlugin::build` panics when a
    /// trigger targets an unregistered workflow. It also panics when two
    /// triggers declare the same binding path.
    ///
    /// Repeated calls accumulate, as `.workflows` / `.activities` /
    /// `.queries` / `.updates` do. So separate modules can each call
    /// `.webhooks(...)`, and no call discards an earlier registration.
    ///
    /// See `docs/getting-started/12-webhooks.md`.
    #[cfg(feature = "webhooks")]
    #[must_use]
    pub fn webhooks(
        mut self,
        triggers: Vec<autumn_harvest::webhook_trigger::WebhookTriggerInfo>,
    ) -> Self {
        self.webhook_triggers.extend(triggers);
        self
    }

    /// Expose the ADR-0001 §7 catalogue metrics on the app's shared
    /// `/actuator/prometheus` scrape endpoint (issue #355).
    ///
    /// Installs a `HarvestMetricsRecorder` as both the engine's
    /// `MetricsRecorder` (via `HarvestBuilder::telemetry`) and an
    /// `autumn_web::actuator::MetricsSource` registered under the name
    /// `"harvest"`. The whole app has exactly **one** metrics scrape endpoint.
    /// Harvest's samples appear beside the app's own `autumn_http_*` families
    /// and any other plugin's `MetricsSource`. No Harvest-owned route exists.
    /// So the app's own `[actuator]` config governs the auth posture
    /// (`actuator.prometheus`, profile-aware sensitive-endpoint gating). No
    /// Harvest-specific toggle exists.
    ///
    /// Opt-in and additive: without this call, telemetry stays wired to the
    /// zero-cost `NoOpMetrics` default exactly as before. Calling it a second
    /// time is idempotent (autumn-web's `MetricsSourceRegistry` rejects the
    /// duplicate `"harvest"` registration with a `tracing::warn!` and keeps
    /// the first).
    ///
    /// This does **not** back the full starter alert pack
    /// (`docs/alerts/starter-pack-v0.1.0.json`). It covers the metrics named
    /// in issue #355. It also covers a few that the engine's background
    /// samplers compute for free once enabled: queue backlog age, worker slot
    /// occupancy and stranded-work demand. It omits the wider catalogue, for
    /// example `harvest.workflow.terminal`,
    /// `harvest.activity.attempts`/`.retries` and `harvest.schedule.fire_attempts`.
    ///
    /// `MetricsSource`'s `MetricKind` has no histogram variant. So this
    /// endpoint renders `harvest.workflow.duration` /
    /// `harvest.activity.duration` as `_count`/`_sum` counter pairs. For a
    /// full bucketed histogram, OTLP export, a custom `MetricsRecorder` or the
    /// full metric surface, use the `metrics-rs` adapter escape hatch in
    /// `docs/telemetry.md`.
    #[cfg(feature = "metrics")]
    #[must_use]
    pub const fn with_metrics_scrape(mut self) -> Self {
        self.metrics_scrape_enabled = true;
        self
    }

    /// Bind a broker topic/queue to a workflow (issue #944).
    ///
    /// `binding` says *what* a message maps to; `source` is the adapter that
    /// feeds it ([`KafkaSource`][k], [`SqsSource`][s], [`MockSource`][m], or
    /// your own [`EventSource`][e]). A consumer loop is spawned per binding at
    /// startup and cancelled on shutdown.
    ///
    /// Call `.workflows(...)` with every binding's target workflow **before**
    /// this. `HarvestPlugin::build` panics on an unregistered target, a DAG
    /// target, a duplicate binding name or a missing mapping function. It
    /// also panics on an explicit `BrokerCoordinates` dedupe mode for a
    /// workflow whose throttle, debounce or batch policy defers admission.
    /// The start route rejects that combination with `400`.
    ///
    /// Accumulates across repeated calls, mirroring `.workflows` / `.webhooks`.
    ///
    /// [k]: crate::connector::KafkaSource
    /// [s]: crate::connector::SqsSource
    /// [m]: crate::connector::MockSource
    /// [e]: crate::connector::EventSource
    ///
    /// See `docs/getting-started/13-broker-connectors.md`.
    #[cfg(feature = "connectors")]
    #[must_use]
    pub fn connector(
        self,
        binding: crate::connector::SourceBinding,
        source: std::sync::Arc<dyn crate::connector::EventSource>,
    ) -> Self {
        self.connector_with_config(binding, source, None)
    }

    /// [`Self::connector`] with explicit polling knobs.
    ///
    /// `None` uses [`ConnectorRuntimeConfig::default`][c], tuned for a cheap
    /// idle binding. It has a ≥ 1s poll, so SQS *long*-polls rather than
    /// short-polls. It also has an idle backoff and a throttled consumer-lag
    /// sample.
    /// Override it to trade idle API cost against pickup latency, or to raise
    /// `max_batch` for a high-throughput topic.
    ///
    /// [c]: crate::connector::ConnectorRuntimeConfig
    #[cfg(feature = "connectors")]
    #[must_use]
    pub fn connector_with_config(
        mut self,
        binding: crate::connector::SourceBinding,
        source: std::sync::Arc<dyn crate::connector::EventSource>,
        config: Option<crate::connector::ConnectorRuntimeConfig>,
    ) -> Self {
        self.connectors.push(ConnectorRegistration {
            binding: std::sync::Arc::new(binding),
            source,
            config,
        });
        self
    }

    /// Refuse to build, and refuse to start, unless ambient Harvest
    /// configuration resolves to `embedded` mode (issue #1291).
    ///
    /// Crate-internal: only the dev runtime (`crate::dev`) calls this. It
    /// owns one ephemeral cluster and has no second database to offer
    /// `split`/`external` storage. It already refuses ambient non-embedded
    /// configuration before this plugin is ever built. This flag is a
    /// backstop against ambient configuration changing in the narrow window
    /// since that check. It is checked again both at build time
    /// ([`register_plugin_migrations`]) and at startup
    /// ([`start_harvest_runtime`]).
    #[cfg(feature = "dev-runtime")]
    #[must_use]
    pub(crate) const fn require_embedded_harvest_mode(mut self) -> Self {
        self.require_embedded_harvest_mode = true;
        self
    }
}
