//! Registration of workflows, activities, DAGs, handlers and state.

use std::any::{Any, TypeId};

use crate::context::SharedStateMap;
use crate::info::{
    ActivityInfo, DagInfo, QueryHandlerInfo, SignalHandlerInfo, UpdateHandlerInfo, WorkflowInfo,
};
use crate::payload_codec::PayloadCodecs;
use crate::policy::WorkflowSchedule;
use crate::retention::RetentionConfig;

use super::HarvestBuilder;
use super::worker_config::WorkerConfig;

impl HarvestBuilder {
    /// Create a new empty builder.
    ///
    /// This starts the fluent configuration chain for registering definitions
    /// and options before finalizing them into a [`BuiltHarvest`] or worker.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register completion triggers.
    #[must_use]
    pub fn completion_triggers(
        mut self,
        triggers: Vec<crate::completion_trigger::CompletionTrigger>,
    ) -> Self {
        self.completion_triggers.extend(triggers);
        self
    }

    /// Register a single completion trigger.
    #[must_use]
    pub fn completion_trigger(
        mut self,
        trigger: crate::completion_trigger::CompletionTrigger,
    ) -> Self {
        self.completion_triggers.push(trigger);
        self
    }

    /// Register workflow definitions (output of `workflows![]` macro).
    ///
    /// The runtime uses these definitions to route executions to the correct
    /// handler functions.
    #[must_use]
    pub fn workflows(mut self, workflows: Vec<WorkflowInfo>) -> Self {
        self.workflows.extend(workflows);
        self
    }

    /// The completion triggers declared so far, in declaration order.
    ///
    /// A backend that starts from the builder, as the SQLite plugin does,
    /// reads them to sync its static triggers. `completion_triggers` is the
    /// setter, so this getter has another name.
    #[must_use]
    pub fn registered_completion_triggers(
        &self,
    ) -> &[crate::completion_trigger::CompletionTrigger] {
        &self.completion_triggers
    }

    /// Registered workflow metadata, in registration order.
    ///
    /// Used by the plugin's MCP tool generator (issue #597) to select
    /// `mcp`-flagged workflows before the runtime starts. Includes the
    /// auto-registered shadow `WorkflowInfo` for each unified DAG (see
    /// [`Self::dag_infos`]).
    #[must_use]
    pub fn workflow_infos(&self) -> &[WorkflowInfo] {
        &self.workflows
    }

    /// Registered activity metadata, in registration order.
    ///
    /// The plugin's synthetic liveness canary (issue #796) reads this before
    /// build. It confirms that the reserved canary activity is registered
    /// exactly once before the runtime starts.
    #[must_use]
    pub fn activity_infos(&self) -> &[ActivityInfo] {
        &self.activities
    }

    /// Registered workflow schedules, in registration order.
    ///
    /// Pre-build accessor used by the plugin's built-in synthetic liveness
    /// canary (issue #796) to assert the per-writable-shard probe schedule was
    /// registered.
    #[must_use]
    pub fn workflow_schedules(&self) -> &[WorkflowSchedule] {
        &self.workflow_schedules
    }

    /// Read access to the worker configuration.
    ///
    /// Pre-build counterpart of [`Self::worker_config_mut`], used by the
    /// synthetic liveness canary (issue #796) to confirm a probe queue is in
    /// the worker's drained-queue set.
    #[must_use]
    pub const fn worker_config(&self) -> &WorkerConfig {
        &self.worker_config
    }

    /// Read access to the retention configuration.
    ///
    /// Pre-build counterpart of the consuming [`Self::retention`] setter. The
    /// synthetic liveness canary (issue #796) uses it to add per-workflow
    /// self-cleaning retention overrides and keep any existing config.
    #[must_use]
    pub const fn retention_config(&self) -> &RetentionConfig {
        &self.retention
    }

    /// The write ledger switch, or `None` when it is off (issue #3073).
    ///
    /// Pre-build counterpart of [`BuiltHarvest::write_ledger`]. The `SQLite`
    /// plugin reads it, so both backends run the same switch.
    #[must_use]
    pub fn write_ledger_config(
        &self,
    ) -> Option<std::sync::Arc<crate::write_ledger::WriteLedgerConfig>> {
        self.write_ledger.clone()
    }

    /// Registered DAG metadata, in registration order.
    ///
    /// Pre-build counterpart of [`BuiltHarvest::dags`]. The plugin's MCP tool
    /// generator uses it to tell an auto-registered DAG `WorkflowInfo` (see
    /// [`Self::workflow_infos`]) from an ordinary workflow. The `start` tool of
    /// a DAG then routes through the DAG trigger contract.
    #[must_use]
    pub fn dag_infos(&self) -> &[DagInfo] {
        &self.dags
    }

    /// Registered declarative update handlers, in registration order.
    ///
    /// Pre-build counterpart of [`BuiltHarvest::update_handlers`] (issue #597).
    #[must_use]
    pub fn update_handlers(&self) -> &[UpdateHandlerInfo] {
        &self.update_handlers
    }

    /// The configured payload-codec registry.
    ///
    /// Pre-build counterpart of [`BuiltHarvest::payload_codecs`] (issue #608).
    /// The plugin mirrors the registry onto its API state at `build()` time,
    /// with the `decode_payloads_on_read` opt-in flag. It does not wait for
    /// the runtime startup hook. So no boot window exists where a
    /// decode-eligible request sees a default identity-only registry.
    /// `try_build` clones this registry verbatim, so the pre-build and
    /// post-build views are identical.
    #[must_use]
    pub const fn payload_codecs(&self) -> &PayloadCodecs {
        &self.payload_codecs
    }

    /// The payload offloader that `build` makes, or `None` without a store.
    ///
    /// Pre-build counterpart of [`BuiltHarvest::payload_offloader`]. A
    /// backend that never calls `build` reads the store and the
    /// offload threshold here. The offloader records to the metrics of the
    /// telemetry config, as the built one does.
    #[must_use]
    pub fn payload_offloader(
        &self,
    ) -> Option<std::sync::Arc<crate::payload_store::PayloadOffloader>> {
        let store = self.payload_store.clone()?;
        let metrics = self.telemetry.clone().unwrap_or_default().metrics;
        Some(std::sync::Arc::new(
            crate::payload_store::PayloadOffloader::new(
                store,
                self.payload_offload_threshold,
                metrics,
            ),
        ))
    }

    /// Registered declarative query handlers, in registration order.
    ///
    /// Pre-build counterpart of [`BuiltHarvest::query_handlers`] (issue #597).
    #[must_use]
    pub fn query_handlers(&self) -> &[QueryHandlerInfo] {
        &self.query_handlers
    }

    /// Registered declarative signal handler metadata, in registration order.
    ///
    /// Pre-build counterpart of [`BuiltHarvest::signal_handlers`] (issue #610).
    #[must_use]
    pub fn signal_handlers(&self) -> &[SignalHandlerInfo] {
        &self.signal_handlers
    }

    /// The durable log sink policy, or `None` when the sink is off.
    ///
    /// The SQLite plugin gives it to its runtime (issue #2468).
    #[must_use]
    pub const fn workflow_log_policy(&self) -> Option<crate::context::WorkflowLogPolicy> {
        self.workflow_log_policy
    }

    /// Register activity definitions (output of `activities![]` macro).
    ///
    /// The runtime maps activity tasks to these definitions for execution.
    #[must_use]
    pub fn activities(mut self, activities: Vec<ActivityInfo>) -> Self {
        self.activities.extend(activities);
        self
    }

    /// Register DAG definitions (output of `dags![]` macro).
    ///
    /// DAGs define graphs of steps that run according to a schedule.
    ///
    /// With the `unified-dag-execution` feature, the `#[dag]` macro populates
    /// `workflow_handler`. Each such DAG is also auto-registered as a
    /// [`WorkflowInfo`], and as a [`WorkflowSchedule`] when it has a schedule
    /// attribute. So unified DAGs use the standard execution and scheduler
    /// paths without separate `.workflow_schedule(...)` calls.
    #[must_use]
    pub fn dags(mut self, dags: Vec<DagInfo>) -> Self {
        for dag in dags {
            #[cfg(feature = "unified-dag-execution")]
            {
                if let Some(workflow_info) = dag.as_workflow_info() {
                    self.auto_registered_dag_workflows
                        .push(workflow_info.name.to_string());
                    self.workflows.push(workflow_info);
                }
                if let Some(workflow_schedule) = dag.as_workflow_schedule() {
                    self.workflow_schedules.push(workflow_schedule);
                }
            }
            self.dags.push(dag);
        }
        self
    }

    /// Register declarative query handlers (output of `queries![…]` macro).
    ///
    /// Each [`QueryHandlerInfo`] is associated with a specific workflow name via
    /// the `workflow = "…"` attribute. The runtime uses this list to auto-register
    /// handlers before the workflow function runs, and the management API exposes
    /// them via `GET /workflows/types/{name}/handlers`.
    ///
    /// Calling this method multiple times appends all provided handlers.
    #[must_use]
    pub fn queries(mut self, handlers: Vec<QueryHandlerInfo>) -> Self {
        self.query_handlers.extend(handlers);
        self
    }

    /// Register declarative update handlers (output of `updates![…]` macro).
    ///
    /// Each [`UpdateHandlerInfo`] is associated with a specific workflow name via
    /// the `workflow = "…"` attribute. The runtime uses this list to auto-register
    /// handlers before the workflow function runs, and the management API exposes
    /// them via `GET /workflows/types/{name}/handlers`.
    ///
    /// Calling this method multiple times appends all provided handlers.
    #[must_use]
    pub fn updates(mut self, handlers: Vec<UpdateHandlerInfo>) -> Self {
        self.update_handlers.extend(handlers);
        self
    }

    /// Register declarative signal handler metadata (output of `signals![…]`
    /// macro) for self-service interface discovery (issue #610).
    ///
    /// Each [`SignalHandlerInfo`] is associated with a specific workflow name via
    /// the `workflow = "…"` attribute and carries an optional payload schema and
    /// description. This metadata is published by the management API; it does not
    /// register a runtime handler (push handlers register inside the workflow body
    /// via [`WorkflowContext::register_signal_handler`](crate::context::WorkflowContext)).
    ///
    /// Calling this method multiple times appends all provided handlers.
    #[must_use]
    pub fn signals(mut self, handlers: Vec<SignalHandlerInfo>) -> Self {
        self.signal_handlers.extend(handlers);
        self
    }

    /// Register a per-workflow cron/interval schedule.
    ///
    /// The referenced `workflow_name` must appear in a prior (or subsequent)
    /// `.workflows(workflows![...])` call. [`Self::try_build`] validates this
    /// and returns [`HarvestBuilderError::UnknownWorkflowSchedule`] if the
    /// workflow is missing.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::builder::{HarvestBuilder, HarvestBuilderError};
    /// use autumn_harvest::policy::{Schedule, WorkflowSchedule};
    ///
    /// // Referencing an unregistered workflow name is caught at try_build time.
    /// let result = HarvestBuilder::new()
    ///     .workflow_schedule(
    ///         WorkflowSchedule::new("daily_billing_report", Schedule::Cron("0 3 * * *".to_string()))
    ///     )
    ///     .try_build();
    /// assert!(matches!(result, Err(HarvestBuilderError::UnknownWorkflowSchedule { .. })));
    /// ```
    #[must_use]
    pub fn workflow_schedule(mut self, schedule: WorkflowSchedule) -> Self {
        self.workflow_schedules.push(schedule);
        self
    }

    /// Configure the worker (concurrency, queues, timeouts).
    ///
    /// See [`WorkerConfig`] for details on adjusting poll behavior.
    #[must_use]
    pub fn worker(mut self, config: WorkerConfig) -> Self {
        self.worker_config = config;
        self
    }

    /// Access mutable worker configuration.
    pub const fn worker_config_mut(&mut self) -> &mut WorkerConfig {
        &mut self.worker_config
    }

    #[cfg(feature = "db")]
    /// Set the sharded database pool on the worker config.
    #[must_use]
    pub fn with_sharded_pool(mut self, pool: crate::shard::ShardedDbPool) -> Self {
        self.worker_config.sharded_pool = Some(pool);
        self
    }

    /// Register typed shared state visible to workflow and activity handlers.
    ///
    /// State injected here can be retrieved in your handlers by calling
    /// `ctx.state::<T>()`. It is useful for sharing database connection pools,
    /// email clients, or configuration structs across tasks.
    ///
    /// Registering the same type more than once replaces the previous value.
    #[must_use]
    pub fn state<T: Any + Send + Sync>(mut self, value: T) -> Self {
        self.state.insert(TypeId::of::<T>(), Box::new(value));
        self
    }

    /// Whether state of type `T` is registered. A plugin checks it before
    /// it puts in a default, so it never replaces a value of the app.
    #[must_use]
    pub fn has_state<T: Any + Send + Sync>(&self) -> bool {
        self.state.contains_key(&TypeId::of::<T>())
    }

    /// Move the registered state out of this builder (issue #2467).
    ///
    /// The plugin's SQLite backend gives this map to `SqliteRuntime`, so
    /// `ctx.state::<T>()` reads the same values as on Postgres. The builder
    /// keeps an empty map afterwards.
    #[must_use]
    pub fn take_state(&mut self) -> SharedStateMap {
        std::mem::take(&mut self.state)
    }

    /// Move the registered activities out of this builder (issue #2467).
    ///
    /// [`ActivityInfo`] is not `Clone`. The plugin's SQLite backend registers
    /// these on `SqliteRuntime` instead of building a Postgres worker. The
    /// builder keeps no activities afterwards.
    #[must_use]
    pub fn take_activities(&mut self) -> Vec<ActivityInfo> {
        std::mem::take(&mut self.activities)
    }
}
