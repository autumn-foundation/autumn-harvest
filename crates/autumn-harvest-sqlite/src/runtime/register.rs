//! Workflow, activity and handler registration.

use std::future::Future;
use std::pin::Pin;

use autumn_harvest::context::{ActivityContext, WorkflowLogPolicy};
use autumn_harvest::llm_ledger::LlmCall;
use autumn_harvest::{
    ActivityInfo, QueryHandlerInfo, SignalHandlerInfo, UpdateHandlerInfo, WorkflowInfo,
};
use jiff::Timestamp;
use serde_json::Value;

use autumn_harvest::circuit_breaker::CircuitBreakerRegistry;

use super::SqliteRuntime;
use super::features::unsupported_activity_feature;
use super::spec::{ActivityRunner, ActivitySpec, WorkflowPolicy};
use crate::dispatch::DispatchSpec;

impl SqliteRuntime {
    /// Register a workflow handler (by name) from its macro-generated
    /// [`WorkflowInfo`].
    ///
    /// The runtime honors every field that changes execution or admission.
    /// Execution reads `execution_timeout` and the workflow-level
    /// `retry_policy` (issue #2029). Admission reads `concurrency`,
    /// `debounce`, `batch`, `throttle`, `quota` and `max_input_bytes`. A
    /// start freezes the timeout and the retry policy on the run. See
    /// [`admit_start`](Self::admit_start) for the options that can hold a
    /// start. The other fields are metadata, and execution never reads them.
    ///
    /// A workflow with `mcp = true` registers and runs. It logs a `WARN`,
    /// because a bare runtime has no HTTP edge and exposes no MCP tools
    /// (issue #2488). A caller that serves MCP uses
    /// [`register_workflow_mcp_served`](Self::register_workflow_mcp_served).
    ///
    /// # Panics
    ///
    /// Panics at setup when an admission option can never admit a start.
    /// That is a concurrency limit of 0, or a throttle with a burst under
    /// one token or a refill rate that is not over zero. The Postgres build
    /// refuses the same options.
    pub fn register_workflow(&mut self, info: &WorkflowInfo) {
        self.register_workflow_inner(info, true);
    }

    /// The name of each registered workflow type, in no set order.
    #[must_use]
    pub fn workflow_names(&self) -> Vec<String> {
        self.workflows.keys().cloned().collect()
    }

    /// Register a workflow for a caller that serves its `mcp` tools.
    ///
    /// This is [`register_workflow`](Self::register_workflow) without the
    /// `mcp` warning. The `autumn-harvest-plugin` SQLite driver always uses it.
    /// The plugin build logs one warning instead (issue #2609).
    ///
    /// # Panics
    ///
    /// Panics as [`register_workflow`](Self::register_workflow) does.
    pub fn register_workflow_mcp_served(&mut self, info: &WorkflowInfo) {
        self.register_workflow_inner(info, false);
    }

    pub(super) fn register_workflow_inner(&mut self, info: &WorkflowInfo, warn_mcp: bool) {
        if let Some(reason) = super::admission::invalid_policy(info) {
            panic!(
                "workflow '{}' has an invalid admission policy: {reason}",
                info.name
            );
        }
        if info.mcp && warn_mcp {
            // `mcp` only marks the workflow. Nothing here serves its tools (issue #2488).
            tracing::warn!(
                workflow = info.name,
                backend = "sqlite",
                "the `mcp` flag has no effect here, so this workflow exposes no MCP tools. \
                 This runtime has no HTTP edge. \
                 To serve MCP tools, use a Harvest plugin with its `mcp` feature \
                 and `.mcp_tools()`. The workflow still runs."
            );
        }
        // A parked context holds the handler and the caps of its type.
        self.history_cache.drop_residents();
        self.workflows.insert(info.name.to_string(), info.handler);
        self.workflow_infos
            .insert(info.name.to_string(), info.clone());
        self.workflow_policies
            .insert(info.name.to_string(), WorkflowPolicy::of(info));
    }

    /// Register an activity from its macro-generated [`ActivityInfo`]. The
    /// `#[activity]` body itself runs (issue #2024).
    ///
    /// The drain awaits `info.handler` on the caller's async runtime, with a real
    /// [`ActivityContext`](autumn_harvest::ActivityContext). So one `#[activity]`
    /// fn runs unchanged on this backend and on Postgres:
    ///
    /// - `info()` reports the same dispatch values as the Postgres worker. They
    ///   are the run, the activity, the 1-based attempt, the frozen attempt cap,
    ///   the task queue and the task row id.
    /// - `deadline()` is the earlier of claim time plus `start_to_close` and the
    ///   `schedule_to_close` deadline.
    /// - `heartbeat(..)` persists the latest payload on the task row. The next
    ///   attempt, also after a crash and reopen, reads it with
    ///   `heartbeat_details()`.
    /// - `previous_failure()` is the previous attempt's error message.
    /// - The cancellation token never fires on this backend.
    ///
    /// A panic in the body becomes a retryable `HandlerPanic` failure, as on
    /// Postgres. A body that never returns blocks the drive. If the caller drops
    /// the drive future, for example with a timeout, the next drive of that run
    /// re-runs the body, as after a crash.
    ///
    /// Some values differ from Postgres by design:
    ///
    /// - With no declared `retry`, this backend runs one attempt, so
    ///   `max_attempts()` is `1`. Postgres applies its engine default.
    /// - A re-run after a crash or a dropped drive keeps its `attempt` number.
    ///   Postgres counts the lost attempt.
    /// - `state()` is always `None`, `headers()` is empty, and `metrics()`
    ///   records nothing.
    ///
    /// This is the **audited, `ActivityInfo`-driven** registration path, the
    /// analog of [`register_workflow`](Self::register_workflow). It closes the
    /// third author-declared-feature ingress surface (issue #1069). The other two
    /// are the command layer ([`apply_schedule_activity`](super::schedule_activity::apply_schedule_activity), which carries the
    /// per-dispatch `retry_policy_override` / `start_to_close_override`) and the
    /// workflow-registration layer ([`register_workflow`](Self::register_workflow)). An
    /// activity's `#[activity(...)]` also declares *dispatch-time defaults*. The
    /// Postgres worker enforces them from `ActivityInfo`, but the
    /// `ScheduleActivity` command does NOT carry them. So a name-only
    /// registration would silently drop them. Here each such field is HONORED or
    /// REJECTED LOUDLY, never silently dropped. See
    /// [`unsupported_activity_feature`] and the crate-level "Unsupported
    /// `ActivityInfo`-level features" section for the full audit:
    ///
    /// - **HONORED**: `default_schedule_to_close` (issue #378). It is the total,
    ///   cross-retry wall-clock deadline. Each dispatched task stores it. A
    ///   breach ends the activity as a terminal
    ///   `ActivityTimedOut { ScheduleToClose }`.
    ///   `default_retry_policy`: the *whole* policy (backoff timing +
    ///   `non_retryable_errors`, not just `max_attempts`). The TYPED path sends
    ///   it in the command's `retry_policy_override`. The RAW
    ///   `execute_activity_raw` path sends no override, so the worker falls back
    ///   to this registry entry at CLAIM time (issue #1069).
    ///   `default_start_to_close`: the TYPED path sends the command's
    ///   `start_to_close_override`, and the RAW path uses the same claim-time
    ///   registry fallback. `default_queue` is the queue of a call with an
    ///   empty queue, as on Postgres.
    ///   The dispatch options are honored as on Postgres:
    ///   `default_heartbeat_timeout`, `default_schedule_to_start`,
    ///   `circuit_breaker`, `rate_limit_*`, `max_concurrent`, `requires`, and
    ///   a raised `max_input_bytes` / `max_result_bytes`. `is_local` is
    ///   honored too (issue #2029).
    /// - **REJECTED** at registration (setup-time panic, mirroring
    ///   [`register_workflow`]): only what Postgres refuses, which is
    ///   `schedule_to_close` on a local activity.
    /// - **ACCEPTED, inert**: `name` (registration key) and `module`
    ///   (diagnostics).
    ///
    /// # Panics
    ///
    /// Panics (setup-time) if `info` declares an option that Postgres refuses,
    /// which is `schedule_to_close` on a local activity. The panic names the
    /// feature and points at the supported alternative. Registering it anyway would silently drop the
    /// setting and diverge from the declared `#[activity(...)]` contract. It
    /// also panics on an invalid dispatch option, as the Postgres builder
    /// refuses it. Examples are a zero `max_concurrent`, a `requires` that does
    /// not parse, or a rate limit that conflicts with another activity. Use
    /// [`register_activity_raw`](Self::register_activity_raw) for a hand-made body
    /// that carries no declared defaults.
    pub fn register_activity(&mut self, info: &ActivityInfo) {
        self.register_audited_activity(info, ActivityRunner::Handler(info.handler));
    }

    /// Register an activity from its [`ActivityInfo`], but run a synchronous
    /// `body` in place of the `#[activity]` body.
    ///
    /// The audit and the declared defaults are the same as for
    /// [`register_activity`](Self::register_activity). The closure gets no
    /// `ActivityContext`. Use it to stub an activity in a test. Before issue
    /// #2024 this was the only form, under the name `register_activity`.
    ///
    /// # Panics
    ///
    /// Panics on the same unsupported features as
    /// [`register_activity`](Self::register_activity).
    pub fn register_activity_with_body(
        &mut self,
        info: &ActivityInfo,
        body: impl Fn(Value) -> Result<Value, String> + Send + Sync + 'static,
    ) {
        self.register_audited_activity(info, ActivityRunner::Closure(Box::new(body)));
    }

    /// Register an activity from its [`ActivityInfo`], but run an async
    /// `body` that gets the `ActivityContext` of its attempt.
    ///
    /// The audit, the declared defaults and the context are the same as for
    /// [`register_activity`](Self::register_activity). The context holds the
    /// attempt, the deadline, the earlier starts and the shared state. The body is a closure, so it can hold its own values. A later
    /// [`set_shared_state`](Self::set_shared_state) cannot drop them. A
    /// library that needs its value in each attempt uses this form.
    ///
    /// # Panics
    ///
    /// Panics on an unsupported `ActivityInfo`-level feature, as
    /// [`register_activity`](Self::register_activity) does.
    pub fn register_activity_with_context<F>(&mut self, info: &ActivityInfo, body: F)
    where
        F: for<'a> Fn(
                &'a ActivityContext,
                Value,
            )
                -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>>
            + Send
            + Sync
            + 'static,
    {
        self.register_audited_activity(info, ActivityRunner::Context(Box::new(body)));
    }

    /// Register an activity from its [`ActivityInfo`], and run a synchronous
    /// `body` that returns its LLM calls with its output (issue #2275).
    ///
    /// The runtime writes one cost ledger row per call. The write is in the
    /// transaction that appends the completion event, as on Postgres. So a
    /// crash before the commit writes no row, and a re-run counts each call
    /// once. A failed or timed-out attempt writes no row. Read the rows with
    /// [`llm_ledger`](Self::llm_ledger).
    ///
    /// The closure also gets the clock of the runtime at the claim. A ledger
    /// row carries the same clock, so a budget window over the ledger uses it.
    /// A drive with `run_until_blocked_as_of` sets that clock (issue #2272).
    ///
    /// The closure gets no `ActivityContext`. An `#[activity]` body that
    /// [`register_activity`](Self::register_activity) runs records its calls
    /// with `ActivityContext::record_llm_call` instead.
    ///
    /// A call with no latency gets the run time of the attempt if it is the
    /// first call, and zero if it is not. A call that fails
    /// [`LlmCall::validate`] is skipped with a warning. So is each call past
    /// [`MAX_LLM_CALLS_PER_ATTEMPT`](autumn_harvest::llm_ledger::MAX_LLM_CALLS_PER_ATTEMPT).
    ///
    /// # Panics
    ///
    /// Panics on the same unsupported features as
    /// [`register_activity`](Self::register_activity).
    pub fn register_activity_with_ledger(
        &mut self,
        info: &ActivityInfo,
        body: impl Fn(Value, Timestamp) -> Result<(Value, Vec<LlmCall>), String> + Send + Sync + 'static,
    ) {
        self.register_audited_activity(info, ActivityRunner::Ledger(Box::new(body)));
    }

    /// Audit `info` and register `body` under its name with its declared
    /// defaults.
    fn register_audited_activity(&mut self, info: &ActivityInfo, body: ActivityRunner) {
        if let Some((feature, hint)) = unsupported_activity_feature(info) {
            panic!(
                "autumn-harvest-sqlite: activity `{}` declares `{feature}`, which \
                 Postgres refuses too. {hint}",
                info.name,
            );
        }
        let dispatch = DispatchSpec::of(info)
            .and_then(|dispatch| {
                let others = self
                    .activities
                    .iter()
                    .map(|(name, spec)| (name.as_str(), &spec.dispatch));
                dispatch.check_shared(info.name, others).map(|()| dispatch)
            })
            .unwrap_or_else(|reason| {
                panic!(
                    "autumn-harvest-sqlite: activity `{}` has an invalid dispatch option: \
                     {reason}",
                    info.name
                )
            });
        if info.is_local {
            self.check_local_activity_in_dags(info.name);
            self.local_activities.insert(info.name.to_string());
        }
        // A local activity runs inline, so no breaker tracks it, as on
        // Postgres.
        //
        // The registry builds its breakers once, from all policies. So a new
        // registry comes only when a policy changes, and a registration with
        // the same policy keeps the state of each breaker.
        let previous = match info.circuit_breaker.filter(|_| !info.is_local) {
            Some(policy) => self.breaker_policies.insert(info.name.to_string(), policy),
            None => self.breaker_policies.remove(info.name),
        };
        if previous != info.circuit_breaker.filter(|_| !info.is_local) {
            self.breakers =
                std::sync::Arc::new(CircuitBreakerRegistry::new(self.breaker_policies.clone()));
        }
        let previous = match info.max_input_bytes {
            Some(bytes) => self
                .activity_input_caps
                .insert(info.name.to_string(), bytes),
            None => self.activity_input_caps.remove(info.name),
        };
        // A parked context holds the activity caps that it was built with.
        if previous != info.max_input_bytes {
            self.history_cache.drop_residents();
        }
        // Derive the fallback attempt cap from the declared retry policy. On the
        // TYPED `execute_activity` path the WHOLE policy also reaches the worker in
        // the command's `retry_policy_override`, which wins over this fallback. On
        // the RAW `execute_activity_raw` path the command carries NO override. So
        // the worker resolves the full `default_retry_policy` (below) from this
        // registry entry at CLAIM time. No declared policy ⇒ a single attempt
        // (matching `ActivitySpec::new`'s `>= 1` clamp).
        let max_attempts = info
            .default_retry_policy
            .as_ref()
            .map_or(1, |p| p.max_attempts.max(1));
        self.activities.insert(
            info.name.to_string(),
            ActivitySpec {
                body,
                max_attempts,
                schedule_to_close: info.default_schedule_to_close,
                // Store the WHOLE policy (backoff + `non_retryable_errors`), not just
                // its `max_attempts`. The RAW dispatch path falls back to it at claim
                // time (issue #1069).
                default_retry_policy: info.default_retry_policy.clone(),
                // Store the declared start-to-close so the RAW path can fall back to it
                // at claim time too (class-audit sibling of `default_retry_policy`).
                start_to_close: info.default_start_to_close,
                dispatch,
                default_queue: info.default_queue,
            },
        );
    }

    /// Register a hand-made activity body under `name`, bypassing the
    /// [`ActivityInfo`] declared-default audit.
    ///
    /// The escape hatch analog of `execute_activity_raw`. It carries no
    /// `ActivityInfo`, so no `ActivityInfo`-level default (e.g.
    /// `schedule_to_close`) is honored or rejected. The caller owns any such
    /// semantics. Prefer [`register_activity`](Self::register_activity)
    /// (which audits and honors declared defaults) whenever you have the
    /// macro-generated `ActivityInfo`.
    pub fn register_activity_raw(&mut self, name: impl Into<String>, spec: ActivitySpec) {
        self.activities.insert(name.into(), spec);
    }

    /// Set the capability labels of this worker. They replace the labels
    /// set before.
    ///
    /// A task of an activity with `requires` runs only on a worker whose
    /// labels meet it, as on Postgres. A task that this worker cannot serve
    /// stays `PENDING` and spends no attempt. Its start deadline still
    /// applies. The call clears the park of each such task, so the next
    /// drive checks it against the new labels. A worker starts with no
    /// labels.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
    /// write that clears the parks fails.
    pub fn set_worker_labels<K, V>(
        &mut self,
        labels: impl IntoIterator<Item = (K, V)>,
    ) -> crate::SqliteResult<()>
    where
        K: Into<String>,
        V: Into<String>,
    {
        self.worker_labels = std::sync::Arc::new(
            labels
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
        );
        crate::queue::unpark_all(&self.conn)?;
        Ok(())
    }

    /// The capability labels of this worker.
    #[must_use]
    pub fn worker_labels(&self) -> &std::collections::HashMap<String, String> {
        &self.worker_labels
    }

    /// Turn on the opt-in write ledger of agent writes (issue #3073).
    ///
    /// It is the twin of `HarvestBuilder::write_ledger` on Postgres, and the
    /// `SQLite` plugin calls it with the same config. The ledger is off by
    /// default. With it on, each write-path activity stages one entry per
    /// resolved step. The completion transaction stores the entries, with
    /// digests under a random key of the run, sealed under the root of
    /// `config`. `None` turns the ledger off again.
    pub fn set_write_ledger(
        &mut self,
        config: Option<std::sync::Arc<autumn_harvest::write_ledger::WriteLedgerConfig>>,
    ) {
        self.write_ledger = config;
    }

    /// The write ledger switch, or `None` when it is off (issue #3073).
    #[must_use]
    pub const fn write_ledger(
        &self,
    ) -> Option<&std::sync::Arc<autumn_harvest::write_ledger::WriteLedgerConfig>> {
        self.write_ledger.as_ref()
    }

    /// Set the cost hold of this worker (autumn#1720). `None` turns it off.
    ///
    /// While the signal of the hold is high, a claim skips each task of a
    /// held activity type, as on Postgres. The task stays `PENDING`. It
    /// spends no attempt and takes no concurrency slot. The next claim after
    /// the signal falls takes it. Each claim reads the signal once.
    ///
    /// The hold does not stop a start or close deadline. A task past one
    /// times out. A local activity runs inline in its workflow task, so the
    /// hold never defers it. The plugin build refuses a hold that names one.
    ///
    /// Each change of the hold sets the `harvest_cost_hold` gauge on the
    /// recorder of [`set_metrics`](Self::set_metrics). A held task wakes a
    /// host at the recheck time of the hold. See
    /// [`next_wake_at`](Self::next_wake_at).
    pub fn set_cost_hold(&mut self, hold: Option<autumn_harvest::cost_hold::CostHold>) {
        self.cost_hold = hold.map(|hold| hold.with_metrics(std::sync::Arc::clone(&self.metrics)));
    }

    /// The cost hold of this worker, if one is set.
    #[must_use]
    pub const fn cost_hold(&self) -> Option<&autumn_harvest::cost_hold::CostHold> {
        self.cost_hold.as_ref()
    }

    /// Set the time limit for one update handler. The default is 5 seconds.
    /// A deterministic-test seam only, as [`set_clock`](Self::set_clock) is.
    #[doc(hidden)]
    pub const fn set_update_timeout(&mut self, timeout: std::time::Duration) {
        self.update_timeout = timeout;
    }

    /// Register a declarative `#[update]` handler from its
    /// The `#[signal]` handlers that a signal's payload is checked against.
    ///
    /// A handler with an `arg_schema` makes every signal of that
    /// `(workflow, name)` meet the schema before it is staged, as on Postgres
    /// (issue #610). A retry of a keyed signal that was already delivered is
    /// still a duplicate, even when the schema changed since (issue #2467).
    /// A handler with no schema changes nothing.
    pub fn register_signal_handler(&mut self, info: &SignalHandlerInfo) {
        if info.arg_schema.is_some() {
            self.signal_handlers.insert(
                (info.workflow.to_string(), info.name.to_string()),
                info.clone(),
            );
        }
    }

    /// The handler whose schema a signal `name` of `workflow` must meet.
    pub(super) fn signal_check(&self, workflow: &str, name: &str) -> Option<&SignalHandlerInfo> {
        self.signal_handlers
            .get(&(workflow.to_string(), name.to_string()))
    }

    /// [`UpdateHandlerInfo`] (issue #2025).
    ///
    /// The handler serves only runs of `info.workflow`. The runtime keeps the
    /// first handler for a name and ignores a later one, as the core does.
    pub fn register_update(&mut self, info: &UpdateHandlerInfo) {
        // A parked context holds the update handlers of its type.
        self.history_cache.drop_residents();
        let handlers = self
            .update_handlers
            .entry(info.workflow.to_string())
            .or_default();
        if !handlers.iter().any(|h| h.name == info.name) {
            handlers.push(info.clone());
        }
    }

    /// Register a declarative `#[query]` handler (issue #2468).
    ///
    /// The handler serves only runs of `info.workflow`. A query of that name
    /// answers when the body registers no handler with the same name, as on
    /// Postgres. The runtime keeps the first handler for a name.
    pub fn register_query(&mut self, info: &QueryHandlerInfo) {
        // A parked context holds the query handlers of its type.
        self.history_cache.drop_residents();
        let handlers = self
            .query_handlers
            .entry(info.workflow.to_string())
            .or_default();
        if !handlers.iter().any(|h| h.name == info.name) {
            handlers.push(info.clone());
        }
    }

    /// Set the durable log sink policy (issue #2468).
    ///
    /// With a policy, each `ctx.log_*` line goes to `harvest_workflow_logs`.
    /// The cap and the truncation marker follow Postgres (issue #790). `None`
    /// is the default, and it stores no line.
    pub fn set_workflow_log_policy(&mut self, policy: Option<WorkflowLogPolicy>) {
        // A parked context holds the log policy.
        self.history_cache.drop_residents();
        self.log_policy = policy;
    }
}
