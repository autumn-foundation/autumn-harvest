//! Query, update and signal handlers.

use crate::context::WorkflowContext;
use crate::context::command::WorkflowCommand;
#[cfg(any(test, feature = "testing"))]
use crate::context::search_attrs::snapshot_timer_clock;
use crate::error::{HarvestError, HarvestResult};
use crate::replay::HistoryMatch;
use crate::signal_handler::BoxSignalHandler;
use crate::types::UpdateId;
use crate::update::{BoxUpdateHandler, BoxUpdateValidator};
use serde_json::Value;
use std::sync::Arc;

impl WorkflowContext {
    // ── Query handlers ────────────────────────────────────────────────

    /// Register a named no-arg query handler for this workflow execution.
    ///
    /// Queries allow external clients (via the management API) to inspect the
    /// internal state of a running workflow without writing any event to
    /// `harvest_events`. Handlers run in-memory and must be fast and side-effect
    /// free.
    ///
    /// Registration is **idempotent** — calling with the same `name` multiple
    /// times (e.g., on every replay cycle) is a no-op after the first call.
    ///
    /// For typed request/response shapes, use
    /// [`register_query_handler`](Self::register_query_handler) instead.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use std::sync::{Arc, Mutex};
    /// use autumn_harvest::context::WorkflowContext;
    ///
    /// # fn example(ctx: &WorkflowContext) {
    /// let items_processed = Arc::new(Mutex::new(0u32));
    ///
    /// let query_state = items_processed.clone();
    /// ctx.register_query("items_processed", move || {
    ///     serde_json::json!(*query_state.lock().unwrap())
    /// });
    /// # }
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if the internal query registry mutex is poisoned.
    pub fn register_query<F>(&self, name: &str, handler: F)
    where
        F: Fn() -> Value + Send + Sync + 'static,
    {
        // Wrap the no-arg closure into the unified `Fn(Value) -> Result<Value, String>` shape.
        let wrapped = Arc::new(move |_args: Value| -> Result<Value, String> { Ok(handler()) });
        self.query_registry
            .lock()
            .expect("query_registry lock poisoned")
            .register(name, wrapped);
    }

    /// Register a **typed** query handler.
    ///
    /// Unlike [`register_query`](Self::register_query), this variant accepts
    /// typed request and response structs. The engine deserializes the incoming
    /// JSON args as `Req`, calls the handler, and serializes the `Resp` back to
    /// JSON. Serialization errors are surfaced as handler errors.
    ///
    /// Registration is **idempotent** — calling with the same `name` multiple
    /// times is a no-op after the first call.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use autumn_harvest::context::WorkflowContext;
    /// use autumn_harvest::types::ExecutionId;
    ///
    /// #[derive(serde::Deserialize)]
    /// struct ProgressQuery { include_details: bool }
    ///
    /// #[derive(serde::Serialize)]
    /// struct ProgressResponse { processed: u32 }
    ///
    /// # let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![]);
    /// ctx.register_query_handler("progress", |req: &ProgressQuery| {
    ///     Ok(ProgressResponse { processed: 42 })
    /// });
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if the internal query registry mutex is poisoned.
    pub fn register_query_handler<Req, Resp, F>(&self, name: &str, handler: F)
    where
        Req: serde::de::DeserializeOwned + 'static,
        Resp: serde::Serialize + 'static,
        F: Fn(&Req) -> Result<Resp, String> + Send + Sync + 'static,
    {
        let wrapped = Arc::new(move |args: Value| -> Result<Value, String> {
            let req: Req = serde_json::from_value(args)
                .map_err(|e| format!("failed to deserialize query args: {e}"))?;
            let resp = handler(&req)?;
            serde_json::to_value(resp)
                .map_err(|e| format!("failed to serialize query response: {e}"))
        });
        self.query_registry
            .lock()
            .expect("query_registry lock poisoned")
            .register(name, wrapped);
    }

    /// Execute a registered query handler with JSON `args`.
    ///
    /// The registry lock is released before the handler runs, preventing
    /// re-entrant deadlocks.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::QueryHandlerNotFound`] — no handler registered under `name`.
    /// - [`HarvestError::QueryHandlerPanicked`] — handler returned an `Err` string.
    ///
    /// # Panics
    ///
    /// Panics if the internal query registry mutex is poisoned.
    pub fn execute_query_with_args(&self, name: &str, args: Value) -> HarvestResult<Value> {
        // Check the imperative registry first.
        let handler = self
            .query_registry
            .lock()
            .expect("query_registry lock poisoned")
            .get(name);

        if let Some(h) = handler {
            return h(args).map_err(HarvestError::QueryHandlerFailed);
        }

        // Fall back to declarative handlers (registered via register_declarative_query_handler).
        let decl_handler = self
            .declarative_queries
            .lock()
            .expect("declarative_queries lock poisoned")
            .get(name)
            .copied();

        if let Some(h) = decl_handler {
            // Pass self so the handler can access ctx.state::<T>().
            return std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| h(self, args)))
                .map_err(|e| HarvestError::QueryHandlerPanicked(crate::error::panic_message(e)))?
                .map_err(HarvestError::QueryHandlerFailed);
        }

        Err(HarvestError::QueryHandlerNotFound(name.to_string()))
    }

    /// Execute a registered query handler with no arguments.
    ///
    /// Convenience alias for `execute_query_with_args(name, Value::Null)`.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use autumn_harvest::context::WorkflowContext;
    ///
    /// # fn example(ctx: &WorkflowContext) -> autumn_harvest::HarvestResult<()> {
    /// ctx.register_query("status", || serde_json::json!("running"));
    ///
    /// let result = ctx.execute_query("status")?;
    /// assert_eq!(result, "running");
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::QueryHandlerNotFound`] if no query handler is
    /// registered under `name`.
    ///
    /// # Panics
    ///
    /// Panics if the internal query registry mutex is poisoned.
    pub fn execute_query(&self, name: &str) -> HarvestResult<Value> {
        self.execute_query_with_args(name, Value::Null)
    }

    /// Return the names of all currently registered query handlers.
    ///
    /// This is the list the Vantage UI uses to populate the *"Run query"*
    /// drop-down for this workflow execution.
    ///
    /// # Panics
    ///
    /// Panics if the internal query registry mutex is poisoned.
    #[must_use]
    pub fn list_query_names(&self) -> Vec<String> {
        let mut names: std::collections::BTreeSet<String> = self
            .query_registry
            .lock()
            .expect("query_registry lock poisoned")
            .list_names()
            .into_iter()
            .collect();
        names.extend(
            self.declarative_queries
                .lock()
                .expect("declarative_queries lock poisoned")
                .keys()
                .cloned(),
        );
        names.into_iter().collect()
    }

    /// Register a declarative query handler from a [`QueryHandlerInfo`] companion record.
    ///
    /// Bridges the companion-info form (generated by `#[query(workflow = "…")]`) into
    /// the existing [`QueryRegistry`]. Registration is idempotent — first wins.
    ///
    /// # Panics
    ///
    /// Panics if the internal registries are poisoned.
    pub fn register_declarative_query_handler(&self, info: &crate::info::QueryHandlerInfo) {
        // Store in the declarative map so we can call with self at dispatch time.
        self.declarative_queries
            .lock()
            .expect("declarative_queries lock poisoned")
            .entry(info.name.to_string())
            .or_insert(info.handler);
    }

    /// Register a declarative update handler from an [`UpdateHandlerInfo`] companion record.
    ///
    /// Bridges the companion-info form (generated by `#[update(workflow = "…")]`) into
    /// the existing [`UpdateRegistry`]. Registration is idempotent — first wins.
    ///
    /// # Panics
    ///
    /// Panics if the internal registries are poisoned.
    pub fn register_declarative_update_handler(&self, info: &crate::info::UpdateHandlerInfo) {
        self.declarative_updates
            .lock()
            .expect("declarative_updates lock poisoned")
            .entry(info.name.to_string())
            .or_insert(info.handler);

        // Wrap the fn pointer in a BoxUpdateHandler that creates a handler-mode
        // WorkflowContext on each invocation. Inherit exec_id, start_time,
        // cancellation_reason, workflow_id, and workflow_name from the parent
        // so handlers see consistent values and all logger correlation keys.
        let handler_fn = info.handler;
        let exec_id = self.exec_id;
        let start_time = self.start_time;
        let cancellation_reason = self.cancellation_reason.clone();
        let state = std::sync::Arc::clone(&self.state);
        let name = info.name;
        let workflow_id = self.workflow_id.clone();
        let workflow_name = self.workflow_name.clone();
        let context_headers = std::sync::Arc::clone(&self.context_headers);
        // Issue #772: thread the deadline budget into the handler context.
        // Then `ctx.deadline()` / `time_until_deadline()` inside a declarative
        // `#[update]` handler return the real values, not `None`, when the
        // workflow has an `execution_timeout`. Without this, `new_for_handler`
        // inits both to `None`. The workflow body and query handlers see them,
        // but the update-handler path would not.
        let execution_timeout = self.execution_timeout;
        let deadline_at = self.deadline_at;
        // Issue #1405: inherit the parent's current shard, mirroring
        // deadline_at above. A child spawned from an update handler then
        // also places on the row's true residence. It does not fall back
        // to the origin bits `new_for_handler` would otherwise leave unset.
        let current_shard_id = self.current_shard_id;
        // A context with a threaded router never reads the process router.
        // Its handler keeps that rule, and places a child with the same
        // router as the body.
        let global_router_fallback = self.global_router_fallback;
        let shard_router = self.shard_router.clone();
        // Carryover is frozen in WorkflowStarted, so a handler on a scheduled workflow
        // must observe the same last_completion_result/last_error as the workflow body
        // (issue #488).
        let last_completion_result = self.last_completion_result.clone();
        let last_error = self.last_error.clone();
        let metrics = std::sync::Arc::clone(&self.metrics);
        // Issue #698: inherit the spawning parent's execution id so an update
        // handler invoked on a child run observes `ctx.info().parent_execution_id`.
        // `new_for_handler` inits it to `None`; without this the update-handler
        // path (unlike the workflow body) would never see the parent.
        let parent_execution_id = self.parent_execution_id;
        let start_provenance = self.start_provenance;
        // Issue #1991: the test harness clock. The handler reads it when it
        // runs, so its `ctx.now()` matches the workflow body.
        #[cfg(any(test, feature = "testing"))]
        let timer_clock = self.timer_clock_elapsed_secs.clone();

        let boxed_handler: crate::update::BoxUpdateHandler = std::sync::Arc::new(move |input| {
            let mut ctx = Self::new_for_handler(
                exec_id,
                start_time,
                cancellation_reason.clone(),
                std::sync::Arc::clone(&state),
            );
            // Propagate correlation fields for logger. Arc was just created;
            // no other reference exists yet so get_mut always succeeds.
            {
                let inner = std::sync::Arc::get_mut(&mut ctx).unwrap();
                inner.workflow_id.clone_from(&workflow_id);
                inner.workflow_name.clone_from(&workflow_name);
                inner.context_headers = std::sync::Arc::clone(&context_headers);
                inner
                    .last_completion_result
                    .clone_from(&last_completion_result);
                inner.last_error.clone_from(&last_error);
                inner.metrics = std::sync::Arc::clone(&metrics);
                // Issue #772: inherit the parent's deadline budget.
                inner.execution_timeout = execution_timeout;
                inner.deadline_at = deadline_at;
                // Issue #1405: inherit the parent's current shard.
                inner.current_shard_id = current_shard_id;
                inner.global_router_fallback = global_router_fallback;
                inner.shard_router.clone_from(&shard_router);
                // Issue #698: inherit the spawning parent's execution id.
                inner.parent_execution_id = parent_execution_id;
                inner.start_provenance = start_provenance;
                #[cfg(any(test, feature = "testing"))]
                {
                    inner.timer_clock_elapsed_secs = timer_clock.as_ref().map(snapshot_timer_clock);
                }
            }
            handler_fn(ctx, input)
        });

        let boxed_validator: Option<crate::update::BoxUpdateValidator> = info.validator.map(|v| {
            let arc: crate::update::BoxUpdateValidator = std::sync::Arc::new(v);
            arc
        });

        self.update_registry
            .lock()
            .expect("update_registry lock poisoned")
            .register(name, boxed_validator, boxed_handler);
    }

    /// Invoke a registered update handler by name, checking both the imperative
    /// `UpdateRegistry` and the declarative update handler map.
    ///
    /// Returns `None` if no handler is registered under `name`.
    ///
    /// # Panics
    ///
    /// Panics if the internal registries are poisoned.
    #[must_use]
    pub fn invoke_update(
        &self,
        name: &str,
        input: Value,
    ) -> Option<crate::update::UpdateHandlerFuture> {
        // Check the imperative registry first (handles both declarative handlers
        // wired in via register_declarative_update_handler and manually registered
        // ones).
        let future = self
            .update_registry
            .lock()
            .expect("update_registry lock poisoned")
            .invoke(name, input.clone());
        if future.is_some() {
            return future;
        }

        // Fall back to the declarative-only map. This path is taken when a
        // handler was stored without going through register_declarative_update_handler
        // (e.g. in unit tests that call invoke_update directly).
        let handler = self
            .declarative_updates
            .lock()
            .expect("declarative_updates lock poisoned")
            .get(name)
            .copied();
        handler.map(|h| {
            let mut ctx = Self::new_for_handler(
                self.exec_id,
                self.start_time,
                self.cancellation_reason.clone(),
                std::sync::Arc::clone(&self.state),
            );
            {
                let inner = std::sync::Arc::get_mut(&mut ctx).unwrap();
                inner.workflow_id.clone_from(&self.workflow_id);
                inner.workflow_name.clone_from(&self.workflow_name);
                inner.context_headers = std::sync::Arc::clone(&self.context_headers);
                // Carryover is frozen in WorkflowStarted; handlers see the same values
                // as the workflow body (issue #488).
                inner
                    .last_completion_result
                    .clone_from(&self.last_completion_result);
                inner.last_error.clone_from(&self.last_error);
                inner.metrics = std::sync::Arc::clone(&self.metrics);
                // Issue #772: inherit the parent's deadline budget so
                // `ctx.deadline()` works inside the handler.
                inner.execution_timeout = self.execution_timeout;
                inner.deadline_at = self.deadline_at;
                // Issue #1405: inherit the parent's current shard.
                inner.current_shard_id = self.current_shard_id;
                inner.global_router_fallback = self.global_router_fallback;
                inner.shard_router.clone_from(&self.shard_router);
                // Issue #698: inherit the spawning parent's execution id so
                // `ctx.info().parent_execution_id` is visible inside the handler.
                inner.parent_execution_id = self.parent_execution_id;
                inner.start_provenance = self.start_provenance;
                #[cfg(any(test, feature = "testing"))]
                {
                    inner.timer_clock_elapsed_secs = self
                        .timer_clock_elapsed_secs
                        .as_ref()
                        .map(snapshot_timer_clock);
                }
            }
            h(ctx, input)
        })
    }

    // ── Update handlers ───────────────────────────────────────────────

    /// Register a typed update handler with an optional validator.
    ///
    /// The `validator` runs synchronously before the update is admitted to
    /// history. A rejected update writes **no event** and the caller receives
    /// the rejection reason. The `handler` is an async closure that mutates
    /// workflow state and returns a typed result.
    ///
    /// Registration is **idempotent**. A repeat call with the same `name` is a
    /// no-op, for example on every replay cycle at the top of the workflow
    /// function.
    ///
    /// # Panics
    ///
    /// Panics if the internal update registry mutex is poisoned.
    pub fn register_update_handler<V, H, F>(&self, name: &str, validator: V, handler: H)
    where
        V: Fn(&Value) -> Result<(), String> + Send + Sync + 'static,
        H: Fn(Value) -> F + Send + Sync + 'static,
        F: std::future::Future<Output = Result<Value, String>> + Send + 'static,
    {
        let boxed_validator: BoxUpdateValidator = Arc::new(validator);
        let boxed_handler: BoxUpdateHandler = Arc::new(move |input| Box::pin(handler(input)));
        self.update_registry
            .lock()
            .expect("update_registry lock poisoned")
            .register(name, Some(boxed_validator), boxed_handler);
    }

    /// Register an update handler with no validator (always admitted).
    ///
    /// Equivalent to [`register_update_handler`](Self::register_update_handler)
    /// with a validator that always returns `Ok(())`.
    ///
    /// # Panics
    ///
    /// Panics if the internal update registry mutex is poisoned.
    pub fn register_update_handler_no_validator<H, F>(&self, name: &str, handler: H)
    where
        H: Fn(Value) -> F + Send + Sync + 'static,
        F: std::future::Future<Output = Result<Value, String>> + Send + 'static,
    {
        let boxed_handler: BoxUpdateHandler = Arc::new(move |input| Box::pin(handler(input)));
        self.update_registry
            .lock()
            .expect("update_registry lock poisoned")
            .register(name, None, boxed_handler);
    }

    /// Validate an incoming update without admitting it.
    ///
    /// - Returns `Ok(())` if the handler exists and the validator accepts.
    /// - Returns [`HarvestError::UpdateHandlerNotFound`] if no handler is registered.
    /// - Returns [`HarvestError::UpdateRejected`] if the validator rejects.
    ///
    /// **No event is appended** — the caller is responsible for appending
    /// `UpdateAdmitted` only when this returns `Ok(())`.
    ///
    /// # Errors
    ///
    /// - Returns [`HarvestError::UpdateHandlerNotFound`] if no handler is registered under `name`.
    /// - Returns [`HarvestError::UpdateRejected`] if the validator rejects `input`.
    ///
    /// # Panics
    ///
    /// Panics if the internal update registry mutex is poisoned.
    pub fn validate_update(&self, name: &str, input: &Value) -> HarvestResult<()> {
        let validator_opt = {
            let registry = self
                .update_registry
                .lock()
                .expect("update_registry lock poisoned");
            // Check existence structurally so validator errors are never confused
            // with a missing handler, regardless of the error message text.
            if !registry.contains(name) {
                return Err(HarvestError::UpdateHandlerNotFound(name.to_string()));
            }
            registry.get_validator(name)
        };

        if let Some(validator) = validator_opt {
            validator(input).map_err(|reason| HarvestError::UpdateRejected { reason })?;
        }
        Ok(())
    }

    /// Execute an already-admitted update by `update_id`.
    ///
    /// Call this **after** the `UpdateAdmitted` event has been durably appended
    /// to `harvest_events`. The method:
    ///
    /// - In **replay mode**: returns the recorded `UpdateCompleted` output or
    ///   `UpdateFailed` error without re-running the handler.
    /// - In **live mode** (no completion in history): runs the registered
    ///   handler and returns its result. The caller is responsible for
    ///   appending `UpdateCompleted` or `UpdateFailed` to history.
    ///
    /// Returns `Err(String)` matching the handler error on failure.
    ///
    /// # Errors
    ///
    /// Returns `Err("update handler 'name' not found")` if no handler is
    /// registered under `name`.
    ///
    /// # Panics
    ///
    /// Panics if the internal update registry or matcher mutex is poisoned.
    pub async fn execute_admitted_update(
        &self,
        update_id: UpdateId,
        name: &str,
        input: Value,
    ) -> Result<Value, String> {
        // Check history first (replay path).
        let history_match = self.match_history(|m| m.match_update(update_id));

        match history_match {
            HistoryMatch::Matched { output } => return Ok(output),
            HistoryMatch::Failed { error, .. } => return Err(error),
            HistoryMatch::NoMatch => {} // live path — run the handler
            other => {
                return Err(format!(
                    "unexpected history match for update '{name}': {other:?}"
                ));
            }
        }

        // Issue #1984: a scope cancel would drop a running handler, and the
        // admitted update would wait forever. So the update fails at once.
        // Its result survives the cancel, as `withdraw_scope_commands` keeps it.
        if self.in_cancellable_scope() {
            let result = Err(format!(
                "update '{name}' cannot run inside a cancellation scope"
            ));
            self.push_command(WorkflowCommand::RecordUpdateResult {
                update_id,
                result: result.clone(),
            });
            return result;
        }

        // Live path: invoke the registered handler.
        let result = self.run_update_handler(name, input).await;

        // Durably record the terminal result so the worker can append
        // UpdateCompleted/UpdateFailed before persisting other side effects.
        self.push_command(WorkflowCommand::RecordUpdateResult {
            update_id,
            result: result.clone(),
        });

        result
    }

    /// Run the registered handler for `name`. This call does not read history.
    ///
    /// Returns `Err("update handler 'name' not found")` if no handler has the
    /// name.
    ///
    /// # Panics
    ///
    /// Panics if the internal update registry mutex is poisoned.
    pub(crate) async fn run_update_handler(
        &self,
        name: &str,
        input: Value,
    ) -> Result<Value, String> {
        let handler = self
            .update_registry
            .lock()
            .expect("update_registry lock poisoned")
            .get_handler(name);
        match handler {
            // A result nested past the depth cap cannot be read back, so the
            // update fails instead (issue #2224). Both update paths run here.
            Some(handler) => match handler(input).await {
                Ok(output) if crate::payload_depth::nests_past_cap(&output) => Err(format!(
                    "payload too deep: update '{name}' result nests more than {} levels",
                    crate::payload_depth::MAX_PAYLOAD_DEPTH
                )),
                other => other,
            },
            None => Err(format!("update handler '{name}' not found")),
        }
    }

    /// List the admitted updates that have no result in the loaded history,
    /// in history order (issue #2035).
    ///
    /// This read does not move the replay position.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher mutex is poisoned.
    pub(crate) fn pending_updates(&self) -> Vec<(UpdateId, String, Value)> {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .drain_admitted_updates()
    }

    // ── Signal handlers (issue #546) ────────────────────────────────────

    /// Register a push-based signal handler with an untyped JSON payload.
    ///
    /// [`wait_for_signal`](Self::wait_for_signal) blocks one point in the
    /// workflow body until the next matching signal. A signal handler instead
    /// runs automatically for **every** matching `SignalReceived` event in
    /// history at the point of registration. That includes signals delivered
    /// before the handler existed, such as one from an earlier workflow-task
    /// cycle. No signal is silently dropped.
    ///
    /// Handlers are **fire-and-forget**: they run synchronously and return
    /// nothing. There is no validator and no completion event -- that is the
    /// `update` primitive's job (issue #140). A handler is expected to mutate
    /// author-captured state (e.g. an `Arc<Mutex<T>>` declared at the top of
    /// the workflow body).
    ///
    /// **Dispatch timing.** Registration itself only stores the handler --
    /// it does not fire inline. Dispatch happens at the next history-consulting
    /// call of the workflow body. Examples are an activity, timer, child
    /// workflow, another signal wait, or a deterministic primitive like
    /// `system_now`/`new_uuid`/`side_effect`. Dispatch also runs once more when
    /// the workflow-task cycle finishes. So a handler always runs before this
    /// cycle's outcome is decided.
    /// This is deliberate, not a limitation of "immediate" dispatch. An eager
    /// per-registration pump cannot know about a *different* handler that
    /// registers on the next line. So it cannot order the two correctly
    /// against interleaved history for different signal names. See the doc
    /// comment of
    /// [`register_and_dispatch_signal_handler`](Self::register_and_dispatch_signal_handler)
    /// for the full rationale. Read handler-mutated state only after at least
    /// one such call. The idiomatic shape is a loop with an activity or timer
    /// between registration and the read. Reading it on the literal next line,
    /// with nothing in between, is not supported.
    ///
    /// Registration is **idempotent**. A repeat call with the same `name`
    /// within a cycle stores nothing new. The idiomatic shape calls it on every
    /// replay cycle at the top of the workflow function.
    ///
    /// **Dispatch is per-cycle, not once-ever.** A persisted
    /// `UpdateCompleted`/`UpdateFailed` event guards an `update` handler, so
    /// replay skips it. A signal handler has no persisted "already delivered"
    /// marker. Each recorded `SignalReceived` event for `name` is dispatched
    /// exactly once **per [`HistoryMatcher`](crate::replay::HistoryMatcher)
    /// instance**, so once per registration call within one workflow-task
    /// cycle. A *new* cycle rebuilds the matcher from the full recorded
    /// history and delivers the *same* historical signals again. A new cycle
    /// comes from the next activity/timer/signal completion, a worker restart,
    /// or a warm-cache eviction.
    ///
    /// That is correct for rebuilding in-memory state. The captured
    /// `Arc<Mutex<T>>` is itself rebuilt from scratch at the top of the same
    /// cycle. Replaying the same signals into it always gives the same final
    /// value, like the rest of the workflow body's plain Rust logic. It is
    /// **not** safe for a non-idempotent side effect, such as an external call
    /// or a log line meant to fire once. That side effect repeats on every
    /// later replay of the same history. Keep handlers limited to mutating
    /// captured state, and route side effects through a regular activity.
    ///
    /// This method does not affect a signal name with no registered handler,
    /// or one consumed only by [`wait_for_signal`](Self::wait_for_signal). The
    /// existing pull-based buffered behavior stays exactly as it is. The two
    /// consumption styles for the *same* name never double-deliver one
    /// `SignalReceived` event. The style that claims an event first, in
    /// code-execution order, receives it.
    ///
    /// This also holds against a `receive_signal_timeout` /
    /// `wait_for_signal_timeout` race (issue #476) for the same name. A signal
    /// that resolves a still-open race is reserved for that race. No push
    /// handler claims it. So mixing both styles for one signal name cannot
    /// silently flip a race outcome.
    ///
    /// Call this from the main workflow body. Do not call it inside an
    /// `#[update]`/`register_update_handler` closure or a query handler. Those
    /// run against a throwaway [`WorkflowContext`] created fresh per
    /// invocation (see [`new_for_handler`](Self::new_for_handler)). A
    /// registration there is discarded when the handler returns and never fires.
    ///
    /// For a typed payload, use
    /// [`register_signal_handler`](Self::register_signal_handler) instead.
    ///
    /// # Panics
    ///
    /// Panics if the internal signal registry mutex is poisoned. If the
    /// handler closure itself panics, [`invoke_signal_handler`] catches it at
    /// the dispatch boundary and logs it. It does not propagate. But a handler
    /// can panic *while holding a lock* on its own captured `Mutex`. Ordinary
    /// Rust semantics then poison that mutex, regardless of this catch. A
    /// later `.lock().unwrap()` on the same mutex in the same cycle still
    /// panics. Prefer
    /// `.lock().unwrap_or_else(std::sync::PoisonError::into_inner)` (or keep
    /// critical sections trivially short and infallible) if a handler shares
    /// a mutex with other code in the workflow body.
    pub fn register_signal_handler_raw<H>(&self, name: &str, handler: H)
    where
        H: Fn(Value) + Send + Sync + 'static,
    {
        let boxed: BoxSignalHandler = Arc::new(handler);
        self.register_and_dispatch_signal_handler(name, boxed);
    }

    /// Register a **typed** push-based signal handler.
    ///
    /// The engine deserializes each matching `SignalReceived` payload as `Req`
    /// before calling `handler`. A payload that fails to deserialize is
    /// logged and dropped, and the handler never runs for it. It does not
    /// panic the workflow task. Signals are fire-and-forget by contract, so
    /// no caller waits on a rejection.
    ///
    /// See [`register_signal_handler_raw`](Self::register_signal_handler_raw)
    /// for the full dispatch contract (buffering, idempotency, coexistence
    /// with pull-based `wait_for_signal`).
    ///
    /// ```rust
    /// use std::sync::{Arc, Mutex};
    /// use autumn_harvest::context::WorkflowContext;
    ///
    /// #[derive(serde::Deserialize)]
    /// struct CancelRequest { reason: String }
    ///
    /// # fn example(ctx: &WorkflowContext) {
    /// let cancelled_reason: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    /// let state = cancelled_reason.clone();
    /// ctx.register_signal_handler("cancel", move |req: CancelRequest| {
    ///     *state.lock().unwrap() = Some(req.reason);
    /// });
    /// # }
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if the internal signal registry mutex is poisoned.
    pub fn register_signal_handler<Req, H>(&self, name: &str, handler: H)
    where
        Req: serde::de::DeserializeOwned + 'static,
        H: Fn(Req) + Send + Sync + 'static,
    {
        let name_for_log = name.to_string();
        self.register_signal_handler_raw(
            name,
            move |payload: Value| match serde_json::from_value::<Req>(payload) {
                Ok(req) => handler(req),
                Err(e) => {
                    tracing::warn!(
                        signal = %name_for_log,
                        error = %e,
                        "signal handler payload deserialization failed; delivery dropped"
                    );
                }
            },
        );
    }

    /// Returns the sorted names of all registered push-based signal handlers.
    ///
    /// Parity with [`list_query_names`](Self::list_query_names).
    ///
    /// # Panics
    ///
    /// Panics if the internal signal registry mutex is poisoned.
    #[must_use]
    pub fn list_signal_handler_names(&self) -> Vec<String> {
        self.signal_registry
            .lock()
            .expect("signal_registry lock poisoned")
            .list_names()
    }

    /// Registers `handler` under `name` (idempotent, first wins). Storage
    /// only -- see the module-level dispatch contract below for when the
    /// handler actually fires.
    ///
    /// Deliberately does **not** dispatch inline (PR #890, "preserve signal
    /// history order across handlers"). An earlier version pumped eagerly at
    /// each registration call. A signal recorded before the cursor's current
    /// position was then delivered on the same line.
    /// That worked for a single handler, but broke ordering across
    /// *different* handler names registered back-to-back with no
    /// intervening command. At the moment the first name registers, the
    /// second has not executed its own `register_*` call yet. So the first
    /// pump can never know to wait for it. So dispatch is deferred to
    /// [`pump_signal_handlers`](Self::pump_signal_handlers), which the
    /// [`match_history`](Self::match_history) post-hook triggers. It runs at
    /// the first cursor-advancing call *after* every handler of this cycle
    /// registers. That is an activity/timer/signal wait, or the executor's
    /// end-of-cycle flush. It considers every registered name together and
    /// sorts by event index. So cross-name ordering follows history, not
    /// registration order.
    fn register_and_dispatch_signal_handler(&self, name: &str, handler: BoxSignalHandler) {
        self.signal_registry
            .lock()
            .expect("signal_registry lock poisoned")
            .register(name, handler);
    }
}
