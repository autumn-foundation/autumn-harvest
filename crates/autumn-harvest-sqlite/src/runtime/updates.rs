//! Update ingress.

use autumn_harvest::context::{WorkflowCommand, WorkflowContext};
use autumn_harvest::telemetry::{
    MetricsRecorder, collect_update_result_metrics, emit_update_result_metrics,
};
use autumn_harvest::types::StartSource;
use autumn_harvest::{
    ExecutionId, HistoryMatch, HistoryMatcher, UpdateHandlerInfo, UpdateId, WorkflowEvent,
    WorkflowHistoryPolicy,
};
use rusqlite::Connection;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::history_cap::{CapCheck, HistoryCapReason};
use crate::{store, update};

use super::SqliteRuntime;
use super::cancel_seal::CANCEL_CLEANUP_EVENT_BUDGET;
use super::checks::{capped, capped_pair, refuse_unless_running};
use super::completion::Fire;
use super::outcome::{AdmittedUpdate, UpdateWithStart, UpdateWithStartOutcome};
use super::run_rows::RunFields;
use super::spec::WorkflowPolicy;
use super::start::{check_tenant, refuse_crossed_replay};
use super::start_tx::{FreshRun, StartMatrix, start_in_tx};
use super::terminal::settle_update_context;

impl SqliteRuntime {
    /// Run the update `name` with `input` against `exec`, and return its
    /// result (issue #2025).
    ///
    /// The runtime replays the history into a new context, as a query does, so
    /// the workflow body registers its handlers. Declarative handlers from
    /// [`register_update`](Self::register_update) register too. The arg schema
    /// and the validator run first. A rejection writes no event.
    ///
    /// The handler then runs, with a 5 second limit. It can await any future,
    /// but not a durable command. One transaction appends
    /// `UpdateAdmitted` and its `UpdateCompleted` or `UpdateFailed`, so a crash
    /// leaves no admitted update without a result. The events are the core
    /// update events, so the history replays on any backend.
    ///
    /// After the commit, the update records `harvest.update.admitted`, its
    /// result counter and `harvest.update.duration`. A validator refusal
    /// records `harvest.update.rejected`.
    ///
    /// The update does not drive the run. Drive it with
    /// [`run_until_blocked`](Self::run_until_blocked), as after
    /// [`send_signal`](Self::send_signal).
    ///
    /// The handler runs once, at admission, on that separate replay. State that
    /// the handler writes does not reach the workflow body. Use an update to
    /// compute a result from the workflow state, not to change that state.
    /// Replay returns the recorded result and does not run the handler again.
    ///
    /// # Errors
    ///
    /// Each error below writes no event, except
    /// [`SqliteError::UpdateFailed`].
    ///
    /// - [`SqliteError::ExecutionNotFound`] for an unknown id.
    /// - [`SqliteError::WorkflowNotRunning`] for a terminal run.
    /// - [`SqliteError::WorkflowPaused`] for a `PAUSED` run.
    /// - [`SqliteError::UnknownWorkflow`] if the workflow is not registered.
    /// - [`SqliteError::PayloadTooDeep`] if `input` nests past
    ///   [`MAX_PAYLOAD_DEPTH`](crate::MAX_PAYLOAD_DEPTH).
    /// - [`SqliteError::UpdateInputInvalid`] if `input` fails the arg schema
    ///   of a declarative handler.
    /// - [`SqliteError::UpdateRejected`] if the validator rejects `input` or
    ///   panics.
    /// - [`SqliteError::UpdateHandlerNotFound`] if no handler has the name.
    /// - [`SqliteError::UpdateBuildIncompatible`] if the worker build of
    ///   this runtime may not run the build of the run.
    /// - [`SqliteError::WorkflowPanicked`] or [`SqliteError::TaskFailed`] if
    ///   the replay that rebuilds the handlers panics or does not settle.
    /// - [`SqliteError::NonDeterministic`] if that replay diverges from the
    ///   history.
    /// - [`SqliteError::UpdateTimedOut`] if the handler does not finish in
    ///   time, for example because it awaits a durable command.
    /// - [`SqliteError::UpdateHistoryCapReached`] if the two update events
    ///   would reach a history cap. The run then fails at the cap, as a drive
    ///   fails it. Under a pending cancel the cleanup budget is one more cap,
    ///   and the run ends `CANCELLED` instead.
    /// - [`SqliteError::UpdateFailed`] if the handler returns an error or
    ///   panics. History records `WorkflowEvent::UpdateFailed`.
    /// - A persistence error if the history cannot be read or written.
    pub async fn update(
        &mut self,
        exec: ExecutionId,
        name: &str,
        input: Value,
    ) -> SqliteResult<Value> {
        self.update_admitted(exec, name, input)
            .await?
            .result
            .map_err(|error| SqliteError::UpdateFailed {
                execution_id: exec,
                name: name.to_string(),
                error,
            })
    }

    /// [`update`](Self::update), and return the id of the admitted update
    /// (issue #2489).
    ///
    /// The management API answers the id, as on Postgres. A handler error is
    /// [`AdmittedUpdate::result`], not [`SqliteError::UpdateFailed`], because
    /// history holds the admission.
    ///
    /// # Errors
    ///
    /// The errors of [`update`](Self::update), except
    /// [`SqliteError::UpdateFailed`].
    pub async fn update_admitted(
        &mut self,
        exec: ExecutionId,
        name: &str,
        input: Value,
    ) -> SqliteResult<AdmittedUpdate> {
        let input = capped("update_input", input)?;
        self.admit_update(exec, name, input, UpdateId::new()).await
    }

    /// [`update_admitted`](Self::update_admitted) with the id that
    /// `UpdateAdmitted` records.
    async fn admit_update(
        &mut self,
        exec: ExecutionId,
        name: &str,
        input: Value,
        update_id: UpdateId,
    ) -> SqliteResult<AdmittedUpdate> {
        let prepared = self.prepare_update(exec, name, input, update_id).await?;
        let tx = self.conn.transaction()?;
        if let Some(reason) = prepared.append(&tx, exec)? {
            // Roll the update back, then end the run as a drive does.
            drop(tx);
            self.end_run_at_cap(exec, &reason, prepared.now)?;
            return Err(SqliteError::UpdateHistoryCapReached {
                execution_id: exec,
                name: name.to_string(),
                reason,
            });
        }
        tx.commit()?;
        prepared.record(self.metrics.as_ref());
        Ok(prepared.into_admitted())
    }

    /// Run the checks, the validator and the handler of one update. It
    /// writes no event, so the caller chooses the transaction.
    ///
    /// The caller checks the depth of `input` first, with
    /// [`capped`](super::checks::capped). A refusal below then drops a
    /// shallow value.
    async fn prepare_update(
        &mut self,
        exec: ExecutionId,
        name: &str,
        input: Value,
        update_id: UpdateId,
    ) -> SqliteResult<PreparedUpdate> {
        self.seal_if_overdue(exec)?;
        refuse_unless_running(&self.conn, exec)?;
        // An update can change the workflow state, so a pause refuses it and
        // does not queue it, as on Postgres.
        if store::execution_state(&self.conn, exec)? == crate::pause::PAUSED_STATE {
            return Err(SqliteError::WorkflowPaused { execution_id: exec });
        }
        // The handler runs in this process. A run of a build that this
        // worker may not run takes no handler of this process. A Postgres
        // workflow task goes only to a compatible worker too.
        let config = store::run_config(&self.conn, exec)?;
        if !self.runs_build_of(&config)? {
            return Err(SqliteError::UpdateBuildIncompatible {
                execution_id: exec,
                assigned_build: config.assigned_build().unwrap_or_default().to_owned(),
                worker_build: self.worker_build.clone(),
            });
        }
        let workflow_name = store::workflow_name_of(&self.conn, exec)?;
        let handler = *self
            .workflows
            .get(&workflow_name)
            .ok_or_else(|| SqliteError::UnknownWorkflow(workflow_name.clone()))?;
        let declarative = self.declarative_updates(&workflow_name);
        let rejected = |reason: String| SqliteError::UpdateRejected {
            execution_id: exec,
            name: name.to_string(),
            reason,
        };
        // The arg schema runs before the validator, as on Postgres (issue #610).
        if let Some(info) = declarative.iter().find(|h| h.name == name)
            && let Err(violations) = info.validate_arg(&input)
        {
            return Err(SqliteError::UpdateInputInvalid {
                execution_id: exec,
                name: name.to_string(),
                violations,
            });
        }

        let (ctx, run_input, base) = self.update_context(exec, &workflow_name, &declarative)?;
        // The context reports the queue of the run. The metrics name it.
        let queue = ctx.queue_name().to_owned();
        settle_update_context(exec, &ctx, handler, run_input).await?;
        // A validator is user code. Contain its panic, as the handler poll does.
        let validated = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            ctx.validate_update(name, &input)
        }))
        .map_err(|panic| {
            rejected(format!(
                "update validator panicked: {}",
                autumn_harvest::error::panic_message(panic)
            ))
        })
        .and_then(|validated| {
            validated.map_err(|error| match error {
                autumn_harvest::HarvestError::UpdateRejected { reason } => rejected(reason),
                autumn_harvest::HarvestError::UpdateHandlerNotFound(_) => {
                    SqliteError::UpdateHandlerNotFound {
                        execution_id: exec,
                        name: name.to_string(),
                    }
                }
                other => rejected(other.to_string()),
            })
        });
        // A refusal of the validator counts before admission, as the
        // Postgres route counts it. An unknown name counts nothing.
        if matches!(validated, Err(SqliteError::UpdateRejected { .. })) {
            self.metrics.record_update_rejected(&workflow_name, name);
        }
        validated?;

        // The rebuild replayed every event, so the new update has no result in
        // history. `execute_admitted_update` therefore runs the handler live.
        let run = update::run_handler(
            ctx.execute_admitted_update(update_id, name, input.clone()),
            self.update_timeout,
        )
        .await;
        let update::HandlerRun::Finished(result) = run else {
            return Err(SqliteError::UpdateTimedOut {
                execution_id: exec,
                name: name.to_string(),
            });
        };

        let now = (self.now_fn)();
        // Issue #2029: the handler can end past the deadline. The update then
        // does not commit, and the run ends `TIMED_OUT`.
        self.refuse_past_deadline(exec, now.as_millisecond())?;
        let admitted = WorkflowEvent::UpdateAdmitted {
            update_id,
            name: name.to_string(),
            input,
            timestamp: now,
        };
        let outcome = update::result_event(update_id, &result);
        // The caps bound history whether or not a drive follows (issue #2023).
        // The check reads the stored bytes of both new events after the
        // append, so a payload codec cannot hide their size.
        // Issue #2021: under a pending cancel the cleanup budget is one more
        // event cap, as on the drive.
        let budget_end = store::cancel_request(&self.conn, exec)?
            .map(|(_, from)| from.saturating_add(CANCEL_CLEANUP_EVENT_BUDGET));
        Ok(PreparedUpdate {
            update_id,
            admitted,
            outcome,
            policy: self.cancel_policy(budget_end),
            base,
            workflow_name,
            queue,
            now: now.as_millisecond(),
            at: now,
            result,
        })
    }

    /// Start a run of the key, or attach to its live run, and admit one
    /// update.
    ///
    /// The reuse matrix is the one of
    /// [`signal_with_start`](Self::signal_with_start). A terminal prior is
    /// replaced, so the update can land. A `PAUSED` prior refuses the update,
    /// as on Postgres. The handler runs in the call, as in
    /// [`update`](Self::update), and the outcome carries its result.
    ///
    /// A fresh start and its update commit together. A refused update, such
    /// as a validator rejection or an unknown handler, then rolls the start
    /// back. An attach admits the update as [`update`](Self::update) does.
    ///
    /// With an idempotency key, a retry finds the first admission of
    /// `update_id` in the runs of the key. It then answers that admission and
    /// its result, and writes nothing. Derive `update_id` from the key, as
    /// the HTTP route does.
    ///
    /// A fresh start must not skip an admission option of its type, so a
    /// debounce, a throttle or a batch refuses it. An attach creates no run,
    /// so it passes.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::PayloadTooDeep`] if `input` or `update_input` nests
    ///   past [`MAX_PAYLOAD_DEPTH`](crate::MAX_PAYLOAD_DEPTH). It binds an
    ///   attach and a keyed retry too, and comes before each other check.
    /// - [`SqliteError::BlankWorkflowId`] for a blank id.
    /// - [`SqliteError::UnknownWorkflow`] for an unregistered workflow.
    /// - [`SqliteError::WorkflowInputInvalid`] for an input that fails the
    ///   `input_schema` of the type.
    /// - [`SqliteError::AlreadyExists`] for a `RejectDuplicate` collision.
    /// - [`SqliteError::TenantConflict`] when a call with a tenant meets a run
    ///   of another tenant. A keyed retry checks the run that it replays too.
    /// - [`SqliteError::DeferrableStart`] for a fresh start that an admission
    ///   option of the type can hold.
    /// - [`SqliteError::WorkflowPaused`] for a `PAUSED` prior.
    /// - [`SqliteError::AdmissionBlocked`] when an admission gate matches
    ///   the type, as on Postgres. A retry that replays its admission skips
    ///   the gate.
    /// - [`SqliteError::UpdateHistoryCapReached`] when a fresh run cannot hold
    ///   the update events. Nothing commits.
    /// - The other errors of [`update_admitted`](Self::update_admitted).
    pub async fn update_with_start(
        &mut self,
        request: UpdateWithStart<'_>,
    ) -> SqliteResult<UpdateWithStartOutcome> {
        let UpdateWithStart {
            workflow_name,
            workflow_id,
            input,
            reuse_policy,
            update_name,
            update_input,
            update_id,
            idempotency_key,
            tenant,
            queue,
            load_shed,
        } = request;
        // The depth cap binds an attach and a keyed retry too. Each check below
        // recurses over a payload, or drops it by recursion on a refusal.
        let (input, update_input) =
            capped_pair(("workflow_input", input), ("update_input", update_input))?;
        if workflow_id.trim().is_empty() {
            return Err(SqliteError::BlankWorkflowId);
        }
        check_tenant(tenant)?;
        self.check_registered(workflow_name)?;
        // A retry replays its first admission before any check that only a
        // fresh start meets, as on Postgres. An empty key is a key, because
        // the HTTP route derives the update id from it too.
        if idempotency_key.is_some()
            && let Some(prior) =
                store::find_admitted_update(&self.conn, workflow_name, workflow_id, update_id)?
        {
            // A keyed replay must not hand a tenant the run of another tenant.
            refuse_crossed_replay(&self.conn, tenant, prior.0, workflow_name, workflow_id)?;
            return self.replay_admission(prior, update_id);
        }
        // The Postgres route checks the gate before its attach decision. So
        // a matching gate refuses an attach to a live run too. A new run
        // takes the queue of the call.
        self.check_gate(workflow_name, queue)?;
        // The Postgres route checks the input before the attach decision.
        self.check_input_schema(workflow_name, &input)?;
        // An overdue prior ends first, so the call replaces it.
        self.seal_key_if_overdue(workflow_name, workflow_id)?;
        let now = (self.now_fn)().as_millisecond();
        let config = self
            .start_config(workflow_name, now)?
            .of_caller(tenant, queue);
        let deferrable = self.refuse_deferrable(workflow_name, &input);
        let mut scope = StartScope::begin(self)?;
        let effects = super::completion::terminal_effects!(scope);
        let policy = effects.policies.get(workflow_name);
        let admission = policy.as_ref().map(WorkflowPolicy::admission);
        let started = start_in_tx(
            &scope.conn,
            workflow_name,
            Some(workflow_id),
            input,
            reuse_policy,
            StartMatrix::UpdateWithStart,
            FreshRun {
                config: &config,
                started_at: now,
                // The reference is the idempotency key, or else the workflow
                // id, as on Postgres.
                fields: RunFields {
                    start_source: Some(StartSource::UpdateWithStart.as_str()),
                    start_source_ref: Some(idempotency_key.unwrap_or(workflow_id)),
                    ..RunFields::default()
                },
                input_check: None,
                admission,
                frozen_keys: None,
                // The gate ran before the attach decision. Only a created
                // run meets the shedder, as on Postgres.
                gated: None,
                shed: scope.load_shedder.as_deref().filter(|_| load_shed),
                mint: effects.mint,
                superseded: Fire::All(&effects),
                metrics: effects.metrics,
            },
        )
        .and_then(|started| refuse_created(started, deferrable));
        let started = match started {
            Ok(started) => started,
            Err(error) => {
                scope.end(false)?;
                return Err(error);
            }
        };
        let exec = started.exec_id;
        if !started.created {
            // An attach writes nothing here. The plain update path admits.
            scope.end(true)?;
            return self
                .attach_update(exec, update_name, update_input, update_id)
                .await;
        }
        // A caller can drop this future while the handler runs. The scope
        // then rolls the start back when it drops.
        let prepared = scope
            .admit_to_fresh_run(exec, update_name, update_input, update_id)
            .await;
        scope.end(prepared.is_ok())?;
        let prepared = prepared?;
        prepared.record(self.metrics.as_ref());
        Ok(UpdateWithStartOutcome {
            exec_id: exec,
            state: "RUNNING".to_string(),
            started_fresh: true,
            update_id,
            update_admitted: true,
            result: Some(prepared.result),
        })
    }

    /// Admit the update `update_id` to the live run `exec` that an
    /// update-with-start attached to.
    async fn attach_update(
        &mut self,
        exec: ExecutionId,
        name: &str,
        input: Value,
        update_id: UpdateId,
    ) -> SqliteResult<UpdateWithStartOutcome> {
        let admitted = self.admit_update(exec, name, input, update_id).await?;
        Ok(UpdateWithStartOutcome {
            exec_id: exec,
            state: store::execution_state(&self.conn, exec)?,
            started_fresh: false,
            update_id,
            update_admitted: true,
            result: Some(admitted.result),
        })
    }

    /// Run one update on the fresh run `exec`, and append its events. The
    /// savepoint of [`StartScope`] is open, so the caller rolls the start
    /// back on an error.
    async fn admit_to_fresh_run(
        &mut self,
        exec: ExecutionId,
        name: &str,
        input: Value,
        update_id: UpdateId,
    ) -> SqliteResult<PreparedUpdate> {
        let prepared = self.prepare_update(exec, name, input, update_id).await?;
        if let Some(reason) = prepared.append(&self.conn, exec)? {
            return Err(SqliteError::UpdateHistoryCapReached {
                execution_id: exec,
                name: name.to_string(),
                reason,
            });
        }
        Ok(prepared)
    }

    /// The outcome of a keyed retry: the run that admitted `update_id`, and
    /// the result that its history records.
    fn replay_admission(
        &self,
        (exec, state): (ExecutionId, String),
        update_id: UpdateId,
    ) -> SqliteResult<UpdateWithStartOutcome> {
        let history = store::load_history(&self.conn, exec)?;
        let result = match HistoryMatcher::new(history).match_update(update_id) {
            HistoryMatch::Matched { output } => Some(Ok(output)),
            HistoryMatch::Failed { error, .. } => Some(Err(error)),
            _ => None,
        };
        Ok(UpdateWithStartOutcome {
            exec_id: exec,
            state,
            started_fresh: false,
            update_id,
            update_admitted: false,
            result,
        })
    }

    pub(super) fn declarative_updates(&self, workflow_name: &str) -> Vec<UpdateHandlerInfo> {
        self.update_handlers
            .get(workflow_name)
            .cloned()
            .unwrap_or_default()
    }

    /// A replay context for `exec`, with the declarative update handlers of
    /// its workflow, the run input and the stored history mark.
    ///
    /// It reads but does not drive. [`settle_update_context`] replays the
    /// body so it registers its own handlers.
    fn update_context(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
        declarative: &[UpdateHandlerInfo],
    ) -> SqliteResult<(WorkflowContext, Value, store::StoredMark)> {
        let (history, base) = store::load_history_sized(&self.conn, exec)?;
        let input = store::execution_input(&self.conn, exec)?;
        let workflow_id = store::workflow_id_of(&self.conn, exec)?;
        // The body sees a pending cancel here, as on the next drive (issue
        // #2021).
        let cancel_reason = store::cancel_request(&self.conn, exec)?.map(|(reason, _)| reason);
        // A child sees its parent here, as on a drive (issue #2026).
        let parent = store::parent_link(&self.conn, exec)?.map(|(parent, _)| parent);
        // The drive's deadline, so `ctx.deadline()` replays the same branch
        // (issue #2029).
        let config = store::run_config(&self.conn, exec)?;
        let (timeout, deadline) = config.context_deadline();
        // The drive's headers, so a header branch replays the same path.
        let headers = store::context_headers(&self.conn, exec)?.unwrap_or_default();
        // The same policy as the drive, so `should_continue_as_new` replays the
        // same branch (issue #2023).
        let ctx = WorkflowContext::for_replay_with_state_and_history_policy(
            exec,
            history,
            self.shared_state.clone(),
            self.history_policy,
        )
        .with_workflow_name(workflow_name)
        .with_workflow_id(workflow_id)
        .with_parent_execution_id(parent)
        .with_pending_cancellation(cancel_reason)
        .with_execution_timeout(timeout)
        .with_deadline(deadline)
        .with_context_headers(headers)
        // The queue of the run, as the drive reports it.
        .with_queue_name(config.queue())
        // The same shard and router as the drive, so a child spawn replays
        // the same id and the same refusal.
        .with_current_shard_id(Some(self.id_mint().context_shard_id()))
        .with_placement_router(self.shard_router.clone());
        for info in declarative {
            ctx.register_declarative_update_handler(info);
        }
        Ok((ctx, input, base))
    }
}

/// One update that ran and is ready to commit.
struct PreparedUpdate {
    update_id: UpdateId,
    admitted: WorkflowEvent,
    outcome: WorkflowEvent,
    /// The caps of the run, with the cleanup budget of a pending cancel.
    policy: WorkflowHistoryPolicy,
    /// The stored history before the two new events.
    base: store::StoredMark,
    workflow_name: String,
    /// The queue of the run, the `queue` label of each update metric.
    queue: String,
    /// The epoch-millisecond time of the admission.
    now: i64,
    /// The time of the admission, which `UpdateAdmitted` records.
    at: jiff::Timestamp,
    result: Result<Value, String>,
}

impl PreparedUpdate {
    /// Append both events, and return the history cap that they reach.
    ///
    /// The check reads the stored rows of both events, so it counts the
    /// bytes that the codec wrote.
    fn append(
        &self,
        conn: &Connection,
        exec: ExecutionId,
    ) -> SqliteResult<Option<HistoryCapReason>> {
        store::append_event(conn, exec, &self.admitted)?;
        store::append_event(conn, exec, &self.outcome)?;
        CapCheck::appending(self.policy, self.base, &self.workflow_name).reached(conn, exec)
    }

    /// Record the update metrics, after the commit of both events.
    ///
    /// The admission counts as on Postgres. The handler ran before the
    /// commit, so its result counts at the same commit, through the rule
    /// that the Postgres worker uses. Its duration is the time from the
    /// admission to the result, so it is zero here.
    fn record(&self, metrics: &dyn MetricsRecorder) {
        metrics.record_update_admitted(&self.workflow_name, &self.queue);
        let command = WorkflowCommand::RecordUpdateResult {
            update_id: self.update_id,
            result: self.result.clone(),
        };
        let results = collect_update_result_metrics(
            std::slice::from_ref(&self.admitted),
            std::slice::from_ref(&command),
        );
        emit_update_result_metrics(metrics, &self.workflow_name, &self.queue, &results, self.at);
    }

    fn into_admitted(self) -> AdmittedUpdate {
        AdmittedUpdate {
            update_id: self.update_id,
            result: self.result,
        }
    }
}

/// The savepoint that holds a fresh start and its update.
///
/// The update runs its handler while the savepoint is open. A refused update
/// then rolls the start back. The driver is the only writer, so no other
/// write waits on the savepoint.
///
/// [`end`](Self::end) closes the savepoint. If the scope drops while it is
/// open, the drop rolls the start back and closes it. So a caller that drops
/// the future at the handler await leaves no open transaction.
struct StartScope<'a> {
    runtime: &'a mut SqliteRuntime,
    open: bool,
}

impl<'a> StartScope<'a> {
    /// Open the savepoint on the connection of `runtime`.
    fn begin(runtime: &'a mut SqliteRuntime) -> SqliteResult<Self> {
        runtime
            .conn
            .execute_batch("SAVEPOINT harvest_update_with_start")?;
        Ok(Self {
            runtime,
            open: true,
        })
    }

    /// Close the savepoint. `keep` releases it, and otherwise it rolls back
    /// first.
    ///
    /// A failed statement keeps the scope open. The drop then rolls the start
    /// back and closes the savepoint, so a failed release cannot leave the
    /// transaction open.
    fn end(mut self, keep: bool) -> SqliteResult<()> {
        if !keep {
            self.runtime
                .conn
                .execute_batch("ROLLBACK TO harvest_update_with_start")?;
        }
        self.runtime
            .conn
            .execute_batch("RELEASE harvest_update_with_start")?;
        self.open = false;
        // A kept start can replace a live prior. The end of the prior counts
        // after the release commits it.
        if keep {
            self.runtime.forget_sealed_strikes()?;
        }
        Ok(())
    }
}

impl std::ops::Deref for StartScope<'_> {
    type Target = SqliteRuntime;

    fn deref(&self) -> &SqliteRuntime {
        self.runtime
    }
}

impl std::ops::DerefMut for StartScope<'_> {
    fn deref_mut(&mut self) -> &mut SqliteRuntime {
        self.runtime
    }
}

impl Drop for StartScope<'_> {
    fn drop(&mut self) {
        if !self.open {
            return;
        }
        // A release after a failed rollback commits the start. So release only
        // after the rollback succeeds.
        let closed = self
            .runtime
            .conn
            .execute_batch("ROLLBACK TO harvest_update_with_start")
            .and_then(|()| {
                self.runtime
                    .conn
                    .execute_batch("RELEASE harvest_update_with_start")
            });
        if let Err(error) = closed {
            tracing::warn!(
                %error,
                "harvest-sqlite: a dropped update-with-start did not roll back"
            );
        }
    }
}

impl SqliteRuntime {
    /// Check `input` against the `input_schema` of `workflow_name`, if the
    /// type declares one (issue #2467).
    fn check_input_schema(&self, workflow_name: &str, input: &Value) -> SqliteResult<()> {
        if let Some(info) = self.workflow_infos.get(workflow_name)
            && let Err(violations) = info.validate_input(input)
        {
            return Err(SqliteError::WorkflowInputInvalid {
                workflow: workflow_name.to_string(),
                violations,
            });
        }
        Ok(())
    }
}

/// The start of an update-with-start, or the refusal `deferrable` of a
/// deferring type when the start created the run. An attach ignores the
/// refusal, because it creates no run.
fn refuse_created(
    started: super::StartOutcome,
    deferrable: SqliteResult<()>,
) -> SqliteResult<super::StartOutcome> {
    match deferrable {
        Err(error) if started.created => Err(error),
        _ => Ok(started),
    }
}

#[cfg(test)]
mod tests {
    use super::StartScope;
    use crate::runtime::SqliteRuntime;

    /// A deferred foreign key that a release finds broken, so the release
    /// fails and the transaction stays open.
    const BROKEN_RELEASE: &str = "PRAGMA foreign_keys = ON;
        CREATE TEMP TABLE scope_parent (id INTEGER PRIMARY KEY);
        CREATE TEMP TABLE scope_child (
            parent INTEGER REFERENCES scope_parent (id) DEFERRABLE INITIALLY DEFERRED
        );";

    #[test]
    fn a_failed_end_still_closes_the_savepoint() {
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        rt.conn.execute_batch(BROKEN_RELEASE).unwrap();
        let scope = StartScope::begin(&mut rt).unwrap();
        scope
            .conn
            .execute_batch("INSERT INTO scope_child (parent) VALUES (1)")
            .unwrap();
        assert!(scope.end(true).is_err(), "the release must fail");

        // The scope rolls the start back, so the connection has no open
        // transaction and the write is gone.
        assert!(rt.conn.is_autocommit(), "the savepoint must close");
        let rows: i64 = rt
            .conn
            .query_row("SELECT count(*) FROM scope_child", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 0);
    }
}
