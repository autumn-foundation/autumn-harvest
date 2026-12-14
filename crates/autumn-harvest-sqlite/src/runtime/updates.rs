//! Update ingress.

use autumn_harvest::context::WorkflowContext;
use autumn_harvest::{ExecutionId, UpdateHandlerInfo, UpdateId, WorkflowEvent};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::history_cap::CapCheck;
use crate::{store, update};

use super::SqliteRuntime;
use super::cancel_seal::CANCEL_CLEANUP_EVENT_BUDGET;
use super::checks::{check_depth, refuse_unless_running};
use super::outcome::{AdmittedUpdate, UpdateWithStart, UpdateWithStartOutcome};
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
    #[allow(clippy::too_many_lines)] // one linear admission sequence
    pub async fn update_admitted(
        &mut self,
        exec: ExecutionId,
        name: &str,
        input: Value,
    ) -> SqliteResult<AdmittedUpdate> {
        self.seal_if_overdue(exec)?;
        refuse_unless_running(&self.conn, exec)?;
        // An update can change the workflow state, so a pause refuses it and
        // does not queue it, as on Postgres.
        if store::execution_state(&self.conn, exec)? == crate::pause::PAUSED_STATE {
            return Err(SqliteError::WorkflowPaused { execution_id: exec });
        }
        check_depth("update_input", &input)?;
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

        let (ctx, run_input, history_bytes) =
            self.update_context(exec, &workflow_name, &declarative)?;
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
        })?;
        validated.map_err(|error| match error {
            autumn_harvest::HarvestError::UpdateRejected { reason } => rejected(reason),
            autumn_harvest::HarvestError::UpdateHandlerNotFound(_) => {
                SqliteError::UpdateHandlerNotFound {
                    execution_id: exec,
                    name: name.to_string(),
                }
            }
            other => rejected(other.to_string()),
        })?;

        // The rebuild replayed every event, so the new update has no result in
        // history. `execute_admitted_update` therefore runs the handler live.
        let update_id = UpdateId::new();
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
        // The check counts both new events, as the drive counts a decision.
        let added = [&admitted, &outcome]
            .iter()
            .map(|e| serde_json::to_string(e).map(|json| json.len() as u64))
            .sum::<Result<u64, _>>()?;
        // Issue #2021: under a pending cancel the cleanup budget is one more
        // event cap, as on the drive.
        let budget_end = store::cancel_request(&self.conn, exec)?
            .map(|(_, from)| from.saturating_add(CANCEL_CLEANUP_EVENT_BUDGET));
        let caps = CapCheck {
            policy: self.cancel_policy(budget_end),
            start_bytes: history_bytes.saturating_add(added),
            workflow_type: &workflow_name,
        };
        let tx = self.conn.transaction()?;
        store::append_event(&tx, exec, &admitted)?;
        store::append_event(&tx, exec, &outcome)?;
        if let Some(reason) = caps.reached(&tx, exec)? {
            // Roll the update back, then end the run as a drive does.
            drop(tx);
            self.end_run_at_cap(exec, &reason, now.as_millisecond())?;
            return Err(SqliteError::UpdateHistoryCapReached {
                execution_id: exec,
                name: name.to_string(),
                reason,
            });
        }
        tx.commit()?;
        Ok(AdmittedUpdate { update_id, result })
    }

    /// Start a run of the key, or attach to its live run, and admit one
    /// update.
    ///
    /// # Errors
    ///
    /// Not built yet.
    pub async fn update_with_start(
        &mut self,
        request: UpdateWithStart<'_>,
    ) -> SqliteResult<UpdateWithStartOutcome> {
        std::future::ready(()).await;
        Err(SqliteError::UnknownWorkflow(
            request.workflow_name.to_string(),
        ))
    }

    pub(super) fn declarative_updates(&self, workflow_name: &str) -> Vec<UpdateHandlerInfo> {
        self.update_handlers
            .get(workflow_name)
            .cloned()
            .unwrap_or_default()
    }

    /// A replay context for `exec`, with the declarative update handlers of
    /// its workflow, the run input and the stored history bytes.
    ///
    /// It reads but does not drive. [`settle_update_context`] replays the
    /// body so it registers its own handlers.
    fn update_context(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
        declarative: &[UpdateHandlerInfo],
    ) -> SqliteResult<(WorkflowContext, Value, u64)> {
        let (history, history_bytes) = store::load_history_sized(&self.conn, exec)?;
        let input = store::execution_input(&self.conn, exec)?;
        let workflow_id = store::workflow_id_of(&self.conn, exec)?;
        // The body sees a pending cancel here, as on the next drive (issue
        // #2021).
        let cancel_reason = store::cancel_request(&self.conn, exec)?.map(|(reason, _)| reason);
        // A child sees its parent here, as on a drive (issue #2026).
        let parent = store::parent_link(&self.conn, exec)?.map(|(parent, _)| parent);
        // The drive's deadline, so `ctx.deadline()` replays the same branch
        // (issue #2029).
        let (timeout, deadline) = store::run_config(&self.conn, exec)?.context_deadline();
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
        .with_deadline(deadline);
        for info in declarative {
            ctx.register_declarative_update_handler(info);
        }
        Ok((ctx, input, history_bytes))
    }
}
