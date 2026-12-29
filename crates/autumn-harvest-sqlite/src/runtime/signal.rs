//! Signal ingress.

use autumn_harvest::ExecutionId;
use autumn_harvest::types::StartSource;
use jiff::Timestamp;
use serde_json::Value;

use super::completion::Fire;
use crate::error::{SqliteError, SqliteResult};
use crate::store;

use super::SqliteRuntime;
use super::checks::{capped, capped_pair, key_in_chain, signal_key, stage_keyed};
use super::outcome::{SignalDelivery, SignalWithStart, SignalWithStartOutcome};
use super::run_rows::RunFields;
use super::start::{check_tenant, refuse_crossed_replay};
use super::start_tx::{FreshRun, StartMatrix, start_in_tx};

impl SqliteRuntime {
    /// Deliver an inbound signal. The next drive appends it to history.
    ///
    /// It is [`send_signal_idempotent`](Self::send_signal_idempotent) with no
    /// key, so every call stages a row.
    ///
    /// Each signal call stamps its arrival time from the runtime clock, as
    /// [`set_clock`](Self::set_clock) sets it. The drive arms a deadline timer
    /// on the same clock. So the ingest compares two times on one clock.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id and
    /// [`SqliteError::WorkflowNotRunning`] for a terminal execution. Returns
    /// [`SqliteError::PayloadTooLarge`] for an oversized payload and
    /// [`SqliteError::PayloadTooDeep`] for one nested past [`MAX_PAYLOAD_DEPTH`](crate::MAX_PAYLOAD_DEPTH).
    /// The depth check comes before each other check, so it drops a deep
    /// payload without recursion. Returns a persistence error if the signal
    /// row cannot be written.
    // Owned-value ingress API. The call owns the payload, so it can drop a
    // payload past the depth cap without recursion.
    pub fn send_signal(
        &mut self,
        exec: ExecutionId,
        name: &str,
        payload: Value,
    ) -> SqliteResult<()> {
        let payload = capped("signal_payload", payload)?;
        let now = (self.now_fn)();
        self.signal_execution(exec, name, &payload, None, now, now.as_millisecond())
            .map(|_staged| ())
    }

    /// Like [`send_signal`](Self::send_signal) but with an injected arrival time
    /// (`received_at`), so tests can deterministically place a signal before or
    /// after a `wait_for_signal_timeout` deadline without sleeping.
    ///
    /// A deterministic-simulation seam paired with the `*_as_of` drivers. The
    /// wake-event ingest compares the staged `received_at` against a deadline
    /// timer's `fire_at` (issue #476). So, like the driver caveat on
    /// [`run_until_blocked_as_of`](Self::run_until_blocked_as_of), do **not** mix
    /// a runtime-clock `send_signal` with `*_as_of` drivers (or vice versa) for
    /// the *same* execution. The two clocks are incomparable, so a signal's arrival
    /// could order surprisingly against the deadline. A pending signal only
    /// interleaves with a deadline timer that is already **due** at drive time.
    /// So a plain `wait_for_signal`, and any wait driven *before* its deadline,
    /// does not depend on the clock choice.
    ///
    /// # Errors
    ///
    /// See [`send_signal`](Self::send_signal).
    #[doc(hidden)]
    pub fn send_signal_as_of(
        &mut self,
        exec: ExecutionId,
        name: &str,
        payload: Value,
        received_at: Timestamp,
    ) -> SqliteResult<()> {
        let payload = capped("signal_payload", payload)?;
        let at = received_at.as_millisecond();
        self.signal_execution(exec, name, &payload, None, received_at, at)
            .map(|_staged| ())
    }

    /// Deliver a signal at most once per idempotency key (issue #2028).
    ///
    /// Returns `Ok(true)` when the call stages the signal. Returns `Ok(false)`
    /// when `exec` already holds a signal with this key. The probe runs before
    /// the state check, so a retry after the run ends is also `Ok(false)`, as on
    /// Postgres. A partial unique index on `(exec_id, idempotency_key)`
    /// enforces the key.
    ///
    /// An empty key is no key, so the call always stages. A key is scoped to
    /// the run that holds the row. A continue-as-new moves an undelivered row
    /// to the successor, so a retry to the old `exec` is `WorkflowNotRunning`.
    /// For a key scoped to the whole `(workflow_name, workflow_id)` chain, use
    /// [`send_signal_by_workflow_id`](Self::send_signal_by_workflow_id).
    ///
    /// A `harvest.promise:` signal always uses its name as its key, so a
    /// promise settles once (issue #1985).
    ///
    /// # Errors
    ///
    /// As [`send_signal`](Self::send_signal). Also
    /// [`SqliteError::InvalidSignal`] when a normal signal uses a
    /// `harvest.promise:` key, or a promise signal has a bad payload or a
    /// different key.
    pub fn send_signal_idempotent(
        &mut self,
        exec: ExecutionId,
        name: &str,
        payload: Value,
        idempotency_key: Option<&str>,
    ) -> SqliteResult<bool> {
        let payload = capped("signal_payload", payload)?;
        let now = (self.now_fn)();
        self.signal_execution(
            exec,
            name,
            &payload,
            idempotency_key,
            now,
            now.as_millisecond(),
        )
    }

    /// Signal the run that a `(workflow_name, workflow_id)` key names (issue
    /// #2028).
    ///
    /// The call resolves the `RUNNING` run of the key. A continue-as-new
    /// successor keeps the key, so the call reaches it. With no running run,
    /// the newest run of the key is terminal, and the call refuses it.
    ///
    /// A key that a run of the chain already holds returns
    /// [`SignalDelivery`] with `delivered: false` for that run, in any state.
    /// So a retry after a continue-as-new or after the run ends stages
    /// nothing. A promise key is scoped to its run only, as on Postgres. Each
    /// call is one transaction.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::BlankWorkflowId`] for a blank id,
    /// [`SqliteError::WorkflowIdNotFound`] when the key has no run, and
    /// [`SqliteError::WorkflowNotRunning`] when its newest run is terminal.
    /// Otherwise as [`send_signal_idempotent`](Self::send_signal_idempotent).
    pub fn send_signal_by_workflow_id(
        &mut self,
        workflow_name: &str,
        workflow_id: &str,
        name: &str,
        payload: Value,
        idempotency_key: Option<&str>,
    ) -> SqliteResult<SignalDelivery> {
        let payload = capped("signal_payload", payload)?;
        if workflow_id.trim().is_empty() {
            return Err(SqliteError::BlankWorkflowId);
        }
        let key = signal_key(name, &payload, idempotency_key)?;
        self.seal_key_if_overdue(workflow_name, workflow_id)?;
        let check = self.signal_check(workflow_name, name).cloned();
        let received_at = (self.now_fn)();
        let tx = self.conn.transaction()?;
        if let Some(holder) = key_in_chain(&tx, workflow_name, workflow_id, name, key)? {
            return Ok(SignalDelivery {
                exec_id: holder,
                delivered: false,
            });
        }
        let (exec, _state) = store::resolve_run_by_key(&tx, workflow_name, workflow_id)?
            .ok_or_else(|| SqliteError::WorkflowIdNotFound {
                workflow_name: workflow_name.to_string(),
                workflow_id: workflow_id.to_string(),
            })?;
        let delivered = stage_keyed(&tx, exec, name, &payload, key, received_at, check.as_ref())?;
        tx.commit()?;
        Ok(SignalDelivery {
            exec_id: exec,
            delivered,
        })
    }

    /// Start a run of the key and signal it, or signal the run that exists
    /// (issue #2028).
    ///
    /// One transaction holds the key probe, the start decision, any start or
    /// replace, and the signal stage. An error rolls back all of them. The next
    /// drive appends the signal before the body runs (issue #2020).
    ///
    /// | Prior state | `AllowDuplicate` | `RejectDuplicate` | `AllowDuplicateFailedOnly` | `TerminateIfRunning` |
    /// |---|---|---|---|---|
    /// | none | start + signal | start + signal | start + signal | start + signal |
    /// | `RUNNING` | signal | `AlreadyExists` | signal | cancel + start + signal |
    /// | `COMPLETED` / `FAILED` / `CANCELLED` | start + signal | `AlreadyExists` | start + signal | start + signal |
    /// | `TERMINATED` / `CONTINUED_AS_NEW` | start + signal | start + signal | start + signal | start + signal |
    ///
    /// A terminal prior is the difference from
    /// [`start_workflow_with_reuse_policy`](Self::start_workflow_with_reuse_policy).
    /// A signal to a terminal run cannot land, so this call starts a fresh run,
    /// as on Postgres. A start over a prior seals the prior `CONTINUED_AS_NEW`,
    /// as the plain-start replace does.
    ///
    /// A key that a run of the chain already holds returns `started_fresh:
    /// false` and `signal_delivered: false` for that run, before the matrix
    /// runs. So a retry after the first run ends starts nothing.
    ///
    /// A `RUNNING` prior with a pending cooperative cancel counts as
    /// `CANCELLED`, because the next drive ends it. A replace seals every
    /// active run of the key. The input size cap applies only when the call
    /// starts a run, because an attach ignores the input. The depth cap binds
    /// an attach too. A cancelled `RUNNING` prior gets the Postgres reason
    /// `"terminated by signal-with-start"`.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::BlankWorkflowId`] for a blank id.
    /// - [`SqliteError::UnknownWorkflow`] for an unregistered workflow.
    /// - [`SqliteError::AlreadyExists`] for a `RejectDuplicate` collision.
    /// - [`SqliteError::TenantConflict`] when a call with a tenant meets a run
    ///   of another tenant. A keyed retry checks the run that it replays too.
    /// - [`SqliteError::PayloadTooLarge`] for an oversized input or payload.
    /// - [`SqliteError::PayloadTooDeep`] for an input or payload nested too
    ///   deep. It comes before each other check.
    /// - [`SqliteError::InvalidSignal`] for a broken key rule.
    /// - [`SqliteError::DeferrableStart`] when the call would create a run
    ///   that a debounce holds.
    /// - [`SqliteError::AdmissionBlocked`] when an admission gate matches
    ///   the type, as on Postgres. The gate refuses an attach too.
    /// - A persistence error.
    pub fn signal_with_start(
        &mut self,
        request: SignalWithStart<'_>,
    ) -> SqliteResult<SignalWithStartOutcome> {
        self.signal_with_start_sourced(request, StartSource::SignalWithStart, None)
    }

    /// [`signal_with_start`](Self::signal_with_start) for a start path with
    /// its own source, as a webhook or a broker delegation on Postgres.
    ///
    /// A fresh run records `source`. Its reference is `source_ref`, else the
    /// idempotency key, else the workflow id, as the Postgres core resolves
    /// it. An attach records nothing.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`signal_with_start`](Self::signal_with_start).
    pub fn signal_with_start_sourced(
        &mut self,
        request: SignalWithStart<'_>,
        source: StartSource,
        source_ref: Option<&str>,
    ) -> SqliteResult<SignalWithStartOutcome> {
        let SignalWithStart {
            workflow_name,
            workflow_id,
            input,
            reuse_policy,
            signal_name,
            signal_payload,
            idempotency_key,
            tenant,
            queue,
            load_shed,
        } = request;
        // The depth cap binds an attach too. Each check below recurses over a
        // payload, or drops it by recursion on a refusal.
        let (input, signal_payload) = capped_pair(
            ("workflow_input", input),
            ("signal_payload", signal_payload),
        )?;
        if workflow_id.trim().is_empty() {
            return Err(SqliteError::BlankWorkflowId);
        }
        check_tenant(tenant)?;
        // The input cap applies only when the call creates a run. An attach
        // ignores the input, as on Postgres (issue #918).
        self.check_registered(workflow_name)?;
        let key = signal_key(signal_name, &signal_payload, idempotency_key)?;
        // An overdue prior ends first, so the call replaces it.
        self.seal_key_if_overdue(workflow_name, workflow_id)?;
        let clock = (self.now_fn)();
        let now = clock.as_millisecond();
        let config = self
            .start_config(workflow_name, now)?
            .of_caller(tenant, queue);
        // Checked only where they apply: the input when a run is created, the
        // signal after the key probe (issue #2467).
        let input_check = self.workflow_infos.get(workflow_name).cloned();
        let signal_check = self.signal_check(workflow_name, signal_name).cloned();
        // A created run must not skip a debounce. An attach creates no run,
        // so it passes. A batch and a throttle do not apply, as on Postgres.
        let deferrable = self.refuse_debounced(workflow_name, &input);
        let owner = self.gate_owner(workflow_name);
        let tx = self.conn.transaction()?;
        // The Postgres route checks the gate before its attach decision. So
        // a matching gate refuses an attach to a live run too.
        super::admission::gate::check_in!(self, &tx, workflow_name, config.queue(), owner)?;
        if let Some(holder) = key_in_chain(&tx, workflow_name, workflow_id, signal_name, key)? {
            // A keyed replay must not hand a tenant the run of another
            // tenant. The refusal drops the transaction, so nothing commits.
            refuse_crossed_replay(&tx, tenant, holder, workflow_name, workflow_id)?;
            return Ok(SignalWithStartOutcome {
                exec_id: holder,
                started_fresh: false,
                signal_delivered: false,
            });
        }
        let effects = super::completion::terminal_effects!(self);
        let started = start_in_tx(
            &tx,
            workflow_name,
            Some(workflow_id),
            input,
            reuse_policy,
            StartMatrix::SignalWithStart,
            FreshRun {
                config: &config,
                started_at: now,
                fields: RunFields {
                    start_source: Some(source.as_str()),
                    start_source_ref: Some(source_ref.or(idempotency_key).unwrap_or(workflow_id)),
                    ..RunFields::default()
                },
                input_check: input_check.as_ref(),
                admission: self
                    .workflow_policies
                    .get(workflow_name)
                    .as_ref()
                    .map(crate::runtime::WorkflowPolicy::admission),
                frozen_keys: None,
                // The gate ran before the attach decision. Only a created
                // run meets the shedder, as on Postgres.
                gated: None,
                shed: self.load_shedder.as_deref().filter(|_| load_shed),
                mint: effects.mint,
                superseded: Fire::All(&effects),
                metrics: effects.metrics,
            },
        )?;
        if started.created {
            deferrable?;
        }
        let signal_delivered = stage_keyed(
            &tx,
            started.exec_id,
            signal_name,
            &signal_payload,
            key,
            clock,
            signal_check.as_ref(),
        )?;
        tx.commit()?;
        // A replace can end a live prior. Its end counts after the commit.
        self.forget_sealed_strikes()?;
        Ok(SignalWithStartOutcome {
            exec_id: started.exec_id,
            started_fresh: started.created,
            signal_delivered,
        })
    }

    /// Stage a signal on `exec`. Returns `true` when it staged a row.
    fn signal_execution(
        &mut self,
        exec: ExecutionId,
        name: &str,
        payload: &Value,
        idempotency_key: Option<&str>,
        received_at: Timestamp,
        deadline_clock: i64,
    ) -> SqliteResult<bool> {
        // A missing run reports `NotFound` before the key rules. The deadline
        // check runs at `deadline_clock` (issue #2029).
        self.seal_if_overdue_at(exec, deadline_clock)?;
        let key = signal_key(name, payload, idempotency_key)?;
        // The workflow name is read only when some handler of this signal
        // name carries a schema.
        let check = if self
            .signal_handlers
            .keys()
            .any(|(_, signal)| signal == name)
        {
            let workflow = store::workflow_name_of(&self.conn, exec)?;
            self.signal_check(&workflow, name).cloned()
        } else {
            None
        };
        stage_keyed(
            &self.conn,
            exec,
            name,
            payload,
            key,
            received_at,
            check.as_ref(),
        )
    }
}
