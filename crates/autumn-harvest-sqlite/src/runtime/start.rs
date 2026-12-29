//! Workflow start ingress.

use autumn_harvest::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES;
use autumn_harvest::types::StartSource;
use autumn_harvest::{ExecutionId, WorkflowIdReusePolicy};
use serde_json::Value;

use super::completion::Fire;
use crate::error::{SqliteError, SqliteResult};
use crate::store;

use super::SqliteRuntime;
use super::checks::{capped, capped_start, check_depth, check_input_cap};
use super::outcome::{StartOptions, StartOutcome};
use super::run_rows::RunFields;
use super::spec::fresh_run_config;
use super::start_tx::{FreshRun, StartMatrix, start_in_tx};
use crate::start_idempotency::{self, Claim};
use autumn_harvest::start_idempotency::{
    DEFAULT_START_IDEMPOTENCY_WINDOW, START_IDEMPOTENCY_PURGE_BATCH,
};

/// The gate and the idempotency key of a checked start.
#[derive(Debug, Clone, Copy)]
pub(super) struct Keyed<'a> {
    /// Whether an admission gate can refuse a new run.
    pub(super) gated: bool,
    /// Whether load shedding can refuse a new run too. It binds only with
    /// `gated`.
    pub(super) shed: bool,
    /// The idempotency key of the start, if it has one.
    pub(super) key: Option<&'a str>,
}

/// The window `window` in milliseconds. A zero window gives the default.
pub(super) fn window_ms(window: std::time::Duration) -> i64 {
    let window = if window.is_zero() {
        DEFAULT_START_IDEMPOTENCY_WINDOW
    } else {
        window
    };
    i64::try_from(window.as_millis()).unwrap_or(i64::MAX).max(1)
}

impl SqliteRuntime {
    /// Start a fresh workflow execution, appending its `WorkflowStarted` event.
    ///
    /// The run's business `workflow_id` is the value `ctx.info().workflow_id`
    /// reports (issue #698), documented for minting idempotency keys. It defaults
    /// to the generated [`ExecutionId`]'s string form, so it is never empty and
    /// distinct per run. To supply your own business id (cross-backend parity with
    /// the Postgres `StartWorkflowParams.workflow_id`), use
    /// [`start_workflow_with_id`](Self::start_workflow_with_id).
    ///
    /// Every call starts a new, independent execution. The default `workflow_id`
    /// comes from a fresh [`ExecutionId`], so id reuse cannot arise here. The
    /// start contract for a caller-supplied id is idempotent by default (issue
    /// #1068). It is documented in full on
    /// [`start_workflow_with_id`](Self::start_workflow_with_id).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::UnknownWorkflow`] if `workflow_name` has no
    /// registered handler, or [`SqliteError::Sqlite`]/[`SqliteError::Json`] on a
    /// persistence failure.
    pub fn start_workflow(
        &mut self,
        workflow_name: &str,
        input: Value,
    ) -> SqliteResult<ExecutionId> {
        // No business id ⇒ the run-scoped `workflow_id` defaults to the fresh
        // exec-id string form (unique per run). So the reuse lookup never matches
        // a prior, and every call creates a distinct execution (v0.1 behavior).
        // The policy path is for code reuse only; the outcome is always
        // `created == true`.
        Ok(self
            .start_workflow_with_policy_inner(
                workflow_name,
                None,
                input,
                WorkflowIdReusePolicy::AllowDuplicate,
                RunFields::default(),
            )?
            .exec_id)
    }

    /// Like [`start_workflow`](Self::start_workflow) but with a caller-supplied
    /// business `workflow_id`.
    ///
    /// `ctx.info().workflow_id` reports this run-scoped identifier (issue #698).
    /// Use it to mint idempotency keys or to correlate a run to an external
    /// entity. This is the cross-backend analog of the Postgres
    /// `StartWorkflowParams.workflow_id`. The workflow observes EXACTLY the id
    /// passed here, stable across every replay.
    ///
    /// An empty or whitespace-only `workflow_id` falls back to the generated
    /// [`ExecutionId`]'s string form, so `ctx.info().workflow_id` is never empty.
    /// Such an id has no reuse key. So a blank id ALWAYS creates a fresh,
    /// distinct run, like the [`start_workflow`](Self::start_workflow) default.
    ///
    /// # Start semantics — idempotent by default (issue #1068)
    ///
    /// This method applies the DEFAULT reuse policy
    /// [`WorkflowIdReusePolicy::AllowDuplicate`]. A non-blank `workflow_id` can
    /// match an existing, non-sealed execution for the same `workflow_name`.
    /// Then the call **attaches**: it returns the SAME [`ExecutionId`] and starts
    /// **no** second run. So a duplicate delivery (a retried webhook) is
    /// idempotent and does not repeat side effects.
    ///
    /// **This is an intentional behavior change from v0.1**, which always minted a
    /// fresh execution here (a duplicate delivery started a second run). Another
    /// policy can reject the duplicate, replace a failed run, or terminate and
    /// restart. For one of those, or to learn whether the call created a fresh
    /// run or attached, use
    /// [`start_workflow_with_reuse_policy`](Self::start_workflow_with_reuse_policy).
    /// It exposes the full `(workflow_name, workflow_id)` reuse matrix and
    /// returns a [`StartOutcome`].
    ///
    /// The single-writer start transaction makes the reuse decision atomically.
    /// There are no concurrent writers, so a lookup-then-decide is race-free
    /// without a database uniqueness index. A prior in a SEALED state
    /// (`CONTINUED_AS_NEW`/`TERMINATED`) is invisible to the reuse check. So a
    /// superseded run never blocks a fresh start. This mirrors the Postgres
    /// core's uniqueness-index-excludes-terminal nuance.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::UnknownWorkflow`] if `workflow_name` has no
    /// registered handler. Returns [`SqliteError::PayloadTooLarge`] if `input`
    /// exceeds the workflow-input cap. Returns [`SqliteError::PayloadTooDeep`] if
    /// it nests past [`MAX_PAYLOAD_DEPTH`](crate::MAX_PAYLOAD_DEPTH). Returns [`SqliteError::Sqlite`] or
    /// [`SqliteError::Json`] on a persistence failure. (Under `AllowDuplicate`
    /// it never returns [`SqliteError::AlreadyExists`] — that is only for
    /// [`RejectDuplicate`](WorkflowIdReusePolicy::RejectDuplicate).)
    pub fn start_workflow_with_id(
        &mut self,
        workflow_name: &str,
        workflow_id: &str,
        input: Value,
    ) -> SqliteResult<ExecutionId> {
        Ok(self
            .start_workflow_with_policy_inner(
                workflow_name,
                Some(workflow_id),
                input,
                WorkflowIdReusePolicy::AllowDuplicate,
                RunFields::default(),
            )?
            .exec_id)
    }

    /// Start (or reuse) a workflow with a memo and search attributes
    /// (issue #2027).
    ///
    /// The id and the reuse policy act as in
    /// [`start_workflow_with_reuse_policy`](Self::start_workflow_with_reuse_policy).
    /// A start that returns an existing run does not change its memo or its
    /// search attributes. The keys are not checked against the
    /// `upsert_search_attrs` rules, as on Postgres.
    ///
    /// # Errors
    ///
    /// The errors of
    /// [`start_workflow_with_reuse_policy`](Self::start_workflow_with_reuse_policy).
    /// Returns [`SqliteError::InvalidSearchAttribute`] for a search attribute
    /// that is not a JSON primitive. Returns [`SqliteError::PayloadTooLarge`]
    /// for a memo over the workflow-input cap, and
    /// [`SqliteError::PayloadTooDeep`] for a memo nested past [`MAX_PAYLOAD_DEPTH`](crate::MAX_PAYLOAD_DEPTH).
    pub fn start_workflow_with_options(
        &mut self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> SqliteResult<StartOutcome> {
        let (input, options) = capped_start(input, options)?;
        // An unknown workflow is the first other error, as on every other
        // start path.
        self.check_registered(workflow_name)?;
        if let Some(outcome) = self.replayed_start(workflow_name, &options)? {
            return Ok(outcome);
        }
        check_options(&options)?;
        let StartOptions {
            workflow_id,
            reuse_policy,
            memo,
            search_attributes,
            tenant,
            completion_callbacks,
            context_headers,
            queue,
            start_source,
            start_source_ref,
            idempotency_key,
            load_shed,
            priority,
            fairness_key,
        } = options;
        let fields = RunFields {
            priority: priority.unwrap_or_default().as_i32(),
            fairness_key: fairness_key.as_deref(),
            memo: memo.as_ref(),
            search_attrs: (!search_attributes.is_empty()).then_some(&search_attributes),
            tenant: tenant.as_deref(),
            completion_callbacks: completion_callbacks.as_ref(),
            context_headers: context_headers.as_ref(),
            queue: queue.as_deref(),
            start_source: start_source.as_ref().map(StartSource::as_str),
            start_source_ref: start_source_ref.as_deref(),
        };
        let input = capped("workflow_input", input)?;
        self.check_start(workflow_name, &input)?;
        self.refuse_deferrable(workflow_name, &input)?;
        self.start_checked(
            workflow_name,
            workflow_id.as_deref(),
            input,
            reuse_policy,
            fields,
            Keyed {
                gated: true,
                shed: load_shed,
                key: idempotency_key.as_deref(),
            },
        )
    }

    /// Start (or reuse) a workflow under an explicit
    /// [`WorkflowIdReusePolicy`](autumn_harvest::WorkflowIdReusePolicy).
    ///
    /// The call enforces the `(workflow_name, workflow_id)` reuse matrix (issue
    /// #1068). The returned [`StartOutcome`] reports the resolved execution and
    /// whether a fresh run was created.
    ///
    /// The single-writer PLAIN-start matrix covers the states this backend can
    /// hold: none, `RUNNING`, `COMPLETED`, `FAILED` and `CANCELLED`. A replaced
    /// prior is SEALED to `CONTINUED_AS_NEW`.
    ///
    /// | Prior state | `AllowDuplicate` | `RejectDuplicate` | `AllowDuplicateFailedOnly` | `TerminateIfRunning` |
    /// |-------------|------------------|-------------------|----------------------------|----------------------|
    /// | none        | fresh            | fresh             | fresh                      | fresh                |
    /// | RUNNING     | existing         | `AlreadyExists`   | existing                   | cancel + fresh       |
    /// | COMPLETED   | existing         | `AlreadyExists`   | existing                   | fresh (no cancel)    |
    /// | FAILED      | existing         | `AlreadyExists`   | **fresh (replace)**        | fresh (no cancel)    |
    /// | CANCELLED   | existing         | `AlreadyExists`   | **fresh (replace)**        | fresh (no cancel)    |
    ///
    /// - A prior in a SEALED state (`CONTINUED_AS_NEW`/`TERMINATED`) is invisible to
    ///   the reuse check. ALL policies (including `RejectDuplicate`) create fresh
    ///   over it, mirroring core's uniqueness-index-excludes-terminal nuance.
    /// - "Replace" SEALS the prior to `CONTINUED_AS_NEW`, so it leaves the active
    ///   set and the fresh run takes the key (mirroring core's
    ///   `replace_execution`). `AllowDuplicateFailedOnly` replaces a FAILED or
    ///   `CANCELLED` prior. `TerminateIfRunning` replaces any prior.
    /// - `TerminateIfRunning` over a still-`RUNNING` prior also appends a
    ///   `WorkflowCancelled` event to the prior's history, to record the forced
    ///   cancellation. It cleans up the prior's PENDING task rows and unfired
    ///   timers, then seals it. The single-writer backend replaces the prior in
    ///   the same transaction and never drives it again. So the prior's body
    ///   cannot observe a cooperative cancellation; the seal is forced. The
    ///   outcome matches core's: the prior is inactive with a cancellation
    ///   recorded, and the new run is active.
    /// - A blank/whitespace-only `workflow_id` has no reuse key, so every call
    ///   creates a fresh, distinct run (`created == true`) regardless of `policy`.
    ///
    /// This is NOT the signal-with-start matrix — a plain start RETURNS a terminal
    /// `COMPLETED`/`FAILED` prior under `AllowDuplicate` (it does not escalate to a
    /// fresh start).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::AlreadyExists`] when `policy` is
    /// [`RejectDuplicate`](WorkflowIdReusePolicy::RejectDuplicate) and a non-sealed
    /// prior exists. Returns [`SqliteError::UnknownWorkflow`] for an unregistered
    /// workflow. Returns [`SqliteError::PayloadTooLarge`] for an oversized `input`
    /// and [`SqliteError::PayloadTooDeep`] for one nested past
    /// [`MAX_PAYLOAD_DEPTH`](crate::MAX_PAYLOAD_DEPTH). Returns [`SqliteError::Sqlite`] or
    /// [`SqliteError::Json`] on a persistence failure.
    pub fn start_workflow_with_reuse_policy(
        &mut self,
        workflow_name: &str,
        workflow_id: &str,
        input: Value,
        policy: WorkflowIdReusePolicy,
    ) -> SqliteResult<StartOutcome> {
        self.start_workflow_with_policy_inner(
            workflow_name,
            Some(workflow_id),
            input,
            policy,
            RunFields::default(),
        )
    }

    /// Shared start path applying the `(workflow_name, workflow_id)` reuse matrix
    /// (issue #1068). `Some(id)` uses the caller's business id; a blank id has no
    /// reuse key ⇒ always fresh. `None` (from
    /// [`start_workflow`](Self::start_workflow)) always creates fresh, with the
    /// exec-id string as its `workflow_id`.
    ///
    /// The reuse lookup + decision + all writes happen in ONE transaction; the
    /// single-writer contract makes the lookup-then-decide atomic without a
    /// database uniqueness index. A `RejectDuplicate` collision returns
    /// `Err(AlreadyExists)`, dropping the transaction uncommitted (no writes).
    fn start_workflow_with_policy_inner(
        &mut self,
        workflow_name: &str,
        workflow_id: Option<&str>,
        input: Value,
        policy: WorkflowIdReusePolicy,
        fields: RunFields<'_>,
    ) -> SqliteResult<StartOutcome> {
        let input = capped("workflow_input", input)?;
        self.check_start(workflow_name, &input)?;
        self.refuse_deferrable(workflow_name, &input)?;
        self.start_checked(
            workflow_name,
            workflow_id,
            input,
            policy,
            fields,
            Keyed {
                gated: true,
                shed: false,
                key: None,
            },
        )
    }

    /// The start transaction of a start that passed its checks. With
    /// `keyed.gated`, an admission gate can refuse a new run.
    ///
    /// A start with an idempotency key first reads the claim of its key. A
    /// live claim returns its run, before the reuse policy and the gate,
    /// as on Postgres. A tenant start does not get a run of another tenant.
    /// Else the start runs, and the claim names the run that it returns.
    pub(super) fn start_checked(
        &mut self,
        workflow_name: &str,
        workflow_id: Option<&str>,
        input: Value,
        policy: WorkflowIdReusePolicy,
        fields: RunFields<'_>,
        keyed: Keyed<'_>,
    ) -> SqliteResult<StartOutcome> {
        let Keyed { gated, shed, key } = keyed;
        // An overdue prior ends first, so the reuse policy sees it terminal.
        if let Some(id) = workflow_id.filter(|id| !id.trim().is_empty()) {
            self.seal_key_if_overdue(workflow_name, id)?;
        }
        let now = (self.now_fn)().as_millisecond();
        let config = self
            .start_config(workflow_name, now)?
            .of_caller(fields.tenant, fields.queue)
            .with_claim_order(fields.priority, fields.fairness_key);
        let window = self.start_idempotency_window_ms;
        let tx = self.conn.transaction()?;
        if let Some(key) = key {
            match start_idempotency::claimed(&tx, workflow_name, key, now, window)? {
                Claim::Live(exec_id) => {
                    refuse_crossed_replay(
                        &tx,
                        fields.tenant,
                        exec_id,
                        workflow_name,
                        workflow_id.unwrap_or_default(),
                    )?;
                    return Ok(StartOutcome {
                        exec_id,
                        created: false,
                        deduplicated: true,
                    });
                }
                Claim::Dangling => start_idempotency::delete_dangling(&tx, workflow_name, key)?,
                Claim::Free => {}
            }
        }
        let effects = super::completion::terminal_effects!(self);
        let outcome = start_in_tx(
            &tx,
            workflow_name,
            workflow_id,
            input,
            policy,
            StartMatrix::Plain,
            FreshRun {
                config: &config,
                started_at: now,
                fields,
                input_check: None,
                admission: self
                    .workflow_policies
                    .get(workflow_name)
                    .as_ref()
                    .map(crate::runtime::WorkflowPolicy::admission),
                frozen_keys: None,
                gated: gated.then_some(effects.gates),
                // Only a new run meets the shedder, after the gate.
                shed: self.load_shedder.as_deref().filter(|_| gated && shed),
                mint: effects.mint,
                superseded: Fire::All(&effects),
                metrics: effects.metrics,
            },
        )?;
        if let Some(key) = key {
            start_idempotency::claim(&tx, workflow_name, key, outcome.exec_id, now, window)?;
        }
        tx.commit()?;
        // A replaced prior closes, and its cascade can seal descendants
        // (issue #2026).
        self.forget_sealed_strikes()?;
        Ok(outcome)
    }

    /// The run of a live claim of the key in `options`, for a retry of a
    /// committed keyed start. `None` for a start with no key.
    ///
    /// A retry creates no new work, so the checks of a fresh start do not
    /// apply to it, as on Postgres. A later deployment can lower the input
    /// cap, add a schema or add a throttle, and the retry still gets its
    /// run. So each keyed entry calls this after the type lookup and before
    /// each other check.
    ///
    /// A claim on a run of another tenant is a miss. The start then meets
    /// every check, and its transaction refuses the tenant. That
    /// transaction reads the claim again, so two first starts of one key
    /// still give one run.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::InvalidTenant`] for a tenant that is not
    /// valid, or a read error.
    pub fn replayed_start(
        &self,
        workflow_name: &str,
        options: &StartOptions,
    ) -> SqliteResult<Option<StartOutcome>> {
        let Some(key) = options.idempotency_key.as_deref() else {
            return Ok(None);
        };
        let tenant = options.tenant.as_deref();
        check_tenant(tenant)?;
        let now = (self.now_fn)().as_millisecond();
        let window = self.start_idempotency_window_ms;
        let Claim::Live(exec_id) =
            start_idempotency::claimed(&self.conn, workflow_name, key, now, window)?
        else {
            return Ok(None);
        };
        if tenant.is_some() {
            let run = store::run_tenant(&self.conn, exec_id)?;
            if autumn_harvest::tenant::crosses_tenant(tenant, run.as_deref()) {
                return Ok(None);
            }
        }
        Ok(Some(StartOutcome {
            exec_id,
            created: false,
            deduplicated: true,
        }))
    }

    /// Set the window of a start idempotency key, as
    /// `HarvestBuilder::start_idempotency_window` sets it on Postgres. A
    /// second start of a key inside the window returns the run of the
    /// first. A zero window gives the default of 24 hours, as the Postgres
    /// sweep does.
    pub fn set_start_idempotency_window(&mut self, window: std::time::Duration) {
        self.start_idempotency_window_ms = window_ms(window);
    }

    /// The window of a start idempotency key. See
    /// [`set_start_idempotency_window`](Self::set_start_idempotency_window).
    #[must_use]
    pub const fn start_idempotency_window(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.start_idempotency_window_ms.unsigned_abs())
    }

    /// Delete at most one batch of the start idempotency claims past the
    /// window, oldest first. The driver calls it on each tick, as the
    /// Postgres timeout scanner sweeps its shards. Returns how many it
    /// deleted.
    ///
    /// # Errors
    ///
    /// Returns a persistence failure.
    pub fn sweep_expired_start_idempotency(&mut self) -> SqliteResult<usize> {
        let now = (self.now_fn)().as_millisecond();
        start_idempotency::purge_expired(
            &self.conn,
            now,
            self.start_idempotency_window_ms,
            START_IDEMPOTENCY_PURGE_BATCH,
        )
    }

    /// Set the fleet ceilings of the run timeouts, as `HarvestBuilder` sets
    /// them on Postgres.
    pub const fn set_run_ceilings(&mut self, ceilings: super::RunCeilings) {
        self.run_ceilings = ceilings;
    }

    /// The fleet ceilings of the run timeouts. See
    /// [`set_run_ceilings`](Self::set_run_ceilings).
    #[must_use]
    pub const fn run_ceilings(&self) -> super::RunCeilings {
        self.run_ceilings
    }

    /// The [`store::RunConfig`] of a fresh run of `workflow_name` that starts
    /// at `now` (issue #2029).
    pub(super) fn start_config(
        &self,
        workflow_name: &str,
        now: i64,
    ) -> SqliteResult<store::RunConfig> {
        self.refresh_own_run_defaults();
        fresh_run_config(
            self.workflow_policies.get(workflow_name).as_ref(),
            self.run_ceilings,
            now,
        )
    }

    /// The checks of a plain start, before any write: a registered workflow
    /// and the input cap of its type.
    pub(super) fn check_start(&self, workflow_name: &str, input: &Value) -> SqliteResult<()> {
        self.check_registered(workflow_name)?;
        check_input_cap(input, self.input_cap(workflow_name))
    }

    /// Returns `Ok` only when `workflow_name` has a registered handler.
    pub(super) fn check_registered(&self, workflow_name: &str) -> SqliteResult<()> {
        if self.workflows.contains_key(workflow_name) {
            return Ok(());
        }
        Err(SqliteError::UnknownWorkflow(workflow_name.to_string()))
    }
}

/// The checks of the options of a start. Each search attribute is a
/// primitive. A memo is within the global input cap and the depth cap. A
/// tenant is valid.
pub(super) fn check_options(options: &StartOptions) -> SqliteResult<()> {
    check_tenant(options.tenant.as_deref())?;
    check_fairness_key(options.fairness_key.as_deref())?;
    for (key, value) in &options.search_attributes {
        if value.is_object() || value.is_array() {
            return Err(SqliteError::InvalidSearchAttribute(format!(
                "`{key}` must be a JSON string, number, boolean or null"
            )));
        }
    }
    // The memo shares the global workflow-input cap. Postgres stores it in
    // the same row, beside the input.
    if let Some(memo) = &options.memo {
        check_depth("memo", memo)?;
        let observed = serde_json::to_string(memo)?.len() as u64;
        if DEFAULT_MAX_WORKFLOW_INPUT_BYTES > 0 && observed > DEFAULT_MAX_WORKFLOW_INPUT_BYTES {
            return Err(SqliteError::PayloadTooLarge {
                kind: "memo",
                observed_bytes: observed,
                cap_bytes: DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
            });
        }
    }
    Ok(())
}

/// Refuse a fairness key that
/// [`validate_fairness_key`](autumn_harvest::queue_fairness::validate_fairness_key)
/// rejects, with the text of the Postgres `HarvestError::Config`.
pub(super) fn check_fairness_key(key: Option<&str>) -> SqliteResult<()> {
    match key.map(autumn_harvest::queue_fairness::validate_fairness_key) {
        Some(Err(error)) => Err(SqliteError::InvalidFairnessKey(match error {
            autumn_harvest::HarvestError::Config(message) => message,
            other => other.to_string(),
        })),
        _ => Ok(()),
    }
}

/// Refuse a tenant that [`validate_tenant`](autumn_harvest::tenant::validate_tenant)
/// rejects, with the text of the Postgres `HarvestError::Config` (issue
/// #1977).
pub(super) fn check_tenant(tenant: Option<&str>) -> SqliteResult<()> {
    match tenant.map(autumn_harvest::tenant::validate_tenant) {
        Some(Err(error)) => Err(SqliteError::InvalidTenant(format!(
            "invalid tenant: {error}"
        ))),
        _ => Ok(()),
    }
}

/// Refuse a keyed replay that would hand a caller with tenant `tenant` the
/// run `exec` of another tenant (issue #1977).
///
/// [`crosses_tenant`](autumn_harvest::tenant::crosses_tenant) holds the rule,
/// as on Postgres. A caller with no tenant reads no row.
pub(super) fn refuse_crossed_replay(
    conn: &rusqlite::Connection,
    tenant: Option<&str>,
    exec: ExecutionId,
    workflow_name: &str,
    workflow_id: &str,
) -> SqliteResult<()> {
    if tenant.is_none() {
        return Ok(());
    }
    let run = store::run_tenant(conn, exec)?;
    if autumn_harvest::tenant::crosses_tenant(tenant, run.as_deref()) {
        return Err(SqliteError::TenantConflict {
            workflow_name: workflow_name.to_string(),
            workflow_id: workflow_id.to_string(),
        });
    }
    Ok(())
}
