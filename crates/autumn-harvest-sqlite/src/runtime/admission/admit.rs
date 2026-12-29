//! The admission entry point, the list of held starts and the fire pass.

use std::collections::HashSet;

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::builder::DEFAULT_DEBOUNCE_MAX_WAIT;
use autumn_harvest::debounce::{DEBOUNCE_KEY_MAX_BYTES, DebouncePolicy};
use autumn_harvest::event_batch::BatchPolicy;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::telemetry::emit_debounce_fired;
use autumn_harvest::throttle::{THROTTLE_KEY_MAX_BYTES, ThrottlePolicy};
use autumn_harvest::types::StartSource;
use autumn_harvest::workflow_retry::RetryPolicySource;
use rusqlite::Connection;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::shard_identity::IdMint;
use crate::store;

use super::super::SqliteRuntime;
use super::super::cancel_seal::CANCELLED_STATE;
use super::super::checks::capped_start;
use super::super::completion::{Fire, TerminalEffects};
use super::super::outcome::{StartOptions, StartOutcome};
use super::super::run_rows::RunFields;
use super::super::spec::{fresh_run_config, stored_retry_json};
use super::super::start::check_options;
use super::super::start_tx::{FreshRun, StartMatrix, stamp_schedule_source, start_in_tx};
use super::super::support::duration_to_millis_ceil;
use super::deferred::{self, HeldKind, OpenBatch, StoredOptions, millis};
use super::throttle::{self, HeldStart};
use super::{Admission, AdmissionPolicy, BatchAdmission, PendingStart};

/// The longest batch key, in bytes. Postgres has the same bound.
const BATCH_KEY_MAX_BYTES: usize = 1024;

/// The largest batch. Postgres has the same bound.
const BATCH_MAX_SIZE: usize = 1000;

/// The longest batch wait. Postgres has the same bound.
const BATCH_MAX_WAIT: std::time::Duration = std::time::Duration::from_hours(24);

/// How long a fire waits before it tries a start that a quota refused
/// again, in milliseconds.
const QUOTA_REFIRE_BACKOFF_MS: i64 = 5_000;

/// How long a fire waits before it tries a held row that does not decode
/// again, in milliseconds. Postgres waits the same time.
const UNDECODABLE_REFIRE_BACKOFF_MS: i64 = 30_000;

/// How long a fire waits before it tries a start that an admission gate
/// refused again, in milliseconds. Postgres waits the same time.
const GATE_REDEFER_BACKOFF_MS: i64 = 5_000;

impl From<StartOptions> for StoredOptions {
    fn from(options: StartOptions) -> Self {
        Self {
            reuse_policy: options.reuse_policy,
            memo: options.memo,
            search_attributes: options.search_attributes,
            schedule: None,
            batch: false,
            retry_policy: None,
            schedule_origin: None,
            scheduled_for: None,
            completion_callbacks: options.completion_callbacks,
            context_headers: options.context_headers,
            queue: options.queue,
            start_source: options.start_source,
            start_source_ref: options.start_source_ref,
            priority: options.priority,
            fairness_key: options.fairness_key,
        }
    }
}

/// The workflow id of a held start of `workflow_name`: the id of the
/// caller, or a new one. A claimed file plans the new id, as a start with no
/// business id does.
fn held_workflow_id(
    options: &StartOptions,
    workflow_name: &str,
    mint: IdMint<'_>,
) -> SqliteResult<String> {
    options
        .workflow_id
        .clone()
        .filter(|id| !id.trim().is_empty())
        .map_or_else(|| mint.workflow_id(workflow_name, mint.exec_id()), Ok)
}

/// Start a held run of `workflow_name` inside `tx`, with the options that
/// the row kept.
#[allow(clippy::too_many_arguments)]
fn start_held(
    tx: &Connection,
    effects: &TerminalEffects<'_>,
    workflow_name: &str,
    workflow_id: &str,
    input: Value,
    options: &StoredOptions,
    now: i64,
) -> SqliteResult<StartOutcome> {
    let ceilings = effects.ceilings;
    let policy = effects.policies.get(workflow_name);
    let mut config = fresh_run_config(policy.as_ref(), ceilings, now)?;
    config.queue_name.clone_from(&options.queue);
    // The retry policy of a schedule wins over the type policy.
    if let Some(retry) = &options.retry_policy {
        config.retry_policy_json = Some(stored_retry_json(
            retry,
            RetryPolicySource::Schedule,
            ceilings,
        )?);
    }
    let fields = RunFields {
        memo: options.memo.as_ref(),
        search_attrs: (!options.search_attributes.is_empty()).then_some(&options.search_attributes),
        tenant: None,
        completion_callbacks: options.completion_callbacks.as_ref(),
        context_headers: options.context_headers.as_ref(),
        queue: options.queue.as_deref(),
        start_source: options.start_source.as_ref().map(StartSource::as_str),
        start_source_ref: options.start_source_ref.as_deref(),
        priority: options.priority.unwrap_or_default().as_i32(),
        fairness_key: options.fairness_key.as_deref(),
    };
    config = config.with_claim_order(fields.priority, fields.fairness_key);
    let outcome = start_in_tx(
        tx,
        workflow_name,
        Some(workflow_id),
        input,
        options.reuse_policy,
        StartMatrix::Plain,
        FreshRun {
            config: &config,
            started_at: now,
            fields,
            input_check: None,
            admission: policy
                .as_ref()
                .map(crate::runtime::WorkflowPolicy::admission),
            frozen_keys: None,
            gated: None,
            shed: None,
            mint: effects.mint,
            superseded: Fire::All(effects),
            metrics: effects.metrics,
        },
    )?;
    if outcome.created
        && let Some(schedule) = &options.schedule
    {
        match &options.schedule_origin {
            Some(origin) => {
                store::set_schedule_run(
                    tx,
                    outcome.exec_id,
                    schedule,
                    origin,
                    options.scheduled_for,
                )?;
                stamp_schedule_source(tx, outcome.exec_id, schedule, origin, effects.mint)?;
            }
            None => store::set_schedule_name(tx, outcome.exec_id, schedule)?,
        }
    }
    if outcome.created && options.batch {
        crate::store::stamp_start_source(
            tx,
            outcome.exec_id,
            autumn_harvest::types::StartSource::Batch.as_str(),
            None,
        )?;
    }
    Ok(outcome)
}

/// What a fire does with a held row after its start.
enum Settle {
    /// The row is done: delete it.
    Done(bool),
    /// A quota refused the start: try it again later.
    Later,
}

/// Sort the result of a held start. A persistence error stops the pass. Any
/// other error drops the row, because a retry meets the same error.
fn settle(result: SqliteResult<StartOutcome>, what: &str) -> SqliteResult<Settle> {
    match result {
        Ok(outcome) => Ok(Settle::Done(outcome.created)),
        Err(SqliteError::QuotaExceeded { .. }) => Ok(Settle::Later),
        Err(err @ SqliteError::Sqlite(_)) => Err(err),
        Err(err) => {
            tracing::warn!(start = what, error = %err, "a held start is dropped");
            Ok(Settle::Done(false))
        }
    }
}

impl SqliteRuntime {
    /// Start `workflow_name`, or hold the start under the admission options
    /// of the type.
    ///
    /// An option applies when its key resolves against `input`. An unkeyed
    /// throttle always applies. At most one option can apply:
    ///
    /// 1. A debounce holds it. The last input wins. The fire comes after the
    ///    quiet window, or at the `max_wait` cap.
    /// 2. An event batch adds it to the open batch of its key. The run gets
    ///    a JSON array of every payload. A full batch starts its run now.
    /// 3. A start throttle takes a token and starts it now, or holds it in
    ///    order until a token is free.
    /// 4. Otherwise it starts now, as
    ///    [`start_workflow_with_options`](Self::start_workflow_with_options)
    ///    does.
    ///
    /// A drive pass fires each held start when it is due.
    /// [`next_wake_at`](Self::next_wake_at) reports that time. A plain
    /// start of a type that can hold it returns
    /// [`SqliteError::DeferrableStart`].
    ///
    /// The concurrency, quota and input cap options apply to each run that
    /// starts, now or at a fire.
    ///
    /// # Errors
    ///
    /// The errors of
    /// [`start_workflow_with_options`](Self::start_workflow_with_options).
    /// Returns [`SqliteError::InvalidAdmission`] when two of the debounce,
    /// the batch and the throttle apply, or for a key over its byte bound. Returns
    /// [`SqliteError::PayloadTooLarge`] for a batch whose payloads exceed
    /// the input cap.
    pub fn admit_start(
        &mut self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> SqliteResult<Admission> {
        self.admit(workflow_name, input, options, false)
    }

    /// Admit a start of a batch item. A start that a throttle holds keeps
    /// the batch source for its fire.
    pub(crate) fn admit_batch_start(
        &mut self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> SqliteResult<Admission> {
        self.admit(workflow_name, input, options, true)
    }

    /// The admission of [`admit_start`](Self::admit_start). `batch` marks
    /// a batch item.
    fn admit(
        &mut self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
        batch: bool,
    ) -> SqliteResult<Admission> {
        self.refresh_own_run_defaults();
        let (input, options) = capped_start(input, options)?;
        self.check_registered(workflow_name)?;
        // A committed key returns its run before each fresh-start check.
        if let Some(outcome) = self.replayed_start(workflow_name, &options)? {
            return Ok(Admission::Started(outcome));
        }
        check_options(&options)?;
        self.check_start(workflow_name, &input)?;
        let policy = self
            .workflow_policies
            .get(workflow_name)
            .map(|p| p.admission().clone())
            .unwrap_or_default();
        let debounce_key = policy.debounce_key(&input);
        let batch_key = policy.batch_key(&input);
        let throttle_key = policy.throttle_key(&input);
        // The messages are the Postgres messages.
        if debounce_key.is_some() && batch_key.is_some() {
            return Err(SqliteError::InvalidAdmission(
                "debounce and batching are mutually exclusive".to_string(),
            ));
        }
        if throttle_key.is_some() && (debounce_key.is_some() || batch_key.is_some()) {
            return Err(SqliteError::InvalidAdmission(
                "start throttle is mutually exclusive with debounce and batching".to_string(),
            ));
        }
        // A held start keeps no tenant, so a tenant start is refused before
        // it is held, as the Postgres start route does (issue #1977).
        if options.tenant.is_some()
            && (debounce_key.is_some() || batch_key.is_some() || throttle_key.is_some())
        {
            return Err(SqliteError::InvalidAdmission(
                "a tenant-bound start cannot be throttled, debounced or batched".to_string(),
            ));
        }
        // A keyed start needs one run to return at once. A held start has
        // none yet, so the key is refused, as the Postgres start route does.
        if options.idempotency_key.is_some()
            && (debounce_key.is_some() || batch_key.is_some() || throttle_key.is_some())
        {
            return Err(SqliteError::InvalidAdmission(
                "idempotency_key cannot be combined with throttle/debounce/batch start".to_string(),
            ));
        }
        // A held start fires later with the quota key of the run, so an
        // explicit fairness key is refused, as the Postgres start route does.
        if options.fairness_key.is_some()
            && (debounce_key.is_some() || batch_key.is_some() || throttle_key.is_some())
        {
            return Err(SqliteError::InvalidAdmission(
                "fairness_key cannot be combined with throttle/debounce/batch start".to_string(),
            ));
        }
        let now = (self.now_fn)().as_millisecond();
        // A debounce and a batch fire later with no gate, so the gate binds
        // here, as at the Postgres start route. The run takes the queue of
        // the call.
        if debounce_key.is_some() || batch_key.is_some() {
            let queue = super::gate::run_queue(options.queue.as_deref());
            super::gate::check_in!(self, &self.conn, workflow_name, queue, policy.owner)?;
        }
        if let (Some(debounce), Some(key)) = (policy.debounce, debounce_key) {
            return self.admit_debounced(workflow_name, &input, options, &key, debounce, now);
        }
        if let (Some(batch), Some(key)) = (&policy.batch, batch_key) {
            return self.admit_batched(workflow_name, &input, options, key, batch, now);
        }
        if let (Some(throttle), Some(key)) = (policy.throttle, throttle_key) {
            return self.admit_throttled(workflow_name, input, options, &key, throttle, now, batch);
        }
        self.start_now(workflow_name, input, options, true)
            .map(Admission::Started)
    }

    /// Every held start, by kind, then by workflow type and key.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn pending_starts(&self) -> SqliteResult<Vec<PendingStart>> {
        deferred::pending_starts(&self.conn)
    }

    /// Start a run now. A debounce, a batch or a throttle never holds it.
    ///
    /// The plugin outbox relay uses it, as the Postgres relay does. The
    /// concurrency, quota and input cap options still apply. An admission
    /// gate does not: the relay starts a run that was accepted before the
    /// gate, as on Postgres.
    ///
    /// # Errors
    ///
    /// The errors of
    /// [`start_workflow_with_options`](Self::start_workflow_with_options),
    /// except [`SqliteError::DeferrableStart`].
    pub fn start_workflow_undeferred(
        &mut self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> SqliteResult<StartOutcome> {
        self.refresh_own_run_defaults();
        let (input, options) = capped_start(input, options)?;
        self.check_registered(workflow_name)?;
        if let Some(outcome) = self.replayed_start(workflow_name, &options)? {
            return Ok(outcome);
        }
        check_options(&options)?;
        self.check_start(workflow_name, &input)?;
        self.start_now(workflow_name, input, options, false)
    }

    /// Start a checked start now, with `options`. With `gated`, an
    /// admission gate can refuse a new run.
    fn start_now(
        &mut self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
        gated: bool,
    ) -> SqliteResult<StartOutcome> {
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
        self.start_checked(
            workflow_name,
            workflow_id.as_deref(),
            input,
            reuse_policy,
            fields,
            crate::runtime::start::Keyed {
                gated,
                shed: load_shed,
                key: idempotency_key.as_deref(),
            },
        )
    }

    /// Hold a start in the debounce row of `key`.
    fn admit_debounced(
        &mut self,
        workflow_name: &str,
        input: &Value,
        options: StartOptions,
        key: &str,
        policy: DebouncePolicy,
        now: i64,
    ) -> SqliteResult<Admission> {
        if key.len() > DEBOUNCE_KEY_MAX_BYTES {
            return Err(key_too_long("debounce", key, DEBOUNCE_KEY_MAX_BYTES));
        }
        let workflow_id = held_workflow_id(
            &options,
            workflow_name,
            IdMint::new(self.shard_identity.as_ref(), self.shard_router.as_ref()),
        )?;
        let window = duration_to_millis_ceil(policy.window);
        let max_wait =
            duration_to_millis_ceil(policy.max_wait.unwrap_or(DEFAULT_DEBOUNCE_MAX_WAIT));
        let tx = self.conn.transaction()?;
        let held = deferred::debounce(
            &tx,
            workflow_name,
            key,
            &workflow_id,
            input,
            &StoredOptions::from(options),
            now,
            (window, max_wait),
        )?;
        tx.commit()?;
        // The Postgres start route counts each debounced admission after
        // its upsert commits.
        self.metrics.record_workflow_debounced(workflow_name);
        Ok(Admission::Debounced(held))
    }

    /// Add a start to the open batch of `key`. A full batch starts its run.
    fn admit_batched(
        &mut self,
        workflow_name: &str,
        input: &Value,
        options: StartOptions,
        key: String,
        policy: &BatchPolicy,
        now: i64,
    ) -> SqliteResult<Admission> {
        if key.len() > BATCH_KEY_MAX_BYTES {
            return Err(key_too_long("batch", &key, BATCH_KEY_MAX_BYTES));
        }
        // The bounds and the messages are the Postgres bounds and messages.
        if !(1..=BATCH_MAX_SIZE).contains(&policy.max_size) {
            return Err(SqliteError::InvalidAdmission(format!(
                "batch_max_size ({}) must be between 1 and {BATCH_MAX_SIZE}",
                policy.max_size
            )));
        }
        if policy.max_wait > BATCH_MAX_WAIT {
            return Err(SqliteError::InvalidAdmission(
                "batch_max_wait cannot exceed 24 hours".to_string(),
            ));
        }
        let cap = self.input_cap(workflow_name);
        let tx = self.conn.transaction()?;
        let mut batch = match deferred::open_batch(&tx, workflow_name, &key)? {
            // The first admission wins each option but the callback targets.
            Some(mut batch) => {
                if options.completion_callbacks.is_some() {
                    let merged = deferred::merge_callbacks(
                        deferred::stored_callbacks(&batch.options)?,
                        options.completion_callbacks,
                    );
                    batch.options = deferred::with_callbacks(&batch.options, merged)?;
                }
                batch
            }
            None => OpenBatch {
                workflow_id: held_workflow_id(
                    &options,
                    workflow_name,
                    IdMint::new(self.shard_identity.as_ref(), self.shard_router.as_ref()),
                )?,
                payloads: Vec::new(),
                options: deferred::seal_options(&tx, &StoredOptions::from(options))?,
                fire_at: now.saturating_add(duration_to_millis_ceil(policy.max_wait)),
            },
        };
        // Each element holds its own envelope, as on Postgres. So an
        // admission that only appends needs no key.
        batch.payloads.push(crate::codec::encode_value(&tx, input)?);
        let observed = serde_json::to_string(&batch.payloads)?.len() as u64;
        if observed > cap {
            return Err(SqliteError::PayloadTooLarge {
                kind: "workflow_input",
                observed_bytes: observed,
                cap_bytes: cap,
            });
        }
        let pending_count = batch.payloads.len();
        let full = pending_count >= policy.max_size;
        // A flush that does not decode stays buffered, as on Postgres. The
        // fire pass then moves the row back.
        let flush = if full {
            open_batch_inputs(&tx, &batch)
                .inspect_err(|error| {
                    tracing::warn!(
                        workflow = %workflow_name,
                        error = %error,
                        "a full batch does not decode; it stays buffered"
                    );
                })
                .ok()
        } else {
            None
        };
        let flushed = if let Some((payloads, options)) = flush {
            deferred::delete_batch(&tx, workflow_name, &key)?;
            let outcome = start_held(
                &tx,
                &super::super::completion::terminal_effects!(self),
                workflow_name,
                &batch.workflow_id,
                payloads,
                &options,
                now,
            )?;
            Some(outcome.exec_id)
        } else {
            deferred::put_batch(&tx, workflow_name, &key, &batch, policy.max_size, now)?;
            if full {
                // A full batch that does not decode gets a short deadline, as
                // on Postgres. So a restored key does not wait for max_wait.
                let retry_at = now.saturating_add(UNDECODABLE_REFIRE_BACKOFF_MS);
                deferred::pull_in_batch(&tx, workflow_name, &key, retry_at)?;
                batch.fire_at = batch.fire_at.min(retry_at);
            }
            None
        };
        tx.commit()?;
        if flushed.is_some() {
            self.forget_sealed_strikes()?;
        }
        Ok(Admission::Batched(BatchAdmission {
            workflow_id: batch.workflow_id,
            batch_key: key,
            fire_at: millis(batch.fire_at),
            pending_count: pending_count as u64,
            max_size: policy.max_size,
            flushed,
        }))
    }

    /// Start now with a token of the bucket of `key`, or hold the start.
    ///
    /// A start that would not create a run takes no token. Two cases apply.
    /// The first is `AllowDuplicate` or `RejectDuplicate` with an open run of
    /// its id. The second is `AllowDuplicateFailedOnly` with an open run that
    /// did not fail. A `TerminateIfRunning` start always takes a token.
    ///
    /// Each held start records `harvest.workflow.start_throttled`, as each
    /// Postgres start route records a `Deferred` admission.
    #[allow(clippy::too_many_arguments)]
    fn admit_throttled(
        &mut self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
        key: &str,
        policy: ThrottlePolicy,
        now: i64,
        batch: bool,
    ) -> SqliteResult<Admission> {
        if let Some(id) = options
            .workflow_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            && self.bypasses_throttle(workflow_name, id, options.reuse_policy)?
        {
            return self
                .start_now(workflow_name, input, options, true)
                .map(Admission::Started);
        }
        let workflow_id = held_workflow_id(
            &options,
            workflow_name,
            IdMint::new(self.shard_identity.as_ref(), self.shard_router.as_ref()),
        )?;
        if let Some(held) = throttle::held_row(&self.conn, workflow_name, &workflow_id, now)? {
            // A retry that finds its held row counts again, as each
            // Postgres `Deferred` does.
            self.metrics.record_start_throttled(workflow_name);
            return Ok(Admission::Throttled(held));
        }
        // A fresh admission meets the gate before it takes a token or holds
        // a row. A retry of a held start finds its row above. The fire
        // checks the gate again.
        // The shedder binds here too, before the start takes a token or
        // writes a held row, as the Postgres throttle checks it.
        self.check_gate(workflow_name, options.queue.as_deref())?;
        if options.load_shed {
            self.check_shed(options.queue.as_deref())?;
        }
        if key.len() > THROTTLE_KEY_MAX_BYTES {
            return Err(key_too_long("throttle", key, THROTTLE_KEY_MAX_BYTES));
        }
        let bucket = autumn_harvest::throttle::bucket_key(workflow_name, key);
        let tx = self.conn.transaction()?;
        throttle::ensure_bucket(&tx, &bucket, &policy, now)?;
        if !throttle::has_held_rows(&tx, &bucket, now)? && throttle::try_take(&tx, &bucket, now)? {
            tx.commit()?;
            let started = self.start_now(workflow_name, input, options, true);
            if !matches!(started, Ok(StartOutcome { created: true, .. })) {
                throttle::give_back(&self.conn, &bucket, now)?;
            }
            return started.map(Admission::Started);
        }
        let expires_at =
            autumn_harvest::throttle::compute_expiry(millis(now), policy.schedule_to_start);
        let stored = StoredOptions {
            batch,
            ..StoredOptions::from(options)
        };
        let held = throttle::hold(
            &tx,
            &HeldStart {
                workflow_name,
                throttle_key: key,
                bucket: &bucket,
                workflow_id: &workflow_id,
                input: &input,
                options: &stored,
            },
            now,
            expires_at,
        )?;
        tx.commit()?;
        self.metrics.record_start_throttled(workflow_name);
        Ok(Admission::Throttled(held))
    }

    /// Whether a start of `(workflow_name, workflow_id)` under `policy`
    /// would return the open run, or refuse, and so create no run.
    fn bypasses_throttle(
        &mut self,
        workflow_name: &str,
        workflow_id: &str,
        policy: WorkflowIdReusePolicy,
    ) -> SqliteResult<bool> {
        if policy == WorkflowIdReusePolicy::TerminateIfRunning {
            return Ok(false);
        }
        self.seal_key_if_overdue(workflow_name, workflow_id)?;
        let Some((_, state)) =
            store::find_active_execution_by_key(&self.conn, workflow_name, workflow_id)?
        else {
            return Ok(false);
        };
        Ok(policy != WorkflowIdReusePolicy::AllowDuplicateFailedOnly
            || (state != "FAILED" && state != CANCELLED_STATE))
    }

    /// The input cap of `workflow_name`.
    pub(in crate::runtime) fn input_cap(&self, workflow_name: &str) -> u64 {
        self.workflow_policies.get(workflow_name).map_or_else(
            || AdmissionPolicy::default().input_cap(),
            |p| p.admission().input_cap(),
        )
    }

    /// Refuse a fresh start that a debounce of its type holds. A
    /// signal-with-start uses it, as on Postgres.
    pub(in crate::runtime) fn refuse_debounced(
        &self,
        workflow_name: &str,
        input: &Value,
    ) -> SqliteResult<()> {
        let debounced = self
            .workflow_policies
            .get(workflow_name)
            .is_some_and(|p| p.admission().resolves_debounce(input));
        if debounced {
            return Err(SqliteError::DeferrableStart {
                workflow: workflow_name.to_string(),
                feature: "debounce",
            });
        }
        Ok(())
    }

    /// Refuse a plain start that an admission option of its type can hold.
    pub(in crate::runtime) fn refuse_deferrable(
        &self,
        workflow_name: &str,
        input: &Value,
    ) -> SqliteResult<()> {
        let feature = self
            .workflow_policies
            .get(workflow_name)
            .and_then(|p| p.admission().deferring_feature(input));
        feature.map_or(Ok(()), |feature| {
            Err(SqliteError::DeferrableStart {
                workflow: workflow_name.to_string(),
                feature,
            })
        })
    }

    /// Start each held start that is due at `now`. Returns `true` when a
    /// fire created a run.
    ///
    /// A start of a type that is not registered stays held. A start that a
    /// quota refuses waits [`QUOTA_REFIRE_BACKOFF_MS`] and tries again.
    ///
    /// One row's error does not stop the others, as with a schedule. The
    /// row stays held. The first error goes to `first_error`, so the caller
    /// sees that a due start did not fire.
    pub(in crate::runtime) fn fire_due_admissions(
        &mut self,
        now: i64,
        first_error: &mut Option<SqliteError>,
    ) -> SqliteResult<bool> {
        let registered = serde_json::to_string(&self.workflows.keys().collect::<Vec<_>>())?;
        let mut created = false;
        for due in deferred::due_starts(&self.conn, now, &registered)? {
            match self.fire_held(&due, now) {
                Ok(fired) => created |= fired,
                Err(err) => note_fire_error(&due.workflow_name, err, first_error),
            }
        }
        throttle::drop_expired(&self.conn, now)?;
        let mut empty = HashSet::new();
        for row in throttle::due_rows(&self.conn, now, &registered)? {
            if empty.contains(&row.bucket) {
                continue;
            }
            match self.fire_throttled(&row, now) {
                Ok(Some(fired)) => created |= fired,
                Ok(None) => {
                    empty.insert(row.bucket);
                }
                Err(err) => note_fire_error(&row.workflow_name, err, first_error),
            }
        }
        self.forget_sealed_strikes()?;
        Ok(created)
    }

    /// Fire one due debounce or batch row.
    fn fire_held(&mut self, due: &deferred::DueStart, now: i64) -> SqliteResult<bool> {
        self.seal_key_if_overdue(&due.workflow_name, &due.workflow_id)?;
        let held = match open_held(&self.conn, due.kind, &due.input, &due.options) {
            Ok(held) => held,
            Err(error) => {
                undecodable(&due.workflow_name, &error);
                let at = now.saturating_add(UNDECODABLE_REFIRE_BACKOFF_MS);
                deferred::hold_until(&self.conn, due.kind, &due.workflow_name, &due.key, at)?;
                return Ok(false);
            }
        };
        let tx = self.conn.transaction()?;
        let (input, options) = held;
        let result = start_held(
            &tx,
            &super::super::completion::terminal_effects!(self),
            &due.workflow_name,
            &due.workflow_id,
            input,
            &options,
            now,
        );
        // The Postgres scanner counts each debounce fire that starts or finds
        // its run, on the queue of the held row.
        let fired = matches!(due.kind, HeldKind::Debounce) && result.is_ok();
        let queue = options.queue.as_deref().unwrap_or(store::DEFAULT_QUEUE);
        let settled = settle(result, &due.workflow_name)?;
        let tx = if matches!(settled, Settle::Done(true)) {
            tx
        } else {
            drop(tx);
            self.conn.transaction()?
        };
        let created = match settled {
            Settle::Done(created) => {
                match due.kind {
                    HeldKind::Batch => deferred::delete_batch(&tx, &due.workflow_name, &due.key)?,
                    HeldKind::Debounce => {
                        deferred::delete_debounce(&tx, &due.workflow_name, &due.key)?;
                    }
                }
                created
            }
            Settle::Later => {
                let at = now.saturating_add(QUOTA_REFIRE_BACKOFF_MS);
                deferred::hold_until(&tx, due.kind, &due.workflow_name, &due.key, at)?;
                false
            }
        };
        tx.commit()?;
        if fired {
            emit_debounce_fired(self.metrics.as_ref(), &due.workflow_name, queue);
        }
        Ok(created)
    }

    /// Fire one due throttle row. Returns `None` when its bucket has no
    /// token, and otherwise whether the fire created a run.
    fn fire_throttled(&mut self, row: &throttle::DueRow, now: i64) -> SqliteResult<Option<bool>> {
        self.seal_key_if_overdue(&row.workflow_name, &row.workflow_id)?;
        // A row that does not decode moves back before it takes a token.
        let held = match open_held(&self.conn, HeldKind::Debounce, &row.input, &row.options) {
            Ok(held) => held,
            Err(error) => {
                undecodable(&row.workflow_name, &error);
                let at = now.saturating_add(UNDECODABLE_REFIRE_BACKOFF_MS);
                throttle::hold_until(&self.conn, row.id, at)?;
                return Ok(Some(false));
            }
        };
        let tx = self.conn.transaction()?;
        // The fire meets the gate on the queue of the held start, as the
        // Postgres throttle scanner does. A matching gate holds the row for
        // a later fire and drops nothing. A store that does not answer gives
        // the gates of its last good read.
        let owner = self
            .workflow_policies
            .get(&row.workflow_name)
            .and_then(|p| p.admission().owner);
        let run = super::gate::NewRun {
            workflow_name: &row.workflow_name,
            queue: super::gate::run_queue(held.1.queue.as_deref()),
            owner,
        };
        let gate = super::gate::blocking_gate(
            &tx,
            super::gate::gate_source!(self),
            run,
            super::gate::OnUnread::Proceed,
        )?;
        if let Some(gate) = gate {
            let at = now.saturating_add(GATE_REDEFER_BACKOFF_MS);
            throttle::hold_until(&tx, row.id, at)?;
            tx.commit()?;
            // The held fire counts the block, as the Postgres scanner does.
            super::gate::count_block(&*self.metrics, &gate);
            return Ok(Some(false));
        }
        if !throttle::try_take(&tx, &row.bucket, now)? {
            return Ok(None);
        }
        let (input, options) = held;
        let result = start_held(
            &tx,
            &super::super::completion::terminal_effects!(self),
            &row.workflow_name,
            &row.workflow_id,
            input,
            &options,
            now,
        );
        let settled = settle(result, &row.workflow_name)?;
        // A start that created no run gives its token back. A rolled back
        // transaction took none.
        let created = match settled {
            Settle::Done(true) => {
                throttle::delete_row(&tx, row.id)?;
                tx.commit()?;
                true
            }
            Settle::Done(false) => {
                drop(tx);
                throttle::delete_row(&self.conn, row.id)?;
                false
            }
            Settle::Later => {
                drop(tx);
                throttle::hold_until(
                    &self.conn,
                    row.id,
                    now.saturating_add(QUOTA_REFIRE_BACKOFF_MS),
                )?;
                false
            }
        };
        Ok(Some(created))
    }
}

/// The plain input and options of a held row of `kind`, decoded by the
/// codec function of `conn`. A batch row decodes each element.
fn open_held(
    conn: &Connection,
    kind: HeldKind,
    input: &str,
    options: &str,
) -> SqliteResult<(Value, StoredOptions)> {
    let input = match kind {
        HeldKind::Batch => crate::codec::decode_elements(conn, input)?,
        HeldKind::Debounce => crate::codec::decode_value(conn, &serde_json::from_str(input)?)?,
    };
    Ok((input, deferred::open_options(conn, options)?))
}

/// The plain payloads and options of the full batch `batch`.
fn open_batch_inputs(conn: &Connection, batch: &OpenBatch) -> SqliteResult<(Value, StoredOptions)> {
    let payloads = batch
        .payloads
        .iter()
        .map(|item| crate::codec::decode_value(conn, item))
        .collect::<SqliteResult<Vec<_>>>()?;
    Ok((
        Value::Array(payloads),
        deferred::open_options(conn, &batch.options)?,
    ))
}

/// Log a held row of `workflow_name` that does not decode. The message holds
/// no payload.
fn undecodable(workflow_name: &str, error: &SqliteError) {
    tracing::warn!(
        workflow = %workflow_name,
        error = %error,
        "a held start does not decode; the row moves back"
    );
}

/// Log the error of a held start of `workflow_name`, and keep the first.
fn note_fire_error(workflow_name: &str, err: SqliteError, first_error: &mut Option<SqliteError>) {
    tracing::warn!(workflow = %workflow_name, error = %err, "a held start did not fire");
    first_error.get_or_insert(err);
}

/// The error of a `kind` key over `max` bytes.
fn key_too_long(kind: &str, key: &str, max: usize) -> SqliteError {
    SqliteError::InvalidAdmission(format!(
        "{kind} key length {} bytes exceeds the maximum of {max} bytes",
        key.len()
    ))
}

/// What the start throttle lets a schedule slot do.
pub(in crate::runtime) enum SlotGate {
    /// Start the slot now. A taken token names its bucket, so a slot that
    /// creates no run gives it back.
    Open(Option<String>),
    /// The throttle holds the slot. A fire starts it later.
    Held,
}

/// The schedule fields that a held slot start keeps for its run.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct SlotRun<'a> {
    /// The retry policy of the schedule. It wins over the type policy.
    pub(in crate::runtime) retry: Option<&'a RetryPolicy>,
    /// How the schedule starts the run: a fire, a backfill or a trigger.
    pub(in crate::runtime) origin: &'static str,
    /// The slot of the run in epoch microseconds. A trigger has none.
    pub(in crate::runtime) scheduled_for: Option<i64>,
    /// The queue of the schedule.
    pub(in crate::runtime) queue: Option<&'a str>,
}

/// Apply the start throttle of `policy` to the slot run `workflow_id`,
/// inside the fire transaction `tx`. A held start keeps the fields of
/// `run`, so its run starts as the fire would.
///
/// # Errors
///
/// Returns [`SqliteError::InvalidAdmission`] for a key over its byte bound,
/// or a persistence error.
pub(in crate::runtime) fn gate_slot(
    tx: &Connection,
    policy: Option<&AdmissionPolicy>,
    workflow_name: &str,
    workflow_id: &str,
    input: &Value,
    run: SlotRun<'_>,
    now: i64,
) -> SqliteResult<SlotGate> {
    let Some((throttle_policy, key)) =
        policy.and_then(|p| Some((p.throttle?, p.throttle_key(input)?)))
    else {
        return Ok(SlotGate::Open(None));
    };
    if throttle::held_row(tx, workflow_name, workflow_id, now)?.is_some() {
        return Ok(SlotGate::Held);
    }
    if key.len() > THROTTLE_KEY_MAX_BYTES {
        return Err(key_too_long("throttle", &key, THROTTLE_KEY_MAX_BYTES));
    }
    let bucket = autumn_harvest::throttle::bucket_key(workflow_name, &key);
    throttle::ensure_bucket(tx, &bucket, &throttle_policy, now)?;
    if !throttle::has_held_rows(tx, &bucket, now)? && throttle::try_take(tx, &bucket, now)? {
        return Ok(SlotGate::Open(Some(bucket)));
    }
    let options = StoredOptions {
        reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
        schedule: Some(workflow_name.to_string()),
        retry_policy: run.retry.cloned(),
        schedule_origin: Some(run.origin.to_string()),
        scheduled_for: run.scheduled_for,
        queue: run.queue.map(str::to_owned),
        ..StoredOptions::default()
    };
    let expires_at =
        autumn_harvest::throttle::compute_expiry(millis(now), throttle_policy.schedule_to_start);
    throttle::hold(
        tx,
        &HeldStart {
            workflow_name,
            throttle_key: &key,
            bucket: &bucket,
            workflow_id,
            input,
            options: &options,
        },
        now,
        expires_at,
    )?;
    Ok(SlotGate::Held)
}

/// Whether the start throttle holds the slot run `workflow_id` at `now`.
///
/// # Errors
///
/// Returns a persistence error.
pub(in crate::runtime) fn slot_is_held(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
    now: i64,
) -> SqliteResult<bool> {
    Ok(throttle::held_row(conn, workflow_name, workflow_id, now)?.is_some())
}

/// Whether a start of `workflow_name` with `input` passes the start
/// throttle of `policy`.
pub(in crate::runtime) fn is_throttled(policy: Option<&AdmissionPolicy>, input: &Value) -> bool {
    policy.is_some_and(|p| p.resolves_throttle(input))
}

/// Give back the token of a slot that created no run.
///
/// # Errors
///
/// Returns a persistence error.
pub(in crate::runtime) fn give_back_slot(
    tx: &Connection,
    bucket: &str,
    now: i64,
) -> SqliteResult<()> {
    throttle::give_back(tx, bucket, now)
}
