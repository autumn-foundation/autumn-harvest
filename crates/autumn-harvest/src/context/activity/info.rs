//! Attempt metadata, LLM calls, deadlines and state of an activity.

use super::deadline::{should_checkpoint, time_remaining_from};
use super::identity::{ActivityExecutionInfo, ActivityIdentity};
use crate::context::ActivityContext;
#[cfg(test)]
use crate::context::history_policy::empty_shared_state;
use crate::error::{HarvestError, HarvestResult};
use crate::types::{ActivityExecId, ExecutionId, IdempotencyKey};
use jiff::Timestamp;
use std::any::{Any, TypeId};

impl ActivityContext {
    /// Whether a [`Self::run_transactional`] call on this context has
    /// successfully committed (issue #680).
    ///
    /// The worker reads this after the interceptor chain resolves. A committed
    /// transactional activity has already sealed its `ActivityCompleted` event
    /// and marked the task `COMPLETED` inside the user's transaction. That
    /// happens *before* an outer interceptor regains control from `next.run`.
    /// History discards any later result or error transform. So when this
    /// returns `true`, the worker treats the outcome as the committed success.
    /// Metrics and the circuit breaker ignore the post-interceptor result.
    #[cfg(feature = "db")]
    pub(crate) fn transactional_commit_occurred(&self) -> bool {
        self.transactional_commit_occurred
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    // ── Agent cost ledger (issue #1996) ───────────────────────────────────────

    /// Record one model call for the agent cost ledger (issue #1996).
    ///
    /// The engine writes the call to `harvest_llm_ledger` when this attempt
    /// completes. The row commits with the completion event. A failed attempt
    /// writes no row. The ledger is outside the event payload, so the codec
    /// does not encrypt it.
    ///
    /// A call with no latency gets the time since the previous call, or
    /// since the attempt started.
    ///
    /// In a [`Self::run_transactional`] activity, record the calls before the
    /// commit. The commit writes the calls that exist at that time.
    ///
    /// # Errors
    ///
    /// Returns [`crate::llm_ledger::LlmCallError`] when the call fails its
    /// check, or when this attempt already recorded
    /// [`crate::llm_ledger::MAX_LLM_CALLS_PER_ATTEMPT`] calls. The error
    /// converts to a non-retryable activity failure, so `?` in an activity
    /// fails the attempt without a retry.
    pub fn record_llm_call(
        &self,
        call: crate::llm_ledger::LlmCall,
    ) -> Result<(), crate::llm_ledger::LlmCallError> {
        self.llm_calls.record(call)
    }

    /// The LLM calls this attempt recorded so far (issue #1996).
    #[must_use]
    pub fn llm_calls(&self) -> Vec<crate::llm_ledger::LlmCall> {
        self.llm_calls.snapshot()
    }

    /// Take the recorded calls and empty the slot.
    ///
    /// The engine calls this when it writes the completion.
    #[cfg_attr(not(feature = "db"), allow(dead_code))]
    pub(crate) fn take_llm_calls(&self) -> Vec<crate::llm_ledger::LlmCall> {
        self.llm_calls.take()
    }

    // ── Write ledger (issue #3073) ────────────────────────────────────────

    /// Whether the run opted in to the write ledger (issue #3073).
    ///
    /// The switch is off by default. A write-path activity stages an entry
    /// only when this is `true`. Replay never runs an activity, so it never
    /// reads the switch.
    #[must_use]
    pub const fn write_ledger_enabled(&self) -> bool {
        self.write_ledger.enabled()
    }

    /// A new ledger entry of `step` for this attempt (issue #3073).
    ///
    /// The entry names the run, the activity, its type and its attempt. Its
    /// time is now. Set the other fields, then pass it to
    /// [`Self::record_write`].
    ///
    /// Returns `None` when the switch is off, or when the activity type is
    /// not a valid ledger code.
    #[must_use]
    pub fn write_ledger_entry(
        &self,
        step: crate::write_ledger::LedgerStep,
    ) -> Option<crate::write_ledger::WriteLedgerEntry> {
        self.write_ledger.entry(self.write_attempt(), step)
    }

    /// Stage one ledger entry of this attempt (issue #3073).
    ///
    /// The engine stores the staged entries in the transaction that
    /// completes the attempt. A failed attempt drops them. With the switch
    /// off, the call stages nothing and returns `Ok`.
    ///
    /// `input` and `output` are the bytes of the tool input and the tool
    /// result. The engine digests them at commit, as an HMAC under the key
    /// of the run. The ledger never stores the bytes. Only a call step may
    /// pass them.
    ///
    /// # Errors
    ///
    /// [`crate::write_ledger::WriteLedgerError`] in these cases:
    ///
    /// - The entry names another run, activity, type or attempt.
    /// - The entry already holds a digest.
    /// - A code-only step passes a value.
    /// - The attempt already staged
    ///   [`crate::write_ledger::MAX_LEDGER_ENTRIES_PER_ATTEMPT`] entries.
    /// - The attempt already committed through `run_transactional`
    ///   ([`crate::write_ledger::WriteLedgerError::AfterCommit`]). That
    ///   commit stores the entries staged before it. So stage each entry
    ///   before the commit, inside the closure or before the call.
    pub fn record_write(
        &self,
        entry: crate::write_ledger::WriteLedgerEntry,
        input: Option<&[u8]>,
        output: Option<&[u8]>,
    ) -> Result<(), crate::write_ledger::WriteLedgerError> {
        #[cfg(feature = "db")]
        if self.write_ledger.enabled() && self.transactional_commit_occurred() {
            return Err(crate::write_ledger::WriteLedgerError::AfterCommit);
        }
        self.write_ledger
            .record(self.write_attempt(), entry, input, output)
    }

    /// Take the staged ledger entries and empty the slot (issue #3073).
    ///
    /// The engine calls it when it writes the completion. Returns `None`
    /// when the switch is off or nothing is staged.
    ///
    /// Not for activity authors.
    #[doc(hidden)]
    #[must_use]
    pub fn take_staged_writes(&self) -> Option<crate::write_ledger::StagedWrites> {
        self.write_ledger.take(self.execution_id())
    }

    fn write_attempt(&self) -> crate::write_ledger::AttemptIdentity<'_> {
        crate::write_ledger::AttemptIdentity {
            execution: self.execution_id(),
            activity_id: self.activity_id(),
            activity_type: self.activity_type(),
            attempt: self.attempt(),
        }
    }

    /// The stable idempotency key for this logical activity invocation.
    ///
    /// Identical across all retry attempts for the same logical invocation
    /// (worker restarts, duplicate dispatch, and deterministic replay all
    /// produce the same key).  Safe to use directly as an `Idempotency-Key`
    /// HTTP request header.
    ///
    /// Use [`IdempotencyKey::subkey`] to derive a named child key when one
    /// activity must produce multiple distinct side effects.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] if no idempotency key was attached to
    /// this context.  In production this never happens; in tests use
    /// [`Self::with_idempotency_key`] or [`Self::new_test`] which always
    /// provides a key.
    pub fn idempotency_key(&self) -> Result<&IdempotencyKey, HarvestError> {
        self.idempotency_key.as_ref().ok_or_else(|| {
            HarvestError::Config(
                "idempotency key not available on this context; \
                 use ActivityContext::new_test() or ActivityContext::with_idempotency_key()"
                    .into(),
            )
        })
    }

    /// 1-indexed attempt number for this activity invocation.
    ///
    /// Returns `1` on the first dispatch and increments with each worker-level
    /// retry.  Use `attempt() == max_attempts()` to detect the final attempt:
    ///
    /// ```rust
    /// use autumn_harvest::context::ActivityContext;
    ///
    /// # fn example(ctx: &ActivityContext) {
    /// if ctx.attempt() == ctx.max_attempts() {
    ///     // Last attempt — write a fallback row, page an on-call, emit a metric.
    /// }
    /// if let Some(prev) = ctx.previous_failure() {
    ///     tracing::warn!(attempt = ctx.attempt(), error = prev, "retrying after previous failure");
    /// }
    /// # }
    /// ```
    ///
    /// The default idempotency key is **retry-stable** (same value for all
    /// attempts).  Call `ctx.idempotency_key()?.subkey(&format!("attempt-{}",
    /// ctx.attempt()))` to opt into an attempt-scoped subkey if your downstream
    /// API requires distinct keys per attempt.
    #[must_use]
    pub const fn attempt(&self) -> u32 {
        match self.attempt {
            Some(n) => n,
            None => 1,
        }
    }

    /// The number of earlier claims of this activity whose handler may have
    /// started (issue #3015).
    ///
    /// It is `0` on a first claim. A tool that must not repeat a write reads
    /// it before it acts. [`Self::attempt`] alone is not enough for that. A
    /// dead-letter redrive puts a new row on the queue at attempt 1, and a
    /// crash re-run on an embedded backend also keeps attempt 1.
    ///
    /// The value is `max(attempt() - 1, n)`. `n` is the count that the backend
    /// found, for example the earlier `ActivityStarted` events of a redriven
    /// task on Postgres. With no backend count, `n` is `0`.
    ///
    /// The count can be too high, never too low. A claim that a worker gave
    /// back after a start counts, even when the handler did not reach a
    /// write. A claim released before its start does not count.
    ///
    /// ```rust
    /// use autumn_harvest::context::ActivityContext;
    ///
    /// # fn example(ctx: &ActivityContext) {
    /// if ctx.earlier_starts() > 0 {
    ///     // An earlier claim may have done the write. Look it up first.
    /// }
    /// # }
    /// ```
    #[must_use]
    pub const fn earlier_starts(&self) -> u32 {
        let from_attempt = self.attempt().saturating_sub(1);
        match self.earlier_starts {
            Some(n) if n > from_attempt => n,
            _ => from_attempt,
        }
    }

    /// Error string from the most recent failed attempt.
    ///
    /// Returns `None` on the first attempt.  On a retry, contains the
    /// human-readable error message recorded when the previous attempt failed.
    /// Use with [`attempt`](Self::attempt) and [`max_attempts`](Self::max_attempts)
    /// to implement retry-aware logging or last-attempt escape hatches.
    #[must_use]
    pub fn previous_failure(&self) -> Option<&str> {
        self.previous_failure.as_deref()
    }

    /// Maximum number of attempts configured for this activity.
    ///
    /// Reflects the `RetryPolicy::max_attempts` value for the activity (or `1`
    /// if no retry policy was configured).  Combine with [`attempt`](Self::attempt)
    /// to detect the final attempt: `ctx.attempt() == ctx.max_attempts()`.
    #[must_use]
    pub const fn max_attempts(&self) -> u32 {
        match self.max_attempts {
            Some(n) => n,
            None => 1,
        }
    }

    /// Returns `true` when this is the last allowed attempt.
    ///
    /// Equivalent to `self.attempt() == self.max_attempts()`.
    #[must_use]
    pub const fn is_last_attempt(&self) -> bool {
        self.attempt() == self.max_attempts()
    }

    /// Returns `true` when this is a retry (attempt > 1).
    ///
    /// Equivalent to `self.attempt() > 1`.
    #[must_use]
    pub const fn is_retrying(&self) -> bool {
        self.attempt() > 1
    }

    // ── Run metadata and deadline (issue #783) ─────────────────────────────

    /// Snapshot of this activity attempt's run metadata.
    ///
    /// Bundles the owning workflow's identity (`execution_id`, `workflow_id`,
    /// `workflow_type`), this activity's own identity (`activity_type`,
    /// `activity_id`), and the per-attempt fields (`attempt`, `max_attempts`,
    /// `is_local`, `queue_name`, `task_id`).
    ///
    /// The `execution_id` is the `{exec_id}` path segment of the management
    /// API. A log line that carries it opens the owning run with no lookup:
    ///
    /// ```rust
    /// use autumn_harvest::context::ActivityContext;
    ///
    /// # fn example(ctx: &ActivityContext) {
    /// let info = ctx.info();
    /// tracing::info!(
    ///     execution_id = %info.execution_id,
    ///     workflow = %info.workflow_type,
    ///     activity = %info.activity_type,
    ///     attempt = info.attempt,
    ///     "starting activity",
    /// );
    /// # }
    /// ```
    ///
    /// Every field is a plain copy of already-resolved dispatch state — reading
    /// it performs no I/O, appends no event, and never blocks.
    #[must_use]
    pub fn info(&self) -> ActivityExecutionInfo {
        ActivityExecutionInfo {
            execution_id: self.identity.execution_id,
            workflow_id: self.identity.workflow_id.clone(),
            workflow_type: self.identity.workflow_type.clone(),
            activity_type: self.identity.activity_type.clone(),
            activity_id: self.identity.activity_id,
            attempt: self.attempt(),
            max_attempts: self.max_attempts(),
            is_local: self.is_local,
            queue_name: self.queue_name.clone(),
            task_id: self.task_id,
        }
    }

    /// The retry-stable subset of [`info`](Self::info) (issue #783).
    ///
    /// It is identical on every attempt of one logical invocation. Derive a
    /// downstream idempotency key or a dedupe key from it, or assert on it in
    /// a retry-stability test. It is cheaper than `ctx.info().identity()`,
    /// which clones the shared strings twice.
    #[must_use]
    pub fn identity(&self) -> ActivityIdentity {
        self.identity.clone()
    }

    /// Owning workflow execution id — the management-API `{exec_id}` path segment.
    #[must_use]
    pub const fn execution_id(&self) -> ExecutionId {
        self.identity.execution_id
    }

    /// Owning workflow's business id (the author-supplied `workflow_id`).
    #[must_use]
    pub fn workflow_id(&self) -> &str {
        &self.identity.workflow_id
    }

    /// Owning workflow's registered type name.
    #[must_use]
    pub fn workflow_type(&self) -> &str {
        &self.identity.workflow_type
    }

    /// This activity's registered type name.
    #[must_use]
    pub fn activity_type(&self) -> &str {
        &self.identity.activity_type
    }

    /// This activity invocation's id (stable across retry attempts).
    #[must_use]
    pub const fn activity_id(&self) -> ActivityExecId {
        self.identity.activity_id
    }

    /// Refuse this LLM step when its run or its tenant has spent a budget
    /// (issue #1997).
    ///
    /// Call it before the model call, and record the call with
    /// [`Self::record_llm_call`] after it. The caps come from the
    /// [`QuotaPolicy`](crate::quota::QuotaPolicy) of the workflow type. With
    /// no LLM cap, it returns at once and reads no row. A spent cap gives a
    /// non-retryable failure payload of type
    /// [`ERROR_TYPE_LLM_BUDGET_EXCEEDED`](crate::llm_budget::ERROR_TYPE_LLM_BUDGET_EXCEEDED).
    /// A failed read gives a retryable payload of type
    /// [`ERROR_TYPE_LLM_BUDGET_CHECK_FAILED`](crate::llm_budget::ERROR_TYPE_LLM_BUDGET_CHECK_FAILED).
    ///
    /// An embedded backend gives the spend with `with_llm_budget`. Any other
    /// context with no database, such as a test context, always passes. The
    /// check reads the policy in this process.
    /// A worker that does not register the workflow type passes, and logs one
    /// warning.
    ///
    /// # Errors
    ///
    /// Returns an activity error payload, for use with `?` in the body.
    // Without `db`, the body has no await.
    #[cfg_attr(
        not(feature = "db"),
        allow(clippy::unused_async, clippy::unused_async_trait_impl)
    )]
    pub async fn check_llm_budget(&self) -> Result<(), String> {
        #[cfg(feature = "db")]
        if let Some(state) = self.transactional_state.as_ref()
            && let Some(policy) = crate::llm_budget::policy_for(self.workflow_type())
        {
            use crate::failure::IntoActivityErrorString as _;

            let spend = async {
                let mut conn = crate::pool::acquire_within_pool_bound(&state.pool).await?;
                crate::llm_budget::load_llm_spend(
                    &mut conn,
                    state.exec_id,
                    policy.tenant_llm_window_secs,
                    policy.has_tenant_llm_cap(),
                )
                .await
            }
            .await
            .map_err(|error| crate::llm_budget::check_failed(&error).into_error_payload())?;
            if let Some(violation) = crate::llm_budget::check_llm_budget(&spend, &policy) {
                self.metrics
                    .record_quota_rejected(self.workflow_type(), violation.resource.as_str());
                return Err(
                    crate::llm_budget::LlmBudgetExceeded::from_violation(violation)
                        .into_failure()
                        .into_error_payload(),
                );
            }
        }
        if let Some(snapshot) = &self.llm_budget
            && let Some(violation) =
                crate::llm_budget::check_llm_budget(&snapshot.spend, &snapshot.policy)
        {
            use crate::failure::IntoActivityErrorString as _;

            self.metrics
                .record_quota_rejected(self.workflow_type(), violation.resource.as_str());
            return Err(
                crate::llm_budget::LlmBudgetExceeded::from_violation(violation)
                    .into_failure()
                    .into_error_payload(),
            );
        }
        Ok(())
    }

    /// `true` when this activity is running inline as a local activity.
    ///
    /// A local activity runs on the workflow worker task and never enters
    /// `harvest_task_queue`. So it has no [`task_id`](Self::task_id), cannot
    /// heartbeat, and is bounded by
    /// `WorkerConfig::max_local_activity_start_to_close`.
    #[must_use]
    pub const fn is_local(&self) -> bool {
        self.is_local
    }

    /// Task queue this activity was dispatched on.
    ///
    /// Local activities report the owning workflow's queue (they are never
    /// dispatched to a queue of their own).
    #[must_use]
    pub fn queue_name(&self) -> &str {
        &self.queue_name
    }

    /// `harvest_task_queue` row id for this attempt, when one exists.
    ///
    /// This is the id the operator routes address —
    /// `POST /workflows/{exec_id}/activities/{task_id}/retry-now` and
    /// `.../fail-now` — so logging it alongside
    /// [`execution_id`](Self::execution_id) gives an operator a directly
    /// actionable pair.
    ///
    /// `None` for a local activity (no queue row exists) *and* for a bare
    /// [`new_test`](Self::new_test) context. So `None` does not imply local.
    /// Use [`is_local`](Self::is_local) for that.
    #[must_use]
    pub const fn task_id(&self) -> Option<uuid::Uuid> {
        self.task_id
    }

    /// Wall-clock deadline for **this attempt**, when one is bounded.
    ///
    /// Resolves to the earliest of the attempt's `start_to_close` budget
    /// (`started_at + start_to_close`) and the activity's cross-retry
    /// `schedule_to_close` deadline, when either is set.  Returns `None` when
    /// the attempt is genuinely unbounded.
    ///
    /// The minimum matters. `schedule_to_close` enforcement (issue #378) kills
    /// a `RUNNING` row. The per-attempt budget alone over-reports the time
    /// left, and an activity works up to a kill that discards everything.
    ///
    /// # Caveats
    ///
    /// * **The heartbeat clock is not included.** With
    ///   `heartbeat_timeout < start_to_close`, the heartbeat scanner can kill
    ///   the activity before this instant. See [`attempt_deadline`] for why
    ///   that clock cannot be frozen here. Use
    ///   [`heartbeat_timeout`](Self::heartbeat_timeout) to compute it yourself.
    /// * **This is a claim-time snapshot.** A pause and resume of the owning
    ///   workflow shifts the stored `schedule_to_close` deadline *later*. The
    ///   paused span is not charged. So a resumed attempt reports a value that
    ///   is conservatively early, not stale-late.
    /// * **Local activities** take a minimum too, over a different pair. One
    ///   is the clamped per-attempt budget (`now + ` the budget, bounded by
    ///   `max_local_activity_start_to_close`). The other is the enclosing
    ///   workflow-task budget (`WorkerConfig::workflow_task_timeout`, issue
    ///   #494). Its absolute cut-off comes from the dispatch that armed it.
    ///   The enclosing clock starts at the top of the decision cycle. So time
    ///   spent before the attempt is already consumed: history load, an
    ///   earlier command, a previous attempt of the same local activity. The
    ///   clamp keeps a late attempt from claiming a budget that outlives the
    ///   cycle.
    ///
    /// # Differs from the workflow-side sibling
    ///
    /// [`WorkflowContext::deadline`] reports the **nominal** run deadline
    /// (`started_at + execution_timeout`), deliberately replay-stable and
    /// therefore ignoring pause extensions. This one reports the **live
    /// enforced** attempt deadline. They are not interchangeable.
    #[must_use]
    pub const fn deadline(&self) -> Option<Timestamp> {
        self.deadline
    }

    /// Time left before [`deadline`](Self::deadline), saturating at zero.
    ///
    /// Returns `None` when the attempt is unbounded.  Never returns a negative
    /// duration — an already-elapsed deadline reports
    /// `Some(Duration::ZERO)`, so callers can compare against a reserve
    /// without special-casing overrun.
    ///
    /// For a queue-dispatched activity, a Postgres `NOW()` (the claim
    /// timestamp) anchors the deadline. But `now` here is the worker host's
    /// clock. So a host that runs behind the database over-reports by the
    /// skew. This assumes NTP-synced hosts, as elsewhere in the engine. Keep
    /// the reserve passed to [`is_expiring_within`](Self::is_expiring_within)
    /// well above any skew you tolerate. Local activities read both sides
    /// from the host clock and are unaffected.
    ///
    /// # Differs from the workflow-side sibling
    ///
    /// [`WorkflowContext::time_until_deadline`] returns a
    /// [`jiff::SignedDuration`] that goes **negative** past the deadline. This
    /// returns a [`std::time::Duration`], which cannot be negative. So it
    /// saturates, which suits a reserve comparison. But `Some(Duration::ZERO)`
    /// cannot tell "exactly at the deadline" from "ten minutes over". To
    /// measure overrun, subtract directly:
    /// `ctx.deadline().map(|d| Timestamp::now() - d)`.
    #[must_use]
    pub fn time_remaining(&self) -> Option<std::time::Duration> {
        time_remaining_from(self.deadline, Timestamp::now())
    }

    /// `true` when less than `reserve` remains before the attempt deadline.
    ///
    /// Always `false` for an unbounded attempt — the guard reads "we are close
    /// to a deadline", and no deadline means we never are.  Prefer this over
    /// comparing `time_remaining()` directly: `Option`'s ordering makes
    /// `None < Some(_)`, so a naive `ctx.time_remaining() < Some(reserve)`
    /// checkpoints *immediately* on an unbounded activity.
    ///
    /// ```rust
    /// use autumn_harvest::context::ActivityContext;
    /// use std::time::Duration;
    ///
    /// # async fn example(ctx: &ActivityContext) {
    /// if ctx.is_expiring_within(Duration::from_secs(10)) {
    ///     // Flush a checkpoint and return early; the retry resumes from it.
    /// }
    /// # }
    /// ```
    #[must_use]
    pub fn is_expiring_within(&self, reserve: std::time::Duration) -> bool {
        should_checkpoint(self.time_remaining(), reserve)
    }

    /// Access typed shared state.
    ///
    /// Returns `None` if the state type was not registered on the builder.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::context::ActivityContext;
    ///
    /// struct DatabaseConnection;
    ///
    /// # fn example(ctx: &ActivityContext) {
    /// if let Some(db) = ctx.state::<DatabaseConnection>() {
    ///     // Execute query...
    /// }
    /// # }
    /// ```
    #[must_use]
    pub fn state<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.state.get(&TypeId::of::<T>())?.downcast_ref::<T>()
    }

    /// Whether the backend stores a run tenant for [`run_tenant`](Self::run_tenant).
    ///
    /// It is `false` on an embedded backend that keeps no run tenant. There
    /// `run_tenant` always reads `None`, so a caller can use a tenant that the
    /// input declares. `autumn-harvest-sqlite` keeps the tenant, so it is
    /// `true` for each activity that a claim runs there.
    #[must_use]
    pub const fn keeps_run_tenant(&self) -> bool {
        self.keeps_run_tenant
    }

    /// Read the verified tenant of the run that owns this activity (issue
    /// #1998).
    ///
    /// The value comes from `harvest_workflow_executions.tenant` (issue #1977).
    /// Each call runs one query. History does not record the value, so replay
    /// never depends on it. An embedded backend reads the value at claim, so
    /// the call sends no query there.
    ///
    /// Returns `Ok(None)` for a run with no tenant. It also returns `Ok(None)`
    /// for a test context and for a build without the `db` feature.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::Config`] for a local activity. It has no pool, so it
    ///   cannot read the row.
    /// - A [`HarvestError`] when the pool or the read fails, or when the row is
    ///   not on this shard, for example during a rebalance.
    // Without `db` the body has no `.await`, so both no-await lints fire.
    #[cfg_attr(
        not(feature = "db"),
        allow(clippy::unused_async, clippy::unused_async_trait_impl)
    )]
    pub async fn run_tenant(&self) -> HarvestResult<Option<String>> {
        // A local activity runs inside a tenant run, so `None` would be false.
        if self.is_local {
            return Err(HarvestError::Config(
                "a local activity cannot read the run tenant".to_owned(),
            ));
        }
        #[cfg(feature = "db")]
        if let Some(txn) = &self.transactional_state {
            use crate::schema::harvest_workflow_executions::dsl::{
                harvest_workflow_executions, tenant,
            };
            use diesel::{QueryDsl as _, prelude::OptionalExtension as _};
            use diesel_async::RunQueryDsl as _;

            let mut conn = crate::replication::fenced_checkout(&txn.pool).await?;
            let found: Option<Option<String>> = harvest_workflow_executions
                .find(txn.exec_id.as_uuid())
                .select(tenant)
                .first(&mut *conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?;
            // A missing row is not "no tenant". The run can be on another
            // shard, so the caller must not guess.
            return found.ok_or_else(|| {
                HarvestError::Database(format!("execution {} is not on this shard", txn.exec_id))
            });
        }
        Ok(self.embedded_run_tenant.clone())
    }
}

#[cfg(test)]
mod activity_info_tests {
    use super::{ActivityContext, ActivityExecutionInfo, ActivityIdentity};
    use crate::types::{ActivityExecId, ExecutionId};
    use jiff::{SignedDuration, Timestamp};
    use std::time::Duration;

    fn configured() -> ActivityContext {
        ActivityContext::new_test()
            .with_execution_id(ExecutionId::new())
            .with_workflow_id("cart-42")
            .with_workflow_type("checkout")
            .with_activity_type("charge_card")
            .with_activity_id(ActivityExecId::new())
            .with_queue_name("payments")
            .with_attempt(2)
            .with_max_attempts(5)
    }

    /// A ledger entry staged after `run_transactional` committed has no
    /// commit left to store it in. The call refuses it, so the activity
    /// learns that the call has no row (issue #3073).
    #[cfg(feature = "db")]
    #[test]
    fn a_write_staged_after_a_transactional_commit_is_refused() {
        let config = crate::write_ledger::WriteLedgerConfig::new(
            crate::write_ledger::LedgerCode::new("root-1").expect("a code"),
            crate::ledger_digest::LedgerRoot::generate(),
        );
        let ctx = configured().with_write_ledger(Some(std::sync::Arc::new(config)));
        let entry = ctx
            .write_ledger_entry(crate::write_ledger::LedgerStep::Call)
            .expect("the switch is on");
        ctx.record_write(entry, None, None)
            .expect("before the commit the entry stages");
        ctx.transactional_commit_occurred
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let late = ctx
            .write_ledger_entry(crate::write_ledger::LedgerStep::Call)
            .expect("the switch is on");
        assert_eq!(
            ctx.record_write(late, None, None),
            Err(crate::write_ledger::WriteLedgerError::AfterCommit)
        );
    }

    /// `with_activity_id` must keep the derived idempotency key in step.
    ///
    /// The docs promise `activity_id` backs `idempotency_key()`, and production
    /// dispatch builds both from the same id. A builder that moved only the
    /// identity would give tests a context the engine never produces. An
    /// activity that keys an external call off `idempotency_key()` would look
    /// correct in a test and collide in production.
    #[test]
    fn with_activity_id_re_derives_the_idempotency_key() {
        let first = ActivityContext::new_test();
        let original = first
            .idempotency_key()
            .expect("new_test attaches a key")
            .clone();

        let moved = ActivityExecId::new();
        let ctx = first.with_activity_id(moved);
        let key = ctx.idempotency_key().expect("key survives the move");

        assert_ne!(key, &original, "the key must follow the new activity id");
        assert_eq!(
            key,
            &crate::types::IdempotencyKey::from_activity_exec_id(moved),
            "and must be exactly the key production would derive from that id"
        );
        assert_eq!(ctx.info().activity_id, moved);
    }

    /// ...but it never manufactures a key on a context that had none.
    ///
    /// `new_local_activity` starts keyless until the worker attaches one; a
    /// builder that invented a key here would turn `idempotency_key()`'s
    /// documented `Config` error into a silent success.
    #[test]
    fn with_activity_id_does_not_invent_a_key_when_none_is_attached() {
        let ctx = ActivityContext::new_local_activity(
            super::empty_shared_state(),
            tokio_util::sync::CancellationToken::new(),
            ActivityIdentity::for_test(),
        )
        .with_activity_id(ActivityExecId::new());

        assert!(
            ctx.idempotency_key().is_err(),
            "a keyless context must stay keyless"
        );
    }

    /// An explicit key set *after* the id wins — the documented escape hatch.
    #[test]
    fn explicit_idempotency_key_after_the_id_wins() {
        let custom = crate::types::IdempotencyKey::from_activity_exec_id(ActivityExecId::new());
        let ctx = ActivityContext::new_test()
            .with_activity_id(ActivityExecId::new())
            .with_idempotency_key(custom.clone());
        assert_eq!(ctx.idempotency_key().expect("custom key"), &custom);
    }

    /// AC1: every field the issue names is present and readable.
    #[test]
    fn info_exposes_every_ac1_field() {
        let exec_id = ExecutionId::new();
        let activity_id = ActivityExecId::new();
        let task_id = uuid::Uuid::new_v4();
        let ctx = ActivityContext::new_test()
            .with_execution_id(exec_id)
            .with_workflow_id("cart-42")
            .with_workflow_type("checkout")
            .with_activity_type("charge_card")
            .with_activity_id(activity_id)
            .with_queue_name("payments")
            .with_task_id(Some(task_id))
            .with_attempt(3)
            .with_max_attempts(7);

        let info: ActivityExecutionInfo = ctx.info();
        assert_eq!(info.execution_id, exec_id);
        assert_eq!(info.workflow_id, "cart-42");
        assert_eq!(info.workflow_type, "checkout");
        assert_eq!(info.activity_type, "charge_card");
        assert_eq!(info.activity_id, activity_id);
        assert_eq!(info.attempt, 3);
        assert_eq!(info.max_attempts, 7);
        assert!(!info.is_local);
        assert_eq!(info.queue_name, "payments");
        assert_eq!(info.task_id, Some(task_id));
    }

    /// AC1: `info()` agrees with each standalone accessor — one source of truth.
    #[test]
    fn info_agrees_with_the_standalone_accessors() {
        let ctx = configured();
        let info = ctx.info();
        assert_eq!(info.execution_id, ctx.execution_id());
        assert_eq!(info.workflow_id, ctx.workflow_id());
        assert_eq!(info.workflow_type, ctx.workflow_type());
        assert_eq!(info.activity_type, ctx.activity_type());
        assert_eq!(info.activity_id, ctx.activity_id());
        assert_eq!(info.attempt, ctx.attempt());
        assert_eq!(info.max_attempts, ctx.max_attempts());
        assert_eq!(info.is_local, ctx.is_local());
        assert_eq!(info.queue_name, ctx.queue_name());
        assert_eq!(info.task_id, ctx.task_id());
        // Pin the projection field-by-field, so an `identity()` that returns a
        // constant (or drops a field) cannot hide behind an equality-only
        // retry-stability assertion.
        assert_eq!(
            info.identity(),
            ActivityIdentity::new(
                info.execution_id,
                &info.workflow_id,
                &info.workflow_type,
                &info.activity_type,
                info.activity_id,
            )
        );
        // The cheap context-level accessor must agree with the info-level one.
        assert_eq!(ctx.identity(), info.identity());
    }

    /// `with_heartbeat_details` seeds the resume snapshot a retry attempt reads
    /// back — but only on a context that actually has a flusher, matching a real
    /// retry. It must NOT paper over a missing flusher: silently accepting a
    /// checkpoint that goes nowhere is worse than rejecting it.
    #[test]
    fn with_heartbeat_details_seeds_the_resume_snapshot_when_a_flusher_is_attached() {
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let ctx = ActivityContext::new_test_with_heartbeat(tx)
            .with_heartbeat_details(Some(serde_json::json!({"next": 4})));
        assert_eq!(
            ctx.heartbeat_details::<serde_json::Value>()
                .expect("a flusher-backed context can read its resume snapshot"),
            Some(serde_json::json!({"next": 4}))
        );

        // Without a flusher the read is rejected, exactly as `heartbeat()` is —
        // a checkpoint written here would be silently dropped.
        let bare = ActivityContext::new_test()
            .with_heartbeat_details(Some(serde_json::json!({"next": 4})));
        assert!(
            bare.heartbeat_details::<serde_json::Value>().is_err(),
            "a flusher-less context must not pretend to carry a checkpoint"
        );
    }

    /// `new_test_local` is the only way downstream code can reach the
    /// `is_local() == true` branch, since `is_local` is constructor-set.
    #[test]
    fn new_test_local_reports_the_local_dispatch_path() {
        let ctx = ActivityContext::new_test_local();
        assert!(ctx.is_local(), "must report the local dispatch path");
        assert_eq!(
            ctx.task_id(),
            None,
            "a local activity has no harvest_task_queue row"
        );
        assert_eq!(ctx.info().is_local, ctx.is_local());
        // And it genuinely cannot heartbeat, matching real inline dispatch.
        assert!(ctx.heartbeat_details::<serde_json::Value>().is_err());
    }

    /// AC3: the reported id is the exact management-API `{exec_id}` path
    /// segment. It must round-trip through `Display` / `FromStr` unchanged,
    /// because an operator pastes that string into a URL.
    #[test]
    fn info_execution_id_round_trips_through_its_string_form() {
        let ctx = configured();
        let rendered = ctx.info().execution_id.to_string();
        let parsed: ExecutionId = rendered.parse().expect("execution id must parse back");
        assert_eq!(parsed, ctx.info().execution_id);
        // The pasteable form must be the bare UUID, never a Debug wrapper.
        assert!(!rendered.contains("ExecutionId"), "got {rendered}");
        assert_eq!(rendered, ctx.info().execution_id.as_uuid().to_string());
    }

    /// AC4: only `attempt` (and the deadline) advance between retries.
    #[test]
    fn identity_is_stable_across_attempts_while_attempt_advances() {
        let exec_id = ExecutionId::new();
        let activity_id = ActivityExecId::new();
        let build = |attempt: u32| {
            ActivityContext::new_test()
                .with_execution_id(exec_id)
                .with_workflow_id("cart-42")
                .with_workflow_type("checkout")
                .with_activity_type("charge_card")
                .with_activity_id(activity_id)
                .with_attempt(attempt)
        };
        let first = build(1).info();
        let second = build(2).info();

        let a: ActivityIdentity = first.identity();
        let b: ActivityIdentity = second.identity();
        assert_eq!(a, b, "identity must be stable across attempts");
        assert_ne!(first.attempt, second.attempt);
        assert_eq!(first.attempt, 1);
        assert_eq!(second.attempt, 2);
    }

    /// The identity subset must exclude the per-attempt fields, or the AC4
    /// assertion above would be vacuous the moment `attempt` joined it.
    #[test]
    fn identity_excludes_the_per_attempt_fields() {
        let ctx = configured();
        let identity = ctx.info().identity();
        let rendered = format!("{identity:?}");
        assert!(
            !rendered.contains("attempt"),
            "identity must not carry attempt: {rendered}"
        );
        assert!(rendered.contains("cart-42"));
        assert!(rendered.contains("charge_card"));
    }

    /// AC5: `is_local` distinguishes the two dispatch paths.
    #[test]
    fn is_local_is_false_for_a_queue_dispatch_and_true_for_an_inline_one() {
        assert!(!ActivityContext::new_test().is_local());
        let local = ActivityContext::new_local_activity(
            crate::context::empty_shared_state(),
            tokio_util::sync::CancellationToken::new(),
            ActivityIdentity::for_test(),
        );
        assert!(local.is_local());
        assert!(local.info().is_local);
    }

    /// Issue #1998: a test context has no run, and a local activity cannot
    /// read its run.
    #[tokio::test]
    async fn run_tenant_is_none_for_a_test_context_and_refused_for_a_local_one() {
        assert_eq!(
            ActivityContext::new_test().run_tenant().await.unwrap(),
            None
        );
        let local = ActivityContext::new_local_activity(
            crate::context::empty_shared_state(),
            tokio_util::sync::CancellationToken::new(),
            ActivityIdentity::for_test(),
        );
        assert!(matches!(
            local.run_tenant().await,
            Err(crate::error::HarvestError::Config(_))
        ));
    }

    /// AC2: no `start_to_close` configured -> unbounded.
    #[test]
    fn deadline_and_time_remaining_are_none_when_unbounded() {
        let ctx = ActivityContext::new_test();
        assert_eq!(ctx.deadline(), None);
        assert_eq!(ctx.time_remaining(), None);
        // Misuse guard: the convenience predicate must not fire when unbounded.
        assert!(!ctx.is_expiring_within(Duration::from_secs(3600)));
    }

    #[test]
    fn deadline_round_trips_and_time_remaining_is_positive_for_a_future_deadline() {
        let deadline = Timestamp::now() + SignedDuration::from_secs(60);
        let ctx = ActivityContext::new_test().with_deadline(Some(deadline));
        assert_eq!(ctx.deadline(), Some(deadline));
        let left = ctx
            .time_remaining()
            .expect("bounded attempt has remaining time");
        assert!(
            left > Duration::from_secs(50) && left <= Duration::from_secs(60),
            "expected ~60s, got {left:?}"
        );
        assert!(!ctx.is_expiring_within(Duration::from_secs(5)));
        assert!(ctx.is_expiring_within(Duration::from_secs(120)));
    }

    /// AC2: never negative.
    #[test]
    fn time_remaining_saturates_at_zero_for_an_elapsed_deadline() {
        let ctx = ActivityContext::new_test()
            .with_deadline(Some(Timestamp::now() - SignedDuration::from_mins(10)));
        assert_eq!(ctx.time_remaining(), Some(Duration::ZERO));
        assert!(ctx.is_expiring_within(Duration::from_secs(1)));
    }

    /// `new_test()` must mint a coherent identity out of the box. The
    /// `activity_id` that `info()` reports also backs the idempotency key. So
    /// the two never disagree in an author's logs.
    #[test]
    fn new_test_mints_a_coherent_identity() {
        let ctx = ActivityContext::new_test();
        let info = ctx.info();
        let key = ctx
            .idempotency_key()
            .expect("new_test sets an idempotency key");
        assert_eq!(key.as_str(), info.activity_id.as_uuid().to_string());
        assert_eq!(info.attempt, 1);
        assert_eq!(info.max_attempts, 1);
        assert_eq!(info.task_id, None);
    }

    /// `new_test_with_state()` exposes the state it was given, and nothing else.
    #[test]
    fn new_test_with_state_exposes_its_state() {
        let mut map: crate::context::SharedStateMap = std::collections::HashMap::new();
        map.insert(std::any::TypeId::of::<u32>(), Box::new(7_u32));
        let ctx = ActivityContext::new_test_with_state(std::sync::Arc::new(map));
        assert_eq!(ctx.state::<u32>(), Some(&7));
        assert_eq!(ctx.state::<String>(), None);
        assert_eq!(ctx.info().attempt, 1);
    }

    #[test]
    fn info_is_clone_and_eq() {
        let info = configured().info();
        assert_eq!(info.clone(), info);
        let identity = info.identity();
        assert_eq!(identity.clone(), identity);
    }
}
