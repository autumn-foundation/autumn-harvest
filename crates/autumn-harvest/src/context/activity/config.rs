//! The constructors and builder methods of `ActivityContext`.

#[cfg(feature = "db")]
use super::cancellation::{
    ActivityCancellationCheck, ActivityCancellationPool, TransactionalState,
};
use super::cancellation::{LOCAL_ACTIVITY_HEARTBEAT_REASON, NO_HEARTBEAT_FLUSHER_REASON};
use super::heartbeat::HeartbeatSink;
use super::identity::ActivityIdentity;
use crate::context::ActivityContext;
#[cfg(any(test, feature = "testing"))]
use crate::context::history_policy::empty_shared_state;
use crate::context::history_policy::{SharedState, cap_progress_chunk};
use crate::error::HarvestResult;
use crate::types::{ActivityExecId, ExecutionId, IdempotencyKey};
use jiff::Timestamp;
use std::collections::HashMap;
#[cfg(feature = "db")]
use std::sync::Mutex;

impl ActivityContext {
    /// Production constructor -- creates a context with heartbeat channel and
    /// cancellation token.
    #[allow(dead_code)]
    pub(crate) fn new(
        state: SharedState,
        heartbeat_tx: Option<HeartbeatSink>,
        cancel: tokio_util::sync::CancellationToken,
        identity: ActivityIdentity,
    ) -> Self {
        let heartbeat_unsupported_reason = heartbeat_tx
            .is_none()
            .then_some(NO_HEARTBEAT_FLUSHER_REASON);

        Self {
            state,
            heartbeat_tx,
            heartbeat_details: None,
            heartbeat_unsupported_reason,
            cancel,
            #[cfg(feature = "db")]
            cancellation_check: None,
            trace_context: None,
            idempotency_key: None,
            attempt: None,
            earlier_starts: None,
            previous_failure: None,
            max_attempts: None,
            #[cfg(feature = "db")]
            transactional_state: None,
            #[cfg(feature = "db")]
            payload_codecs: crate::payload_codec::PayloadCodecs::default(),
            context_headers: std::sync::Arc::new(HashMap::new()),
            metrics: std::sync::Arc::new(crate::telemetry::NoOpMetrics),
            #[cfg(feature = "db")]
            transactional_commit_occurred: std::sync::atomic::AtomicBool::new(false),
            identity,
            is_local: false,
            keeps_run_tenant: true,
            embedded_run_tenant: None,
            queue_name: String::new(),
            task_id: None,
            deadline: None,
            heartbeat_timeout: None,
            last_heartbeat_payload: std::sync::Arc::new(std::sync::Mutex::new(None)),
            llm_calls: crate::llm_ledger::LlmCallSlot::new(),
            write_ledger: crate::write_ledger::WriteLedgerSlot::default(),
            llm_budget: None,
            progress_sink: std::sync::OnceLock::new(),
            progress_index: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Production constructor that also checks durable queue state on heartbeat.
    #[cfg(feature = "db")]
    pub(crate) fn new_with_cancellation_check(
        state: SharedState,
        heartbeat_tx: Option<HeartbeatSink>,
        heartbeat_details: Option<serde_json::Value>,
        cancel: tokio_util::sync::CancellationToken,
        claim: crate::queue::TaskClaim,
        pool: ActivityCancellationPool,
        identity: ActivityIdentity,
    ) -> Self {
        let task_id = claim.task_id;
        let heartbeat_unsupported_reason = heartbeat_tx
            .is_none()
            .then_some(NO_HEARTBEAT_FLUSHER_REASON);

        // Seed the auto-heartbeat cell from the resume snapshot. Then the first
        // liveness ping re-sends the existing checkpoint and does not clobber
        // it (issue #151 preservation, issue #682).
        let last_heartbeat_payload =
            std::sync::Arc::new(std::sync::Mutex::new(heartbeat_details.clone()));

        Self {
            state,
            heartbeat_tx,
            heartbeat_details,
            heartbeat_unsupported_reason,
            cancel,
            cancellation_check: Some(ActivityCancellationCheck {
                claim,
                pool,
                last_checked_at: Mutex::new(None),
            }),
            trace_context: None,
            idempotency_key: None,
            attempt: None,
            earlier_starts: None,
            previous_failure: None,
            max_attempts: None,
            transactional_state: None,
            #[cfg(feature = "db")]
            payload_codecs: crate::payload_codec::PayloadCodecs::default(),
            context_headers: std::sync::Arc::new(HashMap::new()),
            metrics: std::sync::Arc::new(crate::telemetry::NoOpMetrics),
            transactional_commit_occurred: std::sync::atomic::AtomicBool::new(false),
            identity,
            is_local: false,
            keeps_run_tenant: true,
            embedded_run_tenant: None,
            queue_name: String::new(),
            // The queue-row PK this attempt is running under — the id the
            // operator `retry-now`/`fail-now` routes address (issue #783).
            task_id: Some(task_id),
            deadline: None,
            heartbeat_timeout: None,
            last_heartbeat_payload,
            llm_calls: crate::llm_ledger::LlmCallSlot::new(),
            write_ledger: crate::write_ledger::WriteLedgerSlot::default(),
            llm_budget: None,
            progress_sink: std::sync::OnceLock::new(),
            progress_index: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub(crate) fn new_local_activity(
        state: SharedState,
        cancel: tokio_util::sync::CancellationToken,
        identity: ActivityIdentity,
    ) -> Self {
        Self {
            state,
            heartbeat_tx: None,
            heartbeat_details: None,
            heartbeat_unsupported_reason: Some(LOCAL_ACTIVITY_HEARTBEAT_REASON),
            cancel,
            #[cfg(feature = "db")]
            cancellation_check: None,
            trace_context: None,
            idempotency_key: None,
            attempt: None,
            earlier_starts: None,
            previous_failure: None,
            max_attempts: None,
            #[cfg(feature = "db")]
            transactional_state: None,
            #[cfg(feature = "db")]
            payload_codecs: crate::payload_codec::PayloadCodecs::default(),
            context_headers: std::sync::Arc::new(HashMap::new()),
            metrics: std::sync::Arc::new(crate::telemetry::NoOpMetrics),
            #[cfg(feature = "db")]
            transactional_commit_occurred: std::sync::atomic::AtomicBool::new(false),
            identity,
            // Set by the constructor, never by the caller's identity: this IS the
            // inline dispatch path, so it can never disagree with reality.
            is_local: true,
            keeps_run_tenant: true,
            embedded_run_tenant: None,
            queue_name: String::new(),
            task_id: None,
            deadline: None,
            heartbeat_timeout: None,
            last_heartbeat_payload: std::sync::Arc::new(std::sync::Mutex::new(None)),
            llm_calls: crate::llm_ledger::LlmCallSlot::new(),
            write_ledger: crate::write_ledger::WriteLedgerSlot::default(),
            llm_budget: None,
            progress_sink: std::sync::OnceLock::new(),
            progress_index: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Build a context for an embedded backend, such as `autumn-harvest-sqlite`
    /// (issue #2024).
    ///
    /// The backend drains `heartbeat_tx` and persists each payload. A channel
    /// of [`StampedHeartbeat`](super::StampedHeartbeat) also gives the send time.
    /// `heartbeat_details` is the checkpoint of the previous attempt. The
    /// idempotency key derives from `identity.activity_id`, as in the
    /// Postgres worker. The cancellation token never fires.
    ///
    /// Not for activity authors. A test builds a context with
    /// [`new_test`](Self::new_test) instead.
    #[doc(hidden)]
    #[must_use]
    pub fn new_embedded(
        state: SharedState,
        identity: ActivityIdentity,
        heartbeat_tx: impl Into<super::HeartbeatSink>,
        heartbeat_details: Option<serde_json::Value>,
    ) -> Self {
        let key = IdempotencyKey::from_activity_exec_id(identity.activity_id);
        let mut ctx = Self::new(
            state,
            Some(heartbeat_tx.into()),
            tokio_util::sync::CancellationToken::new(),
            identity,
        )
        .seed_heartbeat_details(heartbeat_details)
        .with_idempotency_key(key);
        ctx.keeps_run_tenant = false;
        ctx
    }

    /// Build a local-activity context for an embedded backend, such as
    /// `autumn-harvest-sqlite` (issue #2029).
    ///
    /// The context is the one the Postgres worker builds for its inline
    /// local-activity path. `is_local()` is `true`, and a heartbeat reports
    /// that local activities do not support it. The idempotency key derives
    /// from `identity.activity_id`. The cancellation token never fires.
    ///
    /// Not for activity authors.
    #[doc(hidden)]
    #[must_use]
    pub fn new_embedded_local(state: SharedState, identity: ActivityIdentity) -> Self {
        let key = IdempotencyKey::from_activity_exec_id(identity.activity_id);
        let mut ctx =
            Self::new_local_activity(state, tokio_util::sync::CancellationToken::new(), identity)
                .with_idempotency_key(key);
        ctx.keeps_run_tenant = false;
        ctx
    }

    /// Seed the verified tenant of the run, as an embedded backend read it
    /// at claim (issue #1977).
    ///
    /// The context then keeps a run tenant, and
    /// [`run_tenant`](Self::run_tenant) returns `tenant`. History never
    /// records the value, so replay never depends on it.
    ///
    /// Not for activity authors.
    #[doc(hidden)]
    #[must_use]
    pub fn with_embedded_run_tenant(mut self, tenant: Option<String>) -> Self {
        self.keeps_run_tenant = true;
        self.embedded_run_tenant = tenant;
        self
    }

    /// Seed the checkpoint of the previous attempt and the auto-heartbeat
    /// re-send cell (issues #151, #682).
    fn seed_heartbeat_details(mut self, details: Option<serde_json::Value>) -> Self {
        self.heartbeat_details.clone_from(&details);
        *self
            .last_heartbeat_payload
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = details;
        self
    }

    /// Attach a trace context carrier captured from the task payload so the
    /// activity handler can stitch downstream calls into the same trace.
    #[must_use]
    pub fn with_trace_context(
        mut self,
        carrier: Option<crate::telemetry::TraceContextCarrier>,
    ) -> Self {
        self.trace_context = carrier;
        self
    }

    /// The W3C trace context that accompanied this activity's enqueue, if any.
    ///
    /// Returned by reference so handlers can forward it to outgoing HTTP
    /// requests without cloning on the hot path.
    #[must_use]
    pub const fn trace_context(&self) -> Option<&crate::telemetry::TraceContextCarrier> {
        self.trace_context.as_ref()
    }

    // ── Context headers (issue #481) ──────────────────────────────────────────

    /// Attach the parent workflow's context headers to this activity context.
    ///
    /// Called automatically by the worker at dispatch time; you only need it
    /// when constructing an `ActivityContext` manually in tests.
    #[must_use]
    pub fn with_context_headers(
        mut self,
        headers: std::sync::Arc<HashMap<String, String>>,
    ) -> Self {
        self.context_headers = headers;
        self
    }

    // ── Auto-heartbeat (issue #682) ───────────────────────────────────────────

    /// Attach the activity's configured heartbeat timeout to this context.
    ///
    /// Required by [`Self::start_auto_heartbeat`] /
    /// [`Self::start_auto_heartbeat_default`]. The worker sets this
    /// automatically from the task row; you only need it when constructing a
    /// context manually in tests.
    #[must_use]
    pub const fn with_heartbeat_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.heartbeat_timeout = Some(timeout);
        self
    }

    /// Attach an optional heartbeat timeout (worker convenience — passes a
    /// task row's `Option` straight through without a conditional rebind).
    #[cfg_attr(not(feature = "db"), allow(dead_code))]
    #[must_use]
    pub(crate) const fn with_heartbeat_timeout_opt(
        mut self,
        timeout: Option<std::time::Duration>,
    ) -> Self {
        self.heartbeat_timeout = timeout;
        self
    }

    // ── Custom metrics (issue #532) ───────────────────────────────────────────

    /// Attach a metrics recorder to this activity context (builder-style, called by the worker).
    #[must_use]
    pub fn with_metrics(
        mut self,
        metrics: std::sync::Arc<dyn crate::telemetry::MetricsRecorder>,
    ) -> Self {
        self.metrics = metrics;
        self
    }

    /// Obtain a custom-metrics handle for this activity invocation.
    ///
    /// Unlike workflow metrics, activity metrics are **never suppressed** —
    /// each actual invocation emits.  Retries count as separate executions,
    /// so a counter inside an activity body increments once per attempt.
    ///
    /// ```rust,ignore
    /// #[activity]
    /// async fn charge_card(ctx: &ActivityContext, amount: u64) -> Result<(), String> {
    ///     ctx.metrics().counter("payments_attempted", 1, &[("currency", "usd")]);
    ///     charge(amount)?;
    ///     ctx.metrics().counter("payments_succeeded", 1, &[("currency", "usd")]);
    ///     Ok(())
    /// }
    /// ```
    #[must_use]
    pub fn metrics(&self) -> crate::telemetry::UserMetrics<'_> {
        crate::telemetry::UserMetrics::new(&*self.metrics, false)
    }

    /// Return the value of the named context header, or `None` if not set.
    ///
    /// Returns `None` (never panics) when `key` was never attached.
    #[must_use]
    pub fn header(&self, key: &str) -> Option<&str> {
        self.context_headers.get(key).map(String::as_str)
    }

    /// Return the full context header map propagated from the parent workflow.
    ///
    /// The map is empty for activities dispatched before this feature shipped.
    #[must_use]
    pub fn headers(&self) -> &HashMap<String, String> {
        &self.context_headers
    }

    /// Attach a stable idempotency key to this context.
    ///
    /// The engine calls this automatically for both regular and local
    /// activities. You only need it when constructing a context manually in
    /// tests.
    #[must_use]
    pub fn with_idempotency_key(mut self, key: IdempotencyKey) -> Self {
        self.idempotency_key = Some(key);
        self
    }

    /// Set the attempt number for this activity invocation.
    ///
    /// `1` means the first attempt. The engine sets this automatically; you
    /// only need it when constructing a context manually in tests.
    #[must_use]
    pub const fn with_attempt(mut self, attempt: u32) -> Self {
        self.attempt = Some(attempt);
        self
    }

    /// Set the earlier starts that the backend counted for this claim
    /// (issue #3015).
    ///
    /// [`Self::earlier_starts`] never reports fewer than `attempt() - 1`, so
    /// a backend passes only the count it found beyond `attempt`. The engine
    /// sets this automatically. A test sets it to stand in for a backend.
    #[must_use]
    pub const fn with_earlier_starts(mut self, earlier_starts: u32) -> Self {
        self.earlier_starts = Some(earlier_starts);
        self
    }

    /// Send the live chunks of [`Self::publish_progress`] to `sink` (issue
    /// #2268). A test or an embedded runtime sets it. On Postgres the
    /// default sink sends each chunk with `pg_notify`.
    #[must_use]
    pub fn with_progress_sink(
        self,
        sink: std::sync::Arc<dyn crate::activity_progress::ActivityProgressSink>,
    ) -> Self {
        let _ = self.progress_sink.set(Some(sink));
        self
    }

    /// Publish a live, best-effort chunk while the activity runs (issue
    /// #2268), for example a model token.
    ///
    /// Nothing is stored: no event, no `harvest_stream_chunks` row. The
    /// call does not wait for a reader and never fails the activity. A chunk
    /// with no sink, or over a full queue, drops. Each chunk carries the
    /// activity, the attempt and its index in the attempt, so a reader can
    /// drop the partial output of a failed attempt. A chunk over
    /// [`PROGRESS_CHUNK_MAX_BYTES`] becomes a truncation marker.
    ///
    /// On Postgres the chunk goes to the progress channel of the run, which
    /// `GET /workflows/{id}/stream` reads. See
    /// [`activity_progress`](crate::activity_progress).
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `chunk` cannot be
    /// serialized.
    pub fn publish_progress(&self, chunk: impl serde::Serialize) -> HarvestResult<()> {
        let value = cap_progress_chunk(&chunk)?;
        let sink = self
            .progress_sink
            .get_or_init(|| self.default_progress_sink());
        let Some(sink) = sink else {
            return Ok(());
        };
        let index = self
            .progress_index
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        sink.publish(crate::activity_progress::ActivityProgress {
            execution_id: self.identity.execution_id,
            activity_id: self.identity.activity_id,
            activity_type: self.identity.activity_type.clone(),
            attempt: self.attempt.unwrap_or(1),
            index,
            chunk: value,
        });
        Ok(())
    }

    /// The sink of a context with no sink set: `pg_notify` when the context
    /// has a database pool and a Tokio runtime runs, else none.
    #[cfg_attr(
        not(feature = "db"),
        allow(clippy::unused_self, clippy::missing_const_for_fn)
    )]
    fn default_progress_sink(
        &self,
    ) -> Option<std::sync::Arc<dyn crate::activity_progress::ActivityProgressSink>> {
        #[cfg(feature = "db")]
        if let Some(state) = self.transactional_state.as_ref()
            && tokio::runtime::Handle::try_current().is_ok()
        {
            return Some(std::sync::Arc::new(
                crate::activity_progress::NotifyProgressSink::spawn(state.pool.clone()),
            ));
        }
        None
    }

    /// Set the LLM budget of the run and the spend read at claim.
    ///
    /// An embedded backend calls it, so
    /// [`Self::check_llm_budget`] can refuse a step. The spend does not
    /// change during the attempt, because the ledger writes a call only when
    /// its attempt completes.
    ///
    /// Not for activity authors.
    #[doc(hidden)]
    #[must_use]
    pub const fn with_llm_budget(mut self, snapshot: crate::llm_budget::LlmBudgetSnapshot) -> Self {
        self.llm_budget = Some(snapshot);
        self
    }

    /// Turn the write ledger on for this attempt (issue #3073).
    ///
    /// The worker calls it with the config of the run. `None` keeps the
    /// ledger off, so the attempt stages nothing. An embedded backend calls
    /// it too.
    ///
    /// Not for activity authors.
    #[doc(hidden)]
    #[must_use]
    pub fn with_write_ledger(
        mut self,
        config: Option<std::sync::Arc<crate::write_ledger::WriteLedgerConfig>>,
    ) -> Self {
        self.write_ledger = crate::write_ledger::WriteLedgerSlot::new(config);
        self
    }

    /// Set the error message from the most recent failed attempt.
    ///
    /// `None` means this is the first attempt (no prior failure). The engine
    /// sets this automatically from the task queue's stored error; you only
    /// need it when constructing a context manually in tests.
    #[must_use]
    pub fn with_previous_failure(mut self, failure: Option<String>) -> Self {
        self.previous_failure = failure;
        self
    }

    /// Set the maximum number of attempts for this activity invocation.
    ///
    /// Mirrors `RetryPolicy::max_attempts`. The engine sets this automatically;
    /// you only need it when constructing a context manually in tests.
    #[must_use]
    pub const fn with_max_attempts(mut self, max: u32) -> Self {
        self.max_attempts = Some(max);
        self
    }

    // ── Activity run metadata (issue #783) ────────────────────────────────
    //
    // The worker sets all of these at dispatch. They are `pub`, not
    // `testing`-gated. The worker itself is behind the `db` feature and could
    // not otherwise call them. `with_attempt` / `with_max_attempts` are
    // ungated for the same reason. The *test constructor* ([`Self::new_test`])
    // carries the `testing` gate.

    /// Override the owning workflow run's execution id (issue #783).
    ///
    /// Set automatically by the worker at dispatch; you only need this when
    /// constructing an [`ActivityContext`] manually in tests.
    #[must_use]
    pub const fn with_execution_id(mut self, exec_id: ExecutionId) -> Self {
        self.identity.execution_id = exec_id;
        self
    }

    /// Override the owning run's business `workflow_id` (issue #783).
    ///
    /// Set automatically by the worker at dispatch; you only need this when
    /// constructing an [`ActivityContext`] manually in tests.
    #[must_use]
    pub fn with_workflow_id(mut self, workflow_id: impl Into<String>) -> Self {
        self.identity.workflow_id = workflow_id.into();
        self
    }

    /// Override the owning run's logical workflow type (issue #783).
    ///
    /// Set automatically by the worker at dispatch; you only need this when
    /// constructing an [`ActivityContext`] manually in tests.
    #[must_use]
    pub fn with_workflow_type(mut self, workflow_type: impl Into<String>) -> Self {
        self.identity.workflow_type = workflow_type.into();
        self
    }

    /// Override this activity's registered name (issue #783).
    ///
    /// Set automatically by the worker at dispatch; you only need this when
    /// constructing an [`ActivityContext`] manually in tests.
    #[must_use]
    pub fn with_activity_type(mut self, activity_type: impl Into<String>) -> Self {
        self.identity.activity_type = activity_type.into();
        self
    }

    /// Override this logical invocation's activity execution id (issue #783).
    ///
    /// Set automatically by the worker at dispatch; you only need this when
    /// constructing an [`ActivityContext`] manually in tests.
    ///
    /// A default idempotency key that is already attached, as
    /// [`new_test`](Self::new_test) attaches one, is **re-derived from the
    /// new id**. So [`info().activity_id`](Self::info) and
    /// [`idempotency_key`](Self::idempotency_key) can never disagree.
    /// Production dispatch always upholds that invariant, because it builds
    /// both from the same `activity_id`. A test context that violated it
    /// would exercise a shape the engine never produces. A context with no
    /// key attached still has none. This never manufactures one.
    ///
    /// Call [`with_idempotency_key`](Self::with_idempotency_key) *after* this
    /// if you need a key that is not derived from the id.
    #[must_use]
    pub fn with_activity_id(mut self, activity_id: ActivityExecId) -> Self {
        self.identity.activity_id = activity_id;
        if self.idempotency_key.is_some() {
            self.idempotency_key = Some(IdempotencyKey::from_activity_exec_id(activity_id));
        }
        self
    }

    /// Set the dispatch task queue (issue #783).
    ///
    /// Set automatically by the worker at dispatch; you only need this when
    /// constructing an [`ActivityContext`] manually in tests.
    #[must_use]
    pub fn with_queue_name(mut self, queue_name: impl Into<String>) -> Self {
        self.queue_name = queue_name.into();
        self
    }

    /// Set the `harvest_task_queue` row id backing this dispatch (issue #783).
    ///
    /// `None` for a local activity, which has no task-queue row. Set
    /// automatically by the worker at dispatch; you only need this when
    /// constructing an [`ActivityContext`] manually in tests.
    ///
    /// # Panics
    ///
    /// Debug builds only: panics on `Some(_)` for a local-activity context.
    /// The worker never produces that state. It would make
    /// [`task_id`](Self::task_id) advertise a queue row that does not exist.
    #[must_use]
    pub fn with_task_id(mut self, task_id: Option<uuid::Uuid>) -> Self {
        debug_assert!(
            !(self.is_local && task_id.is_some()),
            "a local activity has no harvest_task_queue row; task_id must stay None"
        );
        self.task_id = task_id;
        self
    }

    /// Set this attempt's absolute deadline (issue #783); `None` for an
    /// unbounded attempt.
    ///
    /// The worker sets this at dispatch. Tests that build an
    /// [`ActivityContext`] by hand use it to exercise a deadline-aware
    /// branch without a real timeout.
    #[must_use]
    pub const fn with_deadline(mut self, deadline: Option<Timestamp>) -> Self {
        self.deadline = deadline;
        self
    }

    /// Install the payload-codec registry this context's writes encode through
    /// (issue #1243).
    ///
    /// `ActivityCompleted.output` is payload-bearing, so the inline commit in
    /// [`Self::run_transactional`] has to encode through the same registry the
    /// worker writes and replays with. `db`-gated alongside that commit and the
    /// field it sets.
    #[cfg(feature = "db")]
    #[must_use]
    pub(crate) fn with_payload_codecs(
        mut self,
        codecs: crate::payload_codec::PayloadCodecs,
    ) -> Self {
        self.payload_codecs = codecs;
        self
    }

    /// Attach the transactional state needed by [`Self::run_transactional`].
    ///
    /// Called by the worker after the `ActivityStarted` event is committed so
    /// the `activity_id` is stable.  Not available on test or local-activity
    /// contexts.
    #[cfg(feature = "db")]
    #[must_use]
    pub(crate) fn with_transactional_state(mut self, state: TransactionalState) -> Self {
        self.transactional_state = Some(state);
        self
    }

    /// Constructor for testing -- no heartbeat channel, default cancel token.
    ///
    /// This method allows you to instantiate an `ActivityContext` in isolation
    /// for unit testing activity handlers without needing to spin up the entire
    /// workflow engine. It does not attach a heartbeat flusher, so
    /// [`Self::heartbeat`] and [`Self::heartbeat_details`] return
    /// [`HarvestError::Config`].
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::context::ActivityContext;
    ///
    /// # async fn my_activity(ctx: ActivityContext) -> autumn_harvest::HarvestResult<()> { Ok(()) }
    ///
    /// # async fn test_run() {
    /// let ctx = ActivityContext::new_test();
    /// let result = my_activity(ctx).await;
    /// assert!(result.is_ok());
    /// # }
    /// ```
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn new_test() -> Self {
        let id = ActivityExecId::new();
        // Reuse the same id for the identity so `info().activity_id` and the
        // default idempotency key never disagree in an author's logs.
        let identity = ActivityIdentity {
            activity_id: id,
            ..ActivityIdentity::for_test()
        };
        Self::new(
            empty_shared_state(),
            None,
            tokio_util::sync::CancellationToken::new(),
            identity,
        )
        .with_idempotency_key(IdempotencyKey::from_activity_exec_id(id))
        .with_attempt(1)
        .with_max_attempts(1)
    }

    /// Like [`new_test`](Self::new_test) but on the **local** dispatch path, so
    /// a test can exercise the `is_local() == true` branch (issue #783).
    ///
    /// Only a constructor sets [`is_local`](Self::is_local), never a builder.
    /// Without this, downstream code cannot unit-test an activity that
    /// branches on it. An example is one that skips checkpointing because a
    /// local activity cannot heartbeat. Reports `task_id() == None`, as the
    /// real inline dispatch does.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn new_test_local() -> Self {
        let id = ActivityExecId::new();
        let identity = ActivityIdentity {
            activity_id: id,
            ..ActivityIdentity::for_test()
        };
        Self::new_local_activity(
            empty_shared_state(),
            tokio_util::sync::CancellationToken::new(),
            identity,
        )
        .with_idempotency_key(IdempotencyKey::from_activity_exec_id(id))
        .with_attempt(1)
        .with_max_attempts(1)
    }

    /// Like [`new_test`](Self::new_test) but wired to a heartbeat channel.
    ///
    /// A test can then exercise an activity that checkpoints with
    /// [`heartbeat`](Self::heartbeat). That is the durable-progress half of
    /// the deadline-aware pattern in `examples/activity_ctx_info.rs` (issue
    /// #783).
    ///
    /// Pair it with [`with_deadline`](Self::with_deadline) to drive
    /// [`time_remaining`](Self::time_remaining) /
    /// [`is_expiring_within`](Self::is_expiring_within) deterministically,
    /// without a worker or a database.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn new_test_with_heartbeat(
        heartbeat_tx: tokio::sync::mpsc::Sender<serde_json::Value>,
    ) -> Self {
        let id = ActivityExecId::new();
        let identity = ActivityIdentity {
            activity_id: id,
            ..ActivityIdentity::for_test()
        };
        Self::new(
            empty_shared_state(),
            Some(heartbeat_tx.into()),
            tokio_util::sync::CancellationToken::new(),
            identity,
        )
        .with_idempotency_key(IdempotencyKey::from_activity_exec_id(id))
        .with_attempt(1)
        .with_max_attempts(1)
    }

    /// Seeds the resume snapshot that a retry attempt would see (issue #783).
    ///
    /// A test can then drive the "resume from the last checkpoint" half of
    /// the deadline-aware pattern without a worker or a database.
    ///
    /// This is what the worker passes from `harvest_task_queue.heartbeat_details`
    /// on a retry; [`heartbeat_details`](Self::heartbeat_details) reads it back.
    /// It also seeds the auto-heartbeat re-send cell, as the worker does (issue
    /// #682). So a liveness ping keeps the resumed checkpoint.
    ///
    /// This does **not** attach a flusher: reading the value back still requires
    /// one, since a real retry attempt always has one. Build the context with
    /// [`new_test_with_heartbeat`](Self::new_test_with_heartbeat) — a bare
    /// [`new_test`](Self::new_test) context rejects every heartbeat call,
    /// including [`heartbeat_details`](Self::heartbeat_details).
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn with_heartbeat_details(self, details: Option<serde_json::Value>) -> Self {
        self.seed_heartbeat_details(details)
    }

    /// Like [`new_test`](Self::new_test) but with a caller-supplied identity, so
    /// two contexts can share one logical invocation's identity while differing
    /// in attempt number (issue #783).
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn new_test_with_identity(identity: ActivityIdentity) -> Self {
        let key = IdempotencyKey::from_activity_exec_id(identity.activity_id);
        Self::new(
            empty_shared_state(),
            None,
            tokio_util::sync::CancellationToken::new(),
            identity,
        )
        .with_idempotency_key(key)
        .with_attempt(1)
        .with_max_attempts(1)
    }

    /// Like [`new_test`](Self::new_test) but with registered state, so a test
    /// can run an activity that reads [`state`](Self::state) (issue #1973).
    ///
    /// Build `state` the way `HarvestBuilder::state` does: one boxed value per
    /// type, keyed by its `TypeId`.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn new_test_with_state(state: SharedState) -> Self {
        let id = ActivityExecId::new();
        let identity = ActivityIdentity {
            activity_id: id,
            ..ActivityIdentity::for_test()
        };
        Self::new(
            state,
            None,
            tokio_util::sync::CancellationToken::new(),
            identity,
        )
        .with_idempotency_key(IdempotencyKey::from_activity_exec_id(id))
        .with_attempt(1)
        .with_max_attempts(1)
    }

    /// Like [`new_test`](Self::new_test) but intentionally omits the
    /// idempotency key.  Used only in tests that verify the error path.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn new_for_idempotency_test_no_key() -> Self {
        Self::new(
            empty_shared_state(),
            None,
            tokio_util::sync::CancellationToken::new(),
            ActivityIdentity::for_test(),
        )
    }
}
