//! The `MetricsRecorder` sink and its no-op default.

use super::label_values::ActivityPauseAction;
use super::label_values::ActivityStatus;
use super::label_values::ClaimKind;
use super::label_values::DbOp;
use super::label_values::PersistPhase;
use super::label_values::SlotType;
use super::label_values::TunerDecision;
use super::label_values::WorkflowStatus;
use super::outcomes::ConnectorOutcome;
use super::outcomes::PoisonReason;
use super::outcomes::ResidentOutcome;
use super::outcomes::SessionAcquisitionOutcome;
use super::outcomes::WebhookOutcome;

/// Sink for the harvest engine's standard metrics.
///
/// Implementations fan these calls into an OpenTelemetry meter (or whatever
/// metrics backend the application uses). All methods have default no-op
/// bodies so implementers can opt in to only the metrics they care about.
pub trait MetricsRecorder: Send + Sync {
    /// A completion trigger was fired/evaluated (issue #517).
    ///
    /// `outcome` is one of: `"started"`, `"skipped"`, `"deduped"`,
    /// `"validation_failed"`, `"payload_too_large"`.
    fn record_completion_trigger_fired(&self, trigger_id: &str, outcome: &str) {
        let _ = (trigger_id, outcome);
    }

    /// A completion trigger's output guard skipped a fire (issue #810).
    ///
    /// `reason` is one of: `"condition_unmet"` (guard evaluated `false`) or
    /// `"condition_invalid"` (stored condition unparseable/over-cap —
    /// fail-closed skip). Emitted only when the resolved-skip fires row is
    /// freshly inserted; a redelivery of an already-resolved skip records
    /// `"deduped"` on [`Self::record_completion_trigger_fired`] instead.
    ///
    /// The reason `"terminal_states_invalid"` names stored terminal states
    /// that do not decode. No state can match, so the skip writes no fires
    /// row.
    fn record_completion_trigger_skipped(&self, trigger_id: &str, reason: &str) {
        let _ = (trigger_id, reason);
    }

    /// A new workflow start was blocked by an active admission gate (issue #377).
    ///
    /// `scope_kind` is one of: `"fleet"`, `"workflow_name"`, `"queue"`,
    /// `"shard_id"`, `"owner"`. `reason_hash` is the first 8 chars of a
    /// stable SHA-256 of the reason string for bounded cardinality.
    fn record_admission_blocked(&self, scope_kind: &str, reason_hash: &str) {
        let _ = (scope_kind, reason_hash);
    }

    /// The active gate count changed (useful for alerting on nonzero gates).
    fn record_admission_gates_active(&self, count: i64) {
        let _ = count;
    }

    /// A start producer that is exempt-by-design from the admission gate relayed
    /// a workflow start (issue #618).
    ///
    /// `producer` is the bounded label from
    /// [`crate::admission_gate::StartProducer::as_str`] (e.g. `"outbox"`).
    /// Making every intentional bypass observable is how an operator confirms
    /// nothing is silently slipping an active gate.
    fn record_admission_bypassed(&self, producer: &str) {
        let _ = producer;
    }

    /// The API rate limiter refused one request with `429` (issue #1827).
    ///
    /// `route_class` is `"mutating"` or `"read"`. `client_kind` is
    /// `"token"`, `"ip"`, `"unknown"` or `"overflow"`.
    fn record_api_rate_limited(&self, route_class: &str, client_kind: &str) {
        let _ = (route_class, client_kind);
    }

    /// The load-shed state of `queue` after one sample (issue #1794).
    ///
    /// `active` is `true` while the queue sheds new starts. The sampler calls
    /// this for every configured queue on every successful sample.
    fn record_load_shed_active(&self, queue: &str, active: bool) {
        let _ = (queue, active);
    }

    /// Load shedding rejected one new start on `queue` (issue #1794).
    fn record_load_shed_rejected(&self, queue: &str) {
        let _ = queue;
    }

    /// The ramp guard aborted the build ramp of `queue` (issue #1814).
    ///
    /// Maps to [`METRIC_BUILD_RAMP_ABORTED`](super::METRIC_BUILD_RAMP_ABORTED). `reason` is
    /// `ramp_guard::RampAbortReason::as_str`.
    fn record_build_ramp_aborted(&self, queue: &str, reason: &str) {
        let _ = (queue, reason);
    }

    /// A fresh workflow start was rejected because its resolved per-tenant
    /// quota key is at or over a declared cap (issue #946). An LLM budget
    /// also calls it for each refused LLM step (issue #1997).
    ///
    /// `workflow` is the workflow type name; `resource` is the bounded
    /// [`crate::quota::QuotaResource::as_str`] value naming the exhausted
    /// cap. The resolved tenant key is intentionally not passed here — see
    /// [`METRIC_QUOTA_REJECTED`](super::METRIC_QUOTA_REJECTED) for why.
    fn record_quota_rejected(&self, workflow: &str, resource: &str) {
        let _ = (workflow, resource);
    }

    /// The lazy payload-codec re-encryption sweep (issue #948) rewrote `count`
    /// `harvest_events` rows on `shard` onto the active key.
    ///
    /// `shard` is the shard id rendered as a string — a bounded label, one
    /// series per shard. The key id is intentionally not passed here; see
    /// [`METRIC_CODEC_REENCRYPTED`](super::METRIC_CODEC_REENCRYPTED) for why.
    ///
    /// Additive with a no-op default: implementing it is optional and no
    /// existing implementor breaks.
    fn record_codec_reencrypted(&self, shard: &str, count: u64) {
        let _ = (shard, count);
    }

    /// A workflow task entered the executor on a worker.
    fn record_workflow_started(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A workflow execution reached a terminal state with unfinished update/signal handlers (issue #536).
    fn record_workflow_unfinished_handlers(&self, workflow_name: &str, kind: &str, count: u64) {
        let _ = (workflow_name, kind, count);
    }

    /// A workflow task finished an executor cycle.
    ///
    /// `duration_secs` is the wall-clock time the handler spent running.
    /// `Suspended` runs are reported here too so operators can see executor
    /// churn.
    fn record_workflow_completed(
        &self,
        workflow_name: &str,
        queue: &str,
        duration_secs: f64,
        status: WorkflowStatus,
    ) {
        let _ = (workflow_name, queue, duration_secs, status);
    }

    /// A workflow reached a terminal state with this durable history size.
    fn record_workflow_history_size(&self, workflow_name: &str, event_count: u64) {
        let _ = (workflow_name, event_count);
    }

    /// A workflow execution reached a terminal state.
    ///
    /// Fires **exactly once** per execution at the terminal-state transition.
    /// Unlike [`record_workflow_completed`](Self::record_workflow_completed),
    /// this counter never fires for suspended executor cycles — a workflow
    /// that suspends N times and then completes produces exactly one
    /// `Completed` increment.
    ///
    /// `outcome` must be one of the six terminal variants of [`WorkflowStatus`]:
    /// `Completed`, `Failed`, `Cancelled`, `TimedOut`, `Terminated`, or
    /// `ContinuedAsNew`. Callers must **never** pass `Suspended`.
    ///
    /// Maps to the counter [`METRIC_WORKFLOW_TERMINAL`](super::METRIC_WORKFLOW_TERMINAL) with labels
    /// `workflow`, `queue`, and `outcome`.
    /// Per ADR-0001 §7, `execution.id` must never be a label here.
    fn record_workflow_terminal(&self, workflow_name: &str, queue: &str, outcome: WorkflowStatus) {
        let _ = (workflow_name, queue, outcome);
    }

    /// [`record_workflow_terminal`](Self::record_workflow_terminal) with the
    /// build of the worker that ran the task (issue #1814).
    ///
    /// `build_id` is a value from [`build_id_label`](super::build_id_label). The default drops it, so
    /// an existing recorder stays correct with no change.
    fn record_workflow_terminal_for_build(
        &self,
        workflow_name: &str,
        queue: &str,
        build_id: &str,
        outcome: WorkflowStatus,
    ) {
        let _ = build_id;
        self.record_workflow_terminal(workflow_name, queue, outcome);
    }

    /// [`record_workflow_completed`](Self::record_workflow_completed) with the
    /// build of the worker that ran the task (issue #1814).
    ///
    /// The default drops `build_id`.
    fn record_workflow_completed_for_build(
        &self,
        workflow_name: &str,
        queue: &str,
        build_id: &str,
        duration_secs: f64,
        status: WorkflowStatus,
    ) {
        let _ = build_id;
        self.record_workflow_completed(workflow_name, queue, duration_secs, status);
    }

    /// A workflow execution rotated using continue-as-new.
    fn record_workflow_continue_as_new(&self, workflow_name: &str) {
        let _ = workflow_name;
    }

    /// A workflow replay non-determinism (divergence) failure was detected.
    fn record_workflow_non_determinism(&self, workflow_name: &str, build_id: &str) {
        let _ = (workflow_name, build_id);
    }

    /// An execution entered (or re-entered) the non-terminal
    /// replay-non-determinism blocked state (issue #603).
    ///
    /// Emitted once per blocked dispatch attempt — never on the terminal
    /// failure path, which a blocked execution deliberately does not take.
    /// Maps to [`METRIC_WORKFLOW_ND_BLOCKED`](super::METRIC_WORKFLOW_ND_BLOCKED).
    /// Per ADR-0001 §7, `execution.id` must never be a label here.
    fn record_workflow_nondeterministic_block(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// [`record_workflow_nondeterministic_block`](Self::record_workflow_nondeterministic_block)
    /// with the build of the worker that hit the divergence (issue #1814).
    ///
    /// The default drops `build_id`.
    fn record_workflow_nondeterministic_block_for_build(
        &self,
        workflow_name: &str,
        queue: &str,
        build_id: &str,
    ) {
        let _ = build_id;
        self.record_workflow_nondeterministic_block(workflow_name, queue);
    }

    /// An activity handler panicked (unwound) and the engine contained the
    /// panic as a retryable typed `HandlerPanic` failure (issue #782).
    ///
    /// Emitted once per panicking attempt. Maps to [`METRIC_ACTIVITY_PANIC`](super::METRIC_ACTIVITY_PANIC).
    /// Per ADR-0001 §7, `execution.id` must never be a label here.
    fn record_activity_panic(&self, activity_name: &str, queue: &str) {
        let _ = (activity_name, queue);
    }

    /// A workflow handler panicked (unwound), and the engine contained the
    /// panic (issue #782).
    ///
    /// The containment is a non-terminal re-dispatch. Once the panic budget is
    /// exhausted, it is a terminal typed `HandlerPanic` failure.
    ///
    /// Emitted on every panic entry — each retry and the final terminal failure.
    /// Maps to [`METRIC_WORKFLOW_PANIC`](super::METRIC_WORKFLOW_PANIC). Per ADR-0001 §7, `execution.id` must
    /// never be a label here.
    fn record_workflow_panic(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// Gauge snapshot: `count` in-flight executions for `workflow_name` whose
    /// durable event count exceeds the configured soft continue-as-new
    /// threshold (issue #493).
    ///
    /// Callers emit one call per distinct workflow name per sampler tick so
    /// the gauge resets cleanly when oversized executions drain. Emit a `count`
    /// of `0` for known workflow names once the oversized count drops to zero.
    /// The gauge then falls back to zero and does not go stale.
    ///
    /// Maps to [`METRIC_WORKFLOW_HISTORY_OVERSIZED`](super::METRIC_WORKFLOW_HISTORY_OVERSIZED).
    /// Per ADR-0001 §7, `execution.id` must never be a label here.
    fn record_workflow_history_oversized(&self, workflow_name: &str, count: u64) {
        let _ = (workflow_name, count);
    }

    /// The current count of active workflow executions of type `workflow` in
    /// lifecycle `state` (issue #770).
    ///
    /// `state` is always one of the two bounded values `"running"` /
    /// `"paused"`. Callers emit one call per distinct `(workflow, state)` pair
    /// per sampler tick. They emit a `count` of `0` for pairs that were present
    /// last tick but have since drained. So the gauge resets cleanly and does
    /// not go stale.
    ///
    /// Maps to [`METRIC_WORKFLOW_ACTIVE`](super::METRIC_WORKFLOW_ACTIVE). Per ADR-0001 §7, `execution.id` must
    /// never be a label here.
    fn record_workflow_active(&self, workflow: &str, state: &str, count: u64) {
        let _ = (workflow, state, count);
    }

    /// An activity invocation finished.
    fn record_activity_completed(
        &self,
        activity_name: &str,
        queue: &str,
        duration_secs: f64,
        status: ActivityStatus,
    ) {
        let _ = (activity_name, queue, duration_secs, status);
    }

    /// Variant of [`record_activity_completed`](Self::record_activity_completed)
    /// that also carries an `error.type` attribute for failed records.
    ///
    /// Per ADR-0001 §7, `error.type` must remain a low-cardinality attribute on
    /// the `harvest.activity.duration` histogram. Operators then slice failure
    /// rates by error class without parsing message strings.
    ///
    /// The default body delegates to `record_activity_completed`, dropping the
    /// `error_type` — existing implementations stay correct without changes.
    /// Backends that want the slicing should override this method instead.
    fn record_activity_completed_with_error_type(
        &self,
        activity_name: &str,
        queue: &str,
        duration_secs: f64,
        status: ActivityStatus,
        error_type: Option<&str>,
    ) {
        let _ = error_type;
        self.record_activity_completed(activity_name, queue, duration_secs, status);
    }

    /// An activity invocation failed (per-attempt failure record).
    ///
    /// Maps to the counter `harvest.activity.failed` with attributes:
    /// - `activity.type`: the registered activity name
    /// - `workflow.type`: the owning workflow name (empty string when unknown)
    /// - `error.type`: low-cardinality error class (e.g. `"InvalidInput"`)
    /// - `non_retryable`: whether the failure skipped remaining retries
    ///
    /// Per ADR-0001 §7: `execution.id` and `activity.id` are span-only and
    /// must never appear as metric attributes. Callers are responsible for
    /// keeping `error_type` low-cardinality.
    fn record_activity_failed(
        &self,
        activity_name: &str,
        workflow_type: &str,
        error_type: &str,
        non_retryable: bool,
    ) {
        let _ = (activity_name, workflow_type, error_type, non_retryable);
    }

    /// An activity attempt completed (success or failure).
    ///
    /// Increments [`METRIC_ACTIVITY_ATTEMPTS`](super::METRIC_ACTIVITY_ATTEMPTS) with label `outcome` set to
    /// `ActivityStatus::as_str()` (`"completed"` or `"failed"`). Fires **once per
    /// attempt for both outcomes**, keeping the counter in lockstep with the
    /// `harvest.activity.duration` histogram count.
    ///
    /// This is the primary signal for activity success-rate SLOs: compute
    /// `rate(harvest_activity_attempts_total{outcome="completed"}[5m]) /
    ///  rate(harvest_activity_attempts_total[5m])` within a single metric family.
    ///
    /// Per ADR-0001 §7, `execution.id` and `activity.id` are **span-only** and
    /// must never appear as metric attributes; the method signature enforces this
    /// by construction.
    fn record_activity_attempt(&self, activity_name: &str, queue: &str, outcome: ActivityStatus) {
        let _ = (activity_name, queue, outcome);
    }

    /// [`record_activity_attempt`](Self::record_activity_attempt) with the
    /// build of the worker that ran the attempt (issue #1814).
    ///
    /// The default drops `build_id`.
    fn record_activity_attempt_for_build(
        &self,
        activity_name: &str,
        queue: &str,
        build_id: &str,
        outcome: ActivityStatus,
    ) {
        let _ = build_id;
        self.record_activity_attempt(activity_name, queue, outcome);
    }

    /// [`record_activity_completed_with_error_type`](Self::record_activity_completed_with_error_type)
    /// with the build of the worker that ran the attempt (issue #1814).
    ///
    /// The default drops `build_id`.
    fn record_activity_completed_for_build(
        &self,
        activity_name: &str,
        queue: &str,
        build_id: &str,
        duration_secs: f64,
        status: ActivityStatus,
        error_type: Option<&str>,
    ) {
        let _ = build_id;
        self.record_activity_completed_with_error_type(
            activity_name,
            queue,
            duration_secs,
            status,
            error_type,
        );
    }

    /// A retry was scheduled for an activity (one per retry actually enqueued).
    ///
    /// Increments [`METRIC_ACTIVITY_RETRIES`](super::METRIC_ACTIVITY_RETRIES) with labels `activity` and `queue`.
    /// Fires only when a retry is durably enqueued, after the
    /// `schedule_to_close` deadline check passes. So the count is the
    /// authoritative "retries scheduled" signal for retry-storm detection.
    ///
    /// Per ADR-0001 §7, `execution.id` and `activity.id` are **span-only** and
    /// must never appear as metric attributes.
    fn record_activity_retried(&self, activity_name: &str, queue: &str) {
        let _ = (activity_name, queue);
    }

    /// A durable timer was persisted.
    fn record_timer_started(&self, duration_secs: f64) {
        let _ = duration_secs;
    }

    /// A periodic snapshot of queued pending task count.
    ///
    /// `depth` is at most [`QUEUE_DEPTH_CAP`](super::QUEUE_DEPTH_CAP) (issue #2356).
    fn record_queue_depth(&self, queue_name: &str, depth: u64) {
        let _ = (queue_name, depth);
    }

    /// A task was dispatched from the named queue (issue #515).
    ///
    /// Recorded once per `dispatch_task` call. Lets operators confirm the live
    /// per-queue dispatch split matches `WorkerConfig::queue_weights`.
    /// Maps to the counter [`METRIC_QUEUE_DISPATCHED`](super::METRIC_QUEUE_DISPATCHED).
    fn record_task_dispatched(&self, queue_name: &str) {
        let _ = queue_name;
    }

    /// Wall-clock seconds a task waited between becoming eligible
    /// (`scheduled_at`) and being claimed by a worker (`started_at`).
    ///
    /// Recorded at claim time. Only `queue_name` is used as a label;
    /// `execution.id` / `activity.id` are span-only per ADR-0001 §7.
    fn record_schedule_to_start(&self, queue_name: &str, wait_secs: f64) {
        let _ = (queue_name, wait_secs);
    }

    /// Age in seconds of the oldest currently-unclaimed eligible task in a
    /// queue. Sampled alongside `record_queue_depth`. Reports `0` when the
    /// queue is drained so stale gauge values do not linger.
    fn record_queue_oldest_pending_age(&self, queue_name: &str, age_secs: f64) {
        let _ = (queue_name, age_secs);
    }

    /// One background control-loop iteration completed (issue #797).
    ///
    /// Maps to the counter [`METRIC_SCANNER_TICK`](super::METRIC_SCANNER_TICK), labeled `scanner` (=
    /// [`METRIC_LABEL_SCANNER`](super::METRIC_LABEL_SCANNER)) and `shard` (= [`METRIC_LABEL_SHARD`](super::METRIC_LABEL_SHARD)).
    /// `scanner` is always
    /// [`Scanner::as_str`](crate::scanner_health::Scanner::as_str), so the
    /// label's cardinality is bounded by construction.
    ///
    /// `shard` is what stops one healthy sibling from **masking** a wedged
    /// one. A multi-shard worker spawns a `timeout`, `poison_pill`, and
    /// `pause_auto_resume` loop *per assigned shard*. Without a per-shard
    /// dimension they would all increment one series. The ticks of a healthy
    /// shard would keep `rate(...) > 0` while the loop of another shard was
    /// dead, and the paging alert would never fire. Use
    /// [`SCANNER_SHARD_LABEL_NONE`](super::SCANNER_SHARD_LABEL_NONE) for the process-wide loops (`retention`,
    /// `schedule`) and single-shard deployments, so the label set is uniform
    /// across the series family. Cardinality stays bounded: shard count is
    /// operator-configured and small, matching the existing `shard`-labeled
    /// metrics (`harvest.dlq.entries`, `harvest.shard.stranded_pending`).
    ///
    /// Called **unconditionally at the end of every iteration**, including
    /// no-work iterations — that is what makes a flat-lined counter mean
    /// "wedged" rather than merely "idle". Prefer the
    /// [`record_scanner_tick`](crate::scanner_health::record_scanner_tick)
    /// choke point over a direct call. It also bumps the in-process liveness
    /// registry that backs the `scanner_liveness` preflight check. So the
    /// counter and the timestamp cannot drift apart.
    ///
    /// Additive with a no-op default: implementing it is optional and no
    /// existing implementor breaks.
    fn record_scanner_tick(&self, scanner: &str, shard: &str) {
        let _ = (scanner, shard);
    }

    /// A per-shard scanner tick ended in `role` (issue #1795).
    ///
    /// See [`METRIC_SCANNER_PASS`](super::METRIC_SCANNER_PASS) for the role values. All labels are
    /// bounded. Additive with a no-op default.
    fn record_scanner_pass(&self, scanner: &str, shard: &str, role: &str) {
        let _ = (scanner, shard, role);
    }

    /// A decision commit failed its owner fence on `shard` (issue #2251).
    ///
    /// See [`METRIC_DECISION_OWNER_FENCED`](super::METRIC_DECISION_OWNER_FENCED). Additive with a no-op default.
    fn record_decision_owner_fenced(&self, shard: &str) {
        let _ = shard;
    }

    /// A foreign write woke the owner on `shard` (issue #2253). `kind` is
    /// `wake` or `evict`.
    ///
    /// See [`METRIC_DECISION_OWNER_WOKEN`](super::METRIC_DECISION_OWNER_WOKEN). Additive with a no-op default.
    fn record_decision_owner_woken(&self, shard: &str, kind: &str) {
        let _ = (shard, kind);
    }

    /// A background control loop registered itself, before its first
    /// iteration (issue #797).
    ///
    /// Initializes the [`METRIC_SCANNER_TICK`](super::METRIC_SCANNER_TICK) series of that scanner **at
    /// zero**, with no separate metric. Implementations should increment the
    /// tick counter by `0`, with the same `scanner` and `shard` labels that
    /// [`record_scanner_tick`](Self::record_scanner_tick) uses. The
    /// initialized series is then the one the ticks go on to increment.
    ///
    /// Without this, a loop that panics or hangs during its *first* iteration
    /// never reaches [`record_scanner_tick`](Self::record_scanner_tick), so the
    /// process exports no series for it at all. `rate(...) == 0` only evaluates
    /// series that exist. The shipped alert deliberately does not use
    /// `absent()`, because an API-only replica legitimately exports nothing. So
    /// that startup wedge would page *never*, the worst failure mode for a
    /// liveness signal. Registration happens before the first iteration, which
    /// is exactly when the process knows the loop is supposed to be running.
    ///
    /// A process that runs no control loops still exports nothing, so the
    /// API-only-replica case that rules out `absent()` is unchanged.
    ///
    /// Additive with a no-op default: implementing it is optional and no
    /// existing implementor breaks.
    fn record_scanner_registered(&self, scanner: &str, shard: &str) {
        let _ = (scanner, shard);
    }

    /// A pool acquire hit its bound (issue #1788).
    ///
    /// `site` is `claim` or `heartbeat_flush`. Additive with a no-op default.
    fn record_db_pool_acquire_timeout(&self, site: &str) {
        let _ = site;
    }

    /// A claim on `shard` got no claim slot, so it sent no claim statement.
    ///
    /// Additive with a no-op default.
    fn record_db_claim_slot_miss(&self, shard: u16) {
        let _ = shard;
    }

    /// Postgres aborted a transaction and the engine runs it again
    /// (issue #1822).
    ///
    /// `site` is `persist`, `workflow_task`, `claim` or `scanner`. `reason`
    /// is `deadlock` or `serialization_failure`. Additive with a no-op default.
    fn record_db_transaction_retry(&self, site: &str, reason: &str) {
        let _ = (site, reason);
    }

    /// A transaction still hit a conflict abort after its last retry
    /// (issue #1822).
    ///
    /// Labels as [`Self::record_db_transaction_retry`]. Additive with a no-op
    /// default.
    fn record_db_transaction_retry_exhausted(&self, site: &str, reason: &str) {
        let _ = (site, reason);
    }

    /// An activity heartbeat flush failed (issue #1788).
    ///
    /// `reason` is `acquire_timeout`, `acquire_error` or `write_error`.
    /// Additive with a no-op default.
    fn record_heartbeat_flush_failed(&self, reason: &str) {
        let _ = reason;
    }

    /// Results of one retention-janitor tick on a shard.
    fn record_retention_tick(
        &self,
        shard: u16,
        candidate_count: u64,
        deleted_count: u64,
        duration_secs: f64,
    ) {
        let _ = (shard, candidate_count, deleted_count, duration_secs);
    }

    /// Number of history rows the retention janitor deleted for a specific
    /// workflow type in one tick (issue #737).
    ///
    /// Maps to the counter [`METRIC_RETENTION_DELETED`](super::METRIC_RETENTION_DELETED), labeled with the
    /// low-cardinality `workflow` registry key so operators can confirm
    /// per-type deletion. Emitted for real deletes only (never dry-run).
    /// `sum(harvest.retention.deleted)` over the label equals the aggregate
    /// **workflow-history** deletion count for the tick. It *excludes* orphaned
    /// `harvest_completion_deliveries` reclaims (issue #921). Those rows have
    /// no owning execution, so they have no workflow name to attribute. So the
    /// sum can read below the total `deleted_count` of the tick.
    fn record_retention_deleted(&self, workflow: &str, count: u64) {
        let _ = (workflow, count);
    }

    /// Number of execution summaries the summary-retention GC pass deleted for
    /// a specific workflow type in one tick (issue #752).
    ///
    /// Maps to the counter [`METRIC_SUMMARY_DELETED`](super::METRIC_SUMMARY_DELETED), labeled with the
    /// low-cardinality `workflow` registry key. A distinct member of the
    /// retention metric family from [`Self::record_retention_deleted`] (which
    /// counts history-row deletions), so operators can observe the two tiers
    /// independently. Emitted for real deletes only (never dry-run).
    fn record_summary_deleted(&self, workflow: &str, count: u64) {
        let _ = (workflow, count);
    }

    /// Number of inert per-tenant rate-limit buckets the idle-bucket GC pass
    /// collected on one shard in one tick, per key family (issue #1127).
    ///
    /// Maps to the counter [`METRIC_RATE_LIMIT_BUCKETS_DELETED`](super::METRIC_RATE_LIMIT_BUCKETS_DELETED), labeled with
    /// the bounded `family` (`dyn-rate` / `start-throttle`) and never with the
    /// unbounded bucket key. Emitted for real deletes only (never dry-run).
    fn record_rate_limit_buckets_deleted(&self, family: &str, count: u64) {
        let _ = (family, count);
    }

    /// Number of terminal task rows the terminal-task janitor deleted on one
    /// shard in one tick, per task state (issue #1811).
    ///
    /// Maps to [`METRIC_TERMINAL_TASKS_DELETED`](super::METRIC_TERMINAL_TASKS_DELETED). Real deletes only.
    fn record_terminal_tasks_deleted(&self, state: &str, count: u64) {
        let _ = (state, count);
    }

    /// Number of orphaned payload blobs one sweep tick handled, per outcome
    /// (issue #2123).
    ///
    /// Maps to [`METRIC_PAYLOAD_ORPHANS`](super::METRIC_PAYLOAD_ORPHANS). `outcome` is `found`, `deleted` or
    /// `failed`. Real deletes only: a dry run records nothing.
    fn record_payload_orphans(&self, store_id: &str, outcome: &str, count: u64) {
        let _ = (store_id, outcome, count);
    }

    /// Current number of RUNNING tasks for a concurrency group key.
    ///
    /// Emitted by the concurrency sampler on every sample interval. The value
    /// is a gauge — operators should alert when it approaches `max_concurrent`.
    fn record_concurrency_key_in_flight(&self, key: &str, in_flight: u64) {
        let _ = (key, in_flight);
    }

    /// Number of PENDING tasks for a key that are being held back because the
    /// cap is currently saturated (`in_flight >= max_concurrent`).
    ///
    /// Emitted alongside each `record_concurrency_key_in_flight` call when
    /// there are deferred tasks waiting for a slot. Operators should monitor
    /// this alongside queue depth to detect saturation-induced backlog.
    fn record_concurrency_key_deferred(&self, key: &str, deferred: u64) {
        let _ = (key, deferred);
    }

    /// A running execution was superseded by a newer admission for the same
    /// concurrency key under `ConcurrencyOnConflict::CancelRunning` (issue #811).
    ///
    /// Maps to the counter [`METRIC_CONCURRENCY_SUPERSEDED`](super::METRIC_CONCURRENCY_SUPERSEDED). Called once per
    /// superseded run. The concurrency key is deliberately not a label
    /// (ADR-0001 §7 cardinality rule).
    fn record_concurrency_superseded(&self, workflow: &str) {
        let _ = workflow;
    }

    /// A latest-wins supersede pass left `gap` runs over the declared limit of
    /// the key (issue #1197, item 2).
    ///
    /// The runs were all protected in-flight (nested) admissions that the pass
    /// may never shed.
    ///
    /// Maps to the counter [`METRIC_CONCURRENCY_RESIDUAL_OVER_LIMIT`](super::METRIC_CONCURRENCY_RESIDUAL_OVER_LIMIT). The key
    /// is transiently over its limit and self-heals on the next ordinary
    /// admission. This counter is the alertable signal for operators who want
    /// to know when that happens. Additive with a no-op default: implementing
    /// it is optional and no existing implementor breaks.
    fn record_concurrency_residual_over_limit(&self, workflow: &str, gap: u64) {
        let _ = (workflow, gap);
    }

    /// A `cancel_running` admission's quota credit assumed `gap` runs would
    /// be shed, and the real supersede pass skipped them instead (issue
    /// #1228 review, P2).
    ///
    /// Maps to the counter [`METRIC_QUOTA_SUPERSEDE_CREDIT_NOT_SHED`](super::METRIC_QUOTA_SUPERSEDE_CREDIT_NOT_SHED).
    /// Unlike [`Self::record_concurrency_residual_over_limit`], the key
    /// here is not merely transient. The admission that spent this credit
    /// is already committed. So the key is genuinely over its declared cap
    /// until an operator intervenes or the corrupt candidate is fixed.
    /// Additive with a no-op default: implementing it is optional and no
    /// existing implementor breaks.
    fn record_quota_supersede_credit_not_shed(&self, workflow: &str, gap: u64) {
        let _ = (workflow, gap);
    }

    /// Record the current available tokens for a rate limit bucket key.
    ///
    /// Maps to the gauge `harvest.rate_limit.tokens_available{key}`.
    fn record_rate_limit_tokens_available(&self, key: &str, tokens: f64) {
        let _ = (key, tokens);
    }

    /// Record the refill rate (tokens per second) for a rate limit bucket key.
    ///
    /// Maps to the gauge `harvest.rate_limit.refill_rate{key}`.
    fn record_rate_limit_refill_rate(&self, key: &str, refill_rate: f64) {
        let _ = (key, refill_rate);
    }

    /// Record that a task claim/dispatch was throttled/skipped due to rate
    /// limiting.
    ///
    /// Maps to the counter `harvest.rate_limit.throttled{activity}`.
    ///
    /// **Cardinality (ADR-0001 §7):** the `activity` argument MUST be a bounded
    /// value (the registered activity name). It is a metric label, so a caller
    /// must never pass the raw rate-limit bucket key. A dynamic per-key key
    /// (`dyn-rate:{expr}:{tenant}`, issue #699) embeds unbounded tenant input
    /// and would explode label cardinality.
    fn record_rate_limit_throttled(&self, activity: &str) {
        let _ = activity;
    }

    /// Record the tokens left in the retry budget of one activity type
    /// (issue #1793).
    ///
    /// Maps to the gauge `harvest.retry.budget.available{activity}`. The
    /// `activity` argument is the registered activity name.
    fn record_retry_budget_available(&self, activity: &str, tokens: f64) {
        let _ = (activity, tokens);
    }

    /// Record one retry that the retry budget deferred (issue #1793).
    ///
    /// Maps to the counter `harvest.retry.budget.exhausted{activity}`. The
    /// `activity` argument is the registered activity name.
    fn record_retry_budget_exhausted(&self, activity: &str) {
        let _ = activity;
    }

    /// Record the adaptive concurrency limit state of one activity type
    /// (issue #1836). The registry calls it only when the state changes.
    ///
    /// Maps to three gauges, each labeled by `activity`:
    /// `harvest.activity.concurrency_limit`,
    /// `harvest.activity.concurrency_in_flight` and
    /// `harvest.activity.latency_baseline_seconds`. A `baseline` of `None`
    /// means no estimate yet. The baseline gauge then keeps its last value.
    fn record_activity_concurrency_limit(
        &self,
        activity: &str,
        state: &crate::adaptive_limit::LimitSnapshot,
    ) {
        let _ = (activity, state);
    }

    /// Record one claimed attempt that the adaptive limit deferred (issue
    /// #1836).
    ///
    /// Maps to the counter `harvest.activity.concurrency_deferred{activity}`.
    /// The `activity` argument is the registered activity name.
    fn record_activity_concurrency_deferred(&self, activity: &str) {
        let _ = activity;
    }

    /// Current number of entries in the dead-letter queue on one shard.
    ///
    /// Emitted by a periodic background sampler on the same cadence as
    /// [`record_queue_depth`](Self::record_queue_depth). `shard` is the
    /// `ShardId` as a `u16`; single-shard deployments always emit `shard = 0`.
    ///
    /// Maps to the gauge `harvest_dlq_entries{shard}`.
    fn record_dlq_entries(&self, shard: u16, depth: u64) {
        let _ = (shard, depth);
    }

    /// Cumulative hints the dispatch background publisher has dropped because
    /// its bounded queue was full (issue #1429).
    ///
    /// Emitted by a periodic in-process sampler, no label. Maps to the gauge
    /// `harvest_dispatch_dropped_hints`. Not incremental: each call carries
    /// the running total from [`crate::dispatch::dropped_hints`].
    fn record_dispatch_dropped_hints(&self, total: u64) {
        let _ = total;
    }

    /// The estimated heap bytes that the workflow cache holds.
    ///
    /// Emitted by the worker slot sampler, no label. Maps to the gauge
    /// `harvest_workflow_cache_bytes`. Each call carries the current total.
    fn record_workflow_cache_bytes(&self, bytes: u64) {
        let _ = bytes;
    }

    /// The TLS key exchanges of this process, per class (issue #2920).
    ///
    /// Emitted by a periodic in-process sampler. Maps to the counter
    /// `harvest_tls_key_exchange_total{class}`. Not incremental: each call
    /// carries the running totals of `pq_tls::kx_stats`.
    fn record_tls_key_exchanges(&self, post_quantum: u64, classical: u64, refused: u64) {
        let _ = (post_quantum, classical, refused);
    }

    /// Cumulative notifications this process has lost to an error
    /// (issue #1796).
    ///
    /// Emitted by a periodic in-process sampler, no label. Maps to the gauge
    /// `harvest_notify_send_failures`. Not incremental: each call carries the
    /// running total from `crate::notify::send_failures`.
    fn record_notify_send_failures(&self, total: u64) {
        let _ = total;
    }

    /// The largest Postgres notification queue usage that a live notify
    /// sender read last, from `0.0` to `1.0` (issue #1796).
    ///
    /// Emitted by a periodic in-process sampler, no label. Maps to the gauge
    /// `harvest_notify_queue_usage`. The sampler skips the call until a
    /// sender has read the queue usage. It reports `0.0` after the last live
    /// sender stops.
    fn record_notify_queue_usage(&self, ratio: f64) {
        let _ = ratio;
    }

    /// Whether an operator queue pause currently holds a task queue (issue
    /// #619).
    ///
    /// `paused` is `true` while the hold is in effect. It is `false` for one
    /// cycle after the release, so the series drops and does not go stale.
    ///
    /// Emitted by a periodic background sampler on the worker's poll cadence.
    /// Maps to the gauge `harvest_queue_paused{queue}`.
    fn record_queue_paused(&self, queue: &str, paused: bool) {
        let _ = (queue, paused);
    }

    /// Whether a cost signal holds the deferrable activity types of this
    /// worker (autumn#1720). `held = true` while the signal is high.
    ///
    /// A [`crate::cost_hold::CostHold`] calls it at the first claim and at
    /// each change. Maps to the gauge `harvest_cost_hold`.
    fn record_cost_hold(&self, held: bool) {
        let _ = held;
    }

    /// A worker with an empty `build_id` serves a queue that has a build
    /// policy (issue #1805). Emitted once at registration, value `1`.
    /// The series is never cleared while the worker runs.
    ///
    /// Maps to the gauge `harvest_worker_empty_build_policy{queue}`.
    fn record_worker_empty_build_policy(&self, queue: &str) {
        let _ = queue;
    }

    /// An operator paused or resumed dispatch for a whole activity type
    /// (issue #807).
    ///
    /// Emitted from the pause/resume write path, **gated on a genuine state
    /// change** (`newly_paused` / `newly_resumed`). So an idempotent retry
    /// after a lost response does not read as a second hold.
    /// [`record_workflow_paused`](Self::record_workflow_paused) uses the same
    /// gate (issue #383).
    ///
    /// **Cardinality (ADR-0001 §7):** `activity_name` MUST be the validated,
    /// canonicalised registered activity name (bounded); `action` is bounded to
    /// two values by [`ActivityPauseAction`]. `execution.id` is never a label.
    ///
    /// Maps to the counter `harvest_activity_pause_actions_total{activity, action}`.
    fn record_activity_pause_action(&self, activity_name: &str, action: ActivityPauseAction) {
        let _ = (activity_name, action);
    }

    /// Periodic snapshot of a worker's dispatch-slot occupancy for one slot
    /// type (issue #531).
    ///
    /// Emitted in-process by the worker's slot sampler against the two dispatch
    /// `Semaphore`s. `in_use` and `available` are read from a single
    /// `available_permits()` observation, so the invariant
    /// `in_use + available == configured_max` holds for that slot type.
    ///
    /// Maps to the gauges
    /// `harvest_worker_slots_in_use{slot_type}` /
    /// `harvest_worker_slots_available{slot_type}`.
    fn record_worker_slots(&self, slot_type: SlotType, in_use: u64, available: u64) {
        let _ = (slot_type, in_use, available);
    }

    /// A periodic snapshot of one shard pool (issue #1815).
    ///
    /// Maps to the gauges `harvest_db_pool_in_use{shard}` and
    /// `harvest_db_pool_idle{shard}`.
    fn record_db_pool(&self, shard: u16, in_use: u64, idle: u64) {
        let _ = (shard, in_use, idle);
    }

    /// The wait for one pooled connection (issue #1815).
    ///
    /// Maps to the histogram `harvest_db_pool_wait_duration{shard}`.
    fn record_db_pool_wait(&self, shard: u16, seconds: f64) {
        let _ = (shard, seconds);
    }

    /// The duration of one database operation (issue #1815).
    ///
    /// Maps to the histogram `harvest_db_query_duration{op, shard}`. The
    /// shard keeps a slow shard of a multi-shard worker visible.
    fn record_db_query_duration(&self, op: DbOp, shard: u16, seconds: f64) {
        let _ = (op, shard, seconds);
    }

    /// The duration of one claim and the kind that it returned (issue
    /// #2248).
    ///
    /// Maps to the histogram `harvest_db_query_duration{op="claim", kind,
    /// shard}`. The default records a plain `claim` sample through
    /// [`Self::record_db_query_duration`], so a recorder that predates the
    /// kind still sees every claim.
    fn record_claim_duration(&self, kind: ClaimKind, shard: u16, seconds: f64) {
        let _ = kind;
        self.record_db_query_duration(DbOp::Claim, shard, seconds);
    }

    /// The duration of one owner take and the kind that it returned (issue
    /// #2255).
    ///
    /// An owner decider takes a known workflow task by its execution id. A
    /// take reads no queue head, so it is not a claim. Maps to the histogram
    /// `harvest_db_query_duration{op="take", kind, shard}`. The kind is
    /// `workflow`, `empty` or `error`. The default records nothing, so the
    /// claim count of an older recorder does not change.
    fn record_owner_take_duration(&self, kind: ClaimKind, shard: u16, seconds: f64) {
        let _ = (kind, shard, seconds);
    }

    /// The duration of one phase of a decision persist (issue #2248).
    ///
    /// Maps to the histogram `harvest_db_persist_phase_duration{phase,
    /// shard}`. Each decision persist records every phase once.
    fn record_persist_phase(&self, phase: PersistPhase, shard: u16, seconds: f64) {
        let _ = (phase, shard, seconds);
    }

    /// The claim loops on this worker that claim from `queue` (issue #1815).
    ///
    /// Maps to the gauge `harvest_worker_pollers{queue}`.
    fn record_worker_pollers(&self, queue: &str, pollers: u64) {
        let _ = (queue, pollers);
    }

    /// Whether this worker is an outlier on one dimension (issue #1815).
    ///
    /// Maps to the gauge `harvest_worker_outlier{dimension}`, 1 or 0.
    fn record_worker_outlier(
        &self,
        dimension: crate::worker_outlier::OutlierDimension,
        flagged: bool,
    ) {
        let _ = (dimension, flagged);
    }

    /// The adaptive slot tuner's current resize target for one slot type
    /// (issue #548).
    ///
    /// Emitted in-process by the worker's slot-tuner control loop on the same
    /// cadence as [`record_worker_slots`](Self::record_worker_slots). Only
    /// emitted when a `SlotTuner` is configured.
    ///
    /// Maps to the gauge `harvest_worker_slot_target{slot_type}`.
    fn record_worker_slot_target(&self, slot_type: SlotType, target: u64) {
        let _ = (slot_type, target);
    }

    /// A tuner-decision counter tick for one slot type (issue #548).
    ///
    /// Emitted once per control-loop tick with the decision that actually
    /// took effect after band clamping.
    ///
    /// Maps to the counter `harvest_worker_tuner_decisions{slot_type, decision}`.
    fn record_tuner_decision(&self, slot_type: SlotType, decision: TunerDecision) {
        let _ = (slot_type, decision);
    }

    /// Current number of claimable pending tasks on a shard that has no
    /// covering live worker (issue #522).
    ///
    /// Emitted per shard by the stranded-work sampler. When a shard is
    /// covered by at least one live worker the value is emitted as `0`.
    /// A non-zero value means work is stranded: workflows rendezvous-hashed
    /// onto this shard will never reach `RUNNING` until a covering worker is
    /// started.
    ///
    /// Maps to the gauge `METRIC_SHARD_STRANDED_PENDING{shard}`.
    fn record_shard_stranded_pending(&self, shard: u16, count: u64) {
        let _ = (shard, count);
    }

    /// Measured RPO for a shard in seconds (issue #954).
    ///
    /// Emitted per shard by the replication sampler, and **only when the RPO is
    /// actually known**. When it is not, the sampler skips this call. So the
    /// series goes stale and does not report a false `0`. Pair with
    /// [`Self::record_replication_standbys`] to tell "slow" from "down".
    ///
    /// Maps to the gauge [`METRIC_REPLICATION_LAG_SECONDS`](super::METRIC_REPLICATION_LAG_SECONDS).
    fn record_replication_lag_seconds(&self, shard: u16, seconds: f64) {
        let _ = (shard, seconds);
    }

    /// Whether a shard's replication views are readable (issue #954).
    ///
    /// Emitted on **every** sampler tick, `0` included. It is the one DR signal
    /// that must never go stale, because it tells a dashboard that the others
    /// have.
    ///
    /// Maps to the gauge [`METRIC_REPLICATION_OBSERVABLE`](super::METRIC_REPLICATION_OBSERVABLE).
    fn record_replication_observable(&self, shard: u16, observable: bool) {
        let _ = (shard, observable);
    }

    /// Worst-case WAL backlog in bytes for a shard (issue #954).
    ///
    /// Maps to the gauge [`METRIC_REPLICATION_LAG_BYTES`](super::METRIC_REPLICATION_LAG_BYTES).
    fn record_replication_lag_bytes(&self, shard: u16, bytes: i64) {
        let _ = (shard, bytes);
    }

    /// Number of standbys with a live walsender for a shard (issue #954).
    ///
    /// Always emitted, `0` included — `0` is the signal.
    ///
    /// Maps to the gauge [`METRIC_REPLICATION_STANDBYS`](super::METRIC_REPLICATION_STANDBYS).
    fn record_replication_standbys(&self, shard: u16, count: u64) {
        let _ = (shard, count);
    }

    /// Whether a shard's measured RPO is known (issue #954, finding 2).
    ///
    /// Emitted on every sampler tick the views are readable, `0` included —
    /// like [`Self::record_replication_observable`], it must never go stale.
    ///
    /// Maps to the gauge [`METRIC_REPLICATION_RPO_KNOWN`](super::METRIC_REPLICATION_RPO_KNOWN).
    fn record_replication_rpo_known(&self, shard: u16, known: bool) {
        let _ = (shard, known);
    }

    /// The write-authority epoch a shard's database currently reports
    /// (issue #954).
    ///
    /// Maps to the gauge [`METRIC_SHARD_GENERATION`](super::METRIC_SHARD_GENERATION).
    fn record_shard_generation(&self, shard: u16, generation: i64) {
        let _ = (shard, generation);
    }

    /// Audit-export delivery lag for a shard, in seconds (issue #953).
    ///
    /// Emitted on every exporter tick, delivering or not — see
    /// [`METRIC_AUDIT_EXPORT_LAG`](super::METRIC_AUDIT_EXPORT_LAG) for why it is the *oldest* unacknowledged
    /// record's age rather than the newest.
    ///
    /// Maps to the gauge [`METRIC_AUDIT_EXPORT_LAG`](super::METRIC_AUDIT_EXPORT_LAG).
    fn record_audit_export_lag(&self, shard: u16, seconds: f64) {
        let _ = (shard, seconds);
    }

    /// The exporter did, or did not, observe a shard's cursor and lag this
    /// tick (issue #1268).
    ///
    /// Call this on **every** exporter tick that reaches a shard, whether or
    /// not it delivers a batch. `true` when the cursor read and the lag query
    /// both succeeded; `false` on a connection failure, a cursor read
    /// failure, or a lag query failure. See [`METRIC_AUDIT_EXPORT_OBSERVED`](super::METRIC_AUDIT_EXPORT_OBSERVED)
    /// for why this signal exists.
    ///
    /// Maps to the gauge [`METRIC_AUDIT_EXPORT_OBSERVED`](super::METRIC_AUDIT_EXPORT_OBSERVED).
    fn record_audit_export_observed(&self, shard: u16, observed: bool) {
        let _ = (shard, observed);
    }

    /// Audit records the sink acknowledged for a shard (issue #953).
    ///
    /// Called once per acknowledged batch with that batch's record count,
    /// only after the cursor advanced.
    ///
    /// Maps to the counter [`METRIC_AUDIT_EXPORTED`](super::METRIC_AUDIT_EXPORTED).
    fn record_audit_exported(&self, shard: u16, count: u64) {
        let _ = (shard, count);
    }

    /// This worker was fenced off `shard` and is stopping (issue #954).
    ///
    /// Maps to the counter [`METRIC_SHARD_FENCED`](super::METRIC_SHARD_FENCED).
    fn record_shard_fenced(&self, shard: u16) {
        let _ = shard;
    }

    /// A task was dispatched from the given shard (issue #961).
    ///
    /// The claim loop that claimed the task records it once. Only that loop
    /// knows which shard the claim came from. A task row carries no
    /// `shard_id` column, so "which shard" *is* "which pool".
    /// Lets operators confirm no assigned shard is being starved (AC5).
    ///
    /// Maps to the counter [`METRIC_SHARD_DISPATCHED`](super::METRIC_SHARD_DISPATCHED).
    fn record_shard_dispatched(&self, shard: u16) {
        let _ = shard;
    }

    /// A scheduled run was dispatched (either a DAG run or a workflow start).
    ///
    /// `kind` is `"dag"` or `"workflow"`. `name` is the DAG or workflow name.
    /// Maps to the metric `harvest_schedule_runs_total{kind, name}`.
    fn record_schedule_run(&self, kind: &str, name: &str) {
        let _ = (kind, name);
    }

    /// A scheduled run was skipped without dispatching.
    ///
    /// `kind` is `"dag"` or `"workflow"`. `name` is the DAG or workflow name.
    /// `reason` is one of `"paused"`, `"max_active_runs_reached"`,
    /// `"catchup_disabled"`, or `"catchup_window_exceeded"`.
    ///
    /// Maps to the metric `harvest_schedule_skipped_total{kind, name, reason}`.
    fn record_schedule_skipped(&self, kind: &str, name: &str, reason: &str) {
        let _ = (kind, name, reason);
    }

    /// Record `count` skips of the same `(kind, name, reason)` at once.
    ///
    /// Used when a single bounded-catchup recovery drops many missed slots. The
    /// counter contract is "one increment per dropped slot". But a loop of that
    /// many synchronous calls inside the scheduler tick would stall the thread
    /// on a large recovery. Recorders that back a real counter should override
    /// this with a single batched increment (the metrics-rs adapter does). The
    /// default delegates to [`Self::record_schedule_skipped`], bounded so a
    /// custom recorder cannot be forced into an unbounded loop by a huge
    /// backlog.
    ///
    /// Maps to the metric `harvest_schedule_skipped_total{kind, name, reason}`
    /// incremented by `count`.
    fn record_schedule_skipped_n(&self, kind: &str, name: &str, reason: &str, count: u64) {
        for _ in 0..count.min(10_000) {
            self.record_schedule_skipped(kind, name, reason);
        }
    }

    /// A scheduler decision write failed due to a database error.
    ///
    /// Maps to the counter `harvest.schedule.decision_write_failed`.
    fn record_schedule_decision_write_failed(&self) {}

    /// A manual `POST /admin/schedules/{id}/trigger` call completed (issue #343).
    ///
    /// `schedule_name` is the workflow or DAG name the schedule targets
    /// (low-cardinality, same cardinality as `record_schedule_run`).
    /// `outcome` is `"fired"`, `"skipped_overlap"`, or `"rejected_paused"`.
    ///
    /// Maps to the counter `harvest.schedule.manual_trigger{schedule.name, outcome}`.
    fn record_schedule_manual_trigger(&self, schedule_name: &str, outcome: &str) {
        let _ = (schedule_name, outcome);
    }

    /// A tick-loop fire attempt for a due schedule slot (issue #350).
    ///
    /// `schedule_name` is the workflow or DAG name (low-cardinality).
    /// `outcome` is one of:
    /// - `"claimed"` — this replica won the atomic claim race and will fire.
    /// - `"lost_race"` — another replica already holds a live claim for this
    ///   slot; this replica skips it without firing.
    ///
    /// Maps to the counter [`METRIC_SCHEDULE_FIRE_ATTEMPTS`](super::METRIC_SCHEDULE_FIRE_ATTEMPTS).
    fn record_schedule_fire_attempt(&self, schedule_name: &str, outcome: &str) {
        let _ = (schedule_name, outcome);
    }

    /// A schedule was automatically paused after reaching `consecutive_failure_limit`
    /// consecutive execution failures (issue #360).
    ///
    /// `schedule_name` is the workflow name bound to the schedule (low-cardinality).
    /// Emitted once per auto-pause event. Operators should alert on
    /// `harvest_schedule_auto_paused_total > 0` and resume the schedule once
    /// the underlying issue is resolved.
    ///
    /// Maps to the counter [`METRIC_SCHEDULE_AUTO_PAUSED`](super::METRIC_SCHEDULE_AUTO_PAUSED).
    fn record_schedule_auto_paused(&self, schedule_name: &str) {
        let _ = schedule_name;
    }

    /// Per-schedule overdue-to-fire flag (issue #696).
    ///
    /// `kind` is `"workflow"` or `"dag"`; `name` is the schedule's workflow or
    /// DAG name (low-cardinality). `overdue` is `true` when the schedule is
    /// active and past its own cadence grace, `false` otherwise. A gauge, so
    /// this must be re-emitted every sampler pass — including `false` for
    /// healthy schedules — to keep the value fresh.
    ///
    /// Maps to the gauge [`METRIC_SCHEDULE_OVERDUE`](super::METRIC_SCHEDULE_OVERDUE) set to `1.0`/`0.0`.
    fn record_schedule_overdue(&self, kind: &str, name: &str, overdue: bool) {
        let _ = (kind, name, overdue);
    }

    /// A query handler invocation completed (issue #234).
    ///
    /// `query_name` is the handler name registered via `register_query` /
    /// `register_query_handler`. Per ADR-0001 cardinality rule, `execution.id`
    /// stays span-only — it must never appear as a metric label here.
    ///
    /// `duration_secs` is the wall-clock time from invocation start to the
    /// handler returning (or being timed out). `success` is `true` when the
    /// handler returned `Ok`, `false` on `Err` or timeout.
    ///
    /// Maps to the histogram `harvest.query.duration{query.name, status}`.
    fn record_query_completed(&self, query_name: &str, duration_secs: f64, success: bool) {
        let _ = (query_name, duration_secs, success);
    }

    /// A workflow task was served from the in-process LRU cache (warm path).
    ///
    /// The worker already holds the event history of this execution in its
    /// local `WorkflowCache`. So it fetches only delta events (new timer
    /// firings / signals) from Postgres, not the full history.
    ///
    /// Maps to the counter `harvest.workflow.cache_hit{workflow}`.
    fn record_workflow_cache_hit(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A workflow task required a full event-history reload from Postgres (cold path).
    ///
    /// The LRU cache of the worker had no entry for this execution. Either this
    /// is the first task for this execution on this worker, LRU pressure
    /// evicted the entry, or sticky routing is disabled.
    ///
    /// Maps to the counter `harvest.workflow.cache_miss{workflow}`.
    fn record_workflow_cache_miss(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A workflow decision ran on a worker with resident state on (issue
    /// #2007).
    ///
    /// The worker calls this once per decision attempt, after its first
    /// drive. A decision that does not commit runs again and records again.
    /// `outcome` is [`ResidentOutcome::Hit`] when the decision resumed a
    /// resident workflow, or the reason why it replayed history.
    ///
    /// Maps to the counter [`METRIC_WORKFLOW_RESIDENT`](super::METRIC_WORKFLOW_RESIDENT) with labels
    /// `workflow`, `queue` and `outcome`.
    fn record_workflow_resident(&self, workflow_name: &str, queue: &str, outcome: ResidentOutcome) {
        let _ = (workflow_name, queue, outcome);
    }

    /// The time of one decision up to the end of its first drive (issue
    /// #2257).
    ///
    /// The clock starts before the history load and stops before any write
    /// after the drive. The worker calls this with each
    /// [`Self::record_workflow_resident`] call and the same `outcome`.
    ///
    /// Maps to the histogram [`METRIC_WORKFLOW_RESIDENT_DURATION`](super::METRIC_WORKFLOW_RESIDENT_DURATION), in
    /// seconds.
    fn record_workflow_resident_duration(
        &self,
        workflow_name: &str,
        queue: &str,
        outcome: ResidentOutcome,
        seconds: f64,
    ) {
        let _ = (workflow_name, queue, outcome, seconds);
    }

    /// An owner read its disk cache on a memory miss (issue #2258).
    ///
    /// `outcome` is `hit`, `miss`, `stale` or `corrupt`. A memory miss in
    /// owner mode with a disk cache records one read.
    ///
    /// Maps to the counter [`METRIC_WORKFLOW_DISK_CACHE`](super::METRIC_WORKFLOW_DISK_CACHE) with labels
    /// `workflow`, `queue` and `outcome`.
    fn record_workflow_disk_cache(&self, workflow_name: &str, queue: &str, outcome: &str) {
        let _ = (workflow_name, queue, outcome);
    }

    /// A workflow execution was terminated because its `deadline_at` elapsed.
    ///
    /// Maps to the counter `harvest.workflow.timeout{workflow, queue}`.
    fn record_workflow_timeout(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A workflow execution was terminated because its chain-scoped lifetime cap
    /// (`chain_deadline_at`) elapsed (issue #617). Distinct from
    /// [`Self::record_workflow_timeout`]: the chain cap spans a whole
    /// continue-as-new chain, not a single run.
    ///
    /// Maps to the counter `harvest.workflow.chain_timeout{workflow, queue}`.
    /// Additive, non-breaking default no-op.
    fn record_workflow_chain_timeout(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A workflow-task dispatch was abandoned because it did not complete or
    /// suspend within `WorkerConfig::workflow_task_timeout` (issue #494).
    ///
    /// Each call represents one reclaimed worker concurrency slot. After
    /// `poison_pill_threshold` consecutive calls for the same execution the
    /// task is escalated to the DLQ.
    ///
    /// Maps to the counter `harvest.workflow.task_timeout{workflow, queue}`.
    fn record_workflow_task_timeout(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A workflow execution has exceeded its declared soft SLA budget while
    /// still RUNNING/SUSPENDED (issue #487).
    ///
    /// Emitted **exactly once per run** by the SLA breach scanner.  The run is
    /// never terminated; a breaching run that later completes still reaches
    /// COMPLETED with its normal result.
    ///
    /// Maps to the counter `harvest.workflow.sla_breached{workflow, queue}`.
    fn record_workflow_sla_breach(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// The history event count of a still-RUNNING (suspended, not terminal)
    /// execution first crossed the configured early-warning fraction of the
    /// hard cap (issue #704).
    ///
    /// Emitted **exactly once per execution**, worker-side, guarded by an
    /// atomic `UPDATE ... WHERE history_bloat_warned_at IS NULL`. This is a
    /// pure operator early-warning -- it never terminates, cancels, or
    /// otherwise alters the run's lifecycle.
    ///
    /// Maps to the counter [`METRIC_WORKFLOW_HISTORY_BLOAT`](super::METRIC_WORKFLOW_HISTORY_BLOAT) with label
    /// `workflow` ONLY (no `queue`, unlike most sibling workflow counters --
    /// see the constant's doc comment). Per ADR-0001 §7, `execution.id` must
    /// never be a label here.
    fn record_workflow_history_bloat(&self, workflow_name: &str) {
        let _ = workflow_name;
    }

    /// A failed workflow execution was automatically rescheduled for a retry run (issue #523).
    ///
    /// Maps to the counter `harvest.workflow.retries{workflow, queue}`.
    fn record_workflow_retry(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A poison-pill task was quarantined to the dead-letter queue after
    /// crashing the configured number of workers in a row (issue #367).
    ///
    /// Maps to the counter `harvest.task.quarantined{queue, reason}`.
    fn record_task_quarantined(&self, queue: &str, reason: &str) {
        let _ = (queue, reason);
    }

    /// A worker claimed a task with no handler registered for its type (issue
    /// #804).
    ///
    /// The worker either released the claim for a capable peer, or escalated
    /// it and failed the execution.
    ///
    /// Maps to the counter
    /// `harvest.task.capability_miss{queue, task_type, outcome}`.
    ///
    /// `task_type` is `"workflow"` / `"activity"`. `outcome` is one of:
    ///
    /// - [`CAPABILITY_MISS_OUTCOME_RELEASED`](super::CAPABILITY_MISS_OUTCOME_RELEASED).
    /// - [`CAPABILITY_MISS_OUTCOME_ESCALATED`](super::CAPABILITY_MISS_OUTCOME_ESCALATED): escalated after releases, on an
    ///   exhausted budget or on the release ceiling. It is the signal that pages.
    /// - [`CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED`](super::CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED): failed on the
    ///   first claim without ever being offered to a peer.
    ///
    /// All three labels are bounded; per ADR-0001 §7 `execution.id` is never a
    /// metric label (and is not a parameter here, so it cannot become one).
    fn record_task_capability_miss(&self, queue: &str, task_type: &str, outcome: &str) {
        let _ = (queue, task_type, outcome);
    }

    /// An operator redrive processed one dead-letter entry (issue #510).
    ///
    /// Maps to the counter `harvest.dlq.redriven{queue, outcome}` where
    /// `outcome` is `redriven` / `skipped` / `failed`. Per the ADR-0001
    /// cardinality rule, `execution.id` is never a metric label.
    fn record_dlq_redriven(&self, queue: &str, outcome: &str) {
        let _ = (queue, outcome);
    }

    /// A workflow execution was paused by an operator or the auto-resume
    /// scanner (issue #383).
    ///
    /// Maps to the counter `harvest.workflow.paused{workflow, queue}`.
    fn record_workflow_paused(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A paused workflow execution was resumed; `duration_secs` is the
    /// wall-clock time it spent in the `PAUSED` state (issue #383).
    ///
    /// Maps to the histogram `harvest.workflow.pause_duration{workflow, queue}`.
    fn record_workflow_pause_duration(&self, workflow_name: &str, queue: &str, duration_secs: f64) {
        let _ = (workflow_name, queue, duration_secs);
    }

    /// An activity's circuit breaker tripped open or re-opened after a failed
    /// half-open probe (issue #369).
    ///
    /// Maps to the counter `harvest.activity.circuit.tripped{activity.name}`.
    fn record_circuit_tripped(&self, activity_name: &str) {
        let _ = activity_name;
    }

    /// An activity's circuit breaker recovered to closed after a successful
    /// half-open probe (issue #369).
    ///
    /// Maps to the counter `harvest.activity.circuit.closed{activity.name}`.
    fn record_circuit_closed(&self, activity_name: &str) {
        let _ = activity_name;
    }

    /// An open circuit breaker deferred a claimed task back to `PENDING`
    /// (issue #1809).
    ///
    /// Maps to the counter `harvest.activity.circuit.deferred{activity.name}`.
    fn record_circuit_deferred(&self, activity_name: &str) {
        let _ = activity_name;
    }

    /// A decision committed one activity row. `outcome` is `started` when the
    /// decision also started it, or the reason why the row went to the queue.
    ///
    /// The labels are [`STARTED_LABEL`](crate::eager_start::STARTED_LABEL)
    /// and [`Refusal::label`](crate::eager_start::Refusal::label). A decision
    /// that cannot start a row reports nothing.
    ///
    /// Maps to the counter
    /// [`METRIC_ACTIVITY_EAGER_START`](super::METRIC_ACTIVITY_EAGER_START),
    /// labelled `outcome`.
    fn record_activity_eager_start(&self, outcome: &'static str) {
        let _ = outcome;
    }

    /// A payload was observed at a write boundary (issue #252).
    ///
    /// Called for every payload written (accepted or rejected) to
    /// `harvest_events`. Maps to the histogram `harvest.payload.bytes`
    /// with labels `payload.kind`, `workflow.type`, and `activity.name`.
    ///
    /// `activity_name` is `None` for non-activity payloads (signal, side-effect,
    /// workflow-input).
    fn record_payload_observed(
        &self,
        kind: &crate::error::PayloadKind,
        workflow_type: &str,
        activity_name: Option<&str>,
        observed_bytes: u64,
    ) {
        let _ = (kind, workflow_type, activity_name, observed_bytes);
    }

    /// A payload was rejected because it exceeded the configured cap (issue #252).
    ///
    /// Maps to the counter `harvest.payload.rejected` with labels
    /// `payload.kind` and `workflow.type`.
    fn record_payload_rejected(&self, kind: &crate::error::PayloadKind, workflow_type: &str) {
        let _ = (kind, workflow_type);
    }

    /// A payload-bearing field was offloaded to an external store (issue #524).
    ///
    /// Maps to the [`METRIC_PAYLOAD_OFFLOADED`](super::METRIC_PAYLOAD_OFFLOADED) counter, incremented by
    /// `byte_len`. `field` is the event field name (`"input"`, `"output"`, …);
    /// `store_id` identifies the configured store.
    fn record_payload_offloaded(&self, field: &str, store_id: &str, byte_len: u64) {
        let _ = (field, store_id, byte_len);
    }

    /// An offloaded payload was fetched back from the external store on
    /// read/replay (issue #524).
    ///
    /// Maps to the [`METRIC_PAYLOAD_OFFLOAD_FETCH_DURATION`](super::METRIC_PAYLOAD_OFFLOAD_FETCH_DURATION) histogram.
    fn record_payload_offload_fetch(&self, store_id: &str, duration_secs: f64) {
        let _ = (store_id, duration_secs);
    }

    /// A cross-workflow external signal was sent.
    ///
    /// Maps to the counter `harvest.workflow.external_signal.sent` with attributes:
    /// - `outcome`: `"delivered"` or `"failed"`
    /// - `reason_code`: `"target_terminal"` or `"target_unknown"` (optional)
    fn record_external_signal_sent(&self, outcome: &str, reason_code: Option<&str>) {
        let _ = (outcome, reason_code);
    }

    /// Record one external cancel dispatch outcome (`outcome`: `"delivered"` / `"failed"`).
    ///
    /// Maps to the counter [`METRIC_EXTERNAL_CANCEL_SENT`](super::METRIC_EXTERNAL_CANCEL_SENT).
    fn record_external_cancel_sent(&self, outcome: &str, reason_code: Option<&str>) {
        let _ = (outcome, reason_code);
    }

    /// A by-id fan-out left one shard uninspected, on a row a sweep is
    /// therefore leaving pending (issue #1307).
    ///
    /// Call once per uninspected shard, `kind` from
    /// [`crate::external_target_location::UninspectedReasonKind::as_label`].
    ///
    /// Maps to the counter [`METRIC_EXTERNAL_BY_ID_INDETERMINATE_SHARD`](super::METRIC_EXTERNAL_BY_ID_INDETERMINATE_SHARD).
    fn record_external_by_id_indeterminate_shard(&self, shard: u16, kind: &str) {
        let _ = (shard, kind);
    }

    /// Age in seconds of the oldest pending by-id **signal** outbox row this
    /// sweep left retrying; `0` when none did (issue #1307).
    ///
    /// Call once per sweep, from [`crate::timeout::enforce_external_signals_outbox`].
    ///
    /// Maps to the gauge [`METRIC_EXTERNAL_SIGNAL_BY_ID_OLDEST_PENDING_AGE`](super::METRIC_EXTERNAL_SIGNAL_BY_ID_OLDEST_PENDING_AGE).
    fn record_external_signal_by_id_oldest_pending_indeterminate_age(&self, age_secs: f64) {
        let _ = age_secs;
    }

    /// [`Self::record_external_signal_by_id_oldest_pending_indeterminate_age`]'s
    /// **cancel** outbox twin (issue #1307).
    ///
    /// Maps to the gauge [`METRIC_EXTERNAL_CANCEL_BY_ID_OLDEST_PENDING_AGE`](super::METRIC_EXTERNAL_CANCEL_BY_ID_OLDEST_PENDING_AGE).
    fn record_external_cancel_by_id_oldest_pending_indeterminate_age(&self, age_secs: f64) {
        let _ = age_secs;
    }

    /// A by-id fan-out found a live/terminal run and delivered. One or more
    /// expected shards could not be inspected — a silently ambiguous success
    /// (issue #1307). `shard` is the shard the run was found on.
    ///
    /// Maps to the counter [`METRIC_EXTERNAL_BY_ID_FOUND_OVER_INCOMPLETE_FANOUT`](super::METRIC_EXTERNAL_BY_ID_FOUND_OVER_INCOMPLETE_FANOUT).
    fn record_external_by_id_found_over_incomplete_fanout(&self, shard: u16) {
        let _ = shard;
    }

    /// A by-id fan-out completed and found more than one live run of the
    /// same business key (issue #1146; issue #1313). `shard` is the
    /// winning run's shard.
    ///
    /// Maps to the counter [`METRIC_EXTERNAL_BY_ID_OTHER_LIVE_OBSERVED`](super::METRIC_EXTERNAL_BY_ID_OTHER_LIVE_OBSERVED).
    fn record_external_by_id_other_live_observed(&self, shard: u16) {
        let _ = shard;
    }

    /// A start request was absorbed by a debounce pending record (issue #499).
    ///
    /// Maps to the counter [`METRIC_WORKFLOW_DEBOUNCED`](super::METRIC_WORKFLOW_DEBOUNCED) with label `workflow`.
    /// The debounce key is deliberately **not** a label: it is resolved from
    /// user/tenant input and would create unbounded metric cardinality
    /// (ADR-0001 §7). The raw key remains available in logs and the
    /// `GET /admin/debounce` endpoint.
    fn record_workflow_debounced(&self, workflow_name: &str) {
        let _ = workflow_name;
    }

    /// The debounce scanner fired a pending record and started one execution (issue #499).
    ///
    /// Maps to the counter [`METRIC_DEBOUNCE_FIRED`](super::METRIC_DEBOUNCE_FIRED) with labels
    /// `workflow` and `queue`.
    fn record_debounce_fired(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A workflow start was deferred by a start throttle (issue #607).
    ///
    /// Maps to the counter [`METRIC_WORKFLOW_START_THROTTLED`](super::METRIC_WORKFLOW_START_THROTTLED) with label
    /// `workflow`. The resolved throttle key is deliberately **not** a label
    /// (unbounded cardinality, ADR-0001 §7); per-key backlog is exposed via the
    /// `GET /admin/start-throttle` admin read.
    fn record_start_throttled(&self, workflow_name: &str) {
        let _ = workflow_name;
    }

    /// A request reached an inbound webhook receiver route (issue #344).
    ///
    /// Maps to the counter [`METRIC_WEBHOOK_RECEIVED`](super::METRIC_WEBHOOK_RECEIVED) with labels `path`
    /// and `outcome`.
    fn record_webhook_received(&self, path: &str, outcome: WebhookOutcome) {
        let _ = (path, outcome);
    }

    /// A worker-session acquisition attempt resolved to a terminal outcome
    /// (issue #606).
    ///
    /// A worker claimed it, the `acquisition_timeout` of the caller elapsed
    /// first, or it was reclaimed as broken before/during acquisition.
    ///
    /// Maps to the counter [`METRIC_SESSION_ACQUISITION`](super::METRIC_SESSION_ACQUISITION) with labels
    /// `queue` and `outcome`.
    fn record_session_acquisition(&self, queue: &str, outcome: SessionAcquisitionOutcome) {
        let _ = (queue, outcome);
    }

    /// An inbound webhook request was rejected (issue #344).
    ///
    /// Maps to the counter [`METRIC_WEBHOOK_REJECTED`](super::METRIC_WEBHOOK_REJECTED) with labels `path`
    /// and `outcome`. `outcome` is never [`WebhookOutcome::Accepted`] here.
    fn record_webhook_rejected(&self, path: &str, outcome: WebhookOutcome) {
        let _ = (path, outcome);
    }

    /// A broker event-source connector pulled a message off its topic/queue
    /// (issue #944), before any mapping or dispatch was attempted.
    ///
    /// Maps to the counter [`METRIC_CONNECTOR_RECEIVED`](super::METRIC_CONNECTOR_RECEIVED) with label `source`.
    /// The message key/partition/offset are never labels (ADR-0001 §7).
    fn record_connector_received(&self, source: &str) {
        let _ = source;
    }

    /// A connector message reached a terminal disposition (issue #944).
    ///
    /// Maps to the counter [`METRIC_CONNECTOR_DISPATCHED`](super::METRIC_CONNECTOR_DISPATCHED) with labels
    /// `source` and `outcome`.
    fn record_connector_dispatched(&self, source: &str, outcome: ConnectorOutcome) {
        let _ = (source, outcome);
    }

    /// A connector message was routed to a dead-letter destination
    /// (issue #944).
    ///
    /// Maps to the counter [`METRIC_CONNECTOR_POISONED`](super::METRIC_CONNECTOR_POISONED) with labels `source`
    /// and `reason`.
    fn record_connector_poisoned(&self, source: &str, reason: PoisonReason) {
        let _ = (source, reason);
    }

    /// The broker-reported consumer lag for a connector source (issue #944).
    ///
    /// Maps to the gauge [`METRIC_CONNECTOR_LAG`](super::METRIC_CONNECTOR_LAG) with label `source`.
    /// Adapters whose client cannot report lag never call this.
    fn record_connector_lag(&self, source: &str, lag: i64) {
        let _ = (source, lag);
    }

    /// A saga compensation sequence started running forward (issue #801).
    ///
    /// Emitted **exactly once per real unwind**, on the live frontier where
    /// the durable `saga_compensated:{seq}` dedup marker is first recorded.
    /// Replays of a recorded unwind never re-emit.
    ///
    /// Maps to the counter `harvest.saga.compensated{workflow, queue}`.
    fn record_saga_compensated(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A saga unwind finished with at least one compensation error — the
    /// `SagaCompensationFailed` dangling-state case (issue #801).
    ///
    /// Emitted exactly once per failed unwind, independent of whether the
    /// author propagates or catches the error, and separable from
    /// `harvest.workflow.terminal{outcome=failed}`.
    ///
    /// Maps to the counter `harvest.saga.compensation_failed{workflow, queue}`.
    fn record_saga_compensation_failed(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    // ── Agent reversibility (issue #3009) ─────────────────────────────────

    /// The calls of one agent run tree in one cell and basis (issue #3009).
    ///
    /// Maps to the counter
    /// [`METRIC_AGENT_REVERSIBILITY_CALLS`](super::METRIC_AGENT_REVERSIBILITY_CALLS)
    /// with labels `mode`, `scope`, `class` and `basis`. `count` is a delta
    /// and is never zero. Workflow code emits it once at the end of a run
    /// tree. A replay emits nothing.
    fn record_agent_reversibility_calls(
        &self,
        mode: &str,
        scope: &str,
        class: &str,
        basis: &str,
        count: u64,
    ) {
        let _ = (mode, scope, class, basis, count);
    }

    /// The would-be Asks of one agent run tree in one gate cell (issue
    /// #3009).
    ///
    /// Maps to the counter
    /// [`METRIC_AGENT_REVERSIBILITY_WOULD_ASK`](super::METRIC_AGENT_REVERSIBILITY_WOULD_ASK)
    /// with labels `mode`, `scope` and `class`. It is emitted as
    /// [`record_agent_reversibility_calls`](Self::record_agent_reversibility_calls) is.
    fn record_agent_reversibility_would_ask(
        &self,
        mode: &str,
        scope: &str,
        class: &str,
        count: u64,
    ) {
        let _ = (mode, scope, class, count);
    }

    /// The would-be Denies of one agent run tree in one gate cell (issue
    /// #3009).
    ///
    /// Maps to the counter
    /// [`METRIC_AGENT_REVERSIBILITY_WOULD_DENY`](super::METRIC_AGENT_REVERSIBILITY_WOULD_DENY)
    /// with labels `mode`, `scope` and `class`. It is emitted as
    /// [`record_agent_reversibility_calls`](Self::record_agent_reversibility_calls) is.
    fn record_agent_reversibility_would_deny(
        &self,
        mode: &str,
        scope: &str,
        class: &str,
        count: u64,
    ) {
        let _ = (mode, scope, class, count);
    }

    /// One other reversibility count of an agent run tree or a durable op
    /// start (issue #3009).
    ///
    /// Maps to the counter
    /// [`METRIC_AGENT_REVERSIBILITY_EVENTS`](super::METRIC_AGENT_REVERSIBILITY_EVENTS)
    /// with labels `mode` and `kind`. It is emitted as
    /// [`record_agent_reversibility_calls`](Self::record_agent_reversibility_calls) is.
    fn record_agent_reversibility_event(&self, mode: &str, kind: &str, count: u64) {
        let _ = (mode, kind, count);
    }

    /// The unknown outcomes of an agent run tree of one cause (issue
    /// #3028).
    ///
    /// Maps to the counter
    /// [`METRIC_AGENT_REVERSIBILITY_UNKNOWN_OUTCOMES`](super::METRIC_AGENT_REVERSIBILITY_UNKNOWN_OUTCOMES)
    /// with labels `mode` and `reason`. It is emitted as
    /// [`record_agent_reversibility_calls`](Self::record_agent_reversibility_calls) is.
    fn record_agent_reversibility_unknown_outcomes(&self, mode: &str, reason: &str, count: u64) {
        let _ = (mode, reason, count);
    }

    // ── Durable mutex (issue #691) ────────────────────────────────────────

    /// A workflow acquired a durable mutex; record how long it waited from
    /// request to grant (issue #691).
    ///
    /// Maps to the histogram [`METRIC_MUTEX_WAIT`](super::METRIC_MUTEX_WAIT) with label `workflow`. The
    /// lock key is deliberately **not** a label (unbounded cardinality,
    /// ADR-0001 §7).
    fn record_mutex_wait(&self, workflow: &str, seconds: f64) {
        let _ = (workflow, seconds);
    }

    /// A durable mutex was released; record how long it was held from grant to
    /// release (issue #691).
    ///
    /// Maps to the histogram [`METRIC_MUTEX_HELD`](super::METRIC_MUTEX_HELD) with label `workflow`. The
    /// lock key is deliberately **not** a label (ADR-0001 §7).
    fn record_mutex_held(&self, workflow: &str, seconds: f64) {
        let _ = (workflow, seconds);
    }

    /// The FIFO waiter-queue depth for a durable mutex key at the moment of a
    /// grant (contention depth, issue #691).
    ///
    /// Maps to the gauge [`METRIC_MUTEX_CONTENTION`](super::METRIC_MUTEX_CONTENTION) with label `workflow`. The
    /// lock key is deliberately **not** a label (ADR-0001 §7).
    fn record_mutex_contention(&self, workflow: &str, depth: u64) {
        let _ = (workflow, depth);
    }

    // ── Synthetic liveness canary (issue #796) ────────────────────────────
    //
    // The built-in end-to-end pipeline probe. Distinct from the #512 replay
    // canary. Labels are limited to `queue` and `shard` (a `u16` here,
    // stringified in the metrics-rs bridge). Per ADR-0001 §7, `execution.id`
    // is never accepted, so the cardinality rule holds by construction.

    /// A synthetic liveness-canary probe reached terminal completion on
    /// `(queue, shard)` (issue #796).
    ///
    /// Maps to the counter [`METRIC_CANARY_SUCCESS`](super::METRIC_CANARY_SUCCESS) labeled `queue`, `shard`.
    fn record_canary_success(&self, queue: &str, shard: u16) {
        let _ = (queue, shard);
    }

    /// A synthetic liveness-canary probe failed on `(queue, shard)` — it did
    /// not complete within the per-probe timeout, or terminated in a
    /// non-completed state (issue #796).
    ///
    /// Maps to the counter [`METRIC_CANARY_FAILURE`](super::METRIC_CANARY_FAILURE) labeled `queue`, `shard`.
    fn record_canary_failure(&self, queue: &str, shard: u16) {
        let _ = (queue, shard);
    }

    /// Observed round-trip latency (seconds) of a completed synthetic
    /// liveness-canary probe on `(queue, shard)` (issue #796).
    ///
    /// Maps to the histogram [`METRIC_CANARY_ROUNDTRIP`](super::METRIC_CANARY_ROUNDTRIP) labeled `queue`,
    /// `shard`.
    fn record_canary_roundtrip(&self, queue: &str, shard: u16, duration_secs: f64) {
        let _ = (queue, shard, duration_secs);
    }

    // ── Signal & update lifecycle counters (issue #684) ───────────────────

    /// A `SignalReceived` event was durably delivered into a workflow's
    /// history (issue #684).
    ///
    /// Maps to the counter [`METRIC_SIGNAL_RECEIVED`](super::METRIC_SIGNAL_RECEIVED) with labels `workflow`
    /// and `queue`. The signal name is deliberately NOT a label (issue #684).
    /// It comes from the free-form send route and has no declared registry to
    /// bound it.
    fn record_signal_received(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A delivered signal was never consumed by the workflow before it reached
    /// a Completed/Failed terminal outcome (issue #684).
    ///
    /// Maps to the counter [`METRIC_SIGNAL_UNHANDLED`](super::METRIC_SIGNAL_UNHANDLED) with labels `workflow`
    /// and `queue`. The signal name is deliberately NOT a label (issue #684).
    /// It comes from the free-form send route and has no declared registry to
    /// bound it. The worker emits one call per unconsumed
    /// occurrence, so the counter still reflects the terminal outcome's total
    /// unconsumed-signal volume against the single `(workflow, queue)` series.
    fn record_signal_unhandled(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A workflow update was durably admitted (issue #684).
    ///
    /// Maps to the counter [`METRIC_UPDATE_ADMITTED`](super::METRIC_UPDATE_ADMITTED) with labels `workflow`
    /// and `queue`. The update `name` is deliberately NOT a label (issue #684).
    /// Admission happens at the free-form route boundary
    /// (`POST /workflows/{id}/update/{name}`), before the name resolves against
    /// a registered handler. Update handlers register both declaratively
    /// (`registry.update_handlers`) and imperatively
    /// (`ctx.register_update_handler`, not known until the workflow executes).
    /// So the admission site cannot bound the name against any registry without
    /// mislabeling legitimate imperatively-registered updates. A dropped label
    /// is therefore the only way to bound the cardinality of this counter by
    /// construction. Per-name update visibility lives on the post-resolution
    /// counters `harvest.update.completed`/`failed`/`rejected` instead.
    fn record_update_admitted(&self, workflow_name: &str, queue: &str) {
        let _ = (workflow_name, queue);
    }

    /// A workflow update was rejected by its validator before admission
    /// (issue #684).
    ///
    /// Maps to the counter [`METRIC_UPDATE_REJECTED`](super::METRIC_UPDATE_REJECTED) with labels `workflow`
    /// and `name` (update name).
    fn record_update_rejected(&self, workflow_name: &str, update_name: &str) {
        let _ = (workflow_name, update_name);
    }

    /// An admitted workflow update completed successfully (issue #684).
    ///
    /// Maps to the counter [`METRIC_UPDATE_COMPLETED`](super::METRIC_UPDATE_COMPLETED) with labels `workflow`,
    /// `name` (update name), and `queue`.
    fn record_update_completed(&self, workflow_name: &str, update_name: &str, queue: &str) {
        let _ = (workflow_name, update_name, queue);
    }

    /// An admitted workflow update's handler failed (issue #684).
    ///
    /// Maps to the counter [`METRIC_UPDATE_FAILED`](super::METRIC_UPDATE_FAILED) with labels `workflow`,
    /// `name` (update name), and `queue`.
    fn record_update_failed(&self, workflow_name: &str, update_name: &str, queue: &str) {
        let _ = (workflow_name, update_name, queue);
    }

    /// An admitted workflow update reached a terminal result; `duration_secs` is
    /// the wall-clock time from durable admission to that result (issue #781).
    ///
    /// Maps to the histogram [`METRIC_UPDATE_DURATION`](super::METRIC_UPDATE_DURATION) with labels `workflow`,
    /// `name` (update name), `queue`, and `outcome` (`"completed"`/`"failed"`).
    /// Emitted on the same post-commit path as
    /// [`record_update_completed`](Self::record_update_completed)/[`record_update_failed`](Self::record_update_failed),
    /// so it shares their delivery semantics (see [`METRIC_UPDATE_DURATION`](super::METRIC_UPDATE_DURATION)).
    fn record_update_duration(
        &self,
        workflow_name: &str,
        update_name: &str,
        queue: &str,
        outcome: &str,
        duration_secs: f64,
    ) {
        let _ = (workflow_name, update_name, queue, outcome, duration_secs);
    }

    /// Whether this recorder actually forwards samples anywhere.
    ///
    /// Defaults to `true` for every real recorder. [`NoOpMetrics`] overrides it to
    /// `false` so callers can skip *expensive sample-production work*, such as
    /// the `oldest_pending_ages` and `bounded_queue_depths` sampler SQL. The
    /// per-event `record_*` calls are already zero-cost, but the queries that
    /// feed gauges are not. Treat this as a hint for guarding observation work,
    /// never for changing engine behavior.
    fn is_enabled(&self) -> bool {
        true
    }

    /// The identity of the sink this recorder writes to (issue #1815).
    ///
    /// Two recorders that feed one sink must return the same value, even when
    /// they are separate allocations. For example, every metrics-rs recorder
    /// writes to the one global registry. The engine keeps unlabelled
    /// aggregates, such as the poller count, per sink. The default `None`
    /// treats each recorder allocation as its own sink.
    fn sink_key(&self) -> Option<usize> {
        None
    }

    // ── Custom / user-emitted metrics (issue #532) ────────────────────────

    /// Record a custom counter emitted by workflow or activity author code.
    ///
    /// `name` is the **fully-qualified** metric name (already prefixed with
    /// `"harvest.user."` by [`UserMetrics`](super::UserMetrics)); `labels` are validated
    /// low-cardinality key-value pairs.  The default implementation is a no-op.
    ///
    /// Per ADR-0001 §7, `execution.id` and other high-cardinality identifiers
    /// must never appear in `labels`.  [`UserMetrics`](super::UserMetrics) enforces this before
    /// reaching this method.
    fn record_user_counter(&self, name: &str, value: u64, labels: &[(&str, &str)]) {
        let _ = (name, value, labels);
    }

    /// Record a custom gauge emitted by workflow or activity author code.
    ///
    /// Same namespacing and cardinality contract as [`record_user_counter`].
    ///
    /// [`record_user_counter`]: MetricsRecorder::record_user_counter
    fn record_user_gauge(&self, name: &str, value: f64, labels: &[(&str, &str)]) {
        let _ = (name, value, labels);
    }

    /// Record a custom histogram sample emitted by workflow or activity author code.
    ///
    /// Same namespacing and cardinality contract as [`record_user_counter`].
    ///
    /// [`record_user_counter`]: MetricsRecorder::record_user_counter
    fn record_user_histogram(&self, name: &str, value: f64, labels: &[(&str, &str)]) {
        let _ = (name, value, labels);
    }
}

/// Default metrics recorder that discards every sample.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoOpMetrics;

impl MetricsRecorder for NoOpMetrics {
    fn is_enabled(&self) -> bool {
        false
    }
}
