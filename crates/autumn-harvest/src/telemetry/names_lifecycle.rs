//! Metric names of queries, the workflow cache, external signals and
//! cancels, timeouts, the workflow lifecycle, task quarantine, circuit
//! breakers, panics, debounce, concurrency, quota and sagas.

/// Histogram: wall-clock latency of query handler invocations (seconds).
///
/// Labelled with `query.name` (low-cardinality handler name registered by the
/// workflow author). Per ADR-0001 cardinality rule, `execution.id` stays
/// span-only and is never a metric label.
pub const METRIC_QUERY_DURATION: &str = "harvest.query.duration";

/// Counter: incremented when a workflow task is picked up by the worker that
/// already holds that execution's replay state in its in-process LRU cache.
///
/// Labeled by `workflow` (workflow name). `execution.id` stays span-only per
/// the existing cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_CACHE_HIT: &str = "harvest.workflow.cache_hit";

/// Counter: incremented when a worker without the replay state of that
/// execution in its in-process LRU cache picks up a workflow task.
///
/// The worker then reloads the full event history from Postgres.
///
/// Labeled by `workflow` (workflow name). `execution.id` stays span-only per
/// the existing cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_CACHE_MISS: &str = "harvest.workflow.cache_miss";

/// Gauge: the estimated heap bytes that the workflow cache of this worker
/// holds.
///
/// No label. The worker slot sampler sets it on each poll interval. The
/// cache evicts when this passes `workflow_cache_bytes`.
pub const METRIC_WORKFLOW_CACHE_BYTES: &str = "harvest.workflow.cache_bytes";

/// Counter: one per workflow decision attempt on a worker with resident
/// state on (issue #2007).
///
/// Labels: `workflow`, `queue` and `outcome`. The [`ResidentOutcome`](super::ResidentOutcome) enum
/// bounds `outcome`. `hit` means that the decision resumed a resident
/// workflow. Each other value names why it replayed.
pub const METRIC_WORKFLOW_RESIDENT: &str = "harvest.workflow.resident";

/// Histogram: seconds from the start of a decision to the end of its first
/// drive (issue #2257).
///
/// Labels: those of [`METRIC_WORKFLOW_RESIDENT`]. The worker records one
/// sample with each count. The window holds the cache take, the history
/// load, the wake ingest, the pre-drive writes and the first drive. The
/// stage 2 gate reads the p99 of `outcome="cold"`. The `hit` p99 shows the
/// part that a disk cache does not save.
pub const METRIC_WORKFLOW_RESIDENT_DURATION: &str = "harvest.workflow.resident.duration";

/// Counter: one owner disk-cache read on a memory miss (issue #2258).
///
/// Labels: `workflow`, `queue` and `outcome`. The outcome is `hit`, `miss`,
/// `stale` or `corrupt`. A `stale` or `corrupt` read purged the entry, and
/// the decision loaded from Postgres.
pub const METRIC_WORKFLOW_DISK_CACHE: &str = "harvest.workflow.disk_cache";

/// Counter: incremented once per `signal_external_workflow` call after the
/// terminal outcome is recorded in `harvest_events`.
///
/// Labels: `outcome` (`"delivered"` or `"failed"`), `reason_code` (only set
/// when `outcome == "failed"`; values: `"target_terminal"`, `"target_unknown"`).
///
/// Per ADR-0001 §7, `harvest.target.execution.id` and `harvest.signal.id` are
/// **span-only** and must never appear as metric labels.
pub const METRIC_EXTERNAL_SIGNAL_SENT: &str = "harvest.workflow.external_signal.sent";

/// Counter: incremented once per `cancel_external_workflow` call after the
/// terminal outcome is recorded in `harvest_events`.
///
/// Labels: `outcome` (`"delivered"` or `"failed"`), `reason_code` (only set
/// when `outcome == "failed"`; values: `"target_terminal"`, `"target_unknown"`).
/// [`METRIC_EXTERNAL_SIGNAL_SENT`]'s cancel twin.
pub const METRIC_EXTERNAL_CANCEL_SENT: &str = "harvest.workflow.external_cancel.sent";

/// Counter: a by-id fan-out could not inspect every expected shard. Its
/// answer is `Indeterminate`, and the outbox row it was resolving stays
/// pending (issue #1307).
///
/// Incremented once per uninspected shard named in the retry outcome. A row
/// whose fan-out missed two shards increments this twice, once per shard.
/// Labels: `shard`, `kind`
/// ([`crate::external_target_location::UninspectedReasonKind::as_label`]).
///
/// This is the counter twin of the `"by-id target resolution inconclusive"`
/// warning both outbox sweeps already log. See
/// [`METRIC_EXTERNAL_SIGNAL_BY_ID_OLDEST_PENDING_AGE`] for the companion
/// gauge that answers "how long has this been stuck". A rate on this counter
/// alone cannot answer that.
pub const METRIC_EXTERNAL_BY_ID_INDETERMINATE_SHARD: &str =
    "harvest.external_signal.by_id_indeterminate_shard";

/// Gauge: age in seconds of the oldest pending by-id **signal** outbox row a
/// sweep left retrying because its target shard fan-out was incomplete
/// (issue #1307).
///
/// `0` when the sweep left no such row pending, matching
/// [`METRIC_QUEUE_OLDEST_PENDING_AGE`](super::METRIC_QUEUE_OLDEST_PENDING_AGE)'s convention so a drained backlog does
/// not leave a stale reading behind. Distinguishes "retrying, will resolve"
/// from "stuck since Tuesday" without reasoning about shard topology. Both
/// `docs/sharding.md` and the backup-restore runbook used to name this gap
/// as open.
pub const METRIC_EXTERNAL_SIGNAL_BY_ID_OLDEST_PENDING_AGE: &str =
    "harvest.external_signal.by_id_oldest_pending_indeterminate_age";

/// Gauge: [`METRIC_EXTERNAL_SIGNAL_BY_ID_OLDEST_PENDING_AGE`]'s **cancel**
/// outbox twin (issue #1307).
pub const METRIC_EXTERNAL_CANCEL_BY_ID_OLDEST_PENDING_AGE: &str =
    "harvest.external_cancel.by_id_oldest_pending_indeterminate_age";

/// Counter: a by-id fan-out delivered over an incomplete shard fan-out — a
/// silently ambiguous success, never surfaced before this counter (issue
/// #1307).
///
/// Distinct from [`METRIC_EXTERNAL_BY_ID_INDETERMINATE_SHARD`]: that counter
/// is a stall, where the row stays pending. This one is a delivery that went
/// ahead on a partial view. Labelled `shard` (the shard the run was found on)
/// only, per ADR-0001 §7.
pub const METRIC_EXTERNAL_BY_ID_FOUND_OVER_INCOMPLETE_FANOUT: &str =
    "harvest.external_signal.by_id_found_over_incomplete_fanout";

/// Counter: a by-id fan-out completed and found more than one live run
/// of the same business key (issue #1146). Issue #1313 records the
/// residual bound this counter is evidence for.
///
/// `(workflow_name, workflow_id)` uniqueness is shard-local. Two paths
/// make this fire. A key pinned to one shard while an unpinned start of
/// it hashes to another is one. Draining a shard, so a later unpinned
/// start of the same key rehashes elsewhere while the old run stays
/// live, is the other. Neither pinning is required.
///
/// It is the observable proxy for the precondition behind issue
/// #1313's race. The race itself is a run that starts mid fan-out. No
/// counter can see that instant. Two live runs surviving a complete
/// fan-out is different: it is real, and it is countable. Labelled
/// `shard` (the winning run's shard) only, per ADR-0001 §7.
///
/// Distinct from [`METRIC_EXTERNAL_BY_ID_FOUND_OVER_INCOMPLETE_FANOUT`]:
/// that counter fires over a partial view, a shard that could not be
/// read. This one fires over a complete view that is still ambiguous.
pub const METRIC_EXTERNAL_BY_ID_OTHER_LIVE_OBSERVED: &str =
    "harvest.external_signal.by_id_other_live_observed";

/// OpenTelemetry span attribute: the signal name for `signal_external_workflow` spans.
///
/// Used in `harvest.signal.send` child spans. Low-cardinality (equals the
/// string literal passed to `ctx.signal_external_workflow`).
pub const ATTR_SIGNAL_NAME: &str = "harvest.signal.name";

/// OpenTelemetry span attribute: the target execution ID for cross-workflow signal spans.
///
/// Per ADR-0001 §7 cardinality rule this attribute is **span-only** and must
/// never be used as a metric label.
pub const ATTR_TARGET_EXECUTION_ID: &str = "harvest.target.execution.id";

/// OpenTelemetry span attribute: the signal ID for external signal spans.
pub const ATTR_SIGNAL_ID: &str = "harvest.signal.id";

/// Counter: incremented when a workflow execution is terminated because its
/// `deadline_at` elapsed before the workflow completed.
///
/// Labeled by `workflow` (workflow name) and `queue` (task queue name).
/// `execution.id` stays span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_TIMEOUT: &str = "harvest.workflow.timeout";

/// Counter: incremented when a workflow execution is terminated because its
/// chain-scoped lifetime cap (`chain_deadline_at`) elapsed (issue #617).
///
/// Distinct from [`METRIC_WORKFLOW_TIMEOUT`]. The chain cap is anchored at the
/// start of the first run and carried verbatim across every continue-as-new.
/// So this counter fires when a whole CAN chain, not a single run, has run too
/// long.
///
/// Labeled by `workflow` (workflow name) and `queue` (task queue name).
/// `execution.id` stays span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_CHAIN_TIMEOUT: &str = "harvest.workflow.chain_timeout";

/// Counter: incremented each time a workflow-task dispatch is abandoned because
/// it did not complete or suspend within `WorkerConfig::workflow_task_timeout`
/// (issue #494).
///
/// Each increment signals one reclamation of a worker concurrency slot from a
/// hung or blocking workflow body. After `poison_pill_threshold` consecutive
/// increments for the same execution the task is quarantined to the DLQ with
/// [`DeadLetterReason::WorkflowTaskTimeout`](crate::dlq::DeadLetterReason).
///
/// Labeled by `workflow` (workflow name) and `queue` (task queue name).
/// `execution.id` stays span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_TASK_TIMEOUT: &str = "harvest.workflow.task_timeout";

/// Counter: incremented exactly once per run when a workflow execution exceeds its
/// declared soft SLA budget (`sla_deadline_at`) while still RUNNING/SUSPENDED.
///
/// This is a **soft, non-fatal signal** (issue #487): the run is never terminated.
/// A breaching run that later completes still reaches COMPLETED with its normal result.
///
/// Labeled by `workflow` (workflow name) and `queue` (task queue name).
/// `execution.id` stays span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_SLA_BREACHED: &str = "harvest.workflow.sla_breached";

/// Counter: workflow history bloat early-warning (issue #704).
///
/// Fires the moment the recorded `harvest_events` count of an execution
/// first crosses `history_bloat_warn_fraction * event_hard_cap`
/// (`WorkflowHistoryPolicy`). It has **two** emission sites:
///
/// 1. The `Persisted` arm of `process_workflow_task`, post-commit. The
///    execution is still RUNNING (non-terminal, `WorkflowOutcome::Suspended`)
///    after the crossing decision cycle.
/// 2. `fail_workflow_for_history_cap`. One decision cycle can grow history
///    from below the soft threshold straight past `event_hard_cap` in one
///    inline append batch, e.g. local-activity or external-signal
///    persistence. The crossing still happened in that decision, so it is
///    emitted there too. That is immediately before the execution is
///    terminally hard-cap-failed and moved to the DLQ.
///
/// **Delivery is at-least-once, not exactly-once.** The counter is emitted
/// *before* the guard column (`history_bloat_warned_at`) is durably persisted.
/// A worker crash in the narrow window between the two leaves the guard unset.
/// A later retry of the same decision cycle can then re-emit. This trade-off
/// is deliberate and documented on `emit_history_bloat_warning_if_crossed`.
/// The gate is one-shot and non-recurring, with no later crossing to fall back
/// on for a given execution. So "never silently lose the signal" wins over
/// "never duplicate it". Once the guard is durably set, the emission is
/// idempotent for the life of that execution row. A continue-as-new successor
/// or reset fork is a fresh row. It can warn again, because it tracks its own
/// history size from zero.
///
/// This is an **operator early-warning**, not a lifecycle change on its own.
/// Path (1) never terminates or otherwise alters the run. It only signals that
/// the run approaches the point where the existing hard-cap terminal-fail
/// (DLQ) behavior triggers. Path (2) accompanies (not causes) a termination
/// that the hard cap enforces regardless of this counter.
///
/// Labeled by `workflow` (workflow name) ONLY -- no `queue` label, unlike its
/// sibling counters above. The soft-threshold crossing depends on the
/// accumulated history size of the execution against a globally-configured
/// fraction/cap. It is not a per-queue phenomenon. `execution.id` stays
/// span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_HISTORY_BLOAT: &str = "harvest.workflow.history_bloat";

/// Counter: incremented each time a failed workflow execution is automatically
/// rescheduled for a retry run (issue #523).
///
/// Labeled by `workflow` (workflow name) and `queue` (task queue name).
/// `execution.id` stays span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_RETRIES: &str = "harvest.workflow.retries";

/// Counter: incremented when a replay non-determinism (divergence) failure occurs.
///
/// Labeled by `workflow` (workflow name) and `build_id`.
pub const METRIC_WORKFLOW_NON_DETERMINISM: &str = "harvest.workflow.non_determinism";

/// Counter: incremented each time an execution enters (or re-enters) the
/// non-terminal replay-non-determinism blocked state (issue #603).
///
/// A single incident emits once per blocked dispatch attempt. So the rate
/// reflects how hard the divergent cohort re-hits the divergence. The
/// `nd_block_count` column of the execution row tells re-blocks apart from
/// fresh incidents.
///
/// Labeled by `workflow` (workflow name) and `queue` (task queue name).
/// `execution.id` stays span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_ND_BLOCKED: &str = "harvest.workflow.nondeterministic_block";

/// Counter: incremented each time a workflow execution is paused by an operator
/// or the bounded-pause auto-resume scanner (issue #383).
///
/// Labeled by `workflow` (workflow name) and `queue` (task queue name).
/// `execution.id` stays span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_PAUSED: &str = "harvest.workflow.paused";

/// Histogram: wall-clock seconds an execution spent in the `PAUSED` state,
/// recorded once on resume (issue #383).
///
/// Labeled by `workflow` (workflow name) and `queue` (task queue name).
/// `execution.id` stays span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_WORKFLOW_PAUSE_DURATION: &str = "harvest.workflow.pause_duration";

/// Counter: incremented when a workflow execution reaches a terminal state
/// with unfinished update/signal handlers (issue #536).
///
/// Labeled by `workflow` (workflow name) and `kind` (handler kind, e.g. "update").
pub const METRIC_WORKFLOW_UNFINISHED_HANDLERS: &str = "harvest.workflow.unfinished_handlers";

/// Counter: incremented each time a poison-pill task is quarantined to the
/// dead-letter queue after crashing `poison_pill_threshold` workers in a row
/// (issue #367).
///
/// Labeled by `queue` (task queue name) and `reason`
/// (`"poison_pill"`). `execution.id` stays span-only per ADR-0001 §7.
pub const METRIC_TASK_QUARANTINED: &str = "harvest.task.quarantined";

/// Counter: capability misses (issue #804).
///
/// Incremented each time a worker claims a task whose workflow or activity type
/// has no handler registered on it. The worker either releases the claim back
/// to `PENDING` for a capable peer, or escalates to the terminal-failure path
/// once the redelivery budget is exhausted.
///
/// A sustained non-zero release rate is the operator-visible signature of
/// **capability skew** across the worker fleet of a queue. The most common
/// cause is the transient window of a rolling deploy that introduces a new
/// workflow or activity type. A non-zero *escalation* rate means no live worker
/// on that queue registers the handler at all, and executions are being failed.
///
/// Labeled by:
/// - `queue` (= [`METRIC_LABEL_QUEUE`](super::METRIC_LABEL_QUEUE)): the task queue name (bounded).
/// - `task_type` (= [`METRIC_LABEL_TASK_TYPE`](super::METRIC_LABEL_TASK_TYPE)): `"workflow"` or `"activity"`.
///   It is the `task_type` of the owning task row, bounded by the DB CHECK
///   constraint. A *local-activity* or activity-scheduling miss is raised while
///   a **workflow** task is processed, so it reports `task_type="workflow"`.
///   The log line carries the handler kind separately.
/// - `outcome` (= [`METRIC_LABEL_OUTCOME`](super::METRIC_LABEL_OUTCOME)): [`CAPABILITY_MISS_OUTCOME_RELEASED`],
///   [`CAPABILITY_MISS_OUTCOME_ESCALATED`], or
///   [`CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED`] (bounded).
///
/// The `outcome` dimension is a deliberate bounded **superset** of the label
/// set in issue #804 (`{queue, task_type}`). AC5 also requires that operators
/// can "alert on the escalation". That needs the benign release and the
/// executions-are-failing escalation to be separable on the same counter.
/// This matches the existing repo idiom
/// (`harvest.schedule.fire_attempts{outcome}`, `harvest.workflow.terminal{outcome}`).
///
/// The workflow/activity **name** is deliberately NOT a label. It is bounded in
/// practice, but the `queue` + `task_type` pair is enough to localize a deploy
/// skew. `execution.id` stays span-only per ADR-0001 §7.
pub const METRIC_TASK_CAPABILITY_MISS: &str = "harvest.task.capability_miss";

/// `outcome` label value on [`METRIC_TASK_CAPABILITY_MISS`]: the claim was
/// released back to `PENDING` for a capable peer to pick up (issue #804).
pub const CAPABILITY_MISS_OUTCOME_RELEASED: &str = "released";

/// `outcome` label value on [`METRIC_TASK_CAPABILITY_MISS`]: the task was
/// released to a peer at least once, and was then escalated (issue #804).
///
/// **This label is recorded by two different bounds, which do not license the
/// same conclusion.** Read the `no_capable_worker:` reason string on the failed
/// execution before concluding anything about the fleet from a sample. It
/// names the bound that tripped:
///
/// - **Coverage confirmed.** The task was offered around the queue, with capped
///   exponential backoff between releases. The worker registry then agreed
///   that every live eligible worker on the queue had already missed it. This
///   is the *fleet-exhaustion* reading — "no live worker on this queue
///   registers the handler" — and the one
///   `GET /admin/workflow-types/reachability` corroborates.
/// - **Release ceiling.** Coverage was never established: a live worker had
///   still never been offered the task, or the registry could not be read. The
///   absolute release ceiling stops the redeliveries anyway, so the AC3 bound
///   holds. But such a sample does **not** show that the queue was swept. A
///   capable worker may have been live on it the whole time.
///
/// Both are recorded here, because under either reading the executions are
/// being failed. A page on only the provable half would under-page the outage
/// that #804 exists to surface. So read the label as "executions on this queue
/// are being failed for want of a handler", which holds for every sample. Do
/// not read it as proof about the fleet. It is what the page-severity
/// `harvest_no_capable_worker` rule selects.
///
/// Escalations where the task was **never offered to a peer at all** report
/// [`CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED`] instead. Its doc
/// explains why conflating the two is an operator-misdirection bug, not a
/// cosmetic one.
pub const CAPABILITY_MISS_OUTCOME_ESCALATED: &str = "escalated";

/// `outcome` label value on [`METRIC_TASK_CAPABILITY_MISS`]: escalated on the
/// **first** claim, without the task ever having been offered to a peer
/// (issue #804).
///
/// Two configurations reach this, both of which fail the execution after
/// **zero** releases:
///
/// - `capability_miss_max_redeliveries = 0` — the documented pre-#804
///   fail-fast rollback switch.
/// - The task is pinned to a worker session (issue #606) whose host does not
///   register the handler. Releasing it "for a capable peer" is false by
///   construction: the claim gate `session_id IS NULL OR sticky_worker_id = $1`
///   means no other worker can ever claim it.
///
/// Kept separate from [`CAPABILITY_MISS_OUTCOME_ESCALATED`] because the two
/// carry **opposite** operator conclusions. Budget exhaustion is evidence about
/// the *fleet*. A never-offered escalation is evidence about one config knob or
/// the pin of one task. A capable worker may well be live and idle on the
/// queue the whole time. Recording both under one value would page
/// `harvest_no_capable_worker`. Its `first_action` sends on-call to
/// `GET /admin/workflow-types/reachability`, which returns `in_use` and
/// directly contradicts the page. Its runbook would advise raising a budget
/// that provably cannot help either cause.
pub const CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED: &str = "escalated_never_offered";

/// Counter: incremented each time an activity's circuit breaker trips open
/// (closed → open) or re-opens after a failed half-open probe (issue #369).
///
/// Labeled by `activity.name`. `execution.id` stays span-only per ADR-0001 §7.
pub const METRIC_CIRCUIT_TRIPPED: &str = "harvest.activity.circuit.tripped";

/// Counter: incremented each time an activity's circuit breaker recovers to the
/// closed state after a successful half-open probe (issue #369).
///
/// Labeled by `activity.name`. `execution.id` stays span-only per ADR-0001 §7.
pub const METRIC_CIRCUIT_CLOSED: &str = "harvest.activity.circuit.closed";

/// Counter: incremented each time an open circuit breaker defers a claimed
/// task back to `PENDING` (issue #1809, `CircuitOpenMode::Defer`).
///
/// Labeled by `activity.name`. `execution.id` stays span-only per ADR-0001 §7.
pub const METRIC_CIRCUIT_DEFERRED: &str = "harvest.activity.circuit.deferred";

/// Counter: one activity row that a decision committed, by what happened to
/// it.
///
/// Labeled by `outcome`: `started` when the decision also started the row, or
/// the reason why the row went to the queue. See [`crate::eager_start`].
pub const METRIC_ACTIVITY_EAGER_START: &str = "harvest.activity.eager_start";

/// Counter: incremented each time an activity handler **panics** (unwinds)
/// instead of returning a clean `Err` (issue #782).
///
/// The engine contains the panic as a retryable typed `HandlerPanic` failure.
/// Fires once per panicking attempt (a retried activity that panics again on
/// its next attempt increments again), so this is a per-attempt panic-rate
/// signal. Labeled by `activity` (registered activity name) and `queue` (task
/// queue name). `execution.id` stays span-only per ADR-0001 §7.
pub const METRIC_ACTIVITY_PANIC: &str = "harvest.activity.panic";

/// Counter: a contained workflow handler panic (issue #782).
///
/// Incremented each time a workflow handler **panics** (unwinds) instead of
/// returning a clean `Err`. The engine contains the panic as a non-terminal
/// re-dispatch. Once `workflow_panic_max_attempts` is reached, it becomes a
/// terminal typed `HandlerPanic` failure.
///
/// Fires on **every** panic entry: each non-terminal panic-retry *and* the
/// final terminal panic. So a workflow that panics `N` times before it exhausts
/// its panic budget emits `N` samples. Labeled by `workflow` (workflow name)
/// and `queue` (task queue name). `execution.id` stays span-only per
/// ADR-0001 §7.
pub const METRIC_WORKFLOW_PANIC: &str = "harvest.workflow.panic";

/// Counter: incremented each time a debounce pending record absorbs a start
/// request without starting a run (issue #499).
///
/// Labeled by `workflow` (workflow type name) and `debounce_key` (resolved key).
/// Per ADR-0001 §7, `execution.id` is span-only and must never appear here.
pub const METRIC_WORKFLOW_DEBOUNCED: &str = "harvest.workflow.debounced";

/// Counter: incremented each time the debounce scanner fires a pending record
/// and starts exactly one workflow execution (issue #499).
///
/// Labeled by `workflow` (workflow type name) and `queue` (task queue name).
/// Per ADR-0001 §7, `execution.id` is span-only and must never appear here.
pub const METRIC_DEBOUNCE_FIRED: &str = "harvest.workflow.debounce_fired";

/// Counter: incremented each time a workflow start is deferred by a start
/// throttle because no token was available (issue #607).
///
/// Labeled by `workflow` (workflow type name) only. The resolved throttle key is
/// high-cardinality (tenant/user input). So per ADR-0001 §7 it is deliberately
/// **not** a metric label. The `GET /admin/start-throttle` admin read exposes
/// per-key backlog instead. `execution.id` is span-only and must never appear
/// here.
pub const METRIC_WORKFLOW_START_THROTTLED: &str = "harvest.workflow.start_throttled";

/// Counter: incremented exactly once per in-flight run superseded by a newer
/// admission under `ConcurrencyOnConflict::CancelRunning` (issue #811).
///
/// A latest-wins start that sheds K incumbents emits K samples. A `Defer` start
/// (the default), an attach, and an admission that was already under its limit
/// all emit nothing.
///
/// Labeled by `workflow` (workflow type name) only. The resolved concurrency key
/// is high-cardinality (tenant/entity input). So per ADR-0001 §7 it is
/// deliberately **not** a metric label. The `GET /admin/concurrency` admin read
/// exposes per-key state instead. `execution.id` is span-only and must never
/// appear here.
pub const METRIC_CONCURRENCY_SUPERSEDED: &str = "harvest.concurrency.superseded";

/// Counter: a latest-wins admission left a key transiently over its limit
/// (issue #1197, item 2).
///
/// Incremented once per admission that could not shed its full computed
/// overflow because every remaining over-limit run was a protected in-flight
/// (nested) admission. This is the nested self-referential-trigger residual
/// described in issue #1197. Cancelling an incumbent can synchronously start
/// a completion-trigger target that also declares `cancel_running` on the
/// same key. The outer admission that it nests inside cannot shed that nested
/// admission (see the `protected` parameter of
/// [`crate::concurrency::supersede_plan`]). The key is left transiently over
/// its declared limit. The population self-heals on the next ordinary
/// admission for the key, which sees every run unprotected.
///
/// This counter promotes the pre-existing `tracing::warn!` in
/// [`crate::concurrency::supersede_running_for_key`] to an alertable signal.
/// The issue chose it for a key that stays over limit. The alternatives were
/// registration-time rejection or a post-commit reconcile sweep. Both are more
/// invasive and add lock contention.
///
/// Labeled by `workflow` (workflow type name) only, matching
/// [`METRIC_CONCURRENCY_SUPERSEDED`]'s cardinality rule — the concurrency key
/// is never a label (ADR-0001 §7). `execution.id` must never appear here.
pub const METRIC_CONCURRENCY_RESIDUAL_OVER_LIMIT: &str = "harvest.concurrency.residual_over_limit";

/// Counter: a `cancel_running` admission's quota credit assumed a run would
/// be shed, and the real supersede pass skipped it instead (issue #1228).
///
/// `crate::concurrency::dry_run_supersede_credit` credits an admission for
/// the exact runs it expects `supersede_inner` to cancel a moment later.
/// `supersede_inner` can skip one of those runs on an unexpected error and
/// leave it running instead. A candidate's own corrupted
/// `parent_close_policy` is one cause. A `Config` error from its terminal
/// chokepoint, that is not the benign already-terminal race, is another.
/// Either way, one corrupt neighbor must never wedge every future
/// admission for the key. The admission already committed on the
/// assumption that run was gone. So the key is now genuinely over its
/// declared cap, not merely transiently the way
/// [`METRIC_CONCURRENCY_RESIDUAL_OVER_LIMIT`] describes. There is no way
/// to retract that admission by the time this is detected. Its
/// `WorkflowStarted` event is already durable. So this counter is the
/// alertable signal, not a rejection.
///
/// Incremented once per admission whose real supersede pass left at least
/// one credited run unshed, with the count of unshed runs as its value.
///
/// Labeled by `workflow` (workflow type name) only, matching
/// [`METRIC_CONCURRENCY_RESIDUAL_OVER_LIMIT`]'s cardinality rule — neither
/// the quota key nor `execution.id` is ever a label (ADR-0001 §7).
pub const METRIC_QUOTA_SUPERSEDE_CREDIT_NOT_SHED: &str = "harvest.quota.supersede_credit_not_shed";

/// Counter: incremented exactly once per real saga compensation sequence
/// (issue #801).
///
/// A "sequence" is a non-empty `Saga::compensate_all` / step-failure unwind
/// actually running forward. Counted at unwind start on the live frontier.
/// The durable `saga_compensated:{seq}` marker dedupes it across replays. So
/// the value reflects real sequences, not the replay/re-registration count.
///
/// A compensation-rate spike is the canonical leading indicator that a
/// downstream dependency is failing and sagas are rolling back en masse.
///
/// At-least-once within the single-decision-cycle gap between in-process
/// emission and the marker's batch commit (crash / pause-race discard) —
/// see the accepted edges in `docs/saga.md`.
///
/// Labeled by `workflow` (workflow name) and `queue` (task queue name).
/// `execution.id` stays span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_SAGA_COMPENSATED: &str = "harvest.saga.compensated";

/// Counter: incremented exactly once per saga unwind that finishes with at
/// least one compensation error (issue #801).
///
/// This is the `HarvestError::SagaCompensationFailed` dangling-state case
/// needing manual reconciliation.
///
/// Distinct from the generic `harvest.workflow.terminal{outcome=failed}`
/// counter. It is emitted in-Saga, not at the worker terminal boundary. So it
/// fires even when the workflow author catches the error and the run goes on
/// to COMPLETE.
///
/// Coupled to the start disposition of the unwind (`failed ≤ compensated`, per
/// unwind). At-least-once within the same emit→persist gap as the compensated
/// counter. See the accepted edges in `docs/saga.md`.
///
/// Labeled by `workflow` (workflow name) and `queue` (task queue name).
/// `execution.id` stays span-only per the cardinality rule (ADR-0001 §7).
pub const METRIC_SAGA_COMPENSATION_FAILED: &str = "harvest.saga.compensation_failed";

/// Counter: the calls that an agent run tree made under a reversibility
/// mode, per cell and basis (issue #3009).
///
/// Labels: `mode` (`shadow` or `enforce`), `scope`, `class` and `basis`.
/// `class` is the declared class of the call. The labels hold no tool name,
/// agent kind, tenant or run id (ADR-0001 section 7).
///
/// Workflow code emits it once at the end of each run tree, gated on the
/// durable replay check. So a replay emits no second sample. The agent
/// reports hold the exact counts. See `docs/design/DESIGN-2972.md` section
/// 1.3.
pub const METRIC_AGENT_REVERSIBILITY_CALLS: &str = "harvest.agent.reversibility.calls";

/// Counter: the calls whose reversibility table cell asks while the app
/// layers allow (issue #3009).
///
/// Labels: `mode`, `scope` and `class`. `class` is the bound class of the
/// gate cell. It is emitted as
/// [`METRIC_AGENT_REVERSIBILITY_CALLS`] is.
pub const METRIC_AGENT_REVERSIBILITY_WOULD_ASK: &str = "harvest.agent.reversibility.would_ask";

/// Counter: the calls whose reversibility table cell denies while the app
/// layers do not (issue #3009).
///
/// Labels: `mode`, `scope` and `class`. `class` is the bound class of the
/// gate cell. It is emitted as
/// [`METRIC_AGENT_REVERSIBILITY_CALLS`] is.
pub const METRIC_AGENT_REVERSIBILITY_WOULD_DENY: &str = "harvest.agent.reversibility.would_deny";

/// Counter: the other reversibility counts of an agent run tree (issue
/// #3009).
///
/// Labels: `mode` and `kind`. `kind` is one of `start`, `unit_opened`,
/// `pivot_ask`, `speculative_refusal`, `violation`, `unclassified_turn`,
/// `unclassified_outcome`, `opaque_step`, `receiver_refusal`,
/// `demotion_cleared` and `pending_gate` (issue #3028). A durable op also
/// emits its `start` and `demotion_cleared` counts when it opens. It is
/// emitted as [`METRIC_AGENT_REVERSIBILITY_CALLS`] is.
pub const METRIC_AGENT_REVERSIBILITY_EVENTS: &str = "harvest.agent.reversibility.events";

/// Counter: the tool-call outcomes of an agent run tree whose kind is
/// `Unknown` (issue #3028).
///
/// Labels: `mode` and `reason`. `reason` is the cause of the unknown
/// outcome: `timeout`, `tool_error`, `rerun`, `interrupted` or `other`. It
/// is emitted as [`METRIC_AGENT_REVERSIBILITY_CALLS`] is.
pub const METRIC_AGENT_REVERSIBILITY_UNKNOWN_OUTCOMES: &str =
    "harvest.agent.reversibility.unknown_outcomes";
