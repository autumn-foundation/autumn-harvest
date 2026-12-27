//! Metric names of workflows, activities, timers, queues, workers, the
//! database, replication, shards, audit export, the DLQ, notify, schedules
//! and retention.
//!
//! `docs/adr/0001-otel-trace-contract.md` defines each name. A name follows
//! OpenTelemetry semantic naming: `harvest.<noun>.<instrument>` in dot
//! notation.

/// Counter: incremented once when a worker starts executing a workflow task.
pub const METRIC_WORKFLOW_STARTED: &str = "harvest.workflow.started";

/// Histogram: wall-clock seconds a workflow executor cycle took.
pub const METRIC_WORKFLOW_DURATION: &str = "harvest.workflow.duration";

/// Histogram: number of durable events in a terminal workflow execution history.
pub const METRIC_WORKFLOW_HISTORY_SIZE: &str = "harvest.workflow.history_size";

/// Counter: incremented once for each continue-as-new rotation.
pub const METRIC_WORKFLOW_CONTINUE_AS_NEW: &str = "harvest.workflow.continue_as_new";

/// Counter: incremented **exactly once** when a workflow execution reaches a
/// terminal state.
///
/// `harvest.workflow.duration` fires on every executor cycle, suspended
/// cycles included. This counter fires at the final terminal-state transition
/// only. So `completed / (completed + failed + cancelled + timed_out)` gives a
/// reliable per-scrape-interval success rate without normalisation.
///
/// Labels (all low-cardinality):
/// - `workflow` — the workflow type name.
/// - `queue`    — the task-queue the execution was dispatched on.
/// - `outcome`  — one of the six bounded values below.
///
/// Bounded `outcome` values:
/// - `"completed"` — handler returned `Ok(…)`.
/// - `"failed"`    — handler returned `Err(…)` or exhausted retries.
/// - `"cancelled"` — gracefully cancelled via `cancel_workflow_execution`.
/// - `"timed_out"` — execution deadline (`deadline_at`) elapsed.
/// - `"terminated"`— force-killed via `terminate_workflow_execution`.
/// - `"continued_as_new"` — execution rotated; **excluded from the
///   success-rate denominator** (`completed + failed + cancelled + timed_out`).
///
/// Per ADR-0001 §7, `execution.id` is **span-only** and must never appear
/// as a label on this counter.
pub const METRIC_WORKFLOW_TERMINAL: &str = "harvest.workflow.terminal";

/// Histogram: wall-clock seconds an activity invocation took (success or failure).
pub const METRIC_ACTIVITY_DURATION: &str = "harvest.activity.duration";

/// Counter: incremented on each activity failure attempt.
///
/// Attributes: `activity.type`, `workflow.type`, `error.type`, `non_retryable`.
/// Per ADR-0001 §7, `execution.id` / `activity.id` are span-only.
pub const METRIC_ACTIVITY_FAILED: &str = "harvest.activity.failed";

/// Counter: incremented once per activity attempt for **both** successful and
/// failed outcomes, providing a single metric family for success-rate SLOs.
///
/// Labels:
/// - `activity` (= [`METRIC_LABEL_ACTIVITY`](super::METRIC_LABEL_ACTIVITY)): the registered activity name (bounded)
/// - `queue` (= [`METRIC_LABEL_QUEUE`](super::METRIC_LABEL_QUEUE)): the task queue name (bounded)
/// - `outcome` (= [`METRIC_LABEL_OUTCOME`](super::METRIC_LABEL_OUTCOME)): `"completed"` or `"failed"`
///   (mirrors [`ActivityStatus::as_str`](super::ActivityStatus::as_str))
///
/// Use this counter to compute activity success rate in a single metric family:
/// `rate(harvest_activity_attempts_total{outcome="completed"}[5m]) /
///  rate(harvest_activity_attempts_total[5m])`.
///
/// Complements the existing [`METRIC_ACTIVITY_FAILED`] (richer labels:
/// `workflow.type`/`error.type`/`non_retryable`) and [`METRIC_ACTIVITY_DURATION`]
/// (histogram). Together the three form the complete activity-outcome trio.
///
/// Per ADR-0001 §7, `execution.id` and `activity.id` are **span-only** and must
/// never appear as labels here.
pub const METRIC_ACTIVITY_ATTEMPTS: &str = "harvest.activity.attempts";

/// Counter: incremented once each time a retry is **actually scheduled** for
/// an activity, enabling direct "retry storm" alerting before work dead-letters.
///
/// Labels:
/// - `activity` (= [`METRIC_LABEL_ACTIVITY`](super::METRIC_LABEL_ACTIVITY)): the registered activity name (bounded)
/// - `queue` (= [`METRIC_LABEL_QUEUE`](super::METRIC_LABEL_QUEUE)): the task queue name (bounded)
///
/// A retry counts only when the attempt is retryable *and* the
/// `schedule_to_close` deadline, if set, has not passed. That is exactly when a
/// new task row is enqueued for the next attempt.
///
/// Per ADR-0001 §7, `execution.id` and `activity.id` are **span-only** and must
/// never appear as labels here.
pub const METRIC_ACTIVITY_RETRIES: &str = "harvest.activity.retries";

/// Counter: incremented once per **effective** operator pause/resume action on
/// an activity type (issue #807).
///
/// Labels:
/// - `activity` (= [`METRIC_LABEL_ACTIVITY`](super::METRIC_LABEL_ACTIVITY)): the registered activity name (bounded)
/// - `action` (= [`METRIC_LABEL_ACTION`](super::METRIC_LABEL_ACTION)): [`ActivityPauseAction::as_str`](super::ActivityPauseAction::as_str) —
///   exactly `pause` or `resume`
///
/// **Why a counter, not a gauge.** Its closest sibling `harvest.queue.paused`
/// (issue #619) is a *gauge*. A queue hold is a binary state, and an operator
/// pages on its *duration*. This counter answers the question of issue #807:
/// how often the fleet reaches for this lever, and on what. So it counts
/// point-in-time actions. The current *state* is not derivable from it;
/// `GET /activities` is the read model for that.
///
/// **Why not the `paused` noun.** `harvest_queue_paused` (gauge, issue #619)
/// and `harvest_workflow_paused_total` (counter, issue #383) already disagree
/// on instrument type under that noun. A third spelling would leave an
/// operator guessing which shape they are graphing, so this one is named for
/// what it actually counts.
///
/// **Emission contract.** Counted only when the action genuinely changed
/// state — gate on `ActivityPauseOutcome::newly_paused` /
/// `ActivityResumeOutcome::newly_resumed`, mirroring how
/// [`MetricsRecorder::record_workflow_paused`](super::MetricsRecorder::record_workflow_paused) is gated on `newly_paused`
/// (issue #383). Both mutations are idempotent by design, so an operator
/// retry after a lost response must not read as a second hold.
///
/// **Cardinality (ADR-0001 §7).** `activity` is bounded **by bucketing**, not
/// by validation. `activity_pause::validate_activity_name` bounds the name's
/// *length*, not its *cardinality*. The pause routes accept an **unregistered**
/// name on purpose. An operator can pre-pause an activity before its fleet
/// rolls out, and a paused-but-unregistered hold stays inspectable. So the raw
/// name is caller-controlled free text. The emitter resolves it against the
/// registered activity catalogue. It substitutes [`UNREGISTERED_ACTIVITY_NAME`](super::UNREGISTERED_ACTIVITY_NAME)
/// when the name is absent. That keeps the label bounded to the real activity
/// set of the app plus one sentinel series. Same fix, and same reason, as the
/// #684 update-name label. `action` is bounded to two values by construction
/// ([`ActivityPauseAction`](super::ActivityPauseAction)). `execution.id` is span-only and MUST NOT appear
/// here.
///
/// The plain `activity` label is the right one, not the dotted
/// `activity.name`. The dotted variant exists only so that the circuit-breaker
/// counters (issue #369) match the ADR-0001 `activity.name` *span* attribute.
/// Every other activity counter uses [`METRIC_LABEL_ACTIVITY`](super::METRIC_LABEL_ACTIVITY): `attempts`,
/// `retries`, `panic` and `rate_limit.throttled`.
pub const METRIC_ACTIVITY_PAUSE_ACTIONS: &str = "harvest.activity.pause_actions";

/// Counter: incremented when a durable timer is persisted.
pub const METRIC_TIMER_STARTED: &str = "harvest.timer.started";

/// Histogram: distribution of scheduled timer durations (seconds).
pub const METRIC_TIMER_DURATION: &str = "harvest.timer.duration";

/// Gauge: current number of pending (unclaimed) tasks in a queue.
///
/// The value is at most [`QUEUE_DEPTH_CAP`] (issue #2356).
pub const METRIC_QUEUE_DEPTH: &str = "harvest.queue.depth";

/// The highest value of [`METRIC_QUEUE_DEPTH`] (issue #2356).
///
/// The sampler counts each queue up to this cap, so its cost does not grow
/// with the backlog. Below the cap the gauge is exact. At the cap it means
/// "this many or more". The guard `queue_depth_alerts_sit_below_the_gauge_cap`
/// keeps each depth threshold of the starter alert pack at or below the cap.
pub const QUEUE_DEPTH_CAP: std::num::NonZeroU32 = match std::num::NonZeroU32::new(10_000) {
    Some(cap) => cap,
    // Const evaluation stops the build here, so no run reaches this arm.
    None => panic!("QUEUE_DEPTH_CAP must not be zero"),
};

/// Histogram: wall-clock seconds a task waited between becoming eligible
/// (`scheduled_at`) and being claimed by a worker (`started_at`).
///
/// Recorded at claim time on the existing `claim_task` path. Labels:
///   - `"queue"` — the task queue name (bounded cardinality).
///
/// Use this as the canonical "do I need more workers?" SLI: page when the
/// p99 exceeds your per-queue SLA (e.g. `histogram_quantile(0.99, …) > 30`).
/// Per ADR-0001 §7, `execution.id` / `activity.id` are span-only and MUST NOT
/// appear as metric labels here.
pub const METRIC_QUEUE_SCHEDULE_TO_START: &str = "harvest.queue.schedule_to_start";

/// Gauge: age in seconds of the oldest currently-unclaimed eligible task in a
/// queue, sampled on the same cadence as `harvest.queue.depth`.
///
/// "Eligible" means `state = 'PENDING' AND scheduled_at <= NOW()` — the same
/// slice that `claim_task` competes over. Labels:
///   - `"queue"` — the task queue name (bounded cardinality).
///
/// Reports `0` when no eligible tasks are queued, preventing stale gauge values
/// from lingering after a queue drains.
pub const METRIC_QUEUE_OLDEST_PENDING_AGE: &str = "harvest.queue.oldest_pending_age";

/// Counter: incremented once each time a task is dispatched from a queue.
///
/// This lets operators confirm that the live per-queue dispatch split matches
/// the configured `queue_weights` (issue #515). The counter is recorded in
/// `dispatch_task` for both weighted and default paths, so it is always
/// observable regardless of whether weights are configured.
///
/// Labels:
///   - `"queue"` — the task queue name (bounded cardinality, ADR-0001 §7).
///
/// `execution.id` / `activity.id` are span-only and MUST NOT appear as labels.
pub const METRIC_QUEUE_DISPATCHED: &str = "harvest.queue.dispatched";

/// Gauge: current number of claimable pending tasks on a shard that has no
/// covering live worker (issue #522).
///
/// Emitted per shard by the stranded-work sampler. Labelled `{shard}`.
/// A healthy steady state is `0` on every shard.
pub const METRIC_SHARD_STRANDED_PENDING: &str = "harvest.shard.stranded_pending";

/// Counter: a task was dispatched from a given shard (issue #961).
///
/// The **shard-dimension twin** of [`METRIC_QUEUE_DISPATCHED`]. The #515
/// per-queue counter confirms that the live dispatch split matches
/// `WorkerConfig::queue_weights`. This one confirms the split across the
/// assigned shards of a multi-shard worker. It shows that a deep backlog on
/// one shard does not starve its siblings (AC5). The two compose: queue weights
/// pick *which queue* within a shard, the round-robin poll order picks *which
/// shard*.
///
/// Labels:
///   - `"shard"` — the shard id (bounded cardinality, ADR-0001 §7).
///
/// `execution.id` is span-only and MUST NOT appear as a label.
pub const METRIC_SHARD_DISPATCHED: &str = "harvest.shard.dispatched";

/// Gauge: number of a worker's dispatch slots currently in use for one slot
/// type (issue #531).
///
/// Sampled in-process by the worker's slot sampler against the two dispatch
/// `Semaphore`s (`max_concurrent_workflows` / `max_concurrent_activities`).
/// Labelled `{slot_type}` where `slot_type` is `workflow` or `activity`.
/// Invariant: `slots_in_use + slots_available == configured_max` for that slot
/// type within one sampler interval. Per ADR-0001 §7, `execution.id` MUST NOT
/// appear as a label.
pub const METRIC_WORKER_SLOTS_IN_USE: &str = "harvest.worker.slots_in_use";

/// Gauge: number of a worker's dispatch slots currently free for one slot type
/// (issue #531). Companion to [`METRIC_WORKER_SLOTS_IN_USE`]; same labels and
/// invariant.
pub const METRIC_WORKER_SLOTS_AVAILABLE: &str = "harvest.worker.slots_available";

/// Gauge: the adaptive slot tuner's current resize target for one slot type
/// (issue #548).
///
/// Emitted in-process by the worker's slot-tuner control loop on the same
/// cadence as the other monitoring tasks. Labelled `{slot_type}` only, same
/// bounded values as [`METRIC_WORKER_SLOTS_IN_USE`]. It composes with the
/// #531 occupancy gauges on one dashboard. `slot_target` is the band-clamped
/// value that the controller steers toward. `slots_in_use` /
/// `slots_available` (issue #531) sum to it. Only emitted when a
/// `SlotTuner` is configured. Per ADR-0001 §7, `execution.id` MUST NOT appear
/// as a label.
pub const METRIC_WORKER_SLOT_TARGET: &str = "harvest.worker.slot_target";

/// Counter: incremented once per adaptive slot-tuner control-loop tick with
/// the decision that took effect (issue #548).
///
/// Labelled `{slot_type, decision}` where `decision` is one of `grow` /
/// `shrink` / `hold` ([`TunerDecision::as_str`](super::TunerDecision::as_str)). A decision that the
/// `[min_slots, max_slots]` band clamps away records as `hold`, for example a
/// `Grow` request at `max_slots`. The label reflects what happened to the live
/// target, not what the controller requested.
pub const METRIC_WORKER_TUNER_DECISIONS: &str = "harvest.worker.tuner_decisions";

/// Gauge: database connections that a worker's pool lends out now (issue #1815).
///
/// An in-process sampler reads the deadpool status. No query runs. Labelled
/// `{shard}`. Each replica owns its pool, so a sum across replicas is valid.
/// Colocated shards that share one pool report the same value. Runtimes in one
/// process that share a sink report the sum of their distinct pools.
pub const METRIC_DB_POOL_IN_USE: &str = "harvest.db.pool.in_use";

/// Gauge: open database connections that wait idle in a worker's pool (issue
/// #1815). Companion to [`METRIC_DB_POOL_IN_USE`], with the same labels.
pub const METRIC_DB_POOL_IDLE: &str = "harvest.db.pool.idle";

/// Histogram: seconds a caller waits to get a pooled connection (issue #1815).
///
/// Labelled `{shard}`. The claim path, the timeout scanner and the activity
/// heartbeat flush record it. A high value with no idle connection shows that
/// the pool is too small for the load.
pub const METRIC_DB_POOL_WAIT: &str = "harvest.db.pool.wait_duration";

/// Histogram: seconds that one database operation takes (issue #1815).
///
/// Labelled `{op}`, one of [`DbOp::as_str`](super::DbOp::as_str). Each op times one unit of work,
/// not one SQL statement. A `claim` sample also carries `kind`, one of
/// [`ClaimKind::as_str`](super::ClaimKind::as_str) (issue #2248). Do not mix this up with [`METRIC_QUERY_DURATION`](super::METRIC_QUERY_DURATION),
/// which times workflow query handlers.
pub const METRIC_DB_QUERY_DURATION: &str = "harvest.db.query.duration";

/// Histogram: seconds that one phase of a decision persist takes (issue
/// #2248).
///
/// Labelled `{phase, shard}`, one of [`PersistPhase::as_str`](super::PersistPhase::as_str). Each decision
/// persist records every phase once, so the phases of one persist add up to
/// its `persist` sample on [`METRIC_DB_QUERY_DURATION`]. A terminal failure
/// write records no phase, so the phase count can be lower than the
/// `persist` count.
pub const METRIC_DB_PERSIST_PHASE_DURATION: &str = "harvest.db.persist.phase_duration";

/// Gauge: claim loops that claim work from a queue on this worker (issue #1815).
///
/// Labelled `{queue}`. Each claim loop claims from all the worker's queues,
/// so each queue reports the same count. A worker runs
/// `max_concurrent_claims` loops, 2 by default. An idle follower still counts.
/// The count covers every worker that shares the metrics recorder. It drops
/// when a worker drains. This is the Harvest form of `temporal_num_pollers`.
pub const METRIC_WORKER_POLLERS: &str = "harvest.worker.pollers";

/// Gauge: 1 when this worker is an outlier against its peers, else 0 (issue
/// #1815).
///
/// Labelled `{dimension}`, one of
/// [`OutlierDimension::as_str`](crate::worker_outlier::OutlierDimension::as_str).
/// Each worker reports itself, so the series has no worker label. The scrape
/// `instance` label tells the workers apart. See [`crate::worker_outlier`].
pub const METRIC_WORKER_OUTLIER: &str = "harvest.worker.outlier";

/// Gauge: measured RPO for a shard — how many seconds of acknowledged work a
/// failover to the standby region would lose right now (issue #954).
///
/// Sourced from replication positions: the age of the newest
/// `harvest_replication_heartbeat` watermark whose WAL position the slowest
/// standby of this shard's database has already confirmed.
///
/// **The series is absent, not zero, when the RPO is unknown.** That covers no
/// connected standby, no slot, or a standby further behind than the retained
/// watermark trail. That is deliberate and load-bearing. A dead standby
/// reported as `0` reads as a perfect RPO, the most dangerous number this
/// metric could publish. Alert on a
/// [`METRIC_REPLICATION_STANDBYS`] value of `0` for "replication is down";
/// alert on this gauge only for "replication is slow".
///
/// Labelled `{shard}` only. A standby's `application_name` is operator-chosen
/// and unbounded, so it is not a label (ADR-0001 §7); per-standby detail is
/// available from `pg_stat_replication` directly.
pub const METRIC_REPLICATION_LAG_SECONDS: &str = "harvest.replication.lag_seconds";

/// Gauge: `1` while a shard's replication views are readable, `0` when they
/// are not (issue #954).
///
/// It exists because **a Prometheus gauge keeps exporting its last value until
/// it is changed**. If the views become unreadable, skipping the RPO and
/// standby gauges does not make those series stale. It freezes them at their
/// last healthy reading, and an unobservable shard looks fine indefinitely.
///
/// Two options do not work. Emitting `0` standbys on an unreadable view pages
/// on-call for what is almost always a missing `GRANT pg_monitor`. Emitting
/// nothing leaves the stale value in place. So availability is published as
/// its own signal, and the other DR gauges are withheld while it is `0`.
///
/// Alerting: require `harvest_replication_observable == 1` on the
/// replication-down rule, so it cannot fire on a stale reading. Alert on
/// `== 0` separately, because that is a configuration problem, not an outage.
/// Labelled `{shard}`.
pub const METRIC_REPLICATION_OBSERVABLE: &str = "harvest.replication.observable";

/// Gauge: worst-case WAL backlog in bytes for a shard (issue #954).
///
/// The byte companion to [`METRIC_REPLICATION_LAG_SECONDS`]. It survives a
/// disconnected standby: a slot with no walsender still pins
/// WAL, so the backlog stays knowable when the time lag is not. Also the
/// disk-pressure signal — an abandoned slot grows this without bound until the
/// primary runs out of WAL space. Labelled `{shard}`.
pub const METRIC_REPLICATION_LAG_BYTES: &str = "harvest.replication.lag_bytes";

/// Gauge: number of standbys with a live walsender for a shard (issue #954).
///
/// `0` means replication is **down** for that shard. The RPO is unbounded and
/// growing, and a failover now loses everything since the standby stopped
/// consuming. This, not a lag threshold, is the "replication broken" alert:
/// a standby that is not connected produces no lag reading to threshold.
/// Labelled `{shard}`.
pub const METRIC_REPLICATION_STANDBYS: &str = "harvest.replication.standbys";

/// Gauge: `1` while a shard's measured RPO is known. `0` when the
/// replication views are readable but the RPO itself is not (issue #954,
/// finding 2).
///
/// [`METRIC_REPLICATION_OBSERVABLE`] covers the views-unreadable case. It
/// does not cover a shard whose views read fine but whose RPO has no
/// source yet. That happens for a physical standby attached with no DR
/// slot, before it has reported its first `replay_lag`.
///
/// A Prometheus gauge keeps exporting its last value. So simply skipping
/// [`METRIC_REPLICATION_LAG_SECONDS`] in that case does not make the
/// series stale; it freezes the dashboard at the last healthy reading.
/// This gauge is emitted on every sampler tick the views are readable, `0`
/// included, so it cannot go stale the same way.
///
/// Alerting: ticket when this is `0` while
/// [`METRIC_REPLICATION_OBSERVABLE`] is `1` (readable but unmeasurable) — see
/// `harvest_replication_rpo_unknown` in the starter alert pack. Labelled
/// `{shard}`.
pub const METRIC_REPLICATION_RPO_KNOWN: &str = "harvest.replication.rpo_known";

/// Gauge: the write-authority epoch a shard's database currently reports
/// (issue #954).
///
/// Monotonic per shard. Its value is uninteresting; its *skew* is the point.
/// Shards fail over independently. So
/// `max(harvest_shard_generation) by () != min(...)` is the machine-readable
/// form of "some shards were failed over and some were not". That is the
/// hazard that `docs/cross-region-dr.md` describes. Labelled `{shard}`.
pub const METRIC_SHARD_GENERATION: &str = "harvest.shard.generation";

/// Gauge: audit-export delivery lag for a shard, in seconds (issue #953).
///
/// The **age of the oldest audit record the sink has not acknowledged** — the
/// answer to "how far behind is the SIEM right now?". `0` means every audit
/// record on the shard has been acknowledged at least once.
///
/// The gauge tracks the *oldest* unacknowledged record, not the newest, on
/// purpose. Under sustained mutating load, a stuck exporter always has a
/// brand-new unexported record. A newest-based gauge then reads ~0 during
/// exactly the outage an operator needs to see. Oldest-based lag is what the
/// issue's own success metric ("export lag stays < 30s p99") is measurable
/// against.
///
/// Emitted on **every** exporter tick, including ticks that deliver nothing —
/// the signal must not go stale precisely when delivery has stopped.
///
/// Labelled `{shard}` only: bounded cardinality per ADR-0001 §7. The audit
/// `actor`, `operation`, and `target_id` are deliberately never labels — they
/// are unbounded, user-supplied, and tenant-identifying.
pub const METRIC_AUDIT_EXPORT_LAG: &str = "harvest.audit.export_lag";

/// Gauge: `1` when the exporter observed a shard's cursor and lag this tick,
/// `0` when it could not (issue #1268).
///
/// A Prometheus gauge keeps its last value. Without this signal, a shard the
/// exporter cannot observe freezes [`METRIC_AUDIT_EXPORT_LAG`] at its last
/// reading, commonly `0`. The threshold alert then stays silent, and
/// `absent()` never fires, because the series still exists.
///
/// Covers a connection the scanner cannot acquire, a failed cursor read, and
/// a failed lag query. It does not cover a shard missing from
/// `shard_assignments` altogether, since no code path ever runs for it.
/// Template a per-shard `absent()` rule from your own inventory for that
/// case.
///
/// Emitted on every exporter tick that reaches a shard, delivery outcome
/// aside. Labelled `{shard}` only, for the same cardinality reason as
/// [`METRIC_AUDIT_EXPORT_LAG`].
pub const METRIC_AUDIT_EXPORT_OBSERVED: &str = "harvest.audit.export_observed";

/// Counter: audit records acknowledged by the sink for a shard (issue #953).
///
/// Incremented by the batch size only after the cursor has actually advanced,
/// so `rate(harvest_audit_exported)` is a true delivery rate, not an attempt
/// rate. At-least-once delivery means a redelivered batch counts again;
/// receiver-side `(shard, seq)` accounting, not this counter, is the
/// completeness proof.
///
/// Labelled `{shard}` only, for the same cardinality reason as above.
pub const METRIC_AUDIT_EXPORTED: &str = "harvest.audit.exported";

/// Counter: this worker was fenced off a shard it is pinned to (issue #954).
///
/// Incremented once, immediately before the worker stops. A non-zero value in
/// the *promoted* region means a fleet was left pinned to a pre-failover epoch
/// and must be restarted. A non-zero value with no failover in progress means
/// someone bumped a generation on a healthy shard. Both are page-worthy and
/// neither is self-healing. Labelled `{shard}`.
pub const METRIC_SHARD_FENCED: &str = "harvest.shard.fenced";

/// Gauge: current number of entries in the dead letter queue.
pub const METRIC_DLQ_ENTRIES: &str = "harvest.dlq.entries";

/// Gauge: cumulative hints the dispatch background publisher has dropped
/// because its bounded queue was full (issue #1429).
///
/// A dropped hint costs latency, not correctness: the row stays `PENDING`
/// and the reconcile sweep republishes it. A sustained non-zero rate means
/// the publisher queue is undersized for the enqueue rate.
pub const METRIC_DISPATCH_DROPPED_HINTS: &str = "harvest.dispatch.dropped_hints";

/// Gauge: cumulative notifications this process has lost to an error
/// (issue #1796).
///
/// A failed send counts once for each merged wake. A dropped or rejected note
/// counts once. A lost notification costs latency, not work. Polling finds
/// the row.
/// A sustained non-zero rate means the post-commit notify path is unhealthy.
pub const METRIC_NOTIFY_SEND_FAILURES: &str = "harvest.notify.send_failures";

/// Gauge: the largest `pg_notification_queue_usage()` that a live notify
/// sender read last, from `0.0` to `1.0` (issue #1796).
///
/// Postgres rejects a `NOTIFY` when this queue is full. A value that stays
/// high means a listener does not drain its notifications.
pub const METRIC_NOTIFY_QUEUE_USAGE: &str = "harvest.notify.queue_usage";

/// Gauge: `1` while a task queue is paused by an operator, `0` once it resumes
/// (issue #619).
///
/// Emitted by the queue-pause sampler in `worker.rs` on the worker's poll
/// cadence, labelled `{queue}`. Cardinality is bounded by the number of
/// distinct queue names the fleet paused within a process lifetime. A resumed
/// queue is zero-filled for one cycle, so the series drops to `0` and does not
/// go stale at `1`. Per ADR-0001 §7, `execution.id` is never a label.
///
/// `max by (queue) (harvest_queue_paused) > 0` is the "a hold is in effect"
/// signal. Pair it with the Prometheus `for:` duration to alert on a pause
/// that was left on too long.
pub const METRIC_QUEUE_PAUSED: &str = "harvest.queue.paused";

/// Gauge: `1` while a cost signal holds the deferrable activity types of a
/// worker, `0` while it does not (autumn#1720).
///
/// A [`crate::cost_hold::CostHold`] sets it at the first claim and at each
/// change. It has no label. Only a worker with a cost hold sets it. Use
/// `max(harvest_cost_hold)` to see whether any replica holds work.
pub const METRIC_COST_HOLD: &str = "harvest.cost.hold";

/// Gauge: `1` per queue where this worker has an empty `build_id` and the
/// queue has a build policy (issue #1805). Such a worker cannot claim pinned
/// runs. Label: `queue`.
pub const METRIC_WORKER_EMPTY_BUILD_POLICY: &str = "harvest.worker.empty_build_policy";

/// Counter: incremented once per dead-letter entry processed by an operator
/// redrive (issue #510). Labelled `{queue, outcome}` where `outcome` is one of
/// `redriven` / `skipped` / `failed`.
pub const METRIC_DLQ_REDRIVEN: &str = "harvest.dlq.redriven";

/// Counter: incremented each time a scheduled run is dispatched.
pub const METRIC_SCHEDULE_RUNS: &str = "harvest.schedule.runs";

/// Counter: incremented each time a scheduled run is skipped.
pub const METRIC_SCHEDULE_SKIPPED: &str = "harvest.schedule.skipped";

/// Counter: incremented when a completion trigger fires (issue #517).
///
/// Attributes: `trigger`, `outcome` (`started` | `skipped` | `deduped` |
/// `validation_failed` | `payload_too_large`).
pub const METRIC_COMPLETION_TRIGGER_FIRED: &str = "harvest.completion_trigger.fires";

/// Counter: a completion trigger's output guard skipped a fire (issue #810).
///
/// Deliberately a **separate** counter from
/// [`METRIC_COMPLETION_TRIGGER_FIRED`], whose `outcome="skipped"` already
/// means "workflow-id reuse dedupe at start" — do not overload.
///
/// Attributes: `trigger`, `reason` (`condition_unmet` | `condition_invalid` |
/// `terminal_states_invalid`).
pub const METRIC_COMPLETION_TRIGGER_SKIPPED: &str = "harvest.completion_trigger.skipped";

/// Counter: incremented each time `POST /admin/schedules/{id}/trigger` fires a
/// one-off run (issue #343).
///
/// Labels: `schedule.name` (low-cardinality), `outcome` (`"fired"` or
/// `"skipped_overlap"` or `"rejected_paused"`).
pub const METRIC_SCHEDULE_MANUAL_TRIGGER: &str = "harvest.schedule.manual_trigger";

/// Counter: incremented when a schedule decision write fails due to a database error.
pub const METRIC_SCHEDULE_DECISION_WRITE_FAILED: &str = "harvest.schedule.decision_write_failed";

/// Counter: number of rows deleted by the retention janitor in one tick.
pub const METRIC_RETENTION_DELETED: &str = "harvest.retention.deleted";

/// Counter: number of execution summaries garbage-collected by the summary
/// retention GC pass (issue #752).
///
/// A distinct member of the retention metric family from
/// `harvest.retention.deleted` (history rows), so operators can separate the
/// two tiers. Labeled by the low-cardinality `workflow` registry key.
pub const METRIC_SUMMARY_DELETED: &str = "harvest.retention.summary_deleted";

/// Counter: inert per-tenant rate-limit buckets collected by the idle-bucket GC
/// pass (issue #1127).
///
/// Labeled by [`METRIC_LABEL_RATE_LIMIT_FAMILY`](super::METRIC_LABEL_RATE_LIMIT_FAMILY) — `dyn-rate` or
/// `start-throttle` — and **never** by the bucket key. The key has unbounded
/// cardinality, one value per tenant, forever. That is why these buckets need
/// collecting at all. A label by key trades an unbounded table for an
/// unbounded metric series. Per-key bucket state stays
/// observable through `GET /admin/rate-limits`, matching the same decision made
/// for the per-key gauges (issue #699) and for `harvest.codec.reencrypted`
/// (issue #948).
pub const METRIC_RATE_LIMIT_BUCKETS_DELETED: &str = "harvest.retention.rate_limit_buckets_deleted";

/// Counter: terminal `harvest_task_queue` rows deleted by the terminal-task
/// janitor (issue #1811).
///
/// Labeled by [`METRIC_LABEL_STATE`](super::METRIC_LABEL_STATE): `COMPLETED`, `FAILED` or `CANCELLED`.
/// Real deletes only, never a `dry_run` preview.
pub const METRIC_TERMINAL_TASKS_DELETED: &str = "harvest.retention.terminal_tasks_deleted";

/// Counter of payload blobs the orphan sweep handled (issue #2123), labeled
/// `store.id` and `outcome` (`found` / `deleted` / `failed`).
pub const METRIC_PAYLOAD_ORPHANS: &str = "harvest.retention.payload_orphans";
