//! Metric names of mutexes, the canary, payloads, admission, load shedding,
//! rate limits, retry budgets, schedules, webhooks, connectors, sessions,
//! scanners, the decision owner, signals and updates.

/// Histogram: wall-clock seconds a workflow waited to acquire a durable mutex,
/// from request (enqueued as a waiter) to grant (issue #691).
///
/// Labeled by `workflow` (workflow type name) only. The lock key is
/// high-cardinality (often tenant/entity input), so per ADR-0001 §7 it is
/// deliberately **not** a metric label. `execution.id` stays span-only.
pub const METRIC_MUTEX_WAIT: &str = "harvest.mutex.wait_duration";

/// Histogram: wall-clock seconds a durable mutex was held, from grant to
/// release (issue #691).
///
/// Labeled by `workflow` (workflow type name) only — the lock key is
/// deliberately **not** a label (ADR-0001 §7). `execution.id` stays span-only.
pub const METRIC_MUTEX_HELD: &str = "harvest.mutex.held_duration";

/// Gauge: the FIFO waiter-queue length of a durable mutex key when a grant is
/// made (issue #691).
///
/// This is the contention depth: the number of workflows that wait on the key.
///
/// Labeled by `workflow` (workflow type name) only — the lock key is
/// deliberately **not** a label (ADR-0001 §7). `execution.id` stays span-only.
pub const METRIC_MUTEX_CONTENTION: &str = "harvest.mutex.contention_depth";

/// Histogram: wall-clock seconds a synthetic liveness-canary probe took from
/// start-requested to terminal completion (issue #796).
///
/// This is the built-in end-to-end pipeline probe, **distinct from the #512
/// replay canary** (which validates code changes). Recorded only when a canary
/// run reaches terminal completion; a timed-out probe increments
/// [`METRIC_CANARY_FAILURE`] instead.
///
/// Labeled by `queue` (the probed task queue) and `shard` (the writable shard
/// the probe ran on). Per ADR-0001 §7, `execution.id` is never a label.
pub const METRIC_CANARY_ROUNDTRIP: &str = "harvest.canary.roundtrip";

/// Counter: incremented once each time a synthetic liveness-canary probe
/// reaches terminal completion (issue #796).
///
/// Labeled by `queue` and `shard`. `execution.id` stays span-only per the
/// cardinality rule (ADR-0001 §7).
pub const METRIC_CANARY_SUCCESS: &str = "harvest.canary.success";

/// Counter: incremented once each time a synthetic liveness-canary probe fails
/// (issue #796).
///
/// A failure is a probe that did not reach terminal completion within its
/// per-probe timeout, or that terminated in a non-completed state.
///
/// Labeled by `queue` and `shard`. `execution.id` stays span-only per the
/// cardinality rule (ADR-0001 §7).
pub const METRIC_CANARY_FAILURE: &str = "harvest.canary.failure";

/// Histogram: observed payload size in bytes at each write boundary (issue #252).
///
/// Emitted for every payload written to `harvest_events`, regardless of whether
/// it was accepted or rejected. Labeled with:
/// - `payload.kind`: the [`PayloadKind`] variant (e.g. `"ActivityInput"`)
/// - `workflow.type`: the workflow type name
/// - `activity.name`: the activity name (label omitted when not applicable)
///
/// Per ADR-0001 §7, `execution.id` is span-only and must never appear here.
///
/// [`PayloadKind`]: crate::error::PayloadKind
pub const METRIC_PAYLOAD_BYTES: &str = "harvest.payload.bytes";

/// Counter: incremented each time a payload is rejected because it exceeds the
/// configured size cap (issue #252).
///
/// Labeled with `payload.kind` and `workflow.type`. Incrementing once per
/// rejection event (not per byte) so operators can alert on rejection rate.
///
/// Per ADR-0001 §7, `execution.id` is span-only.
pub const METRIC_PAYLOAD_REJECTED: &str = "harvest.payload.rejected";

/// Counter + bytes measure: a payload-bearing field was offloaded to an external
/// [`PayloadStore`](crate::payload_store::PayloadStore) via claim-check (issue #524).
///
/// Incremented once per offloaded field. The increment value is the **byte
/// length** of the offloaded payload. So operators get both an offload rate
/// (count of events) and total bytes offloaded.
///
/// Labels: `payload.field` (the event field name, e.g. `"output"`), `store.id`.
/// Per ADR-0001 §7, `execution.id` is span-only and must never appear here.
pub const METRIC_PAYLOAD_OFFLOADED: &str = "harvest.payload.offloaded";

/// Histogram: wall-clock seconds to fetch an offloaded payload back from the
/// external store on read/replay (issue #524).
///
/// Labels: `store.id`. Per ADR-0001 §7, `execution.id` is span-only.
pub const METRIC_PAYLOAD_OFFLOAD_FETCH_DURATION: &str = "harvest.payload.offload_fetch_duration";

/// Counter: incremented each time a new workflow start is blocked by an
/// active admission gate (issue #377).
///
/// Labels:
///   - `"scope_kind"` — the gate's scope kind (`"fleet"`, `"workflow_name"`,
///     `"queue"`, `"shard_id"`, or `"owner"`).
///   - `"reason_hash"` — first 8 chars of a stable SHA-256 of the reason
///     string to bound cardinality while preserving debuggability.
///
/// Per ADR-0001 §7, `execution.id` and `gate_id` are never metric labels.
pub const METRIC_ADMISSION_BLOCKED: &str = "harvest.admission.blocked";

/// Gauge: current number of active admission gates.
pub const METRIC_ADMISSION_GATES_ACTIVE: &str = "harvest.admission.gates_active";

/// Counter: a fresh workflow start was rejected, because its resolved
/// per-tenant [`crate::quota::QuotaPolicy`] key is at or over a declared cap
/// (issue #946).
///
/// It also counts each LLM step that an LLM budget refuses (issue #1997).
///
/// Labels:
///   - `"workflow"` (= [`METRIC_LABEL_WORKFLOW`](super::METRIC_LABEL_WORKFLOW)) — the workflow type name.
///   - `"resource"` (= [`METRIC_LABEL_RESOURCE`](super::METRIC_LABEL_RESOURCE)) — which cap was exhausted,
///     per [`crate::quota::QuotaResource::as_str`]. A start rejection gives
///     `"active_executions"`, `"history_bytes"` or `"dead_letters"`. An LLM
///     refusal gives `"run_llm_tokens"`, `"run_llm_cost_usd_micros"`,
///     `"tenant_llm_tokens"` or `"tenant_llm_cost_usd_micros"`.
///
/// The *resolved tenant key* is deliberately **not** a label — it is
/// caller/tenant-controlled input and would be unbounded cardinality.
/// `GET /admin/quotas` surfaces per-key usage-vs-quota instead. The admission
/// gate does the same: it keeps its per-key detail off
/// `harvest.admission.blocked` and exposes it through the equivalent read
/// route. Per ADR-0001 §7,
/// `execution.id` is never a label here either.
pub const METRIC_QUOTA_REJECTED: &str = "harvest.quota.rejected";

/// Counter: incremented by the number of `harvest_events` rows the lazy
/// payload-codec re-encryption sweep rewrote onto the active key (issue #948).
///
/// Label:
///   - `"shard"` (= [`METRIC_LABEL_SHARD`](super::METRIC_LABEL_SHARD)) — the shard swept.
///
/// The **codec key id is deliberately not a label.** Key ids are
/// operator-chosen and accumulate over the life of a deployment. A key label
/// would grow a new series on every rotation and never retire the old ones.
/// Per-key rows-remaining is instead surfaced by `GET /admin/codec/rotation`,
/// mirroring how `harvest.quota.rejected` (#946) keeps its per-key detail on the
/// equivalent admin read.
///
/// `rate(harvest_codec_reencrypted_total{shard="..."}[5m]) == 0` while
/// `GET /admin/codec/rotation` still reports rows remaining under a retired key
/// is the alerting shape for "the rotation has stalled".
pub const METRIC_CODEC_REENCRYPTED: &str = "harvest.codec.reencrypted";

/// Counter: incremented each time a start producer that is **exempt-by-design**
/// from the admission gate relays a workflow start (issue #618).
///
/// Label:
///   - `"producer"` (= [`METRIC_LABEL_PRODUCER`](super::METRIC_LABEL_PRODUCER)) — the exempt producer's
///     bounded label (e.g. `"outbox"`), from
///     [`crate::admission_gate::StartProducer::as_str`].
///
/// This makes every intentional gate bypass observable so an operator can see
/// in real time whether anything is slipping the gate. Per ADR-0001 §7,
/// `execution.id` is never a metric label.
pub const METRIC_ADMISSION_BYPASSED: &str = "harvest.admission.bypassed";

/// Counter: the TLS key exchanges of this process, per class (issue #2920).
///
/// Label:
///   - `"class"` (= [`METRIC_LABEL_CLASS`](super::METRIC_LABEL_CLASS)) — `post_quantum`,
///     `classical` or `refused`.
///
/// A periodic sampler sets the running totals of `pq_tls::kx_stats`.
/// A `classical` rate above zero shows a process that still falls back to a
/// classical key exchange. A `refused` rate shows the `require-pq` policy at work.
pub const METRIC_TLS_KEY_EXCHANGE: &str = "harvest.tls.key_exchange";

/// Gauge: 1 while a queue sheds new starts, 0 otherwise (issue #1794).
///
/// Label:
///   - `"queue"` (= [`METRIC_LABEL_QUEUE`](super::METRIC_LABEL_QUEUE)) — a queue with a load-shed policy.
///
/// The sampler sets it for every configured queue on every successful sample.
pub const METRIC_LOAD_SHED_ACTIVE: &str = "harvest.load_shed.active";

/// Counter: one per new start that load shedding refused (issue #1794).
///
/// Label:
///   - `"queue"` (= [`METRIC_LABEL_QUEUE`](super::METRIC_LABEL_QUEUE)) — the shed queue.
pub const METRIC_LOAD_SHED_REJECTED: &str = "harvest.load_shed.rejected";

/// Counter: one per build ramp that the ramp guard aborted (issue #1814).
///
/// Labels:
///   - `"queue"` (= [`METRIC_LABEL_QUEUE`](super::METRIC_LABEL_QUEUE)) — the queue of the ramp.
///   - `"reason"` (= [`METRIC_LABEL_REASON`](super::METRIC_LABEL_REASON)) — `"failure_rate"`,
///     `"nd_block_rate"` or `"unreported"`, from
///     `ramp_guard::RampAbortReason::as_str`.
pub const METRIC_BUILD_RAMP_ABORTED: &str = "harvest.build.ramp_aborted";

/// Counter: one per request the API rate limiter refused with `429` (issue
/// #1827).
///
/// Labels:
///   - `"route_class"` (= [`METRIC_LABEL_ROUTE_CLASS`](super::METRIC_LABEL_ROUTE_CLASS)) — `"mutating"` or
///     `"read"`.
///   - `"client_kind"` (= [`METRIC_LABEL_CLIENT_KIND`](super::METRIC_LABEL_CLIENT_KIND)) — `"token"`, `"ip"`,
///     `"unknown"` or `"overflow"`.
///
/// The token id and the client address are never labels.
pub const METRIC_API_RATE_LIMITED: &str = "harvest.api.rate_limited";

/// Gauge: current available tokens in a rate limit bucket.
pub const METRIC_RATE_LIMIT_TOKENS_AVAILABLE: &str = "harvest.rate_limit.tokens_available";

/// Gauge: refill rate (tokens per second) for a rate limit bucket.
pub const METRIC_RATE_LIMIT_REFILL_RATE: &str = "harvest.rate_limit.refill_rate";

/// Counter: incremented when a task claim is throttled/skipped due to rate limiting.
pub const METRIC_RATE_LIMIT_THROTTLED: &str = "harvest.rate_limit.throttled";

/// Gauge: tokens left in the retry budget of one activity type (issue #1793).
///
/// Labeled by `activity`. The budget registry sets it after every bucket
/// access, under the bucket lock. It does not follow the time refill between
/// accesses.
pub const METRIC_RETRY_BUDGET_AVAILABLE: &str = "harvest.retry.budget.available";

/// Counter: retries that the retry budget deferred (issue #1793).
///
/// Labeled by `activity`. Prometheus exports it as
/// `harvest_retry_budget_exhausted_total`.
pub const METRIC_RETRY_BUDGET_EXHAUSTED: &str = "harvest.retry.budget.exhausted";

/// Gauge: the adaptive concurrency limit of one activity type (issue #1836).
///
/// Labeled by `activity`. It is the cap on in-flight attempts on one worker.
/// The limit registry sets it after every change, under its lock.
pub const METRIC_ACTIVITY_CONCURRENCY_LIMIT: &str = "harvest.activity.concurrency_limit";

/// Gauge: in-flight attempts of one activity type that hold an adaptive
/// limit slot (issue #1836).
///
/// Labeled by `activity`. When it equals the limit, the worker claims no
/// more tasks of that type.
pub const METRIC_ACTIVITY_CONCURRENCY_IN_FLIGHT: &str = "harvest.activity.concurrency_in_flight";

/// Gauge: the no-load handler latency estimate of one activity type, in
/// seconds (issue #1836).
///
/// Labeled by `activity`. The adaptive limit compares the mean latency of
/// each window with it. A probe clears it. The gauge keeps its last value
/// until the probe window closes.
pub const METRIC_ACTIVITY_LATENCY_BASELINE: &str = "harvest.activity.latency_baseline_seconds";

/// Counter: claimed attempts that the adaptive limit deferred (issue #1836).
///
/// Labeled by `activity`. The claim skips a type at its cap, so this counts
/// only the claims that raced past the cap. A steady rate means churn.
/// Prometheus exports it as `harvest_activity_concurrency_deferred_total`.
pub const METRIC_ACTIVITY_CONCURRENCY_DEFERRED: &str = "harvest.activity.concurrency_deferred";

/// Counter: incremented on each scheduler tick-loop fire attempt for a due schedule slot.
///
/// Labels:
/// - `schedule` — the workflow or DAG name (low-cardinality).
/// - `outcome` — one of:
///   - `"claimed"` — this replica atomically claimed the slot and will fire it.
///   - `"lost_race"` — another replica already holds a live claim for this
///     slot; this replica skips it without firing.
///
/// Use this metric in Grafana or your alert stack to verify three things.
/// Contention happens, claims are exclusive, and no replica silently dominates
/// the fire path. See `docs/runbooks/ha-deployment.md` for thresholds.
pub const METRIC_SCHEDULE_FIRE_ATTEMPTS: &str = "harvest.schedule.fire_attempts";

/// Counter emitted once each time a schedule is automatically paused after
/// `consecutive_failure_limit` consecutive execution failures (issue #360).
///
/// Labels:
///   - `"schedule"` — the workflow name bound to the schedule.
///
/// Alert threshold: `harvest_schedule_auto_paused_total > 0` over any 5-minute
/// window. Each auto-pause event means operator action is required to resume.
pub const METRIC_SCHEDULE_AUTO_PAUSED: &str = "harvest.schedule.auto_paused";

/// Gauge: per-schedule overdue flag (issue #696).
///
/// `1` when an *active* schedule is overdue to fire relative to its own cadence
/// (`now − next_run_at > grace`, where `grace = cadence step + jitter +
/// scheduler tick interval`), `0` otherwise.
///
/// Labels:
///   - `"kind"` — `"workflow"` or `"dag"` (bounded).
///   - `"name"` — the registered workflow or DAG name (low-cardinality). Per
///     ADR-0001 §7 the schedule/execution id is NEVER a label.
///
/// Emitted per schedule by the periodic background sampler
/// `scheduler::sample_overdue_schedules`. It runs per shard on the worker
/// monitoring cadence. It is independent of the scheduler tick, so a wedged
/// tick does not suppress its own health signal. Intentionally-not-firing
/// schedules (`is_paused`, `auto_paused_at`, `Schedule::Manual`,
/// `end_at`/`max_runs` exhausted) and at-capacity schedules report `0`. The
/// sampler re-emits every pass, `0` included for recovered/healthy schedules,
/// so the gauge stays fresh. The series of a *deleted* schedule goes stale,
/// because no registry resets it. That is the standard gauge property. Two
/// schedules that share a `name` aggregate on the gauge (overdue if either is
/// overdue).
///
/// Alert on `max by (kind, name) (harvest_schedule_overdue) > 0` — a precise
/// per-schedule threshold that names the wedged schedule, replacing the fragile
/// absence-of-`harvest.schedule.runs` inference.
pub const METRIC_SCHEDULE_OVERDUE: &str = "harvest.schedule.overdue";

/// Gauge: count of *in-flight* (RUNNING/SUSPENDED) executions whose durable
/// event history has grown past the configured soft
/// `continue_as_new_threshold` (issue #493).
///
/// Labeled by `workflow` (workflow type name). `execution.id` MUST NOT appear
/// here (ADR-0001 §7 cardinality rule).
///
/// Sampled on the same cadence as `harvest.queue.depth` (the
/// `spawn_queue_depth_sampler` interval). A non-zero value means at least one
/// in-flight workflow is accumulating history faster than its author drains it
/// via `continue_as_new`. Alert on sustained non-zero values so the operator
/// can nudge the author or enable `max_workflow_history_events`.
pub const METRIC_WORKFLOW_HISTORY_OVERSIZED: &str = "harvest.workflow.history_oversized";

/// Gauge: count of currently-*active* workflow executions, grouped by workflow
/// type and lifecycle state (issue #770).
///
/// Labels:
/// - `workflow` (= [`METRIC_LABEL_WORKFLOW`](super::METRIC_LABEL_WORKFLOW)): the workflow type name
///   (bounded — one per registered `#[workflow]`).
/// - `state` (= [`METRIC_LABEL_STATE`](super::METRIC_LABEL_STATE)): the active lifecycle state, one of
///   exactly two bounded values — `"running"` or `"paused"` (issue #383).
///
/// `execution.id` MUST NOT appear here (ADR-0001 §7 cardinality rule); total
/// series cardinality is bounded by `workflow_types × 2`.
///
/// Sourced from a shard-local `COUNT(*) … GROUP BY (workflow_name, state)
/// WHERE state IN ('RUNNING','PAUSED')` and summed across every shard of the
/// worker's `ShardedDbPool`. Sampled on the same cadence as
/// `harvest.queue.depth`. A non-zero value is the live in-progress population;
/// a steady rise while `harvest.workflow.terminal` stays flat signals a leak
/// or backlog. `nd_blocked` runs stay `RUNNING` (issue #603) and so count
/// under `state="running"`; there is no separate state for them.
pub const METRIC_WORKFLOW_ACTIVE: &str = "harvest.workflow.active";

/// Counter: incremented on every request that reaches an inbound webhook
/// receiver route, regardless of outcome (issue #344).
///
/// Labels: `path` and `outcome` (= [`METRIC_LABEL_OUTCOME`](super::METRIC_LABEL_OUTCOME), one of the
/// bounded values of [`WebhookOutcome`](super::WebhookOutcome)). `path` is the registered
/// `#[webhook(path = ...)]` binding. It is a closed set fixed at
/// `HarvestPlugin::build` time, so cardinality is bounded by construction per
/// ADR-0001 §7. `execution.id` is never a label here — it stays span-only.
pub const METRIC_WEBHOOK_RECEIVED: &str = "harvest.webhook.received";

/// Counter: incremented every time an inbound webhook request is rejected (issue #344).
///
/// Rejection reasons: signature/timestamp/replay verification failure,
/// payload parse failure, a mapping function rejection, or a missing
/// idempotency key.
///
/// Labels: `path` and `outcome`, same bounded contract as
/// [`METRIC_WEBHOOK_RECEIVED`]. `outcome` is never `"accepted"` on this
/// counter.
pub const METRIC_WEBHOOK_REJECTED: &str = "harvest.webhook.rejected";

/// Counter: incremented once for **every** message a broker event-source
/// connector pulls off its topic/queue, before any mapping or dispatch is
/// attempted (issue #944).
///
/// Labels: `source` (= [`METRIC_LABEL_SOURCE`](super::METRIC_LABEL_SOURCE), the operator-declared binding
/// name — a closed set fixed at `HarvestPlugin::build` time, exactly like the
/// webhook receiver's `path`). Per ADR-0001 §7 the message key, partition and
/// offset are **never** labels: they are unbounded broker-supplied values, so
/// they stay span-/log-only.
pub const METRIC_CONNECTOR_RECEIVED: &str = "harvest.connector.received";

/// Counter: incremented once per connector message that reached a terminal
/// disposition (issue #944).
///
/// Labels: `source` (= [`METRIC_LABEL_SOURCE`](super::METRIC_LABEL_SOURCE)) and `outcome`
/// (= [`METRIC_LABEL_OUTCOME`](super::METRIC_LABEL_OUTCOME), one of [`ConnectorOutcome`](super::ConnectorOutcome)'s bounded values).
/// Never labeled by message coordinates (ADR-0001 §7).
pub const METRIC_CONNECTOR_DISPATCHED: &str = "harvest.connector.dispatched";

/// Counter: incremented once per connector message dead-lettered (issue #944).
///
/// A message is dead-lettered when it is malformed, deterministically refused
/// by the target, or rejected by the mapping function past the poison
/// threshold.
///
/// Labels: `source` (= [`METRIC_LABEL_SOURCE`](super::METRIC_LABEL_SOURCE)) and `reason`
/// (= [`METRIC_LABEL_REASON`](super::METRIC_LABEL_REASON), one of [`PoisonReason`](super::PoisonReason)'s bounded values).
pub const METRIC_CONNECTOR_POISONED: &str = "harvest.connector.poisoned";

/// Gauge: the broker-reported consumer lag for a connector source, sampled on
/// each poll cycle for the adapters whose client exposes it (issue #944).
///
/// Labels: `source` (= [`METRIC_LABEL_SOURCE`](super::METRIC_LABEL_SOURCE)). Adapters that cannot report
/// lag simply never emit this gauge.
pub const METRIC_CONNECTOR_LAG: &str = "harvest.connector.lag";

/// Counter: incremented once per worker-session acquisition attempt (issue
/// #606), i.e. once per `ctx.create_session(...)` call.
///
/// Labels: `queue` (the session's target task queue) and `outcome` (=
/// [`METRIC_LABEL_OUTCOME`](super::METRIC_LABEL_OUTCOME), one of [`SessionAcquisitionOutcome`](super::SessionAcquisitionOutcome)'s bounded
/// values: `acquired`/`timed_out`/`broken`). Per ADR-0001 §7, `execution.id`
/// is never a label -- a session's identity stays span-/log-only here.
pub const METRIC_SESSION_ACQUISITION: &str = "harvest.session.acquisition";

/// Counter: one background control-loop iteration completed (issue #797).
///
/// Incremented **unconditionally at the end of every iteration** of each
/// background scanner. That includes iterations that found no work and
/// iterations whose pass returned an error. That unconditional emission is
/// the whole point. The pre-existing loop metrics
/// ([`METRIC_RETENTION_DELETED`](super::METRIC_RETENTION_DELETED), [`METRIC_SCHEDULE_FIRE_ATTEMPTS`], the
/// timeout/SLA/quarantine counters) only fire when there is work to do. So a
/// healthy idle loop and a wedged one both read zero. Here a **flat-lined
/// counter is itself the wedge signal**, and a wedged loop is detectable
/// within `2 ×` its poll interval.
///
/// Labeled by `scanner` (= [`METRIC_LABEL_SCANNER`](super::METRIC_LABEL_SCANNER)) whose value set is
/// bounded by construction to the seven
/// [`Scanner`](crate::scanner_health::Scanner) variants. Per ADR-0001 §7,
/// `execution.id` is never a label — these are process-level control loops
/// and carry no execution identity at all.
///
/// Alert on the *rate*, not the value:
/// `rate(harvest_scanner_tick_total[5m]) == 0`. The companion in-process
/// last-tick registry is surfaced by the `scanner_liveness` check in
/// `GET /admin/preflight` for deployments without a metrics pipeline.
pub const METRIC_SCANNER_TICK: &str = "harvest.scanner.tick";

/// Counter: one per-shard scanner tick that reached the database, by role
/// (issue #1795).
///
/// Labels: `scanner`, `shard`, and `role`. A `role` is one of:
///
/// - `leader`: this replica holds the lease and ran the pass.
/// - `standby`: another replica holds the lease. This replica skipped the
///   pass.
/// - `unelected`: election is off. This replica ran the pass.
/// - `fail_open`: the lease query failed. This replica ran the pass anyway.
///
/// The sum of the three running roles across the fleet is the scan load.
/// The `role` label is [`METRIC_LABEL_ROLE`](super::METRIC_LABEL_ROLE).
pub const METRIC_SCANNER_PASS: &str = "harvest.scanner.pass";

/// Counter: a decision commit failed its owner fence (issue #2251).
///
/// Label: `shard`. Each sample is one decision that wrote nothing. The
/// worker unloads the partition when the fenced tenure is still current. It
/// re-pends the task when it still holds the claim. A steady rate points to
/// lease flaps or a frozen owner. See ADR 0009 decision 7.
pub const METRIC_DECISION_OWNER_FENCED: &str = "harvest.decision_owner.fenced";

/// Counter: a foreign write woke the owner of its partition (issue #2253).
///
/// Labels: `shard` and `kind`. The kind is `wake` for a plain wake, or
/// `evict` for a state change that dropped a cache entry. A steady `evict`
/// rate points to operator actions or foreign terminals. See ADR 0009.
pub const METRIC_DECISION_OWNER_WOKEN: &str = "harvest.decision_owner.woken";

/// Counter: a pool acquire hit its bound (issue #1788).
///
/// Labelled `{site}`: `claim` or `heartbeat_flush`. A steady rate means the
/// pool is too small or a connection is stuck. See
/// `docs/operations/postgres-timeouts.md`.
pub const METRIC_DB_POOL_ACQUIRE_TIMEOUT: &str = "harvest.db.pool_acquire_timeout";

/// Counter: a claim got no claim slot, so it sent no claim statement.
///
/// Labelled `{shard}`, the shard of the claim target. It counts only while
/// `WorkerConfig::claim_slots_per_shard` is set. A steady rate on one shard
/// means that the fleet runs more claim loops than the shard has slots.
pub const METRIC_DB_CLAIM_SLOT_MISS: &str = "harvest.db.claim_slot_miss";

/// Counter: Postgres aborted a transaction and the engine ran it again
/// (issue #1822).
///
/// Labelled `{site, reason}`. `site` is `persist`, `workflow_task`, `claim`
/// or `scanner`. `reason` is `deadlock` (`40P01`) or `serialization_failure`
/// (`40001`). A steady `deadlock` rate points to a lock-order defect. See the
/// lock-order table in `docs/architecture.md`.
pub const METRIC_DB_TRANSACTION_RETRY: &str = "harvest.db.transaction_retry";

/// Counter: a transaction still hit a conflict abort after its last retry
/// (issue #1822).
///
/// Labelled `{site, reason}` like [`METRIC_DB_TRANSACTION_RETRY`]. The error
/// then reaches the caller, so any non-zero rate needs attention.
pub const METRIC_DB_TRANSACTION_RETRY_EXHAUSTED: &str = "harvest.db.transaction_retry_exhausted";

/// Counter: an activity heartbeat flush failed (issue #1788).
///
/// Labelled `{reason}`: `acquire_timeout`, `acquire_error` or `write_error`.
/// The flusher keeps the payload and tries again on the next tick. A run of
/// failures can let `heartbeat_timeout` fire on a healthy activity.
pub const METRIC_HEARTBEAT_FLUSH_FAILED: &str = "harvest.heartbeat.flush_failed";

/// Counter: a `SignalReceived` event was durably delivered into a workflow's
/// history and promoted to a live workflow-task wake (issue #684).
///
/// Emitted once per delivered signal at the single durable-delivery choke
/// point (`ingest_due_timers_and_signals`, live worker path only — never on
/// replay). Labeled by `workflow` (workflow name) and `queue` (task queue),
/// both bounded.
///
/// **The signal `name` is deliberately NOT a label (issue #684).**
/// Signals are delivered via the free-form route
/// `POST /workflows/{id}/signal/{signal_name}`. The `signal_name` path segment
/// is caller-controlled. Unlike activity names or `#[update]` handler names, it
/// has no declared registry to bound it. A caller using per-entity / dynamic
/// signal names would create unbounded metric series, violating the ADR-0001 §7
/// cardinality contract. Per-signal-name diagnostics are out of scope for this
/// slice (use the per-workflow stack / open-awaitables API). `execution.id` is
/// span-only per ADR-0001 §7 and must never appear here.
pub const METRIC_SIGNAL_RECEIVED: &str = "harvest.signal.received";

/// Counter: a delivered `SignalReceived` was never consumed at a terminal
/// outcome (issue #684).
///
/// "Never consumed" means that no `wait_for_signal`/`receive_signal` and no
/// push handler claimed it. The check runs when the run reaches a **Completed
/// or Failed** terminal outcome via the worker drive.
///
/// The executor computes the consumed-set in its terminal arms, the only place
/// the driven matcher exists. It is **carried out on the terminal
/// [`WorkflowOutcome`](crate::executor::WorkflowOutcome)**. The **worker**
/// emits this counter from that map **post-commit, in its `Persisted` arm**.
/// That is the same discipline as
/// [`METRIC_UPDATE_COMPLETED`]/[`METRIC_UPDATE_FAILED`], so the counter
/// represents **durable terminal outcomes only**. That arm is reached only
/// after the persist transaction commits. It is downstream of the issue #603
/// ND-block gate (`Failed{nd:Some}` early-returns before persist) and of
/// `check_paused_and_park`. A claimed-then-paused race returns via
/// `ParkedPaused`, and a persist failure via the `Err` arm. Neither reaches the
/// emit. A retry/resume of such a discarded cycle therefore cannot double-count.
/// Signals excused by a lost signal-or-deadline race (issue #476) are never
/// counted. Labeled by `workflow`, `name`, and `queue`.
///
/// **Coverage scope — KNOWN LIMITATION (deliberate):** this is emitted only
/// from graceful `Completed`/`Failed` terminals reached through the workflow
/// drive. **Forced-failure / scanner terminal paths with an undrained signal
/// are NOT counted.** These are `TIMED_OUT`, `CANCELLED`, `TERMINATED`,
/// parent-close cascade, and history-cap failure
/// (`fail_workflow_for_history_cap`). They have no driven matcher to
/// reconstruct the consumed-set. A partial/inaccurate count on a watched SLO
/// metric is worse than none.
/// This notably **excludes the "stuck workflow that ignored a signal and then
/// timed out"** case: for that, watch [`METRIC_WORKFLOW_TIMEOUT`](super::METRIC_WORKFLOW_TIMEOUT) plus the
/// per-workflow stack API instead.
///
/// Labeled by `workflow` and `queue` only, both bounded. **The signal `name` is
/// deliberately NOT a label (issue #684).** The reason is the same
/// free-form-send-route / no-declared-registry one as for
/// [`METRIC_SIGNAL_RECEIVED`], and it is most acute here. The name of an
/// unhandled signal is by definition a mismatched / unlistened-for one. The
/// worker sums the terminal outcome's per-name unconsumed map and emits one
/// increment per unconsumed occurrence against the single `(workflow, queue)`
/// series. `execution.id` is span-only per ADR-0001 §7.
pub const METRIC_SIGNAL_UNHANDLED: &str = "harvest.signal.unhandled";

/// Counter: a workflow update was durably admitted (`UpdateAdmitted` appended)
/// (issue #684).
///
/// Emitted post-commit at the single admission choke point
/// (`store::admit_update_event`) for the HTTP, Vantage-UI, and update-with-start
/// paths. Labeled by `workflow` (workflow name) and `queue`. `execution.id` is
/// span-only per ADR-0001 §7.
///
/// **`name` is deliberately NOT a label — bounded by construction
/// (issue #684).** The raw route `POST /workflows/{id}/update/{name}` admits
/// ANY name. The validator lookup is best-effort, so an unregistered name
/// falls through and is durably admitted. A `name` label would let a
/// hostile/buggy caller create unbounded `admitted` series.
///
/// The terminal [`METRIC_UPDATE_COMPLETED`]/[`METRIC_UPDATE_FAILED`] counters
/// bound an unregistered name to the [`UNREGISTERED_UPDATE_NAME`] sentinel.
/// They use the handler-not-found *result* of the workflow. The admission site
/// cannot bound the name, because it cannot know whether a name resolves to a
/// handler. Imperatively-registered handlers (`ctx.register_update_handler`,
/// the common pattern) are not known until the workflow executes. A bound
/// against only the declarative `registry.update_handlers` would mislabel every
/// legitimate imperatively-registered update. So a dropped label is the only
/// way to bound the cardinality of this counter by construction. Per-name
/// update visibility lives on the post-resolution counters
/// `harvest.update.completed`/ `failed`/`rejected` instead.
pub const METRIC_UPDATE_ADMITTED: &str = "harvest.update.admitted";

/// Counter: a workflow update was rejected by its registered validator before
/// admission (a pre-admission `422`) (issue #684).
///
/// Emitted at the two durable validator-rejection sites (the `admit_update`
/// and `update_with_start` HTTP handlers). The `SQLite` runtime emits it when
/// a validator refuses an update before admission. Scope is deliberately limited to
/// **validator** rejections — non-`RUNNING`/paused admission-state conflicts
/// are surfaced as caller errors, not counted here. Labeled by `workflow` and
/// `name` (update name). `execution.id` is span-only per ADR-0001 §7.
pub const METRIC_UPDATE_REJECTED: &str = "harvest.update.rejected";

/// Counter: an admitted workflow update ran its handler to success
/// (`UpdateCompleted` appended) (issue #684).
///
/// Emitted post-commit in the worker's `Persisted` arm, exactly once per
/// completed update (the `RecordUpdateResult` command is produced once on live
/// execution). Labeled by `workflow`, `name` (update name), and `queue`. A
/// completed update always ran a real handler, so its `name` is inherently
/// bounded to the app's registered handler set (issue #684).
/// `execution.id` is span-only per ADR-0001 §7.
pub const METRIC_UPDATE_COMPLETED: &str = "harvest.update.completed";

/// Counter: an admitted workflow update's handler returned an error
/// (`UpdateFailed` appended) (issue #684).
///
/// Emitted post-commit in the worker's `Persisted` arm, exactly once per
/// failed update. Labeled by `workflow`, `name` (update name), and `queue`. The
/// `name` label is bounded (issue #684). A genuinely-unregistered name is
/// admitted via the free-form raw route with no matching handler. It fails the
/// handler lookup of the workflow with the exact
/// `"update handler '<name>' not found"` error. The worker buckets that error
/// to the [`UNREGISTERED_UPDATE_NAME`] sentinel. Every real handler
/// (declarative `#[update]` **or** imperative `ctx.register_update_handler`)
/// keeps its name. `execution.id` is span-only per ADR-0001 §7.
pub const METRIC_UPDATE_FAILED: &str = "harvest.update.failed";

/// Histogram: wall-clock seconds from an update's durable admission
/// (`UpdateAdmitted`) to its terminal result recording
/// (`UpdateCompleted`/`UpdateFailed`) (issue #781).
///
/// The admit→terminal latency companion to the `harvest.update.*` lifecycle
/// counters (issue #684). Emitted on the **same** post-commit best-effort path
/// as [`METRIC_UPDATE_COMPLETED`]/[`METRIC_UPDATE_FAILED`], through the shared
/// `collect_update_result_metrics`/`emit_update_result_metrics` telemetry helpers.
/// So it inherits their exactly-once-on-the-happy-path delivery semantics. A
/// crash after the persist commit but before the post-commit emit drops the
/// sample (at-most-once for that window, never a double-count).
///
/// Labeled by `workflow`, `name`, `queue`, and `outcome`. `name` is the update
/// name, bounded to the resolved handler set. An unregistered name maps to
/// [`UNREGISTERED_UPDATE_NAME`]. `outcome` is `"completed"`/`"failed"`.
/// Rejected updates never enter the histogram, as no handler runs. The admit
/// timestamp comes from the `UpdateAdmitted` event already in the loaded
/// history. The terminal time is `Timestamp::now()` at emit. It is clamped, so a
/// clock-skew negative delta records `0`, never a garbage value.
/// `execution.id`/`update_id` are span-only per ADR-0001 §7.
pub const METRIC_UPDATE_DURATION: &str = "harvest.update.duration";

/// Sentinel `name` label for a `harvest.update.failed` counter when the admitted
/// update name resolved to no handler (issue #684).
///
/// The raw route `POST /workflows/{id}/update/{name}` admits arbitrary,
/// caller-controlled names. An unregistered one fails the handler lookup of
/// the workflow with the exact `"update handler '<name>' not found"` error.
/// The worker buckets exactly that case to this sentinel. That keeps the
/// `name` label bounded to the real handler set of the app plus this one extra
/// series. It mislabels no legitimately-registered (declarative or imperative)
/// handler.
pub const UNREGISTERED_UPDATE_NAME: &str = "__unregistered__";

/// Sentinel `activity` label for [`METRIC_ACTIVITY_PAUSE_ACTIONS`](super::METRIC_ACTIVITY_PAUSE_ACTIONS) when the
/// paused name is not in this process's registered activity catalogue
/// (issue #807).
///
/// The pause routes deliberately accept an **unregistered** name. An operator
/// must be able to pre-pause an activity type before its worker fleet rolls
/// out. A paused-but-unregistered activity is a real hold that must remain
/// inspectable. So the raw name is caller-controlled free text. It is bounded
/// in *length* by `activity_pause::MAX_ACTIVITY_NAME_LEN`, but not in
/// *cardinality*, and ADR-0001 §7 forbids that as a metric label. A buggy
/// remediation loop that templates a tenant id into the name would mint
/// unbounded permanent series.
///
/// This sentinel buckets exactly that case. That keeps the label bounded to the
/// real activity set of the app plus this one extra series. It mislabels no
/// legitimately registered activity. The durable `harvest_activity_pauses` row
/// and the read API keep the raw name; only the metric label is bucketed. Same
/// shape and same reasoning as [`UNREGISTERED_UPDATE_NAME`].
pub const UNREGISTERED_ACTIVITY_NAME: &str = "__unregistered__";
