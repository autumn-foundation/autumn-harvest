//! Metric label keys.
//!
//! A `MetricsRecorder` implementation uses these keys, so a call site needs
//! no string literal. Each key is a short Prometheus-compatible name. The
//! forbidden label (`ATTR_EXECUTION_ID`) has no entry here. So no metric can
//! carry it by accident.

/// Metric label: the broker event-source binding name (issue #944).
///
/// A closed set fixed at `HarvestPlugin::build` time (one value per declared
/// binding), so it is bounded by construction. The topic/queue, partition,
/// offset and message key are deliberately **not** labels — they are
/// unbounded broker-supplied values (ADR-0001 §7).
pub const METRIC_LABEL_SOURCE: &str = "source";

/// Metric label: the workflow name.
pub const METRIC_LABEL_WORKFLOW: &str = "workflow";

/// Label: the bounded rate-limit key *family* (`dyn-rate` / `start-throttle`),
/// used by [`METRIC_RATE_LIMIT_BUCKETS_DELETED`](super::METRIC_RATE_LIMIT_BUCKETS_DELETED) in place of the unbounded
/// bucket key (issue #1127).
pub const METRIC_LABEL_RATE_LIMIT_FAMILY: &str = "family";
/// Metric label: the low-cardinality workflow type.
pub const METRIC_LABEL_WORKFLOW_TYPE: &str = "workflow.type";
/// Metric label: the activity name.
pub const METRIC_LABEL_ACTIVITY: &str = "activity";
/// Metric label: the activity name, dotted form used by circuit-breaker
/// counters (issue #369) to match the ADR-0001 `activity.name` attribute.
pub const METRIC_LABEL_ACTIVITY_NAME: &str = "activity.name";
/// Metric label: the task queue name.
pub const METRIC_LABEL_QUEUE: &str = "queue";
/// Metric label: task-queue row kind (`"workflow"` or `"activity"`) — bounded
/// by `CapabilityMissKind::as_str` (issue #804).
pub const METRIC_LABEL_TASK_TYPE: &str = "task_type";
/// Metric label: terminal outcome status (e.g. `"completed"`, `"failed"`).
pub const METRIC_LABEL_STATUS: &str = "status";
/// Metric label: lifecycle state.
///
/// `harvest.workflow.active` uses `"running"` / `"paused"` (issue #770).
/// `harvest.retention.terminal_tasks_deleted` uses the task states
/// `COMPLETED` / `FAILED` / `CANCELLED` (issue #1811).
pub const METRIC_LABEL_STATE: &str = "state";
/// Metric label: low-cardinality error class on failed activity records.
pub const METRIC_LABEL_ERROR_TYPE: &str = "error.type";
/// Metric label: whether a failure was flagged non-retryable.
pub const METRIC_LABEL_NON_RETRYABLE: &str = "non_retryable";
/// Metric label: the shard number.
pub const METRIC_LABEL_SHARD: &str = "shard";
/// Metric label: schedule kind (`"dag"` or `"workflow"`).
pub const METRIC_LABEL_KIND: &str = "kind";
/// Metric label: the schedule or DAG name.
pub const METRIC_LABEL_NAME: &str = "name";
/// Metric label: reason a scheduled run was skipped.
pub const METRIC_LABEL_REASON: &str = "reason";
/// Metric label: the concurrency group key.
pub const METRIC_LABEL_KEY: &str = "key";
/// Which per-tenant [`crate::quota::QuotaResource`] cap was exhausted
/// (issue #946): `"active_executions"`, `"history_bytes"`, `"dead_letters"`.
pub const METRIC_LABEL_RESOURCE: &str = "resource";
/// Metric label: the query handler name (`query.name`).
pub const METRIC_LABEL_QUERY: &str = "query.name";
/// Metric label: terminal outcome (e.g. `"delivered"`, `"failed"`).
pub const METRIC_LABEL_OUTCOME: &str = "outcome";
/// Metric label: reason code for external signal failure.
pub const METRIC_LABEL_REASON_CODE: &str = "reason_code";
/// Metric label: how many runs a key is over its declared concurrency limit
/// (issue #1197, item 2), bounded by `concurrency::SUPERSEDE_SCAN_LIMIT`.
pub const METRIC_LABEL_GAP: &str = "gap";
/// Metric label: the completion trigger ID (issue #517).
pub const METRIC_LABEL_TRIGGER: &str = "trigger";
/// Metric label: admission gate scope kind (issue #377).
pub const METRIC_LABEL_SCOPE: &str = "scope";
/// Metric label: the route class an API rate-limit bucket counts (issue #1827).
pub const METRIC_LABEL_ROUTE_CLASS: &str = "route_class";
/// Metric label: what identifies an API rate-limit client (issue #1827).
pub const METRIC_LABEL_CLIENT_KIND: &str = "client_kind";
/// Metric label: the in-process start producer (issue #618).
pub const METRIC_LABEL_PRODUCER: &str = "producer";
/// Metric label: the build ID of the worker.
///
/// The worker passes each value through [`build_id_label`](super::build_id_label), which caps the
/// cardinality (issue #1814). A custom recorder that forwards to another
/// recorder must forward the `*_for_build` methods too, or the build is lost.
pub const METRIC_LABEL_BUILD_ID: &str = "build_id";
/// `build_id` label value when the build is not known or is empty
/// (issue #1814).
pub const BUILD_ID_LABEL_NONE: &str = "none";
/// `build_id` label value for a build over the cap (issue #1814).
///
/// [`build_id_label`](super::build_id_label) uses it for a build after the first
/// [`MAX_BUILD_ID_LABELS`] distinct builds, and for a build id longer than
/// [`MAX_BUILD_ID_LABEL_LEN`] bytes.
pub const BUILD_ID_LABEL_OTHER: &str = "__other__";
/// The escape prefix of a `build_id` label value (issue #1814).
///
/// [`build_id_label`](super::build_id_label) adds it to a real build id that equals a sentinel, and
/// to a real build id that already starts with it. So `none` reports
/// `build:none`, and `build:none` reports `build:build:none`. The encoding is
/// one-to-one, so no two real builds share a series, and no real build shares
/// a sentinel series.
pub const BUILD_ID_LABEL_ESCAPE_PREFIX: &str = "build:";
/// The maximum number of distinct `build_id` label values in one process
/// (issue #1814).
///
/// A worker process normally reports one build, its own. The cap is a safety
/// limit for a process that reports many builds.
pub const MAX_BUILD_ID_LABELS: usize = 16;
/// The maximum byte length of a `build_id` label value (issue #1814).
pub const MAX_BUILD_ID_LABEL_LEN: usize = 128;
/// Metric label: worker dispatch-slot type (`"workflow"` or `"activity"`).
pub const METRIC_LABEL_SLOT_TYPE: &str = "slot_type";
/// Metric label: adaptive slot-tuner decision (`"grow"` / `"shrink"` / `"hold"`,
/// issue #548).
pub const METRIC_LABEL_DECISION: &str = "decision";
/// Metric label: the database operation, bounded by [`DbOp`](super::DbOp) (issue #1815).
pub const METRIC_LABEL_OP: &str = "op";
/// Metric label: the phase of a decision persist, bounded by [`PersistPhase`](super::PersistPhase)
/// (issue #2248).
pub const METRIC_LABEL_PHASE: &str = "phase";
/// Metric label: the outlier dimension, bounded by
/// [`OutlierDimension`](crate::worker_outlier::OutlierDimension) (issue #1815).
pub const METRIC_LABEL_DIMENSION: &str = "dimension";
/// Metric label: the operator action taken on an activity-type pause
/// (`"pause"` / `"resume"`, issue #807).
///
/// Bounded by construction to the [`ActivityPauseAction`](super::ActivityPauseAction) variants — a call
/// site passes the enum's `as_str()`, never a free string (same discipline as
/// [`METRIC_LABEL_SCANNER`] and [`METRIC_LABEL_DECISION`]).
pub const METRIC_LABEL_ACTION: &str = "action";
/// Metric label: background control loop identity (issue #797).
///
/// Bounded by construction to the [`Scanner`](crate::scanner_health::Scanner)
/// variants — a call site passes the enum's `as_str()`, never a free string.
pub const METRIC_LABEL_SCANNER: &str = "scanner";
/// Metric label: what a scanner tick did under election (issue #1795).
///
/// Bounded by construction to the
/// [`ScannerRole`](crate::scanner_lease::ScannerRole) variants.
pub const METRIC_LABEL_ROLE: &str = "role";

/// Metric label: the code path that hit a pool acquire bound (issue #1788).
///
/// Bounded: `claim` or `heartbeat_flush`.
pub const METRIC_LABEL_SITE: &str = "site";

/// Metric label: the class of a TLS key exchange (issue #2920).
///
/// Bounded: `post_quantum`, `classical` or `refused`.
pub const METRIC_LABEL_CLASS: &str = "class";

/// Metric label: the reversibility mode of an agent run (issue #3009).
///
/// Bounded: `shadow` or `enforce`. A run with the mode `off` emits nothing.
pub const METRIC_LABEL_MODE: &str = "mode";

/// Metric label: the basis of a reversibility class (issue #3009).
///
/// Bounded: `harness_verified`, `capability_derived`, `probed` or
/// `declared`.
pub const METRIC_LABEL_BASIS: &str = "basis";

/// `shard` label value for a control loop that is **not** per-shard (issue #797).
///
/// The `retention` and `schedule` loops run once per process, not once per
/// assigned shard. The per-shard loops of a single-shard deployment have no
/// shard id to report. They emit this sentinel, so every
/// [`METRIC_SCANNER_TICK`](super::METRIC_SCANNER_TICK) series carries the same label set. A family with a
/// sometimes-present label is awkward to query and easy to mis-aggregate.
pub const SCANNER_SHARD_LABEL_NONE: &str = "none";
