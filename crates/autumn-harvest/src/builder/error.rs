//! `HarvestBuilderError` and its `FloatEq` wrapper.

use std::time::Duration;

/// A float wrapper that implements `Eq` and `PartialEq` by doing bitwise comparison.
/// Useful for keeping errors `Eq`-compliant.
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct FloatEq(pub f64);

impl PartialEq for FloatEq {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for FloatEq {}

impl std::fmt::Display for FloatEq {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Builder-time configuration errors.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum HarvestBuilderError {
    /// Retention configuration validation failed.
    #[error("invalid retention configuration: {0}")]
    InvalidRetention(String),

    /// Two activities sharing a `concurrency_key` declare different
    /// `max_concurrent` values. There is no silent precedence rule — the
    /// operator must pick one value and apply it consistently.
    ///
    /// `activities` lists each `(activity_name, max_concurrent)` pair that
    /// contributed to the conflict.
    #[error(
        "concurrency_key '{key}' has conflicting max_concurrent values across activities: {activities:?}"
    )]
    ConcurrencyKeyMismatch {
        /// The shared concurrency key.
        key: String,
        /// Each `(activity_name, max_concurrent)` pair with a conflicting value.
        activities: Vec<(String, u32)>,
    },

    /// An activity declares a `concurrency_key` but no `max_concurrent` cap.
    /// Without a cap the key is written to the queue row but the saturation
    /// predicate (`(SELECT COUNT(*) ...) < NULL`) is always null/unknown,
    /// silently bypassing the intended shared budget.
    #[error(
        "activity '{activity}' sets concurrency_key = \"{key}\" but has no max_concurrent; \
         either add max_concurrent or remove the concurrency_key"
    )]
    ConcurrencyKeyWithoutCap {
        /// The activity name.
        activity: String,
        /// The orphaned concurrency key.
        key: String,
    },

    /// An activity declares `max_concurrent = 0`, which makes the saturation
    /// check `(SELECT COUNT(*) ...) < 0` always false, permanently deferring
    /// every task for this activity.
    #[error(
        "activity '{activity}' has max_concurrent = 0; use max_concurrent >= 1 \
         or omit max_concurrent entirely to disable the cap"
    )]
    ZeroConcurrencyCap {
        /// The activity name.
        activity: String,
    },

    /// A [`WorkflowSchedule`] names a workflow that was not registered via
    /// `workflows![]`. The schedule is rejected at build time so the operator
    /// sees a clear error rather than silent no-ops at scheduler tick time.
    ///
    /// `workflow_name` is the name that was not found. `registered` lists every
    /// workflow name that was actually registered on this builder.
    #[error(
        "workflow_schedule references unknown workflow '{workflow_name}'; \
         registered workflows: {registered:?}"
    )]
    UnknownWorkflowSchedule {
        /// The unrecognised workflow name in the schedule.
        workflow_name: String,
        /// All workflow names currently registered on the builder.
        registered: Vec<String>,
    },

    /// A local activity declares a `start_to_close` that exceeds the worker's
    /// `max_local_activity_start_to_close` cap. Local activities run inline on
    /// the workflow worker and must not block it indefinitely.
    #[error(
        "local activity '{activity}' start_to_close ({actual:?}) exceeds the worker cap \
         ({cap:?}); lower start_to_close or raise WorkerConfig::max_local_activity_start_to_close"
    )]
    LocalActivityStartToCloseExceedsCap {
        /// The local activity name.
        activity: String,
        /// The declared `start_to_close` on the activity.
        actual: Duration,
        /// The configured worker cap.
        cap: Duration,
    },

    /// A [`WorkflowSchedule`] contains an invalid schedule value (malformed cron
    /// expression, zero-length interval, etc.). Caught at build time so the
    /// operator sees a clear error rather than silently-inert or wedging schedules.
    #[error("workflow_schedule for '{workflow_name}' has an invalid schedule: {reason}")]
    InvalidWorkflowSchedule {
        /// The workflow name whose schedule is invalid.
        workflow_name: String,
        /// Human-readable reason the schedule was rejected.
        reason: String,
    },

    /// A plain (non-DAG, non-canary) [`WorkflowSchedule`] opted into
    /// `all_writable_shards`, which is only supported for DAG schedules and the
    /// built-in synthetic liveness canary (issue #796).
    ///
    /// Registration honours the flag for any schedule. The fire path encodes
    /// the shard id into the minted `ExecutionId` only for DAGs and canaries.
    /// It derives that from the workflow name and DAG-ness of the persisted
    /// `harvest_schedules` row, which has no `all_writable_shards` column.
    /// A plain workflow that opts in registers on every writable shard, but
    /// mints every execution on the default shard. That gives duplicate runs
    /// and cross-shard write inconsistency. A general fix needs a
    /// `harvest_schedules` column (a migration). #796 (AC10) avoids that, so
    /// this combination is rejected here.
    #[error(
        "workflow_schedule for '{workflow_name}' sets all_writable_shards, which is \
         only supported for DAG schedules and the built-in liveness canary; a plain \
         workflow cannot use it because the fire path would mint executions on the \
         default shard (making it general-purpose requires a harvest_schedules \
         migration, avoided per issue #796 AC10)"
    )]
    AllWritableShardsUnsupported {
        /// The plain workflow name that improperly opted into `all_writable_shards`.
        workflow_name: String,
    },

    /// A normal workflow registration reused the name of a DAG that is
    /// auto-registered as a workflow for unified DAG execution.
    #[error(
        "workflow name '{name}' collides with an auto-registered DAG workflow; \
         register workflows and DAGs with distinct names"
    )]
    DagWorkflowNameCollision {
        /// The shared workflow/DAG name.
        name: String,
    },

    /// A registered DAG definition does not compile: it has a cycle, a bad
    /// input binding or a bad compensator. Without this check the other DAG
    /// validators skip such a DAG. The error then appears only when the
    /// plugin compiles its DAG catalog, or at run time as a FAILED run.
    #[error("DAG '{dag}' does not compile: {error}")]
    InvalidDagDefinition {
        /// DAG whose definition failed to compile.
        dag: String,
        /// The build error, as its display text.
        error: String,
    },

    /// A DAG references an activity registered as local-only. Local activities
    /// run inline on the workflow worker and cannot be scheduled through the
    /// DAG activity queue lowering.
    #[error(
        "DAG '{dag}' references local activity '{activity}'; local activities cannot be used in DAG definitions"
    )]
    LocalActivityInDag {
        /// DAG containing the local activity task.
        dag: String,
        /// Local activity referenced by the DAG.
        activity: String,
    },

    /// A classic (non-unified) DAG contains a signal/timer gate node (issue
    /// #746).
    ///
    /// Gate nodes lower onto the unified workflow-handler path
    /// (`ctx.wait_for_signal`). The classic DAG executor cannot suspend on a
    /// signal, so the gate would silently never fire. Enable the
    /// `unified-dag-execution` feature (on by default) so the `#[dag]` macro
    /// emits the workflow handler that can run gates.
    #[error(
        "DAG '{dag}' has a signal gate on signal '{signal}' but is not unified \
         (workflow_handler is None); signal gates require the unified-dag-execution path"
    )]
    DagSignalGateRequiresUnifiedExecution {
        /// DAG containing the signal gate.
        dag: String,
        /// The signal the gate waits on.
        signal: String,
    },

    /// A classic (non-unified) DAG declares a node compensator (issue #780).
    ///
    /// Compensation lowers onto the unified workflow-handler path, the
    /// terminal-failure `Saga` unwind of `run_unified_dag`. The classic DAG
    /// executor has no unwind step, so the compensator would silently never
    /// run. Enable the `unified-dag-execution` feature (on by default) so the
    /// `#[dag]` macro emits the workflow handler that can run compensations.
    #[error(
        "classic DAG '{dag}' declares compensator '{compensate}' on task '{task}' but is not \
         unified (workflow_handler is None); compensation requires the unified-dag-execution path"
    )]
    DagCompensationRequiresUnifiedExecution {
        /// DAG containing the compensated node.
        dag: String,
        /// The node declaring the compensator.
        task: String,
        /// The declared compensator activity name.
        compensate: String,
    },

    /// A workflow declares `ConcurrencyPolicy { limit: 0 }`, which makes the
    /// saturation check `(SELECT COUNT(*) ...) < 0` always false, permanently
    /// deferring every start for that workflow.
    #[error(
        "workflow '{workflow}' has a ConcurrencyPolicy with limit = 0; \
         use limit >= 1 or omit the concurrency policy to disable the cap"
    )]
    ZeroWorkflowConcurrencyLimit {
        /// The workflow name.
        workflow: String,
    },

    /// A workflow's `ThrottlePolicy` (issue #607) has a `burst` or
    /// `refill_per_sec` that could never actually pace admissions.
    ///
    /// The `#[workflow(throttle(...))]` macro uses
    /// `ThrottlePolicy::from_rate_str`, which rejects these values at parse
    /// time. But the fields of `ThrottlePolicy` are `pub` (issue #607). A
    /// struct literal or `WorkflowInfo::with_throttle` bypasses that check.
    ///
    /// A `burst` below `1.0` (or non-finite) can never debit a token. The
    /// debit path admits a start only when the refilled bucket reaches
    /// `>= 1.0`, and refill is capped at `burst`. So every start under that
    /// key would defer forever. A non-finite or non-positive `refill_per_sec`
    /// breaks the throttle too. An infinite refill fills the bucket instantly
    /// and admits everything. A zero, negative or NaN refill never restores a
    /// drained bucket. The build checks every construction path exactly once.
    #[error("workflow '{workflow}' has an invalid ThrottlePolicy: {reason}")]
    InvalidWorkflowThrottlePolicy {
        /// The workflow name.
        workflow: String,
        /// Which field was invalid and why.
        reason: String,
    },

    /// A workflow's `execution_timeout`, `chain_execution_timeout`, or `sla`
    /// (issue #1163) is a `std::time::Duration` past
    /// [`MAX_WORKFLOW_DURATION`].
    ///
    /// The start paths once resolved these fields with
    /// `chrono::Duration::from_std(d).ok()`. On overflow, that silently
    /// discarded the declared value. The runaway cap, chain cap or SLA budget
    /// then never applied, with no error and no log line. `task_duration`
    /// accepts up to 20 digits with checked `u64` arithmetic. So the macro can
    /// reach a value past the ceiling, for example
    /// `#[workflow(execution_timeout = "999999999999d")]`. The build checks
    /// it once for every start path, including the #617 chain cap and the
    /// #743 DAG shadow `WorkflowInfo`.
    #[error(
        "workflow '{workflow}' field '{field}' is {actual:?}, which is past the longest \
         supported workflow duration (ceiling: {ceiling:?}); lower the declared value"
    )]
    UnrepresentableWorkflowDuration {
        /// The workflow name.
        workflow: String,
        /// Which field was unrepresentable: `"execution_timeout"`,
        /// `"chain_execution_timeout"`, or `"sla"`.
        field: &'static str,
        /// The declared value that failed to convert.
        actual: Duration,
        /// The ceiling, [`MAX_WORKFLOW_DURATION`]. It is the range of the
        /// `chrono::Duration` that Harvest used before jiff.
        ceiling: Duration,
    },

    /// A [`WorkerConfig`] field has an invalid value.
    #[error("invalid worker configuration: {0}")]
    InvalidWorkerConfig(String),

    /// A [`crate::policy::Schedule::CronInTimezone`] variant declares a
    /// timezone name that is not a valid IANA entry. The name is rejected at
    /// build time so the operator sees a clear error rather than silently
    /// misfiring at the wrong time.
    #[error(
        "unknown timezone '{name}'; use an IANA timezone name \
         (e.g. \"America/Los_Angeles\", \"Europe/London\", \"UTC\")"
    )]
    UnknownTimezone {
        /// The unrecognised IANA timezone name.
        name: String,
    },

    /// Two activities sharing a `rate_limit_key` declare different
    /// `rate_limit_rps` or `rate_limit_burst` values.
    #[error(
        "rate_limit_key '{key}' has conflicting rate limit values across activities: {activities:?}"
    )]
    RateLimitKeyMismatch {
        /// The shared rate limit key.
        key: String,
        /// Each `(activity_name, rate_limit_rps, Option<rate_limit_burst>)` pair with a conflicting value.
        activities: Vec<(String, FloatEq, Option<FloatEq>)>,
    },

    /// An activity declares a `rate_limit_key` but no `rate_limit_rps`.
    #[error(
        "activity '{activity}' sets rate_limit_key = \"{key}\" but has no rate_limit_rps; \
         add rate_limit_rps or remove the rate_limit_key"
    )]
    RateLimitKeyWithoutCap {
        /// The activity name.
        activity: String,
        /// The orphaned rate limit key.
        key: String,
    },

    /// An activity declares a dynamic per-key rate limit (issue #699,
    /// `rate_limit(key = "…")`) but no `rps`. Parallel to
    /// [`Self::RateLimitKeyWithoutCap`] with dynamic-form wording so the fix
    /// names the right attribute.
    #[error(
        "activity '{activity}' declares rate_limit(key = \"{key}\") but no rps; \
         add rps, e.g. rate_limit(key = \"{key}\", rps = 50)"
    )]
    RateLimitKeyExprWithoutCap {
        /// The activity name.
        activity: String,
        /// The dynamic key expression.
        key: String,
    },

    /// A static `rate_limit_key` begins with a reserved bucket-namespace prefix
    /// — `dyn-rate:` (issue #699) or `start-throttle:` (issue #607).
    ///
    /// Those prefixes namespace the *caller-keyed* bucket families: per-key
    /// dynamic rate limits and workflow-start throttles. A static key beginning
    /// with one could collide with a generated bucket, so it is rejected to
    /// keep the static and generated namespaces provably disjoint.
    ///
    /// Since issue #1127 the rule matters beyond collisions. The idle-bucket
    /// GC collects exactly those two namespaces. It relies on both
    /// re-registering in the same transaction as the work that needs them. A
    /// *static* key inside one would be collected, then re-registered only at
    /// the next worker startup. Every task enqueued in between would stall
    /// behind the fail-closed claim gate.
    #[error(
        "activity '{activity}' sets rate_limit_key = \"{key}\", which begins with the reserved \
         `{prefix}` prefix (reserved for caller-keyed rate-limit/throttle buckets); \
         choose a different rate_limit_key"
    )]
    RateLimitKeyReservedPrefix {
        /// The activity name.
        activity: String,
        /// The offending static key.
        key: String,
        /// The reserved prefix it squats.
        prefix: &'static str,
    },

    /// A local activity declares a dynamic per-key rate limit
    /// (issue #699, `rate_limit(key = "…")`).
    ///
    /// Local activities run inline through `run_local_activity_inline`. They
    /// skip the enqueue path that enforces per-key rate limits, so the limit
    /// would be silently unenforced. The `#[activity]` macro rejects this at
    /// parse time. A hand-built `ActivityInfo` bypasses the macro, so the
    /// build rejects it too.
    #[error(
        "activity '{activity}' is local (is_local = true) but declares a dynamic \
         rate_limit(key = \"{key}\"); local activities run inline on the workflow worker \
         and bypass the task-dispatch path where per-key rate limiting is enforced, so the \
         limit would be silently unenforced -- remove `local = true` or the rate_limit(key = ...)"
    )]
    RateLimitKeyExprOnLocalActivity {
        /// The activity name.
        activity: String,
        /// The dynamic key expression.
        key: String,
    },

    /// An activity declares a `rate_limit_rps` or `rate_limit_burst` that is not
    /// finite and strictly greater than zero (issue #699).
    ///
    /// The `#[activity]` macro rejects `<= 0` at parse time. A hand-built
    /// `ActivityInfo` bypasses the macro. A non-positive or non-finite rate
    /// gives a `burst = tokens = 0` bucket whose gate never reaches one token.
    /// Every activity on that bucket then wedges permanently. This check
    /// matches the macro, and also rejects `NaN`/`±inf`, which `n <= 0.0`
    /// lets through.
    #[error(
        "activity '{activity}' sets {field} to a non-positive or non-finite value; \
         {field} must be finite and greater than zero"
    )]
    RateLimitRateNotPositive {
        /// The activity name.
        activity: String,
        /// The offending field name (`rate_limit_rps` or `rate_limit_burst`).
        field: &'static str,
    },

    /// An activity's rate limit bucket holds less than one token.
    ///
    /// A claim debits one whole token, so such a bucket never admits a task.
    /// The burst defaults to `rate_limit_rps`. Declare a burst of at least
    /// one with a sub-unit rate.
    #[error(
        "activity '{activity}' has a rate limit burst below one token; \
         a claim takes one whole token, so set rate_limit_burst to 1 or more"
    )]
    RateLimitBurstBelowOne {
        /// The activity name.
        activity: String,
    },

    /// A completion trigger references an unknown workflow name as a source or target.
    #[non_exhaustive]
    #[error(
        "completion_trigger references unknown workflow '{workflow_name}' as {role}; \
         registered workflows: {registered:?}"
    )]
    UnknownCompletionTriggerWorkflow {
        /// The unrecognised workflow name in the trigger.
        workflow_name: String,
        /// The role the workflow plays ("source" or "target").
        role: &'static str,
        /// All workflow names currently registered on the builder.
        registered: Vec<String>,
    },

    /// A per-workflow-type retention override (issue #737) names a workflow
    /// type that is not registered on this builder.
    ///
    /// Registered types are explicit `#[workflow]`s and auto-registered DAG
    /// workflows. A typo in an override name is a clear build error, not a
    /// silently ignored override. Mirrors
    /// [`Self::UnknownCompletionTriggerWorkflow`].
    #[non_exhaustive]
    #[error(
        "retention override names unknown workflow type '{workflow_name}'; \
         register it with .workflows(...) or remove the override. \
         registered workflows: {registered:?}"
    )]
    UnknownRetentionOverrideWorkflow {
        /// The unrecognised workflow name in the retention override.
        workflow_name: String,
        /// All workflow names currently registered on the builder.
        registered: Vec<String>,
    },

    /// A completion trigger carries an output guard that fails
    /// [`crate::completion_trigger::TriggerCondition::validate`] — over the
    /// boundedness caps or with a malformed dotted path (issue #810). Never
    /// silently dropped: registration fails fast.
    #[non_exhaustive]
    #[error("completion_trigger '{trigger_id}' has an invalid condition: {message}")]
    InvalidCompletionTriggerCondition {
        /// The offending trigger's id.
        trigger_id: uuid::Uuid,
        /// The first validation violation found.
        message: String,
    },

    /// `max_workflow_history_events` is set but is not strictly greater than
    /// the configured soft `continue_as_new_threshold`.
    ///
    /// The hard ceiling must be higher than the advisory threshold. A workflow
    /// that crosses the soft line can then rotate through `continue_as_new`
    /// before the ceiling terminates it.
    #[error(
        "max_workflow_history_events ({ceiling}) must be strictly greater than \
         history_continue_as_new_threshold ({threshold}); \
         raise the ceiling or lower the soft threshold"
    )]
    HistoryCeilingBelowSoftThreshold {
        /// The configured hard ceiling.
        ceiling: u64,
        /// The configured soft continue-as-new threshold.
        threshold: u64,
    },

    /// A builder-wide default completion-callback target (issue #605) failed
    /// SSRF validation against the configured
    /// [`crate::completion_callback::SsrfPolicy`] host allowlist.
    #[error("completion-callback default target '{url}' rejected: {rejection}")]
    CallbackTargetRejected {
        /// The rejected target URL, **redacted to its origin**
        /// (`https://host/<redacted>`) by
        /// [`crate::completion_callback::CompletionCallbackBuilderConfig::validate_default_targets`]
        /// (issue #1274).
        ///
        /// A startup failure's `Display` goes straight to the logs. A
        /// completion-callback target often carries a bearer token in the
        /// path or query, the same way a SIEM ingest URL does (issue #953).
        /// Every `SsrfRejection` variant discriminates on an origin
        /// property, so the origin explains the rejection, and the redacted
        /// remainder is exactly the secret.
        url: String,
        /// The machine-readable SSRF rejection reason.
        rejection: crate::completion_callback::SsrfRejection,
    },

    /// An `audit_export_webhook(...)` sink URL failed SSRF validation against
    /// the configured audit-export host allowlist (issue #953).
    ///
    /// Fails the build rather than warning: an audit export that silently
    /// never delivers is a compliance gap that surfaces only at audit time.
    #[error("audit-export sink URL '{url}' rejected: {rejection}")]
    AuditSinkRejected {
        /// The rejected sink URL, **redacted to its origin**
        /// (`https://host/<redacted>`) by
        /// [`crate::audit_export::AuditExportBuilderConfig::validate_webhook_url`].
        ///
        /// A startup failure's `Display` goes straight to the logs, and a SIEM
        /// ingest URL carries its credential in the path or query. Every
        /// `SsrfRejection` variant discriminates on an origin property, so the
        /// origin is what explains the rejection and the redacted remainder is
        /// exactly the secret.
        url: String,
        /// The machine-readable SSRF rejection reason.
        rejection: crate::completion_callback::SsrfRejection,
    },

    /// `audit_export_webhook(...)` was configured without
    /// `audit_export_secret(...)` (issue #953).
    ///
    /// This fails the build rather than warning. HMAC-SHA256 accepts a
    /// zero-length key and gives a well-formed, trivially reproducible
    /// signature. So an unconfigured secret does not give a *missing*
    /// `X-Harvest-Signature`. It gives one that any third party can forge. For
    /// a receiver that verifies it, that is worse than none. The signature is
    /// the tamper-evidence control this feature exists to provide.
    #[error(
        "audit_export_webhook(...) requires audit_export_secret(...): batches would \
         otherwise be signed with an empty HMAC key, which any third party can \
         reproduce, defeating the X-Harvest-Signature tamper-evidence guarantee"
    )]
    AuditSinkSecretMissing,

    /// The write ledger sink posts to the audit webhook URL (issue #3074).
    ///
    /// Each stream has its own seq from 1. A receiver that dedupes on the
    /// seq and ignores the stream header would drop records of one stream.
    /// So each stream needs its own URL.
    #[error(
        "the write ledger export posts to the audit export webhook '{url}'; give each stream \
         its own URL"
    )]
    LedgerSinkSharesAuditWebhook {
        /// The shared URL, redacted to its origin.
        url: String,
    },

    /// An audit-chain key or accepted key is shorter than
    /// [`crate::audit_chain::MIN_CHAIN_KEY_BYTES`] (issue #1838).
    #[error("an audit chain key is {len} bytes; the chain needs at least {min} bytes")]
    AuditChainKeyTooShort {
        /// The configured key length.
        len: usize,
        /// The minimum key length.
        min: usize,
    },

    /// A native `#[activity]` registration shares its name with a WASM activity
    /// binding (issue #965).
    ///
    /// The native registration would win in the handler registry while the
    /// WASM binding lingered. The WASM dispatch seam would then run the guest
    /// under the metadata of the native activity, a silent wrong
    /// implementation. Pick a distinct name for one of them.
    #[cfg(feature = "wasm-activities")]
    #[error(
        "activity '{activity}' is registered both as a native activity and as a WASM \
         activity binding; rename one so the name is unambiguous"
    )]
    WasmActivityNameCollision {
        /// The name registered as both native and WASM.
        activity: String,
    },

    /// A trusted WASM publisher key is not a valid Ed25519 public key
    /// (issue #1838).
    #[cfg(feature = "wasm-activities")]
    #[error("trusted wasm publisher key {index} is not a valid ed25519 public key")]
    WasmTrustedKeyInvalid {
        /// Position of the key, in the order the builder received it.
        index: usize,
    },

    /// A trusted WASM publisher key is not a raw 2592-byte ML-DSA-87 public
    /// key (issue #2867).
    #[cfg(feature = "wasm-activities")]
    #[error("trusted wasm publisher key {index} is not a valid ml-dsa-87 public key")]
    WasmTrustedMlDsaKeyInvalid {
        /// Position of the key, in the order the builder received the
        /// ML-DSA keys.
        index: usize,
    },

    /// The WASM signature requirement needs a trusted key of an algorithm
    /// that has none (issue #2867).
    #[cfg(feature = "wasm-activities")]
    #[error(
        "the wasm signature requirement {requirement} needs a trusted key of each of its algorithms"
    )]
    WasmSignatureRequirementUnmet {
        /// The requirement set on the builder.
        requirement: crate::wasm_signing::SignatureRequirement,
    },

    /// A trusted publisher key is set, and a registered WASM module has no
    /// valid signature from it (issue #1838).
    #[cfg(feature = "wasm-activities")]
    #[error("wasm activity '{activity}' has no trusted publisher signature: {reason}")]
    WasmModuleSignatureRejected {
        /// The activity whose module was refused.
        activity: String,
        /// Why the signature was refused.
        reason: String,
    },
}
