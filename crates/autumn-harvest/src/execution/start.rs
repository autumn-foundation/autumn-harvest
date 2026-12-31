//! The start-or-load path that every start helper shares.

use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use uuid::Uuid;

use super::admission::PendingSupersede;
use super::admission::admit_fresh_start;
use super::admission::enforce_quota_admission;
use super::admission::refuse_input_over_cap;
use super::cancel::cancel_workflow_execution_collect_now;
use super::cancel::inline_cancel;
use super::lookup::try_load_by_key;
use super::params::SEAL_RACE_LOAD_BACKOFF_MS;
use super::params::SEAL_RACE_MAX_LOAD_RETRIES;
use super::params::StartCancelledRun;
use super::params::StartWorkflowParams;
use super::params::StartedWorkflowExecution;
use super::params::emit_start_cancel_metrics;
use super::params::refuse_other_tenant;
use super::replace::replace_execution;
use super::replace::run_latest_wins_supersede;
use super::start_pipeline;
use super::start_variants::ActiveConflictBehavior;
use super::start_variants::effective_active_conflict_behavior;
use super::start_variants::is_active_conflict_state;
use super::start_variants::start_will_create_new_execution;
use super::unfinished_handlers::check_and_report_unfinished_handlers_batch;
use super::update_with_start::resolve_carryover;
use super::with_start::load_workflow_execution_by_key_for_update;
use super::with_start::try_load_active_execution_for_update;
use crate::build_routing;
use crate::completion_trigger::DeferredTriggerStart;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::event::WorkflowEvent;
use crate::models::NewWorkflowExecution;
use crate::models::WorkflowExecution;
use crate::queue;
use crate::queue::EnqueueParams;
use crate::queue::TaskType;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::tx_pipeline;
use crate::types::ExecutionId;
use crate::types::WorkflowIdReusePolicy;

/// A start, and the follow-ups that its caller runs after the commit.
type StartOutcome = (
    StartedWorkflowExecution,
    Vec<DeferredTriggerStart>,
    Vec<crate::execution::DeferredCheck>,
    Vec<StartCancelledRun>,
);

/// Start a workflow execution or load the existing one, returning both the result
/// and any deferred completion-trigger starts **without spawning them**.
///
/// This is the low-level primitive for callers that run the start inside a
/// larger outer transaction. The `DeferredTriggerStart`s must only be spawned
/// *after* that outer transaction commits. Otherwise trigger workflows could
/// start for a start that later rolls back (issue #499 debounce scanner).
///
/// The plain [`start_or_load_workflow_execution`] wrapper spawns them itself for
/// the common standalone case.
///
/// ## Policy behaviour
///
/// | Prior state | `AllowDuplicate` | `RejectDuplicate` | `AllowDuplicateFailedOnly` | `TerminateIfRunning` |
/// |-------------|------------------|-------------------|---------------------------|----------------------|
/// | none | create | create | create | create |
/// | RUNNING | return existing | `Err(AlreadyExists)` | return existing | cancel + start fresh |
/// | COMPLETED | return existing | `Err(AlreadyExists)` | return existing | start fresh |
/// | FAILED | return existing | `Err(AlreadyExists)` | start fresh | start fresh |
/// | CANCELLED | return existing | `Err(AlreadyExists)` | start fresh | start fresh |
///
/// `in_outer_transaction` tells the function whether the caller is running it
/// inside the caller's own transaction. It matters only for the
/// `TerminateIfRunning` pre-check cancellation. That cancellation commits
/// (Transaction 1) before the replacement start (Transaction 2). If the
/// replacement start then fails, the prior run's completion-trigger /
/// parent-close follow-up starts must still be spawned for a **top-level**
/// caller (`false`). They must be **suppressed** for a caller inside an outer
/// transaction (`true`), whose rollback reverts that cancellation. On success
/// the follow-ups are always returned for the caller to spawn after its outer
/// commit.
///
/// `reject_fresh_if_debounced`, when `true`, makes the function return
/// [`HarvestError::DebounceFreshStart`] (rolling the transaction back) in one
/// case. That is when the reuse-policy decision under the `FOR UPDATE` lock
/// would create a **fresh** execution (insert, or a `replace_execution`
/// seal+insert). An attach / return-existing decision proceeds normally. The
/// debounce-aware HTTP entry points use this atomic gate. It allows
/// attach/idempotent calls and routes or rejects true fresh starts without a
/// TOCTOU (issue #499).
///
/// `gate`, when `Some`, enforces the admission gate AUTHORITATIVELY (issue
/// #618, PR #1014). It applies where this function decides, under a `FOR
/// UPDATE` lock on any prior run, that it will CREATE a new execution. This
/// closes the entire unlocked-pre-read TOCTOU class in one place: a caller no
/// longer needs an unlocked existence check to decide whether to gate.
///
/// For a non-`TerminateIfRunning` policy,
/// [`try_load_active_execution_for_update`] locks the prior at the top of the
/// start transaction. Its state feeds [`start_will_create_new_execution`]. The
/// gate applies iff a new execution will be created. An idempotent ATTACH
/// admits nothing and is never gated. A start of a free key has no prior to
/// lock, so the probe of `start_pipeline` takes the place of that read.
///
/// `TerminateIfRunning` always creates. So the gate applies ONCE, unlocked (a
/// constant decision), *before* the pre-check cancellation. A blocked start
/// therefore never cancels a prior. A blocked start returns
/// [`HarvestError::AdmissionBlocked`] and rolls the transaction back (no fresh
/// row, no events). It records `harvest.admission.blocked` exactly once.
/// [`GateMode`](crate::admission_gate::GateMode) selects the cache read
/// (fail-closed `Check` for fresh admissions, snapshot-only `CheckCached` for
/// continuation).
///
/// The quota key (declared [`crate::quota::QuotaPolicy`] key expression) is
/// always resolved against `request.input`. See
/// [`start_or_load_workflow_execution_collect_with_codecs_and_quota_override`]
/// for the crate-private variant [`crate::event_batch`] uses to override
/// that (issue #1230).
///
/// # Errors
///
/// - [`HarvestError::AlreadyExists`] when `RejectDuplicate` rejects.
/// - [`HarvestError::DebounceFreshStart`] when a fresh start is gated by
///   `reject_fresh_if_debounced`.
/// - [`HarvestError::AdmissionBlocked`] when `gate` matches an active gate on a
///   fresh admission.
/// - [`HarvestError::LoadShed`] when `gate` is `Check` and the queue sheds a
///   fresh admission (issue #1794).
/// - [`HarvestError::Database`] for insert/query failures.
/// - Propagates queue/event-store failures from the start transaction.
#[allow(clippy::too_many_lines)]
pub async fn start_or_load_workflow_execution_collect(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    in_outer_transaction: bool,
    reject_fresh_if_debounced: bool,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
) -> HarvestResult<StartOutcome> {
    start_or_load_workflow_execution_collect_with_codecs(
        conn,
        request,
        in_outer_transaction,
        reject_fresh_if_debounced,
        metrics,
        gate,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`start_or_load_workflow_execution_collect`], encoding
/// `WorkflowStarted.input`/`last_completion_result` through `codecs` (issue
/// #1243) instead of the identity registry.
///
/// # Errors
///
/// Same as [`start_or_load_workflow_execution_collect`].
pub async fn start_or_load_workflow_execution_collect_with_codecs(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    in_outer_transaction: bool,
    reject_fresh_if_debounced: bool,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<StartOutcome> {
    start_or_load_workflow_execution_collect_with_codecs_and_quota_override(
        conn,
        request,
        in_outer_transaction,
        reject_fresh_if_debounced,
        metrics,
        gate,
        None,
        codecs,
    )
    .await
}

/// [`start_or_load_workflow_execution_collect_with_codecs`], with an extra
/// `quota_key_input_override` parameter. Crate-private: exposing this on
/// the public API would let an external embedder pass an arbitrary value,
/// e.g. `Some(&json!({}))`. That could make quota key resolution silently
/// return `None` for a request whose real `input` resolves one. Every
/// declared cap on that request would then go unenforced (issue #1230).
/// Only [`crate::event_batch`] calls this directly; every other caller goes
/// through the public, override-free wrapper above.
///
/// `quota_key_input_override`, when `Some`, is resolved against instead of
/// `request.input` for the declared [`crate::quota::QuotaPolicy`]'s key
/// expression (issue #1230). A batched fire's `request.input` is
/// the whole merged array of every admitted payload. That is not the
/// single admission a quota key expression is meant to resolve against.
/// `event_batch.rs` passes the first buffered payload here instead. Every
/// other caller passes `None`, so `request.input` resolves the key exactly
/// as before this parameter existed.
///
/// # Errors
///
/// Same as [`start_or_load_workflow_execution_collect`].
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub async fn start_or_load_workflow_execution_collect_with_codecs_and_quota_override(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    in_outer_transaction: bool,
    reject_fresh_if_debounced: bool,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
    quota_key_input_override: Option<&serde_json::Value>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<StartOutcome> {
    let exec_id = request.exec_id;
    let shard_id_value = request.shard_id();

    // Reject an empty workflow_id here, at the one true engine primitive
    // every start path funnels through (issue #1353). The
    // `autumn-harvest-plugin` HTTP and outbox entry points already reject
    // it earlier, but this is the boundary a direct library embedder cannot
    // route around. An empty business id is a value the by-id management API
    // can never resolve consistently. That is issue #1353's root cause. It is
    // never a valid identifier for a live, addressable execution.
    if request.workflow_id.is_empty() {
        return Err(HarvestError::EmptyWorkflowId);
    }
    // Every start path funnels through here, so one check covers them all.
    if let Some(tenant) = request.tenant
        && let Err(e) = crate::tenant::validate_tenant(tenant)
    {
        return Err(HarvestError::Config(format!("invalid tenant: {e}")));
    }

    // Validate delayed start parameters (issue #322)
    if request.start_at.is_some() && request.delay.is_some() {
        return Err(HarvestError::Config(
            "Cannot specify both start_at and delay".to_string(),
        ));
    }

    let max_delay = request
        .max_workflow_start_delay
        .unwrap_or_else(|| crate::time::days(365));

    if let Some(d) = request.delay {
        if d < jiff::SignedDuration::ZERO {
            return Err(HarvestError::Config(
                "Start delay cannot be negative".to_string(),
            ));
        }
        if d > max_delay {
            return Err(HarvestError::Config(format!(
                "Requested delay ({d:?}) exceeds maximum permitted delay ({max_delay:?})",
            )));
        }
    }

    let now = Timestamp::now();

    if let Some(sa) = request.start_at {
        // A bound past the jiff range accepts every `start_at`, as the far
        // bound that `chrono` computed did.
        let max_start_at = now.checked_add(max_delay).unwrap_or(Timestamp::MAX);
        if sa > max_start_at {
            // The text keeps the `Debug` form that `chrono` printed.
            let debug =
                |at| crate::time::rfc3339_opts(at, crate::time::SecondsFormat::AutoSi, true);
            return Err(HarvestError::Config(format!(
                "Requested start_at ({}) exceeds maximum permitted delay ({})",
                debug(sa),
                debug(max_start_at),
            )));
        }
    }

    let target_start_time = if let Some(d) = request.delay {
        // A delay past the jiff range saturates, so the start never panics.
        now.checked_add(d).unwrap_or(Timestamp::MAX)
    } else if let Some(sa) = request.start_at {
        sa
    } else {
        now
    };

    // Resolve the declared per-tenant quota policy (issue #946) from the
    // process-global workflow metadata mirror. `concurrency`/`sla`/`retry_policy`
    // already use this registry-aware surface to reach a `WorkflowInfo`'s
    // admission-relevant fields. This core-crate function has no access to the
    // plugin's live `HandlerRegistry`. `QuotaPolicy` is `Copy`, so this is a
    // cheap read-lock + hashmap lookup, not a query. A no-policy workflow pays
    // only this (AC9 "zero default overhead"). The key is resolved via the SAME
    // dot-path resolver `ConcurrencyPolicy`/`ThrottlePolicy` use (AC1) -- no
    // second resolver.
    //
    // Resolved HERE, before the TerminateIfRunning pre-check below (issue
    // #946). So `quota_key` is known in time to decide whether that pre-check
    // even runs. A quota-governed key skips it entirely and falls through to
    // the atomic replace path instead. See the pre-check block's own comment
    // for the full rationale.
    let quota_policy: Option<crate::quota::QuotaPolicy> =
        crate::completion_trigger::GLOBAL_WORKFLOW_METADATA
            .read()
            .ok()
            .and_then(|lock| {
                lock.as_ref()
                    .and_then(|map| map.get(request.workflow_name))
                    .and_then(|meta| meta.quota)
            });
    // Resolve against `quota_key_input_override` when the caller supplies
    // one, not `request.input` (issue #1230). `event_batch.rs`
    // merges every buffered admission's payload into one JSON array before
    // calling this function. So `request.input` is that merged array, not
    // an object, for a batched-start fire. `resolve_quota_key` requires an
    // object at the first path segment. It returned `None` for that array.
    // That silently skipped all three quota dimensions for EVERY batched
    // execution. `event_batch.rs` now passes the FIRST buffered payload
    // (a plain object) as the override, restoring enforcement. See
    // `event_batch.rs`'s call sites for the first-admission-wins rationale.
    //
    // This is an explicit override, not a peek into `request.input`
    // itself. A direct (non-batched) start's `input` is caller-controlled
    // application data. Nothing in this crate requires it to be an
    // object. Peeking into a top-level array there would silently change
    // quota resolution for any embedder whose workflow legitimately takes
    // an array as its input. This fix must not do that. Only
    // `event_batch.rs`'s own known-shape aggregate is ever unwrapped this
    // way.
    // A run-only LLM policy does not use the key (issue #1997), so the key
    // is neither resolved nor checked.
    let quota_key: Option<String> = quota_policy
        .filter(crate::quota::QuotaPolicy::uses_key)
        .and_then(|p| {
            crate::quota::resolve_quota_key(
                p.key_expr,
                quota_key_input_override.unwrap_or(&request.input),
            )
        });
    // A resolved key is stamped onto the row for EVERY admission that has
    // one. That includes a retry-exempt admission below, which still tags its
    // row for future usage accounting. So this bound must be checked
    // unconditionally here, before that exemption is even computed. It must
    // also run before ANY DB work. Without it, an unbounded caller-controlled
    // string can reach the indexed `quota_key` column. Postgres then raises a
    // raw "index row size exceeds maximum" error instead of a clean, typed
    // rejection (issue #946). Rejecting rather than truncating/hashing is
    // deliberate -- see `quota::MAX_QUOTA_KEY_BYTES`'s doc comment for why.
    // An explicit fairness key is caller input. Check it before any DB work.
    if let Some(key) = request.fairness_key.as_deref() {
        crate::queue_fairness::validate_fairness_key(key)?;
    }
    if let Some(key) = quota_key.as_deref()
        && let Some(observed_bytes) = crate::quota::quota_key_over_cap(key)
    {
        return Err(crate::error::HarvestError::PayloadTooLarge {
            kind: crate::error::PayloadKind::QuotaKey,
            observed_bytes,
            cap_bytes: crate::quota::MAX_QUOTA_KEY_BYTES,
            workflow_type: request.workflow_name.to_string(),
            activity_name: None,
        });
    }
    // A workflow-level retry (#523) continuation must never be blocked by a
    // quota that has since filled up (issue #946). It is in-flight
    // continuation of an already-admitted logical run, not a fresh admission.
    // The `gate: None` and `concurrency_on_conflict: Defer` exemptions that
    // this function grants a retry continuation elsewhere follow the same rule.
    // `retry_of_exec_id` is set `Some` at exactly one call site in the whole
    // codebase: the retry continuation in `worker.rs`. So it is an
    // unambiguous signal here.
    // `quota_key` itself stays resolved unconditionally above, so the new
    // row is still correctly tagged for FUTURE usage accounting. Only the
    // *enforcement* is skipped for this one admission.
    let quota_enforcement_policy = if request.retry_of_exec_id.is_some() {
        None
    } else {
        quota_policy
    };

    // For TerminateIfRunning: if there is an existing RUNNING execution, cancel
    // it (Transaction 1) before the start transaction below (Transaction 2). A
    // crash between the two leaves the prior workflow CANCELLED with no new run.
    // A retry with the same policy then starts fresh, because TerminateIfRunning
    // treats the CANCELLED row as "start fresh".
    //
    // These collect the deferred follow-up starts that the pre-check's
    // cancellation produces (the prior run's completion-trigger / parent-close
    // cascade). The no-spawn cancel variant collects them, so nothing spawns
    // inline. This collect function may itself run inside a caller's
    // transaction (e.g. the debounce scanner's fire transaction). There the
    // spawning wrapper `cancel_workflow_execution` would launch follow-ups that
    // a later rollback of that outer transaction could orphan. They are
    // appended to the returned deferred list, so the caller spawns them only
    // after its outer commit.
    let mut pre_check = PreCheckCancel::default();

    // Effective active-prior behavior from the two orthogonal axes (issue #685).
    // `terminate_via_pre_check` is the ONE case whose create-vs-attach decision
    // is state-independent AND resolves to Terminate. The
    // `reuse == TerminateIfRunning` policy creates for BOTH active and terminal
    // priors. So this case can use the unlocked POINT-1 gate + the
    // two-transaction pre-check cancel. For `Unspecified` this is exactly
    // `reuse == TerminateIfRunning`. So all four legacy reuse policies keep
    // their pre-#685 admission/pre-check behavior byte-for-byte.
    //
    // Every other conflict-driven Terminate (e.g. `AllowDuplicate` +
    // `TerminateExisting`) is handled atomically INSIDE the start transaction,
    // by the active branch's `inline_cancel` + `replace_execution`. There the
    // create-vs-attach decision uses the locked prior state. It never uses a
    // pre-check cancel, which would route the just-cancelled prior through a
    // reuse-policy attach branch.
    let effective_conflict =
        effective_active_conflict_behavior(request.reuse_policy, request.conflict_policy);
    let terminate_via_pre_check = request.reuse_policy == WorkflowIdReusePolicy::TerminateIfRunning
        && effective_conflict == ActiveConflictBehavior::Terminate;

    // Look up the active build policy for this queue. If a policy exists, new
    // executions are stamped with its build_id so workers can enforce routing.
    // Resolved *before* the TerminateIfRunning pre-check so a build-policy DB
    // error returns without leaving a committed pre-check cancellation whose
    // follow-up starts would be lost. Every other start has no pre-check. It
    // reads the policy in the first round trip of its transaction instead.
    let early_policy = if terminate_via_pre_check {
        build_routing::get_build_policy(conn, request.queue_name).await?
    } else {
        None
    };

    // POINT 1 (issue #618, PR #1014): `terminate_via_pre_check` ALWAYS creates a
    // replacement (state-independent). So its `will_create` is a constant `true`,
    // and the gate decision needs no lock. Apply it BEFORE the pre-check
    // cancellation below, so a blocked start never cancels the prior run first
    // (cancel-then-block). A block records the count once and returns without
    // touching the DB.
    if let Some(mode) = gate
        && terminate_via_pre_check
        && !reject_fresh_if_debounced
    {
        // A tenant conflict outranks a closed gate (issue #1977).
        if request.tenant.is_some()
            && let Some(prior) =
                try_load_by_key(conn, request.workflow_name, request.workflow_id).await?
        {
            refuse_other_tenant(&request, &prior)?;
        }
        admit_fresh_start(
            mode,
            metrics,
            request.workflow_name,
            request.queue_name,
            shard_id_value,
            request.owner,
        )?;
    }

    // Route a quota-governed key through the fully atomic `inline_cancel` +
    // `replace_execution` path instead (issue #946). The route is simple: never
    // enter this pre-check block when `quota_key.is_some()`. With the prior row
    // left un-cancelled, the INSERT below is a no-op. It falls through to the
    // FOR-UPDATE-locked `ActiveConflictBehavior::Terminate` branch. The
    // `effective_active_conflict_behavior` result is the same, because it is a
    // pure function of `request.reuse_policy`/`request.conflict_policy`.
    //
    // That branch does cancel-then-replace under ONE transaction and ONE row
    // lock. So no concurrent admission for the same key can observe the freed
    // slot between cancel and replace. `enforce_quota_admission` there runs
    // strictly AFTER the prior row is sealed. So the prior row is naturally
    // excluded from every usage dimension, not just `active_executions`. No
    // separate self-exemption logic is needed.
    //
    // A rejection there rolls the WHOLE sequence back, so the prior run is
    // never left cancelled without a successor. This is strictly safer than
    // the superseded pre-check-and-separately-commit shortcut. Its
    // `enforce_quota_before_terminate_pre_check` helper could not hold a lock
    // across the gap to the later authoritative check. A
    // non-quota-governed request (`quota_key.is_none()`, the common case)
    // keeps the pre-check-cancel shortcut byte-for-byte unchanged.

    // Encode `input` and `memo` now, but hold a failure (issue #2054). A
    // duplicate start writes nothing, so a broken codec must not change its
    // result. Each branch that writes a run raises the held error first.
    let (encoded_input, encoded_memo, encoded_headers, encode_failure) = match codecs
        .encode_shared_column(&request.input)
        .and_then(|input| {
            let memo = codecs.encode_column_opt(request.memo.as_ref())?;
            let headers = request
                .context_headers
                .as_ref()
                .map(|headers| codecs.encode_headers(headers))
                .transpose()?;
            Ok((input, memo, headers))
        }) {
        Ok((input, memo, headers)) => (input, memo, headers, None),
        // The placeholder is never stored: every write path checks the held error.
        Err(error) => (serde_json::Value::Null.into(), None, None, Some(error)),
    };

    if terminate_via_pre_check
        && quota_key.is_none()
        // The pre-check cancel is durable. Skip it when this start cannot
        // write a replacement; the locked branch below then refuses first.
        && encode_failure.is_none()
        // Skip the pre-check cancellation when this fresh start for a debounced
        // workflow is rejected. Otherwise it would cancel the prior run
        // (Transaction 1) and then reject, leaving it cancelled with no successor.
        && !reject_fresh_if_debounced
        && let Some(existing) =
            try_load_by_key(conn, request.workflow_name, request.workflow_id).await?
        && matches!(existing.state.as_str(), "RUNNING" | "PAUSED")
    {
        // Never cancel a run of another tenant (issue #1977).
        refuse_other_tenant(&request, &existing)?;
        let existing_exec_id = ExecutionId::from_uuid(existing.id);
        // Ignore Config errors: the execution may have transitioned to a terminal
        // state between the pre-check and the cancel lock. In that race the prior
        // run is already done, so we just continue to the start transaction below.
        match cancel_workflow_execution_collect_now(
            conn,
            existing_exec_id,
            "terminated to start new execution",
            metrics,
        )
        .await
        {
            Ok((_cancelled, mut deferred, mut checks, metrics_opt)) => {
                pre_check.deferred.append(&mut deferred);
                pre_check.checks.append(&mut checks);
                if let Some((wf_name, q_name)) = metrics_opt {
                    pre_check
                        .cancelled
                        .push(StartCancelledRun::terminated(wf_name, q_name));
                }
            }
            Err(HarvestError::Config(_)) => {}
            Err(e) => return Err(e),
        }
    }

    // The transaction is open from here to `finish`. No `?` can stand between
    // the two, because an early return would leave it open.
    let opened = match start_pipeline::open(conn, &request, !terminate_via_pre_check).await {
        Ok(opened) => opened,
        Err(error) => {
            pre_check.settle(conn, in_outer_transaction, metrics).await;
            return Err(error);
        }
    };
    let assigned_build = opened
        .policy
        .or(early_policy)
        .map(|p| p.resolve_assigned_build(exec_id));

    // The server-side ceiling caps the per-call timeout before the deadline is
    // computed. So callers cannot request arbitrarily long SLA windows, even
    // with an explicit timeout.
    let effective_timeout = match (
        request.execution_timeout,
        request.max_execution_timeout_ceiling,
    ) {
        (Some(t), Some(ceiling)) => Some(t.min(ceiling)),
        (other, _) => other,
    };

    // Compute deadline_at relative to target_start_time (issue #322).
    // `Timestamp + SignedDuration` panics past the jiff range, which ends in
    // year 9999. A deadline past it, but inside the `chrono` range, saturates
    // to `Timestamp::MAX`, so the timeout scanner still sees a deadline. A
    // deadline past the `chrono` range gives none. The builder accepts a
    // timeout of up to 292 million years.
    let deadline_at =
        effective_timeout.and_then(|d| crate::time::checked_add_chrono_range(target_start_time, d));

    // Clamp the SLA down to the hard timeout when sla > deadline (issue #487).
    // The hard timeout fires first, so the soft signal could never fire.
    // A non-positive SLA budget (<= 0) is treated as "no SLA". An
    // `sla_deadline_at` at or before `started_at` would flag the run as
    // breached on the very next scan, which is never a meaningful budget.
    let effective_sla = match (request.sla, effective_timeout) {
        (Some(sla), _) if sla <= jiff::SignedDuration::ZERO => None,
        (Some(sla), Some(hard)) => Some(sla.min(hard)),
        (Some(sla), None) => Some(sla),
        (None, _) => None,
    };
    let sla_deadline_at =
        effective_sla.and_then(|d| crate::time::checked_add_chrono_range(target_start_time, d));

    // Chain-scoped lifetime cap (issue #617). The ceiling here acts as BOTH a cap
    // AND a fleet-wide default (AC4): a workflow that under-specifies still gets
    // capped. That diverges deliberately from #243's per-run ceiling, which only
    // caps a *specified* value. See `effective_chain_timeout`.
    // `chain_deadline_at` is inherited verbatim on a same-logical-run
    // continuation (workflow retry #523) and computed fresh on a chain-origin
    // start.
    let effective_chain_timeout = crate::timeout::effective_chain_timeout(
        request.chain_execution_timeout,
        request.max_workflow_chain_timeout_ceiling,
    );
    // A checked sum (not `+`) because the chain ceiling doubles as the
    // effective value (AC4). An absurd operator ceiling can pass the jiff
    // range, and `Timestamp + SignedDuration` panics on overflow. A sum past
    // the `chrono` range gives `None` (no chain cap) and does not crash the
    // start path. A sum inside it saturates, as `chrono` held it.
    let chain_deadline_at = request.inherited_chain_deadline_at.or_else(|| {
        effective_chain_timeout
            .and_then(|d| crate::time::checked_add_chrono_range(target_start_time, d))
    });

    let row = NewWorkflowExecution {
        continued_from_exec_id: None,
        first_exec_id: None,
        chain_execution_timeout: effective_chain_timeout,
        chain_deadline_at,
        id: exec_id.as_uuid(),
        workflow_name: request.workflow_name,
        workflow_id: request.workflow_id,
        run_id: Uuid::new_v4(),
        shard_id: shard_id_value,
        input: encoded_input,
        parent_id: request.parent_id,
        queue_name: request.queue_name,
        execution_timeout: effective_timeout,
        deadline_at,
        sla: effective_sla,
        sla_deadline_at,
        memo: encoded_memo,
        search_attrs: request.search_attrs.clone(),
        assigned_build_id: assigned_build.clone(),
        parent_close_policy: None, // root or awaited child; detached uses worker path
        owner: request.owner,
        runbook_url: request.runbook_url,
        severity: request.severity,
        context_headers: encoded_headers,
        schedule_id: request.schedule_id,
        scheduled_for: request.scheduled_for,
        workflow_attempt: request.workflow_attempt.cast_signed(),
        workflow_retry_policy: request.workflow_retry_policy.as_ref().map(|p| {
            // Clamp max_attempts to ceiling before persisting.
            let p = crate::workflow_retry::clamp_attempts(
                p.clone(),
                request.max_workflow_attempts_ceiling,
            );
            // A schedule policy carries its source (issue #2409).
            crate::workflow_retry::encode_stored(&p, request.workflow_retry_source)
        }),
        retry_of_exec_id: request.retry_of_exec_id,
        origin: request.origin,
        completion_callbacks: request.completion_callbacks.clone(),
        start_source: Some(request.start_source.as_str()),
        start_source_ref: request.start_source_ref,
        started_by: request.started_by,
        quota_key: quota_key.as_deref(),
        tenant: request.tenant,
    };
    let mut enqueue = EnqueueParams::new(
        request.queue_name.to_owned(),
        TaskType::Workflow,
        row.input.clone(),
    );
    enqueue.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue = enqueue.with_decision_partition(request.workflow_id);
    enqueue.required_build_id = assigned_build.clone();
    // ADR-0001 §3: store the caller's trace context so the worker can restore it.
    enqueue.trace_context.clone_from(&request.trace_context);
    enqueue.concurrency_key.clone_from(&request.concurrency_key);
    enqueue.max_concurrent = request.concurrency_limit;
    enqueue.priority = request.priority.as_i32();
    // The run's fairness key: the explicit key, else the quota key (issue
    // #1976). Activities take it from this row.
    enqueue.fairness_key = crate::queue_fairness::fairness_key_for(
        request.fairness_key.as_deref(),
        quota_key.as_deref(),
    );
    // A fresh admission yields to continuations at claim (issue #1824). A
    // workflow retry continues a failed run, so it does not yield.
    enqueue.new_start = request.retry_of_exec_id.is_none();
    if request
        .delay
        .is_some_and(|d| d > jiff::SignedDuration::ZERO)
        || request.start_at.is_some()
    {
        enqueue.scheduled_at = target_start_time;
    }

    // A fresh start of a free key with no extra read between its inserts sends
    // the three of them in one round trip.
    if opened.vacant
        && !reject_fresh_if_debounced
        && encode_failure.is_none()
        && start_pipeline::is_plain(
            &request,
            now,
            quota_enforcement_policy,
            quota_key.as_deref(),
        )
    {
        let events = [started_event(&request, target_start_time, (None, None))];
        let fresh = start_pipeline::FreshStart {
            row: &row,
            events: &events,
            task: &enqueue,
        };
        // POINT 1 above gated `terminate_via_pre_check` already. The probe
        // took the place of the locked read of a prior run: there is none to
        // lock. A run that appears after it makes the insert write nothing,
        // and the sequential form below then gates the start again.
        let admit = || match gate {
            Some(mode) if !terminate_via_pre_check => admit_fresh_start(
                mode,
                metrics,
                request.workflow_name,
                request.queue_name,
                shard_id_value,
                request.owner,
            ),
            _ => Ok(()),
        };
        match Box::pin(fresh.send(conn, &request, codecs, admit)).await {
            start_pipeline::Attempt::Ended(Ok(started)) => {
                // No run was replaced or superseded, so only the pre-check has
                // follow-ups.
                return Ok((
                    started,
                    pre_check.deferred,
                    pre_check.checks,
                    pre_check.cancelled,
                ));
            }
            start_pipeline::Attempt::Ended(Err(error)) => {
                pre_check.settle(conn, in_outer_transaction, metrics).await;
                return Err(error);
            }
            start_pipeline::Attempt::Undecided => {}
        }
    }

    // The sequential form. The transaction is open, and it holds the admission
    // lock of the key.
    let body: HarvestResult<StartOutcome> = Box::pin(async {
        let mut encode_failure = encode_failure;
        let mut tx_deferred_checks = Vec::new();

        // `RejectDuplicate` must refuse against a reconciled `MIGRATED`
        // seal. `AllowDuplicateFailedOnly` must attach to one whose live
        // copy did NOT fail, not silently create past either. The
        // active-uniqueness index below excludes an observed-terminal
        // seal, so a fresh run succeeds with a plain `INSERT` under every
        // OTHER case. See
        // `an_allow_duplicate_start_creates_a_fresh_run_too_once_the_
        // seal_is_reconciled`, which deliberately pins that outcome for
        // plain `AllowDuplicate` (attaching to the seal's own stale,
        // un-refreshed row would be useless there).
        //
        // Neither policy below shares that "attach is useless" reasoning.
        // `RejectDuplicate` has no attach case at all: a reconciled seal
        // still means this business key has already run once, full stop.
        // `AllowDuplicateFailedOnly` promises to return a non-failed prior
        // UNCHANGED, precisely so a successful run is never silently
        // repeated. A fresh run for a `COMPLETED`/`TIMED_OUT` live copy
        // would be a genuine second admission, not merely fresher data.
        // Only a `FAILED`/`CANCELLED` live copy still wants the fresh
        // `INSERT` below to run, exactly as it already does.
        //
        // The `INSERT` cannot see any of this on its own, since the index
        // no longer protects a reconciled seal, so check explicitly
        // first. `FOR UPDATE` locks the row. A reconciler racing this
        // exact check then blocks until this transaction commits or
        // rolls back. It cannot reconcile the seal in the gap between
        // this read and the insert.
        //
        // This block runs BEFORE the admission-gate check below (issue
        // #1596 review, comment_id 4055454416). `try_load_active_execution_
        // for_update` deliberately excludes a reconciled seal, so the
        // gate's own occupant read sees `None` and treats the request as a
        // fresh create. Neither outcome below admits a new execution.
        // A `RejectDuplicate` refusal and an `AllowDuplicateFailedOnly`
        // attach both return an EXISTING row instead. Evaluating the gate
        // first would misreport a refusal as `AdmissionBlocked`, not the
        // promised `AlreadyExists`. It would also block an attach that
        // creates nothing for the gate to legitimately guard. Resolve the
        // seal first. Reach the gate only on a genuine fresh-create path:
        // no seal, or a FAILED/CANCELLED seal that falls through to the
        // INSERT below. That keeps the gate scoped to admissions it can
        // actually block.
        if matches!(
            request.reuse_policy,
            WorkflowIdReusePolicy::RejectDuplicate
                | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
        ) {
            // A reconciled seal is only authoritative when nothing newer
            // occupies the key (fresh review, P1 follow-up). A run that
            // started after the seal was released is the real current
            // occupant. That includes an active run, and one already
            // terminal but not yet sealed or migrated itself.
            // `try_load_active_execution_for_update` already answers
            // exactly that question. It is safe to call again here, even
            // when the admission-gate block below already did. It is the
            // same lock, on the same connection, in the same
            // transaction. When it finds an occupant, skip the seal
            // check entirely. Let the ordinary insert/conflict path
            // below resolve the policy against the real occupant instead.
            let current_occupant = try_load_active_execution_for_update(
                conn,
                request.workflow_name,
                request.workflow_id,
            )
            .await?;
            if current_occupant.is_none() {
                // A business key can accumulate more than one reconciled
                // seal over time. Each repeat run gets its own row, and
                // any of them may have migrated and reconciled
                // independently. `started_at DESC` picks the newest one,
                // the same recency rule
                // `resolve_execution_id_by_workflow_id` already uses.
                // Without it, an unordered `LIMIT 1` could return an
                // older seal instead, attaching to a stale outcome or
                // replacing the wrong one.
                let reconciled_seal: Option<WorkflowExecution> = harvest_workflow_executions::table
                    .filter(harvest_workflow_executions::workflow_name.eq(request.workflow_name))
                    .filter(harvest_workflow_executions::workflow_id.eq(request.workflow_id))
                    .filter(harvest_workflow_executions::state.eq("MIGRATED"))
                    .filter(harvest_workflow_executions::migrated_run_terminal_at.is_not_null())
                    .order(harvest_workflow_executions::started_at.desc())
                    .select(WorkflowExecution::as_select())
                    .for_update()
                    .first(&mut *conn)
                    .await
                    .optional()
                    .map_err(database_error)?;
                if let Some(seal) = reconciled_seal {
                    // A seal of another tenant is still that tenant's run
                    // (issue #1977). Do not report, attach to or replace it.
                    refuse_other_tenant(&request, &seal)?;
                    if request.reuse_policy == WorkflowIdReusePolicy::RejectDuplicate {
                        // Report the effective terminal state, not the
                        // seal's own `MIGRATED` marker (issue #1596),
                        // matching the attach path just below.
                        // `MIGRATED` is an internal forwarding state; a
                        // caller checking this refusal for a specific
                        // outcome must not be told the run is still
                        // migrating.
                        return Err(HarvestError::AlreadyExists {
                            existing_exec_id: ExecutionId::from_uuid(seal.id),
                            existing_state: seal.effective_terminal_state().to_string(),
                        });
                    }
                    if !matches!(seal.effective_terminal_state(), "FAILED" | "CANCELLED") {
                        // Report the live copy's effective terminal state,
                        // not the seal's own `MIGRATED` marker (issue
                        // #1317). `MIGRATED` is an
                        // internal forwarding state. A public start API
                        // must not leak it as if the run were nonterminal.
                        let mut attached_seal = seal;
                        attached_seal.state = attached_seal.effective_terminal_state().to_string();
                        return Ok((
                            StartedWorkflowExecution::attached(attached_seal),
                            Vec::new(),
                            tx_deferred_checks,
                            Vec::new(),
                        ));
                    }
                    // FAILED/CANCELLED: fall through, the INSERT below
                    // replaces it exactly as `AllowDuplicateFailedOnly`
                    // already does for any other failed/cancelled prior.
                }
            }
        }

        // Authoritative locked gate (issue #618, PR #1014).
        // TerminateIfRunning is gated unlocked at POINT 1 above. Every other
        // policy takes the `FOR UPDATE` lock on any non-sealed prior FIRST,
        // before the INSERT. So the create-vs-attach decision the gate keys
        // on is made on ONE stable, locked state. This closes the
        // seal-under-lock TOCTOU. A prior can seal (to CONTINUED_AS_NEW /
        // TERMINATED) between an unlocked pre-read and the start. The
        // `for_update()` filter excludes it, so this catches the fresh
        // replacement it would otherwise leak. The INSERT /
        // `..._by_key_for_update` load below reuses the lock.
        // `reject_fresh_if_debounced` starts pass `gate = None`, so this never
        // runs on the debounce path.
        //
        // Runs AFTER the reconciled-seal block above (issue #1596). That
        // block already returned for the two outcomes that admit no new
        // execution. Reaching here means one of two things: no reconciled
        // seal applies, or one did and was FAILED/CANCELLED. Either way, the
        // INSERT below is a genuine fresh create the gate may legitimately
        // block.
        //
        // Recompute the fast-path predicate from the (cloned) request.
        // POINT 1 + the pre-check already applied the unlocked gate for the
        // state-independent `terminate_via_pre_check` case, so skip it here.
        // Every other policy takes the locked read and keys the gate on the
        // create-vs-attach decision for the LOCKED prior state. That includes
        // conflict-driven Terminate with a non-`TerminateIfRunning` reuse, and
        // `TerminateIfRunning` + `UseExisting`/`Fail`.
        let terminate_via_pre_check = request.reuse_policy
            == WorkflowIdReusePolicy::TerminateIfRunning
            && effective_active_conflict_behavior(request.reuse_policy, request.conflict_policy)
                == ActiveConflictBehavior::Terminate;
        if let Some(mode) = gate
            && !terminate_via_pre_check
            && !reject_fresh_if_debounced
        {
            let prior = try_load_active_execution_for_update(
                conn,
                request.workflow_name,
                request.workflow_id,
            )
            .await?;
            // A tenant conflict outranks a closed gate (issue #1977).
            if let Some(prior) = prior.as_ref() {
                refuse_other_tenant(&request, prior)?;
            }
            if start_will_create_new_execution(
                prior.as_ref().map(|e| e.state.as_str()),
                request.reuse_policy,
                request.conflict_policy,
            ) {
                admit_fresh_start(
                    mode,
                    metrics,
                    request.workflow_name,
                    request.queue_name,
                    shard_id_value,
                    request.owner,
                )?;
            }
        }

        let inserted = if encode_failure.is_some() {
            // The row holds a placeholder, so probe instead of insert. The
            // probe sees what the unique index would reject. With no
            // occupant this start needs a new run, so raise the codec error.
            if try_load_active_execution_for_update(
                conn,
                request.workflow_name,
                request.workflow_id,
            )
            .await?
            .is_none()
            {
                refuse_unencoded(&mut encode_failure)?;
            }
            None
        } else {
            start_pipeline::insert_run(conn, &row).await?
        };

        if let Some(started) = inserted {
            // Atomic debounce gate: this INSERT is a fresh start. A debounced
            // workflow that must go through debounce admission rolls it back
            // and signals the caller. There is no TOCTOU: the decision is made
            // here under the inserted row, not via an unlocked pre-scan.
            if reject_fresh_if_debounced {
                return Err(HarvestError::DebounceFreshStart {
                    workflow_name: request.workflow_name.to_string(),
                    workflow_id: request.workflow_id.to_string(),
                });
            }
            if request.start_at.is_some_and(|sa| sa < now) {
                return Err(HarvestError::Config(
                    "Requested start_at is in the past".to_string(),
                ));
            }
            // Enforce the input cap only on the fresh-insert path. Duplicates
            // never reach here so the reuse-policy outcome is unaffected.
            refuse_input_over_cap(&request)?;
            // Quota admission counts every non-terminal row on the key
            // (issue #1228, Finding 1). That count includes an incumbent
            // the `cancel_running` supersede pass below is about to cancel.
            // A quota check that ignores this sees the key at its cap and
            // rejects the newer request before supersede ever runs. This
            // silently defeats `cancel_running` under a tight cap.
            //
            // Fixed by a dry-run credit, not by moving supersede earlier.
            // The actual cancellation must stay AFTER this row's own
            // `WorkflowStarted` event and task are durable. See
            // `run_latest_wins_supersede`'s own doc comment for why. So
            // quota admission instead asks how many runs supersede WOULD
            // shed right now, and their history bytes. It cancels nothing
            // yet.
            //
            // The credit is computed INSIDE `enforce_quota_admission`,
            // after it takes the quota lock (issue #1228 review, P1). A
            // scan taken here, before that lock, could go stale. A
            // concurrent admission for the SAME quota key could race in
            // between the scan and the check. Only the description is
            // built here; see `PendingSupersede`.
            //
            // Skipped when quota enforcement cannot use the result. That
            // covers no policy, no declared cap, or no resolvable quota
            // key. A workflow with no quota pays no extra query for a
            // credit it can never spend (issue #1228).
            let pending_supersede = if request.concurrency_on_conflict.is_cancel_running()
                && let Some(concurrency_key) = request.concurrency_key.as_deref()
                && quota_enforcement_policy.is_some_and(|p| p.has_any_cap())
                && quota_key.is_some()
            {
                Some(PendingSupersede {
                    concurrency_key,
                    concurrency_limit: request.concurrency_limit.unwrap_or(1),
                    self_exec_id: exec_id,
                })
            } else {
                None
            };
            // Enforce the declared per-tenant resource quota (issue #946) on
            // the fresh-insert path only, exactly like the payload cap above.
            // An ATTACH to an existing execution never reaches here. So a
            // reuse-policy attach can never be rejected by a cap meant to
            // bound admission. `replace_execution`, the other row-creation
            // branch inside this same transaction, ALSO calls
            // `enforce_quota_admission`. So the two paths can never enforce
            // the cap differently. Pass
            // `quota_enforcement_policy` (not the bare `quota_policy`) so a
            // workflow-level retry continuation is exempt (see its
            // definition above) while a genuinely fresh start is not.
            let credited_ids = enforce_quota_admission(
                conn,
                quota_enforcement_policy,
                quota_key.as_deref(),
                request.workflow_name,
                metrics,
                pending_supersede,
                exec_id,
            )
            .await?;
            // Resolve last-completion-result carryover (issue #488).
            // Runs inside the same transaction on the same shard-local
            // connection so the read is consistent with the just-inserted
            // row. Excludes the new row (`id != exec_id`) as a safety
            // guard. The new row has state RUNNING, not COMPLETED, so it can
            // never match. The explicit exclusion is defensive.
            let carryover = if let Some(sched_id) = request.schedule_id {
                resolve_carryover(
                    conn,
                    sched_id,
                    exec_id.as_uuid(),
                    request.scheduled_for,
                    codecs,
                )
                .await?
            } else {
                (None, None)
            };
            let started_event = started_event(&request, target_start_time, carryover);
            store::append_events_with_codecs(conn, exec_id, &[started_event], 0, codecs).await?;
            queue::enqueue(conn, &enqueue).await?;

            // Latest-wins supersede (issue #811). Runs HERE -- inside the start
            // transaction, AFTER our own row + task are durable, and only on the
            // fresh-insert path -- so:
            //   * a start never cancels the incumbent and then attaches to it, and
            //   * an attach (`created == false`) never cancels anything.
            // The advisory lock inside `supersede_running_for_key` serializes
            // concurrent admissions for the same key. That makes AC6's
            // "later-admitted run wins" a function of admission order rather
            // than wall-clock. It re-acquires the SAME per-key lock the dry-run
            // credit above already took, so this never contends with itself.
            let (tx_cancel_metrics, supersede_deferred) = run_latest_wins_supersede(
                conn,
                &request,
                exec_id,
                &mut tx_deferred_checks,
                metrics,
                &credited_ids,
                quota_enforcement_policy,
                quota_key.as_deref(),
            )
            .await?;

            return Ok((
                started,
                supersede_deferred,
                tx_deferred_checks,
                tx_cancel_metrics,
            ));
        }

        // INSERT was a no-op: a NON-SEALED prior existed at INSERT time
        // (the active-uniqueness partial index only covers non-sealed
        // states). Lock that prior row to decide what to do.
        //
        // Seal-race retry (issue #685). Concurrent `terminate_existing` (or
        // any replace-type) starts can race on the same
        // `(workflow_name, workflow_id)`. A LOSER can then reach this load
        // AFTER a concurrent winner has sealed the prior it locked and
        // inserted a fresh RUNNING replacement. The seal
        // (-> CONTINUED_AS_NEW/TERMINATED) excludes the prior from this
        // load's non-sealed filter.
        //
        // The loser's first `FOR UPDATE` SELECT took its statement snapshot
        // before the winner committed. It blocks on the prior's row lock. On
        // the winner's commit, EvalPlanQual filters the prior out. The
        // winner's freshly-inserted row is invisible to that same
        // statement's snapshot, so the load returns `None`.
        //
        // Under READ COMMITTED each SELECT statement gets a FRESH snapshot.
        // So a re-issued load after the winner's commit picks up the
        // replacement RUNNING row. The start then CONVERGES
        // (last-writer-wins) instead of surfacing a transient `NotFound`.
        // The loser holds no conflicting lock after a `None` load.
        // `ON CONFLICT DO NOTHING` never locks the conflicting row, and a
        // `None` `FOR UPDATE` locks nothing. So the retry is safe.
        //
        // Once a row IS found and `FOR UPDATE`-locked, no rival can seal it
        // out from under this transaction's `inline_cancel` +
        // `replace_execution`. A rival must first take the same lock, which
        // blocks until this transaction commits. Each retry's `FOR UPDATE`
        // blocks on the current lock holder, so this is not a busy-loop. The
        // small backoff only guards the "sealed without a replacement" case
        // (e.g. a concurrent reset). There the cap falls back to the
        // pre-existing `NotFound`.
        //
        // Non-racing requests never reach a `None` here, because the prior is
        // still non-sealed under the lock. So this is transparent to the
        // common path across every reuse/conflict policy.
        let existing = {
            let mut existing: Option<WorkflowExecution> = None;
            for attempt in 0..=SEAL_RACE_MAX_LOAD_RETRIES {
                match load_workflow_execution_by_key_for_update(
                    conn,
                    request.workflow_name,
                    request.workflow_id,
                )
                .await
                {
                    Ok(row) => {
                        existing = Some(row);
                        break;
                    }
                    // Seal race: retry with a fresh statement snapshot until
                    // the winner's replacement row is visible. Once the cap is
                    // exhausted, fall through to the terminal NotFound.
                    Err(HarvestError::NotFound(_)) if attempt < SEAL_RACE_MAX_LOAD_RETRIES => {
                        tokio::time::sleep(std::time::Duration::from_millis(
                            SEAL_RACE_LOAD_BACKOFF_MS,
                        ))
                        .await;
                    }
                    Err(e) => return Err(e),
                }
            }
            match existing {
                Some(row) => row,
                None => {
                    return Err(HarvestError::NotFound(format!(
                        "workflow execution {}/{}",
                        request.workflow_name, request.workflow_id
                    )));
                }
            }
        };

        // A MIGRATED seal whose live copy has since finished is not an
        // active conflict any more (issue #1317). `is_active_conflict_state`
        // classifies `MIGRATED` as active unconditionally. That is right
        // while the live run is going but wrong forever after. Nothing
        // else ever re-checks it, so a start of the same business key
        // attached to a dead seal permanently. `migrated_run_terminal_at`
        // is the reconciler's record that the live copy has finished;
        // treat that exactly like any other terminal prior below.
        // Issue #1977: a tenant-bound start must not attach to, cancel,
        // replace or seal a run of another tenant. The row lock is held, so
        // the check and every branch below see the same row.
        refuse_other_tenant(&request, &existing)?;

        let seal_observed_terminal =
            existing.state == "MIGRATED" && existing.migrated_run_terminal_at.is_some();

        // Branch on active-vs-terminal FIRST (issue #685). The orthogonal
        // conflict axis governs an ACTIVE (RUNNING/PAUSED) prior. The reuse
        // axis governs a terminal non-sealed prior exactly as before; the
        // conflict axis has no effect there.
        if is_active_conflict_state(&existing.state) && !seal_observed_terminal {
            match effective_active_conflict_behavior(request.reuse_policy, request.conflict_policy)
            {
                // Return the existing running/paused execution unchanged —
                // no new WorkflowStarted event, no task enqueued, no cancel.
                ActiveConflictBehavior::Attach => Ok((
                    StartedWorkflowExecution::attached(existing),
                    Vec::new(),
                    tx_deferred_checks,
                    Vec::new(),
                )),

                ActiveConflictBehavior::Fail => Err(HarvestError::AlreadyExists {
                    existing_exec_id: ExecutionId::from_uuid(existing.id),
                    existing_state: existing.state,
                }),

                // Cancel the active prior and start fresh (this is exactly
                // the pre-#685 `TerminateIfRunning` active branch). Gate it
                // before cancelling anything so a debounced workflow is
                // routed to admission instead. PAUSED is active and occupies
                // the uniqueness slot, so it must be cancelled before
                // `replace_execution` seals it (issue #383). Reaching this
                // point after the two-transaction pre-check cancel means an
                // extreme-concurrency race: the prior is still active under
                // the lock. The cancel is inlined here, so the new start is
                // not silently blocked.
                //
                // Concurrency note (issue #685): concurrent
                // `terminate_existing` starts of the SAME
                // `(workflow_name, workflow_id)` against one live prior are
                // last-writer-wins and CONVERGE to a single surviving run.
                // `terminate_existing` has no pre-check, so more contenders
                // reach this inline branch than the pre-#685
                // `TerminateIfRunning` path did. A loser can observe the
                // winner seal the prior row it locked. The seal-race loop
                // around the load above retries it internally: a fresh READ
                // COMMITTED snapshot picks up the winner's replacement RUNNING
                // row. So no transient `NotFound` is surfaced. It does NOT
                // corrupt data, deadlock, or double-run (the seal + insert is
                // transactional; `use_existing` never enters this branch).
                ActiveConflictBehavior::Terminate => {
                    if reject_fresh_if_debounced {
                        return Err(HarvestError::DebounceFreshStart {
                            workflow_name: request.workflow_name.to_string(),
                            workflow_id: request.workflow_id.to_string(),
                        });
                    }
                    // A rebalanced prior (issue #964) cannot be terminated
                    // FROM HERE, and replacing it would be actively unsafe.
                    //
                    // `MIGRATED`/`MIGRATING` are active conflicts because the
                    // run is still live, just on another shard. But this
                    // branch's `inline_cancel` only matches `RUNNING`/`PAUSED`,
                    // so it would no-op against the seal. `replace_execution`
                    // would then seal that row `CONTINUED_AS_NEW` and insert a
                    // fresh run here. `CONTINUED_AS_NEW` is excluded from the
                    // active-uniqueness index. So the business key would be
                    // released while the real run keeps executing on its target
                    // shard. That gives TWO live runs for one key, the exact
                    // outcome that widening `is_active_conflict_state` exists
                    // to prevent.
                    //
                    // Terminating the live copy is not this function's job. It
                    // holds one connection to one shard, and the live copy is
                    // on another database. So refuse, retryably, naming where
                    // the run actually is. The caller cancels it there and
                    // starts again, or waits for the migration to settle.
                    if matches!(existing.state.as_str(), "MIGRATED" | "MIGRATING") {
                        return Err(HarvestError::ShardUnavailable {
                            shard_id: existing.migrated_to_shard.unwrap_or(existing.shard_id),
                            reason: format!(
                                "workflow_id '{}' is held by execution {} which has been \
                                 rebalanced onto another shard (state {}); its live copy \
                                 cannot be terminated from this shard, so the start is \
                                 refused rather than creating a second live run. Cancel or \
                                 terminate the execution by id, then retry.",
                                request.workflow_id,
                                ExecutionId::from_uuid(existing.id),
                                existing.state,
                            ),
                        });
                    }
                    refuse_unencoded(&mut encode_failure)?;
                    let mut tx_cancel_metrics = vec![StartCancelledRun::terminated(
                        existing.workflow_name.clone(),
                        existing.queue_name.clone(),
                    )];
                    let mut deferred = inline_cancel(
                        conn,
                        ExecutionId::from_uuid(existing.id),
                        &mut tx_deferred_checks,
                        codecs,
                    )
                    .await?;
                    let (started_wf, mut extra_deferred, credited_ids) = replace_execution(
                        conn,
                        existing,
                        &row,
                        &enqueue,
                        exec_id,
                        &request,
                        now,
                        quota_enforcement_policy,
                        quota_key.as_deref(),
                        metrics,
                        codecs,
                    )
                    .await?;
                    deferred.append(&mut extra_deferred);
                    // A replacement is a fresh admission too (issue #811): shed
                    // other runs on the key, not just our own prior.
                    let (mut sup_metrics, mut sup_deferred) = run_latest_wins_supersede(
                        conn,
                        &request,
                        exec_id,
                        &mut tx_deferred_checks,
                        metrics,
                        &credited_ids,
                        quota_enforcement_policy,
                        quota_key.as_deref(),
                    )
                    .await?;
                    tx_cancel_metrics.append(&mut sup_metrics);
                    deferred.append(&mut sup_deferred);
                    Ok((started_wf, deferred, tx_deferred_checks, tx_cancel_metrics))
                }
            }
        } else {
            // Terminal non-sealed prior (COMPLETED/FAILED/CANCELLED/
            // TIMED_OUT/SUSPENDED): reuse axis only, byte-for-byte identical
            // to the pre-#685 behavior.
            match request.reuse_policy {
                WorkflowIdReusePolicy::AllowDuplicate => Ok((
                    StartedWorkflowExecution::attached(existing),
                    Vec::new(),
                    tx_deferred_checks,
                    Vec::new(),
                )),

                WorkflowIdReusePolicy::RejectDuplicate => Err(HarvestError::AlreadyExists {
                    existing_exec_id: ExecutionId::from_uuid(existing.id),
                    existing_state: existing.state,
                }),

                WorkflowIdReusePolicy::AllowDuplicateFailedOnly => {
                    // A reconciled `MIGRATED` seal's own `state` stays
                    // `MIGRATED` forever, never `FAILED`/`CANCELLED` (fresh
                    // review, P2 follow-up). `effective_terminal_state`
                    // reads the live copy's OWN observed terminal state
                    // for exactly that row. A failed live copy still
                    // replaces here, instead of silently attaching to a
                    // dead seal.
                    let effective_state = existing.effective_terminal_state().to_string();
                    match effective_state.as_str() {
                        "FAILED" | "CANCELLED" => {
                            // Replacing a terminal prior is a fresh start.
                            if reject_fresh_if_debounced {
                                return Err(HarvestError::DebounceFreshStart {
                                    workflow_name: request.workflow_name.to_string(),
                                    workflow_id: request.workflow_id.to_string(),
                                });
                            }
                            // Only these two explicitly abnormal states start fresh.
                            refuse_unencoded(&mut encode_failure)?;
                            let (started_wf, mut deferred, credited_ids) = replace_execution(
                                conn,
                                existing,
                                &row,
                                &enqueue,
                                exec_id,
                                &request,
                                now,
                                quota_enforcement_policy,
                                quota_key.as_deref(),
                                metrics,
                                codecs,
                            )
                            .await?;
                            // Replacing our own terminal prior still admits a new
                            // run into the key's population (issue #811).
                            let (sup_metrics, mut sup_deferred) = run_latest_wins_supersede(
                                conn,
                                &request,
                                exec_id,
                                &mut tx_deferred_checks,
                                metrics,
                                &credited_ids,
                                quota_enforcement_policy,
                                quota_key.as_deref(),
                            )
                            .await?;
                            deferred.append(&mut sup_deferred);
                            Ok((started_wf, deferred, tx_deferred_checks, sup_metrics))
                        }
                        _ => {
                            // COMPLETED, TIMED_OUT, SUSPENDED, or any other
                            // terminal state: return the existing execution
                            // unchanged.
                            Ok((
                                StartedWorkflowExecution::attached(existing),
                                Vec::new(),
                                tx_deferred_checks,
                                Vec::new(),
                            ))
                        }
                    }
                }

                WorkflowIdReusePolicy::TerminateIfRunning => {
                    // TerminateIfRunning always starts fresh (replace). Gate
                    // it before replacing so a debounced workflow is routed
                    // to admission instead. The prior is terminal here (an
                    // active prior takes the branch above), so no inline
                    // cancel is needed.
                    if reject_fresh_if_debounced {
                        return Err(HarvestError::DebounceFreshStart {
                            workflow_name: request.workflow_name.to_string(),
                            workflow_id: request.workflow_id.to_string(),
                        });
                    }
                    refuse_unencoded(&mut encode_failure)?;
                    let (started_wf, mut extra_deferred, credited_ids) = replace_execution(
                        conn,
                        existing,
                        &row,
                        &enqueue,
                        exec_id,
                        &request,
                        now,
                        quota_enforcement_policy,
                        quota_key.as_deref(),
                        metrics,
                        codecs,
                    )
                    .await?;
                    // Same as the two arms above: a replacement admits a new run
                    // (issue #811).
                    let (sup_metrics, mut sup_deferred) = run_latest_wins_supersede(
                        conn,
                        &request,
                        exec_id,
                        &mut tx_deferred_checks,
                        metrics,
                        &credited_ids,
                        quota_enforcement_policy,
                        quota_key.as_deref(),
                    )
                    .await?;
                    extra_deferred.append(&mut sup_deferred);
                    Ok((started_wf, extra_deferred, tx_deferred_checks, sup_metrics))
                }
            }
        }
    })
    .await;
    let main_result = tx_pipeline::finish(conn, body).await;

    match main_result {
        Ok((
            cancel_result,
            mut deferred_starts,
            mut trans_deferred_checks,
            mut trans_cancel_metrics,
        )) => {
            // Spawn order: the pre-check cancellation's follow-ups first, then the
            // start's own deferred follow-ups — all returned for the caller to spawn
            // after its outer commit.
            pre_check.deferred.append(&mut deferred_starts);
            pre_check.checks.append(&mut trans_deferred_checks);
            pre_check.cancelled.append(&mut trans_cancel_metrics);
            Ok((
                cancel_result,
                pre_check.deferred,
                pre_check.checks,
                pre_check.cancelled,
            ))
        }
        Err(e) => {
            pre_check.settle(conn, in_outer_transaction, metrics).await;
            Err(e)
        }
    }
}

/// The follow-ups of a `TerminateIfRunning` pre-check cancellation.
#[derive(Default)]
struct PreCheckCancel {
    deferred: Vec<DeferredTriggerStart>,
    checks: Vec<crate::execution::DeferredCheck>,
    cancelled: Vec<StartCancelledRun>,
}

impl PreCheckCancel {
    /// Run the follow-ups of a start that failed after its pre-check.
    ///
    /// The pre-check cancel may already be durable (Transaction 1 committed).
    /// For a top-level caller, spawn its follow-ups now: the cancellation is
    /// permanent even though no new run started. For a caller inside an outer
    /// transaction, that transaction rolls the cancellation back. So suppress
    /// the spawn and let the caller's rollback revert everything.
    async fn settle(
        self,
        conn: &mut AsyncPgConnection,
        in_outer_transaction: bool,
        metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    ) {
        if in_outer_transaction {
            return;
        }
        for start in self.deferred {
            start.spawn();
        }
        let _ = check_and_report_unfinished_handlers_batch(conn, &self.checks, metrics).await;
        if let Some(m) = metrics {
            emit_start_cancel_metrics(m, &self.cancelled);
        }
    }
}

/// The first event of a run. `carryover` is the last completion result and the
/// last error of its schedule.
fn started_event(
    request: &StartWorkflowParams<'_>,
    timestamp: Timestamp,
    carryover: (Option<serde_json::Value>, Option<String>),
) -> WorkflowEvent {
    WorkflowEvent::WorkflowStarted {
        input: request.input.to_value(),
        timestamp,
        last_completion_result: carryover.0,
        last_error: carryover.1,
        scheduled_time: request.scheduled_for,
    }
}

/// Raise the encode error a start held back (issue #2054).
///
/// Call it before any write of the start's payload columns.
fn refuse_unencoded(held: &mut Option<HarvestError>) -> HarvestResult<()> {
    held.take().map_or(Ok(()), Err)
}
