//! The start helper variants, and the checks that classify a start.

use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;

use super::params::StartCancelledRun;
use super::params::StartWorkflowParams;
use super::params::StartedWorkflowExecution;
use super::params::emit_start_cancel_metrics;
use super::params::refuse_other_tenant_claim;
use super::start::start_or_load_workflow_execution_collect_with_codecs;
use super::unfinished_handlers::check_and_report_unfinished_handlers_batch;
use crate::completion_trigger::DeferredTriggerStart;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::store;
use crate::types::ExecutionId;
use crate::types::WorkflowIdConflictPolicy;
use crate::types::WorkflowIdReusePolicy;

/// Start a workflow execution or load the existing one, applying the caller's
/// [`WorkflowIdReusePolicy`] when a duplicate `(workflow_name, workflow_id)`
/// collision occurs.
///
/// Thin wrapper around [`start_or_load_workflow_execution_collect`] that spawns
/// any deferred completion-trigger starts before returning.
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
/// For `TerminateIfRunning` + RUNNING the cancel is performed in a separate
/// transaction (Transaction 1) before the start transaction (Transaction 2). A
/// failure between the two leaves the prior workflow CANCELLED with no new run
/// started. The caller can retry with the same policy to get a fresh run.
///
/// # Errors
///
/// - [`HarvestError::AlreadyExists`] when `RejectDuplicate` rejects.
/// - [`HarvestError::Database`] for insert/query failures.
/// - Propagates queue/event-store failures from the start transaction.
pub async fn start_or_load_workflow_execution(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    gate: Option<crate::admission_gate::GateMode>,
) -> HarvestResult<StartedWorkflowExecution> {
    start_or_load_workflow_execution_with_codecs(
        conn,
        request,
        gate,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`start_or_load_workflow_execution`], encoding `WorkflowStarted.input` /
/// `last_completion_result` through `codecs` (issue #1243).
///
/// # Errors
///
/// Same as [`start_or_load_workflow_execution`].
pub async fn start_or_load_workflow_execution_with_codecs(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<StartedWorkflowExecution> {
    // Top-level caller (`in_outer_transaction = false`). A TerminateIfRunning
    // pre-check cancellation can commit and the replacement start then fail.
    // The collect fn then spawns the cancellation's follow-ups itself before
    // returning Err.
    // The start writes a `PENDING` task row, so it raises a dispatch hint
    // (issue #1312). Buffer it here and publish after the call returns: this is
    // the self-owned transaction path, so the row is durable by then.
    //
    // `Box::pin` keeps this future off the caller's stack. The collect future
    // is large, and every caller of this function inlines it. An unboxed future
    // here pushes each caller over the `clippy::large_futures` threshold.
    let (collected, hints) = Box::pin(crate::dispatch::buffered(
        start_or_load_workflow_execution_collect_with_codecs(
            conn, request, false, false, None, gate, codecs,
        ),
    ))
    .await;
    let (result, deferred_starts, deferred_checks, _cancel_metrics) = collected?;
    crate::dispatch::publish_now(hints).await;
    for start in deferred_starts {
        start.spawn();
    }
    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, None).await;
    Ok(result)
}

pub async fn start_or_load_workflow_execution_with_metrics(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
) -> HarvestResult<StartedWorkflowExecution> {
    start_or_load_workflow_execution_with_metrics_and_codecs(
        conn,
        request,
        metrics,
        gate,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`start_or_load_workflow_execution_with_metrics`], encoding
/// `WorkflowStarted.input` / `last_completion_result` through `codecs` (issue
/// #1243).
///
/// # Errors
///
/// Same as [`start_or_load_workflow_execution_with_metrics`].
pub async fn start_or_load_workflow_execution_with_metrics_and_codecs(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<StartedWorkflowExecution> {
    // Same post-commit publish as `start_or_load_workflow_execution`.
    // `Box::pin` for the same reason as the call above.
    let (collected, hints) = Box::pin(crate::dispatch::buffered(
        start_or_load_workflow_execution_collect_with_codecs(
            conn, request, false, false, metrics, gate, codecs,
        ),
    ))
    .await;
    let (result, deferred_starts, deferred_checks, cancel_metrics) = collected?;
    crate::dispatch::publish_now(hints).await;
    for start in deferred_starts {
        start.spawn();
    }
    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, metrics).await;
    if let Some(m) = metrics {
        emit_start_cancel_metrics(m, &cancel_metrics);
    }
    Ok(result)
}

/// Outcome of [`start_or_load_workflow_execution_idempotent`] (issue #808).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdempotentStartOutcome {
    /// This request reserved the `idempotency_key` and performed the start.
    Started(StartedWorkflowExecution),
    /// An earlier same-`idempotency_key` start already created the execution;
    /// this request was a no-op returning that existing run.
    Deduplicated {
        /// The already-created execution's id.
        exec_id: ExecutionId,
        /// The already-created execution's `workflow_id`.
        workflow_id: String,
        /// The already-created execution's current state string.
        state: String,
    },
}

/// Start a workflow with request-scoped idempotency (issue #808).
///
/// Reserves a `(workflow_name, idempotency_key)` claim and performs the start in
/// a **single transaction**, so the two are atomic. If the start fails (a
/// reuse-policy conflict, a validation error, ...), the reservation rolls back,
/// so a retry can start fresh. An earlier start may already have claimed the
/// same key, and its execution may still exist. Then this is a no-op that
/// returns that run ([`IdempotentStartOutcome::Deduplicated`]): no second
/// `WorkflowStarted` event, no second enqueued task.
///
/// The idempotency dedupe **precedes and short-circuits** the reuse-policy
/// matrix keyed on `workflow_id`: a duplicate key never even reaches
/// `start_or_load_workflow_execution_collect`. When the key is *fresh*, the
/// normal reuse-policy semantics apply unchanged.
///
/// Deferred trigger starts, unfinished-handler checks, and cancellation metrics
/// produced by an admitted start are dispatched after the transaction commits,
/// mirroring [`start_or_load_workflow_execution_with_metrics`].
///
/// `window_secs` is the retention window in seconds (see
/// [`crate::start_idempotency`]).
///
/// # Errors
/// - [`HarvestError::AlreadyExists`] when the underlying reuse policy rejects.
/// - Propagates database / queue / event-store failures (rolling the reservation
///   back).
pub async fn start_or_load_workflow_execution_idempotent(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    idempotency_key: &str,
    window_secs: f64,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
) -> HarvestResult<IdempotentStartOutcome> {
    start_or_load_workflow_execution_idempotent_with_codecs(
        conn,
        request,
        idempotency_key,
        window_secs,
        metrics,
        gate,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`start_or_load_workflow_execution_idempotent`], encoding
/// `WorkflowStarted.input` / `last_completion_result` through `codecs` (issue
/// #1243).
///
/// # Errors
///
/// Same as [`start_or_load_workflow_execution_idempotent`].
#[allow(clippy::too_many_arguments)]
pub async fn start_or_load_workflow_execution_idempotent_with_codecs(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    idempotency_key: &str,
    window_secs: f64,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<IdempotentStartOutcome> {
    let new_exec_id = request.exec_id;
    let shard_id = request.shard_id();

    let (outcome, deferred_starts, deferred_checks, cancel_metrics) =
        Box::pin(conn.transaction::<(
            IdempotentStartOutcome,
            Vec<DeferredTriggerStart>,
            Vec<crate::execution::DeferredCheck>,
            Vec<StartCancelledRun>,
        ), HarvestError, _>(async |conn| {
            let request = request;
            // `gate` and `metrics` are `Copy`; captured directly by the `async |conn|` closure.
            match crate::start_idempotency::reserve_start_idempotency(
                conn,
                request.workflow_name,
                idempotency_key,
                new_exec_id,
                shard_id,
                window_secs,
            )
            .await?
            {
                crate::start_idempotency::StartIdempotencyReservation::Duplicate {
                    exec_id,
                    workflow_id,
                    state,
                } => {
                    refuse_other_tenant_claim(conn, &request, exec_id).await?;
                    Ok((
                        IdempotentStartOutcome::Deduplicated {
                            exec_id,
                            workflow_id,
                            state,
                        },
                        Vec::new(),
                        Vec::new(),
                        Vec::new(),
                    ))
                }
                crate::start_idempotency::StartIdempotencyReservation::Reserved => {
                    let workflow_name = request.workflow_name;
                    let (started, ds, dc, cm) =
                        start_or_load_workflow_execution_collect_with_codecs(
                            conn, request, true, false, metrics, gate, codecs,
                        )
                        .await?;
                    // The reserve wrote the claim pointing at `new_exec_id`.
                    // The reuse policy can resolve this fresh-key start to an
                    // *existing* run (e.g. AllowDuplicate attaching to a prior
                    // workflow_id collision). Then `new_exec_id` was never
                    // inserted. Repoint the claim at the real run, so a later
                    // same-key request deduplicates cleanly. Otherwise it hits
                    // the defensive reclaim path and re-runs the start.
                    if started.exec_id != new_exec_id {
                        crate::start_idempotency::repoint_start_idempotency_claim(
                            conn,
                            workflow_name,
                            idempotency_key,
                            started.exec_id,
                        )
                        .await?;
                    }
                    Ok((IdempotentStartOutcome::Started(started), ds, dc, cm))
                }
            }
        }))
        .await?;

    for start in deferred_starts {
        start.spawn();
    }
    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, metrics).await;
    if let Some(m) = metrics {
        emit_start_cancel_metrics(m, &cancel_metrics);
    }
    Ok(outcome)
}

/// Will `start_or_load_workflow_execution_collect` CREATE a new execution (a new
/// admission), given the locked prior run's state and the reuse policy? (Issue
/// #618.)
///
/// Pure mirror of `start_or_load_workflow_execution_collect`'s attach-vs-create
/// decision. [`gate_checked_start_or_load`] uses it to apply the admission gate
/// exactly when a NEW execution is created. It skips the gate only for a
/// genuine idempotent ATTACH to an existing run.
///
/// `prior_state` is the state of the `(workflow_name, workflow_id)` row that
/// occupies the active-uniqueness index. That is the value
/// [`try_load_active_execution_for_update`] /
/// [`load_workflow_execution_by_key_for_update`] return. BOTH exclude the
/// sealed `CONTINUED_AS_NEW`/`TERMINATED` states. So `None` means "no
/// non-sealed prior" (no prior at all, or only a sealed one): the `INSERT`
/// succeeds and a fresh execution is created. `Some(state)` means the `INSERT`
/// is a no-op and the reuse policy decides attach-vs-replace.
///
/// The matrix mirrors `_collect` exactly. It was verified against the code,
/// not the `SignalWithStart` matrix. That matrix escalates terminal-prior
/// attaches to fresh starts, which `_collect` (the path this primitive calls)
/// does NOT do:
///
/// - `None` (no non-sealed prior) → CREATE.
/// - `AllowDuplicate` + any non-sealed prior → ATTACH (`from_row(existing, false)`,
///   unconditional — including a terminal `COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`
///   prior; no new admission).
/// - `RejectDuplicate` + any non-sealed prior → `Err(AlreadyExists)`. Nothing
///   starts, so there is no admission. It counts as "no create" (the gate is
///   irrelevant).
/// - `AllowDuplicateFailedOnly` + prior `FAILED`/`CANCELLED` → CREATE
///   (`replace_execution`); any other non-sealed state → ATTACH.
/// - `TerminateIfRunning` + any non-sealed prior → CREATE (`replace_execution`,
///   always; the live-prior pre-check cancels first, then it replaces).
///
/// The `conflict_policy` axis (issue #685) overrides the behavior for an
/// *active* (RUNNING/PAUSED) prior. `Fail`/`UseExisting` never create a fresh
/// run; `TerminateExisting` always does. `Unspecified` defers to the reuse
/// policy's native active behavior, so the matrix above is preserved exactly.
#[must_use]
pub fn start_will_create_new_execution(
    prior_state: Option<&str>,
    reuse_policy: WorkflowIdReusePolicy,
    conflict_policy: WorkflowIdConflictPolicy,
) -> bool {
    // `None` = no non-sealed prior occupies the uniqueness slot → the INSERT
    // succeeds → a fresh execution is created (covers "no prior" and "sealed prior").
    prior_state.is_none_or(|state| {
        if is_active_conflict_state(state) {
            // Active prior: the conflict axis decides. Only a Terminate resolution
            // creates a fresh run (cancel-if-live, then replace).
            matches!(
                effective_active_conflict_behavior(reuse_policy, conflict_policy),
                ActiveConflictBehavior::Terminate
            )
        } else {
            // Terminal non-sealed prior (COMPLETED/FAILED/CANCELLED/TIMED_OUT/
            // SUSPENDED): the reuse axis decides, unchanged from today. The
            // conflict axis has no effect on a terminal prior.
            match reuse_policy {
                // AllowDuplicate ATTACHES; RejectDuplicate errors AlreadyExists —
                // neither creates a new execution.
                WorkflowIdReusePolicy::AllowDuplicate | WorkflowIdReusePolicy::RejectDuplicate => {
                    false
                }
                // Replace only a FAILED/CANCELLED prior; otherwise attach.
                WorkflowIdReusePolicy::AllowDuplicateFailedOnly => {
                    matches!(state, "FAILED" | "CANCELLED")
                }
                // Always replaces (cancel-if-live, then replace) → fresh create.
                WorkflowIdReusePolicy::TerminateIfRunning => true,
            }
        }
    })
}

/// The three possible resolutions of an ACTIVE-prior collision (issue #685).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveConflictBehavior {
    /// Return `Err(AlreadyExists)`.
    Fail,
    /// Return the existing running/paused execution's handle (`created == false`).
    Attach,
    /// Cancel the active prior and start a fresh run.
    Terminate,
}

/// True for the states that count as "active" for conflict purposes: RUNNING,
/// PAUSED (issue #685). Matches how `TerminateIfRunning`'s pre-check already
/// treats them. SUSPENDED is not a persisted state.
#[must_use]
pub fn is_active_conflict_state(state: &str) -> bool {
    // `MIGRATED` and `MIGRATING` (issue #964) are active conflicts even though
    // neither row will ever run again where it sits. A `MIGRATED` row is the
    // seal left behind when the run was rebalanced onto another shard. The run
    // is still live, just elsewhere. Treating it as a "terminal prior" would
    // let a start of the same business key create a SECOND live run. A
    // `MIGRATING` row is a staged copy holding the identity mid-migration.
    matches!(state, "RUNNING" | "PAUSED" | "MIGRATED" | "MIGRATING")
}

/// Resolve the effective active-prior behavior from the two orthogonal axes
/// (issue #685).
///
/// With `WorkflowIdConflictPolicy::Unspecified`, each reuse policy maps to its
/// documented native active behavior, so no existing caller changes.
#[must_use]
pub const fn effective_active_conflict_behavior(
    reuse: WorkflowIdReusePolicy,
    conflict: WorkflowIdConflictPolicy,
) -> ActiveConflictBehavior {
    match conflict {
        WorkflowIdConflictPolicy::Fail => ActiveConflictBehavior::Fail,
        WorkflowIdConflictPolicy::UseExisting => ActiveConflictBehavior::Attach,
        WorkflowIdConflictPolicy::TerminateExisting => ActiveConflictBehavior::Terminate,
        WorkflowIdConflictPolicy::Unspecified => match reuse {
            // NATIVE active behaviors of the 4 existing reuse policies. AllowDuplicate
            // and AllowDuplicateFailedOnly both natively attach to an active prior.
            WorkflowIdReusePolicy::AllowDuplicate
            | WorkflowIdReusePolicy::AllowDuplicateFailedOnly => ActiveConflictBehavior::Attach,
            WorkflowIdReusePolicy::RejectDuplicate => ActiveConflictBehavior::Fail,
            WorkflowIdReusePolicy::TerminateIfRunning => ActiveConflictBehavior::Terminate,
        },
    }
}

#[cfg(test)]
mod start_will_create_tests {
    use super::start_will_create_new_execution as will_create_impl;
    use crate::types::WorkflowIdConflictPolicy;
    use crate::types::WorkflowIdConflictPolicy::Unspecified;
    use crate::types::WorkflowIdReusePolicy::{
        AllowDuplicate, AllowDuplicateFailedOnly, RejectDuplicate, TerminateIfRunning,
    };

    // Thin shim preserving the pre-#685 2-arg call shape for the legacy cases
    // (conflict = Unspecified). The new active-conflict axis is exercised by the
    // sibling `active_conflict_tests` module.
    fn will_create(prior: Option<&str>, reuse: crate::types::WorkflowIdReusePolicy) -> bool {
        will_create_impl(prior, reuse, WorkflowIdConflictPolicy::Unspecified)
    }

    // The four non-sealed terminal states + the three non-sealed active states that
    // can occupy the uniqueness index. The index excludes CONTINUED_AS_NEW/TERMINATED,
    // so they surface as `None` here.
    const TERMINAL: [&str; 4] = ["COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"];
    const ACTIVE: [&str; 3] = ["RUNNING", "SUSPENDED", "PAUSED"];

    #[test]
    fn no_prior_always_creates() {
        for policy in [
            AllowDuplicate,
            RejectDuplicate,
            AllowDuplicateFailedOnly,
            TerminateIfRunning,
        ] {
            assert!(
                will_create(None, policy),
                "no non-sealed prior → INSERT succeeds → CREATE ({policy:?})"
            );
        }
    }

    #[test]
    fn allow_duplicate_always_attaches_to_a_non_sealed_prior() {
        // AllowDuplicate returns the existing run unconditionally (created=false) —
        // for BOTH live and terminal priors. It is NOT the SignalWithStart matrix
        // (which escalates a terminal-prior attach to a fresh start); this is the
        // standalone start_or_load path the primitive actually calls.
        for state in ACTIVE.iter().chain(TERMINAL.iter()) {
            assert!(
                !will_create(Some(state), AllowDuplicate),
                "AllowDuplicate attaches (no create) for prior state {state}"
            );
        }
    }

    #[test]
    fn reject_duplicate_never_creates_when_a_prior_exists() {
        // Err(AlreadyExists): nothing starts, so nothing is admitted.
        for state in ACTIVE.iter().chain(TERMINAL.iter()) {
            assert!(
                !will_create(Some(state), RejectDuplicate),
                "RejectDuplicate errors (no create) for prior state {state}"
            );
        }
    }

    #[test]
    fn allow_duplicate_failed_only_replaces_only_failed_or_cancelled() {
        assert!(will_create(Some("FAILED"), AllowDuplicateFailedOnly));
        assert!(will_create(Some("CANCELLED"), AllowDuplicateFailedOnly));
        // Every other non-sealed state attaches (no create).
        for state in ["RUNNING", "SUSPENDED", "PAUSED", "COMPLETED", "TIMED_OUT"] {
            assert!(
                !will_create(Some(state), AllowDuplicateFailedOnly),
                "AllowDuplicateFailedOnly attaches (no create) for prior state {state}"
            );
        }
    }

    #[test]
    fn terminate_if_running_always_replaces_a_non_sealed_prior() {
        for state in ACTIVE.iter().chain(TERMINAL.iter()) {
            assert!(
                will_create(Some(state), TerminateIfRunning),
                "TerminateIfRunning replaces (create) for prior state {state}"
            );
        }
    }

    // ---- issue #685: WorkflowIdConflictPolicy active-prior axis ----

    /// The pre-#685 truth table for `start_will_create_new_execution`, encoded
    /// explicitly. Any (reuse × state) with `conflict = Unspecified` MUST equal
    /// this value — the AC-6 no-regression guarantee.
    fn legacy_will_create(state: &str, reuse: crate::types::WorkflowIdReusePolicy) -> bool {
        match reuse {
            AllowDuplicate | RejectDuplicate => false,
            AllowDuplicateFailedOnly => matches!(state, "FAILED" | "CANCELLED"),
            TerminateIfRunning => true,
        }
    }

    #[test]
    fn unspecified_matches_today_for_every_state_and_reuse() {
        let states = [
            "RUNNING",
            "PAUSED",
            "SUSPENDED",
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
        ];
        for reuse in [
            AllowDuplicate,
            RejectDuplicate,
            AllowDuplicateFailedOnly,
            TerminateIfRunning,
        ] {
            for state in states {
                assert_eq!(
                    will_create_impl(Some(state), reuse, Unspecified),
                    legacy_will_create(state, reuse),
                    "Unspecified must equal legacy behavior for ({reuse:?}, {state})"
                );
            }
        }
    }

    #[test]
    fn active_prior_use_existing_never_creates() {
        for reuse in [
            AllowDuplicate,
            RejectDuplicate,
            AllowDuplicateFailedOnly,
            TerminateIfRunning,
        ] {
            for state in ["RUNNING", "PAUSED"] {
                assert!(
                    !will_create_impl(Some(state), reuse, WorkflowIdConflictPolicy::UseExisting),
                    "UseExisting attaches (no create) for active prior ({reuse:?}, {state})"
                );
            }
        }
    }

    #[test]
    fn active_prior_fail_never_creates() {
        for reuse in [
            AllowDuplicate,
            RejectDuplicate,
            AllowDuplicateFailedOnly,
            TerminateIfRunning,
        ] {
            for state in ["RUNNING", "PAUSED"] {
                assert!(
                    !will_create_impl(Some(state), reuse, WorkflowIdConflictPolicy::Fail),
                    "Fail errors (no create) for active prior ({reuse:?}, {state})"
                );
            }
        }
    }

    #[test]
    fn active_prior_terminate_existing_always_creates() {
        for reuse in [
            AllowDuplicate,
            RejectDuplicate,
            AllowDuplicateFailedOnly,
            TerminateIfRunning,
        ] {
            for state in ["RUNNING", "PAUSED"] {
                assert!(
                    will_create_impl(
                        Some(state),
                        reuse,
                        WorkflowIdConflictPolicy::TerminateExisting
                    ),
                    "TerminateExisting cancels + starts fresh for active prior ({reuse:?}, {state})"
                );
            }
        }
    }

    #[test]
    fn conflict_axis_has_no_effect_on_a_terminal_prior() {
        // The conflict axis governs ONLY active priors; a terminal prior is
        // decided entirely by the reuse axis regardless of conflict.
        for conflict in [
            WorkflowIdConflictPolicy::Unspecified,
            WorkflowIdConflictPolicy::Fail,
            WorkflowIdConflictPolicy::UseExisting,
            WorkflowIdConflictPolicy::TerminateExisting,
        ] {
            for reuse in [
                AllowDuplicate,
                RejectDuplicate,
                AllowDuplicateFailedOnly,
                TerminateIfRunning,
            ] {
                for state in ["COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"] {
                    assert_eq!(
                        will_create_impl(Some(state), reuse, conflict),
                        legacy_will_create(state, reuse),
                        "terminal prior ({state}) must ignore conflict {conflict:?} ({reuse:?})"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod active_conflict_tests {
    use super::{
        ActiveConflictBehavior, effective_active_conflict_behavior, is_active_conflict_state,
    };
    use crate::types::WorkflowIdConflictPolicy as C;
    use crate::types::WorkflowIdReusePolicy as R;

    #[test]
    fn active_states_are_the_live_and_the_migrated() {
        assert!(is_active_conflict_state("RUNNING"));
        assert!(is_active_conflict_state("PAUSED"));
        // Issue #964: a sealed source is a live run that lives on another
        // shard, and a staged copy holds the identity mid-migration. Treating
        // either as a terminal prior would let a start of the same business key
        // create a second live run.
        assert!(is_active_conflict_state("MIGRATED"));
        assert!(is_active_conflict_state("MIGRATING"));
        for other in [
            "SUSPENDED",
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "CONTINUED_AS_NEW",
            "TERMINATED",
        ] {
            assert!(
                !is_active_conflict_state(other),
                "{other} is not an active-conflict state"
            );
        }
    }

    #[test]
    fn explicit_conflict_overrides_every_reuse_policy() {
        for reuse in [
            R::AllowDuplicate,
            R::RejectDuplicate,
            R::AllowDuplicateFailedOnly,
            R::TerminateIfRunning,
        ] {
            assert_eq!(
                effective_active_conflict_behavior(reuse, C::Fail),
                ActiveConflictBehavior::Fail
            );
            assert_eq!(
                effective_active_conflict_behavior(reuse, C::UseExisting),
                ActiveConflictBehavior::Attach
            );
            assert_eq!(
                effective_active_conflict_behavior(reuse, C::TerminateExisting),
                ActiveConflictBehavior::Terminate
            );
        }
    }

    #[test]
    fn unspecified_maps_to_native_active_behavior() {
        assert_eq!(
            effective_active_conflict_behavior(R::AllowDuplicate, C::Unspecified),
            ActiveConflictBehavior::Attach
        );
        assert_eq!(
            effective_active_conflict_behavior(R::RejectDuplicate, C::Unspecified),
            ActiveConflictBehavior::Fail
        );
        assert_eq!(
            effective_active_conflict_behavior(R::AllowDuplicateFailedOnly, C::Unspecified),
            ActiveConflictBehavior::Attach
        );
        assert_eq!(
            effective_active_conflict_behavior(R::TerminateIfRunning, C::Unspecified),
            ActiveConflictBehavior::Terminate
        );
    }
}
