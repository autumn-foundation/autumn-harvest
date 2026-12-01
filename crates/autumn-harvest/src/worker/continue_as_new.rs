//! Continue-as-new: target checks, verdicts, successor slots and the persist.

use super::child_completion::persist_child_workflow_failure;
use super::commands::WorkflowTaskPersistence;
use super::execution_state::workflow_execution_transition_error;
use super::registry::HandlerRegistry;
use super::terminal_persist::{
    carried_concurrency_cap, persist_workflow_failure, resolve_workflow_concurrency,
};
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::executor::WorkflowOutcome;
use crate::models::{NewWorkflowExecution, WorkflowExecution};
use crate::queue::TaskType;
use crate::schema::harvest_workflow_executions;
use crate::types::{ExecutionId, ShardId};
use crate::{queue, store};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff_diesel::ToDiesel;

/// Fail a child execution that asks to continue as new.
///
/// Continue-as-new is intentionally restricted to root workflows. Allowing it
/// from a child workflow would need one of two moves. One reparents the new
/// run, which changes the spawn-time logical identity its parent recorded. The
/// other orphans the `ChildWorkflow*` waiter of the parent. Neither has a sound
/// default in Phase 1. Callers from a child workflow get an explicit failure
/// instead.
// Issue #1409: this function only writes. `resolve_continue_as_new_verdict`
// makes the decision. The `parent_id` of a child execution is enough for
// that, so it needs no DB read. This runs only from the write step, once the
// verdict already says `ChildUnsupported`.
async fn reject_child_continue_as_new(
    conn: &mut AsyncPgConnection,
    persistence: &WorkflowTaskPersistence<'_>,
    execution: &WorkflowExecution,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    let Some(parent_exec_id) = execution.parent_id.map(ExecutionId::from_uuid) else {
        return Ok(());
    };

    let error = "continue_as_new is not supported in child workflows in this release";
    if execution.parent_close_policy.is_some() {
        persist_workflow_failure(
            conn,
            persistence.task.id,
            persistence.exec_id,
            persistence.next_event_id,
            persistence.worker_id,
            persistence.task.crash_strikes,
            persistence.task.attempt,
            error,
            None,
            None,
            None,
            None,
            None,
            crate::types::Priority::default(),
            None,
            codecs,
            // `metrics: None` above -- nothing can ever be collected here.
            &mut Vec::new(),
        )
        .await?;
    } else {
        persist_child_workflow_failure(
            conn,
            persistence.task.id,
            persistence.exec_id,
            persistence.next_event_id,
            persistence.worker_id,
            persistence.task.crash_strikes,
            persistence.task.attempt,
            parent_exec_id,
            error,
            None,
            None,
            codecs,
            // `metrics: None` above -- nothing can ever be collected here.
            &mut Vec::new(),
        )
        .await?;
    }

    Ok(())
}

/// Outcome of validating a continue-as-new's target workflow type (issue #803).
pub(super) enum ContinueAsNewTypeCheck<'a> {
    /// `new_workflow_type` was `None` — a same-type continuation, the legacy
    /// path. Every lifecycle column is carried forward verbatim.
    SameType,
    /// A cross-type continuation into a type that *is* registered here. The
    /// successor's lifecycle defaults come from this
    /// [`WorkflowInfo`](crate::info::WorkflowInfo).
    CrossType(&'a crate::info::WorkflowInfo),
}

/// Validate a cross-type continue-as-new target — a pure decision, no write
/// (issue #1409). [`resolve_continue_as_new_verdict`] is the only caller. It
/// makes the terminal-failure write itself, once, after the abandoned-dispatch
/// decision that depends on this verdict has already been made.
///
/// Continuing into a type no worker can dispatch would seal the predecessor.
/// It would then leave a successor stuck `RUNNING` forever with nothing to
/// claim it. So this runs **before** the seal transaction opens — the same
/// fail-closed posture the child-spawn paths already take for an
/// unregistered child type.
///
/// So the target must be registered on the worker that runs the
/// *transition*. A new phase handler has to reach the whole fleet before code
/// that continues into it does.
///
/// The **unregistered-target** case normally does not reach here. The
/// persist gate of issue #804 (`continue_as_new_target_capability_miss`) runs
/// earlier in `process_workflow_task`. It releases the claim for a capable
/// peer, because that case is a transient fleet condition rather than a fault.
/// The arm below is the fail-closed backstop for the narrow window where the
/// target is *deregistered* between that gate and this call.
///
/// `Ok(Err(msg))` is a rejection for the caller to record as a terminal
/// failure. On a cross-type success, it writes the resolved slot to `slot`.
async fn check_continue_as_new_type<'a>(
    conn: &mut AsyncPgConnection,
    registry: &'a HandlerRegistry,
    execution: &WorkflowExecution,
    new_workflow_type: Option<&str>,
    slot: &mut SuccessorSlot,
) -> HarvestResult<Result<ContinueAsNewTypeCheck<'a>, String>> {
    let error = match classify_continue_as_new_target(registry, new_workflow_type) {
        Ok(ContinueAsNewTypeCheck::CrossType(info)) => {
            // Routing first (PR #1159). The slot resolution below can only see the
            // shard of the predecessor. So it is only sound once the target key is
            // known to route to that same shard.
            if let Err(error) = reject_cross_shard_continue_as_new(
                conn,
                info.name,
                &execution.workflow_name,
                &execution.workflow_id,
                execution.shard_id,
            )
            .await?
            {
                error
            } else if let Err(error) = classify_successor_deadline_representable(
                info.name,
                // Judge the EFFECTIVE timeout (post-ceiling), which matches what
                // `resolve_continue_as_new_successor_defaults` stores. Otherwise a
                // configured ceiling that makes the declaration valid would still be
                // rejected. Issue #2387: judge the operator override too.
                registry
                    .apply_run_defaults(info.name, info.execution_timeout, None)
                    .0
                    .and_then(|d| jiff::SignedDuration::try_from(d).ok())
                    .map(|t| {
                        registry
                            .max_workflow_execution_timeout
                            .and_then(|d| jiff::SignedDuration::try_from(d).ok())
                            .map_or(t, |ceiling| t.min(ceiling))
                    }),
                jiff::Timestamp::now(),
            ) {
                error
            } else {
                // The successor takes a DIFFERENT uniqueness slot —
                // `(target, workflow_id)` — and sealing the predecessor does not
                // free it. Resolve that slot now, in the same transaction. Then a
                // collision is an actionable terminal failure, not a bare Postgres unique
                // violation that rolls the whole cycle back.
                match resolve_successor_slot(conn, info.name, &execution.workflow_id, execution.id)
                    .await?
                {
                    Ok(resolved) => {
                        *slot = resolved;
                        return Ok(Ok(ContinueAsNewTypeCheck::CrossType(info)));
                    }
                    Err(error) => error,
                }
            }
        }
        Ok(resolved) => return Ok(Ok(resolved)),
        Err(error) => error,
    };

    Ok(Err(error))
}

/// Whether a continue-as-new proceeds, or redirects to a terminal failure
/// (issue #1409).
///
/// Carries no borrowed data on purpose. The write step re-derives
/// `target_info` with a plain, deterministic `registry.workflows.get(..)`
/// lookup on the unchanged `new_workflow_type`. That is not a re-validation:
/// the registry and the name are both fixed for the rest of this decision
/// cycle. It is a cheap, infallible re-read, and it avoids threading a
/// lifetime through [`persist_workflow_outcome`] for a value that function
/// never inspects itself.
///
/// [`persist_workflow_outcome`]: super::outcome::persist_workflow_outcome
pub(super) enum ContinueAsNewVerdict {
    /// Redirect to a terminal failure instead of continuing.
    Redirect(ContinueAsNewRedirect),
    /// Proceed with the continuation. Carries the successor quota key
    /// already resolved (and bound-checked) so the write step never
    /// re-resolves it.
    Continue { successor_quota_key: Option<String> },
}

/// The redirect reason a [`ContinueAsNewVerdict::Redirect`] carries (issue
/// #1409). `ChildUnsupported` picks its own failure write (child vs.
/// detached-child); the other three checks (target/input-cap/quota-key-cap)
/// all fail the ROOT write identically, so they share one variant.
pub(super) enum ContinueAsNewRedirect {
    /// `execution` is a child; `continue_as_new` is unsupported there.
    ChildUnsupported,
    /// The target/quota-key/input-cap checks rejected the transition. The
    /// message is already rendered for [`persist_workflow_failure`].
    RootFailure { error: String },
}

/// Decide whether this cycle's continue-as-new proceeds or redirects to a
/// terminal failure (issue #1409).
///
/// Resolved ONCE, under the execution row lock the enclosing transaction
/// already holds. This runs **before**
/// [`persist_terminal_outcome_commands`] decides whether to record this
/// cycle's abandoned dispatches (issue #952). So a continue-as-new that will
/// redirect gets the SAME abandoned-dispatch treatment as any other failing
/// cycle. The verdict is threaded to
/// [`persist_workflow_continue_as_new_with_verdict`], which performs the
/// write this decides but never re-validates. The reason:
/// [`check_continue_as_new_type`]'s cross-shard occupancy read talks to
/// another shard's live state. A second call could answer differently, and
/// desync the synthetic-dispatch decision from the actual write.
///
/// # Errors
///
/// Returns a database error when a slot or occupancy query fails. A failed
/// occupancy query on the held connection is an error too, because Postgres
/// has already aborted the transaction.
///
/// [`persist_terminal_outcome_commands`]: super::outcome::persist_terminal_outcome_commands
pub(super) async fn resolve_continue_as_new_verdict(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    execution: &WorkflowExecution,
    input: &serde_json::Value,
    new_workflow_type: Option<&str>,
) -> HarvestResult<ContinueAsNewVerdict> {
    if execution.parent_id.is_some() {
        return Ok(ContinueAsNewVerdict::Redirect(
            ContinueAsNewRedirect::ChildUnsupported,
        ));
    }

    let mut successor_slot = SuccessorSlot::Free;
    let target_info = match check_continue_as_new_type(
        conn,
        registry,
        execution,
        new_workflow_type,
        &mut successor_slot,
    )
    .await?
    {
        Err(error) => {
            return Ok(ContinueAsNewVerdict::Redirect(
                ContinueAsNewRedirect::RootFailure { error },
            ));
        }
        Ok(ContinueAsNewTypeCheck::SameType) => None,
        Ok(ContinueAsNewTypeCheck::CrossType(info)) => Some(info),
    };

    // Cross-type input cap (issue #1161). A same-type continuation needs no
    // check here: `WorkflowContext`'s own in-process check already enforced
    // the correct cap before the command was pushed. A cross-type target's
    // cap can only be resolved HERE, where the registry is reachable.
    if let Some(info) = target_info {
        let cap = resolve_cross_type_max_input_bytes(info, registry.max_workflow_input_bytes);
        let observed = serde_json::to_string(input).map_or(0, |s| s.len() as u64);
        let offload_applies = registry
            .payload_offloader()
            .is_some_and(|o| observed > o.threshold());
        if cap > 0 && observed > cap && !offload_applies {
            let successor_workflow_name =
                new_workflow_type.unwrap_or(execution.workflow_name.as_str());
            let error = HarvestError::PayloadTooLarge {
                kind: crate::error::PayloadKind::WorkflowInput,
                observed_bytes: observed,
                cap_bytes: cap,
                workflow_type: successor_workflow_name.to_string(),
                activity_name: None,
            }
            .to_string();
            return Ok(ContinueAsNewVerdict::Redirect(
                ContinueAsNewRedirect::RootFailure { error },
            ));
        }
    }

    // Per-tenant quota key (issue #946). Same-type carries the predecessor's
    // already-bound-checked key forward verbatim. Cross-type re-resolves
    // against the TARGET type's own declared policy and the fresh input.
    // See `persist_workflow_continue_as_new_with_verdict`'s identical
    // resolution for why (mirrors `resolve_workflow_concurrency`).
    let successor_quota_key: Option<String> = new_workflow_type.map_or_else(
        || execution.quota_key.clone(),
        |target| {
            registry
                .workflows
                .get(target)
                .and_then(|info| info.quota)
                .filter(crate::quota::QuotaPolicy::uses_key)
                .and_then(|policy| crate::quota::resolve_quota_key(policy.key_expr, input))
        },
    );
    if let Some(key) = successor_quota_key.as_deref()
        && let Some(observed_bytes) = crate::quota::quota_key_over_cap(key)
    {
        let successor_workflow_name = new_workflow_type.unwrap_or(execution.workflow_name.as_str());
        let error = HarvestError::PayloadTooLarge {
            kind: crate::error::PayloadKind::QuotaKey,
            observed_bytes,
            cap_bytes: crate::quota::MAX_QUOTA_KEY_BYTES,
            workflow_type: successor_workflow_name.to_string(),
            activity_name: None,
        }
        .to_string();
        return Ok(ContinueAsNewVerdict::Redirect(
            ContinueAsNewRedirect::RootFailure { error },
        ));
    }

    Ok(ContinueAsNewVerdict::Continue {
        successor_quota_key,
    })
}

/// Best-effort, DB-free prediction of whether a `ContinuedAsNew` outcome
/// will redirect to a terminal failure (issue #1409).
///
/// Used ONLY to decide the history hard-cap preflight's accounting, in
/// `process_workflow_task`. This runs before the persist transaction that
/// alone can resolve the real verdict
/// ([`resolve_continue_as_new_verdict`], under the execution row lock). It
/// mirrors that function's checks, but only the ones needing no DB read at
/// all. Those are: an unsupported child, a blank/DAG/unregistered target,
/// an unrepresentable declared deadline, an over-cap cross-type input, and
/// an over-cap quota key.
///
/// **Deliberately incomplete.** Two of `resolve_continue_as_new_verdict`'s
/// checks need a DB read: a live cross-shard occupant, a live
/// successor-slot occupant. Neither is evaluated here. Re-running them a
/// second time, unlocked, before the transaction even opens, would be the
/// exact TOCTOU this design avoids. A redirect from one of those two checks
/// alone, on a cycle otherwise indistinguishable from a healthy
/// continuation, makes this function return `false`.
///
/// That residual gap in the hard-cap safety net is deliberate. A redirected
/// cycle near the cap could still slip past it for one of those two
/// reasons. Closing it would mean flagging every dispatch-then-continue
/// cycle as a possible redirect. That false-positive-DLQs a healthy
/// continuation that was always going to succeed. This function trades a
/// narrow, honest gap in the safety net for ruling that worse failure mode
/// out.
pub(super) fn continue_as_new_certainly_redirects(
    registry: &HandlerRegistry,
    execution: &WorkflowExecution,
    input: &serde_json::Value,
    new_workflow_type: Option<&str>,
) -> bool {
    if execution.parent_id.is_some() {
        return true;
    }
    let target_info = match classify_continue_as_new_target(registry, new_workflow_type) {
        Err(_) => return true,
        Ok(ContinueAsNewTypeCheck::SameType) => return false,
        Ok(ContinueAsNewTypeCheck::CrossType(info)) => info,
    };
    let effective_timeout = registry
        .apply_run_defaults(target_info.name, target_info.execution_timeout, None)
        .0
        .and_then(|d| jiff::SignedDuration::try_from(d).ok())
        .map(|t| {
            registry
                .max_workflow_execution_timeout
                .and_then(|d| jiff::SignedDuration::try_from(d).ok())
                .map_or(t, |ceiling| t.min(ceiling))
        });
    if classify_successor_deadline_representable(
        target_info.name,
        effective_timeout,
        jiff::Timestamp::now(),
    )
    .is_err()
    {
        return true;
    }
    let cap = resolve_cross_type_max_input_bytes(target_info, registry.max_workflow_input_bytes);
    let observed = serde_json::to_string(input).map_or(0, |s| s.len() as u64);
    let offload_applies = registry
        .payload_offloader()
        .is_some_and(|o| observed > o.threshold());
    if cap > 0 && observed > cap && !offload_applies {
        return true;
    }
    let quota_key = target_info
        .quota
        .filter(crate::quota::QuotaPolicy::uses_key)
        .and_then(|policy| crate::quota::resolve_quota_key(policy.key_expr, input));
    if let Some(key) = quota_key.as_deref()
        && crate::quota::quota_key_over_cap(key).is_some()
    {
        return true;
    }
    false
}

/// [`resolve_continue_as_new_verdict`], but for a whole [`WorkflowOutcome`]:
/// `Some` only for `ContinuedAsNew`, `None` for every other outcome.
///
/// Several internal paths inside continue-as-new persistence can redirect a
/// `ContinuedAsNew` outcome to a real `WorkflowFailed`. They are an
/// unsupported child, a blank/unregistered/DAG/occupied-slot target, an
/// over-cap input, and an over-cap quota key. Issue #952's abandoned-dispatch
/// rule is keyed on the outcome that actually gets persisted, not the one
/// the executor reported.
///
/// # Errors
///
/// Returns the errors of [`resolve_continue_as_new_verdict`].
///
/// `persist_terminal_outcome_commands` calls this before deciding whether
/// to record this cycle's abandoned dispatches. It threads the result to
/// `persist_workflow_outcome`, so the eventual write never re-validates.
/// See `resolve_continue_as_new_verdict`'s doc for why a second validation
/// could disagree with this one.
pub(super) async fn resolve_continue_as_new_verdict_for_outcome(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    execution: &WorkflowExecution,
    outcome: &WorkflowOutcome,
) -> HarvestResult<Option<ContinueAsNewVerdict>> {
    let WorkflowOutcome::ContinuedAsNew {
        input,
        new_workflow_type,
    } = outcome
    else {
        return Ok(None);
    };
    resolve_continue_as_new_verdict(
        conn,
        registry,
        execution,
        input,
        new_workflow_type.as_deref(),
    )
    .await
    .map(Some)
}

/// State of the `(workflow_name, workflow_id)` uniqueness slot the successor
/// is about to take (issue #803).
///
/// For a **same-type** continuation the predecessor *is* the occupant.
/// Sealing it `CONTINUED_AS_NEW` inside the transaction frees the slot, which
/// is why the legacy insert needed no check at all. A **cross-type**
/// continuation takes a different slot that sealing the predecessor does not
/// free, so it must be resolved explicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SuccessorSlot {
    /// Nothing to do: nobody occupies the slot, or (the same-type case) the
    /// predecessor's own seal frees it.
    Free,
}

/// Reject a cross-type continuation whose target key is genuinely occupied by
/// a live run on another shard (issue #803). The occupancy check is issue
/// #1308.
///
/// Rendezvous routing hashes the **pair** `(workflow_name, workflow_id)`. So
/// changing the type changes the shard the key resolves to. Empirically that
/// holds for ~75% of ids on a 4-shard router. The successor, however, is
/// inserted on the shard of the predecessor. The seal and the insert are one
/// transaction, and Postgres has no cross-shard transaction to move it with.
///
/// A divergent route is not itself a problem. The problem is
/// `(workflow_name, workflow_id)` uniqueness. [`resolve_successor_slot`] can
/// only see the predecessor's shard. A **live** run of the target type on the
/// routed shard is invisible to it. The successor would be created alongside
/// it — two live runs sharing one key. So this checks the routed shard for
/// real, via `external_target_location::check_cross_shard_occupancy`
/// (issue #1146's observation-based fan-out), instead of refusing on the hash
/// mismatch alone. A residency-pinned target (issue #697) whose key hashes
/// elsewhere, but is not actually occupied there, can proceed.
///
/// Reachability is not at stake here. By-id signal/cancel (issue #751) finds a
/// run wherever it lives (issue #1146). So it does not report a relocated
/// successor as `target_unknown`.
///
/// # Fail-closed cases (issue #1308)
///
/// The occupancy fan-out is a **read**, not a lock. A live run can still be
/// created on the routed shard between the check and the successor insert.
/// So the check narrows the race window, but does not close it. Closing it
/// needs a cross-shard reservation, which does not exist.
///
/// A shard that cannot be inspected reports
/// `external_target_location::CrossShardOccupancy::Indeterminate`. This
/// handler must decide now. It has no retry queue, unlike the outbox
/// scanners. So an indeterminate answer is rejected exactly like a confirmed
/// occupant.
///
/// One indeterminate case is not a business rejection at all: a failed query
/// on the **held** (predecessor's own) connection. Postgres has already
/// aborted that transaction, so no later statement on it can succeed —
/// including the `persist_workflow_failure` write a plain rejection uses.
/// This returns `Err` (a real [`HarvestError`]) instead. It propagates past
/// the caller's `?` to roll back the outer transaction cleanly. That matches
/// how `resolve_location_by_workflow_id_with`'s own doc says a
/// held-connection failure must be handled.
///
/// **Single-shard deployments are unaffected** — one shard means the key can
/// only ever resolve to it, so this never fires. It is also inert when no
/// global router is installed (tests, embedders that never call
/// `install_global_router`). The target shard is then unknowable, and
/// guessing would be worse than the status quo.
///
/// `Ok(Err(msg))` is an ordinary business rejection, matching
/// [`resolve_successor_slot`]'s convention. `Err` is the held-connection case
/// above: a real database error, meant to propagate.
async fn reject_cross_shard_continue_as_new(
    conn: &mut AsyncPgConnection,
    target: &str,
    predecessor_type: &str,
    workflow_id: &str,
    predecessor_shard: i32,
) -> HarvestResult<Result<(), String>> {
    let target_shard =
        crate::shard::external_target_owning_shard(&crate::types::ExternalTarget::WorkflowId {
            workflow_name: target.to_string(),
            workflow_id: workflow_id.to_string(),
        });
    let target_shard = match classify_cross_shard_continue_as_new(
        target,
        predecessor_type,
        predecessor_shard,
        target_shard,
    ) {
        CrossShardContinueAsNewFastPath::Allow => return Ok(Ok(())),
        CrossShardContinueAsNewFastPath::NeedsOccupancyCheck { target_shard } => target_shard,
    };
    let occupancy =
        cross_shard_continue_as_new_occupancy(conn, target, workflow_id, predecessor_shard).await;

    // A failure on the HELD connection (this transition's own shard) is not an
    // ordinary "could not check a peer" outcome.
    // `resolve_location_by_workflow_id_with` aborts the whole transaction when
    // that query fails. It returns `Indeterminate` with an entry for exactly
    // that shard (issue #1146, `external_target_location.rs`'s doc on the
    // held-connection error arm). No further statement on `conn` can succeed
    // after that, including `persist_workflow_failure`'s own writes. So this
    // must propagate a real error and let the OUTER transaction roll back. It
    // must not try to record a terminal failure on a connection that can no
    // longer accept one.
    if let crate::external_target_location::CrossShardOccupancy::Indeterminate { uninspected } =
        &occupancy
        && indeterminate_is_from_the_held_connection(uninspected, predecessor_shard)
    {
        return Err(crate::error::database_error(format!(
            "cross-shard occupancy check for ('{target}', '{workflow_id}') failed on the \
             predecessor's own connection, aborting the transaction: {uninspected:?}"
        )));
    }

    Ok(render_cross_shard_continue_as_new_result(
        target,
        workflow_id,
        predecessor_shard,
        target_shard,
        &occupancy,
    ))
}

/// Pure decision behind the held-connection check in
/// [`reject_cross_shard_continue_as_new`] (issue #1308).
///
/// Only the held shard's own query failure ever appears in `uninspected` for
/// this reason. A peer shard's failure — no pool, a timed-out acquisition, a
/// failed query — never carries the held shard's id. See
/// `external_target_location::resolve_location_by_workflow_id_with`'s doc for
/// why that arm is the sole source of this shape.
#[must_use]
pub(super) fn indeterminate_is_from_the_held_connection(
    uninspected: &[crate::external_target_location::UninspectedShard],
    held_shard: i32,
) -> bool {
    uninspected.iter().any(|u| u.shard.as_i32() == held_shard)
}

/// Outcome of [`reject_cross_shard_continue_as_new`]'s cheap, I/O-free checks
/// (issue #803, extended issue #1308).
///
/// Split out so the inert / co-located / divergent matrix stays unit-testable
/// without installing a process-global router. Installing one would race
/// sibling tests in the same binary. This matches how
/// [`classify_successor_slot`] and [`classify_continue_as_new_target`] are
/// tested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CrossShardContinueAsNewFastPath {
    /// The transition needs no occupancy check: allow it.
    Allow,
    /// The target key routes to a different shard than the predecessor's.
    /// An occupancy check on `target_shard` decides the outcome.
    NeedsOccupancyCheck {
        /// The shard the target key's rendezvous hash names.
        target_shard: crate::types::ShardId,
    },
}

/// Pure decision behind [`reject_cross_shard_continue_as_new`]'s fast path.
///
/// `target_shard == None` means no global router is installed.
pub(super) fn classify_cross_shard_continue_as_new(
    target: &str,
    predecessor_type: &str,
    predecessor_shard: i32,
    target_shard: Option<crate::types::ShardId>,
) -> CrossShardContinueAsNewFastPath {
    if target == predecessor_type {
        // Naming the OWN type of the run is a supported request: it re-resolves
        // the declared defaults of that type. It leaves `(workflow_name,
        // workflow_id)` untouched, so the misrouting rationale below does not
        // apply. The successor stays on the shard of the predecessor, exactly as
        // a legacy same-type continuation does.
        //
        // Load-bearing, not theoretical: with explicit shard placement (issue
        // #697), a run is deliberately pinned OFF its hash-derived shard. Without
        // this arm, every such entity would be failed terminally the moment it
        // named its own type.
        return CrossShardContinueAsNewFastPath::Allow;
    }
    let Some(target_shard) = target_shard else {
        // No global router installed: the target shard is unknowable here, and
        // a deployment without a router is single-shard by construction.
        return CrossShardContinueAsNewFastPath::Allow;
    };
    if target_shard.as_i32() == predecessor_shard {
        return CrossShardContinueAsNewFastPath::Allow;
    }
    CrossShardContinueAsNewFastPath::NeedsOccupancyCheck { target_shard }
}

/// Run [`reject_cross_shard_continue_as_new`]'s occupancy fan-out, reusing the
/// predecessor's own connection for its own shard (issue #1308).
///
/// Reports `CrossShardOccupancy::Indeterminate` with no uninspected shards
/// when no sharded pool is configured. That is fail-closed: without a sharded
/// pool, a continuation into a divergent target is refused.
async fn cross_shard_continue_as_new_occupancy(
    conn: &mut AsyncPgConnection,
    target: &str,
    workflow_id: &str,
    predecessor_shard: i32,
) -> crate::external_target_location::CrossShardOccupancy {
    let Some(pool) = crate::shard::GLOBAL_SHARDED_POOL
        .read()
        .ok()
        .and_then(|p| p.clone())
    else {
        return crate::external_target_location::CrossShardOccupancy::Indeterminate {
            uninspected: Vec::new(),
        };
    };
    let router = crate::shard::GLOBAL_SHARD_ROUTER
        .read()
        .ok()
        .and_then(|g| g.clone());
    crate::external_target_location::check_cross_shard_occupancy(
        &pool,
        router.as_ref(),
        target,
        workflow_id,
        Some((crate::types::ShardId::new(predecessor_shard), conn)),
    )
    .await
}

/// Pure decision behind [`reject_cross_shard_continue_as_new`]'s final verdict
/// (issue #1308), split out so it is unit-testable without a database.
pub(super) fn render_cross_shard_continue_as_new_result(
    target: &str,
    workflow_id: &str,
    predecessor_shard: i32,
    target_shard: crate::types::ShardId,
    occupancy: &crate::external_target_location::CrossShardOccupancy,
) -> Result<(), String> {
    use crate::external_target_location::CrossShardOccupancy;
    match occupancy {
        CrossShardOccupancy::Free => Ok(()),
        CrossShardOccupancy::Occupied { shard } => Err(format!(
            "continue_as_new into '{target}' would place the successor on shard \
             {predecessor_shard} (the predecessor's shard, since the seal and the successor \
             insert are one transaction), but a live run already holds the key ('{target}', \
             '{workflow_id}') on shard {shard}. Two live runs would share one business key. Keep \
             this entity on one type and branch internally, or run a single-shard deployment"
        )),
        CrossShardOccupancy::Indeterminate { uninspected } => Err(format!(
            "continue_as_new into '{target}' would place the successor on shard \
             {predecessor_shard}. The key ('{target}', '{workflow_id}') routes to shard \
             {} but the fan-out could not check every expected shard for a live run: {}. \
             Refusing to risk two live runs sharing one business key. Retry the continuation",
            target_shard.as_i32(),
            uninspected
                .iter()
                .map(|u| format!("shard {} ({})", u.shard, u.reason))
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// Reject a cross-type continuation whose target declares an
/// `execution_timeout` that cannot be represented as an absolute deadline
/// (issue #803, PR #1159).
///
/// The scanner is authoritative on `deadline_at`, not on `execution_timeout`:
/// `enforce_workflow_execution_timeouts` selects
/// `deadline_at IS NOT NULL AND deadline_at < now`, so a NULL deadline is never
/// enforced. Persisting `execution_timeout = Some(..)` with
/// `deadline_at = NULL` would therefore leave a row that *claims* a hard
/// runaway cap it does not have. That is the exact failure a hard timeout
/// exists to prevent.
///
/// This is the FIRST path that resolves the declaration of the target type
/// itself. A deadline past the jiff range, but inside the `chrono` range,
/// saturates to `Timestamp::MAX`, as at the start path (`execution.rs`). So
/// this check refuses only a deadline past the `chrono` range, as
/// `checked_add_signed` did. Refusing here gives a diagnosable terminal
/// failure. No run is created with a lying field.
///
/// Takes the **effective** timeout (already clamped by the operator's
/// fleet-wide ceiling), so a configured ceiling rescues an otherwise
/// unrepresentable declaration rather than failing the transition.
///
/// The SLA (#487) is deliberately NOT handled here: an overflowing soft budget
/// maps to "no SLA" in [`resolve_continue_as_new_successor_defaults`], matching
/// the documented start-path behaviour. Dropping an observational counter is
/// benign; silently dropping a runaway cap is not.
pub(super) fn classify_successor_deadline_representable(
    target: &str,
    effective_timeout: Option<jiff::SignedDuration>,
    now: jiff::Timestamp,
) -> Result<(), String> {
    let Some(timeout) = effective_timeout else {
        // No declared timeout: `deadline_at = NULL` is then correct and agrees
        // with `execution_timeout = NULL`.
        return Ok(());
    };
    if crate::time::checked_add_chrono_range(now, timeout).is_some() {
        return Ok(());
    }
    Err(format!(
        "continue_as_new into '{target}' cannot resolve its declared \
         execution_timeout ({} seconds) to an absolute deadline: the resulting instant is outside \
         the representable timestamp range. Persisting it would store a hard timeout the timeout \
         scanner can never enforce (it requires a non-NULL deadline_at), so the successor would \
         claim a runaway cap it does not have. Declare a smaller execution_timeout on '{target}', \
         omit it to mean 'no timeout', or configure a fleet-wide \
         max_workflow_execution_timeout ceiling",
        timeout.as_secs()
    ))
}

/// Resolve the successor's uniqueness slot for a cross-type continuation.
///
/// Takes the occupying row (if any) `FOR UPDATE`, so the decision is stable
/// for the rest of the enclosing transaction. A concurrent start of the target
/// type under the same `workflow_id` cannot slip in between this check and the
/// successor insert.
///
/// Scope note: this can only see the **predecessor's shard**. That is sound
/// only because [`reject_cross_shard_continue_as_new`] has already rejected
/// any transition whose target key routes elsewhere. So the routed shard and
/// the queried shard are necessarily the same one.
///
/// `Ok(Err(msg))` is a *rejection* (an operator-facing message), not a
/// database error. A **live** or terminal run of the target type already owns
/// the identity. The `(workflow_name, workflow_id)` uniqueness of harvest
/// admits exactly one.
async fn resolve_successor_slot(
    conn: &mut AsyncPgConnection,
    target: &str,
    workflow_id: &str,
    predecessor: uuid::Uuid,
) -> HarvestResult<Result<SuccessorSlot, String>> {
    // An observed-terminal `MIGRATED` seal no longer occupies this slot
    // (issue #1317). The widened active-uniqueness index already excludes
    // it, so a fresh successor insert would succeed against it regardless.
    // Exclude it here too, or a sole reconciled seal reads as a live
    // occupant and this function wrongly reports the slot as taken.
    let occupant: Option<(uuid::Uuid, String)> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(target))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::state.ne_all(["CONTINUED_AS_NEW", "TERMINATED"]))
        .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null())
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::state,
        ))
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    Ok(classify_successor_slot(
        target,
        workflow_id,
        predecessor,
        occupant.as_ref().map(|(id, state)| (*id, state.as_str())),
    ))
}

/// Pure decision behind [`resolve_successor_slot`] (issue #803).
///
/// Split out so the free / self / terminal-occupant / live-occupant matrix is
/// unit-testable without a database.
pub(super) fn classify_successor_slot(
    target: &str,
    workflow_id: &str,
    predecessor: uuid::Uuid,
    occupant: Option<(uuid::Uuid, &str)>,
) -> Result<SuccessorSlot, String> {
    let Some((id, state)) = occupant else {
        return Ok(SuccessorSlot::Free);
    };
    if id == predecessor {
        // The caller named its OWN type — a supported request (it re-resolves
        // that type's declared defaults, which the legacy `continue_as_new`
        // deliberately does not). The predecessor is its own occupant, and its
        // seal inside this same transaction frees the slot, exactly as it does
        // for a same-type continuation. Without this arm the natural typed
        // form `continue_as_new_as(&own_info(), input)` would report the run as
        // blocking itself and fail it terminally.
        return Ok(SuccessorSlot::Free);
    }
    if crate::erase::is_terminal_state(state) {
        // A prior run of this phase finished. It can come from a win-back loop
        // such as `churned -> trial -> churned`. It can also be the separate run
        // that an external caller started by naming the old type.
        //
        // Do not RELEASE the slot by rewriting the state of that run to
        // `CONTINUED_AS_NEW`. The seal of the predecessor looks like the same
        // move, but it is not. The predecessor did continue into the successor,
        // and it records a `WorkflowContinuedAsNew` event that says so. This
        // occupant is an UNRELATED completed run. PR #1159 rejects a release
        // for two reasons:
        //
        // 1. `CONTINUED_AS_NEW` is read as a LINK, not a terminal.
        //    `execution::read_external_await_terminal` walks history for the
        //    successor id. It returns `NotYetTerminal` when none is recorded.
        //    So an `await_external_workflow` (#757) on that old id would park
        //    FOREVER, and `/result` (#527) likewise stops reporting its outcome.
        //    Appending a link event instead would be worse, not better. The old
        //    run never continued into the successor. So `/result` and awaits on
        //    it would start reporting the outcome of the SUCCESSOR as its own.
        // 2. For a schedule-attributed run it corrupts #488 carryover.
        //    The output query of `resolve_carryover` selects
        //    `state = 'COMPLETED'`. So re-stating the most recent slot drops it,
        //    and the next fire reads an older or empty `last_completion_result`.
        //    That is an incremental cursor rolling BACKWARD. `execution.rs`'s
        //    re-run path already forbids sealing a schedule-attributed source in
        //    as many words.
        //
        // No seal state is safe: `TERMINATED` avoids the infinite park but
        // still rewrites a COMPLETED run's reported outcome and still drops it
        // from carryover. A terminal run is a durable historical record that
        // callers may hold an id for. So it is not for this path to rewrite.
        // Reject, and let the operator decide.
        return Err(format!(
            "continue_as_new target workflow type '{target}' already has a terminal execution \
             ({id}, state {state}) for workflow_id '{workflow_id}', and harvest's \
             (workflow_name, workflow_id) uniqueness counts a terminal run as occupying the key. \
             Releasing it would rewrite that run's recorded outcome — breaking await/result for \
             anyone holding its id, and rolling a scheduled carryover cursor backward — so this \
             run was failed instead. Reset (issue #148) or erase execution {id} to free the key, \
             or continue under a different workflow_id"
        ));
    }
    Err(format!(
        "continue_as_new target workflow type '{target}' already has a live execution ({id}, \
         state {state}) for workflow_id '{workflow_id}'; harvest admits one active run per \
         (workflow_name, workflow_id), so this run was failed rather than displacing it — \
         resolve execution {id}, then restart or reset (issue #148) this entity to reach that phase"
    ))
}

/// Pure decision behind [`check_continue_as_new_type`] (issue #803).
///
/// `Ok` carries the resolved continuation shape; `Err` carries the operator-
/// facing message the caller records as the predecessor's terminal failure.
/// Split out so the blank/unregistered/registered matrix is unit-testable
/// without a database.
pub(super) fn classify_continue_as_new_target<'a>(
    registry: &'a HandlerRegistry,
    new_workflow_type: Option<&str>,
) -> Result<ContinueAsNewTypeCheck<'a>, String> {
    let Some(target) = new_workflow_type else {
        return Ok(ContinueAsNewTypeCheck::SameType);
    };
    if target.trim().is_empty() {
        return Err("continue_as_new target workflow type must not be blank".to_string());
    }
    // The shadow `WorkflowInfo` of a unified DAG sits in `registry.workflows`
    // like any other type (issue #256). Without this check it would be
    // accepted. The successor would then run the level-walker of the DAG and
    // bypass the `max_active_runs` and paused-schedule admission gates.
    // `trigger_unified_dag` enforces those gates on every other entry point.
    // DAG continue-as-new is out of scope for issue #803, so reject it rather
    // than half-support it with the gates off.
    if registry.dag_workflow_names.contains(target) {
        return Err(format!(
            "continue_as_new target '{target}' is a registered DAG, not a plain workflow type; \
             continuing into a DAG would bypass its admission gates — trigger it with \
             POST /dags/{target}/trigger instead"
        ));
    }
    registry.workflows.get(target).map_or_else(
        || {
            Err(format!(
                "continue_as_new target workflow type '{target}' is not registered on this \
                 worker; register the handler across the fleet before continuing into it"
            ))
        },
        |info| Ok(ContinueAsNewTypeCheck::CrossType(info)),
    )
}

/// Lifecycle defaults for a continue-as-new successor row (issue #803).
///
/// Borrows string metadata from whichever source won, so the caller can hand
/// these straight to `NewWorkflowExecution`'s `&str` fields.
pub(super) struct ContinueAsNewSuccessorDefaults<'a> {
    pub(super) execution_timeout: Option<jiff::SignedDuration>,
    pub(super) deadline_at: Option<jiff::Timestamp>,
    pub(super) sla: Option<jiff::SignedDuration>,
    pub(super) sla_deadline_at: Option<jiff::Timestamp>,
    pub(super) owner: Option<&'a str>,
    pub(super) runbook_url: Option<&'a str>,
    pub(super) severity: Option<&'a str>,
    pub(super) workflow_retry_policy: Option<serde_json::Value>,
    /// Issue #617 chain lifetime cap. Carried **verbatim** in both arms.
    /// Re-resolving it from the target type would make a type change an
    /// escape hatch from the runaway-loop budget. It is threaded through this
    /// struct, not read straight off the row at the insert site. So the pure
    /// `can803_*` tests cover the invariant, not only a Docker-gated one.
    pub(super) chain_execution_timeout: Option<jiff::SignedDuration>,
    pub(super) chain_deadline_at: Option<jiff::Timestamp>,
}

/// Decide the successor's lifecycle defaults for a continue-as-new (issue #803).
///
/// **Presence decides.** `target_info == None` is a same-type continuation.
/// Every column is carried verbatim from the predecessor row, and only the two
/// per-run deadlines are re-anchored to `now`. `Some(info)` is a cross-type continuation. It
/// resolves from the declared defaults of *that type*, exactly as a spawned
/// child resolves its own. So the timeout, SLA, retry policy and on-call
/// ownership of a phase follow the phase. They are not inherited from the
/// phase it replaced.
///
/// The #617 chain cap (`chain_execution_timeout` / `chain_deadline_at`) IS
/// returned, but carried **verbatim in both arms**. The cap is anchored at
/// the first run of the chain, so a type change must not reset it. It is
/// threaded through this struct rather than read off the row at the insert
/// site. That is purely so the pure tests cover the "not an escape hatch"
/// invariant.
///
/// Deliberately **not** decided here, because they are carried verbatim and
/// have no target-type analogue: queue, shard, schedule lineage, build id, and
/// search attributes.
pub(super) fn resolve_continue_as_new_successor_defaults<'a>(
    execution: &'a WorkflowExecution,
    target_info: Option<&'a crate::info::WorkflowInfo>,
    max_execution_timeout_ceiling: Option<jiff::SignedDuration>,
    max_workflow_attempts_ceiling: Option<u32>,
    now: jiff::Timestamp,
) -> ContinueAsNewSuccessorDefaults<'a> {
    let Some(info) = target_info else {
        return ContinueAsNewSuccessorDefaults {
            execution_timeout: execution.execution_timeout,
            // The start path saturates a deadline past the jiff range to
            // `Timestamp::MAX`, inside the `chrono` range. The successor follows
            // the same rule.
            deadline_at: execution
                .execution_timeout
                .and_then(|d| crate::time::checked_add_chrono_range(now, d)),
            sla: execution.sla,
            sla_deadline_at: execution
                .sla
                .and_then(|d| crate::time::checked_add_chrono_range(now, d)),
            owner: execution.owner.as_deref(),
            runbook_url: execution.runbook_url.as_deref(),
            severity: execution.severity.as_deref(),
            workflow_retry_policy: execution.workflow_retry_policy.clone(),
            chain_execution_timeout: execution.chain_execution_timeout,
            chain_deadline_at: execution.chain_deadline_at,
        };
    };

    // Apply the fleet-wide ceiling of the operator (issue #243) exactly as
    // every other registry-aware start path does. Otherwise a type change would
    // be an escape hatch from the per-run cap. The same declaration is clamped
    // by that cap when started over HTTP or fired by the scheduler.
    let execution_timeout = info
        .execution_timeout
        .and_then(|d| jiff::SignedDuration::try_from(d).ok())
        .map(|t| max_execution_timeout_ceiling.map_or(t, |ceiling| t.min(ceiling)));
    // Clamp the soft SLA to at most the hard timeout, mirroring the start
    // path's resolution — never a soft deadline the hard one would preempt.
    // A non-positive budget is treated as "no SLA" for the same reason the
    // start path does. An `sla_deadline_at` at or before `started_at` would be
    // reported breached by the very next scan (issue #487).
    let sla = info
        .sla
        .and_then(|d| jiff::SignedDuration::try_from(d).ok())
        .filter(|sla| *sla > jiff::SignedDuration::ZERO)
        .map(|sla| execution_timeout.map_or(sla, |hard| sla.min(hard)))
        // An SLA whose absolute deadline is unrepresentable maps to "no SLA", with
        // BOTH fields NULL (PR #1159). The alternative stores a budget with a NULL
        // `sla_deadline_at` that the breach scanner can never observe. This
        // mirrors the documented #487 start-path rule that an out-of-range
        // duration maps to "no SLA", and keeps the row honest.
        //
        // Deliberately softer than the hard-timeout treatment, which REJECTS the
        // transition (`classify_successor_deadline_representable`). The SLA is
        // observational, so degrading it is benign. Silently dropping a runaway
        // cap is not. Narrow in practice: the clamp above already bounds the SLA
        // by a representable `execution_timeout`. So this can only fire when the
        // target declares no hard timeout at all.
        .filter(|sla| crate::time::checked_add_chrono_range(now, *sla).is_some());
    ContinueAsNewSuccessorDefaults {
        execution_timeout,
        // A checked add: these are freshly converted `WorkflowInfo` durations
        // that no start path has range-checked. A sum past the `chrono` range
        // gives no deadline. `classify_successor_deadline_representable`
        // refuses that case for the hard timeout before this runs.
        deadline_at: execution_timeout.and_then(|d| crate::time::checked_add_chrono_range(now, d)),
        sla,
        sla_deadline_at: sla.and_then(|d| crate::time::checked_add_chrono_range(now, d)),
        owner: info.owner,
        runbook_url: info.runbook_url,
        severity: info.severity,
        // Clamp the declared retry budget of the target by the fleet-wide ceiling
        // of the operator (issue #523) before serializing. The normal start path
        // (`execution.rs`) and the detached-child spawn path do exactly the same.
        // Both clamp at their own write site, because they resolve a policy from a
        // `WorkflowInfo` and bypass `StartWorkflowParams`, where the ceiling is
        // otherwise applied. This is the third such site.
        //
        // Load-bearing: the retry consumer (`schedule_workflow_retry`'s
        // `attempt >= policy.max_attempts` gate) reads the STORED value and
        // never re-clamps, so an unclamped write here is authoritative. Without
        // this, changing type would be an escape hatch from the fleet-wide cap.
        // The same-type arm above needs no clamp: it carries the
        // predecessor's already-clamped stored value verbatim.
        workflow_retry_policy: info
            .retry_policy
            .as_ref()
            .map(|p| {
                let mut p = p.clone();
                if let Some(ceiling) = max_workflow_attempts_ceiling {
                    p.max_attempts = p.max_attempts.min(ceiling);
                }
                p
            })
            .and_then(|p| serde_json::to_value(&p).ok()),
        // Verbatim, deliberately: see the field docs. The chain cap belongs to
        // the CHAIN, not to any one phase of it.
        chain_execution_timeout: execution.chain_execution_timeout,
        chain_deadline_at: execution.chain_deadline_at,
    }
}

/// Resolve the effective workflow-input cap for a cross-type continuation
/// target (issue #1161).
///
/// The target's own `max_input_bytes` override applies. The override raises
/// the fleet-wide floor. The override never lowers the floor. This matches
/// every start route's own resolution (issue #252). A same-type continuation
/// never calls this: `WorkflowContext`'s own in-process check already
/// enforces the correct, unchanged cap before the command is pushed.
pub(super) fn resolve_cross_type_max_input_bytes(
    target: &crate::info::WorkflowInfo,
    global_floor: u64,
) -> u64 {
    target
        .max_input_bytes
        .map_or(global_floor, |per_type| per_type.max(global_floor))
}

/// The write step behind [`persist_workflow_continue_as_new`], driven by an
/// already-resolved `verdict` (issue #1409). Performs the write the verdict
/// decided; never re-validates. See [`resolve_continue_as_new_verdict`] for
/// why re-validating here would be unsound, not just wasteful.
///
/// Returns `Ok(true)` when `verdict` redirected this cycle to a terminal
/// failure instead of continuing. `Ok(false)` means the successor was
/// actually created. The caller (`persist_workflow_outcome`) uses this to
/// correct the metrics and schedule-failure-counter accounting it already
/// pre-computed for a plain `ContinuedAsNew` outcome. That accounting is
/// wrong once this redirect fires (PR #1399).
///
/// A `Continue` verdict atomically seals the current execution as
/// `CONTINUED_AS_NEW`. It then starts a fresh execution with the same logical
/// `WorkflowId`, a new `ExecutionId`, and an empty event history. Pending
/// unconsumed signals on the old execution are reassigned to the new one so
/// that signals delivered during the transition window are not lost.
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when this worker no
/// longer holds the task claim. Returns an owner-fence error when this process
/// no longer owns the decision. Returns the error of
/// `workflow_execution_transition_error` when the predecessor is not
/// `RUNNING`, and a database or codec error when a write fails.
#[allow(clippy::too_many_lines)]
pub(super) async fn persist_workflow_continue_as_new_with_verdict(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    persistence: WorkflowTaskPersistence<'_>,
    execution: &WorkflowExecution,
    input: serde_json::Value,
    new_workflow_type: Option<String>,
    verdict: ContinueAsNewVerdict,
) -> HarvestResult<bool> {
    use crate::schema::{harvest_signals, harvest_workflow_executions};

    let offloader = registry.payload_offloader();

    let successor_quota_key = match verdict {
        ContinueAsNewVerdict::Redirect(ContinueAsNewRedirect::ChildUnsupported) => {
            reject_child_continue_as_new(conn, &persistence, execution, registry.payload_codecs())
                .await?;
            return Ok(true);
        }
        ContinueAsNewVerdict::Redirect(ContinueAsNewRedirect::RootFailure { error }) => {
            persist_workflow_failure(
                conn,
                persistence.task.id,
                persistence.exec_id,
                persistence.next_event_id,
                persistence.worker_id,
                persistence.task.crash_strikes,
                persistence.task.attempt,
                &error,
                None,
                None,
                None,
                None,
                None,
                crate::types::Priority::default(),
                None,
                registry.payload_codecs(),
                &mut Vec::new(),
            )
            .await?;
            return Ok(true);
        }
        ContinueAsNewVerdict::Continue {
            successor_quota_key,
        } => successor_quota_key,
    };
    // A plain, deterministic lookup on the already-verdicted target name —
    // see `ContinueAsNewVerdict`'s doc for why this is not a re-validation.
    let target_info = new_workflow_type
        .as_deref()
        .and_then(|t| registry.workflows.get(t));

    // Carry the predecessor's `last_completion_result` forward by its *stored*
    // representation (issue #524 / #488). If it was offloaded, copy the
    // reference envelope verbatim. Record a new ref for the successor. The blob
    // is NOT re-uploaded, because the raw reference bypasses the offloader.
    let raw_carryover = store::load_raw_started_carryover(conn, persistence.exec_id).await?;
    let carried_lcr_ref = raw_carryover
        .as_ref()
        .and_then(crate::payload_store::extract_offload_ref);
    // Issue #1243: the generic codec boundary stays
    // unconditional for every ordinary payload field. An offload reference
    // is patched into the successor raw, after the write below. It never
    // goes through `encode_payload`. `raw_carryover` is otherwise the
    // STORED representation, a codec envelope under a real codec.
    // `decode_payload` passes a non-codec value through unchanged, an
    // offload reference included. So it only unwraps an inline codec
    // envelope. That is exactly the case that needs one decode before the
    // successor's write re-encodes it once.
    let decoded_carryover = raw_carryover
        .clone()
        .map(|value| registry.payload_codecs().decode_payload(&value))
        .transpose()?;
    let carryover_for_event = decoded_carryover.or_else(|| persistence.carryover_result.clone());

    // The new execution stays on the same shard. So its event log, queue rows,
    // timers and signals all live in the same Postgres database as its
    // predecessor.
    //
    // Read off `execution.shard_id`, not `persistence.exec_id.shard()`
    // (issue #1317). The id carries the predecessor's ORIGIN shard bits,
    // which go stale once it is rebalanced. `execution` is the row already
    // loaded from wherever it actually lives, so its own column is the
    // current residence. Minting on the origin instead would insert the
    // successor with no forwarding row for its new id. It would be
    // unreachable by every id-routed handle and API.
    let new_exec_id = ExecutionId::new_for_shard(ShardId::new(execution.shard_id));
    let task_id = persistence.task.id;
    let crash_strikes = persistence.task.crash_strikes;
    let attempt = persistence.task.attempt;
    let exec_id = persistence.exec_id;
    // Provenance ref for the successor is the predecessor execution id (#740).
    let predecessor_exec_id_str = exec_id.to_string();
    let next_event_id = persistence.next_event_id;
    let worker_id = persistence.worker_id;
    let started_event = WorkflowEvent::WorkflowStarted {
        input: input.clone(),
        timestamp: jiff::Timestamp::now(),
        // Preserve scheduled carryover across the fork (issue #488). The
        // continuation is the same logical scheduled run, so it must see the same
        // frozen values. Re-resolving could pick up the output of a newer sibling
        // fire.
        //
        // Issue #1243: an offloaded carryover (`carried_lcr_ref`
        // is `Some`) is patched in raw after this event is written, bypassing
        // the codec. `None` here is only a placeholder for that case.
        last_completion_result: if carried_lcr_ref.is_some() {
            None
        } else {
            carryover_for_event
        },
        last_error: persistence.carryover_error.clone(),
        // Preserve the nominal scheduled slot across the fork (issue #508): a continued
        // run is the same logical scheduled run and must see the same slot. The
        // `NewWorkflowExecution` row below also copies `scheduled_for`.
        scheduled_time: persistence.carryover_scheduled_time,
    };
    let continued_event = WorkflowEvent::WorkflowContinuedAsNew {
        new_exec_id,
        input: input.clone(),
        new_workflow_type: new_workflow_type.clone(),
    };
    // Successor lifecycle defaults (issues #243/#487/#372/#523, and #803 for the
    // cross-type case). A same-type continuation carries them verbatim from the
    // predecessor. A cross-type one resolves them from the `WorkflowInfo` of the
    // target type. Per-run deadlines are re-anchored to the successor's start
    // in both cases.
    // Issue #2387: a cross-type successor is a new run of its target type, so
    // an operator override of that type applies. A same-type successor keeps
    // the values of its run, as before.
    let target_info = target_info.map(|info| {
        let mut effective = info.clone();
        (effective.execution_timeout, effective.sla) =
            registry.apply_run_defaults(info.name, info.execution_timeout, info.sla);
        effective
    });
    let defaults = resolve_continue_as_new_successor_defaults(
        execution,
        target_info.as_ref(),
        registry
            .max_workflow_execution_timeout
            .and_then(|d| jiff::SignedDuration::try_from(d).ok()),
        registry.max_workflow_attempts_ceiling,
        jiff::Timestamp::now(),
    );
    // Chain-scoped lifetime cap (issue #617): CARRY BOTH COLUMNS VERBATIM, for a
    // cross-type continuation too. The per-run `deadline_at`/`sla_deadline_at`
    // above are re-anchored to `now`. The chain deadline differs: it is anchored
    // at the start of the FIRST run and must NOT be recomputed as
    // `now + timeout`. Copying the absolute `chain_deadline_at` of the
    // predecessor makes the whole continue-as-new chain share one lifetime cap.
    // So a runaway loop cannot escape it by continuing-as-new *or by changing
    // type*.

    // The successor runs as the named type when one was requested, else as the
    // predecessor's own (issue #803). Borrowed from the owned local, which
    // outlives `new_row`.
    let successor_workflow_name = new_workflow_type
        .as_deref()
        .unwrap_or(execution.workflow_name.as_str());

    // Per-tenant quota key (issue #946): already resolved and bound-checked
    // by `resolve_continue_as_new_verdict` (issue #1409). Same-type carries
    // the predecessor's key forward verbatim. Cross-type re-resolves against
    // the TARGET type's own declared policy and the fresh input.
    // Continue-as-new is in-flight continuation of an already-admitted run,
    // not a fresh admission, so this never re-runs `quota::check_quota`
    // either way. But unlike a plain bookkeeping value, `quota_key` backs an
    // AGGREGATE accounting query (`quota::load_quota_usage`) that the
    // tenant's NEXT genuinely-new admission reads. Stamping `None` here
    // would make the predecessor's active-execution slot, and its history
    // bytes, silently invisible to that accounting the instant it
    // continues-as-new. That would let a looping entity workflow leak
    // unbounded quota headroom on every hop.

    let new_row = NewWorkflowExecution {
        id: new_exec_id.as_uuid(),
        workflow_name: successor_workflow_name,
        workflow_id: &execution.workflow_id,
        run_id: uuid::Uuid::new_v4(),
        shard_id: execution.shard_id,
        input: registry.payload_codecs().encode_column(&input)?.into(),
        parent_id: None,
        queue_name: &execution.queue_name,
        execution_timeout: defaults.execution_timeout,
        deadline_at: defaults.deadline_at,
        // Carried verbatim across continue-as-new (issue #617) — see comment above.
        chain_execution_timeout: defaults.chain_execution_timeout,
        chain_deadline_at: defaults.chain_deadline_at,
        sla: defaults.sla,
        sla_deadline_at: defaults.sla_deadline_at,
        // The successor is a new write: a clear legacy memo is encoded (issue #2065).
        memo: registry
            .payload_codecs()
            .recode_column_opt_for_copy(execution.memo.as_ref())?,
        search_attrs: execution.search_attrs.clone(),
        assigned_build_id: execution.assigned_build_id.clone(),
        parent_close_policy: None, // root workflow
        owner: defaults.owner,
        runbook_url: defaults.runbook_url,
        severity: defaults.severity,
        context_headers: execution.context_headers.clone(),
        schedule_id: execution.schedule_id, // preserve schedule lineage through continue-as-new
        // Same logical slot as the predecessor: keep carryover ordering stable so the
        // continuation is not treated as a brand-new fire (issue #488).
        scheduled_for: execution.scheduled_for,
        // Continue-as-new starts a fresh run: the attempt counter resets to 1.
        // The retry policy is carried forward, so the chain can still retry
        // transient failures on the continued run. A cross-type continuation
        // instead adopts the policy of the target type itself (issue #803). The
        // successor IS that type, so the declared retry of that type governs it.
        workflow_attempt: 1,
        workflow_retry_policy: defaults.workflow_retry_policy,
        retry_of_exec_id: None,
        // Preserve dispatch origin through continue-as-new so a continued scheduled run
        // stays attributed to its schedule's cadence (issue #534).
        origin: execution.origin.as_deref(),
        // Continue-as-new is the same logical run forking forward: preserve
        // the predecessor's completion-callback targets (issue #605).
        completion_callbacks: execution.completion_callbacks.clone(),
        // Back-link this successor to its predecessor and to the chain origin
        // (issue #701) so the run-chain timeline can walk the whole chain from any
        // member. The origin is the predecessor's own `first_exec_id` if it is
        // itself a successor, else the predecessor's own id.
        continued_from_exec_id: Some(exec_id.as_uuid()),
        first_exec_id: Some(execution.first_exec_id.unwrap_or(execution.id)),
        // A continue-as-new successor has its OWN provenance — it is never
        // re-attributed to the predecessor's source (issue #740 AC3). Ref is
        // the predecessor execution id.
        start_source: Some(crate::types::StartSource::ContinueAsNew.as_str()),
        start_source_ref: Some(predecessor_exec_id_str.as_str()),
        started_by: None,
        quota_key: successor_quota_key.as_deref(),
        // A successor belongs to the tenant of its predecessor (issue #1977).
        tenant: execution.tenant.as_deref(),
    };
    // Per-key concurrency (issue #247). Same-type: propagate the key of the
    // current task, so the continued run stays under the same fair-share cap.
    // Cross-type (issue #803): re-resolve against the policy of the TARGET type
    // itself and the new input. The key of the predecessor belonged to the
    // policy of a different type. A target that declares no policy correctly
    // yields no key at all.
    let (successor_concurrency_key, successor_concurrency_cap) =
        new_workflow_type.as_deref().map_or_else(
            || {
                (
                    persistence.task.concurrency_key.clone(),
                    carried_concurrency_cap(
                        persistence.task.concurrency_cap,
                        registry.concurrency_policy(&execution.workflow_name),
                    ),
                )
            },
            |target| resolve_workflow_concurrency(registry, target, &input),
        );

    let mut enqueue = queue::EnqueueParams::new(
        execution.queue_name.clone(),
        TaskType::Workflow,
        registry.payload_codecs().encode_column(&input)?,
    );
    enqueue.workflow_exec_id = Some(new_exec_id.as_uuid());
    // Continue-as-new keeps the workflow id, so the successor keeps the
    // partition (ADR 0009 decision 3).
    enqueue = enqueue.with_decision_partition(&execution.workflow_id);
    enqueue.required_build_id = execution.assigned_build_id.clone();
    enqueue.concurrency_key = successor_concurrency_key;
    enqueue.max_concurrent = successor_concurrency_cap;
    enqueue.rate_limit_key = persistence.task.rate_limit_key.clone();
    // The successor stays with its tenant, for a cross-type target too
    // (issue #1976). With no key it takes its own quota key.
    enqueue.fairness_key = crate::queue_fairness::fairness_key_for(
        persistence.task.fairness_key.as_deref(),
        successor_quota_key.as_deref(),
    );

    Box::pin(conn.transaction::<bool, HarvestError, _>(async |conn| {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(conn).await?;
        // Issue #1184: this transaction seals the predecessor
        // (CONTINUED_AS_NEW) and completes its task row. That terminal write has
        // the same claim gap as `persist_workflow_completion`. So it takes the
        // same guard before anything is written.
        if !queue::claim_still_held_for_update(conn, task_id, worker_id, crash_strikes, attempt)
            .await?
        {
            return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id });
        }
        store::append_events_offloaded_with_codecs(
            conn,
            exec_id,
            &[continued_event],
            next_event_id,
            offloader,
            registry.payload_codecs(),
        )
        .await?;

        // Seal the old execution. The state CHECK constraint admits
        // `CONTINUED_AS_NEW`. The partial unique
        // index on (workflow_name, workflow_id) excludes CONTINUED_AS_NEW,
        // so the new row below can reuse the same logical identity.
        let updated = diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
            .filter(harvest_workflow_executions::state.eq("RUNNING"))
            .set((
                harvest_workflow_executions::state.eq("CONTINUED_AS_NEW"),
                harvest_workflow_executions::output.eq(None::<serde_json::Value>),
                harvest_workflow_executions::error.eq(None::<String>),
                harvest_workflow_executions::sticky_worker_id.eq(Some(worker_id.to_string())),
                harvest_workflow_executions::completed_at
                    .eq(Some(jiff::Timestamp::now()).to_diesel()),
            ))
            .cache_prepared()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
        if updated == 0 {
            return Err(workflow_execution_transition_error(conn, exec_id).await?);
        }

        // Issue #691: the predecessor is now terminal (CONTINUED_AS_NEW). So
        // release every durable mutex it held, and wake the new head-of-line of
        // each freed key before the successor starts. This runs inside the
        // terminal seal transaction, the same chokepoint as the completion-trigger
        // sweep. It is guarded, so it is a no-op when the feature/table is unused.
        crate::mutex::sweep_terminal_holder_and_wake(conn, exec_id).await?;

        // Issue #803: a cross-type successor takes the `(target, workflow_id)`
        // uniqueness slot, which sealing the predecessor above does NOT free.
        // `resolve_successor_slot` already rejected any other occupant before
        // this transaction opened. That covers a LIVE run and a *terminal*
        // prior run of that phase. A terminal run comes from a win-back loop
        // or an external start under the old type. The `FOR UPDATE` taken
        // there holds until commit, so nothing can claim the slot in between.
        diesel::insert_into(harvest_workflow_executions::table)
            .values(&new_row)
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

        // Issue #1243: a carried offload reference must reach the
        // successor's `WorkflowStarted` byte-identical to the predecessor's
        // copy. It is a blob pointer, not ciphertext, so it never goes through
        // `encode_payload`. The patch places it in the encoded row before the
        // INSERT. No UPDATE of `harvest_events` follows, so this path adds no
        // in-place writer to the append-only log.
        #[expect(clippy::expect_used, reason = "both values come from one parse")]
        let carried_raw = carried_lcr_ref.as_ref().map(|_| {
            raw_carryover.clone().expect(
                "carried_lcr_ref is Some only when raw_carryover parsed as an offload envelope",
            )
        });
        store::append_events_offloaded_with_codecs_and_patch(
            conn,
            new_exec_id,
            &[started_event],
            0,
            offloader,
            registry.payload_codecs(),
            |rows| {
                if let (Some(raw_value), Some(row)) = (carried_raw, rows.first_mut())
                    && let Some(data) = row.event_data.get_mut("data")
                {
                    data["last_completion_result"] = raw_value;
                }
            },
        )
        .await?;
        // Record the carried-forward blob reference for the successor so the
        // blob survives until the successor is also retained (issue #524).
        if let Some(ref carried) = carried_lcr_ref {
            store::insert_payload_refs(conn, new_exec_id, std::slice::from_ref(carried)).await?;
        }

        // Reassign unconsumed signals to the new execution so signals
        // delivered while the workflow body was running do not disappear
        // through the transition. Consumed signals stay on the old run
        // for audit purposes.
        //
        // Deliberately NARROWER than `signal::forward_signals_to_retry_attempt`
        // of the retry path (issue #843). That one moves the WHOLE mailbox and
        // re-arms `consumed`. A continue-as-new is VOLUNTARY and carries whatever
        // it still needs in the input of the successor. So a signal that this run
        // already observed is already folded into that input. A retry carries
        // nothing forward and replays from an empty history, so it must observe
        // those signals again.
        diesel::update(
            harvest_signals::table
                .filter(harvest_signals::workflow_exec_id.eq(exec_id.as_uuid()))
                .filter(diesel::dsl::not(harvest_signals::consumed)),
        )
        .set(harvest_signals::workflow_exec_id.eq(new_exec_id.as_uuid()))
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

        queue::enqueue(conn, &enqueue).await?;
        queue::complete_task(
            conn,
            &queue::TaskClaim::new(task_id, worker_id, attempt),
            serde_json::Value::Null,
        )
        .await?;
        Ok(false)
    }))
    .await
}

/// Resolve this cycle's continue-as-new verdict, then perform the write it
/// decides (issue #1409). Test-support entry point: kept `#[doc(hidden)]`
/// rather than semver-stable. It exists so integration tests can drive the
/// seal transaction directly (see e.g. `terminal_write_ownership_tests`'s
/// claim-ownership guard). `persist_terminal_outcome_commands` does NOT call
/// this. It resolves the verdict itself, earlier, so the abandoned-dispatch
/// decision that depends on it runs first. See
/// [`resolve_continue_as_new_verdict`]'s doc for why.
///
/// # Errors
///
/// Returns the errors of [`resolve_continue_as_new_verdict`] and
/// [`persist_workflow_continue_as_new_with_verdict`].
#[doc(hidden)]
pub async fn persist_workflow_continue_as_new(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    persistence: WorkflowTaskPersistence<'_>,
    execution: &WorkflowExecution,
    input: serde_json::Value,
    new_workflow_type: Option<String>,
) -> HarvestResult<bool> {
    let verdict = resolve_continue_as_new_verdict(
        conn,
        registry,
        execution,
        &input,
        new_workflow_type.as_deref(),
    )
    .await?;
    persist_workflow_continue_as_new_with_verdict(
        conn,
        registry,
        persistence,
        execution,
        input,
        new_workflow_type,
        verdict,
    )
    .await
}
