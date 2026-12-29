//! Signals, cancels and awaits that a workflow sends to other workflows.

use super::activity_start::lock_workflow_execution_and_load_history;
use crate::context::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::execution::cancel_workflow_execution_collect;
use crate::types::ExecutionId;
use crate::{signal, store};
use diesel_async::{AsyncConnection, AsyncPgConnection};

/// One `SignalExternalWorkflow` command, ready for same-shard inline
/// delivery.
#[derive(Clone)]
pub(super) struct SignalExternalWorkflowRun {
    pub(super) signal_id: crate::types::ExternalSignalId,
    /// Either a specific [`ExecutionId`] or a `(workflow_name, workflow_id)`
    /// business key resolved to the current run at delivery time (issue
    /// #751).
    pub(super) target: crate::types::ExternalTarget,
    pub(super) signal_name: String,
    pub(super) payload: serde_json::Value,
    /// `true` when `ExternalSignalRequested` is already durable — worker crashed
    /// after appending it but before recording the terminal event. Skip
    /// re-appending and go straight to (re-)attempting delivery.
    pub(super) already_requested: bool,
    /// Optional exactly-once delivery key, threaded from the
    /// `SignalExternalWorkflow` command into the persisted
    /// `ExternalSignalRequested` event and the delivery insert.
    pub(super) idempotency_key: Option<String>,
}

/// One `RequestCancelExternalWorkflow` command, ready for same-shard inline
/// delivery.
#[derive(Clone)]
pub(super) struct CancelExternalWorkflowRun {
    pub(super) cancel_id: crate::types::ExternalCancelId,
    /// Either a specific [`ExecutionId`] or a `(workflow_name, workflow_id)`
    /// business key resolved to the current run at delivery time (issue
    /// #751).
    pub(super) target: crate::types::ExternalTarget,
    /// `true` when `ExternalCancelRequested` is already durable, so the
    /// request is not appended again.
    pub(super) already_requested: bool,
}

/// One `AwaitExternalWorkflow` command, ready for a same-shard inline read
/// of the target outcome.
#[derive(Clone)]
pub(super) struct AwaitExternalWorkflowRun {
    pub(super) await_id: crate::types::ExternalAwaitId,
    pub(super) target: ExecutionId,
    /// `true` when `ExternalAwaitRequested` is already durable, so the
    /// request is not appended again.
    pub(super) already_requested: bool,
}

/// An item in the ordered inline-dispatch batch: either a marker event, a
/// signal run, a cancel run, or an await run. The items keep the original
/// command-emission order. So the replay cursor sees events in the same
/// sequence as the live execution that produced them.
#[derive(Clone)]
pub(super) enum SignalBatchItem {
    Marker(WorkflowEvent),
    Signal(SignalExternalWorkflowRun),
    Cancel(CancelExternalWorkflowRun),
    Await(AwaitExternalWorkflowRun),
}

/// Extract the external signal, cancel and await commands, and the
/// `RecordMarker` and `RecordSideEffect` commands, in emission order.
///
/// `result_tx` channels are dropped immediately — the workflow coroutine is
/// not awaiting them during inline dispatch. Every other command is dropped.
/// The caller already persisted `RecordUpdateResult` and
/// `UpsertSearchAttributes` before this call.
pub(super) fn extract_signal_external_workflow(
    commands: Vec<WorkflowCommand>,
) -> Vec<SignalBatchItem> {
    let mut items = Vec::with_capacity(commands.len());
    for cmd in commands {
        match cmd {
            WorkflowCommand::RecordMarker { name, details } => {
                items.push(SignalBatchItem::Marker(WorkflowEvent::MarkerRecorded {
                    name,
                    details,
                }));
            }
            WorkflowCommand::RecordSideEffect { kind, name, value } => {
                items.push(SignalBatchItem::Marker(WorkflowEvent::SideEffectRecorded {
                    kind,
                    name,
                    value,
                }));
            }
            WorkflowCommand::SignalExternalWorkflow {
                signal_id,
                target,
                signal_name,
                payload,
                result_tx,
                already_requested,
                idempotency_key,
            } => {
                drop(result_tx);
                items.push(SignalBatchItem::Signal(SignalExternalWorkflowRun {
                    signal_id,
                    target,
                    signal_name,
                    payload,
                    already_requested,
                    idempotency_key,
                }));
            }
            WorkflowCommand::RequestCancelExternalWorkflow {
                cancel_id,
                target,
                result_tx,
                already_requested,
            } => {
                drop(result_tx);
                items.push(SignalBatchItem::Cancel(CancelExternalWorkflowRun {
                    cancel_id,
                    target,
                    already_requested,
                }));
            }
            WorkflowCommand::AwaitExternalWorkflow {
                await_id,
                target,
                result_tx,
                already_requested,
            } => {
                drop(result_tx);
                items.push(SignalBatchItem::Await(AwaitExternalWorkflowRun {
                    await_id,
                    target,
                    already_requested,
                }));
            }
            _ => {}
        }
    }
    items
}

/// External-op resolution ids that were appended to history INLINE in the
/// current decision cycle (issue #678).
///
/// For a mixed `select!{ timer(..), signal_external_workflow(..) }` batch whose
/// external target lives on the SAME shard, `persist_external_signal_inline`
/// resolves the `ExternalSignalDelivered`/`ExternalCancelDelivered` terminal
/// synchronously and returns it in `new_events`. The remaining `StartTimer`
/// command then parks the task at `fires_at` (up to an hour away). This value
/// carries the ids resolved THIS cycle down to
/// [`persist_started_timer`](super::suspension::persist_started_timer). That
/// function marks the parked row wakeable and self-wakes at once, and does not
/// sleep out the timer.
///
/// Only terminals appended this cycle fill it, never a blanket history scan.
/// So a pure `ctx.timer()` sleep never false-wakes in a workflow that did an
/// earlier, fully observed external op. See the correctness note in
/// [`persist_started_timer`](super::suspension::persist_started_timer). Every
/// suspension path other than the mixed timer + external arm passes
/// [`ResolvedExternalIds::default`] (empty).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[allow(clippy::struct_field_names)]
pub(super) struct ResolvedExternalIds {
    pub(super) signal_ids: Vec<crate::types::ExternalSignalId>,
    pub(super) cancel_ids: Vec<crate::types::ExternalCancelId>,
    pub(super) await_ids: Vec<crate::types::ExternalAwaitId>,
}

impl ResolvedExternalIds {
    /// `true` when no external op resolved inline this cycle.
    pub(super) const fn is_empty(&self) -> bool {
        self.signal_ids.is_empty() && self.cancel_ids.is_empty() && self.await_ids.is_empty()
    }
}

/// Find an already-recorded terminal (`ExternalAwaitResolved`/`ExternalAwaitFailed`)
/// for `await_id` in `events` (issue #757).
///
/// [`persist_external_signal_inline`] calls it inside its awaiter-row-locked
/// transaction. It detects that a concurrent outbox sweep already resolved this
/// await. The inline path then gives the recorded terminal to the caller. It
/// does not append a duplicate, which would leave two terminals for one
/// `await_id`.
pub(super) fn existing_external_await_terminal(
    events: &[WorkflowEvent],
    await_id: crate::types::ExternalAwaitId,
) -> Option<WorkflowEvent> {
    events
        .iter()
        .find(|e| match e {
            WorkflowEvent::ExternalAwaitResolved { await_id: a, .. }
            | WorkflowEvent::ExternalAwaitFailed { await_id: a, .. } => *a == await_id,
            _ => false,
        })
        .cloned()
}

/// Return the ids of the terminals that resolved each external op inline.
///
/// The scan reads `new_events`, which [`persist_external_signal_inline`]
/// appended for THIS batch on this decision cycle.
///
/// `new_events` contains ONLY the `External{Signal,Cancel}Requested` events plus
/// any inline terminal (`Delivered`/`Failed`) appended for this batch. So the
/// resolved-id set is fully derivable from it alone, without the batch items.
/// A `Requested` event with no matching terminal (still pending → outbox
/// route) contributes no id.
pub(super) fn resolved_external_ids(new_events: &[WorkflowEvent]) -> ResolvedExternalIds {
    let mut resolved = ResolvedExternalIds::default();
    for event in new_events {
        match event {
            WorkflowEvent::ExternalSignalDelivered { signal_id }
            | WorkflowEvent::ExternalSignalFailed { signal_id, .. } => {
                resolved.signal_ids.push(*signal_id);
            }
            WorkflowEvent::ExternalCancelDelivered { cancel_id }
            | WorkflowEvent::ExternalCancelFailed { cancel_id, .. } => {
                resolved.cancel_ids.push(*cancel_id);
            }
            WorkflowEvent::ExternalAwaitResolved { await_id, .. }
            | WorkflowEvent::ExternalAwaitFailed { await_id, .. } => {
                resolved.await_ids.push(*await_id);
            }
            _ => {}
        }
    }
    resolved
}

/// Split a mixed command batch into signal-batch items and remaining workflow commands.
///
/// Used when a batch contains both `SignalExternalWorkflow` and other durable
/// commands (e.g. `ScheduleActivity`, `StartTimer`). The signal items are written
/// to history inline first; the remaining commands are passed to
/// `handle_suspended_workflow` for normal suspension.
///
/// `RecordUpdateResult`, `UpsertSearchAttributes`, `SetCurrentDetails`,
/// `PublishProgress`, `PublishDurableProgress` and `RecordLog` commands are
/// dropped. The caller persists them before it calls this function.
pub(super) fn split_mixed_signal_batch(
    commands: Vec<WorkflowCommand>,
) -> (Vec<SignalBatchItem>, Vec<WorkflowCommand>) {
    let mut signal_items = Vec::new();
    let mut remaining = Vec::new();
    for cmd in commands {
        match cmd {
            WorkflowCommand::SignalExternalWorkflow {
                signal_id,
                target,
                signal_name,
                payload,
                result_tx,
                already_requested,
                idempotency_key,
            } => {
                drop(result_tx);
                signal_items.push(SignalBatchItem::Signal(SignalExternalWorkflowRun {
                    signal_id,
                    target,
                    signal_name,
                    payload,
                    already_requested,
                    idempotency_key,
                }));
            }
            WorkflowCommand::RequestCancelExternalWorkflow {
                cancel_id,
                target,
                result_tx,
                already_requested,
            } => {
                drop(result_tx);
                signal_items.push(SignalBatchItem::Cancel(CancelExternalWorkflowRun {
                    cancel_id,
                    target,
                    already_requested,
                }));
            }
            WorkflowCommand::AwaitExternalWorkflow {
                await_id,
                target,
                result_tx,
                already_requested,
            } => {
                drop(result_tx);
                signal_items.push(SignalBatchItem::Await(AwaitExternalWorkflowRun {
                    await_id,
                    target,
                    already_requested,
                }));
            }
            WorkflowCommand::RecordUpdateResult { .. }
            | WorkflowCommand::UpsertSearchAttributes { .. }
            | WorkflowCommand::SetCurrentDetails { .. }
            | WorkflowCommand::PublishProgress { .. }
            | WorkflowCommand::PublishDurableProgress { .. }
            | WorkflowCommand::RecordLog { .. } => {}
            other => remaining.push(other),
        }
    }
    (signal_items, remaining)
}

/// What the inline transaction of [`persist_external_signal_inline`] returns.
///
/// The fields, in order:
///
/// 1. the new history events;
/// 2. the next event id;
/// 3. the trigger starts to spawn after commit;
/// 4. the (`workflow_name`, `queue_name`) of each target cancelled inline, for
///    terminal metrics;
/// 5. the executions to check for unfinished handlers after commit.
type InlinePersistResult = (
    Vec<WorkflowEvent>,
    i32,
    Vec<crate::completion_trigger::DeferredTriggerStart>,
    Vec<(String, String)>,
    Vec<crate::execution::DeferredCheck>,
);

/// Deliver the signal, cancel and await items inline and append their events.
///
/// Same-shard delivery writes directly to `harvest_signals` or cancels the
/// target in this transaction. An item that cannot be proven same-shard keeps
/// only its `Requested` event. The background outbox resolves it later, with
/// placement-aware cross-shard resolution (issue #1146).
///
/// Processes each item in command-emission order so the replay cursor
/// advances correctly. Returns the new events in emission order, so the caller
/// can extend its in-memory replay history without a DB round-trip. For an
/// await that the outbox already resolved, the list holds that recorded
/// terminal, which this call does not append again. On success,
/// `next_event_id` moves past the appended events.
///
/// Crash-recovery re-delivery is deduplicated when the request carried an
/// `idempotency_key`. The partial unique index on `harvest_signals` rejects the
/// duplicate row. The recorded key is reused verbatim from history, so a
/// re-dispatch cannot diverge from the original delivery.
///
/// # Errors
///
/// Returns a database error when a write fails or a deadlock outlasts the
/// retries. Returns an owner-fence error when this process no longer owns
/// the decision. A delivery that the target refuses is a terminal event, not an
/// error.
#[allow(clippy::too_many_lines)]
pub(super) async fn persist_external_signal_inline(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    items: Vec<SignalBatchItem>,
    next_event_id: &mut i32,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Vec<WorkflowEvent>> {
    let start_next = *next_event_id;

    // Does this batch contain an await? An await is the ONE external op that
    // parks on a bare `Requested` (target running → outbox resolves it later).
    // So it is the only op whose inline terminal append can race a concurrent
    // outbox append and be numbered against a stale `next_event_id` (issue
    // #757). Signal/cancel resolve their terminal in the same first-call
    // transaction, so no outbox ever races their inline append.
    //
    // So this takes the awaiter-row lock ONLY when an await is present. Every
    // external outbox takes that lock before it appends a terminal. Taking it
    // always would make the cancel arm hold caller-row + target-row, because
    // `cancel_workflow_execution_collect` locks the TARGET row. That adds a
    // mutual-cancel lock-ordering cycle (A locks A then B; B locks B then A).
    // The await arm reads its target with a plain SELECT (no target lock), so
    // caller-lock + target-read has no cycle. A pure signal/cancel batch takes
    // no lock and does no reload.
    let has_await = items
        .iter()
        .any(|item| matches!(item, SignalBatchItem::Await(_)));

    // Persist the whole inline batch (request + delivery + terminal appends) in
    // one transaction. A concurrent outbox sweep on another connection then
    // never sees an `External{Signal,Cancel}Requested` event without its
    // terminal. After commit both are visible, and before commit neither is.
    // Without this, the outbox could see the half-written request, deliver it
    // and append the terminal first. The inline path would then append the
    // same terminal at a stale `next_event_id`. That history write conflict
    // fails the caller, although delivery succeeded (issue #492).
    // Issue #1822: two workflows that signal each other in one cycle lock
    // their own row, then the row of the peer. Postgres aborts one side with
    // `40P01`. The retry runs the whole transaction again. A conflict after
    // the last retry passes through `fail_execution_on_error`, so the task
    // runs again and the workflow does not fail. Follow-up work runs after the
    // commit, below. A completion-trigger counter inside an inline cancel can
    // count twice.
    let (new_events, final_next, deferred_starts, cancel_metrics, deferred_checks): InlinePersistResult = Box::pin(crate::tx_retry::run_with_conflict_retry(
        conn,
        crate::tx_retry::SITE_PERSIST,
        metrics,
        crate::tx_retry::TxRetryPolicy::DEFAULT,
        async |conn| Box::pin(conn
        .transaction::<InlinePersistResult, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            // For await-bearing batches, take the awaiter row `FOR UPDATE`
            // lock and read the TRUE `next_event_id` under it. Whichever of
            // inline/outbox commits first, the other observes the terminal
            // under this lock (and via `prior_events` / the outbox's own
            // re-check) and skips the duplicate. `start_next` can lag a
            // concurrent outbox terminal append. Appending at a stale
            // event_id violates `UNIQUE(workflow_exec_id, event_id)`. On the
            // await re-park path, the NORMAL long-lived-target case, that
            // would spuriously and permanently FAIL an await that resolved
            // correctly (issue #757).
            let (prior_events, mut next) = if has_await {
                let locked =
                    lock_workflow_execution_and_load_history(conn, exec_id, codecs).await?;
                debug_assert!(
                    locked.next_event_id >= start_next,
                    "locked next_event_id must not precede the pre-transaction snapshot"
                );
                (locked.events, locked.next_event_id)
            } else {
                (Vec::new(), start_next)
            };
            let mut new_events: Vec<WorkflowEvent> = Vec::new();
            // Completion-trigger / cascade follow-up starts produced by
            // same-shard cancellations. Spawn these only *after* this outer
            // transaction commits. Otherwise a later rollback would leave
            // trigger workflows started for a cancellation that never became
            // durable (issue #492).
            let mut deferred_starts: Vec<crate::completion_trigger::DeferredTriggerStart> =
                Vec::new();
            // (workflow_name, queue_name) of targets newly cancelled inline,
            // so the terminal metric is recorded after commit.
            let mut cancel_metrics: Vec<(String, String)> = Vec::new();
            let mut deferred_checks: Vec<crate::execution::DeferredCheck> = Vec::new();
            // Resolved once per batch rather than per item: it reads the
            // process-global router/pool, which cannot change inside this
            // transaction (issue #1146).
            let multi_shard_deployment =
                crate::external_target_location::deployment_is_multi_shard();

            for item in items.iter().cloned() {
                match item {
                    SignalBatchItem::Marker(event) => {
                        store::append_events_with_codecs(conn, exec_id, std::slice::from_ref(&event), next, codecs)
                            .await?;
                        next += 1;
                        new_events.push(event);
                    }
                    SignalBatchItem::Signal(run) => {
                        if !run.already_requested {
                            let requested = WorkflowEvent::ExternalSignalRequested {
                                signal_id: run.signal_id,
                                target: run.target.clone(),
                                signal_name: run.signal_name.clone(),
                                payload: run.payload.clone(),
                                idempotency_key: run.idempotency_key.clone(),
                            };
                            store::append_events_with_codecs(
                                conn,
                                exec_id,
                                std::slice::from_ref(&requested),
                                next,
                                codecs,
                            )
                            .await?;
                            next += 1;
                            new_events.push(requested);
                        }

                        // If this delivery cannot be proven to land on the
                        // shard of the caller, skip inline delivery. The
                        // background outbox handles it, because the
                        // placement-aware cross-shard resolution runs there
                        // (issue #1146). An `ExecutionId` target is compared
                        // against its authoritative encoded shard; a
                        // `WorkflowId` target is inline-eligible only in a
                        // single-shard deployment. See
                        // `external_target_location::inline_delivery_allowed`.
                        if !crate::external_target_location::inline_delivery_allowed(
                            &run.target,
                            exec_id.shard(),
                            multi_shard_deployment,
                        ) {
                            continue;
                        }

                        // Chaos: pause/kill after the *Requested event is
                        // durable but before the inline terminal, still inside
                        // the txn. This is the #492 window where a concurrent
                        // outbox sweep can see a half-written external signal
                        // (AC4). Fire only for a same-shard *fresh* signal. The
                        // half-write window exists only because *this* txn just
                        // appended the `ExternalSignalRequested` event above.
                        // On a crash-recovery re-delivery (`already_requested`),
                        // a prior, crashed attempt made that event durable.
                        // This txn appends nothing before the inline terminal,
                        // so there is no new half-write to observe. Skip the
                        // point, as its name and the #492 reproducer intend.
                        // Cross-shard signals `continue`d to the outbox above,
                        // so only same-shard delivery reaches this point.
                        if !run.already_requested {
                            crate::chaos_point!(OUTBOX_INLINE_AFTER_REQUESTED);
                        }

                        // Same-shard delivery attempt. A deduped insert
                        // (`Ok(false)`, idempotency-key collision) means the
                        // signal already landed once — that is success, so
                        // both outcomes record `ExternalSignalDelivered`.
                        let terminal_opt = match &run.target {
                            crate::types::ExternalTarget::ExecutionId(target_id) => {
                                match signal::send_signal_idempotent_with_codecs(
                                    conn,
                                    *target_id,
                                    &run.signal_name,
                                    run.payload,
                                    run.idempotency_key.as_deref(),
                                    codecs,
                                )
                                .await
                                {
                                    Ok(_delivered_or_deduped) => {
                                        Some(WorkflowEvent::ExternalSignalDelivered {
                                            signal_id: run.signal_id,
                                        })
                                    }
                                    Err(HarvestError::NotFound(_)) => {
                                        // Same-shard target not found: suspend
                                        // inline delivery and leave resolution
                                        // to outbox.
                                        None
                                    }
                                    Err(HarvestError::Database(e)) => {
                                        return Err(HarvestError::Database(e));
                                    }
                                    // Issue #2251: a fence is never a delivery result.
                                    Err(e @ HarvestError::OwnershipLost { .. }) => return Err(e),
                                    // A codec failure says nothing about the
                                    // target. Leave the request to the outbox
                                    // (issue #2065).
                                    Err(error) if error.is_codec_failure() => {
                                        tracing::warn!(
                                            signal_id = %run.signal_id,
                                            "inline signal left pending, the payload codec failed"
                                        );
                                        None
                                    }
                                    Err(_) => Some(WorkflowEvent::ExternalSignalFailed {
                                        signal_id: run.signal_id,
                                        reason_code: "target_terminal".to_string(),
                                    }),
                                }
                            }
                            crate::types::ExternalTarget::WorkflowId {
                                workflow_name,
                                workflow_id,
                            } => {
                                match signal::resolve_and_signal_by_workflow_id_with_codecs(
                                    conn,
                                    workflow_name,
                                    workflow_id,
                                    &run.signal_name,
                                    run.payload,
                                    run.idempotency_key.as_deref(),
                                    codecs,
                                )
                                .await
                                {
                                    Ok(signal::ByIdSignalOutcome::Delivered) => {
                                        Some(WorkflowEvent::ExternalSignalDelivered {
                                            signal_id: run.signal_id,
                                        })
                                    }
                                    // The current run for this business key is
                                    // already terminal. That is a genuine,
                                    // immediate failure. Unlike a cancel, a
                                    // terminal target never meets the goal of
                                    // a signal.
                                    Ok(signal::ByIdSignalOutcome::NotRunning) => {
                                        Some(WorkflowEvent::ExternalSignalFailed {
                                            signal_id: run.signal_id,
                                            reason_code: "not_running".to_string(),
                                        })
                                    }
                                    Err(HarvestError::Database(e)) => {
                                        return Err(HarvestError::Database(e));
                                    }
                                    // Issue #2251: a fence is never a delivery result.
                                    Err(e @ HarvestError::OwnershipLost { .. }) => return Err(e),
                                    // No run has ever existed for this business
                                    // key. Or the resolved run raced to a
                                    // CONTINUED_AS_NEW successor between
                                    // resolution and delivery. Leave the bare
                                    // `Requested` event. The unconditional
                                    // per-tick retry of the outbox re-resolves
                                    // it (issue #751 AC2/AC3/AC4). Any other
                                    // error is likewise left unresolved.
                                    Ok(
                                        signal::ByIdSignalOutcome::NoRunFound
                                        | signal::ByIdSignalOutcome::RacedToSuccessor,
                                    )
                                    | Err(_) => None,
                                }
                            }
                        };

                        if let Some(terminal) = terminal_opt {
                            store::append_events_with_codecs(
                                conn,
                                exec_id,
                                std::slice::from_ref(&terminal),
                                next,
                                codecs,
                            )
                            .await?;
                            next += 1;
                            new_events.push(terminal);
                        }
                    }
                    SignalBatchItem::Cancel(run) => {
                        if !run.already_requested {
                            let requested = WorkflowEvent::ExternalCancelRequested {
                                cancel_id: run.cancel_id,
                                target: run.target.clone(),
                            };
                            store::append_events_with_codecs(
                                conn,
                                exec_id,
                                std::slice::from_ref(&requested),
                                next,
                                codecs,
                            )
                            .await?;
                            next += 1;
                            new_events.push(requested);
                        }

                        // Not provably same-shard: leave for the outbox
                        // scanner. See the identical comment on the signal arm
                        // above for why a `WorkflowId` target is inline-eligible
                        // only in a single-shard deployment (issue #1146).
                        if !crate::external_target_location::inline_delivery_allowed(
                            &run.target,
                            exec_id.shard(),
                            multi_shard_deployment,
                        ) {
                            continue;
                        }

                        // Same-shard cancel attempt.
                        // Already-CANCELLED and already-terminal targets are
                        // no-op success (goal "target not running" already met).
                        // Use the collect variant so the target's
                        // completion-trigger starts are spawned only after this
                        // outer transaction commits (issue #492).
                        let terminal_opt = match &run.target {
                            crate::types::ExternalTarget::ExecutionId(target_id) => {
                                match cancel_workflow_execution_collect(
                                    conn,
                                    *target_id,
                                    "cancelled by external request",
                                    Some(metrics),
                                )
                                .await
                                {
                                    Err(HarvestError::NotFound(_)) => {
                                        // Target not found: leave for outbox
                                        // grace window.
                                        None
                                    }
                                    Err(HarvestError::Database(e)) => {
                                        return Err(HarvestError::Database(e));
                                    }
                                    // Issue #2251: a fence is never a delivery result.
                                    Err(e @ HarvestError::OwnershipLost { .. }) => return Err(e),
                                    Ok((_cancelled, deferred, checks, metrics_opt)) => {
                                        deferred_starts.extend(deferred);
                                        deferred_checks.extend(checks);
                                        if let Some(m) = metrics_opt {
                                            cancel_metrics.push(m);
                                        }
                                        Some(WorkflowEvent::ExternalCancelDelivered {
                                            cancel_id: run.cancel_id,
                                        })
                                    }
                                    // Other Err (already terminal) = no-op success.
                                    Err(_) => Some(WorkflowEvent::ExternalCancelDelivered {
                                        cancel_id: run.cancel_id,
                                    }),
                                }
                            }
                            crate::types::ExternalTarget::WorkflowId {
                                workflow_name,
                                workflow_id,
                            } => {
                                match crate::execution::resolve_and_cancel_by_workflow_id(
                                    conn,
                                    workflow_name,
                                    workflow_id,
                                    "cancelled by external request",
                                )
                                .await
                                {
                                    Ok(crate::execution::ByIdCancelOutcome::Cancelled {
                                        deferred,
                                        closed_children,
                                        metrics,
                                        ..
                                    }) => {
                                        deferred_starts.extend(deferred);
                                        deferred_checks.extend(closed_children);
                                        if let Some(m) = metrics {
                                            cancel_metrics.push(m);
                                        }
                                        Some(WorkflowEvent::ExternalCancelDelivered {
                                            cancel_id: run.cancel_id,
                                        })
                                    }
                                    // The current run for this business key is
                                    // already terminal. So the cancel goal
                                    // ("nothing is running under this key") is
                                    // already met (issue #751 AC5).
                                    Ok(crate::execution::ByIdCancelOutcome::AlreadyTerminal) => {
                                        Some(WorkflowEvent::ExternalCancelDelivered {
                                            cancel_id: run.cancel_id,
                                        })
                                    }
                                    Err(HarvestError::Database(e)) => {
                                        return Err(HarvestError::Database(e));
                                    }
                                    // Issue #2251: a fence is never a delivery result.
                                    Err(e @ HarvestError::OwnershipLost { .. }) => return Err(e),
                                    // No run has ever existed for this business
                                    // key: leave for outbox grace window. A
                                    // resolved run can race to a
                                    // CONTINUED_AS_NEW successor between
                                    // resolution and the cancel attempt. It is
                                    // left unresolved too. The unconditional
                                    // per-tick retry of the outbox re-resolves
                                    // and cancels the live successor (issue
                                    // #751 AC2/AC3). Any other error is
                                    // likewise left unresolved.
                                    Ok(
                                        crate::execution::ByIdCancelOutcome::NoRunFound
                                        | crate::execution::ByIdCancelOutcome::RacedToSuccessor,
                                    )
                                    | Err(_) => None,
                                }
                            }
                        };

                        if let Some(terminal) = terminal_opt {
                            store::append_events_with_codecs(
                                conn,
                                exec_id,
                                std::slice::from_ref(&terminal),
                                next,
                                codecs,
                            )
                            .await?;
                            next += 1;
                            new_events.push(terminal);
                        }
                    }
                    SignalBatchItem::Await(run) => {
                        if !run.already_requested {
                            let requested = WorkflowEvent::ExternalAwaitRequested {
                                await_id: run.await_id,
                                target: run.target,
                            };
                            store::append_events_with_codecs(
                                conn,
                                exec_id,
                                std::slice::from_ref(&requested),
                                next,
                                codecs,
                            )
                            .await?;
                            next += 1;
                            new_events.push(requested);
                        }

                        // Cross-shard: leave for the outbox scanner (→ re-park).
                        if run.target.shard() != exec_id.shard() {
                            continue;
                        }

                        // A concurrent outbox sweep may already have resolved
                        // this await under the awaiter row lock held here
                        // (issue #757). If its terminal is already recorded,
                        // give it to the caller so the resumed drive resolves.
                        // Do NOT append a duplicate.
                        if let Some(existing) =
                            existing_external_await_terminal(&prior_events, run.await_id)
                        {
                            new_events.push(existing);
                            continue;
                        }

                        // Same-shard: observe the target's terminal outcome.
                        // `NotYetTerminal`/`NotFound` leaves the bare Requested
                        // event so the caller re-parks and the outbox resolves
                        // it later. The value/error is stored INFLATED into the
                        // awaiter's own history (observe-only; never touches the
                        // target).
                        let terminal_opt = match crate::execution::read_external_await_outcome_with_codecs(
                            conn, run.target, codecs,
                        )
                        .await
                        {
                            Ok(crate::execution::ExternalAwaitReadResult::Terminal(
                                crate::execution::ExternalAwaitOutcome::Completed(output),
                            )) => Some(WorkflowEvent::ExternalAwaitResolved {
                                await_id: run.await_id,
                                output,
                            }),
                            Ok(crate::execution::ExternalAwaitReadResult::Terminal(
                                crate::execution::ExternalAwaitOutcome::Terminal {
                                    reason_code,
                                    message,
                                    error_type,
                                    details,
                                    non_retryable,
                                },
                            )) => Some(WorkflowEvent::ExternalAwaitFailed {
                                await_id: run.await_id,
                                reason_code,
                                message,
                                error_type,
                                details,
                                non_retryable,
                            }),
                            Err(HarvestError::Database(e)) => {
                                return Err(HarvestError::Database(e));
                            }
                            // Issue #2251: a fence is never a delivery result.
                            Err(e @ HarvestError::OwnershipLost { .. }) => return Err(e),
                            // Still running/paused or not-found, or a non-DB
                            // read error → leave the bare Requested and let the
                            // outbox resolve it.
                            Ok(
                                crate::execution::ExternalAwaitReadResult::NotYetTerminal
                                | crate::execution::ExternalAwaitReadResult::NotFound,
                            )
                            | Err(_) => None,
                        };

                        if let Some(terminal) = terminal_opt {
                            store::append_events_with_codecs(
                                conn,
                                exec_id,
                                std::slice::from_ref(&terminal),
                                next,
                                codecs,
                            )
                            .await?;
                            next += 1;
                            new_events.push(terminal);
                        }
                    }
                }
            }

            Ok((new_events, next, deferred_starts, cancel_metrics, deferred_checks))
        })).await,
    ))
    .await?;

    // The inline batch is durably committed: now spawn trigger/cascade follow-up
    // starts and record terminal metrics for any targets cancelled above.
    for start in deferred_starts {
        start.spawn();
    }
    let _ = crate::execution::check_and_report_unfinished_handlers_batch(
        conn,
        &deferred_checks,
        Some(metrics),
    )
    .await;
    for (workflow_name, queue_name) in cancel_metrics {
        crate::telemetry::emit_workflow_terminal(
            metrics,
            &workflow_name,
            &queue_name,
            crate::telemetry::WorkflowStatus::Cancelled,
        );
    }

    *next_event_id = final_next;
    Ok(new_events)
}
