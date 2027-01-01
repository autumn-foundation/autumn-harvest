//! Inline runs of local activities inside a workflow task.

use super::activity_timeout::owning_execution_is_paused;
use super::capability_miss::CapabilityMissKind;
use super::commands::DetachedSpawnPersistence;
use super::extract::{
    LocalActivityCommandBatch, LocalActivityInlineOutcome, local_activity_history_cap_reached,
};
use super::history_cap::HistoryCapBreach;
use super::kept_local::KeptLocalAttempt;
use super::registry::HandlerRegistry;
use super::retry_timing::{
    delay_millis, last_local_failure, local_policy_delay, local_retry_delay, owed_local_backoff,
};
use super::side_effects::emit_update_result_metrics;
use super::strikes::handler_panic_activity_envelope;
use super::timer_lifecycle::apply_race_loser_cancellations;
use crate::context::{ActivityContext, ActivityIdentity};
use crate::error::{CapabilityMissPhase, HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::failure::parse_typed_payload;
use crate::telemetry::MetricsRecorder;
use crate::types::{ActivityExecId, ExecutionId, IdempotencyKey};
use crate::{queue, store};
use diesel_async::{AsyncConnection, AsyncPgConnection};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The owning run's identity, read off the execution row the caller already
/// loaded (issue #783) — no extra query.
///
/// A named struct, not a `(&str, &str)` tuple. `workflow_id` and
/// `workflow_type` are both plain strings on the same row. A positional
/// transposition would type-check silently. It would mislabel the owning run
/// in every log line and idempotency key that this feature produces.
#[derive(Debug, Clone, Copy)]
pub(super) struct OwningRun<'a> {
    /// The run's business-level workflow identifier
    /// (`harvest_workflow_executions.workflow_id`).
    pub(super) workflow_id: &'a str,
    /// The run's logical workflow type
    /// (`harvest_workflow_executions.workflow_name`).
    pub(super) workflow_type: &'a str,
}

/// The wall-clock budget a **workflow** task dispatch actually gets (issue
/// #494).
///
/// `Duration::ZERO` disables the feature. Otherwise the configured
/// `workflow_task_timeout` is raised to at least
/// `max_local_activity_start_to_close`. Local activities run **inline** inside
/// the workflow task. A budget below the local cap would kill a workflow that
/// legitimately waits on an in-progress local activity.
///
/// This interacts with the local-activity [`ActivityContext::deadline`] of
/// issue #783. It reports the *minimum* of the attempt's own budget and this
/// enclosing one (see [`local_attempt_deadline`]). Without the `max`, a
/// workflow-task timeout below the local cap would dominate the reported
/// deadline of every local attempt. It would cut the attempt short, not only
/// bound it.
///
/// The rule is [`crate::workflow_task_timeout::effective_budget`], which the
/// `SQLite` runtime applies too.
pub(super) const fn effective_workflow_task_timeout(
    configured: Duration,
    local_cap: Duration,
) -> Duration {
    crate::workflow_task_timeout::effective_budget(configured, local_cap)
}

/// The poison-pill reclaimer's stuck-running backstop threshold (issue
/// #1459), in seconds, derived from the effective workflow-task budget.
///
/// The engine hard-cancels a workflow-task dispatch once it exceeds
/// `effective_workflow_task_timeout` (`run_under_workflow_body_budget`). So a
/// `workflow` row still `RUNNING` past that budget already stopped
/// processing. The only question is whether its reset call
/// (`reset_timed_out_workflow_task`) landed. That reset retries a bounded
/// ~32 seconds of pool-connection backoff before giving up
/// (`RESET_POOL_RETRY_BACKOFF_MS`).
///
/// Four times the budget plus a flat 30-second margin is generous headroom
/// past both. It is wide enough that a merely slow, not stuck, decision
/// cycle is never caught by it. The engine's own cancellation already
/// bounds a cycle to one budget's length.
///
/// `None` when `workflow_task_timeout` is disabled (`Duration::ZERO`).
/// There is then no per-cycle budget to compare against. The backstop stays
/// off, and only the existing dead-worker reclaim path applies.
pub(super) fn stuck_running_threshold_secs(
    effective_workflow_task_timeout: Duration,
) -> Option<i64> {
    if effective_workflow_task_timeout.is_zero() {
        return None;
    }
    let margin = effective_workflow_task_timeout
        .saturating_mul(4)
        .saturating_add(Duration::from_secs(30));
    Some(i64::try_from(margin.as_secs()).unwrap_or(i64::MAX))
}

/// The deadline a **local** activity attempt reports via
/// [`ActivityContext::deadline`] (issue #783).
///
/// The earlier of the two clocks that can actually cut the attempt off:
/// * its own per-attempt budget, `now + per_attempt_timeout` — already clamped
///   to `max_local_activity_start_to_close` — enforced by the per-attempt
///   `tokio::time::timeout`; and
/// * the enclosing workflow-task budget (issue #494), an *absolute* instant
///   captured when that dispatch's `tokio::time::timeout` was armed.
///
/// The minimum matters because the enclosing clock starts at the top of the
/// decision cycle, not at this attempt. Time spent before this point is charged
/// to the enclosing clock, not to the attempt. That includes the history load,
/// earlier commands, and a previous attempt of this same local activity. So
/// `now + per_attempt_timeout` alone **over-reports**. On stock defaults the
/// two budgets are equal (`max(10s, 60s)` against a 60s local cap). Even a
/// first attempt drifts. A second attempt can claim nearly a full budget
/// moments before the outer timeout cancels it. Over-reporting is the
/// destructive direction. It makes a deadline-aware activity skip its
/// checkpoint and lose the work that this feature exists to preserve.
///
/// `None` for the enclosing budget means the workflow-task timeout is disabled
/// (`Duration::ZERO`), leaving the per-attempt budget as the only clock.
pub(super) fn local_attempt_deadline(
    now: jiff::Timestamp,
    per_attempt_timeout: Duration,
    workflow_task_deadline: Option<jiff::Timestamp>,
) -> Option<jiff::Timestamp> {
    let own = jiff::SignedDuration::try_from(per_attempt_timeout)
        .ok()
        .and_then(|budget| now.checked_add(budget).ok());
    match (own, workflow_task_deadline) {
        (Some(own), Some(enclosing)) => Some(own.min(enclosing)),
        (Some(only), None) | (None, Some(only)) => Some(only),
        (None, None) => None,
    }
}

/// The claimed workflow-task row whose capability-miss accounting describes the
/// frontier a local activity is about to resolve (issue #804).
///
/// Carried into [`run_local_activity_inline`] so the reset can commit in the
/// SAME transaction as the events that make the progress durable — see
/// [`append_frontier_resolution`].
#[derive(Clone, Copy)]
pub(super) struct FrontierAccounting<'a> {
    /// `harvest_task_queue.id` of the workflow task being dispatched.
    pub(super) task_id: uuid::Uuid,
    /// The worker holding the claim; guards the reset so it can only ever clear
    /// accounting on a row this dispatch still owns.
    pub(super) worker_id: &'a str,
    /// Set once a frontier reset has **committed** in this dispatch (issue
    /// #804).
    ///
    /// This is how `handle_capability_miss` knows the persisted counters
    /// without re-reading them. The reset commits in the same transaction as
    /// the frontier-resolving append, so the flag is exact, not advisory. Set
    /// means the row was written to `(0, [])`. Clear means nothing in this
    /// dispatch touched those columns, so the claim-time snapshot is still
    /// current. Nothing else writes them between claim and the miss. A
    /// concurrent reclaim changes `worker_id`, and the release's own guard
    /// turns that into a `0 rows affected` no-op. So the two cases are
    /// exhaustive.
    pub(super) reset_committed: &'a std::sync::atomic::AtomicBool,
}

/// The ledger rows that a `LocalActivityCompleted` event writes in its
/// transaction.
struct CompletionLedgers<'a> {
    /// The registered name of the local activity.
    activity_name: &'a str,
    /// The LLM calls of the attempt (issue #1996).
    llm_calls: &'a [crate::llm_ledger::LlmCall],
    /// The write ledger entries that the attempt staged (issue #3073).
    staged_writes: Option<&'a crate::write_ledger::StagedWrites>,
}

/// Append a local activity's **frontier-resolving** events and clear the
/// capability-miss accounting atomically (issue #804).
///
/// The reset is bookkeeping *about* the appended events. It says "the misses
/// so far were against a handler that this run has now moved past". A
/// separate write would be an independent failure point AFTER the progress
/// became durable. A failure there strands the claimed row. The row is
/// `RUNNING` and owned by a live worker. So neither the workflow-task timeout
/// nor the poison-pill orphan reclaim recovers it. With both in one commit, the
/// only failure mode left is the pre-existing "the append itself failed". Then
/// no progress became durable, and the counters still describe reality.
///
/// Only the two outcomes that retire a frontier call this. They are success
/// (`LocalActivityCompleted`) and retry exhaustion (the
/// `LocalActivityFailed` + `LocalActivityExhausted` pair). A non-terminal
/// failure leaves the SAME local activity as the frontier, so it must not reset.
///
/// # Why only the capability columns
///
/// There are three *consecutive-failure* strike states: `crash_strikes` (#367),
/// the workflow-task-timeout strike (#494) and the panic strike (#782). This
/// does **not** clear them. A later mid-body capability miss also preserves
/// them (see [`CapabilityMissPhase::clears_crash_strikes`] and its two
/// siblings). Retiring a frontier is not evidence about any of them, because
/// the thing they measure happens *after* it.
///
/// Clearing them here would be self-defeating, not only lax. Take a task that
/// completes one local activity and then kills its worker. Every dispatch of it
/// reaches this commit first, so the zero would land on the crashing dispatch
/// too. `poison_pill::reclaim_orphaned_tasks` then increments from the *current*
/// value of the row. So `crash_strikes` could never exceed `1`. The default
/// `poison_pill_threshold` of 3 would be unreachable for the whole class of
/// poison that crashes after some progress. #494 and #782 have the identical
/// shape. A body that hangs or panics after its first local activity completes
/// that activity on every redelivery.
///
/// Clearing at *release* time, only when this dispatch made progress, avoids
/// that. But it brings back the blameless-third-party laundering that the
/// phase gating exists to prevent. Take an incapable worker that registers
/// local activity 1 but not local activity 2, the ordinary rolling-deploy
/// shape. It would zero the crash/hang/panic streak of a capable peer on every
/// claim.
///
/// The counters are only *preserved* here, never incremented, so AC4 holds.
/// Genuine progress still clears them by the intended route, the clean
/// continuation ([`crate::queue::CleanContinuationChangeset`]). It fires when
/// the body carries forward to a suspension, not when it stalls at a later
/// frontier.
#[allow(clippy::too_many_arguments)]
async fn append_frontier_resolution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
    event_start: i32,
    frontier: FrontierAccounting<'_>,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
    // Issue #1996: the ledger rows that the first event, a
    // `LocalActivityCompleted`, writes. `None` writes no ledger row.
    ledger: Option<CompletionLedgers<'_>>,
    metrics: &(dyn MetricsRecorder + Send + Sync),
) -> HarvestResult<Vec<WorkflowEvent>> {
    let ledger = ledger.as_ref();
    let first = commit_retrying(conn, metrics, async |conn| {
        write_frontier_resolution(
            conn,
            exec_id,
            events,
            event_start,
            frontier,
            codecs,
            ledger,
            false,
        )
        .await
    })
    .await;
    // Another writer can take the event id while the body runs. The second
    // write appends past its events. See `foreign_tail_since`.
    let tail = match first {
        Err(e) if e.is_event_id_unique_violation() => {
            commit_retrying(conn, metrics, async |conn| {
                write_frontier_resolution(
                    conn,
                    exec_id,
                    events,
                    event_start,
                    frontier,
                    codecs,
                    ledger,
                    true,
                )
                .await
            })
            .await?
        }
        other => other?,
    };
    // Only after the commit: a rolled-back transaction reset nothing. So the
    // claim-time snapshot is still the truth. It must stay the basis for the
    // release-vs-escalate decision (issue #804).
    frontier
        .reset_committed
        .store(true, std::sync::atomic::Ordering::Relaxed);
    Ok(tail)
}

/// The run, the local activity and the attempt of a kept result.
type KeptKey = (ExecutionId, ActivityExecId, u32);

/// Keep the result of a body whose attempt did not commit, so the next claim
/// runs no body. See [`super::kept_local`].
///
/// The process store takes the whole result first. A workflow task budget
/// can drop this future at the durable write, and the result must not be
/// lost then. After the durable write, the process store holds the result
/// without its write ledger entries, because the write stored them. A run
/// that is terminal or erased keeps nothing. When the durable write fails,
/// only this process can take the result.
async fn keep_uncommitted(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    (exec_id, activity_id, attempt): KeptKey,
    kept: KeptLocalAttempt,
) {
    let store = registry.kept_local_attempts();
    let name = kept.activity_name.clone();
    store.keep(exec_id, activity_id, attempt, kept.clone());
    match super::kept_local::durable::keep(
        conn,
        registry.payload_codecs(),
        exec_id,
        activity_id,
        attempt,
        kept,
    )
    .await
    {
        Ok(Some(lean)) => store.keep(exec_id, activity_id, attempt, lean),
        Ok(None) => {
            let _closed_run = store.take(exec_id, activity_id, attempt, &name);
        }
        Err(error) => {
            tracing::warn!(
                execution_id = %exec_id,
                activity_id = %activity_id,
                attempt,
                error = %error,
                "a local result stays in this process only: the durable keep failed"
            );
        }
    }
}

/// Delete the durable row of a kept result after the commit of its attempt.
///
/// A failed delete leaves a row that no take reads, because history records
/// the attempt. Retention deletes it with the run.
async fn forget_kept(conn: &mut AsyncPgConnection, was_kept: bool, key: KeptKey) {
    if !was_kept {
        return;
    }
    let (exec_id, activity_id, attempt) = key;
    if let Err(error) =
        super::kept_local::durable::forget(conn, exec_id, activity_id, attempt).await
    {
        tracing::warn!(
            execution_id = %exec_id,
            activity_id = %activity_id,
            attempt,
            error = %error,
            "a committed local result keeps its durable row until retention"
        );
    }
}

/// Run one commit of a local attempt, and run it again after Postgres
/// aborts it to break a deadlock or a serialization conflict.
///
/// The body already ran, so a failed commit must not reach the dispatcher.
/// The dispatcher resets the task, and the next claim runs the body again.
/// See [`crate::tx_retry`].
async fn commit_retrying<T, F>(
    conn: &mut AsyncPgConnection,
    metrics: &(dyn MetricsRecorder + Send + Sync),
    attempt: F,
) -> HarvestResult<T>
where
    for<'r> F: AsyncFnMut(&'r mut AsyncPgConnection) -> HarvestResult<T>
        + crate::tx_retry::TxAttempt<&'r mut AsyncPgConnection, HarvestResult<T>, Fut: Send>
        + Send,
    T: Send,
{
    Box::pin(crate::tx_retry::run_with_conflict_retry(
        conn,
        crate::tx_retry::SITE_PERSIST,
        metrics,
        crate::tx_retry::TxRetryPolicy::DEFAULT,
        attempt,
    ))
    .await
}

/// One transaction of [`append_frontier_resolution`].
///
/// With `past_tail`, the events go after the foreign events that took
/// `event_start`. Returns those events, in order.
#[allow(clippy::too_many_arguments)]
async fn write_frontier_resolution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
    event_start: i32,
    frontier: FrontierAccounting<'_>,
    codecs: &crate::payload_codec::PayloadCodecs,
    ledger: Option<&CompletionLedgers<'_>>,
    past_tail: bool,
) -> HarvestResult<Vec<WorkflowEvent>> {
    let owned: Vec<WorkflowEvent> = events.to_vec();
    Box::pin(
        conn.transaction::<Vec<WorkflowEvent>, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            let tail = if past_tail {
                foreign_tail_since(conn, exec_id, event_start, codecs).await?
            } else {
                Vec::new()
            };
            let start = start_past(event_start, &tail)?;
            store::append_events_with_codecs(conn, exec_id, &owned, start, codecs).await?;
            if let Some(ledger) = ledger {
                crate::llm_ledger::insert_ledger_rows(
                    conn,
                    exec_id,
                    start,
                    ledger.activity_name,
                    ledger.llm_calls,
                )
                .await?;
                // Issue #3073: the write ledger rows commit with the event too.
                if let Some(staged) = ledger.staged_writes {
                    crate::write_ledger::pg::insert_staged(conn, staged.clone()).await?;
                }
            }
            queue::reset_capability_misses_after_inline_progress(
                conn,
                frontier.task_id,
                frontier.worker_id,
            )
            .await?;
            Ok(tail)
        }),
    )
    .await
}

/// Append the events of a finished attempt that retire no frontier.
///
/// Another writer can take `start` while the body runs. The append then
/// goes after its events. Returns the foreign events that it passed, in
/// order.
async fn append_attempt_events(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
    start: i32,
    codecs: &crate::payload_codec::PayloadCodecs,
    metrics: &(dyn MetricsRecorder + Send + Sync),
) -> HarvestResult<Vec<WorkflowEvent>> {
    let first = commit_retrying(conn, metrics, async |conn| {
        store::append_events_with_codecs(conn, exec_id, events, start, codecs)
            .await
            .map(|_| Vec::new())
    })
    .await;
    match first {
        Err(e) if e.is_event_id_unique_violation() => {
            commit_retrying(conn, metrics, async |conn| {
                Box::pin(
                    conn.transaction::<Vec<WorkflowEvent>, HarvestError, _>(async |conn| {
                        // Issue #2251: the owner fence comes before the row lock.
                        crate::replication::assert_decision_fence(conn).await?;
                        let tail = foreign_tail_since(conn, exec_id, start, codecs).await?;
                        let past = start_past(start, &tail)?;
                        store::append_events_with_codecs(conn, exec_id, events, past, codecs)
                            .await?;
                        Ok(tail)
                    }),
                )
                .await
            })
            .await
        }
        other => other,
    }
}

/// The foreign events at `expected` and later in the history of `exec_id`.
///
/// A local body runs outside a transaction. Another writer can append to
/// the run meanwhile: an operator pause or resume, or the outbox outcome of
/// a signal that the cycle sent. That append takes the next free event id,
/// which is the id that the attempt expects. The append of the attempt then
/// conflicts on that id. Without this read, the cycle re-drives, the
/// attempt is lost, and the body runs again.
///
/// The attempt can follow such events. A re-drive appends the result of
/// the second body after the same events, so a cold replay reads the same
/// history in both cases. Replay passes over a pause marker, and finds
/// each other event of [`lands_beside_a_local_body`] by its own id. The
/// `SQLite` settle keeps the attempts after the same events. When the run
/// is still paused, the cycle stops after the attempt. See [`ends_paused`].
///
/// [`store::next_event_id_for`] takes the `FOR UPDATE` lock of the run row.
/// A pause, a resume and the external outbox take the same lock, so no
/// such event lands after this read in the transaction.
///
/// Returns an empty list when the history ends before `expected`, or when
/// an event of another kind took the id. That covers a terminal event, a
/// command event of another claim and an event of this local activity. The
/// append then conflicts as before, and the caller re-drives the cycle.
async fn foreign_tail_since(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    expected: i32,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Vec<WorkflowEvent>> {
    if store::next_event_id_for(conn, exec_id).await? <= expected {
        return Ok(Vec::new());
    }
    let tail = store::load_history_since_inflated(conn, exec_id, expected, codecs, None)
        .await?
        .events;
    Ok(foreign_only(tail))
}

/// Whether another writer can append `event` while a local body of the run
/// runs, and the attempt can then follow it.
///
/// The list is the foreign appends of the `SQLite` settle, less the
/// timer fire. A Postgres timer fires through the ingest of a decision, so
/// a fire in the body comes from another claim. A local activity never
/// shares a batch with a durable await. So the activity, child and update
/// events come only from a race loser or an operator.
const fn lands_beside_a_local_body(event: &WorkflowEvent) -> bool {
    matches!(
        event,
        WorkflowEvent::WorkflowExecutionPaused { .. }
            | WorkflowEvent::WorkflowExecutionResumed { .. }
            | WorkflowEvent::UpdateAdmitted { .. }
            | WorkflowEvent::UpdateCompleted { .. }
            | WorkflowEvent::UpdateFailed { .. }
            | WorkflowEvent::ActivityStarted { .. }
            | WorkflowEvent::ActivityHeartbeat { .. }
            | WorkflowEvent::ActivityCompleted { .. }
            | WorkflowEvent::ActivityFailed { .. }
            | WorkflowEvent::ActivityTimedOut { .. }
            | WorkflowEvent::ChildWorkflowCompleted { .. }
            | WorkflowEvent::ChildWorkflowFailed { .. }
            | WorkflowEvent::ExternalSignalDelivered { .. }
            | WorkflowEvent::ExternalSignalFailed { .. }
            | WorkflowEvent::ExternalCancelDelivered { .. }
            | WorkflowEvent::ExternalCancelFailed { .. }
            | WorkflowEvent::ExternalAwaitResolved { .. }
            | WorkflowEvent::ExternalAwaitFailed { .. }
    )
}

/// `tail` when each event [`lands_beside_a_local_body`], else an empty
/// list.
fn foreign_only(tail: Vec<WorkflowEvent>) -> Vec<WorkflowEvent> {
    if tail.iter().all(lands_beside_a_local_body) {
        tail
    } else {
        Vec::new()
    }
}

/// Whether `tail` leaves the run paused: its last pause marker is a pause.
///
/// A cycle that goes on after such an attempt would run another body in
/// the pause. A retry would run, or a re-drive would start the next local
/// activity. So the cycle returns [`LocalActivityInlineOutcome::Paused`],
/// and the caller parks the run. The `SQLite` decider runs one attempt per
/// decision, and the settle of a paused run holds the verdict. So no other
/// body runs there in the pause either.
fn ends_paused(tail: &[WorkflowEvent]) -> bool {
    matches!(
        tail.iter().rev().find(|event| event.is_pause_lifecycle()),
        Some(WorkflowEvent::WorkflowExecutionPaused { .. })
    )
}

/// The event id after `tail`, which starts at `start`.
fn start_past(start: i32, tail: &[WorkflowEvent]) -> HarvestResult<i32> {
    i32::try_from(tail.len())
        .ok()
        .and_then(|n| start.checked_add(n))
        .ok_or_else(|| HarvestError::Config("event count overflow".into()))
}

/// The outcome of an inline run that reached a terminal event.
///
/// `paused` says that its last append passed a pause that still holds.
/// See [`ends_paused`].
const fn inline_end(events: Vec<WorkflowEvent>, paused: bool) -> LocalActivityInlineOutcome {
    if paused {
        LocalActivityInlineOutcome::Paused(events)
    } else {
        LocalActivityInlineOutcome::Complete(events)
    }
}

/// Run a local activity inline, appending durability events to `harvest_events`.
///
/// Retries the handler up to `max_attempts` times (per the retry policy),
/// sleeping the computed backoff between attempts. Each failed attempt appends
/// a `LocalActivityFailed` event. The last failed attempt also appends
/// `LocalActivityExhausted`. On success a `LocalActivityCompleted` event is
/// appended. Returns all newly-appended events so the caller can extend its
/// in-memory replay history and avoid a DB round-trip.
///
/// Returns [`LocalActivityInlineOutcome::HistoryCapReached`] with those events
/// when the history reaches a hard cap, before or between attempts. An
/// exhausted retry policy still returns
/// [`LocalActivityInlineOutcome::Complete`], because the failure is in history.
/// Returns [`LocalActivityInlineOutcome::Paused`] when an attempt lands after
/// a pause that still holds, or when a pause holds after a backoff. No other
/// body then runs in this cycle.
///
/// # Errors
///
/// Returns [`HarvestError::HandlerNotRegistered`] when this worker has no
/// handler for the activity. Returns [`HarvestError::Config`] for an activity
/// that cannot run locally, or on an event count overflow. Returns an
/// activity failure when history already records every attempt. Returns a
/// database error when an append fails.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) async fn run_local_activity_inline(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    exec_id: ExecutionId,
    batch: LocalActivityCommandBatch,
    detached_spawns: DetachedSpawnPersistence<'_>,
    max_start_to_close: Duration,
    next_event_id: &mut i32,
    context_headers: std::sync::Arc<std::collections::HashMap<String, String>>,
    // Owning workflow task queue. It is the `queue` label on the
    // contained-local-activity-panic metric (issue #782).
    // `ActivityContext::queue_name()` reports it (issue #783). A local
    // activity runs on the owning workflow task, so it has no queue of its own.
    queue_name: &str,
    owner: OwningRun<'_>,
    // Issue #783: absolute instant the enclosing workflow-task dispatch is cut
    // off at (issue #494), or `None` when that timeout is disabled. Clamps the
    // reported per-attempt deadline so it can never out-live the cycle.
    workflow_task_deadline: Option<jiff::Timestamp>,
    // Issue #804: the claimed row whose capability-miss
    // accounting is retired atomically with this activity's frontier-resolving
    // append. See `append_frontier_resolution`.
    frontier: FrontierAccounting<'_>,
    // Issue #1247: `harvest.update.*` metrics for any `RecordUpdateResult` in
    // this batch, precomputed by the caller (pure, from the pre-split command
    // list). Emitted here, right after the prefix transaction below commits.
    // Not by the caller after this function returns — the update event is
    // already durable at that point. That holds regardless of what a LATER
    // handler attempt or the frontier-resolving append does, including an
    // `Err` this function returns afterward. Empty when the batch carries no
    // `RecordUpdateResult`, or when one was already persisted and emitted by
    // the caller's external-command branch.
    update_result_metrics: &[(String, bool, Option<jiff::Timestamp>)],
    // Issue #1804: the byte-cap breach measured at the decision start, if
    // any. The first cap gate below returns it before the handler runs.
    byte_cap_breach: Option<HistoryCapBreach>,
    // Where the live chunks of each attempt go, as the chunks of a dispatched
    // activity go. `None` drops them.
    progress: Option<std::sync::Arc<dyn crate::activity_progress::ActivityProgressSink>>,
) -> HarvestResult<LocalActivityInlineOutcome> {
    let LocalActivityCommandBatch {
        pre_schedule_events,
        post_schedule_events,
        detached_commands,
        race_loser_commands,
        run,
    } = batch;
    // Issue #804: a local activity runs INLINE on the workflow worker, so a
    // worker without its handler cannot make progress on this *workflow* task.
    // The typed error releases the workflow task for a capable peer and does
    // not fail the run. A `Config` error here would go to
    // `fail_execution_on_error`, which seals the run terminally.
    //
    // In practice `missing_local_activity_handler` has already raised this a few
    // frames up, before the caller commits the batch's sibling side effects.
    // This lookup still yields the `&ActivityInfo`, so it stays as the backstop
    // that keeps the two honest.
    // Both consult `registry.activity`, so they cannot disagree about
    // *whether* a handler exists; only about how much work happened first.
    let activity =
        registry
            .activity(&run.name)
            .ok_or_else(|| HarvestError::HandlerNotRegistered {
                kind: CapabilityMissKind::Activity.as_str(),
                name: run.name.clone(),
                // The workflow body is mid-flight: it suspended on this local
                // activity and has NOT returned its commands.
                phase: CapabilityMissPhase::DuringHandler,
            })?;
    // Issue #965: a WASM-backed activity is dispatched through the remote
    // task-queue seam (`process_activity_task`), never inline. `wasm_activity()`
    // always registers a non-local activity, so the public API cannot reach
    // this. The guard covers a hand-built local `ActivityInfo` that also has a
    // WASM binding. It fails, and does not silently run the native stub.
    #[cfg(feature = "wasm-activities")]
    if registry.wasm_binding(&run.name).is_some() {
        return Err(HarvestError::Config(format!(
            "activity '{}' is WASM-backed and cannot run as a local activity; \
             register it as a non-local activity",
            run.name
        )));
    }
    if activity.default_schedule_to_close.is_some() {
        return Err(HarvestError::Config(format!(
            "activity '{}' is local but has schedule_to_close set; \
             local activities do not support schedule_to_close (use start_to_close instead)",
            run.name
        )));
    }
    let history_event_hard_cap = registry.history_policy().event_hard_cap();

    // Per-attempt timeout at FULL `Duration` precision (issue #620). A
    // subsecond OR sub-millisecond floor must NOT truncate to
    // `Duration::from_secs(0)`/`from_millis(0)` and time out at once. The
    // command carries the exact `Duration`. It is used directly, then clamped
    // by the worker cap (`Duration` implements `Ord`).
    let per_attempt_timeout = run
        .start_to_close
        .unwrap_or(max_start_to_close)
        .min(max_start_to_close);

    let max_attempts = run.retry_policy.as_ref().map_or(1, |p| p.max_attempts);

    // When the worker crashed after appending LocalActivityScheduled but before
    // recording a terminal event, skip re-appending to avoid a duplicate.
    let mut prefix_events = pre_schedule_events;
    if !run.already_scheduled {
        prefix_events.push(WorkflowEvent::LocalActivityScheduled {
            activity_id: run.activity_id,
            name: run.name.clone(),
            input: run.input.clone(),
            // Issue #620 (AC8): the resolution marker. Every #620+ schedule
            // writes `true` at this first-schedule anchor. The crash-recovery
            // path then treats the frozen retry/STC below as authoritative,
            // even when `None`. A pre-#620 legacy event differs: the marker is
            // absent, so it reads `false` and re-derives live.
            resolved: true,
            // Freeze the fully-resolved retry policy AND start_to_close.
            // `execute_local_activity_raw_resolved` already resolved them
            // (call → activity → builder). So a crash-recovery replay keeps
            // this ORIGINAL budget/timeout, even if the builder-level default
            // changed in the crash window. `None` = "explicitly resolved to no
            // floor", still frozen, since the marker is `true`. Stored as
            // full-precision nanos so recovery restores the exact `Duration`.
            retry_policy: run.retry_policy.clone(),
            start_to_close_nanos: run
                .start_to_close
                .map(|d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)),
        });
    }
    prefix_events.extend(post_schedule_events);
    // Issue #1247: events apply_race_loser_cancellations durably appends
    // for a co-batched CancelRaceLosers — a cancelled loser activity's
    // ActivityFailed, or a cancelled loser child's terminal. Folded into
    // this function's own returned events below. Otherwise the immediate
    // in-process re-drive that follows would replay against an in-memory
    // history missing them. They are durable in the DB, but invisible to
    // this cycle's replay, which can then diverge from what actually
    // happened live.
    let (race_loser_after_commit, race_loser_events): (
        super::timer_lifecycle::RaceLoserAfterCommit,
        Vec<WorkflowEvent>,
    ) = if !prefix_events.is_empty()
        || !detached_commands.is_empty()
        || !race_loser_commands.is_empty()
    {
        let events = prefix_events.clone();
        let event_start = *next_event_id;
        let events_len = i32::try_from(events.len())
            .map_err(|_| HarvestError::Config("event count overflow".into()))?;
        let super::timer_lifecycle::RaceLoserCancellations {
            after_commit,
            events: loser_events,
        } = Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            store::append_events_with_codecs(
                conn,
                exec_id,
                &events,
                event_start,
                registry.payload_codecs(),
            )
            .await?;
            detached_spawns.persist(conn, &detached_commands).await?;
            // Issue #1247: resolve any co-batched CancelRaceLosers in the
            // SAME transaction as this batch's own events (the winner
            // marker and LocalActivityScheduled).
            // apply_race_loser_cancellations documents that requirement
            // itself. A crash between the two would let replay see a
            // durably-cancelled loser with no recorded winner, free to
            // pick a different one.
            //
            // Runs LAST, after detached_spawns.persist. Its metrics
            // wait for the commit below (issue #3228). A recoverable
            // failure here (QuotaExceeded) retries the whole task. It
            // then records nothing for the rolled-back cancellation.
            let mut cursor = event_start + events_len;
            apply_race_loser_cancellations(
                conn,
                exec_id,
                &race_loser_commands,
                &mut cursor,
                registry,
            )
            .await
        }))
        .await?;
        let loser_events_len = i32::try_from(loser_events.len())
            .map_err(|_| HarvestError::Config("event count overflow".into()))?;
        *next_event_id = event_start + events_len + loser_events_len;
        (after_commit, loser_events)
    } else {
        (
            super::timer_lifecycle::RaceLoserAfterCommit::default(),
            Vec::new(),
        )
    };
    // Run only after the transaction above committed. A rolled-back
    // cancellation must never start a cross-shard cancel trigger, and it
    // must record no loser metric (issue #3228).
    race_loser_after_commit.run(registry);
    // Issue #1247: emit update-result metrics now, not after this function
    // returns. Any RecordUpdateResult event in this batch is part of
    // `prefix_events`, already durable at this point. A LATER failure in
    // this function — a handler attempt, the frontier-resolving append —
    // must not leave the metric permanently uncounted. Replay never
    // re-derives an already-terminal update, so this is the only chance to
    // emit it. A no-op when `update_result_metrics` is empty.
    emit_update_result_metrics(
        registry.telemetry().metrics.as_ref(),
        owner.workflow_type,
        queue_name,
        update_result_metrics,
    );

    let mut all_new_events = prefix_events;
    all_new_events.extend(race_loser_events);
    // Issue #1804: a run already over the byte cap stops here too, before
    // the handler runs any side effect.
    if let Some(breach) = local_activity_history_cap_reached(*next_event_id, history_event_hard_cap)
        .or(byte_cap_breach)
    {
        return Ok(LocalActivityInlineOutcome::HistoryCapReached {
            events: all_new_events,
            breach,
        });
    }

    let handler = activity.handler;
    let local_idempotency_key = IdempotencyKey::from_activity_exec_id(run.activity_id);

    // When recovering after a crash-between-retries, all attempts up to
    // `failed_attempts` are already durable in history. If they already cover
    // max_attempts, every retry was exhausted before the crash — return the
    // last recorded error without executing the handler again.
    let start_attempt = run.failed_attempts + 1;
    if start_attempt > max_attempts {
        let error = run.last_error.unwrap_or_else(|| {
            format!(
                "local activity '{}' failed after {} attempts (recorded in history)",
                run.name, run.failed_attempts
            )
        });
        return Err(HarvestError::activity_failed(
            run.name.clone(),
            run.failed_attempts,
            &error,
        ));
    }

    // Track the error from the previous attempt to surface via previous_failure().
    // For crash-recovery (start_attempt > 1), the last recorded error is in run.last_error.
    let mut previous_failure: Option<String> = if start_attempt > 1 {
        run.last_error.clone()
    } else {
        None
    };

    // Issue #680: the activity interceptor chain wraps local activities too.
    // The invocation is `is_local = true`; the queue label is the owning
    // workflow task's queue. When no interceptors are registered
    // `dispatch_with_interceptors` is a zero-overhead direct handler call. NOTE:
    // for local activities the chain runs INSIDE the per-attempt local timeout
    // below, so interceptor time counts against the effective start_to_close.
    let interceptors = registry.activity_interceptors();
    let invocation = crate::interceptor::ActivityInvocation::new(&run.name, true, queue_name);
    let metrics = registry.telemetry().metrics.as_ref();

    // A pause or a crash can end a cycle between a failed attempt and its
    // backoff. The resumed cycle then waits the rest of that backoff, from
    // the stored time of the failure. A backoff that passed costs nothing.
    // The event keeps the resolved delay. An event from before that field
    // has none, so the policy delay stands in for it.
    if start_attempt > 1 {
        let last = last_local_failure(conn, exec_id).await?;
        let delay = last
            .as_ref()
            .and_then(|failure| failure.retry_delay)
            .or_else(|| {
                local_policy_delay(
                    run.retry_policy.as_ref(),
                    exec_id,
                    run.activity_id,
                    start_attempt - 1,
                )
            });
        let elapsed = last.map(|failure| failure.elapsed_secs);
        if let Some(wait) = delay.and_then(|delay| owed_local_backoff(delay, elapsed)) {
            tokio::time::sleep(wait).await;
            if owning_execution_is_paused(conn, exec_id).await? {
                return Ok(LocalActivityInlineOutcome::Paused(all_new_events));
            }
        }
    }

    for attempt in start_attempt..=max_attempts {
        // Issue #783: the earlier of two budgets. One is this attempt's own
        // budget, `now + per_attempt_timeout`, already clamped to
        // `WorkerConfig::max_local_activity_start_to_close` per AC5. The other
        // is the enclosing workflow-task budget (issue #494), which started at
        // the top of the decision cycle, not here. `local_attempt_deadline`
        // says why the activity must see the minimum, not the per-attempt
        // budget alone.
        // A body of this attempt can have run in an earlier claim of this
        // process, with a commit that failed. Its kept result lands now, and
        // the body does not run again. See `kept_local`.
        let mut kept =
            registry
                .kept_local_attempts()
                .take(exec_id, run.activity_id, attempt, &run.name);
        // The claim of another process can have kept it. Only a resumed
        // activity can have a kept result, so a first run sends no query.
        if kept.is_none() && run.already_scheduled && attempt == start_attempt {
            kept = super::kept_local::durable::take(
                conn,
                registry.payload_codecs(),
                exec_id,
                run.activity_id,
                attempt,
                &run.name,
            )
            .await?;
        }
        let was_kept = kept.is_some();
        let (result, llm_calls, staged_writes) = if let Some(kept) = kept {
            (kept.result, kept.llm_calls, kept.staged_writes)
        } else {
            let attempt_deadline = local_attempt_deadline(
                jiff::Timestamp::now(),
                per_attempt_timeout,
                workflow_task_deadline,
            );
            let ctx = ActivityContext::new_local_activity(
                registry.shared_state(),
                CancellationToken::new(),
                ActivityIdentity::new(
                    exec_id,
                    owner.workflow_id,
                    owner.workflow_type,
                    run.name.clone(),
                    run.activity_id,
                ),
            )
            .with_queue_name(queue_name.to_string())
            .with_deadline(attempt_deadline)
            .with_context_headers(std::sync::Arc::clone(&context_headers))
            .with_metrics(registry.telemetry().metrics.clone())
            .with_write_ledger(registry.write_ledger())
            .with_idempotency_key(local_idempotency_key.clone())
            .with_attempt(attempt)
            .with_max_attempts(max_attempts)
            .with_previous_failure(previous_failure.clone());
            // A retry gets a new context, so its chunks count from 0 again.
            let ctx = match &progress {
                Some(sink) => ctx.with_progress_sink(std::sync::Arc::clone(sink)),
                None => ctx,
            };
            // Issue #782: contain a local-activity handler panic. Local activities
            // run inline in the workflow task, so an uncaught panic here would
            // unwind the whole workflow-task dispatch. Catch it and flatten it into
            // a retryable typed HandlerPanic Err. It then flows through the
            // existing Err branch (LocalActivityFailed retry path), and honours the
            // retry policy exactly like `Err(String)`.
            // Issue #782 (PR #1012): contain a panic during future *construction*
            // too. A hand-written local-activity handler may do synchronous work
            // before it returns its boxed future. That work would escape the
            // poll-time `catch_unwind` below. A construction panic and a poll panic
            // both converge on the same retryable typed HandlerPanic Err. Each
            // emits `record_activity_panic` exactly once per panicking attempt.
            let result = match crate::error::catch_construct(|| {
                crate::interceptor::dispatch_with_interceptors(
                    interceptors,
                    &invocation,
                    &ctx,
                    run.input.clone(),
                    |input| (handler)(&ctx, input),
                )
            }) {
                Err(message) => {
                    registry
                        .telemetry()
                        .metrics
                        .record_activity_panic(&run.name, queue_name);
                    Err(handler_panic_activity_envelope(message))
                }
                Ok(fut) => {
                    use futures::FutureExt as _;
                    // Issue #2251: the handler is user code. It runs in a decision
                    // scope of its own that pins nothing, so its own writes are
                    // foreign writes and take no owner row.
                    let caught = tokio::time::timeout(
                        per_attempt_timeout,
                        crate::decision_owner::scope_decision(
                            std::panic::AssertUnwindSafe(fut).catch_unwind(),
                        ),
                    )
                    .await;
                    match caught {
                        Ok(Ok(inner)) => inner,
                        Ok(Err(panic_payload)) => {
                            registry
                                .telemetry()
                                .metrics
                                .record_activity_panic(&run.name, queue_name);
                            Err(handler_panic_activity_envelope(
                                crate::error::panic_message(panic_payload),
                            ))
                        }
                        Err(_elapsed) => Err(format!(
                            "local activity '{}' timed out after {:?}",
                            run.name, per_attempt_timeout
                        )),
                    }
                }
            };

            // A result nested past the depth cap takes the `Err` branch below (issue
            // #2225). The typed failure is non-retryable, so the activity ends on
            // this attempt, as it does for a regular activity.

            // A result nested past the depth cap takes the `Err` branch below
            // (issue #2225). The typed failure is non-retryable, so the
            // activity ends on this attempt, as it does for a regular activity.
            let result = crate::payload_depth::refuse_deep_result(&run.name, result);
            // Only a success writes ledger rows. A failed attempt drops them.
            if result.is_ok() {
                (result, ctx.take_llm_calls(), ctx.take_staged_writes())
            } else {
                (result, Vec::new(), None)
            }
        };
        let kept_attempt =
            |result: Result<serde_json::Value, String>,
             llm_calls: Vec<crate::llm_ledger::LlmCall>,
             staged_writes: Option<crate::write_ledger::StagedWrites>| {
                KeptLocalAttempt {
                    activity_name: run.name.clone(),
                    result,
                    llm_calls,
                    staged_writes,
                }
            };
        let attempt_key = (exec_id, run.activity_id, attempt);

        match crate::payload_depth::refuse_deep_result(&run.name, result) {
            Ok(output) => {
                let completed_event = WorkflowEvent::LocalActivityCompleted {
                    activity_id: run.activity_id,
                    output,
                };
                // The success append retires this frontier, so it carries the
                // capability-miss reset in its own transaction (issue #804).
                let appended = append_frontier_resolution(
                    conn,
                    exec_id,
                    std::slice::from_ref(&completed_event),
                    *next_event_id,
                    frontier,
                    registry.payload_codecs(),
                    Some(CompletionLedgers {
                        activity_name: run.name.as_str(),
                        llm_calls: llm_calls.as_slice(),
                        staged_writes: staged_writes.as_ref(),
                    }),
                    metrics,
                )
                .await;
                let tail = match appended {
                    Ok(tail) => tail,
                    Err(e) => {
                        if let WorkflowEvent::LocalActivityCompleted { output, .. } =
                            completed_event
                        {
                            let kept = kept_attempt(Ok(output), llm_calls, staged_writes);
                            keep_uncommitted(conn, registry, attempt_key, kept).await;
                        }
                        return Err(e);
                    }
                };
                forget_kept(conn, was_kept, attempt_key).await;
                *next_event_id = start_past(*next_event_id, &tail)? + 1;
                let paused = ends_paused(&tail);
                all_new_events.extend(tail);
                all_new_events.push(completed_event);
                if let Some(breach) =
                    local_activity_history_cap_reached(*next_event_id, history_event_hard_cap)
                {
                    return Ok(LocalActivityInlineOutcome::HistoryCapReached {
                        events: all_new_events,
                        breach,
                    });
                }
                return Ok(inline_end(all_new_events, paused));
            }
            Err(error) => {
                // Per issue #227: honour `ActivityFailure::non_retryable`
                // (and `RetryPolicy::non_retryable_errors`) for local
                // activities too. Without this check, a fail-fast local
                // activity would still retry up to `max_attempts`, defeating
                // the typed-failure guarantee documented in the README.
                let typed = parse_typed_payload(&error);
                let payload_non_retryable = typed.as_ref().is_some_and(|f| f.non_retryable);
                let typed_error_type = typed.as_ref().map(|f| f.error_type.as_str());
                let policy_non_retryable = run
                    .retry_policy
                    .as_ref()
                    .is_some_and(|p| p.is_non_retryable(typed_error_type, &error));
                let terminal_attempt =
                    attempt == max_attempts || payload_non_retryable || policy_non_retryable;

                // Persist the human-readable message in history events. For
                // typed `ActivityFailure` payloads we extract `.message` so
                // operators and the workflow's `HarvestError::ActivityFailed`
                // surface see "amount must be positive" rather than the
                // internal `{"harvest_activity_failure_v1":{...}}` envelope.
                // Mirrors what `finalize_activity_failure` does for regular
                // activities. (Local-activity events do not yet carry the
                // typed fields — see #227 follow-up for symmetry parity.)
                let stored_error = typed
                    .as_ref()
                    .map_or_else(|| error.clone(), |f| f.message.clone());
                // Issue #744 (PR #1140): honor an ActivityFailure::retry_after
                // hint for local activities too, clamped to the configured
                // ceiling. The backoff of the registered RetryPolicy alone would
                // silently ignore a downstream-supplied delay hint. The event
                // keeps the resolved delay, so a resumed cycle waits the same.
                let retry_delay = if terminal_attempt {
                    None
                } else {
                    let policy_delay = local_policy_delay(
                        run.retry_policy.as_ref(),
                        exec_id,
                        run.activity_id,
                        attempt,
                    );
                    local_retry_delay(policy_delay, typed.as_ref(), registry.retry_after_ceiling)
                };
                let failed_event = WorkflowEvent::LocalActivityFailed {
                    activity_id: run.activity_id,
                    error: stored_error.clone(),
                    attempt,
                    retry_delay_ms: retry_delay.filter(|d| !d.is_zero()).map(delay_millis),
                };

                if terminal_attempt {
                    let current_count = u64::try_from(*next_event_id).unwrap_or(u64::MAX);
                    let final_pair_cap =
                        history_event_hard_cap.filter(|cap| current_count.saturating_add(2) > *cap);
                    if let Some(cap) = final_pair_cap {
                        let tail = append_attempt_events(
                            conn,
                            exec_id,
                            std::slice::from_ref(&failed_event),
                            *next_event_id,
                            registry.payload_codecs(),
                            metrics,
                        )
                        .await;
                        let tail = match tail {
                            Ok(tail) => tail,
                            Err(e) => {
                                let kept = kept_attempt(Err(error.clone()), Vec::new(), None);
                                keep_uncommitted(conn, registry, attempt_key, kept).await;
                                return Err(e);
                            }
                        };
                        forget_kept(conn, was_kept, attempt_key).await;
                        *next_event_id = start_past(*next_event_id, &tail)? + 1;
                        all_new_events.extend(tail);
                        all_new_events.push(failed_event);
                        let count = u64::try_from(*next_event_id).unwrap_or(u64::MAX);
                        return Ok(LocalActivityInlineOutcome::HistoryCapReached {
                            events: all_new_events,
                            breach: HistoryCapBreach::Events { count, cap },
                        });
                    }

                    // Final attempt: append LocalActivityFailed and
                    // LocalActivityExhausted atomically. A crash between the
                    // two then cannot leave history without the terminal
                    // marker, which would make the policy-invariant guarantee
                    // unsound.
                    let exhausted_event = WorkflowEvent::LocalActivityExhausted {
                        activity_id: run.activity_id,
                        error: stored_error.clone(),
                        attempt,
                    };
                    let terminal_pair = [failed_event, exhausted_event];
                    // Retry exhaustion retires this frontier just as decisively
                    // as success, so it too carries the capability-miss reset in
                    // its own transaction (issue #804).
                    let tail = append_frontier_resolution(
                        conn,
                        exec_id,
                        &terminal_pair,
                        *next_event_id,
                        frontier,
                        registry.payload_codecs(),
                        None,
                        metrics,
                    )
                    .await;
                    let tail = match tail {
                        Ok(tail) => tail,
                        Err(e) => {
                            let kept = kept_attempt(Err(error.clone()), Vec::new(), None);
                            keep_uncommitted(conn, registry, attempt_key, kept).await;
                            return Err(e);
                        }
                    };
                    forget_kept(conn, was_kept, attempt_key).await;
                    *next_event_id = start_past(*next_event_id, &tail)?
                        + i32::try_from(terminal_pair.len())
                            .map_err(|_| HarvestError::Config("event count overflow".into()))?;
                    let paused = ends_paused(&tail);
                    all_new_events.extend(tail);
                    all_new_events.extend(terminal_pair);
                    if let Some(breach) =
                        local_activity_history_cap_reached(*next_event_id, history_event_hard_cap)
                    {
                        return Ok(LocalActivityInlineOutcome::HistoryCapReached {
                            events: all_new_events,
                            breach,
                        });
                    }
                    // Must return here. `payload_non_retryable` or
                    // `policy_non_retryable` can set `terminal_attempt` early
                    // (i.e. `attempt < max_attempts`). Without the return, the
                    // `for` loop would run the side-effecting handler again on
                    // the next iteration, and defeat the fail-fast guarantee.
                    return Ok(inline_end(all_new_events, paused));
                }

                // Non-terminal attempt: record the failure, optionally sleep,
                // and loop to the next attempt.
                let tail = append_attempt_events(
                    conn,
                    exec_id,
                    std::slice::from_ref(&failed_event),
                    *next_event_id,
                    registry.payload_codecs(),
                    metrics,
                )
                .await;
                let tail = match tail {
                    Ok(tail) => tail,
                    Err(e) => {
                        let kept = kept_attempt(Err(error.clone()), Vec::new(), None);
                        keep_uncommitted(conn, registry, attempt_key, kept).await;
                        return Err(e);
                    }
                };
                forget_kept(conn, was_kept, attempt_key).await;
                *next_event_id = start_past(*next_event_id, &tail)? + 1;
                let paused = ends_paused(&tail);
                all_new_events.extend(tail);
                all_new_events.push(failed_event);
                // Capture error for previous_failure() on the next attempt.
                previous_failure = Some(stored_error.clone());
                if let Some(breach) =
                    local_activity_history_cap_reached(*next_event_id, history_event_hard_cap)
                {
                    return Ok(LocalActivityInlineOutcome::HistoryCapReached {
                        events: all_new_events,
                        breach,
                    });
                }
                // The retry waits for the resume. History records this
                // attempt, so the resumed cycle starts at the next one. That
                // cycle first waits the rest of the backoff of this attempt.
                if paused {
                    return Ok(LocalActivityInlineOutcome::Paused(all_new_events));
                }

                if let Some(delay) = retry_delay {
                    tokio::time::sleep(delay).await;
                }
                // A pause can also land in the backoff. No marker then comes
                // before the next attempt, so the run state decides before
                // the retry body starts. The park re-checks it under the row
                // lock.
                if owning_execution_is_paused(conn, exec_id).await? {
                    return Ok(LocalActivityInlineOutcome::Paused(all_new_events));
                }
            }
        }
    }

    Ok(LocalActivityInlineOutcome::Complete(all_new_events))
}

#[cfg(test)]
mod pause_marker_tests {
    use super::{ends_paused, foreign_only, start_past};
    use crate::event::WorkflowEvent;
    use crate::types::ActivityExecId;

    fn paused() -> WorkflowEvent {
        WorkflowEvent::WorkflowExecutionPaused {
            paused_at: jiff::Timestamp::UNIX_EPOCH,
            reason: None,
            actor: "oncall".to_string(),
        }
    }

    fn resumed() -> WorkflowEvent {
        WorkflowEvent::WorkflowExecutionResumed {
            resumed_at: jiff::Timestamp::UNIX_EPOCH,
            actor: "oncall".to_string(),
        }
    }

    #[test]
    fn an_attempt_goes_after_the_pause_markers() {
        let markers = foreign_only(vec![paused(), resumed(), paused()]);
        assert_eq!(
            markers
                .iter()
                .map(WorkflowEvent::type_name)
                .collect::<Vec<_>>(),
            [
                "WorkflowExecutionPaused",
                "WorkflowExecutionResumed",
                "WorkflowExecutionPaused"
            ]
        );
        assert_eq!(start_past(7, &markers).unwrap(), 10);
        assert_eq!(start_past(7, &[]).unwrap(), 7);
    }

    #[test]
    fn only_a_trailing_pause_stops_the_cycle() {
        assert!(ends_paused(&[paused()]));
        assert!(ends_paused(&[paused(), resumed(), paused()]));
        assert!(!ends_paused(&[paused(), resumed()]));
        assert!(!ends_paused(&[]));
    }

    #[test]
    fn another_event_keeps_the_conflict() {
        let other = WorkflowEvent::LocalActivityCompleted {
            activity_id: ActivityExecId::new(),
            output: serde_json::json!(1),
        };
        assert_eq!(
            foreign_only(vec![paused(), other])
                .iter()
                .map(WorkflowEvent::type_name)
                .collect::<Vec<_>>(),
            [] as [&str; 0]
        );
        assert!(start_past(i32::MAX, &[paused()]).is_err());
    }
}
