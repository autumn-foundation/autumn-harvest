//! The ingest of due timers and signals, and requeues after conflicts.

use super::finalize::{fail_task_and_execution_with_history, preload_failure_history};
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::{HarvestTimer, TaskQueueItem};
use crate::types::{ExecutionId, TimerId};
use crate::{queue, signal, store};
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use std::time::Duration;

/// Chronologically interleave due timer fires and pending signals for a
/// single wake-up ingest.
///
/// Recorded history order is the replay contract (issue #476). A signal
/// received **strictly before** a timer's deadline must be appended before that
/// timer's `TimerFired`. So a worker that claims the woken task late (after
/// `fires_at`) does not retroactively flip a signal-or-deadline race to the
/// timeout branch. A signal received at or after the deadline is appended after
/// the fire (ties go to the timer — the deadline was reached). Relative order
/// within each kind is preserved (`fires_at` for timers, `received_at` for
/// signals — the orders their loaders return).
pub(super) fn merge_wake_events(
    due_timers: Vec<(TimerId, jiff::Timestamp)>,
    pending_signals: Vec<(String, serde_json::Value, jiff::Timestamp)>,
) -> Vec<WorkflowEvent> {
    let mut events = Vec::with_capacity(due_timers.len() + pending_signals.len());
    let mut timers = due_timers.into_iter().peekable();
    let mut signals = pending_signals.into_iter().peekable();

    loop {
        let signal_first = match (timers.peek(), signals.peek()) {
            (Some((_, fires_at)), Some((_, _, received_at))) => received_at < fires_at,
            (Some(_), None) => false,
            (None, Some(_)) => true,
            (None, None) => break,
        };
        if signal_first {
            if let Some((signal_name, payload, _)) = signals.next() {
                events.push(WorkflowEvent::SignalReceived {
                    signal_name,
                    payload,
                });
            }
        } else if let Some((timer_id, _)) = timers.next() {
            events.push(WorkflowEvent::TimerFired { timer_id });
        }
    }

    events
}

/// Ingest due timer fires and pending signals for a woken workflow task in a
/// single atomic batch, appending events in chronological occurrence order
/// (see [`merge_wake_events`]).
///
/// Returns the fired timer IDs and delivered signal names. With no due timer
/// and no pending signal, it writes nothing and returns two empty lists.
///
/// # Errors
///
/// Returns an error when a read fails, a signal payload does not decode, the
/// owner fence fails, or a write fails. An append that loses an event-id race
/// returns an error for which [`HarvestError::is_event_id_unique_violation`]
/// is true.
#[doc(hidden)] // exposed for the #779 transient-conflict integration test; not a stable API
pub async fn ingest_due_timers_and_signals(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    next_event_id: i32,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(Vec<TimerId>, Vec<String>)> {
    let reads = send_wake_reads(conn, exec_id).await;
    ingest_wake_reads(conn, exec_id, next_event_id, reads, codecs).await
}

/// The replies of [`send_wake_reads`].
pub(super) struct WakeReads {
    due_timers: HarvestResult<Vec<HarvestTimer>>,
    pending_signals: HarvestResult<Vec<crate::models::HarvestSignal>>,
}

impl WakeReads {
    /// Both reads worked, and nothing is due.
    pub(super) const fn found_nothing(&self) -> bool {
        matches!(&self.due_timers, Ok(timers) if timers.is_empty())
            && matches!(&self.pending_signals, Ok(signals) if signals.is_empty())
    }
}

/// Read the due timers and the pending signals of a run in one pipeline.
///
/// The two reads are independent. The server runs them in this order, each
/// with its own snapshot.
///
/// A caller that also reads the history sends that read first. An ingest then
/// never pairs a due timer with an event id from after its `TimerFired`.
pub(super) async fn send_wake_reads(shared: &AsyncPgConnection, exec_id: ExecutionId) -> WakeReads {
    use crate::schema::harvest_timers::dsl;

    let due_timers = async {
        let mut shared = shared;
        dsl::harvest_timers
            .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
            .filter(dsl::fired.eq(false))
            // Use the database clock here so timer replay stays consistent with the
            // queue claim path, which also uses Postgres NOW().
            .filter(dsl::fires_at.le(crate::cached_stmt::pg_now()))
            .order((dsl::fires_at.asc(), dsl::timer_id.asc()))
            .select(HarvestTimer::as_select())
            .load(&mut shared)
            .await
            .map_err(crate::error::database_error)
    };
    let pending_signals = signal::load_pending_signals(shared, exec_id);
    let (due_timers, pending_signals) = futures::future::join(due_timers, pending_signals).await;
    WakeReads {
        due_timers,
        pending_signals,
    }
}

/// [`ingest_due_timers_and_signals`] for reads that are already in.
///
/// # Errors
///
/// Same as [`ingest_due_timers_and_signals`].
async fn ingest_wake_reads(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    next_event_id: i32,
    reads: WakeReads,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(Vec<TimerId>, Vec<String>)> {
    use crate::schema::harvest_timers::dsl;

    let due_timers = reads.due_timers?;
    let pending_signals = reads.pending_signals?;

    if due_timers.is_empty() && pending_signals.is_empty() {
        return Ok((vec![], vec![]));
    }

    let (timer_row_ids, timer_entries): (Vec<_>, Vec<_>) = due_timers
        .into_iter()
        .map(|timer| (timer.id, (TimerId::new(timer.timer_id), timer.fires_at)))
        .unzip();
    let fired_timer_ids: Vec<TimerId> = timer_entries.iter().map(|(id, _)| id.clone()).collect();

    // The payload column can hold an envelope (issue #1979). The
    // `SignalReceived` event gets the plaintext, which the event codec then
    // encodes once.
    let (signal_ids, signal_entries): (Vec<_>, Vec<_>) = pending_signals
        .into_iter()
        .map(|signal| {
            let payload = codecs.decode_column(&signal.payload)?;
            Ok((signal.id, (signal.signal_name, payload, signal.received_at)))
        })
        .collect::<HarvestResult<Vec<_>>>()?
        .into_iter()
        .unzip();
    let signal_names: Vec<String> = signal_entries
        .iter()
        .map(|(name, _, _)| name.clone())
        .collect();

    let events = merge_wake_events(timer_entries, signal_entries);

    Box::pin(conn.transaction::<(), HarvestError, _>(async |conn| {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(conn).await?;
        // Issue #2255: the rest is fenced, so the append fences nothing again.
        let fenced = crate::decision_owner::conn_id(conn);
        crate::decision_owner::fenced_scope(fenced, async {
            store::append_events_with_codecs(conn, exec_id, &events, next_event_id, codecs).await?;
            if !timer_row_ids.is_empty() {
                diesel::update(dsl::harvest_timers.filter(dsl::id.eq_any(&timer_row_ids)))
                    .set(dsl::fired.eq(true))
                    .cache_prepared()
                    .execute(conn)
                    .await
                    .map_err(crate::error::database_error)?;
            }
            if !signal_ids.is_empty() {
                signal::mark_signals_consumed(conn, &signal_ids).await?;
            }
            Ok(())
        })
        .await
    }))
    .await?;

    Ok((fired_timer_ids, signal_names))
}

/// Re-drive the claimed parent workflow task after a transient wake-event-ingest
/// event-id conflict (issue #779), instead of terminally failing the run.
///
/// The task is currently claimed by this worker (`state = 'RUNNING'`,
/// `worker_id` set). First
/// [`park`](queue::park_workflow_task_preserving_capability_misses) it to
/// release the claim. The issue #804 capability-miss accounting is preserved,
/// because this path runs *before* the handler lookup and proves nothing about
/// this worker's capability. Then [`wake`](queue::wake_workflow_task) it to
/// re-pend the row to `PENDING` with an immediate `scheduled_at` and a
/// `pg_notify`, so an idle poller re-claims it promptly. This is the exact
/// pause(park)/resume(wake) mechanism used elsewhere. No event is appended, no
/// state is changed, no retry attempt is consumed.
///
/// `park`'s `wake_requested` return value is intentionally discarded. The wake
/// always follows immediately on the same connection. So a wake that raced in
/// during the claim is subsumed by this wake.
async fn requeue_parent_on_transient_ingest_conflict(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    sticky_timeout: Duration,
    exec_id: ExecutionId,
) -> HarvestResult<()> {
    let sticky = if sticky_timeout.is_zero() {
        None
    } else {
        Some(queue::StickyHint::new(worker_id, sticky_timeout))
    };
    // The shared park SQL zeroes `capability_misses` (issue #804). That is
    // correct for every OTHER caller, because each is reached after the handler
    // lookup in `process_workflow_task` succeeded. This one is not. The
    // wake-event ingest runs before that lookup, so a worker with no handler
    // for the type reaches it too. If it zeroed the counter, it would restart
    // the consecutive-miss budget on a path that proves nothing about
    // capability. That weakens the escalation bound. Park with the accounting
    // preserved in the same statement. This runs in autocommit, so zeroing and
    // restoring it afterwards would leave a window. A peer could claim the
    // parked row and record (or legitimately clear) a miss in between.
    let _ = queue::park_workflow_task_preserving_capability_misses(conn, task.id, sticky).await?;
    queue::wake_workflow_task(conn, exec_id).await?;
    Ok(())
}

/// Re-drive a workflow task after an event-id conflict in an append made
/// after the handler lookup (issue #1787).
///
/// The lookup succeeded, so this worker can run the task. The park clears the
/// capability-miss evidence, as every other post-lookup park does (issue
/// #804). Stale evidence could otherwise end the redelivery budget early.
///
/// The park is fenced on this handler's claim. A handler that outlived its
/// task timeout can hit the conflict after a peer took the row. A lost claim
/// is a no-op, so the peer keeps its ownership.
///
/// # Errors
///
/// Returns a database error when the claim lock, the park or the wake fails.
#[doc(hidden)] // exposed for its integration test; not a stable API
pub async fn requeue_workflow_task_after_event_id_conflict(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    sticky_timeout: Duration,
    exec_id: ExecutionId,
) -> HarvestResult<()> {
    let claim = queue::TaskClaim::new(task.id, worker_id, task.attempt);
    let sticky = if sticky_timeout.is_zero() {
        None
    } else {
        Some(queue::StickyHint::new(worker_id, sticky_timeout))
    };
    Box::pin(conn.transaction::<(), HarvestError, _>(async |conn| {
        if let queue::ClaimLock::Lost { .. } = queue::lock_claim_for_update(conn, &claim).await? {
            tracing::debug!(
                task_id = %task.id,
                worker_id = %worker_id,
                attempt = task.attempt,
                "event-id conflict re-drive skipped: a peer holds the claim"
            );
            return Ok(());
        }
        let _ = queue::park_workflow_task(conn, task.id, sticky).await?;
        queue::wake_workflow_task(conn, exec_id).await?;
        Ok(())
    }))
    .await
}

/// Run the wake-event ingest ([`ingest_due_timers_and_signals`]) for this cycle
/// (issue #779).
///
/// A transient `(workflow_exec_id, event_id)` UNIQUE conflict becomes a
/// re-drive of the parent workflow task rather than a terminal failure.
///
/// Returns:
/// - `Ok(Some((timers_fired, signals_delivered)))` — the ingest succeeded (or
///   was a no-op); proceed with this cycle.
/// - `Ok(None)` — a transient event-id conflict was detected. The parent task
///   has been re-pended for immediate re-claim, and the caller must abandon
///   this cycle without failing the run.
/// - `Err(_)` — a genuine (non-conflict) error, or a failed re-drive. The
///   caller fails the execution.
///
/// The classification is scoped to the ingest boundary and is precise: only a
/// UNIQUE violation on the `harvest_events (workflow_exec_id, event_id)`
/// constraint is treated as transient (see
/// [`HarvestError::is_event_id_unique_violation`]). A successful ingest and any
/// genuine error are unaffected.
///
/// The retry is provably convergent. The winner's event is already committed,
/// so the re-driven task's fresh history load advances `next_event_id` past it.
/// An already-`fired` timer is excluded from the next ingest. So the same
/// conflict cannot recur, and there is no hot loop although the re-pend
/// schedules the task for immediate re-claim.
#[doc(hidden)] // exposed for the #779 transient-conflict integration test; not a stable API
pub async fn ingest_wake_events_or_requeue(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    sticky_timeout: Duration,
    exec_id: ExecutionId,
    next_event_id: i32,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<(Vec<TimerId>, Vec<String>)>> {
    let reads = send_wake_reads(conn, exec_id).await;
    ingest_wake_reads_or_requeue(
        conn,
        task,
        worker_id,
        sticky_timeout,
        exec_id,
        next_event_id,
        reads,
        codecs,
    )
    .await
}

/// [`ingest_wake_events_or_requeue`] for reads that are already in.
///
/// # Errors
///
/// Same as [`ingest_wake_events_or_requeue`].
#[allow(clippy::too_many_arguments)]
pub(super) async fn ingest_wake_reads_or_requeue(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    sticky_timeout: Duration,
    exec_id: ExecutionId,
    next_event_id: i32,
    reads: WakeReads,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<(Vec<TimerId>, Vec<String>)>> {
    match ingest_wake_reads(conn, exec_id, next_event_id, reads, codecs).await {
        Ok(pair) => Ok(Some(pair)),
        Err(e) if e.is_event_id_unique_violation() => {
            requeue_parent_on_transient_ingest_conflict(
                conn,
                task,
                worker_id,
                sticky_timeout,
                exec_id,
            )
            .await?;
            tracing::warn!(
                task_id = %task.id,
                workflow_exec_id = %exec_id,
                "harvest: transient event-id conflict during wake-event ingest \
                 (a concurrent append committed the same event_id first); \
                 re-driving the parent workflow task instead of failing the run \
                 (issue #779)"
            );
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// Fails the task row `task_id` with `error`, with no claim check.
///
/// # Errors
///
/// Returns the error of [`queue::fail_task`]: `NotFound` when the row is not
/// `PENDING` or `RUNNING`, and a database error when the update fails.
pub(super) async fn fail_task_only(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    error: &str,
) -> HarvestResult<()> {
    queue::fail_task(conn, task_id, error).await
}

/// Fails `task` and its execution with `error`, under the claim of `worker_id`.
///
/// It loads the history first, so the failure can append its event. When that
/// load fails, it updates the rows without an event. See
/// [`fail_task_and_execution_with_history`].
///
/// # Errors
///
/// Returns the error of [`fail_task_and_execution_with_history`], such as a
/// failed owner fence, an ambiguous claim or a database error.
pub(super) async fn fail_task_and_execution(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    error: &str,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    let preloaded = preload_failure_history(conn, task).await;
    fail_task_and_execution_with_history(conn, task, worker_id, error, preloaded, codecs).await
}
