//! The persist of external activities and bookkeeping requeues.

use super::abandoned_dispatch::pre_suspension_events_from_commands;
use super::commands::{
    DetachedSpawnPersistence, ScheduledExternalActivityCommand, build_suspension_events,
};
use super::suspension::park_until;
use super::timer_lifecycle::{apply_race_loser_cancellations, plan_timer_lifecycle};
use crate::context::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::types::ExecutionId;
use crate::{external_task, queue, store};
use diesel_async::{AsyncConnection, AsyncPgConnection};

/// Read the external task of `token` for the park decision.
///
/// The read takes no row lock. The caller holds the execution row `FOR
/// UPDATE` in its persist transaction. Each writer that changes the state of
/// an external task locks that execution row before it writes. So this read
/// sees each state change that committed before the lock. A later state
/// change waits until the persist transaction commits.
///
/// A completion locks the task row first, then the execution row. A task-row
/// lock here would wait while the caller holds the execution row. That closes
/// a cycle, and Postgres aborts one of the two transactions.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the query fails.
#[doc(hidden)]
pub async fn read_external_task_for_park(
    conn: &mut AsyncPgConnection,
    token: crate::types::ExternalActivityToken,
) -> HarvestResult<Option<crate::models::ExternalTask>> {
    external_task::find_by_token(conn, token).await
}

/// Persist a decision cycle that parks on an external activity, then park the
/// workflow task.
///
/// A new token appends `ActivityAwaitingExternal` with the bookkeeping events
/// of the batch, and records the external task row. A token that is already
/// recorded appends only the bookkeeping events. It wakes the workflow when
/// the external task is no longer `PENDING`. Both paths wake the workflow
/// again when a wake landed on the claimed row before the park.
///
/// # Errors
///
/// Returns the error of the decision fence, and any append, codec or
/// database error. Nothing commits on an error.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn persist_scheduled_external_activity(
    conn: &mut AsyncPgConnection,
    detached_spawns: DetachedSpawnPersistence<'_>,
    exec_id: ExecutionId,
    next_event_id: i32,
    task_id: uuid::Uuid,
    commands: &[WorkflowCommand],
    scheduled: &ScheduledExternalActivityCommand,
    sticky: Option<queue::StickyHint<'_>>,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    // If the token is already registered, a prior run already appended the
    // awaiting event. A workflow woken by a signal while it still waits for
    // external completion re-emits ScheduleExternalActivity.
    // The management API appends the terminal event and then calls
    // wake_workflow_task. The workflow task is still RUNNING at that point, so
    // that wake is a no-op. This path reads the task state under the execution
    // row lock, so it sees each completion that committed first. It re-wakes
    // the workflow itself if the task is already terminal. That prevents an
    // indefinite park while terminal history is present. A completion that
    // commits later finds the task parked, and its own wake moves it.
    if let Some(existing) = read_external_task_for_park(conn, scheduled.token).await? {
        let registry = detached_spawns.registry;
        let deferred = Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;

            // Recompute the event offset inside the transaction. External
            // completion may have appended a terminal event between replay
            // start (when next_event_id was sampled) and here.
            // append_single_event serialises each append against concurrent
            // writers through the per-execution FOR UPDATE that it takes.
            //
            // Cancellable/renewable timer bookkeeping (issue #768): resolve the
            // ArmTimer/CancelTimer row mutations first. Then interleave their
            // TimerStarted/TimerCancelled events at their command positions in the
            // marker batch. An awaited timer gives a deadline. The park keeps it,
            // so the timer wakes the run.
            let (mut timer_events, armed_fires_at) =
                plan_timer_lifecycle(conn, exec_id, commands).await?;
            let marker_events = pre_suspension_events_from_commands(commands, &mut timer_events);
            for event in marker_events {
                // Issue #1243: a marker/side-effect/detached-child-spawn
                // event here can carry `details`/`value`/`input`.
                store::append_single_event_with_codecs(conn, exec_id, event, codecs).await?;
            }
            detached_spawns.persist(conn, commands).await?;

            let mut race_next_event_id = store::load_history_with_codecs(conn, exec_id, codecs)
                .await?
                .next_event_id;
            let (deferred, _race_loser_events) = apply_race_loser_cancellations(
                conn,
                exec_id,
                commands,
                &mut race_next_event_id,
                registry,
            )
            .await?;

            // Park first to clear worker ownership; wake_workflow_task only
            // ever moves parked rows.
            //
            // `had_wake_requested` closes a residual race that the state check
            // below cannot cover. That check reads one token only. A wake for
            // another reason can land on the claimed row before the atomic
            // UPDATE of this park. Examples are a signal, an admitted update, or
            // the end of another external task of this run. Without the flag,
            // that wake would drop silently.
            let had_wake_requested = park_until(conn, task_id, sticky, armed_fires_at).await?;
            if had_wake_requested || existing.state != "PENDING" {
                // The task is still RUNNING (owned by this worker), so a
                // wake fired while it was terminal-ineligible would have been
                // a no-op. Wake now so the next available worker picks up the
                // terminal event.
                queue::wake_workflow_task(conn, exec_id).await?;
            }
            Ok(deferred)
        }))
        .await?;
        for start in deferred {
            start.spawn();
        }
        return Ok(());
    }

    // `had_wake_requested` closes a race that no other check in this
    // new-token branch covers (PR #901). A signal or admitted update
    // can land while this transaction still records the external task,
    // before the atomic UPDATE of this park. Without the flag, the wake is
    // only captured as `wake_requested = TRUE` on the still-claimed row. It
    // is then discarded, and this branch has no later recheck. The
    // existing-token branch above differs: it also checks the state of the
    // external task, which it reads under the execution row lock.
    let registry = detached_spawns.registry;
    let (deferred, had_wake_requested) =
        Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            // Cancellable/renewable timer bookkeeping (issue #768): resolve the
            // ArmTimer/CancelTimer row mutations first. Then build the event list in
            // command emission order. So the ActivityAwaitingExternal event of
            // ScheduleExternalActivity, the markers, the detached-spawn events and the
            // interleaved TimerStarted/TimerCancelled all land at their actual command
            // positions. An awaited timer gives a deadline. The park keeps it, so the
            // timer wakes the run.
            let (mut timer_events, armed_fires_at) =
                plan_timer_lifecycle(conn, exec_id, commands).await?;
            let mut awaiting_event = Some(WorkflowEvent::ActivityAwaitingExternal {
                activity_id: scheduled.activity_id,
                token: scheduled.token,
                name: scheduled.name.clone(),
                input: scheduled.input.clone(),
                queue: scheduled.queue.clone(),
                schedule_to_close_secs: scheduled.schedule_to_close_secs,
            });
            let events = build_suspension_events(commands, &mut timer_events, |cmd| {
                if matches!(cmd, WorkflowCommand::ScheduleExternalActivity { .. }) {
                    awaiting_event.take()
                } else {
                    None
                }
            });
            let events_len = i32::try_from(events.len()).unwrap_or(i32::MAX);
            store::append_events_with_codecs(conn, exec_id, &events, next_event_id, codecs).await?;
            detached_spawns.persist(conn, commands).await?;
            external_task::record_external_task(
                conn,
                exec_id,
                scheduled.token,
                scheduled.activity_id,
                &scheduled.name,
                &scheduled.queue,
                scheduled.schedule_to_close_secs,
            )
            .await?;
            let mut race_next_event_id = next_event_id.saturating_add(events_len);
            let (deferred, _race_loser_events) = apply_race_loser_cancellations(
                conn,
                exec_id,
                commands,
                &mut race_next_event_id,
                registry,
            )
            .await?;
            let had_wake_requested = park_until(conn, task_id, sticky, armed_fires_at).await?;
            Ok((deferred, had_wake_requested))
        }))
        .await?;
    for start in deferred {
        start.spawn();
    }

    if had_wake_requested {
        queue::wake_workflow_task(conn, exec_id).await?;
    }
    Ok(())
}

/// Persist the bookkeeping events of a batch with no wait command, then park
/// the workflow task.
///
/// A batch that armed a durable timer reschedules the task to that deadline.
/// Any other batch, or a wake that landed before the park, wakes the
/// workflow at once.
///
/// # Errors
///
/// Returns the error of the decision fence, and any append, codec or
/// database error. Nothing commits on an error.
// Issue #1243: the codec registry pushed this one past the pedantic
// limit. A struct for the existing parameters is a wider refactor than
// routing codecs warrants. Many sibling persist functions carry the same
// allow.
#[allow(clippy::too_many_arguments)]
pub(super) async fn persist_bookkeeping_and_requeue_workflow(
    conn: &mut AsyncPgConnection,
    detached_spawns: DetachedSpawnPersistence<'_>,
    task_id: uuid::Uuid,
    exec_id: ExecutionId,
    next_event_id: i32,
    commands: &[WorkflowCommand],
    sticky: Option<queue::StickyHint<'_>>,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    let registry = detached_spawns.registry;

    let deferred = Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(conn).await?;
        // Cancellable/renewable timer bookkeeping (issue #768): resolve
        // the ArmTimer/CancelTimer row mutations first. Then interleave
        // their TimerStarted/TimerCancelled events into the suspension
        // batch at their command-emission positions. When this
        // bookkeeping-only batch armed a durable timer, `armed_fires_at`
        // carries that deadline, so the parked task can be rescheduled to
        // it. This is the one path (`await_fire`) that reschedules to the
        // armed deadline.
        let (mut timer_events, armed_fires_at) =
            plan_timer_lifecycle(conn, exec_id, commands).await?;
        let events = pre_suspension_events_from_commands(commands, &mut timer_events);
        let events_len = i32::try_from(events.len()).unwrap_or(i32::MAX);
        if !events.is_empty() {
            store::append_events_with_codecs(conn, exec_id, &events, next_event_id, codecs).await?;
        }
        detached_spawns.persist(conn, commands).await?;
        let mut race_next_event_id = next_event_id.saturating_add(events_len);
        let (deferred, _race_loser_events) = apply_race_loser_cancellations(
            conn,
            exec_id,
            commands,
            &mut race_next_event_id,
            registry,
        )
        .await?;
        // Honour `had_wake_requested` (the PR #901 dropped-wake class).
        // A wake can race this park: a signal, admitted update or child
        // completion that lands while the row is still claimed. That is the
        // sliding-window "reset the timer on each event" path.
        // `park_workflow_task` captures such a wake as `wake_requested = TRUE`
        // and reads and clears it. Discarding it would strand the workflow up
        // to a full timer duration. Waking now is safe: the armed timer
        // row is durable, so on re-run the workflow re-parks in
        // `await_fire`, re-arms idempotently, and reschedules to
        // `fires_at` again.
        let had_wake_requested = queue::park_workflow_task(conn, task_id, sticky).await?;
        if had_wake_requested {
            queue::wake_workflow_task(conn, exec_id).await?;
        } else if let Some(fires_at) = armed_fires_at {
            queue::reschedule_task(conn, task_id, fires_at).await?;
        } else {
            queue::wake_workflow_task(conn, exec_id).await?;
        }
        Ok(deferred)
    }))
    .await?;

    for start in deferred {
        start.spawn();
    }
    Ok(())
}
