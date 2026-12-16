//! Parks for signal waits, mutex waits and activity waits.

use super::abandoned_dispatch::pre_suspension_events_from_commands;
use super::activity_start::any_activity_wait_already_resolved;
use super::commands::{DetachedSpawnPersistence, ScheduledActivityCommand};
use super::timer_lifecycle::{apply_race_loser_cancellations, plan_timer_lifecycle};
use crate::cached_stmt::CachePreparedDsl as _;
use crate::context::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::WorkflowExecution;
use crate::schema::harvest_workflow_executions;
use crate::types::{ActivityExecId, ExecutionId};
use crate::{queue, signal, store};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl, SelectableHelper};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};

/// Persist a decision that waits for a signal or an external op, and park
/// the workflow task.
///
/// One transaction appends the bookkeeping events, writes the timer and
/// detached-spawn changes, cancels race losers and parks the row. After the
/// commit, it starts the deferred child runs. It then self-wakes when a wake
/// raced the park, a signal is already pending, or an awaited external op
/// already has its terminal.
///
/// # Errors
///
/// Returns an owner-fence error when this process no longer owns the
/// decision, and a database or codec error when a read or write fails.
// Issue #1243: the codec registry parameter takes this function past the
// pedantic argument limit. A parameter struct is a wider refactor than
// routing codecs warrants.
#[allow(clippy::too_many_arguments)]
pub(super) async fn persist_signal_wait_park(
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
    // Park the workflow task (state=RUNNING, worker cleared) so it is not
    // confused with a timer-waiting task (state=PENDING).
    // `wake_workflow_task` targets only RUNNING/parked rows. So it can
    // reliably distinguish signal waits from timer waits, and does not
    // prematurely fire a pending timer when a signal is delivered.
    //
    // `had_wake_requested` closes a race that the post-park checks below
    // cannot cover (PR #901). Those checks re-load pending signals and
    // external signal/cancel terminals. An *update* admitted via
    // `execute_update_in_process` has no equivalent post-park re-check. That
    // function appends `UpdateAdmitted` and calls `wake_workflow_task` as two
    // separate, non-transactional steps, with no lock shared with this park. A
    // wake that lands between this transaction's park and its commit is
    // captured only as `wake_requested = TRUE`. Without this flag it would be
    // silently discarded here.
    let (deferred, had_wake_requested) =
        Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            // Cancellable/renewable timer bookkeeping (issue #768). Resolve
            // the ArmTimer/CancelTimer row mutations FIRST. Then interleave
            // their TimerStarted/TimerCancelled events into the suspension
            // batch at their command-emission positions. Armed timers are
            // observed on the next wake, so the returned deadline is unused
            // here.
            let (mut timer_events, _min_fires_at) =
                plan_timer_lifecycle(conn, exec_id, commands).await?;
            let marker_events = pre_suspension_events_from_commands(commands, &mut timer_events);
            let events_len = i32::try_from(marker_events.len()).unwrap_or(i32::MAX);
            store::append_events_with_codecs(conn, exec_id, &marker_events, next_event_id, codecs)
                .await?;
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
            let had_wake_requested = queue::park_workflow_task(conn, task_id, sticky).await?;
            Ok((deferred, had_wake_requested))
        }))
        .await?;
    for start in deferred {
        start.spawn();
    }

    if had_wake_requested {
        queue::wake_workflow_task(conn, exec_id).await?;
        return Ok(());
    }

    // A signal may have arrived while this task was actively running (before the
    // park above). `send_signal` then called `wake_workflow_task` but found no
    // parked task to wake. Re-check now that the task is parked, and self-wake
    // if any unconsumed signals are waiting.
    //
    // Safety: if a new signal arrives *after* this check returns empty, its
    // `send_signal` caller calls `wake_workflow_task` and finds this
    // RUNNING/parked task. So the wake is guaranteed regardless of timing.
    let pending = signal::load_pending_signals(conn, exec_id).await?;
    if !pending.is_empty() {
        queue::wake_workflow_task(conn, exec_id).await?;
        return Ok(());
    }

    // The outbox may have resolved an external signal/cancel wait in the gap
    // between the `*Requested` event committing and this park committing. It
    // appends External{Signal,Cancel}Delivered/Failed on another connection.
    // `wake_workflow_task` is a no-op when it fires before the task is parked.
    // So a cross-shard / NotFound caller could otherwise stay parked until an
    // unrelated wake. Re-check now that the task is parked. If any in-flight
    // external request this wait depends on already has a terminal in history,
    // self-wake so the workflow re-runs and observes it (issue #492).
    let waited_signal_ids: Vec<crate::types::ExternalSignalId> = commands
        .iter()
        .filter_map(|c| match c {
            WorkflowCommand::SignalExternalWorkflow { signal_id, .. } => Some(*signal_id),
            _ => None,
        })
        .collect();
    let waited_cancel_ids: Vec<crate::types::ExternalCancelId> = commands
        .iter()
        .filter_map(|c| match c {
            WorkflowCommand::RequestCancelExternalWorkflow { cancel_id, .. } => Some(*cancel_id),
            _ => None,
        })
        .collect();
    let waited_await_ids: Vec<crate::types::ExternalAwaitId> = commands
        .iter()
        .filter_map(|c| match c {
            WorkflowCommand::AwaitExternalWorkflow { await_id, .. } => Some(*await_id),
            _ => None,
        })
        .collect();

    if !waited_signal_ids.is_empty()
        || !waited_cancel_ids.is_empty()
        || !waited_await_ids.is_empty()
    {
        let history = store::load_history_with_codecs(conn, exec_id, codecs).await?;
        let resolved = history.events.iter().any(|ev| match ev {
            WorkflowEvent::ExternalSignalDelivered { signal_id }
            | WorkflowEvent::ExternalSignalFailed { signal_id, .. } => {
                waited_signal_ids.contains(signal_id)
            }
            WorkflowEvent::ExternalCancelDelivered { cancel_id }
            | WorkflowEvent::ExternalCancelFailed { cancel_id, .. } => {
                waited_cancel_ids.contains(cancel_id)
            }
            WorkflowEvent::ExternalAwaitResolved { await_id, .. }
            | WorkflowEvent::ExternalAwaitFailed { await_id, .. } => {
                waited_await_ids.contains(await_id)
            }
            _ => false,
        });
        if resolved {
            queue::wake_workflow_task(conn, exec_id).await?;
        }
    }
    Ok(())
}

/// Resolve every `ReleaseMutex` command in a suspension batch (issue #691).
///
/// Each `ReleaseMutex` is dispatched to the fenced `mutex::release_lock`. It
/// deletes the lock row (matched on `holder_exec_id` + `lock_seq`), removes the
/// holder's waiter row, and wakes the key's new head-of-line inline. One
/// transaction wraps them all, so each release's `pg_advisory_xact_lock` is
/// held across its own delete + head-wake statements. In autocommit mode an
/// advisory-xact lock releases after the first statement, which defeats
/// serialization. Keys are sorted so concurrent release batches take per-key
/// advisory locks in a consistent order (no cross-key ABBA).
///
/// Idempotent by construction: the fence makes a re-run of an already-released
/// lock a 0-row no-op. So both the `handle_suspended_workflow` top-level sweep
/// and an inline arm may call this. Emits the
/// `harvest.mutex.held_duration` metric per actually-released lock.
pub(super) async fn process_mutex_releases_from_commands(
    conn: &mut AsyncPgConnection,
    commands: &[WorkflowCommand],
    holder_exec_id: ExecutionId,
    metrics: &dyn crate::telemetry::MetricsRecorder,
    workflow_name: &str,
) -> HarvestResult<()> {
    let mut releases: Vec<(String, i64)> = commands
        .iter()
        .filter_map(|c| match c {
            WorkflowCommand::ReleaseMutex { key, lock_seq } => Some((key.clone(), *lock_seq)),
            _ => None,
        })
        .collect();
    if releases.is_empty() {
        return Ok(());
    }
    releases.sort_by(|a, b| a.0.cmp(&b.0));
    let metrics_enabled = metrics.is_enabled();

    // `release_lock` wakes the freed key's new head of line, which raises a
    // dispatch hint (issue #1429). A hint published before the COMMIT below
    // names a row no reader outside this transaction can see yet. The
    // buffering scope holds it until the commit, matching every other
    // transaction owner that calls `wake_workflow_task`.
    //
    // This call runs inside the worker's own outer `buffered` scope around
    // the whole task body. So `buffered_settled` is a documented no-op
    // passthrough here (issue #1429). A rolled-back release
    // transaction would otherwise leave its wake hint in the outer buffer,
    // for `dispatch_task` to publish unconditionally regardless. Use
    // `buffered_checkpoint` instead, matching the fix already applied to
    // `ctx.run_transactional`'s own transactional-activity wake.
    let held_secs = crate::dispatch::buffered_checkpoint(Box::pin(
        conn.transaction::<Vec<f64>, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            let releases = releases.clone();
            let mut held = Vec::new();
            for (key, lock_seq) in releases {
                if let Some(acquired_at) =
                    crate::mutex::release_lock(conn, &key, holder_exec_id, lock_seq).await?
                    && metrics_enabled
                {
                    #[allow(clippy::cast_precision_loss)]
                    let secs = (crate::time::num_milliseconds(jiff::Timestamp::now() - acquired_at)
                        as f64)
                        / 1000.0;
                    held.push(secs.max(0.0));
                }
            }
            Ok(held)
        }),
    ))
    .await?;

    for secs in held_secs {
        metrics.record_mutex_held(workflow_name, secs);
    }
    Ok(())
}

/// Persist a durable mutex acquire (issue #691). Mirrors `persist_signal_wait_park`'s
/// txn + park + post-commit structure. The batch is a SOLO acquire: exactly one
/// `AcquireMutex` plus pure event-less bookkeeping (verified by
/// `should_handle_mutex_acquire`).
///
/// First resolves any `ReleaseMutex` commands in the batch, so a re-acquire of a
/// just-freed key enqueues in FIFO order and a contender is woken. Then attempts
/// an advisory-first `try_grant_or_enqueue`:
/// - `Granted` → append `MutexGranted`, park, and unconditionally self-wake so the
///   next cycle replays and `match_mutex_granted` resolves the grant inline.
/// - `Enqueued` → park capturing `had_wake_requested`; post-commit self-wake if a
///   racing releaser's wake was captured OR the caller is now grantable-head.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when `commands` holds no `AcquireMutex`.
/// Returns an owner-fence error when this process no longer owns the
/// decision, and a database or codec error when a write fails.
#[allow(clippy::too_many_lines)]
// Issue #1243: the codec registry parameter takes this function past the
// pedantic argument limit. A parameter struct is a wider refactor than
// routing codecs warrants.
#[allow(clippy::too_many_arguments)]
pub(super) async fn persist_mutex_acquire_park(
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
    enum MutexParkOutcome {
        Granted {
            wait_secs: Option<f64>,
            depth: Option<u64>,
        },
        Enqueued {
            had_wake_requested: bool,
        },
    }

    let registry = detached_spawns.registry;
    let metrics = registry.telemetry().metrics.clone();
    let workflow_name = detached_spawns.parent_execution.workflow_name.clone();

    // Resolve any releases FIRST (own transaction; advisory-xact locks held
    // across each fenced release).
    process_mutex_releases_from_commands(conn, commands, exec_id, metrics.as_ref(), &workflow_name)
        .await?;

    // The single AcquireMutex key (should_handle_mutex_acquire guarantees exactly one).
    let key = commands
        .iter()
        .find_map(|c| match c {
            WorkflowCommand::AcquireMutex { key, .. } => Some(key.clone()),
            _ => None,
        })
        .ok_or_else(|| {
            HarvestError::Config(
                "persist_mutex_acquire_park called without an AcquireMutex command".to_string(),
            )
        })?;

    let ttl = crate::mutex::effective_mutex_lease_ttl();
    let metrics_enabled = metrics.is_enabled();

    let (deferred, park_outcome) = conn
        .transaction::<(
            Vec<crate::completion_trigger::DeferredTriggerStart>,
            MutexParkOutcome,
        ), HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            let key = key.clone();
            // Persist bookkeeping events (markers/side-effects/detached-spawn
            // + interleaved timer-lifecycle) in command order, mirroring the
            // signal-wait park.
            let (mut timer_events, _min_fires_at) =
                plan_timer_lifecycle(conn, exec_id, commands).await?;
            let marker_events = pre_suspension_events_from_commands(commands, &mut timer_events);
            let events_len = i32::try_from(marker_events.len()).unwrap_or(i32::MAX);
            store::append_events_with_codecs(conn, exec_id, &marker_events, next_event_id, codecs)
                .await?;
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

            let outcome = crate::mutex::try_grant_or_enqueue(conn, &key, exec_id, ttl).await?;
            let park_outcome = match outcome {
                crate::mutex::MutexGrantOutcome::Granted { lock_seq } => {
                    // Best-effort wait/contention metrics while the waiter
                    // row still exists (grant does not delete it).
                    let (wait_secs, depth) = if metrics_enabled {
                        match crate::mutex::waiter_wait_metrics(conn, &key, exec_id).await? {
                            Some((requested_at, count)) => {
                                #[allow(clippy::cast_precision_loss)]
                                let secs = (crate::time::num_milliseconds(
                                    jiff::Timestamp::now() - requested_at,
                                ) as f64)
                                    / 1000.0;
                                (Some(secs.max(0.0)), u64::try_from(count).ok())
                            }
                            None => (None, None),
                        }
                    } else {
                        (None, None)
                    };
                    // Append MutexGranted at the correct next_event_id
                    // (after the bookkeeping markers + any race-cancel events).
                    let granted_event = WorkflowEvent::MutexGranted {
                        key: key.clone(),
                        lock_seq,
                        acquired_at: jiff::Timestamp::now(),
                    };
                    store::append_single_event(conn, exec_id, granted_event).await?;
                    // Park so the next cycle replays and drives the grant
                    // inline (await inline-resolve pattern).
                    let _ = queue::park_workflow_task(conn, task_id, sticky).await?;
                    MutexParkOutcome::Granted { wait_secs, depth }
                }
                crate::mutex::MutexGrantOutcome::Enqueued => {
                    let had_wake_requested =
                        queue::park_workflow_task(conn, task_id, sticky).await?;
                    MutexParkOutcome::Enqueued { had_wake_requested }
                }
            };
            Ok((deferred, park_outcome))
        })
        .await?;

    for start in deferred {
        start.spawn();
    }

    match park_outcome {
        MutexParkOutcome::Granted { wait_secs, depth } => {
            if metrics_enabled {
                if let Some(secs) = wait_secs {
                    metrics.record_mutex_wait(&workflow_name, secs);
                }
                if let Some(d) = depth {
                    metrics.record_mutex_contention(&workflow_name, d);
                }
            }
            // Unconditional post-commit self-wake so the next cycle drives the
            // grant inline.
            queue::wake_workflow_task(conn, exec_id).await?;
        }
        MutexParkOutcome::Enqueued { had_wake_requested } => {
            // Mirror persist_signal_wait_park. A releaser/contender's wake that
            // raced the park sets wake_requested, which the park reads and
            // clears. Otherwise re-check "is the lock free and am I head-of-line
            // now?" and self-wake.
            if had_wake_requested || crate::mutex::is_grantable_head(conn, &key, exec_id).await? {
                queue::wake_workflow_task(conn, exec_id).await?;
            }
        }
    }
    Ok(())
}

/// Persist a decision that waits on activities that are already scheduled,
/// and park the workflow task.
///
/// The transaction locks the execution row, appends the bookkeeping events,
/// cancels race losers and parks the row. It wakes the workflow at once when
/// one of `activity_ids` already has a terminal event, or when a wake raced
/// the park.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution row is missing. Returns
/// an owner-fence error when this process no longer owns the decision, and a
/// database or codec error when a read or write fails.
pub(super) async fn persist_activity_wait_park(
    conn: &mut AsyncPgConnection,
    detached_spawns: DetachedSpawnPersistence<'_>,
    task_id: uuid::Uuid,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
    activity_ids: &[ActivityExecId],
    sticky: Option<queue::StickyHint<'_>>,
) -> HarvestResult<()> {
    let registry = detached_spawns.registry;

    let deferred = Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(conn).await?;
        harvest_workflow_executions::table
            .find(exec_id.as_uuid())
            .for_update()
            .select(WorkflowExecution::as_select())
            // A load by primary key has one plan. `first` adds this limit.
            .limit(1)
            .cache_prepared()
            .get_result(conn)
            .await
            .optional()
            .map_err(crate::error::database_error)?
            .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

        // Cancellable/renewable timer bookkeeping (issue #768). Resolve
        // the ArmTimer/CancelTimer row mutations FIRST. Then interleave
        // their TimerStarted/TimerCancelled events at their command
        // positions in the marker batch appended below. Armed timers are
        // observed on the next wake, so the deadline is unused here.
        let (mut timer_events, _min_fires_at) =
            plan_timer_lifecycle(conn, exec_id, commands).await?;
        let marker_events = pre_suspension_events_from_commands(commands, &mut timer_events);
        for event in marker_events {
            // Issue #1243: a marker/side-effect/detached-child-spawn event
            // here can carry `details`/`value`/`input`, all payload-bearing.
            store::append_single_event_with_codecs(conn, exec_id, event, registry.payload_codecs())
                .await?;
        }
        detached_spawns.persist(conn, commands).await?;

        let history =
            store::load_history_with_codecs(conn, exec_id, registry.payload_codecs()).await?;
        let has_terminal = any_activity_wait_already_resolved(&history.events, activity_ids);

        let mut next_event_id = history.next_event_id;
        let (deferred, _race_loser_events) =
            apply_race_loser_cancellations(conn, exec_id, commands, &mut next_event_id, registry)
                .await?;

        // `had_wake_requested` closes the residual race window that
        // `has_terminal` cannot cover (PR #901). An already-scheduled activity
        // can complete, and call `wake_workflow_task`, between the history
        // load above and this park's own atomic UPDATE. `wake_workflow_task`
        // no-ops against a still-claimed (`worker_id IS NOT NULL`) row. So
        // without the returned flag, that wake would be silently dropped.
        let had_wake_requested = queue::park_workflow_task(conn, task_id, sticky).await?;
        if has_terminal || had_wake_requested {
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

/// Immediately fail any freshly-enqueued session-member activity whose worker
/// session already left `ACTIVE` (issue #606).
///
/// The broken-session scanner only ever revisits `state = 'ACTIVE'` rows. A
/// task hard-pinned to an already-broken session would otherwise sit `PENDING`
/// against a dead or draining host forever, with no future recovery path. This
/// fails each such task with the same `ActivityFailed{SessionBroken}` shape
/// that `break_session_and_fail_members` uses for in-flight tasks. So the
/// workflow observes `SessionBroken` on its next decision cycle instead of
/// hanging.
///
/// `activity_task_ids` is positionally aligned with `scheduled_activities` (the
/// enqueue order). `next_event_id` is advanced past every appended event.
/// Returns `true` when at least one failure was synthesized — the caller must
/// then wake the workflow unconditionally, since nothing external will.
///
/// [`persist_scheduled_activities`] and the mixed-batch path both call it
/// (issue #950), so both enforce the identical guarantee.
///
/// The check skips each activity in `settled`. A fork record settled it, so
/// no host runs it (issue #2000). A drop release (issue #2193) of a broken
/// session fails its task row only, with no event, so it does not count.
///
/// # Errors
///
/// Returns a database or codec error when a read or write fails.
///
/// [`persist_scheduled_activities`]: super::activity_enqueue::persist_scheduled_activities
pub(super) async fn fail_activities_for_broken_sessions(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    scheduled_activities: &[ScheduledActivityCommand],
    activity_task_ids: &[uuid::Uuid],
    settled: &std::collections::HashSet<ActivityExecId>,
    next_event_id: &mut i32,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<bool> {
    use crate::schema::harvest_sessions::dsl as sess_dsl;

    let session_ids: std::collections::HashSet<uuid::Uuid> = scheduled_activities
        .iter()
        .filter_map(|s| s.session_id.map(|id| id.as_uuid()))
        .collect();
    if session_ids.is_empty() {
        return Ok(false);
    }

    let broken: std::collections::HashMap<uuid::Uuid, String> = sess_dsl::harvest_sessions
        .filter(sess_dsl::id.eq_any(&session_ids))
        .filter(sess_dsl::state.ne("ACTIVE"))
        .select((sess_dsl::id, sess_dsl::broken_reason))
        .load::<(uuid::Uuid, Option<String>)>(conn)
        .await
        .map_err(crate::error::database_error)?
        .into_iter()
        .map(|(id, reason)| {
            (
                id,
                reason.unwrap_or_else(|| "session is no longer ACTIVE".to_string()),
            )
        })
        .collect();
    if broken.is_empty() {
        return Ok(false);
    }

    let mut synthesized = false;
    for (scheduled, activity_task_id) in scheduled_activities.iter().zip(activity_task_ids.iter()) {
        if settled.contains(&scheduled.activity_id) {
            continue;
        }
        let Some(session_uuid) = scheduled.session_id.map(|id| id.as_uuid()) else {
            continue;
        };
        let Some(reason) = broken.get(&session_uuid) else {
            continue;
        };
        // A drop release (issue #2193) has no awaiter. Its task is pinned to
        // a host that may be gone, so nothing would claim it. Fail the task
        // row and record no failure event. The run needs no wake.
        if scheduled.name == crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME {
            queue::fail_task(conn, *activity_task_id, reason).await?;
            continue;
        }
        let failed_event = WorkflowEvent::ActivityFailed {
            activity_id: scheduled.activity_id,
            error: reason.clone(),
            attempt: 1,
            error_type: crate::failure::ERROR_TYPE_SESSION_BROKEN.to_string(),
            non_retryable: true,
            details: None,
        };
        store::append_events_with_codecs(conn, exec_id, &[failed_event], *next_event_id, codecs)
            .await?;
        *next_event_id = next_event_id.saturating_add(1);
        queue::fail_task(conn, *activity_task_id, reason).await?;
        synthesized = true;
    }
    Ok(synthesized)
}
