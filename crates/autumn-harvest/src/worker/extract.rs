//! Extraction of typed command batches from workflow commands.

use super::commands::{
    ScheduledActivityCommand, ScheduledExternalActivityCommand, StartedChildWorkflowCommand,
    StartedTimerCommand, workflow_command_name,
};
use super::history_cap::HistoryCapBreach;
use super::timer_lifecycle::plan_timer_lifecycle_pure;
use crate::context::WorkflowCommand;
use crate::event::WorkflowEvent;
use crate::types::{ActivityExecId, ExecutionId};
use std::collections::HashSet;
use std::time::Duration;

/// Maps the one non-bookkeeping command of `commands` with `extractor`.
///
/// Returns `None` when the batch has no such command, has more than one, or
/// `extractor` rejects it.
fn extract_single_command<T>(
    commands: &[WorkflowCommand],
    extractor: impl Fn(&WorkflowCommand) -> Option<T>,
) -> Option<T> {
    // Bookkeeping and fire-and-forget commands, such as markers, search
    // attributes, timer arms and detached spawns, are processed elsewhere.
    // So they do not count toward the suspension type.
    let mut iter = commands.iter().filter(|cmd| {
        !matches!(
            cmd,
            WorkflowCommand::RecordMarker { .. }
                | WorkflowCommand::RecordSideEffect { .. }
                | WorkflowCommand::RecordUpdateResult { .. }
                | WorkflowCommand::UpsertSearchAttributes { .. }
                | WorkflowCommand::SetCurrentDetails { .. }
                | WorkflowCommand::PublishProgress { .. }
                | WorkflowCommand::PublishDurableProgress { .. }
                | WorkflowCommand::RecordLog { .. }
                | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
                | WorkflowCommand::CancelRaceLosers { .. }
                | WorkflowCommand::ArmTimer { .. }
                | WorkflowCommand::CancelTimer { .. }
                | WorkflowCommand::ReleaseMutex { .. }
        )
    });

    let first_cmd = iter.next()?;

    // A second non-bookkeeping command makes this a batch of many commands.
    if iter.next().is_some() {
        return None;
    }

    extractor(first_cmd)
}

/// Returns every `ScheduleActivity` of a batch that holds only those and
/// bookkeeping, in command order.
///
/// Returns `None` for a batch with no `ScheduleActivity` or with any other
/// command kind.
pub(super) fn extract_all_scheduled_activities(
    commands: &[WorkflowCommand],
) -> Option<Vec<ScheduledActivityCommand>> {
    let mut scheduled = Vec::new();

    for cmd in commands {
        match cmd {
            WorkflowCommand::RecordMarker { .. }
            | WorkflowCommand::RecordSideEffect { .. }
            | WorkflowCommand::RecordUpdateResult { .. }
            | WorkflowCommand::UpsertSearchAttributes { .. }
            | WorkflowCommand::SetCurrentDetails { .. }
            | WorkflowCommand::PublishProgress { .. }
            | WorkflowCommand::PublishDurableProgress { .. }
            | WorkflowCommand::RecordLog { .. }
            | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
            | WorkflowCommand::CancelRaceLosers { .. }
            | WorkflowCommand::ArmTimer { .. }
            | WorkflowCommand::CancelTimer { .. }
            | WorkflowCommand::ReleaseMutex { .. } => {}
            WorkflowCommand::ScheduleActivity {
                activity_id,
                name,
                input,
                queue,
                retry_policy_override,
                start_to_close_override,
                session_id,
                session_worker_id,
                schedule_to_start_override,
                result_writer,
                ..
            } => {
                scheduled.push(ScheduledActivityCommand {
                    activity_id: *activity_id,
                    name: name.clone(),
                    input: input.clone(),
                    queue: queue.clone(),
                    retry_policy_override: retry_policy_override.clone(),
                    start_to_close_override: *start_to_close_override,
                    session_id: *session_id,
                    session_worker_id: session_worker_id.clone(),
                    schedule_to_start_override: *schedule_to_start_override,
                    result_writer: *result_writer,
                });
            }
            _ => return None,
        }
    }

    if scheduled.is_empty() {
        None
    } else {
        Some(scheduled)
    }
}

/// Returns the activity ids of a batch that holds only `WaitForActivity`
/// commands and bookkeeping, in command order.
///
/// Returns `None` for a batch with no wait or with any other command kind.
pub(super) fn extract_all_activity_waits(
    commands: &[WorkflowCommand],
) -> Option<Vec<ActivityExecId>> {
    let mut activity_ids = Vec::new();

    for cmd in commands {
        match cmd {
            WorkflowCommand::RecordMarker { .. }
            | WorkflowCommand::RecordSideEffect { .. }
            | WorkflowCommand::RecordUpdateResult { .. }
            | WorkflowCommand::UpsertSearchAttributes { .. }
            | WorkflowCommand::SetCurrentDetails { .. }
            | WorkflowCommand::PublishProgress { .. }
            | WorkflowCommand::PublishDurableProgress { .. }
            | WorkflowCommand::RecordLog { .. }
            | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
            | WorkflowCommand::CancelRaceLosers { .. }
            | WorkflowCommand::ArmTimer { .. }
            | WorkflowCommand::CancelTimer { .. }
            | WorkflowCommand::ReleaseMutex { .. } => {}
            WorkflowCommand::WaitForActivity { activity_id, .. } => activity_ids.push(*activity_id),
            _ => return None,
        }
    }

    if activity_ids.is_empty() {
        None
    } else {
        Some(activity_ids)
    }
}

/// Returns the one `StartTimer` of a batch that a single-timer suspension can
/// persist.
///
/// The other commands may be signal waits, external-workflow commands and
/// bookkeeping. Returns `None` for no timer, for two or more timers, and for
/// any other command kind.
pub(super) fn extract_started_timer_for_suspension(
    commands: &[WorkflowCommand],
) -> Option<StartedTimerCommand> {
    let mut timers = commands.iter().filter_map(|cmd| {
        if let WorkflowCommand::StartTimer {
            timer_id,
            duration_secs,
            ..
        } = cmd
        {
            Some(StartedTimerCommand {
                timer_id: timer_id.clone(),
                duration_secs: *duration_secs,
            })
        } else {
            None
        }
    });

    let first_timer = timers.next()?;

    // This branch does not support parallel timers, so more than one StartTimer returns None.
    if timers.next().is_some() {
        return None;
    }

    // Every other command must be bookkeeping, a signal wait or an external-workflow command.
    let is_valid = commands.iter().all(|cmd| {
        matches!(
            cmd,
            WorkflowCommand::StartTimer { .. }
                | WorkflowCommand::WaitForSignal { .. }
                | WorkflowCommand::SignalExternalWorkflow { .. }
                | WorkflowCommand::RequestCancelExternalWorkflow { .. }
                | WorkflowCommand::AwaitExternalWorkflow { .. }
                | WorkflowCommand::RecordMarker { .. }
                | WorkflowCommand::RecordSideEffect { .. }
                | WorkflowCommand::RecordUpdateResult { .. }
                | WorkflowCommand::UpsertSearchAttributes { .. }
                | WorkflowCommand::SetCurrentDetails { .. }
                | WorkflowCommand::PublishProgress { .. }
                | WorkflowCommand::PublishDurableProgress { .. }
                | WorkflowCommand::RecordLog { .. }
                | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
                | WorkflowCommand::CancelRaceLosers { .. }
                | WorkflowCommand::ArmTimer { .. }
                | WorkflowCommand::CancelTimer { .. }
                | WorkflowCommand::ReleaseMutex { .. }
        )
    });

    if is_valid { Some(first_timer) } else { None }
}

/// Extract all `StartChildWorkflow` commands when every non-bookkeeping command is
/// a child-workflow start.
///
/// Returns `Some(children)`, with more than one child for parallel spawns. Returns
/// `None` for a bookkeeping-only batch, or when any non-bookkeeping command is of
/// another kind. Bookkeeping is the same set that `extract_single_command` skips.
pub(super) fn extract_all_started_child_workflows(
    commands: &[WorkflowCommand],
) -> Option<Vec<StartedChildWorkflowCommand>> {
    let non_markers: Vec<&WorkflowCommand> = commands
        .iter()
        .filter(|c| {
            !matches!(
                c,
                WorkflowCommand::RecordMarker { .. }
                    | WorkflowCommand::RecordSideEffect { .. }
                    | WorkflowCommand::RecordUpdateResult { .. }
                    | WorkflowCommand::UpsertSearchAttributes { .. }
                    | WorkflowCommand::SetCurrentDetails { .. }
                    | WorkflowCommand::PublishProgress { .. }
                    | WorkflowCommand::PublishDurableProgress { .. }
                    | WorkflowCommand::RecordLog { .. }
                    | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
                    | WorkflowCommand::CancelRaceLosers { .. }
                    | WorkflowCommand::ArmTimer { .. }
                    | WorkflowCommand::CancelTimer { .. }
                    | WorkflowCommand::ReleaseMutex { .. }
            )
        })
        .collect();

    if non_markers.is_empty() {
        return None;
    }

    non_markers
        .iter()
        .map(|cmd| {
            if let WorkflowCommand::StartChildWorkflow {
                child_id,
                workflow_name,
                input,
                ..
            } = cmd
            {
                Some(StartedChildWorkflowCommand {
                    child_id: *child_id,
                    workflow_name: workflow_name.clone(),
                    input: input.clone(),
                })
            } else {
                None
            }
        })
        .collect()
}

/// Extract the child-timeout race suspension shape (issue #779): **exactly one**
/// `StartChildWorkflow` **and exactly one** `StartTimer`, with every other command
/// pure bookkeeping. Returns `Some((child, timer))` for that shape, `None`
/// otherwise.
///
/// This is the enforcement point for the AC9 caveat "a child-timeout wait
/// cannot share a suspension batch with a new activity/child". This returns
/// `None` for any extra `ScheduleActivity`, a second `StartChildWorkflow`, a
/// second `StartTimer`, a `WaitForSignal`, an `ArmTimer`/`CancelTimer`, or a
/// `SpawnDetachedChildWorkflow`. The batch is then NOT persisted as a
/// child-timeout race. Since issue #950 it falls through to the generalized
/// [`persist_mixed_suspension_batch`], not to the fail-loud "unsupported
/// commands" failure. That path persists every branch but applies no
/// child-timeout teardown. Either way, this extractor never silently drops work.
///
/// Only pure bookkeeping is tolerated alongside the pair. The earlier
/// `handle_suspended_workflow` steps and [`build_suspension_events`] fully
/// handle it: markers, side-effects, update results, search-attribute upserts,
/// current-details breadcrumbs, and `CancelRaceLosers` from a prior sequential
/// race. It is *additive* on purpose: it does not touch
/// [`extract_started_timer_for_suspension`] or [`extract_all_started_child_workflows`].
///
/// [`persist_mixed_suspension_batch`]: super::suspension::persist_mixed_suspension_batch
/// [`build_suspension_events`]: super::commands::build_suspension_events
pub(super) fn extract_child_timeout_race(
    commands: &[WorkflowCommand],
) -> Option<(StartedChildWorkflowCommand, StartedTimerCommand)> {
    let mut child: Option<StartedChildWorkflowCommand> = None;
    let mut timer: Option<StartedTimerCommand> = None;

    for cmd in commands {
        match cmd {
            WorkflowCommand::StartChildWorkflow {
                child_id,
                workflow_name,
                input,
                ..
            } => {
                if child.is_some() {
                    // A second child means this is a plain parallel child fan-out,
                    // not a child-timeout race.
                    return None;
                }
                child = Some(StartedChildWorkflowCommand {
                    child_id: *child_id,
                    workflow_name: workflow_name.clone(),
                    input: input.clone(),
                });
            }
            WorkflowCommand::StartTimer {
                timer_id,
                duration_secs,
                ..
            } => {
                if timer.is_some() {
                    return None;
                }
                // Require the reserved `__child_timeout:` prefix that
                // `spawn_child_workflow_timeout` stamps on its deadline timer.
                // Without this, an arbitrary
                // `tokio::join!(spawn_child_workflow(..), timer("mytimer", n))`
                // batch (one plain child + one ordinary timer) would silently
                // count as the child-timeout primitive. On a child win, no
                // `spawn_child_workflow_timeout` teardown would delete that
                // ordinary timer row. The parent could then complete with an
                // unfired `harvest_timers` dependency. Return `None` when the
                // prefix is absent. Since issue #950 that lands on the
                // generalized mixed path. It persists both branches with the
                // ordinary `join!` wait-all semantics that the author wrote,
                // and applies no child-timeout teardown.
                if !timer_id
                    .as_str()
                    .starts_with(crate::context::CHILD_TIMEOUT_TIMER_PREFIX)
                {
                    return None;
                }
                timer = Some(StartedTimerCommand {
                    timer_id: timer_id.clone(),
                    duration_secs: *duration_secs,
                });
            }
            // Pure bookkeeping tolerated alongside the pair. This excludes
            // ArmTimer/CancelTimer (would need plan_timer_lifecycle) and
            // SpawnDetachedChildWorkflow (would need create_detached_child_executions).
            // A child-timeout batch never emits either. Tolerating them here
            // would silently drop their events, so fail loud instead.
            WorkflowCommand::RecordMarker { .. }
            | WorkflowCommand::RecordSideEffect { .. }
            | WorkflowCommand::RecordUpdateResult { .. }
            | WorkflowCommand::UpsertSearchAttributes { .. }
            | WorkflowCommand::SetCurrentDetails { .. }
            | WorkflowCommand::PublishProgress { .. }
            | WorkflowCommand::PublishDurableProgress { .. }
            | WorkflowCommand::RecordLog { .. }
            | WorkflowCommand::CancelRaceLosers { .. }
            | WorkflowCommand::ReleaseMutex { .. } => {}
            // Anything else (activity, activity wait, signal wait, external
            // activity/signal/cancel, detached spawn, arm/cancel timer) → not this
            // shape.
            _ => return None,
        }
    }

    match (child, timer) {
        (Some(c), Some(t)) => Some((c, t)),
        _ => None,
    }
}

/// A **heterogeneous** suspension batch (issue #950).
///
/// It holds any combination of the four ctx-managed durable awaitables:
/// activities (fresh dispatch or re-park), durable timers, signal waits, and
/// child workflows. One `futures::join!`/`try_join!` or one `ctx.race()`
/// emits it.
///
/// Produced by [`extract_mixed_suspension_batch`] and persisted by
/// [`persist_mixed_suspension_batch`] in a single transaction.
///
/// [`persist_mixed_suspension_batch`]: super::suspension::persist_mixed_suspension_batch
#[derive(Debug, Default)]
pub(super) struct MixedSuspensionBatch {
    /// Fresh `ScheduleActivity` dispatches, in command-emission order.
    pub(super) scheduled_activities: Vec<ScheduledActivityCommand>,
    /// `WaitForActivity` re-parks for activities already in flight.
    pub(super) activity_waits: Vec<ActivityExecId>,
    /// `StartTimer` durable timers, in command-emission order. More than one is
    /// allowed (a `join!` of two `ctx.timer`s), unlike
    /// [`extract_started_timer_for_suspension`].
    pub(super) timers: Vec<StartedTimerCommand>,
    /// `StartChildWorkflow` starts / re-parks, in command-emission order.
    pub(super) children: Vec<StartedChildWorkflowCommand>,
    /// `true` when the batch carries at least one `WaitForSignal`.
    pub(super) waits_on_signal: bool,
}

impl MixedSuspensionBatch {
    /// `true` when the batch carries no durable wait/dispatch command at all —
    /// pure bookkeeping, which
    /// [`only_bookkeeping_commands`](super::commands::only_bookkeeping_commands)
    /// owns.
    const fn is_empty(&self) -> bool {
        self.scheduled_activities.is_empty()
            && self.activity_waits.is_empty()
            && self.timers.is_empty()
            && self.children.is_empty()
            && !self.waits_on_signal
    }
}

/// Classify an arbitrary suspension batch into per-kind buckets (issue #950).
///
/// Returns `Some` for **any** batch made only of the durable awaitable
/// commands listed on [`MixedSuspensionBatch`] and the pure bookkeeping that
/// every other extractor tolerates. Returns `None` for anything else.
///
/// # Why this is safe to make so permissive
///
/// This is the **last** arm of the dispatch chain of
/// [`handle_suspended_workflow`], just before the fail-loud
/// `suspended_workflow_error` path. Some homogeneous shapes have their own
/// dedicated persist function. They are N activities, N activity waits, one
/// timer and the #476 timer+signal pair. They are also the #779
/// `__child_timeout:` child+timer race, N children, N signal waits, one
/// external activity and a solo mutex acquire. Each is claimed by its own arm
/// *before* control reaches here. So those persist byte-for-byte as they
/// always have (AC6), and this function never shadows them. Without this arm,
/// a batch that reaches here fails the workflow terminally. So accepting it
/// is strictly an improvement, and no "at least two distinct kinds" guard is
/// needed.
/// `legacy_suspension_shapes_are_still_claimed_by_their_own_arms` pins that
/// ordering.
///
/// # Deliberate rejections (fail loud, never silently drop work)
///
/// The `match` is exhaustive with an explicit reject arm and no `_ => {}`
/// catch-all. So a future command kind defaults to the fail-loud path and is
/// not silently dropped:
///
/// - `RunLocalActivity` — an inline local activity resolves *within* this
///   decision cycle and appends its own terminal, so it cannot be parked
///   alongside durable waits. Rejected here and reported as a typed error by
///   [`local_activity_batch_conflict`] (AC8) rather than silently deferring its
///   siblings.
/// - `AcquireMutex` — a SOLO durable suspension (issue #691) whose
///   `MutexGranted` anchor must land at a clean resume cursor.
/// - `ScheduleExternalActivity` — its `AwaitingExternalCompletion` bookkeeping
///   and token lifecycle are owned by `persist_scheduled_external_activity`.
/// - `Complete` / `Fail` / `ContinueAsNew` — terminal outcomes, never a
///   suspension.
/// - `SignalExternalWorkflow` / `RequestCancelExternalWorkflow` /
///   `AwaitExternalWorkflow` — `split_mixed_signal_batch` strips them from the
///   batch before `handle_suspended_workflow` runs. A residual one here means
///   an unexpected path, so fail loud.
///
/// [`handle_suspended_workflow`]: super::suspended::handle_suspended_workflow
pub(super) fn extract_mixed_suspension_batch(
    commands: &[WorkflowCommand],
) -> Option<MixedSuspensionBatch> {
    let mut batch = MixedSuspensionBatch::default();

    for cmd in commands {
        match cmd {
            WorkflowCommand::ScheduleActivity {
                activity_id,
                name,
                input,
                queue,
                retry_policy_override,
                start_to_close_override,
                session_id,
                session_worker_id,
                schedule_to_start_override,
                result_writer,
                ..
            } => batch.scheduled_activities.push(ScheduledActivityCommand {
                activity_id: *activity_id,
                name: name.clone(),
                input: input.clone(),
                queue: queue.clone(),
                retry_policy_override: retry_policy_override.clone(),
                start_to_close_override: *start_to_close_override,
                session_id: *session_id,
                session_worker_id: session_worker_id.clone(),
                schedule_to_start_override: *schedule_to_start_override,
                result_writer: *result_writer,
            }),
            WorkflowCommand::WaitForActivity { activity_id, .. } => {
                batch.activity_waits.push(*activity_id);
            }
            WorkflowCommand::StartTimer {
                timer_id,
                duration_secs,
                ..
            } => batch.timers.push(StartedTimerCommand {
                timer_id: timer_id.clone(),
                duration_secs: *duration_secs,
            }),
            WorkflowCommand::StartChildWorkflow {
                child_id,
                workflow_name,
                input,
                ..
            } => batch.children.push(StartedChildWorkflowCommand {
                child_id: *child_id,
                workflow_name: workflow_name.clone(),
                input: input.clone(),
            }),
            WorkflowCommand::WaitForSignal { .. } => batch.waits_on_signal = true,
            // Pure bookkeeping — resolved by the shared pre-suspension steps in
            // `handle_suspended_workflow`, `plan_timer_lifecycle`,
            // `build_suspension_events`, `create_detached_child_executions` and
            // `apply_race_loser_cancellations`, exactly as on every other path.
            WorkflowCommand::RecordMarker { .. }
            | WorkflowCommand::RecordSideEffect { .. }
            | WorkflowCommand::RecordUpdateResult { .. }
            | WorkflowCommand::UpsertSearchAttributes { .. }
            | WorkflowCommand::SetCurrentDetails { .. }
            | WorkflowCommand::PublishProgress { .. }
            | WorkflowCommand::PublishDurableProgress { .. }
            | WorkflowCommand::RecordLog { .. }
            | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
            | WorkflowCommand::CancelRaceLosers { .. }
            | WorkflowCommand::ArmTimer { .. }
            | WorkflowCommand::CancelTimer { .. }
            | WorkflowCommand::ReleaseMutex { .. } => {}
            // Everything else: not persistable as part of a mixed batch. Fall
            // through to the fail-loud "unsupported commands" path rather than
            // silently dropping the command. See the doc comment above.
            WorkflowCommand::RunLocalActivity { .. }
            | WorkflowCommand::AcquireMutex { .. }
            | WorkflowCommand::ScheduleExternalActivity { .. }
            | WorkflowCommand::SignalExternalWorkflow { .. }
            | WorkflowCommand::RequestCancelExternalWorkflow { .. }
            | WorkflowCommand::AwaitExternalWorkflow { .. }
            | WorkflowCommand::Complete { .. }
            | WorkflowCommand::Fail { .. }
            | WorkflowCommand::ContinueAsNew { .. } => return None,
        }
    }

    (!batch.is_empty()).then_some(batch)
}

/// Report a `timer_id` carried by **two or more** `StartTimer` commands in the
/// same batch (issue #950).
///
/// `harvest_timers` has no unique index on `(workflow_exec_id, timer_id)`. The
/// mixed path resolves the new-vs-existing state of each `StartTimer` against
/// the rows visible when the transaction opened. Take two same-id `StartTimer`s,
/// such as `join!(ctx.timer("x", 5), ctx.timer("x", 10))`, an author error.
/// Both would read "no existing row" and insert **two** durable rows for one
/// logical timer. Both would record a `TimerStarted` event. The workflow would
/// then wake twice, and replay would have two events for one id.
///
/// The single-timer paths cannot hit this: `extract_started_timer_for_suspension`
/// rejects a batch with more than one `StartTimer`. So this guard is specific to
/// the generalized path. It fails loud with a typed error that names the id,
/// and does not silently double-arm. This mirrors how
/// `same_batch_uncancelled_arm_start_collision` treats the analogous
/// cancellable-vs-classic collision.
pub(super) fn duplicate_start_timer_id(commands: &[WorkflowCommand]) -> Option<String> {
    let mut seen: HashSet<&str> = HashSet::new();
    for cmd in commands {
        if let WorkflowCommand::StartTimer { timer_id, .. } = cmd
            && !seen.insert(timer_id.as_str())
        {
            return Some(timer_id.to_string());
        }
    }
    None
}

/// Report a `child_id` carried by **two or more** `StartChildWorkflow` commands
/// in the same batch (issue #950). See the call site in
/// [`persist_mixed_suspension_batch`](super::suspension::persist_mixed_suspension_batch)
/// for why this is a loud rejection rather than a dedupe.
pub(super) fn duplicate_child_id(children: &[StartedChildWorkflowCommand]) -> Option<ExecutionId> {
    let mut seen: HashSet<uuid::Uuid> = HashSet::new();
    for child in children {
        if !seen.insert(child.child_id.as_uuid()) {
            return Some(child.child_id);
        }
    }
    None
}

/// Whether the generalized mixed arm would claim this suspension batch
/// (issue #950).
///
/// A thin predicate over [`extract_mixed_suspension_batch`]. Some tests have
/// only a `Vec<WorkflowCommand>`, at the pure `executor::run_workflow` level
/// (e.g. `child_fanout_tests`). They use it to assert that the worker can
/// persist the batch a workflow emits, without a Postgres round-trip. Returns
/// `false` for a bookkeeping-only batch, and for any batch with a command kind
/// that the mixed path rejects.
///
/// This answers "would the MIXED arm claim this batch?", not "is this batch
/// persistable at all". A homogeneous batch is claimed by its own earlier arm
/// and is persistable either way. This predicate also returns `true` for most
/// of those.
#[doc(hidden)] // exposed for the #950 fan-out batch-shape test; not a stable API
#[must_use]
pub fn suspension_batch_is_persistable(commands: &[WorkflowCommand]) -> bool {
    extract_mixed_suspension_batch(commands).is_some()
}

/// AC8 (issue #950): report a `RunLocalActivity` co-batched with a sibling
/// durable wait/dispatch command.
///
/// [`extract_run_local_activity`] cannot persist a durable sibling command.
/// Without this check, a `join!(ctx.local_activity(..), ctx.timer(..))` runs
/// the local activity and **drops** the `StartTimer`. The deadline is then
/// armed a whole decision cycle late, with no error anywhere. An inline local
/// activity resolves within the decision cycle and appends its own terminal
/// events. So it cannot share a durable suspension park. Joining the two correctly would mean re-entering
/// the workflow body mid-batch.
///
/// The chosen contract is therefore **immediate typed rejection**: returns
/// `Some(message)` naming the dropped sibling command kinds, which the caller
/// surfaces as [`HarvestError::Config`](crate::error::HarvestError::Config).
/// Returns `None` for a local activity
/// alone or alongside pure bookkeeping (the supported shape), and for a batch
/// with no `RunLocalActivity` at all.
///
/// External-workflow commands (`SignalExternalWorkflow` /
/// `RequestCancelExternalWorkflow` / `AwaitExternalWorkflow`) are **not**
/// conflicts: `split_mixed_signal_batch` resolves them inline, before the local
/// activity runs, and that composition is already tested.
///
/// `AcquireMutex` is absent on purpose. The dispatch arm that calls this
/// already refuses to claim a batch that holds one (issue #691). So such a
/// batch never reaches here. It falls through to the fail-loud generic path.
pub(super) fn local_activity_batch_conflict(commands: &[WorkflowCommand]) -> Option<String> {
    if !commands
        .iter()
        .any(|c| matches!(c, WorkflowCommand::RunLocalActivity { .. }))
    {
        return None;
    }

    let mut conflicts: Vec<&'static str> = commands
        .iter()
        .filter(|cmd| {
            matches!(
                cmd,
                WorkflowCommand::ScheduleActivity { .. }
                    | WorkflowCommand::WaitForActivity { .. }
                    | WorkflowCommand::StartTimer { .. }
                    | WorkflowCommand::StartChildWorkflow { .. }
                    | WorkflowCommand::WaitForSignal { .. }
                    | WorkflowCommand::ScheduleExternalActivity { .. }
                    // `TimerHandle::await_fire()` (issue #768). It is the ONLY
                    // arm that inserts the `harvest_timers` row and makes a
                    // cancellable timer fire-eligible. It parks, so it is a
                    // durable await, not bookkeeping. A `for_await: false` arm
                    // (a fresh `start_timer`/`reset`) records `TimerStarted`,
                    // inserts no row and never suspends. So it composes legally
                    // beside a local activity and is deliberately NOT listed
                    // (issue #950).
                    | WorkflowCommand::ArmTimer {
                        for_await: true, ..
                    }
                    // `ctx.await_external_workflow` (issue #757) — "the command
                    // suspends the caller". Dropped silently it is worse than a
                    // late deadline: no `ExternalAwaitRequested` is appended, so
                    // the caller parks on an await it never registered.
                    | WorkflowCommand::AwaitExternalWorkflow { .. }
            )
        })
        .map(workflow_command_name)
        .collect();
    if conflicts.is_empty() {
        return None;
    }
    conflicts.sort_unstable();
    conflicts.dedup();

    Some(format!(
        "a local activity cannot share a suspension batch with durable \
         awaitables ({}); an inline local activity resolves within the decision \
         cycle and cannot be parked alongside them. Await the local activity \
         before (or after) the concurrent block, or replace it with a regular \
         ctx.execute_activity, which composes freely in join!/try_join!/ctx.race() \
         (issue #950).",
        conflicts.join(", ")
    ))
}

/// Returns the `ScheduleExternalActivity` of a batch whose only
/// non-bookkeeping command it is, and `None` otherwise.
pub(super) fn extract_single_schedule_external_activity(
    commands: &[WorkflowCommand],
) -> Option<ScheduledExternalActivityCommand> {
    extract_single_command(commands, |cmd| {
        let WorkflowCommand::ScheduleExternalActivity {
            activity_id,
            token,
            name,
            input,
            queue,
            schedule_to_close_secs,
            ..
        } = cmd
        else {
            return None;
        };

        Some(ScheduledExternalActivityCommand {
            activity_id: *activity_id,
            token: *token,
            name: name.clone(),
            input: input.clone(),
            queue: queue.clone(),
            schedule_to_close_secs: *schedule_to_close_secs,
        })
    })
}

/// One `RunLocalActivity` command, without its result channel.
pub(super) struct LocalActivityRun {
    pub(super) activity_id: crate::types::ActivityExecId,
    pub(super) name: String,
    pub(super) input: serde_json::Value,
    /// Resolved per-attempt `start_to_close` as a full [`Duration`] (issue #620).
    /// Full precision, not secs/millis, so no floor is ever truncated to `0`.
    /// `None` defers to the worker cap.
    pub(super) start_to_close: Option<Duration>,
    pub(super) retry_policy: Option<crate::policy::RetryPolicy>,
    /// `true` when `LocalActivityScheduled` is already in the durable history —
    /// the worker crashed after appending it but before recording a terminal event.
    /// `run_local_activity_inline` must skip re-appending the scheduled event.
    pub(super) already_scheduled: bool,
    /// Number of `LocalActivityFailed` events already durable in history.
    /// `run_local_activity_inline` starts its retry loop from `failed_attempts + 1`.
    pub(super) failed_attempts: u32,
    /// Error from the last recorded `LocalActivityFailed`. Returned immediately
    /// when `failed_attempts >= max_attempts` without running the handler again.
    pub(super) last_error: Option<String>,
}

/// A local-activity batch, split around its one `RunLocalActivity` command.
pub(super) struct LocalActivityCommandBatch {
    /// The events of the commands before the local activity, in order.
    pub(super) pre_schedule_events: Vec<WorkflowEvent>,
    /// The events of the commands after the local activity, in order.
    pub(super) post_schedule_events: Vec<WorkflowEvent>,
    /// The `SpawnDetachedChildWorkflow` commands, for the caller to create.
    pub(super) detached_commands: Vec<WorkflowCommand>,
    /// Raw `CancelRaceLosers` commands from the batch (issue #1247). Resolved
    /// by [`run_local_activity_inline`] inside its own event-append
    /// transaction, not here. The cancellations must commit with the winner
    /// marker and the `LocalActivityScheduled` event of the batch.
    ///
    /// [`run_local_activity_inline`]: super::local_activity::run_local_activity_inline
    pub(super) race_loser_commands: Vec<WorkflowCommand>,
    pub(super) run: LocalActivityRun,
}

/// How an inline local-activity run ended. Each variant holds the events
/// that the run appended.
pub(super) enum LocalActivityInlineOutcome {
    /// The run reached a terminal event.
    Complete(Vec<WorkflowEvent>),
    /// An operator paused the run while a body ran. The attempt goes after
    /// the pause marker, and the pause still holds. The caller parks the
    /// run, so no other body runs in the pause.
    Paused(Vec<WorkflowEvent>),
    /// The history reached its event or byte cap. The caller fails the run.
    HistoryCapReached {
        events: Vec<WorkflowEvent>,
        breach: HistoryCapBreach,
    },
}

/// The event-cap breach when `next_event_id` has reached `cap`.
///
/// Returns `None` when there is no cap or the history is below it.
pub(super) fn local_activity_history_cap_reached(
    next_event_id: i32,
    cap: Option<u64>,
) -> Option<HistoryCapBreach> {
    let cap = cap?;
    let count = u64::try_from(next_event_id).unwrap_or(u64::MAX);
    (count >= cap).then_some(HistoryCapBreach::Events { count, cap })
}

/// True for a command of a local activity batch that can wait for the next
/// cycle. Each one writes a positional event or starts work, and the body
/// emits it again on its next cycle. A race-loser teardown waits with its
/// winner marker, so both still commit together.
///
/// An update result never waits. No later cycle emits it again. Its event is
/// transparent to the activity matchers, so it cannot block a later match.
/// The other commands write no event, and the caller persists them first.
const fn writes_local_batch_event(cmd: &WorkflowCommand) -> bool {
    matches!(
        cmd,
        WorkflowCommand::RecordMarker { .. }
            | WorkflowCommand::RecordSideEffect { .. }
            | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
            | WorkflowCommand::RunLocalActivity { .. }
            | WorkflowCommand::CancelTimer { .. }
            | WorkflowCommand::ArmTimer { .. }
            | WorkflowCommand::CancelRaceLosers { .. }
    )
}

/// Extract a `RunLocalActivity` command from an owned command list.
///
/// Marker, detached-spawn, timer-bookkeeping, and update-result events are
/// split around the local activity command so `LocalActivityScheduled` is
/// written at its actual command position. The `result_tx` inside the
/// command is dropped immediately. The executor dropped the workflow
/// coroutine when it suspended the cycle, so nobody listens on the other end.
///
/// Keep the match below exhaustive (issue #1247). A `_ => {}` catch-all drops
/// a command silently. A co-batched `CancelTimer` then loses its durable row
/// delete and its `TimerCancelled` event. A co-batched `RecordUpdateResult`
/// loses its `UpdateCompleted`/`UpdateFailed` event outright. No later cycle
/// ever re-emits it.
///
/// Every `WorkflowCommand` variant either gets handled, is a documented no-op
/// the caller already handles, or is provably unreachable and panics if it
/// ever arrives.
///
/// # Panics
///
/// Panics when `commands` holds no `RunLocalActivity`, or holds a durable
/// awaitable, a terminal or an external-workflow command. The callers reject
/// both shapes first.
#[allow(clippy::too_many_lines)]
#[expect(
    clippy::expect_used,
    reason = "callers check for `RunLocalActivity` first"
)]
pub(super) fn extract_run_local_activity(
    commands: Vec<WorkflowCommand>,
) -> LocalActivityCommandBatch {
    // Positional TimerStarted/TimerCancelled plan for a co-batched
    // CancelTimer or ArmTimer{for_await:false} (issue #1247). Pure, so it
    // costs nothing when the batch carries neither. Shared with the general
    // suspension path's plan_timer_lifecycle. `armed_indices` names any
    // ArmTimer{for_await:true} arm — local_activity_batch_conflict rejects
    // that command before this function runs, so the unreachable! arm below
    // is the actual backstop if that guard is ever loosened.
    let (mut timer_events, _armed_indices) = plan_timer_lifecycle_pure(&commands);

    // At most one event per command, so this vector never grows.
    let mut pre_schedule_events = Vec::with_capacity(commands.len());
    let mut post_schedule_events = Vec::new();
    let mut detached_commands = Vec::new();
    let mut race_loser_commands = Vec::new();
    let mut local_run = None;
    // Set when a second local waits for the next cycle. Each later command
    // that writes an event waits too, so its event never lands before the
    // schedule event of that local.
    let mut deferred = false;
    for (i, cmd) in commands.into_iter().enumerate() {
        if deferred && writes_local_batch_event(&cmd) {
            continue;
        }
        match cmd {
            WorkflowCommand::RecordMarker { name, details } => {
                let event = WorkflowEvent::MarkerRecorded { name, details };
                if local_run.is_some() {
                    post_schedule_events.push(event);
                } else {
                    pre_schedule_events.push(event);
                }
            }
            WorkflowCommand::RecordSideEffect { kind, name, value } => {
                let event = WorkflowEvent::SideEffectRecorded { kind, name, value };
                if local_run.is_some() {
                    post_schedule_events.push(event);
                } else {
                    pre_schedule_events.push(event);
                }
            }
            WorkflowCommand::SpawnDetachedChildWorkflow {
                child_id,
                workflow_name,
                input,
                parent_close_policy,
            } => {
                detached_commands.push(WorkflowCommand::SpawnDetachedChildWorkflow {
                    child_id,
                    workflow_name: workflow_name.clone(),
                    input: input.clone(),
                    parent_close_policy,
                });
                let event = WorkflowEvent::ChildWorkflowSpawnedDetached {
                    child_id,
                    workflow_name,
                    input,
                    parent_close_policy,
                };
                if local_run.is_some() {
                    post_schedule_events.push(event);
                } else {
                    pre_schedule_events.push(event);
                }
            }
            WorkflowCommand::RunLocalActivity {
                activity_id,
                name,
                input,
                start_to_close,
                retry_policy,
                result_tx,
                already_scheduled,
                failed_attempts,
                last_error,
            } => {
                drop(result_tx); // coroutine already dropped; close the channel
                // The first local runs. The body emits the next one again on
                // its next cycle, so each call reads its own result.
                if local_run.is_some() {
                    deferred = true;
                    continue;
                }
                local_run = Some(LocalActivityRun {
                    activity_id,
                    name,
                    input,
                    start_to_close,
                    retry_policy,
                    already_scheduled,
                    failed_attempts,
                    last_error,
                });
            }
            // Timer bookkeeping a local activity may legally share a batch
            // with (issue #1247). The caller deletes CancelTimer's durable
            // harvest_timers row before this function runs (see
            // delete_local_activity_cancelled_timers). ArmTimer{for_await:
            // false} never touches that table. Both need only their
            // positional history event here.
            WorkflowCommand::CancelTimer { .. }
            | WorkflowCommand::ArmTimer {
                for_await: false, ..
            } => {
                if let Some(event) = timer_events[i].take() {
                    if local_run.is_some() {
                        post_schedule_events.push(event);
                    } else {
                        pre_schedule_events.push(event);
                    }
                }
            }
            WorkflowCommand::RecordUpdateResult { update_id, result } => {
                let event = match result {
                    Ok(output) => WorkflowEvent::UpdateCompleted { update_id, output },
                    Err(error) => WorkflowEvent::UpdateFailed { update_id, error },
                };
                if local_run.is_some() {
                    post_schedule_events.push(event);
                } else {
                    pre_schedule_events.push(event);
                }
            }
            // Event-less bookkeeping the caller already persisted before
            // calling this function. Search attributes
            // (persist_search_attrs_from_commands), the current_details
            // breadcrumb (persist_current_details_from_commands), durable
            // logs (persist_workflow_logs_from_commands), ephemeral progress
            // (notify_progress_from_commands), and the mutex release
            // (process_mutex_releases_from_commands) are all handled there.
            // Nothing left to do here.
            WorkflowCommand::UpsertSearchAttributes { .. }
            | WorkflowCommand::SetCurrentDetails { .. }
            | WorkflowCommand::RecordLog { .. }
            | WorkflowCommand::PublishProgress { .. }
            | WorkflowCommand::PublishDurableProgress { .. }
            | WorkflowCommand::ReleaseMutex { .. } => {}
            // A resolved ctx.race() CAN co-batch CancelRaceLosers with a local
            // activity. The loser branches started on an earlier cycle, so no
            // start command trips local_activity_batch_conflict. Collected
            // here rather than resolved inline (issue #1247).
            // apply_race_loser_cancellations must commit in the SAME
            // transaction as this batch's own winner marker and
            // LocalActivityScheduled event. run_local_activity_inline
            // resolves it, not this function.
            cmd @ WorkflowCommand::CancelRaceLosers { .. } => {
                race_loser_commands.push(cmd);
            }
            // Every other kind is a durable awaitable, a terminal outcome, or
            // an external-workflow command. local_activity_batch_conflict (or
            // the dispatch arm's AcquireMutex guard, or
            // split_mixed_signal_batch) already rejects or strips it before
            // this function runs.
            //
            // No `_` arm on purpose. A new WorkflowCommand variant must fail
            // to compile here, not fall through and be silently dropped. That
            // drop is the defect of issue #1247.
            other @ (WorkflowCommand::ScheduleActivity { .. }
            | WorkflowCommand::WaitForActivity { .. }
            | WorkflowCommand::ScheduleExternalActivity { .. }
            | WorkflowCommand::StartTimer { .. }
            | WorkflowCommand::StartChildWorkflow { .. }
            | WorkflowCommand::WaitForSignal { .. }
            | WorkflowCommand::Complete { .. }
            | WorkflowCommand::Fail { .. }
            | WorkflowCommand::ContinueAsNew { .. }
            | WorkflowCommand::SignalExternalWorkflow { .. }
            | WorkflowCommand::RequestCancelExternalWorkflow { .. }
            | WorkflowCommand::AwaitExternalWorkflow { .. }
            | WorkflowCommand::ArmTimer {
                for_await: true, ..
            }
            | WorkflowCommand::AcquireMutex { .. }) => unreachable!(
                "{} cannot reach extract_run_local_activity; an earlier guard \
                 must reject it first (issue #1247)",
                workflow_command_name(&other)
            ),
        }
    }
    LocalActivityCommandBatch {
        pre_schedule_events,
        post_schedule_events,
        detached_commands,
        race_loser_commands,
        run: local_run.expect("called only after confirming RunLocalActivity is present"),
    }
}
