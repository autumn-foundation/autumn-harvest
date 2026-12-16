//! Classification of workflow commands, and the persistence context of a workflow task.

use super::child_completion::create_detached_child_executions;
use super::external_signal::ResolvedExternalIds;
use super::registry::HandlerRegistry;
use crate::context::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::executor::WorkflowOutcome;
use crate::models::{TaskQueueItem, WorkflowExecution};
use crate::queue;
use crate::queue::TaskType;
use crate::types::{ActivityExecId, ExecutionId, ExternalActivityToken, TimerId};
use diesel_async::AsyncPgConnection;
use std::time::Duration;

/// The kind of a claimed task-queue row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClaimedTaskKind {
    Workflow,
    Activity,
}

impl ClaimedTaskKind {
    /// Parses the `task_type` column of a queue row.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] for a type that is not a workflow or
    /// an activity.
    pub(super) fn from_db(task_type: &str) -> HarvestResult<Self> {
        match task_type {
            task_type if task_type == TaskType::Workflow.as_str() => Ok(Self::Workflow),
            task_type if task_type == TaskType::Activity.as_str() => Ok(Self::Activity),
            other => Err(HarvestError::Config(format!(
                "unsupported task type in queue row: {other}"
            ))),
        }
    }
}

/// The variant name of `command`, for log and error messages.
pub(super) const fn workflow_command_name(command: &WorkflowCommand) -> &'static str {
    match command {
        WorkflowCommand::ScheduleActivity { .. } => "ScheduleActivity",
        WorkflowCommand::WaitForActivity { .. } => "WaitForActivity",
        WorkflowCommand::ScheduleExternalActivity { .. } => "ScheduleExternalActivity",
        WorkflowCommand::StartTimer { .. } => "StartTimer",
        WorkflowCommand::StartChildWorkflow { .. } => "StartChildWorkflow",
        WorkflowCommand::RecordMarker { .. } => "RecordMarker",
        WorkflowCommand::RecordSideEffect { .. } => "RecordSideEffect",
        WorkflowCommand::WaitForSignal { .. } => "WaitForSignal",
        WorkflowCommand::Complete { .. } => "Complete",
        WorkflowCommand::Fail { .. } => "Fail",
        WorkflowCommand::ContinueAsNew { .. } => "ContinueAsNew",
        WorkflowCommand::RunLocalActivity { .. } => "RunLocalActivity",
        WorkflowCommand::RecordUpdateResult { .. } => "RecordUpdateResult",
        WorkflowCommand::UpsertSearchAttributes { .. } => "UpsertSearchAttributes",
        WorkflowCommand::SetCurrentDetails { .. } => "SetCurrentDetails",
        WorkflowCommand::PublishProgress { .. } => "PublishProgress",
        WorkflowCommand::PublishDurableProgress { .. } => "PublishDurableProgress",
        WorkflowCommand::RecordLog { .. } => "RecordLog",
        WorkflowCommand::SignalExternalWorkflow { .. } => "SignalExternalWorkflow",
        WorkflowCommand::RequestCancelExternalWorkflow { .. } => "RequestCancelExternalWorkflow",
        WorkflowCommand::AwaitExternalWorkflow { .. } => "AwaitExternalWorkflow",
        WorkflowCommand::SpawnDetachedChildWorkflow { .. } => "SpawnDetachedChildWorkflow",
        WorkflowCommand::CancelRaceLosers { .. } => "CancelRaceLosers",
        WorkflowCommand::ArmTimer { .. } => "ArmTimer",
        WorkflowCommand::CancelTimer { .. } => "CancelTimer",
        // Issue #691: a durable mutex acquire is a SOLO suspension park, and a
        // release is event-less bookkeeping. `should_handle_mutex_acquire`,
        // `persist_mutex_acquire_park` and `process_mutex_releases_from_commands`
        // dispatch them.
        WorkflowCommand::AcquireMutex { .. } => "AcquireMutex",
        WorkflowCommand::ReleaseMutex { .. } => "ReleaseMutex",
    }
}

/// The error message for a suspension batch that no persist path supports.
///
/// The message names each command of the batch.
pub(super) fn suspended_workflow_error(commands: &[WorkflowCommand]) -> String {
    if commands.is_empty() {
        return "workflow suspended without emitted commands; resumption is not implemented yet"
            .to_string();
    }

    let command_names = commands
        .iter()
        .map(workflow_command_name)
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "workflow task suspended with unsupported commands ({command_names}); this command set is not implemented yet"
    )
}

#[cfg(test)]
pub(super) fn all_commands_wait_for_signal(commands: &[WorkflowCommand]) -> bool {
    !commands.is_empty()
        && commands
            .iter()
            .all(|cmd| matches!(cmd, WorkflowCommand::WaitForSignal { .. }))
}

/// Whether a suspension batch parks as a signal wait.
///
/// The batch must hold at least one `WaitForSignal` or external-workflow op.
/// Every other command must be bookkeeping that parks no wait.
pub(super) fn should_requeue_signal_wait(commands: &[WorkflowCommand]) -> bool {
    if commands.is_empty() {
        return false;
    }

    let has_wait = commands.iter().any(|cmd| {
        matches!(
            cmd,
            WorkflowCommand::WaitForSignal { .. }
                | WorkflowCommand::SignalExternalWorkflow { .. }
                | WorkflowCommand::RequestCancelExternalWorkflow { .. }
                | WorkflowCommand::AwaitExternalWorkflow { .. }
        )
    });

    let only_wait_or_bookkeeping = commands.iter().all(|cmd| {
        matches!(
            cmd,
            WorkflowCommand::WaitForSignal { .. }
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

    has_wait && only_wait_or_bookkeeping
}

/// Whether `commands` is non-empty and holds only bookkeeping commands, which
/// park no wait.
pub(super) fn only_bookkeeping_commands(commands: &[WorkflowCommand]) -> bool {
    !commands.is_empty()
        && commands.iter().all(|cmd| {
            matches!(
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
        })
}

/// Whether this suspension batch is a durable mutex acquire (issue #691):
/// exactly one `AcquireMutex` command. Every other command is bookkeeping
/// that parks no wait, such as `ReleaseMutex`, `RecordMarker` or a side effect.
///
/// `AcquireMutex` is deliberately in NO extractor ignore-list. So a mixed
/// `AcquireMutex` + activity/timer/child/signal batch fails loud. It never
/// reaches the exclusive path of this predicate, and falls through to the
/// generic "unsupported commands" failure. The acquire is a SOLO durable
/// suspension, so the `MutexGranted` anchor lands at a clean resume cursor
/// for the positional replay matcher.
pub(super) fn should_handle_mutex_acquire(commands: &[WorkflowCommand]) -> bool {
    let mut acquire_count = 0usize;
    for cmd in commands {
        match cmd {
            WorkflowCommand::AcquireMutex { .. } => acquire_count += 1,
            WorkflowCommand::ReleaseMutex { .. }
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
            | WorkflowCommand::CancelTimer { .. } => {}
            _ => return false,
        }
    }
    acquire_count == 1
}

/// One `ScheduleActivity` command of a suspension batch, ready to enqueue.
#[derive(Debug, Clone)]
pub(super) struct ScheduledActivityCommand {
    pub(super) activity_id: ActivityExecId,
    pub(super) name: String,
    pub(super) input: serde_json::Value,
    pub(super) queue: String,
    pub(super) retry_policy_override: Option<crate::policy::RetryPolicy>,
    pub(super) start_to_close_override: Option<std::time::Duration>,
    /// Worker session this activity belongs to (issue #606). `None` for an
    /// ordinary activity dispatch.
    ///
    /// `build_activity_enqueue_plan` writes it to `harvest_task_queue.session_id`
    /// when `session_worker_id` is also set.
    pub(super) session_id: Option<crate::types::SessionId>,
    /// The session's host worker id (issue #606). When it is `Some`,
    /// `build_activity_enqueue_plan` hard-pins the task row to this worker
    /// through `sticky_worker_id` and `sticky_until`. `None` for a non-session
    /// activity.
    pub(super) session_worker_id: Option<String>,
    /// Per-call `schedule_to_start` override (issue #606), used only by the
    /// internal session-acquire dispatch. `None` for every ordinary
    /// activity.
    pub(super) schedule_to_start_override: Option<std::time::Duration>,
    /// Write the result through the `PayloadStore` (issue #1986).
    ///
    /// `build_activity_enqueue_plan` adds `RESULT_WRITER_HEADER` to the row.
    pub(super) result_writer: bool,
}

/// The `StartTimer` command that a timer suspension parks on.
#[derive(Debug, Clone)]
pub(super) struct StartedTimerCommand {
    pub(super) timer_id: TimerId,
    pub(super) duration_secs: u64,
}

/// One awaited `StartChildWorkflow` command of a suspension batch.
#[derive(Debug, Clone)]
pub(super) struct StartedChildWorkflowCommand {
    pub(super) child_id: ExecutionId,
    pub(super) workflow_name: String,
    pub(super) input: serde_json::Value,
}

/// The `ScheduleExternalActivity` command of an external-activity suspension.
#[derive(Debug, Clone)]
pub(super) struct ScheduledExternalActivityCommand {
    pub(super) activity_id: ActivityExecId,
    pub(super) token: ExternalActivityToken,
    pub(super) name: String,
    pub(super) input: serde_json::Value,
    pub(super) queue: String,
    pub(super) schedule_to_close_secs: u64,
}

/// A claimed workflow task with its execution and full replay history loaded.
///
/// `prepare_workflow_task_with_cache` builds it from a cache hit or a cold
/// load.
#[derive(Debug)]
pub(super) struct PreparedWorkflowTask {
    pub(super) execution: WorkflowExecution,
    pub(super) exec_id: ExecutionId,
    pub(super) history_events: Vec<WorkflowEvent>,
    pub(super) next_event_id: i32,
    pub(super) timers_fired: Vec<TimerId>,
    pub(super) signals_delivered: Vec<String>,
    /// `true` if the in-process LRU cache served the event history, so only
    /// delta events came from Postgres. `false` if the full history was
    /// loaded cold.
    pub(super) was_cache_hit: bool,
    /// Stored history bytes from the cold full load (issue #1804). `None` on
    /// a cache hit, which sums only the new events instead.
    pub(super) cold_history_bytes: Option<u64>,
    /// The byte mark taken with a warm cache entry (issue #1804).
    pub(super) cached_history_bytes: Option<crate::cache::HistoryBytesMark>,
    /// The event count of a warm cache entry. The next insert counts only
    /// the events after it.
    pub(super) cached_event_bytes: Option<crate::cache::EventBytes>,
    /// The resident state of a warm hit (issue #1798, issue #2007).
    pub(super) resident: crate::resident::Residency,
    /// Index in `history_events` of the first event after the cached
    /// snapshot. The resident workflow resumes with the events from here.
    pub(super) delta_start: usize,
    /// Whether this worker keeps workflows resident (issue #1798).
    pub(super) resident_enabled: bool,
    /// The outcome of the owner disk read on a memory miss (issue #2258).
    /// `None` when no disk read ran.
    pub(super) disk_outcome: Option<&'static str>,
}

/// What the persist of one workflow task needs: the task, the worker, the
/// next event id, sticky routing and the scheduled-run carryover.
///
/// `#[doc(hidden)]`: test support, not a semver-stable surface. It is `pub`
/// only so that an integration test can name
/// [`WorkflowTaskPersistence::new_for_test`]. That test drives
/// [`persist_workflow_continue_as_new`] directly (issue #1184).
///
/// [`persist_workflow_continue_as_new`]: super::persist_workflow_continue_as_new
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct WorkflowTaskPersistence<'a> {
    pub(super) task: &'a TaskQueueItem,
    pub(super) worker_id: &'a str,
    pub(super) exec_id: ExecutionId,
    pub(super) next_event_id: i32,
    /// Grace window for pinning follow-up tasks to the LRU cache of this
    /// worker. Zero disables sticky routing.
    pub(super) sticky_timeout: Duration,
    /// Decoded scheduled-carryover result from the `WorkflowStarted` event of
    /// this execution (issue #488).
    ///
    /// A `continue_as_new` continuation gets it verbatim, so
    /// `ctx.last_completion_result()` and `ctx.last_error()` survive the fork.
    /// The continuation is the same logical scheduled run. `None` for a run
    /// that is not scheduled. It is plaintext, because it comes from the
    /// decoded replay history.
    pub(super) carryover_result: Option<serde_json::Value>,
    /// The carryover error, with the same rules as `carryover_result`.
    pub(super) carryover_error: Option<String>,
    /// Nominal scheduled fire time from the `WorkflowStarted` event of this
    /// execution (issue #508). A `continue_as_new` continuation gets it
    /// verbatim, so `ctx.scheduled_time()` survives the fork. `None` for a run
    /// that is not scheduled.
    pub(super) carryover_scheduled_time: Option<jiff::Timestamp>,
}

impl<'a> WorkflowTaskPersistence<'a> {
    /// Test-only constructor, so an integration test can drive
    /// [`persist_workflow_continue_as_new`] without the full dispatch cycle of
    /// this crate.
    ///
    /// `#[doc(hidden)]`: test support, not a semver-stable surface. It follows
    /// the convention of [`preload_failure_history`] and the other
    /// `#[doc(hidden)] pub` items of the `worker` module.
    ///
    /// [`persist_workflow_continue_as_new`]: super::persist_workflow_continue_as_new
    /// [`preload_failure_history`]: super::preload_failure_history
    #[doc(hidden)]
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub const fn new_for_test(
        task: &'a TaskQueueItem,
        worker_id: &'a str,
        exec_id: ExecutionId,
        next_event_id: i32,
        sticky_timeout: Duration,
        carryover_result: Option<serde_json::Value>,
        carryover_error: Option<String>,
        carryover_scheduled_time: Option<jiff::Timestamp>,
    ) -> Self {
        Self {
            task,
            worker_id,
            exec_id,
            next_event_id,
            sticky_timeout,
            carryover_result,
            carryover_error,
            carryover_scheduled_time,
        }
    }

    /// Builds a sticky hint bound to this worker, or `None` when sticky routing
    /// is disabled (timeout == 0).
    pub(super) const fn sticky_hint(&self) -> Option<queue::StickyHint<'a>> {
        if self.sticky_timeout.is_zero() {
            None
        } else {
            Some(queue::StickyHint::new(self.worker_id, self.sticky_timeout))
        }
    }
}

/// What the persist of a suspension needs beyond the commands themselves.
#[derive(Debug, Clone)]
pub(super) struct SuspendedWorkflowContext<'a> {
    pub(super) execution: &'a WorkflowExecution,
    pub(super) persistence: WorkflowTaskPersistence<'a>,
    /// Handle for the `harvest.workflow.execute` span that is still open.
    /// Producer spans (`activity.schedule`, `child_workflow.start`) use this as
    /// their explicit parent so they are nested inside the executor cycle.
    pub(super) execute_span: &'a tracing::Span,
    /// External-op ids resolved inline this cycle (issue #678/#1034). It is
    /// non-empty for a mixed-suspension shape whose same-shard external op
    /// (`signal_external_workflow` / `request_cancel_external_workflow`) resolved
    /// INLINE this decision cycle. It is empty for a pure suspension. The
    /// arm-level self-wake in the `Suspended` arm of [`persist_workflow_outcome`]
    /// consumes it to re-pend the parked task at once (#1034). The timer shape
    /// also passes it to [`persist_started_timer`]. There it only sets the
    /// `mixed_signal_suspension` stamp that the arm-level wake re-pends. It
    /// does not self-wake there.
    ///
    /// [`persist_workflow_outcome`]: super::outcome::persist_workflow_outcome
    /// [`persist_started_timer`]: super::suspension::persist_started_timer
    pub(super) resolved_inline_external: ResolvedExternalIds,
}

/// What the persist of the detached child spawns of a batch needs.
#[derive(Clone, Copy)]
pub(super) struct DetachedSpawnPersistence<'a> {
    pub(super) registry: &'a HandlerRegistry,
    pub(super) parent_execution: &'a WorkflowExecution,
    pub(super) execute_span: &'a tracing::Span,
    /// The fairness key of the parent task (issue #1976).
    pub(super) parent_fairness_key: Option<&'a str>,
    /// The EXPLICIT context-local router this placement was resolved against,
    /// if any (issue #1263 items 11/15/17). See `effective_placement_router`.
    pub(super) resolved_router: Option<&'a crate::shard::ShardRouter>,
}

impl DetachedSpawnPersistence<'_> {
    /// Creates the child execution of each `SpawnDetachedChildWorkflow` in
    /// `commands`, inside the transaction of `conn`.
    ///
    /// # Errors
    ///
    /// Returns the error of `create_detached_child_executions`.
    pub(super) async fn persist(
        self,
        conn: &mut AsyncPgConnection,
        commands: &[WorkflowCommand],
    ) -> HarvestResult<()> {
        create_detached_child_executions(
            conn,
            self.registry,
            self.parent_execution,
            commands,
            self.execute_span,
            self.parent_fairness_key,
            self.resolved_router,
        )
        .await
    }
}

/// Builds the complete ordered event list for a suspension batch by iterating
/// `commands` in emission order.
///
/// For each command:
/// - `RecordMarker` → `MarkerRecorded`
/// - `SpawnDetachedChildWorkflow` → `ChildWorkflowSpawnedDetached`
/// - Any other command → whatever `branch_event(cmd)` returns (`None` = skip)
///
/// The sequential cursor of the replay engine needs the exact command emission
/// order. `match_detached_child_spawn` and all branch-event matchers use a
/// strict position-based cursor. So `ChildWorkflowSpawnedDetached` events must
/// appear at the same relative position as their `SpawnDetachedChildWorkflow`
/// commands. They must not always come before the branch events.
///
/// Suspension paths without branch events (signal-wait, activity-wait) call this
/// through `pre_suspension_events_from_commands`. Paths with branch events
/// (schedule-activity, start-timer, start-child-workflow, schedule-external)
/// pass a closure that emits the event for each matching command type.
pub(super) fn build_suspension_events<F>(
    commands: &[WorkflowCommand],
    timer_events: &mut [Option<WorkflowEvent>],
    mut branch_event: F,
) -> Vec<WorkflowEvent>
where
    F: FnMut(&WorkflowCommand) -> Option<WorkflowEvent>,
{
    build_suspension_events_multi(commands, timer_events, |cmd| {
        branch_event(cmd).into_iter().collect()
    })
}

/// [`build_suspension_events`] for callers whose branch mapping can produce
/// **more than one** event at the position of a single command. These are the
/// terminal abandoned-dispatch records of issue #952. Each pairs a
/// `ChildWorkflowStarted`/`ActivityScheduled` with its synthetic terminal.
///
/// Ordering is the whole point of routing both callers through one walker. The
/// replay matcher is strictly positional. So the events of each command must
/// land at the emission position of that command. They interleave with the
/// markers, side effects, detached spawns and timer-lifecycle events around them.
pub(super) fn build_suspension_events_multi<F>(
    commands: &[WorkflowCommand],
    timer_events: &mut [Option<WorkflowEvent>],
    mut branch_events: F,
) -> Vec<WorkflowEvent>
where
    F: FnMut(&WorkflowCommand) -> Vec<WorkflowEvent>,
{
    commands
        .iter()
        .enumerate()
        .flat_map(|(i, cmd)| match cmd {
            WorkflowCommand::RecordMarker { name, details } => {
                vec![WorkflowEvent::MarkerRecorded {
                    name: name.clone(),
                    details: details.clone(),
                }]
            }
            WorkflowCommand::RecordSideEffect { kind, name, value } => {
                vec![WorkflowEvent::SideEffectRecorded {
                    kind: *kind,
                    name: name.clone(),
                    value: value.clone(),
                }]
            }
            WorkflowCommand::SpawnDetachedChildWorkflow {
                child_id,
                workflow_name,
                input,
                parent_close_policy,
            } => vec![WorkflowEvent::ChildWorkflowSpawnedDetached {
                child_id: *child_id,
                workflow_name: workflow_name.clone(),
                input: input.clone(),
                parent_close_policy: *parent_close_policy,
            }],
            // Cancellable/renewable timer bookkeeping (issue #768). The
            // DB-mutation phase (`plan_timer_lifecycle`) resolves a
            // `TimerStarted` / `TimerCancelled` event. It goes here, at the
            // emission position of the `ArmTimer` / `CancelTimer` command, like
            // `ChildWorkflowSpawnedDetached` above. So the strictly positional
            // `match_timer_arm` of `replay` sees the order the live cycle
            // emitted. Do not append these at the END of the batch. That
            // order ND-blocks a `start_timer` + `side_effect` same-cycle run.
            WorkflowCommand::ArmTimer { .. } | WorkflowCommand::CancelTimer { .. } => timer_events
                .get_mut(i)
                .and_then(Option::take)
                .into_iter()
                .collect(),
            other => branch_events(other),
        })
        .collect()
}

/// What [`persist_terminal_outcome_commands`] does with one command drained in a
/// **terminal** decision cycle (issue #952).
///
/// The classification is **exhaustive**. A hand-kept allowlist drops each
/// command kind that it does not name, such as `StartChildWorkflow` or
/// `ScheduleActivity`. That command vanishes with no event, no row and no log
/// line (issue #952). A new
/// `WorkflowCommand` variant is a compile error here until someone states what
/// a terminal cycle does with it.
///
/// [`persist_terminal_outcome_commands`]: super::outcome::persist_terminal_outcome_commands
///
/// | Policy | Meaning |
/// | --- | --- |
/// | [`PreTerminalEvent`](Self::PreTerminalEvent) | appended to `harvest_events` by the pre-terminal batch builder |
/// | [`SidePath`](Self::SidePath) | persisted outside `harvest_events` (a column, a table, a row mutation, a notify) |
/// | [`AbandonedDispatch`](Self::AbandonedDispatch) | dispatched work the failing cycle abandoned — recorded as its `*Started`/`*Scheduled` event plus a synthetic terminal |
/// | [`NoRecord`](Self::NoRecord) | deliberately records nothing, for the stated reason |
/// | [`Unreachable`](Self::Unreachable) | cannot appear in a drained terminal batch |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalCommandPolicy {
    /// Turned into a `harvest_events` row by
    /// [`terminal_pre_outcome_events_from_commands`], at the command's own
    /// emission position.
    ///
    /// [`terminal_pre_outcome_events_from_commands`]: super::abandoned_dispatch::terminal_pre_outcome_events_from_commands
    PreTerminalEvent,
    /// Durably persisted somewhere other than `harvest_events`; the `&str` names
    /// the function that owns it.
    SidePath(&'static str),
    /// Awaited work the cycle dispatched and then abandoned by failing before it
    /// could suspend (issue #952). Recorded by
    /// [`abandoned_dispatch_events`] as the `*Started`/`*Scheduled` event the
    /// suspension path would have written, immediately followed by a synthetic
    /// terminal carrying [`crate::event::ABANDONED_DISPATCH_REASON`].
    ///
    /// [`abandoned_dispatch_events`]: super::abandoned_dispatch::abandoned_dispatch_events
    AbandonedDispatch,
    /// Nothing is recorded, for the stated reason. Every entry here records
    /// nothing on the **suspension** path either, or has no durable footprint to
    /// reconstruct. No entry is an oversight.
    NoRecord(&'static str),
    /// Cannot appear in a drained terminal batch, for the stated reason.
    Unreachable(&'static str),
}

/// Dense index of `cmd`'s variant, used only to prove the terminal-policy audit
/// table covers **every** `WorkflowCommand` (issue #952, AC4).
///
/// Exhaustive and dense by construction: a new variant is a compile error here.
/// `every_workflow_command_variant_is_classified` asserts that the table indices
/// are exactly `0..WORKFLOW_COMMAND_VARIANTS`. Without this, the audit test
/// could only compare the table against a hand-written literal. A new variant
/// would not move that literal, so the table would silently stop covering it.
#[cfg(test)]
pub(super) const fn workflow_command_variant_index(cmd: &WorkflowCommand) -> usize {
    match cmd {
        WorkflowCommand::ScheduleActivity { .. } => 0,
        WorkflowCommand::WaitForActivity { .. } => 1,
        WorkflowCommand::StartTimer { .. } => 2,
        WorkflowCommand::StartChildWorkflow { .. } => 3,
        WorkflowCommand::RecordMarker { .. } => 4,
        WorkflowCommand::RecordSideEffect { .. } => 5,
        WorkflowCommand::ScheduleExternalActivity { .. } => 6,
        WorkflowCommand::WaitForSignal { .. } => 7,
        WorkflowCommand::Complete { .. } => 8,
        WorkflowCommand::Fail { .. } => 9,
        WorkflowCommand::ContinueAsNew { .. } => 10,
        WorkflowCommand::RunLocalActivity { .. } => 11,
        WorkflowCommand::RecordUpdateResult { .. } => 12,
        WorkflowCommand::UpsertSearchAttributes { .. } => 13,
        WorkflowCommand::SetCurrentDetails { .. } => 14,
        WorkflowCommand::PublishProgress { .. } => 15,
        WorkflowCommand::RecordLog { .. } => 16,
        WorkflowCommand::SpawnDetachedChildWorkflow { .. } => 17,
        WorkflowCommand::SignalExternalWorkflow { .. } => 18,
        WorkflowCommand::RequestCancelExternalWorkflow { .. } => 19,
        WorkflowCommand::AwaitExternalWorkflow { .. } => 20,
        WorkflowCommand::CancelRaceLosers { .. } => 21,
        WorkflowCommand::ArmTimer { .. } => 22,
        WorkflowCommand::CancelTimer { .. } => 23,
        WorkflowCommand::AcquireMutex { .. } => 24,
        WorkflowCommand::ReleaseMutex { .. } => 25,
        WorkflowCommand::PublishDurableProgress { .. } => 26,
    }
}

/// Number of `WorkflowCommand` variants, as indexed by
/// [`workflow_command_variant_index`].
#[cfg(test)]
pub(super) const WORKFLOW_COMMAND_VARIANTS: usize = 27;

impl TerminalCommandPolicy {
    /// Discriminant label for the AC4 audit table. The table states the
    /// EXPECTED policy of each variant without the long prose reason strings.
    /// So it does not derive the expectation from the function under test,
    /// which would make the row tautological.
    #[cfg(test)]
    pub(crate) const fn kind(self) -> &'static str {
        match self {
            Self::PreTerminalEvent => "pre-terminal-event",
            Self::SidePath(_) => "side-path",
            Self::AbandonedDispatch => "abandoned-dispatch",
            Self::NoRecord(_) => "no-record",
            Self::Unreachable(_) => "unreachable",
        }
    }
}

/// Whether `cmd` is the release of a dropped session (issue #2193).
fn is_drop_release(cmd: &WorkflowCommand) -> bool {
    matches!(
        cmd,
        WorkflowCommand::ScheduleActivity { name, .. }
            if name == crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME
    )
}

/// Drops the release of a dropped session from a suspension that has a
/// dedicated persist path (issue #2193).
///
/// An inline local activity, a mutex acquire and an external activity each
/// refuse a batch that holds another activity. The release is a cleanup, so
/// the cycle discards it. The workflow wakes and replays the body. The
/// dropped session drops again, and the next suspension issues the release.
pub(super) fn discard_drop_release_for_dedicated_shape(
    outcome: WorkflowOutcome,
) -> WorkflowOutcome {
    match outcome {
        WorkflowOutcome::Suspended { mut commands }
            if commands.iter().any(|c| {
                matches!(
                    c,
                    WorkflowCommand::RunLocalActivity { .. }
                        | WorkflowCommand::AcquireMutex { .. }
                        | WorkflowCommand::ScheduleExternalActivity { .. }
                )
            }) =>
        {
            commands.retain(|c| !is_drop_release(c));
            WorkflowOutcome::Suspended { commands }
        }
        other => other,
    }
}

/// The terminal-cycle policy for `cmd`. See [`TerminalCommandPolicy`].
///
/// Exhaustive by construction (no `_` arm): this is the AC4 audit of issue #952
/// as a compile-time invariant rather than a comment that can rot.
pub fn terminal_command_policy(cmd: &WorkflowCommand) -> TerminalCommandPolicy {
    // A dropped session's release (issue #2193) is a `ScheduleActivity` that
    // no body awaits. The match below stays exhaustive for every other command.
    if is_drop_release(cmd) {
        return TerminalCommandPolicy::NoRecord(
            "no body awaits a drop release, and the broken-session scanner reaps the \
             session of a run that ends. A suspension records it. A terminal cycle \
             would only add an abandoned pair that replay must skip",
        );
    }
    match cmd {
        // Recorded as pre-terminal events, in command-emission order.
        WorkflowCommand::RecordMarker { .. }
        | WorkflowCommand::RecordSideEffect { .. }
        | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
        | WorkflowCommand::ArmTimer { .. }
        | WorkflowCommand::CancelTimer { .. } => TerminalCommandPolicy::PreTerminalEvent,

        // Dispatched work abandoned by the failing cycle (issue #952).
        // Each is real work. Had the cycle suspended, other subsystems would
        // see it as a child execution row or a task-queue row. Recording them
        // keeps the audit trail honest about what the code did.
        WorkflowCommand::StartChildWorkflow { .. } | WorkflowCommand::ScheduleActivity { .. } => {
            TerminalCommandPolicy::AbandonedDispatch
        }

        // Persisted outside `harvest_events`.
        WorkflowCommand::RecordUpdateResult { .. } => {
            TerminalCommandPolicy::SidePath("persist_update_result_commands")
        }
        WorkflowCommand::UpsertSearchAttributes { .. } => {
            TerminalCommandPolicy::SidePath("persist_search_attrs_from_commands")
        }
        WorkflowCommand::SetCurrentDetails { .. } => {
            TerminalCommandPolicy::SidePath("persist_current_details_from_commands")
        }
        WorkflowCommand::RecordLog { .. } => {
            TerminalCommandPolicy::SidePath("persist_workflow_logs_from_commands")
        }
        WorkflowCommand::PublishProgress { .. } => {
            TerminalCommandPolicy::SidePath("notify_progress_from_commands")
        }
        WorkflowCommand::PublishDurableProgress { .. } => {
            TerminalCommandPolicy::SidePath("persist_durable_stream_from_commands")
        }
        WorkflowCommand::CancelRaceLosers { .. } => {
            TerminalCommandPolicy::SidePath("apply_race_loser_cancellations")
        }
        WorkflowCommand::ReleaseMutex { .. } => {
            // Event-less by design (#691). The terminal seal runs
            // `mutex::sweep_terminal_holder_and_wake`. It releases EVERY lock
            // this execution holds and wakes the new head-of-line of each freed
            // key. That is a superset of this command, and the only correct
            // behaviour for a run that is about to become terminal.
            TerminalCommandPolicy::SidePath("mutex::sweep_terminal_holder_and_wake")
        }

        // Deliberately unrecorded.
        WorkflowCommand::WaitForActivity { .. } => TerminalCommandPolicy::NoRecord(
            "a re-park of an activity already recorded (and already running): its \
             ActivityScheduled is in history and its terminal will be appended by the \
             activity's own completion path. The suspension path emits no event for it either",
        ),
        WorkflowCommand::WaitForSignal { .. } => TerminalCommandPolicy::NoRecord(
            "a signal wait creates no durable footprint and emits no event on any path — \
             the SignalReceived that resolves it is written by the sender",
        ),
        WorkflowCommand::StartTimer { .. } => TerminalCommandPolicy::NoRecord(
            "no positional replay needs it. `ArmTimer` (#768) records a TimerStarted here \
             because a cancellable timer's later cancel/reset must match POSITIONALLY against \
             it; a StartTimer suspension emits its TimerStarted only when it durably parks, \
             and this cycle never did — no harvest_timers row exists, and the sealed run \
             will never re-derive the wait",
        ),
        WorkflowCommand::RunLocalActivity { .. } => TerminalCommandPolicy::NoRecord(
            "a local activity runs INLINE in the worker's dispatch loop, which appends its \
             own LocalActivityScheduled/Completed/Failed/Exhausted events as it runs. One \
             still pending at terminal never entered that loop, so no attempt exists to record",
        ),
        WorkflowCommand::ScheduleExternalActivity { .. } => TerminalCommandPolicy::NoRecord(
            "the external-completion handshake (token issue + ActivityAwaitingExternal) is \
             what makes the dispatch real; the failing cycle performed none of it, and the \
             command is re-emitted on every re-park, so recording it here could also \
             duplicate an already-recorded dispatch",
        ),
        WorkflowCommand::SignalExternalWorkflow { .. }
        | WorkflowCommand::RequestCancelExternalWorkflow { .. }
        | WorkflowCommand::AwaitExternalWorkflow { .. } => TerminalCommandPolicy::NoRecord(
            "an outbound external op is requested and attempted in one transaction; the \
             failing cycle ran neither, so no signal/cancel/await left this execution. \
             Recording a *Requested event would claim an outbound side effect that never \
             happened, and its *Failed twin would need a reason_code outside the \
             documented vocabulary (issue #952 adds none)",
        ),
        WorkflowCommand::AcquireMutex { .. } => TerminalCommandPolicy::NoRecord(
            "an acquire records MutexGranted only when a grant is durable; an abandoned \
             acquire granted nothing and enqueued nothing",
        ),

        // Never present in a drained terminal batch.
        WorkflowCommand::Complete { .. } | WorkflowCommand::Fail { .. } => {
            TerminalCommandPolicy::Unreachable(
                "the context never pushes these: a workflow's return value reaches the \
                 worker as the executor's WorkflowOutcome, not as a command",
            )
        }
        WorkflowCommand::ContinueAsNew { .. } => TerminalCommandPolicy::Unreachable(
            "consumed by the executor into WorkflowOutcome::ContinuedAsNew; the terminal \
             persist path receives the outcome, and continue-as-new is not a failing cycle",
        ),
    }
}
