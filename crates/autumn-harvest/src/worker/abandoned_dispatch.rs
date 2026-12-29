//! Abandoned dispatches: the commands that a terminal outcome cancels before they run.

use super::commands::{
    TerminalCommandPolicy, build_suspension_events, build_suspension_events_multi,
    terminal_command_policy,
};
use crate::context::WorkflowCommand;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::executor::WorkflowOutcome;
use crate::schema::harvest_workflow_executions;
use crate::types::{ActivityExecId, ExecutionId};
use diesel::{ExpressionMethods, QueryDsl};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use std::collections::HashSet;

/// The child dispatches in a failing batch that must NOT be recorded (issue
/// #952). They are re-parks of children that genuinely started in an earlier
/// cycle.
///
/// Three sites re-emit `StartChildWorkflow` with an **existing** `child_id`, so
/// the worker can re-park without a duplicate child. They are the
/// `HistoryMatch::ChildInProgress` arm of `spawn_child_workflow_raw`, the
/// child-with-deadline race (#779), and the child dispatcher of `ctx.race()`
/// (#600). Recording that as an abandoned dispatch would append a second
/// `ChildWorkflowStarted`. It would also synthesise a failure for a child that
/// is still running. The suspension path answers the same question the same
/// way, by the presence of the child execution row. So this mirrors the
/// `existing_child_ids` of [`persist_all_started_child_workflows`].
///
/// [`persist_all_started_child_workflows`]: super::child_workflows::persist_all_started_child_workflows
#[derive(Debug, Default, Clone)]
pub struct AbandonedDispatchPlan {
    /// Child ids that already have an execution row: skip them.
    started_child_ids: HashSet<uuid::Uuid>,
    /// Dispatch ids this execution's history ALREADY records (issue #952).
    /// The row check above answers "did a child row get created". This answers
    /// the question the matcher asked: "is this dispatch already in history".
    /// The two can disagree: a retention sweep or a partial restore can remove
    /// the row while the `ChildWorkflowStarted` remains. This set makes sure
    /// that never produces a duplicate start and a synthetic failure for a
    /// running child. It also makes `ScheduleActivity` safe mechanically, not
    /// by the "fresh by construction" argument alone.
    recorded: RecordedDispatchIds,
    /// `false` for a non-failing terminal outcome, which keeps its pre-#952
    /// behaviour exactly (see [`AbandonedDispatchPlan::disabled`]).
    enabled: bool,
}

/// The dispatches an execution's recorded history already carries (issue #952).
///
/// Pure and cheap: one pass over the loaded history the worker already holds.
#[derive(Debug, Default, Clone)]
pub struct RecordedDispatchIds {
    pub(super) child_ids: HashSet<ExecutionId>,
    pub(super) activity_ids: HashSet<ActivityExecId>,
}

impl RecordedDispatchIds {
    /// Collect the ids of every dispatch already recorded in `history`.
    pub(crate) fn from_history(history: &[WorkflowEvent]) -> Self {
        let mut ids = Self::default();
        for event in history {
            match event {
                WorkflowEvent::ChildWorkflowStarted { child_id, .. } => {
                    ids.child_ids.insert(*child_id);
                }
                WorkflowEvent::ActivityScheduled { activity_id, .. } => {
                    ids.activity_ids.insert(*activity_id);
                }
                _ => {}
            }
        }
        ids
    }
}

impl AbandonedDispatchPlan {
    /// A plan that records nothing — used for `Completed` / `ContinuedAsNew`.
    ///
    /// Issue #952 is scoped to *failing* cycles on purpose. Strict replay
    /// verifies a completed history in full. A synthetic terminal injected
    /// there would resolve a branch that the live cycle left parked. It could
    /// flip a `select!` on the next replay of a healthy run. A failing history
    /// carries a transparent terminal-failure tail, which makes the same
    /// records safe there.
    pub(crate) fn disabled() -> Self {
        Self {
            started_child_ids: HashSet::new(),
            recorded: RecordedDispatchIds::default(),
            enabled: false,
        }
    }

    /// Resolves the dedup set for the batch of a failing cycle.
    ///
    /// One query finds which `StartChildWorkflow` ids already have an execution
    /// row. A batch with no child dispatch sends no query.
    ///
    /// # Errors
    ///
    /// Returns a database error when the query fails.
    #[cfg(feature = "db")]
    pub(super) async fn resolve(
        conn: &mut AsyncPgConnection,
        commands: &[WorkflowCommand],
        recorded: RecordedDispatchIds,
    ) -> HarvestResult<Self> {
        let child_ids: Vec<uuid::Uuid> = commands
            .iter()
            .filter_map(|cmd| match cmd {
                WorkflowCommand::StartChildWorkflow { child_id, .. } => Some(child_id.as_uuid()),
                _ => None,
            })
            .collect();
        let started_child_ids = if child_ids.is_empty() {
            HashSet::new()
        } else {
            harvest_workflow_executions::table
                .filter(harvest_workflow_executions::id.eq_any(&child_ids))
                .select(harvest_workflow_executions::id)
                .load::<uuid::Uuid>(conn)
                .await
                .map_err(crate::error::database_error)?
                .into_iter()
                .collect()
        };
        Ok(Self {
            started_child_ids,
            recorded,
            enabled: true,
        })
    }

    /// Test constructor: a failing cycle whose listed child ids already exist.
    #[cfg(test)]
    pub(super) fn with_started_children(started: impl IntoIterator<Item = uuid::Uuid>) -> Self {
        Self {
            started_child_ids: started.into_iter().collect(),
            recorded: RecordedDispatchIds::default(),
            enabled: true,
        }
    }

    /// Test constructor: a failing cycle whose history already records the
    /// given dispatches.
    #[cfg(test)]
    pub(super) fn with_recorded_history(history: &[WorkflowEvent]) -> Self {
        Self {
            started_child_ids: HashSet::new(),
            recorded: RecordedDispatchIds::from_history(history),
            enabled: true,
        }
    }
}

/// Whether this terminal outcome records the dispatches it abandoned (issue
/// #952).
///
/// **Failing cycles only.** A completed (or continue-as-new) cycle keeps its
/// pre-#952 behaviour byte for byte. Strict replay verifies its history in full.
/// A synthetic terminal there would resolve a branch that the live cycle left
/// parked. It could flip a `select!` on the next replay of a healthy run. The
/// history of a failing cycle carries a transparent terminal-failure tail,
/// which makes the same records safe.
pub(super) const fn records_abandoned_dispatches(outcome: &WorkflowOutcome) -> bool {
    matches!(outcome, WorkflowOutcome::Failed { .. })
}

/// Whether a `ContinuedAsNew` outcome is exempt from the history hard cap
/// (issue #1409, PR #1679).
///
/// A genuine continuation escapes onto a fresh successor row, so the
/// predecessor's own cap is moot -- but only when it carries no
/// abandoned-dispatch-eligible command. A redirect to `WorkflowFailed` can
/// append issue #952's synthetic pair onto this SAME row, so the exemption
/// does not extend there. `resolved_abandoned_dispatch_event_count` is the
/// caller's pre-dedup upper bound (see [`terminal_history_event_count`]'s
/// doc): nonzero here means the batch has at least one such command.
///
/// [`terminal_history_event_count`]: super::outcome::terminal_history_event_count
pub(super) const fn continue_as_new_exempt_from_history_cap(
    outcome: &WorkflowOutcome,
    resolved_abandoned_dispatch_event_count: u64,
) -> bool {
    matches!(outcome, WorkflowOutcome::ContinuedAsNew { .. })
        && resolved_abandoned_dispatch_event_count == 0
}

/// The events recording one dispatch a failing cycle abandoned (issue #952), or
/// an empty vec when this command is not an abandoned dispatch.
///
/// The pair is `*Started`/`*Scheduled`, which is what the code asked for. So a
/// post-mortem sees the children and activities that the failing cycle
/// dispatched. The matching terminal follows at once. So replay RESOLVES the
/// branch, and does not park forever on work that can never arrive. Both are
/// existing `WorkflowEvent` variants (issue #952 adds none). Both use the same
/// untyped/`non_retryable` shape that [`apply_race_loser_cancellations`]
/// uses for its synthetic terminals.
///
/// No metric is emitted: nothing was enqueued and nothing ran. Counting an
/// activity or child failure here would inflate failure rates with work that
/// never existed.
///
/// [`apply_race_loser_cancellations`]: super::timer_lifecycle::apply_race_loser_cancellations
pub(super) fn abandoned_dispatch_events(
    cmd: &WorkflowCommand,
    plan: &AbandonedDispatchPlan,
) -> Vec<WorkflowEvent> {
    if !plan.enabled || terminal_command_policy(cmd) != TerminalCommandPolicy::AbandonedDispatch {
        return Vec::new();
    }
    match cmd {
        WorkflowCommand::StartChildWorkflow {
            child_id,
            workflow_name,
            input,
            ..
        } => {
            if plan.started_child_ids.contains(&child_id.as_uuid())
                || plan.recorded.child_ids.contains(child_id)
            {
                // A re-park of a child that genuinely started earlier — its row
                // exists, or its `ChildWorkflowStarted` is already in history.
                return Vec::new();
            }
            vec![
                WorkflowEvent::ChildWorkflowStarted {
                    child_id: *child_id,
                    workflow_name: workflow_name.clone(),
                    input: input.clone(),
                },
                WorkflowEvent::ChildWorkflowFailed {
                    child_id: *child_id,
                    error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
                    error_type: None,
                    details: None,
                    non_retryable: Some(true),
                },
            ]
        }
        WorkflowCommand::ScheduleActivity {
            activity_id,
            name,
            input,
            queue,
            ..
        } => {
            // Fresh by construction. Only two sites push `ScheduleActivity`:
            // the `HistoryMatch::NoMatch` arm of `execute_activity`, and the
            // `is_new` branch of the `ctx.race()` dispatcher. An activity
            // scheduled in an earlier cycle re-parks with `WaitForActivity`
            // (classified `NoRecord` by `terminal_command_policy`). The history
            // check below makes that mechanical, not an argument. A future
            // emitter that re-emits a recorded dispatch cannot double-write its
            // `ActivityScheduled`.
            if plan.recorded.activity_ids.contains(activity_id) {
                return Vec::new();
            }
            vec![
                WorkflowEvent::ActivityScheduled {
                    activity_id: *activity_id,
                    name: name.clone(),
                    input: input.clone(),
                    queue: queue.clone(),
                    result_cap: None,
                },
                WorkflowEvent::ActivityFailed {
                    activity_id: *activity_id,
                    error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
                    attempt: 1,
                    error_type: "Error".to_string(),
                    non_retryable: true,
                    details: None,
                },
            ]
        }
        _ => Vec::new(),
    }
}

/// Pre-terminal events for a terminal cycle. These are the bookkeeping events
/// that [`pre_suspension_events_from_commands`] collects. A **failing** cycle
/// adds the abandoned-dispatch records of issue #952. Every event sits at the
/// emission position of its own command.
pub(super) fn terminal_pre_outcome_events_from_commands(
    commands: &[WorkflowCommand],
    timer_events: &mut [Option<WorkflowEvent>],
    plan: &AbandonedDispatchPlan,
) -> Vec<WorkflowEvent> {
    if !plan.enabled {
        // A completed / continue-as-new cycle keeps its pre-#952 behaviour. It
        // drops any dispatch left in the batch, but never SILENTLY: issue #952
        // exists to end that failure mode. One line per cycle names what was
        // dropped. An operator sees it in the logs, although the event log
        // stays unchanged for this outcome on purpose.
        let dropped = abandoned_dispatch_event_count(commands) / 2;
        if dropped > 0 {
            tracing::warn!(
                dropped_dispatches = dropped,
                "terminal cycle completed with dispatched work still pending; the dispatches \
                 are not recorded (issue #952 records them only for FAILING cycles, where the \
                 history's terminal-failure tail makes the synthetic terminals safe)"
            );
        }
    }
    build_suspension_events_multi(commands, timer_events, |cmd| {
        abandoned_dispatch_events(cmd, plan)
    })
}

/// Upper bound on the events [`abandoned_dispatch_events`] appends, counted
/// **before** the dedup: every dispatch command scores `+2`.
///
/// The `!enabled` warn line uses it, because nothing is deduped when nothing
/// is recorded. It is also the pre-dedup half of
/// [`abandoned_dispatch_event_count_resolved`], which the history hard-cap
/// preflight uses.
pub(super) fn abandoned_dispatch_event_count(commands: &[WorkflowCommand]) -> u64 {
    u64::try_from(
        commands
            .iter()
            .filter(|cmd| terminal_command_policy(cmd) == TerminalCommandPolicy::AbandonedDispatch)
            .count()
            .saturating_mul(2),
    )
    .unwrap_or(u64::MAX)
}

/// Exactly the events a FAILING cycle's [`abandoned_dispatch_events`] will
/// append, for the history hard-cap preflight.
///
/// It resolves the same dedup as persistence. It skips a child that already
/// has an execution row, and a dispatch that the history already records.
/// Over-counting here is NOT the safe direction that it is for
/// `timer_lifecycle_event_count`. Breaching the cap dead-letters the execution
/// and replaces its real failure with a history-cap error. So a workflow that
/// re-parks many started children could be terminally mis-routed. The cause
/// would be events that were never going to be appended.
///
/// Persistence re-resolves under the execution row lock. A concurrent attempt
/// can start a child in between, so that dedup set can only be a superset of
/// this one. The count stays an upper bound, but of what is written, not of
/// the whole batch.
///
/// # Errors
///
/// Returns a database error when the child-row query fails.
#[cfg(feature = "db")]
pub(super) async fn abandoned_dispatch_event_count_resolved(
    conn: &mut AsyncPgConnection,
    commands: &[WorkflowCommand],
    recorded: RecordedDispatchIds,
) -> HarvestResult<u64> {
    if abandoned_dispatch_event_count(commands) == 0 {
        return Ok(0);
    }
    let plan = AbandonedDispatchPlan::resolve(conn, commands, recorded).await?;
    Ok(abandoned_dispatch_event_count_for_plan(commands, &plan))
}

/// The counting half of [`abandoned_dispatch_event_count_resolved`], split out
/// so the "the preflight counts exactly what persistence appends" invariant is
/// testable without a database.
pub(super) fn abandoned_dispatch_event_count_for_plan(
    commands: &[WorkflowCommand],
    plan: &AbandonedDispatchPlan,
) -> u64 {
    let total: usize = commands
        .iter()
        .map(|cmd| abandoned_dispatch_events(cmd, plan).len())
        .sum();
    u64::try_from(total).unwrap_or(u64::MAX)
}

/// Collects `MarkerRecorded`, `SideEffectRecorded`, `ChildWorkflowSpawnedDetached`
/// and interleaved timer-lifecycle events (issue #768), in command emission order.
/// It serves suspension paths with no branch-specific events (signal-wait park,
/// activity-wait park). `timer_events` is the DB-mutation plan from
/// [`plan_timer_lifecycle`].
///
/// [`plan_timer_lifecycle`]: super::timer_lifecycle::plan_timer_lifecycle
pub(super) fn pre_suspension_events_from_commands(
    commands: &[WorkflowCommand],
    timer_events: &mut [Option<WorkflowEvent>],
) -> Vec<WorkflowEvent> {
    build_suspension_events(commands, timer_events, |_| None)
}
