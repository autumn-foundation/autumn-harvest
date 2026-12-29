//! How a fork resolves each activity that it schedules, and which commands
//! a recorded fork refuses.
//!
//! They read only event histories, so every backend shares them.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Value;

use crate::context::WorkflowCommand;
use crate::event::{ForkEffects, WorkflowEvent};
use crate::types::ActivityExecId;

use super::request::ERROR_TYPE_FORK_EFFECT_UNAVAILABLE;
use super::{fork_marker, own_override_indices};

/// The first command in `commands` that recorded mode cannot serve.
///
/// Returns the command name. A recorded fork fails before such a command
/// runs. The match has no catch-all, so a new command kind needs a decision.
#[must_use]
pub fn live_effect_refusal(commands: &[WorkflowCommand]) -> Option<&'static str> {
    commands.iter().find_map(|command| match command {
        WorkflowCommand::RunLocalActivity { .. } => Some("RunLocalActivity"),
        WorkflowCommand::StartChildWorkflow { .. } => Some("StartChildWorkflow"),
        WorkflowCommand::SpawnDetachedChildWorkflow { .. } => Some("SpawnDetachedChildWorkflow"),
        WorkflowCommand::ScheduleExternalActivity { .. } => Some("ScheduleExternalActivity"),
        WorkflowCommand::SignalExternalWorkflow { .. } => Some("SignalExternalWorkflow"),
        WorkflowCommand::RequestCancelExternalWorkflow { .. } => {
            Some("RequestCancelExternalWorkflow")
        }
        // A successor run holds no fork marker, so it would run live.
        WorkflowCommand::ContinueAsNew { .. } => Some("ContinueAsNew"),
        // A production mutex key is shared with live runs. A what-if fork
        // must not block them.
        WorkflowCommand::AcquireMutex { .. } => Some("AcquireMutex"),
        // A remote activity is served from the record at schedule time.
        WorkflowCommand::ScheduleActivity { .. }
        | WorkflowCommand::WaitForActivity { .. }
        | WorkflowCommand::StartTimer { .. }
        | WorkflowCommand::RecordMarker { .. }
        | WorkflowCommand::RecordSideEffect { .. }
        | WorkflowCommand::WaitForSignal { .. }
        | WorkflowCommand::Complete { .. }
        | WorkflowCommand::Fail { .. }
        | WorkflowCommand::RecordUpdateResult { .. }
        | WorkflowCommand::UpsertSearchAttributes { .. }
        | WorkflowCommand::SetCurrentDetails { .. }
        | WorkflowCommand::PublishProgress { .. }
        | WorkflowCommand::PublishDurableProgress { .. }
        | WorkflowCommand::RecordLog { .. }
        | WorkflowCommand::AwaitExternalWorkflow { .. }
        | WorkflowCommand::CancelRaceLosers { .. }
        | WorkflowCommand::ArmTimer { .. }
        | WorkflowCommand::CancelTimer { .. }
        | WorkflowCommand::ReleaseMutex { .. } => None,
    })
}

/// The effect in one decision `outcome` that recorded mode cannot serve.
///
/// A suspended decision carries its commands in `outcome`. Any other outcome
/// carries them in `pending`. A continue-as-new outcome is itself refused.
#[must_use]
pub fn recorded_outcome_refusal(
    outcome: &crate::executor::WorkflowOutcome,
    pending: &[WorkflowCommand],
) -> Option<&'static str> {
    match outcome {
        crate::executor::WorkflowOutcome::ContinuedAsNew { .. } => Some("ContinueAsNew"),
        crate::executor::WorkflowOutcome::Suspended { commands } => live_effect_refusal(commands),
        _ => live_effect_refusal(pending),
    }
}

/// What a fork does with one activity that it just scheduled.
#[derive(Debug, Clone)]
pub enum ForkResolution {
    /// The activity runs as usual.
    Run,
    /// The fork appends this terminal event. No worker runs the activity.
    Serve(WorkflowEvent),
    /// The activity stays pending and never runs. The source cancelled it as
    /// a race loser, so a sibling branch wins again.
    Hold,
}

/// Resolve the fork activity `activity_id`. The caller knows the run is a fork.
///
/// The order is: a caller override, then (in recorded mode) the source
/// record with the same name, occurrence and input, then a non-retryable
/// [`ERROR_TYPE_FORK_EFFECT_UNAVAILABLE`] failure. A live fork runs an
/// activity with no override. An activity with an outcome runs as usual.
#[must_use]
pub fn resolve_activity(
    fork_events: &[WorkflowEvent],
    source_events: &[WorkflowEvent],
    activity_id: ActivityExecId,
) -> ForkResolution {
    if fork_events
        .iter()
        .any(|event| terminal_activity_id(event) == Some(activity_id))
    {
        return ForkResolution::Run;
    }
    let Some((name, occurrence, input)) = scheduled_occurrence(fork_events, |id| id == activity_id)
    else {
        return ForkResolution::Run;
    };
    if let Some(output) = override_for(fork_events, name, occurrence) {
        return ForkResolution::Serve(WorkflowEvent::ActivityCompleted {
            activity_id,
            output: output.clone(),
        });
    }
    let effects = fork_marker(fork_events).map_or(ForkEffects::Recorded, |(_, effects)| effects);
    if effects.is_live() {
        return ForkResolution::Run;
    }
    match recorded_terminal(source_events, name, occurrence, input) {
        Some(event) if is_race_loser(event) => ForkResolution::Hold,
        Some(event) if !is_synthetic(source_events, event) => {
            ForkResolution::Serve(rebind(event, activity_id))
        }
        _ => ForkResolution::Serve(unavailable(activity_id, name, occurrence)),
    }
}

/// Settle the race losers of one scheduling batch.
///
/// A held loser waits for its race to cancel it again. That needs the winner
/// of that race to wake the workflow. So a loser is held only when the fork
/// repeats the source race and its winner. Otherwise nothing would cancel the
/// loser, so it fails closed as unavailable. See [`held_for_its_winner`].
#[must_use]
pub fn settle_holds(
    fork_events: &[WorkflowEvent],
    source_events: &[WorkflowEvent],
    batch: Vec<(ActivityExecId, ForkResolution)>,
) -> Vec<(ActivityExecId, ForkResolution)> {
    let served = batch
        .iter()
        .filter(|(_, resolution)| matches!(resolution, ForkResolution::Serve(_)))
        .map(|(id, _)| *id)
        .collect::<HashSet<_>>();
    // Only a held loser reads the index, so a batch with no hold never builds it.
    let mut index = None;
    batch
        .into_iter()
        .map(|(id, resolution)| {
            if !matches!(resolution, ForkResolution::Hold) {
                return (id, resolution);
            }
            let index = index.get_or_insert_with(|| HoldIndex::of(fork_events, source_events));
            if held_for_its_winner(fork_events, source_events, index, id, &served) {
                return (id, resolution);
            }
            let settled = index
                .scheduled
                .in_fork(id)
                .map_or(ForkResolution::Hold, |(_, name, occurrence)| {
                    ForkResolution::Serve(unavailable(id, name, occurrence))
                });
            (id, settled)
        })
        .collect()
}

/// The indexes and memos that one [`settle_holds`] batch shares across its
/// held losers.
///
/// Every held loser of a race asks the same questions about the same
/// decision. Each answer is computed once per batch, so a batch of K losers
/// costs O(N + K) lookups, not O(K × N) scans.
struct HoldIndex<'a> {
    terminals: SourceTerminals,
    scheduled: ScheduledPositions<'a>,
    decisions: DecisionVerdicts,
    outcomes: RaceOutcomes,
    source_runs: DecisionRuns,
    fork_runs: DecisionRuns,
    /// Whether the fork timer started at each index has ended, by that index.
    timers_ended: HashMap<usize, bool>,
}

impl<'a> HoldIndex<'a> {
    fn of(fork_events: &'a [WorkflowEvent], source_events: &'a [WorkflowEvent]) -> Self {
        Self {
            terminals: SourceTerminals::of(source_events),
            scheduled: ScheduledPositions::of(fork_events, source_events),
            decisions: DecisionVerdicts::default(),
            outcomes: RaceOutcomes::default(),
            source_runs: DecisionRuns::default(),
            fork_runs: DecisionRuns::default(),
            timers_ended: HashMap::new(),
        }
    }
}

/// Whether the fork repeats the source race that `id` lost, and its winner
/// will wake the fork.
///
/// The fork decision must schedule the same commands as the source decision,
/// in the same order. Then each source branch maps to the fork command at the
/// same position. An override can change the code path, so a different
/// decision does not repeat the race. The source winner must be provable, see
/// [`source_race_winner`]. An activity winner must be served in this batch. A
/// timer winner must still be pending in the fork.
fn held_for_its_winner(
    fork_events: &[WorkflowEvent],
    source_events: &[WorkflowEvent],
    index: &mut HoldIndex<'_>,
    id: ActivityExecId,
    served: &HashSet<ActivityExecId>,
) -> bool {
    let Some((fork_index, name, occurrence)) = index.scheduled.in_fork(id) else {
        return false;
    };
    let Some(source_index) = index.scheduled.in_source(name, occurrence) else {
        return false;
    };
    let source_batch = index.source_runs.of(source_events, source_index);
    let fork_batch = index.fork_runs.of(fork_events, fork_index);
    let same_decision = source_batch.len() == fork_batch.len()
        && source_index - source_batch.start == fork_index - fork_batch.start
        && index.decisions.same_commands(
            &source_events[source_batch.clone()],
            source_batch.start,
            &fork_events[fork_batch.clone()],
            fork_batch.start,
        );
    if !same_decision {
        return false;
    }
    let Some(winner) = source_race_winner(
        source_events,
        &index.terminals,
        &mut index.outcomes,
        source_batch.clone(),
        source_index,
    ) else {
        return false;
    };
    let fork_winner = fork_batch.start + (winner - source_batch.start);
    match &fork_events[fork_winner] {
        WorkflowEvent::ActivityScheduled { activity_id, .. } => served.contains(activity_id),
        WorkflowEvent::TimerStarted { timer_id, .. } => !*index
            .timers_ended
            .entry(fork_winner)
            .or_insert_with(|| timer_ended(fork_events, fork_winner, timer_id)),
        _ => false,
    }
}

/// The [`decision_siblings`] runs of one history that a batch has found.
///
/// Every held loser of a race sits in the same run. Without the memo, each of
/// K losers walks its run of K commands again, so a batch costs K × K steps.
#[derive(Default)]
struct DecisionRuns {
    /// The end of each run found so far, keyed by its start.
    by_start: BTreeMap<usize, usize>,
}

impl DecisionRuns {
    /// The run of command events that holds the command at `index`.
    ///
    /// Maximal runs do not overlap. So the run with the last start at or
    /// before `index` holds `index` when its end is past `index`.
    fn of(&mut self, events: &[WorkflowEvent], index: usize) -> std::ops::Range<usize> {
        if let Some((&start, &end)) = self.by_start.range(..=index).next_back()
            && index < end
        {
            return start..end;
        }
        let run = decision_siblings(events, index);
        self.by_start.insert(run.start, run.end);
        run
    }
}

/// The command comparison of each decision pair that one batch has checked.
///
/// Every held loser of a race sits in the same decision. Without the memo,
/// each of K losers compares the K commands again, so a batch costs K × K
/// input comparisons. With it, each decision pair costs one comparison.
#[derive(Default)]
struct DecisionVerdicts {
    /// The verdict, keyed by the start of the source run and of the fork run.
    by_start: HashMap<(usize, usize), bool>,
}

impl DecisionVerdicts {
    /// Whether the two runs schedule the same commands, in the same order.
    ///
    /// [`decision_siblings`] returns a maximal run of commands, so its start
    /// fixes its end. The start pair is therefore a complete key.
    fn same_commands(
        &mut self,
        source: &[WorkflowEvent],
        source_start: usize,
        fork: &[WorkflowEvent],
        fork_start: usize,
    ) -> bool {
        *self
            .by_start
            .entry((source_start, fork_start))
            .or_insert_with(|| {
                source
                    .iter()
                    .zip(fork)
                    .all(|(source, fork)| same_command(source, fork))
            })
    }
}

/// Whether two command events schedule the same work: the same activity name
/// and input, or the same timer id and duration.
fn same_command(source: &WorkflowEvent, fork: &WorkflowEvent) -> bool {
    match (source, fork) {
        (
            WorkflowEvent::ActivityScheduled {
                name: a, input: x, ..
            },
            WorkflowEvent::ActivityScheduled {
                name: b, input: y, ..
            },
        ) => a == b && x == y,
        (
            WorkflowEvent::TimerStarted {
                timer_id: a,
                duration_secs: x,
            },
            WorkflowEvent::TimerStarted {
                timer_id: b,
                duration_secs: y,
            },
        ) => a == b && x == y,
        _ => false,
    }
}

/// Whether the timer that `events[started]` started has fired or been
/// cancelled. Only later events count, so an earlier timer with the same id
/// does not.
fn timer_ended(events: &[WorkflowEvent], started: usize, timer_id: &crate::types::TimerId) -> bool {
    events[started + 1..].iter().any(|event| match event {
        WorkflowEvent::TimerFired { timer_id: done }
        | WorkflowEvent::TimerCancelled { timer_id: done } => done == timer_id,
        _ => false,
    })
}

/// The index of the `occurrence`-th `ActivityScheduled` event named `name`.
///
/// [`ScheduledPositions`] answers this in production. This scan is the
/// reference that its test checks it against.
#[cfg(test)]
fn nth_scheduled(events: &[WorkflowEvent], name: &str, occurrence: u32) -> Option<usize> {
    let mut seen = 0_u32;
    events.iter().position(|event| {
        let WorkflowEvent::ActivityScheduled {
            name: scheduled, ..
        } = event
        else {
            return false;
        };
        if scheduled != name {
            return false;
        }
        seen += 1;
        seen == occurrence
    })
}

/// The indices of the run of command events that holds `index`.
///
/// One decision appends its scheduled activities and started timers next to
/// each other.
fn decision_siblings(events: &[WorkflowEvent], index: usize) -> std::ops::Range<usize> {
    let is_command = |event: &WorkflowEvent| {
        matches!(
            event,
            WorkflowEvent::ActivityScheduled { .. } | WorkflowEvent::TimerStarted { .. }
        )
    };
    let start = events[..index]
        .iter()
        .rposition(|event| !is_command(event))
        .map_or(0, |before| before + 1);
    let end = events[index..]
        .iter()
        .position(|event| !is_command(event))
        .map_or(events.len(), |after| index + after);
    start..end
}

/// The source index of the provable winner of the race that the source loser
/// at `index` lost. `siblings` is the [`decision_siblings`] run of `index`.
///
/// A race schedules its branches in one decision. The source cancels a loser
/// only after a branch resolves. So the winner is a sibling whose outcome
/// comes before the loser terminal. A sibling of an enclosing join can also
/// resolve in that window. With more than one such sibling, the winner is not
/// provable, and the result is `None`.
fn source_race_winner(
    source_events: &[WorkflowEvent],
    terminals: &SourceTerminals,
    outcomes: &mut RaceOutcomes,
    siblings: std::ops::Range<usize>,
    index: usize,
) -> Option<usize> {
    let WorkflowEvent::ActivityScheduled {
        activity_id: loser, ..
    } = source_events.get(index)?
    else {
        return None;
    };
    let cancelled = terminals.first_terminal(*loser)?;
    // The ranked list is in resolve order, so the siblings that resolve
    // before the cancel are a prefix. The walk stops after two of them.
    let mut winners = outcomes
        .of_decision(source_events, terminals, siblings)
        .iter()
        .take_while(|(resolved, _)| *resolved < cancelled)
        .filter(|(_, sibling)| *sibling != index)
        .map(|(_, sibling)| *sibling);
    let winner = winners.next()?;
    winners.next().is_none().then_some(winner)
}

/// The siblings of each source decision that one batch has ranked by their
/// resolve position.
///
/// Every held loser of a race sits in the same decision. The resolve position
/// of a sibling does not depend on the loser that asks. Without the memo, each
/// of K losers walks the K siblings again, so a batch costs K × K lookups.
/// With it, each decision costs one walk and one sort.
#[derive(Default)]
struct RaceOutcomes {
    /// The `(resolve position, sibling index)` pairs of the siblings that
    /// resolve, in ascending order. The key is the start of the source run.
    by_start: HashMap<usize, Vec<(usize, usize)>>,
}

impl RaceOutcomes {
    /// The ranked siblings of the decision run `siblings`.
    ///
    /// [`decision_siblings`] returns a maximal run of commands, so its start
    /// fixes its end. The start is therefore a complete key.
    fn of_decision(
        &mut self,
        source_events: &[WorkflowEvent],
        terminals: &SourceTerminals,
        siblings: std::ops::Range<usize>,
    ) -> &[(usize, usize)] {
        self.by_start.entry(siblings.start).or_insert_with(|| {
            let mut ranked = siblings
                .filter_map(|sibling| {
                    resolved_at(source_events, terminals, sibling).map(|at| (at, sibling))
                })
                .collect::<Vec<_>>();
            ranked.sort_unstable();
            ranked
        })
    }
}

/// The source position where the command at `sibling` resolves, if it does.
///
/// An activity resolves at its first terminal that is not a race loser. A
/// timer resolves at its first fire after it starts. A cancelled timer lost,
/// so only a fired timer can win.
fn resolved_at(
    source_events: &[WorkflowEvent],
    terminals: &SourceTerminals,
    sibling: usize,
) -> Option<usize> {
    match &source_events[sibling] {
        WorkflowEvent::ActivityScheduled { activity_id, .. } => {
            terminals.first_outcome(*activity_id)
        }
        WorkflowEvent::TimerStarted { timer_id, .. } => source_events[sibling + 1..]
            .iter()
            .position(|event| {
                matches!(event, WorkflowEvent::TimerFired { timer_id: fired } if fired == timer_id)
            })
            .map(|after| sibling + 1 + after),
        _ => None,
    }
}

/// The scheduled positions of the fork and the source, found in one pass each.
///
/// [`held_for_its_winner`] finds the fork position, the occurrence and the
/// source position of each held loser. A scan of both histories per loser made
/// a batch of K losers cost O(K × N). This index answers each with one lookup.
/// It gives the same answers as [`scheduled_occurrence`] and [`nth_scheduled`].
struct ScheduledPositions<'a> {
    /// The index, name and 1-based occurrence of the first `ActivityScheduled`
    /// of each fork activity.
    fork_by_id: HashMap<ActivityExecId, (usize, &'a str, u32)>,
    /// The index of each source `ActivityScheduled`, by name and occurrence.
    source_by_occurrence: HashMap<(&'a str, u32), usize>,
}

impl<'a> ScheduledPositions<'a> {
    fn of(fork_events: &'a [WorkflowEvent], source_events: &'a [WorkflowEvent]) -> Self {
        let mut fork_by_id = HashMap::new();
        for (index, name, occurrence, activity_id) in Self::occurrences(fork_events) {
            fork_by_id
                .entry(activity_id)
                .or_insert((index, name, occurrence));
        }
        let source_by_occurrence = Self::occurrences(source_events)
            .map(|(index, name, occurrence, _)| ((name, occurrence), index))
            .collect();
        Self {
            fork_by_id,
            source_by_occurrence,
        }
    }

    /// Each `ActivityScheduled` of `events` with its index, name, 1-based
    /// occurrence and activity id.
    fn occurrences(
        events: &'a [WorkflowEvent],
    ) -> impl Iterator<Item = (usize, &'a str, u32, ActivityExecId)> {
        let mut seen = HashMap::<&str, u32>::new();
        events.iter().enumerate().filter_map(move |(index, event)| {
            let WorkflowEvent::ActivityScheduled {
                activity_id, name, ..
            } = event
            else {
                return None;
            };
            let count = seen.entry(name.as_str()).or_insert(0);
            *count = count.saturating_add(1);
            Some((index, name.as_str(), *count, *activity_id))
        })
    }

    /// The index, name and occurrence of the first fork `ActivityScheduled`
    /// of `id`.
    fn in_fork(&self, id: ActivityExecId) -> Option<(usize, &'a str, u32)> {
        self.fork_by_id.get(&id).copied()
    }

    /// The index of the source `ActivityScheduled` of `name` and `occurrence`.
    fn in_source(&self, name: &str, occurrence: u32) -> Option<usize> {
        self.source_by_occurrence.get(&(name, occurrence)).copied()
    }
}

/// The terminal positions of each source activity, found in one pass.
///
/// [`source_race_winner`] asks for the cancel position of each held loser.
/// [`RaceOutcomes`] asks for the outcome position of each sibling. A scan of
/// the source per question made a batch of K losers cost O(K³). This index
/// answers each question with one lookup.
struct SourceTerminals {
    /// The index of the first terminal of each activity, and the index of its
    /// first terminal that is not a race loser.
    by_activity: HashMap<ActivityExecId, (usize, Option<usize>)>,
}

impl SourceTerminals {
    fn of(source_events: &[WorkflowEvent]) -> Self {
        let mut by_activity = HashMap::<ActivityExecId, (usize, Option<usize>)>::new();
        for (index, event) in source_events.iter().enumerate() {
            let Some(id) = terminal_activity_id(event) else {
                continue;
            };
            let (_, outcome) = by_activity.entry(id).or_insert((index, None));
            if outcome.is_none() && !is_race_loser(event) {
                *outcome = Some(index);
            }
        }
        Self { by_activity }
    }

    /// The index of the first terminal of `id`, of any kind.
    fn first_terminal(&self, id: ActivityExecId) -> Option<usize> {
        self.by_activity.get(&id).map(|(first, _)| *first)
    }

    /// The index of the first terminal of `id` that is not a race loser.
    fn first_outcome(&self, id: ActivityExecId) -> Option<usize> {
        self.by_activity.get(&id).and_then(|(_, outcome)| *outcome)
    }
}

/// The task error of a race loser that a recorded fork holds.
///
/// The race cancels the loser again when its winner resolves. The task is
/// already `CANCELLED`, so `queue::cancel_activity_task` matches this mark
/// too. The race then records the loser terminal, and no scheduled activity
/// stays open in the fork history.
///
/// The terminal-task janitor keeps a marked row while its execution is live.
/// The winner can fire after the retention window.
pub const FORK_HOLD_ERROR: &str = "held by the fork record (issue #2000)";

/// The error text of the terminal that `ctx.race()` writes for a loser.
const RACE_LOSER_ERROR: &str = "lost race to a sibling branch";

/// Whether `event` is the terminal that `apply_race_loser_cancellations` writes.
///
/// The text alone is not enough. An activity can fail with the same text.
/// The engine terminal also has attempt 1, type `Error`, no retry and no
/// details, so the whole shape must match.
///
/// A cancelled cancellation scope writes the same terminal with its own text
/// (issue #1984). The scope cancels its members again through the same
/// command, so the fork holds them as it holds a race loser.
fn is_race_loser(event: &WorkflowEvent) -> bool {
    matches!(
        event,
        WorkflowEvent::ActivityFailed {
            error,
            attempt: 1,
            error_type,
            non_retryable: true,
            details: None,
            ..
        } if (error == RACE_LOSER_ERROR
            || error == crate::context::LoserCancelReason::ScopeCancelled.message())
            && error_type == "Error"
    )
}

/// Whether `event` is the abandoned-dispatch failure that the engine wrote,
/// not one that the activity returned.
///
/// An activity can fail with the same text. So the whole shape must match, as
/// in `replay.rs` (issue #1265). The engine writes attempt 1, type `Error`,
/// no retry and no details. It never dispatches the activity, so the source
/// holds no `ActivityStarted` or heartbeat for it.
fn is_synthetic(source_events: &[WorkflowEvent], event: &WorkflowEvent) -> bool {
    let WorkflowEvent::ActivityFailed {
        activity_id,
        error,
        attempt: 1,
        error_type,
        non_retryable: true,
        details: None,
    } = event
    else {
        return false;
    };
    error == crate::event::ABANDONED_DISPATCH_REASON
        && error_type == "Error"
        && !source_events.iter().any(|seen| {
            matches!(
                seen,
                WorkflowEvent::ActivityStarted { activity_id: id, .. }
                    | WorkflowEvent::ActivityHeartbeat { activity_id: id, .. }
                    if id == activity_id
            )
        })
}

/// Name, 1-based occurrence and input of the first `ActivityScheduled` whose
/// id passes `matches`.
fn scheduled_occurrence(
    events: &[WorkflowEvent],
    matches: impl Fn(ActivityExecId) -> bool,
) -> Option<(&str, u32, &Value)> {
    let (index, name, input) = events.iter().enumerate().find_map(|(index, event)| {
        let WorkflowEvent::ActivityScheduled {
            activity_id,
            name,
            input,
            ..
        } = event
        else {
            return None;
        };
        matches(*activity_id).then_some((index, name.as_str(), input))
    })?;
    let earlier = events[..index]
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityScheduled { name: other, .. } if other == name))
        .count();
    Some((name, u32::try_from(earlier + 1).unwrap_or(u32::MAX), input))
}

/// The result cap that `source_events` recorded for occurrence `occurrence`
/// of the activity `name`.
///
/// A fork override output meets this cap first, so a fork on another build
/// checks the cap that the source run used. `None` when the source has no
/// such occurrence, or when its schedule event holds no cap. The caller then
/// reads the registry of its own process. The count of occurrences is the
/// count of the fork resolution: `ActivityScheduled` events with that name.
#[must_use]
pub fn recorded_result_cap(
    source_events: &[WorkflowEvent],
    name: &str,
    occurrence: u32,
) -> Option<u64> {
    let index = usize::try_from(occurrence.checked_sub(1)?).ok()?;
    source_events
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityScheduled {
                name: other,
                result_cap,
                ..
            } if other == name => Some(*result_cap),
            _ => None,
        })
        .nth(index)
        .flatten()
}

/// The override for occurrence `occurrence` of `name`.
fn override_for<'a>(events: &'a [WorkflowEvent], name: &str, occurrence: u32) -> Option<&'a Value> {
    own_override_indices(events)
        .into_iter()
        .find_map(|index| match &events[index] {
            WorkflowEvent::ForkActivityResultOverridden {
                activity_name,
                occurrence: at,
                output,
            } if activity_name == name && *at == occurrence => Some(output),
            _ => None,
        })
}

const fn terminal_activity_id(event: &WorkflowEvent) -> Option<ActivityExecId> {
    match event {
        WorkflowEvent::ActivityCompleted { activity_id, .. }
        | WorkflowEvent::ActivityFailed { activity_id, .. }
        | WorkflowEvent::ActivityTimedOut { activity_id, .. } => Some(*activity_id),
        _ => None,
    }
}

/// The terminal event that the source recorded for occurrence `occurrence`
/// of `name`, when the source scheduled it with the same input.
///
/// An erased payload is no record. A tombstone never reaches the fork.
fn recorded_terminal<'a>(
    source_events: &'a [WorkflowEvent],
    name: &str,
    occurrence: u32,
    input: &Value,
) -> Option<&'a WorkflowEvent> {
    let mut seen = 0_u32;
    let (index, source_id) = source_events
        .iter()
        .enumerate()
        .find_map(|(index, event)| {
            let WorkflowEvent::ActivityScheduled {
                activity_id,
                name: scheduled,
                ..
            } = event
            else {
                return None;
            };
            if scheduled != name {
                return None;
            }
            seen += 1;
            (seen == occurrence).then_some((index, *activity_id))
        })?;
    let WorkflowEvent::ActivityScheduled {
        input: recorded_input,
        ..
    } = &source_events[index]
    else {
        return None;
    };
    if recorded_input != input || crate::erase::is_erasure_tombstone(recorded_input) {
        return None;
    }
    let terminal = source_events[index + 1..]
        .iter()
        .find(|event| terminal_activity_id(event) == Some(source_id))?;
    let erased = match terminal {
        WorkflowEvent::ActivityCompleted { output, .. } => {
            crate::erase::is_erasure_tombstone(output)
        }
        WorkflowEvent::ActivityFailed { details, .. } => details
            .as_ref()
            .is_some_and(crate::erase::is_erasure_tombstone),
        _ => false,
    };
    (!erased).then_some(terminal)
}

fn rebind(event: &WorkflowEvent, activity_id: ActivityExecId) -> WorkflowEvent {
    let mut event = event.clone();
    match &mut event {
        WorkflowEvent::ActivityCompleted {
            activity_id: id, ..
        }
        | WorkflowEvent::ActivityFailed {
            activity_id: id, ..
        }
        | WorkflowEvent::ActivityTimedOut {
            activity_id: id, ..
        } => *id = activity_id,
        _ => {}
    }
    event
}

fn unavailable(activity_id: ActivityExecId, name: &str, occurrence: u32) -> WorkflowEvent {
    WorkflowEvent::ActivityFailed {
        activity_id,
        error: format!(
            "fork has no recorded result for activity '{name}' (occurrence {occurrence}); \
             set an activity override, or fork with effects = live to run it"
        ),
        attempt: 1,
        error_type: ERROR_TYPE_FORK_EFFECT_UNAVAILABLE.to_string(),
        non_retryable: true,
        details: None,
    }
}

/// The blob key of the stored result that `event` records, or `None`.
///
/// A result writer records a reference in `ActivityCompleted.output`. A
/// codec can hide it in the stored row, so the caller passes a decoded event.
#[must_use]
pub fn stored_result_key(event: &WorkflowEvent) -> Option<String> {
    match event {
        WorkflowEvent::ActivityCompleted { output, .. } => {
            crate::fan_out::StoredResult::from_recorded_value(output).map(|stored| stored.key)
        }
        _ => None,
    }
}

/// The failure that a recorded fork serves for a stored result whose blob
/// no run references any more.
///
/// Retention can delete such a blob at any time, so the record cannot serve
/// it. Both backends serve this event, so a fork fails in the same way.
#[must_use]
pub fn served_blob_unavailable(activity_id: ActivityExecId, key: &str) -> WorkflowEvent {
    WorkflowEvent::ActivityFailed {
        activity_id,
        error: format!(
            "fork record names payload blob {key}, which no run references any more; set an \
             activity override, or fork with effects = live to run it"
        ),
        attempt: 1,
        error_type: ERROR_TYPE_FORK_EFFECT_UNAVAILABLE.to_string(),
        non_retryable: true,
        details: None,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::fork_plan::test_events::*;
    use crate::types::{ExecutionId, ExternalSignalId, ExternalTarget};

    fn capped(name: &str, cap: Option<u64>) -> WorkflowEvent {
        WorkflowEvent::ActivityScheduled {
            activity_id: ActivityExecId::new(),
            name: name.to_string(),
            input: json!(null),
            queue: "default".to_string(),
            result_cap: cap,
        }
    }

    /// Each occurrence reads the cap of its own schedule event. Another name
    /// does not count. An occurrence past the source, occurrence 0 and an
    /// event with no cap read `None`.
    #[test]
    fn the_recorded_cap_follows_the_occurrence() {
        let source = vec![
            started(json!({})),
            capped("charge", Some(10)),
            capped("ship", Some(99)),
            capped("charge", None),
            capped("charge", Some(30)),
        ];
        assert_eq!(recorded_result_cap(&source, "charge", 1), Some(10));
        assert_eq!(recorded_result_cap(&source, "charge", 2), None);
        assert_eq!(recorded_result_cap(&source, "charge", 3), Some(30));
        assert_eq!(recorded_result_cap(&source, "charge", 4), None);
        assert_eq!(recorded_result_cap(&source, "charge", 0), None);
        assert_eq!(recorded_result_cap(&source, "ship", 1), Some(99));
        assert_eq!(recorded_result_cap(&source, "refund", 1), None);
    }

    /// An old event with no `result_cap` key reads `None`, and an event
    /// with no cap writes no key. So an old history keeps its bytes.
    #[test]
    fn an_old_schedule_event_reads_no_cap() {
        let old = json!({
            "type": "ActivityScheduled",
            "data": {
                "activity_id": ActivityExecId::new(),
                "name": "charge",
                "input": null,
                "queue": "default"
            }
        });
        let event: WorkflowEvent = serde_json::from_value(old.clone()).expect("an old event reads");
        assert!(matches!(
            event,
            WorkflowEvent::ActivityScheduled {
                result_cap: None,
                ..
            }
        ));
        assert_eq!(serde_json::to_value(&event).expect("encodes"), old);
        let with_cap = serde_json::to_value(capped("charge", Some(7))).expect("encodes");
        assert_eq!(with_cap["data"]["result_cap"], json!(7));
    }

    /// The one-pass index gives the same answer as the per-loser scans. The
    /// history repeats names, interleaves them, and schedules one id twice.
    #[test]
    fn scheduled_positions_match_the_scans() {
        let ids: Vec<ActivityExecId> = (0..6).map(|_| ActivityExecId::new()).collect();
        let fork = vec![
            started(json!({})),
            scheduled(ids[0], "charge", json!(1)),
            scheduled(ids[1], "ship", json!(2)),
            scheduled(ids[2], "charge", json!(3)),
            completed(ids[0], json!("a")),
            scheduled(ids[3], "charge", json!(4)),
            scheduled(ids[1], "ship", json!(5)),
            scheduled(ids[4], "ship", json!(6)),
        ];
        let source = vec![
            started(json!({})),
            scheduled(ids[5], "ship", json!(1)),
            scheduled(ids[5], "charge", json!(2)),
            scheduled(ids[5], "charge", json!(3)),
            scheduled(ids[5], "ship", json!(4)),
            scheduled(ids[5], "charge", json!(5)),
        ];
        let index = ScheduledPositions::of(&fork, &source);
        for id in &ids {
            let scanned = scheduled_occurrence(&fork, |own| own == *id).map(|(name, n, _)| {
                let at = fork
                    .iter()
                    .position(|event| {
                        matches!(event, WorkflowEvent::ActivityScheduled { activity_id, .. } if activity_id == id)
                    })
                    .expect("scheduled");
                (at, name, n)
            });
            assert_eq!(index.in_fork(*id), scanned);
            if let Some((_, name, occurrence)) = scanned {
                assert_eq!(
                    index.in_source(name, occurrence),
                    nth_scheduled(&source, name, occurrence)
                );
            }
        }
        for occurrence in 1..=4 {
            for name in ["charge", "ship", "refund"] {
                assert_eq!(
                    index.in_source(name, occurrence),
                    nth_scheduled(&source, name, occurrence)
                );
            }
        }
    }

    /// The run memo returns the run that the walk finds, for every command of
    /// a history with several decisions, in any order of questions.
    #[test]
    fn decision_runs_match_the_walk() {
        let timer = |id: &str| WorkflowEvent::TimerStarted {
            timer_id: crate::types::TimerId::new(id),
            duration_secs: 5,
        };
        let a = ActivityExecId::new();
        let events = vec![
            started(json!({})),
            scheduled(a, "charge", json!(1)),
            scheduled(a, "charge", json!(2)),
            timer("t1"),
            completed(a, json!("a")),
            scheduled(a, "ship", json!(3)),
            completed(a, json!("b")),
            timer("t2"),
            scheduled(a, "ship", json!(4)),
        ];
        let commands: Vec<usize> = (0..events.len())
            .filter(|&index| {
                matches!(
                    events[index],
                    WorkflowEvent::ActivityScheduled { .. } | WorkflowEvent::TimerStarted { .. }
                )
            })
            .collect();
        for order in [commands.clone(), commands.iter().rev().copied().collect()] {
            let mut runs = DecisionRuns::default();
            for &index in &order {
                assert_eq!(runs.of(&events, index), decision_siblings(&events, index));
            }
        }
    }

    #[test]
    fn a_fork_takes_the_recorded_result_by_occurrence() {
        let (source, _, _) = source();
        let fork_first = ActivityExecId::new();
        let fork_second = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(fork_first, "charge", json!({ "n": 1 })),
            completed(fork_first, json!("ch-1")),
            scheduled(fork_second, "charge", json!({ "n": 2 })),
        ];
        let served = resolve_activity(&fork, &source, fork_second);
        assert_eq!(output_of(served.clone()), json!("ch-2"));
        match served {
            ForkResolution::Serve(WorkflowEvent::ActivityCompleted { activity_id, .. }) => {
                assert_eq!(activity_id, fork_second, "the fork id, not the source id");
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn a_different_input_has_no_record() {
        let (source, _, _) = source();
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "charge", json!({ "n": 99 })),
        ];
        assert!(is_unavailable(&resolve_activity(&fork, &source, id)));
    }

    #[test]
    fn an_erased_record_is_not_served() {
        let (mut source, first, _) = source();
        source[2] = completed(first, crate::erase::erasure_tombstone());
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "charge", json!({ "n": 1 })),
        ];
        assert!(is_unavailable(&resolve_activity(&fork, &source, id)));
    }

    #[test]
    fn an_override_wins_over_the_record() {
        let (source, _, _) = source();
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            WorkflowEvent::ForkActivityResultOverridden {
                activity_name: "charge".to_string(),
                occurrence: 1,
                output: json!("stub"),
            },
            scheduled(id, "charge", json!({ "n": 1 })),
        ];
        assert_eq!(
            output_of(resolve_activity(&fork, &source, id)),
            json!("stub")
        );
    }

    #[test]
    fn a_recorded_failure_is_served_as_a_failure() {
        let first = ActivityExecId::new();
        let source = vec![
            started(json!({})),
            scheduled(first, "charge", json!({})),
            WorkflowEvent::ActivityFailed {
                activity_id: first,
                error: "declined".to_string(),
                attempt: 3,
                error_type: "CardDeclined".to_string(),
                non_retryable: true,
                details: None,
            },
        ];
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "charge", json!({})),
        ];
        match resolve_activity(&fork, &source, id) {
            ForkResolution::Serve(WorkflowEvent::ActivityFailed {
                activity_id,
                error_type,
                ..
            }) => {
                assert_eq!(activity_id, id);
                assert_eq!(error_type, "CardDeclined");
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn only_a_plain_live_fork_notifies_its_completion() {
        let modes = [
            (ForkEffects::Recorded, false, false, "recorded"),
            (ForkEffects::Live, true, true, "live"),
            (ForkEffects::LiveQuiet, true, false, "live_quiet"),
        ];
        for (effects, live, notifies, wire) in modes {
            assert_eq!(effects.is_live(), live, "{effects:?}");
            assert_eq!(effects.notifies_completion(), notifies, "{effects:?}");
            assert_eq!(effects.as_str(), wire);
            assert_eq!(serde_json::to_value(effects).unwrap(), json!(wire));
            assert_eq!(
                serde_json::from_value::<ForkEffects>(json!(wire)).unwrap(),
                effects
            );
        }
    }

    #[test]
    fn an_activity_with_an_outcome_is_not_served_again() {
        let (source, _, _) = source();
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "charge", json!({ "n": 1 })),
            completed(id, json!("race")),
        ];
        assert!(matches!(
            resolve_activity(&fork, &source, id),
            ForkResolution::Run
        ));
    }

    #[test]
    fn a_race_loser_is_held_and_an_abandoned_dispatch_is_unavailable() {
        let failed = |id, error: &str| WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: error.to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        for (error, held) in [
            (RACE_LOSER_ERROR, true),
            (
                crate::context::LoserCancelReason::ScopeCancelled.message(),
                true,
            ),
            (crate::event::ABANDONED_DISPATCH_REASON, false),
        ] {
            let first = ActivityExecId::new();
            let source = vec![
                started(json!({})),
                scheduled(first, "slow", json!({})),
                failed(first, error),
            ];
            let id = ActivityExecId::new();
            let fork = vec![
                started(json!({})),
                marker(ForkEffects::Recorded),
                scheduled(id, "slow", json!({})),
            ];
            let resolution = resolve_activity(&fork, &source, id);
            if held {
                assert!(matches!(resolution, ForkResolution::Hold));
            } else {
                assert!(is_unavailable(&resolution), "{resolution:?}");
            }
        }
    }

    #[test]
    fn an_application_failure_with_the_abandon_text_is_served() {
        let failed = |id, attempt| WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            attempt,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        // A later attempt, or a dispatched first attempt, is the activity's
        // own failure. The fork serves it as recorded.
        let (later, dispatched) = (ActivityExecId::new(), ActivityExecId::new());
        let cases = [
            vec![
                started(json!({})),
                scheduled(later, "slow", json!({})),
                failed(later, 2),
            ],
            vec![
                started(json!({})),
                scheduled(dispatched, "slow", json!({})),
                WorkflowEvent::ActivityStarted {
                    activity_id: dispatched,
                    worker_id: crate::types::WorkerId::new("w"),
                },
                failed(dispatched, 1),
            ],
        ];
        for source in cases {
            let id = ActivityExecId::new();
            let fork = vec![
                started(json!({})),
                marker(ForkEffects::Recorded),
                scheduled(id, "slow", json!({})),
            ];
            let resolution = resolve_activity(&fork, &source, id);
            assert!(
                matches!(&resolution, ForkResolution::Serve(WorkflowEvent::ActivityFailed { error, .. })
                    if error == crate::event::ABANDONED_DISPATCH_REASON),
                "{resolution:?}"
            );
        }
    }

    #[test]
    fn an_application_failure_with_the_race_text_is_not_a_race_loser() {
        let first = ActivityExecId::new();
        // The activity itself failed with this text after three attempts.
        let source = vec![
            started(json!({})),
            scheduled(first, "slow", json!({})),
            WorkflowEvent::ActivityFailed {
                activity_id: first,
                error: RACE_LOSER_ERROR.to_string(),
                attempt: 3,
                error_type: "Error".to_string(),
                non_retryable: false,
                details: None,
            },
        ];
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "slow", json!({})),
        ];
        let resolution = resolve_activity(&fork, &source, id);
        assert!(
            matches!(
                resolution,
                ForkResolution::Serve(WorkflowEvent::ActivityFailed { attempt: 3, .. })
            ),
            "the recorded failure is served: {resolution:?}"
        );
    }

    #[test]
    fn a_race_loser_is_held_beside_a_pending_timer() {
        let slow = ActivityExecId::new();
        let timer = crate::types::TimerId::new("t-1");
        // The timer won the source race.
        let source = vec![
            started(json!({})),
            scheduled(slow, "slow", json!({})),
            WorkflowEvent::TimerStarted {
                timer_id: timer.clone(),
                duration_secs: 5,
            },
            WorkflowEvent::TimerFired { timer_id: timer },
            WorkflowEvent::ActivityFailed {
                activity_id: slow,
                error: RACE_LOSER_ERROR.to_string(),
                attempt: 1,
                error_type: "Error".to_string(),
                non_retryable: true,
                details: None,
            },
        ];
        // The fork starts the same race. Its timer fires later and wakes the
        // run, so the loser waits for it.
        let id = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(id, "slow", json!({})),
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t-1"),
                duration_secs: 5,
            },
        ];
        let batch = vec![(id, resolve_activity(&fork, &source, id))];
        let settled = settle_holds(&fork, &source, batch);
        assert!(
            matches!(settled[0].1, ForkResolution::Hold),
            "{:?}",
            settled[0].1
        );

        // A fork decision with another timer does not repeat the race.
        let other = ActivityExecId::new();
        let changed = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(other, "slow", json!({})),
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t-join"),
                duration_secs: 5,
            },
        ];
        let batch = vec![(other, resolve_activity(&changed, &source, other))];
        let settled = settle_holds(&changed, &source, batch);
        assert!(is_unavailable(&settled[0].1), "{:?}", settled[0].1);

        // An earlier timer with the same id fired before this decision. The
        // timer of this decision is still pending, so the loser waits.
        let again = ActivityExecId::new();
        let reused = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t-1"),
                duration_secs: 1,
            },
            WorkflowEvent::TimerFired {
                timer_id: crate::types::TimerId::new("t-1"),
            },
            scheduled(again, "slow", json!({})),
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t-1"),
                duration_secs: 5,
            },
        ];
        let batch = vec![(again, resolve_activity(&reused, &source, again))];
        let settled = settle_holds(&reused, &source, batch);
        assert!(
            matches!(settled[0].1, ForkResolution::Hold),
            "{:?}",
            settled[0].1
        );
    }

    #[test]
    fn a_race_loser_is_held_only_beside_its_served_winner() {
        let (fast, slow) = (ActivityExecId::new(), ActivityExecId::new());
        let source = vec![
            started(json!({})),
            scheduled(fast, "fast", json!({})),
            scheduled(slow, "slow", json!({})),
            WorkflowEvent::ActivityCompleted {
                activity_id: fast,
                output: json!("won"),
            },
            WorkflowEvent::ActivityFailed {
                activity_id: slow,
                error: RACE_LOSER_ERROR.to_string(),
                attempt: 1,
                error_type: "Error".to_string(),
                non_retryable: true,
                details: None,
            },
        ];
        let settle = |ids: &[ActivityExecId], fork: &[WorkflowEvent]| {
            let batch = ids
                .iter()
                .map(|id| (*id, resolve_activity(fork, &source, *id)))
                .collect::<Vec<_>>();
            settle_holds(fork, &source, batch)
        };

        // The same race: the winner is served, so the loser is held.
        let (x, y) = (ActivityExecId::new(), ActivityExecId::new());
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(x, "fast", json!({})),
            scheduled(y, "slow", json!({})),
        ];
        let settled = settle(&[x, y], &fork);
        assert!(matches!(settled[0].1, ForkResolution::Serve(_)));
        assert!(matches!(settled[1].1, ForkResolution::Hold));

        // The fork no longer runs the winner. Nothing would wake the
        // workflow, so the loser fails closed.
        let z = ActivityExecId::new();
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(z, "slow", json!({})),
        ];
        let settled = settle(&[z], &fork);
        assert!(is_unavailable(&settled[0].1), "{:?}", settled[0].1);
    }

    #[test]
    fn each_decision_of_a_batch_keeps_its_own_verdict() {
        let lost = |id| WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: RACE_LOSER_ERROR.to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        let won = |id| WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: json!("won"),
        };
        let [a1, b1, a2, b2, c2] = std::array::from_fn(|_| ActivityExecId::new());
        let source = vec![
            started(json!({})),
            scheduled(a1, "fast", json!({})),
            scheduled(b1, "slow", json!({})),
            won(a1),
            lost(b1),
            scheduled(a2, "fast", json!({})),
            scheduled(b2, "slow", json!({})),
            scheduled(c2, "extra", json!({"n": 1})),
            won(a2),
            lost(b2),
            won(c2),
        ];
        // The second fork decision changes the input of a command that is
        // not in the race. So the second race is not repeated.
        let [x1, y1, x2, y2, z2] = std::array::from_fn(|_| ActivityExecId::new());
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Recorded),
            scheduled(x1, "fast", json!({})),
            scheduled(y1, "slow", json!({})),
            // Any event that is not a command ends the first decision.
            WorkflowEvent::TimerFired {
                timer_id: crate::types::TimerId::new("t-gap"),
            },
            scheduled(x2, "fast", json!({})),
            scheduled(y2, "slow", json!({})),
            scheduled(z2, "extra", json!({"n": 2})),
        ];
        let batch = [x1, y1, x2, y2]
            .iter()
            .map(|id| (*id, resolve_activity(&fork, &source, *id)))
            .collect::<Vec<_>>();
        let settled = settle_holds(&fork, &source, batch);
        assert!(matches!(settled[0].1, ForkResolution::Serve(_)));
        assert!(
            matches!(settled[1].1, ForkResolution::Hold),
            "{:?}",
            settled[1].1
        );
        assert!(matches!(settled[2].1, ForkResolution::Serve(_)));
        assert!(is_unavailable(&settled[3].1), "{:?}", settled[3].1);
    }

    #[test]
    fn a_decision_verdict_is_keyed_by_both_starts() {
        let source = [scheduled(ActivityExecId::new(), "a", json!({}))];
        let same = [scheduled(ActivityExecId::new(), "a", json!({}))];
        let other = [scheduled(ActivityExecId::new(), "a", json!({"n": 1}))];
        let mut decisions = DecisionVerdicts::default();
        assert!(decisions.same_commands(&source, 1, &same, 2));
        assert!(!decisions.same_commands(&source, 1, &other, 5));
        assert!(decisions.same_commands(&source, 1, &same, 2));
        assert_eq!(decisions.by_start.len(), 2);
    }

    /// The scan that [`SourceTerminals`] replaced. It reads the source once per
    /// sibling question, and it is the reference for the index.
    fn race_winner_by_scan(source_events: &[WorkflowEvent], index: usize) -> Option<usize> {
        let WorkflowEvent::ActivityScheduled {
            activity_id: loser, ..
        } = source_events.get(index)?
        else {
            return None;
        };
        let cancelled = source_events
            .iter()
            .position(|event| terminal_activity_id(event) == Some(*loser))?;
        let resolved_before = |sibling: usize| {
            match &source_events[sibling] {
            WorkflowEvent::ActivityScheduled { activity_id, .. } => {
                source_events[..cancelled].iter().any(|event| {
                    terminal_activity_id(event) == Some(*activity_id) && !is_race_loser(event)
                })
            }
            WorkflowEvent::TimerStarted { timer_id, .. } => source_events[sibling + 1..cancelled]
                .iter()
                .any(|event| matches!(event, WorkflowEvent::TimerFired { timer_id: fired } if fired == timer_id)),
            _ => false,
        }
        };
        let mut winners = decision_siblings(source_events, index)
            .filter(|sibling| *sibling != index && resolved_before(*sibling));
        let winner = winners.next()?;
        winners.next().is_none().then_some(winner)
    }

    /// Every order of every terminal mix of a three-branch race and a timer.
    fn race_histories() -> Vec<Vec<WorkflowEvent>> {
        let ids = [
            ActivityExecId::new(),
            ActivityExecId::new(),
            ActivityExecId::new(),
        ];
        let timer = crate::types::TimerId::new("t-race");
        let lost = |id| WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: RACE_LOSER_ERROR.to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        let won = |id| WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: json!("won"),
        };
        // Each activity has no terminal, a completion, a loser terminal, or a
        // loser terminal and then a completion.
        let activity_terminals = |id, kind: usize| match kind {
            0 => vec![],
            1 => vec![won(id)],
            2 => vec![lost(id)],
            _ => vec![lost(id), won(id)],
        };
        let timer_terminals = [
            vec![],
            vec![WorkflowEvent::TimerFired {
                timer_id: timer.clone(),
            }],
            vec![WorkflowEvent::TimerCancelled {
                timer_id: timer.clone(),
            }],
        ];
        let mut histories = Vec::new();
        for kinds in 0..64_usize {
            for timer_kind in &timer_terminals {
                let mut tail = timer_kind.clone();
                for (slot, id) in ids.iter().enumerate() {
                    tail.extend(activity_terminals(*id, (kinds >> (slot * 2)) & 3));
                }
                for order in permutations(tail.len()) {
                    let mut events = vec![
                        started(json!({})),
                        scheduled(ids[0], "a", json!({})),
                        scheduled(ids[1], "b", json!({})),
                        scheduled(ids[2], "c", json!({})),
                        WorkflowEvent::TimerStarted {
                            timer_id: timer.clone(),
                            duration_secs: 5,
                        },
                    ];
                    events.extend(order.iter().map(|at| tail[*at].clone()));
                    histories.push(events);
                }
            }
        }
        histories
    }

    /// Every order of `0..n`, by Heap's algorithm.
    fn permutations(n: usize) -> Vec<Vec<usize>> {
        fn heap(k: usize, items: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
            if k <= 1 {
                out.push(items.clone());
                return;
            }
            for i in 0..k {
                heap(k - 1, items, out);
                let swap = if k.is_multiple_of(2) { i } else { 0 };
                items.swap(swap, k - 1);
            }
        }
        let mut out = Vec::new();
        heap(n, &mut (0..n).collect(), &mut out);
        out
    }

    #[test]
    fn the_terminal_index_finds_the_winner_that_the_scan_finds() {
        let histories = race_histories();
        let mut provable = 0_usize;
        for source in &histories {
            let terminals = SourceTerminals::of(source);
            // One memo serves every loser of the history, as in a batch.
            let mut outcomes = RaceOutcomes::default();
            for index in 0..source.len() {
                let expected = race_winner_by_scan(source, index);
                let siblings = decision_siblings(source, index);
                assert_eq!(
                    source_race_winner(source, &terminals, &mut outcomes, siblings, index),
                    expected,
                    "loser at {index} of {source:#?}"
                );
                provable += usize::from(expected.is_some());
            }
        }
        // The histories reach both answers, so the check is not vacuous.
        assert!(provable > 0, "no history has a provable winner");
        assert_eq!(histories.len(), 25_443);
    }

    #[test]
    fn each_decision_of_a_history_ranks_its_own_race() {
        // Two races in two decisions. `a1` wins the first, and `b2` the second.
        let [a1, a2, b1, b2] = [(); 4].map(|()| ActivityExecId::new());
        let lost = |id| WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: RACE_LOSER_ERROR.to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        let won = |id| WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: json!("won"),
        };
        let source = vec![
            started(json!({})),
            scheduled(a1, "a", json!({})),
            scheduled(a2, "a", json!({})),
            won(a1),
            lost(a2),
            scheduled(b1, "b", json!({})),
            scheduled(b2, "b", json!({})),
            won(b2),
            lost(b1),
        ];
        let terminals = SourceTerminals::of(&source);
        let mut outcomes = RaceOutcomes::default();
        let mut winner_of = |index| {
            let siblings = decision_siblings(&source, index);
            source_race_winner(&source, &terminals, &mut outcomes, siblings, index)
        };
        assert_eq!(winner_of(2), Some(1));
        assert_eq!(winner_of(5), Some(6));
        // Asking again reads the memo, and the answers stay the same.
        assert_eq!(winner_of(2), Some(1));
        assert_eq!(winner_of(5), Some(6));
        for index in [2, 5] {
            assert_eq!(
                race_winner_by_scan(&source, index),
                winner_of(index),
                "loser at {index}"
            );
        }
        assert_eq!(outcomes.by_start.len(), 2);
    }

    #[test]
    fn a_loser_is_held_only_by_the_winner_of_its_own_race() {
        // The source runs `join!(race(slow, fast), other)`. `fast` wins.
        let (slow, fast, other) = (
            ActivityExecId::new(),
            ActivityExecId::new(),
            ActivityExecId::new(),
        );
        let loser = WorkflowEvent::ActivityFailed {
            activity_id: slow,
            error: RACE_LOSER_ERROR.to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        };
        let done = |id, output: &str| WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: json!(output),
        };
        let batch_of = |late: bool| {
            let mut events = vec![
                started(json!({})),
                scheduled(slow, "slow", json!({})),
                scheduled(fast, "fast", json!({})),
                scheduled(other, "other", json!({})),
            ];
            if late {
                events.extend([done(fast, "won"), loser.clone(), done(other, "o")]);
            } else {
                events.extend([done(other, "o"), done(fast, "won"), loser.clone()]);
            }
            events
        };
        let settle = |source: &[WorkflowEvent], names: &[&str]| {
            let ids = names
                .iter()
                .map(|_| ActivityExecId::new())
                .collect::<Vec<_>>();
            let mut fork = vec![started(json!({})), marker(ForkEffects::Recorded)];
            fork.extend(
                ids.iter()
                    .zip(names)
                    .map(|(id, name)| scheduled(*id, name, json!({}))),
            );
            let batch = ids
                .iter()
                .map(|id| (*id, resolve_activity(&fork, source, *id)))
                .collect::<Vec<_>>();
            settle_holds(&fork, source, batch)
        };

        // The fork serves `other`, not `fast`. Nothing cancels `slow` again,
        // so it fails closed.
        let late = batch_of(true);
        let settled = settle(&late, &["slow", "other"]);
        assert!(is_unavailable(&settled[0].1), "{:?}", settled[0].1);
        // The fork serves the winner, so the loser is held.
        let settled = settle(&late, &["slow", "fast", "other"]);
        assert!(
            matches!(settled[0].1, ForkResolution::Hold),
            "{:?}",
            settled[0].1
        );
        // Two siblings resolved before the cancel, so the winner is not
        // provable. The loser fails closed.
        let early = batch_of(false);
        let settled = settle(&early, &["slow", "fast", "other"]);
        assert!(is_unavailable(&settled[0].1), "{:?}", settled[0].1);
    }

    #[test]
    fn the_last_marker_and_its_own_overrides_count() {
        let (source, _, _) = source();
        let id = ActivityExecId::new();
        // A recorded fork of a live fork carries the live marker and an old
        // override in its prefix.
        let fork = vec![
            started(json!({})),
            marker(ForkEffects::Live),
            WorkflowEvent::ForkActivityResultOverridden {
                activity_name: "charge".to_string(),
                occurrence: 1,
                output: json!("old"),
            },
            marker(ForkEffects::Recorded),
            scheduled(id, "charge", json!({ "n": 1 })),
        ];
        assert_eq!(
            output_of(resolve_activity(&fork, &source, id)),
            json!("ch-1")
        );
        let mut live_last = fork;
        live_last.swap(1, 3);
        assert!(matches!(
            resolve_activity(&live_last, &source, id),
            ForkResolution::Run
        ));
    }

    #[test]
    fn own_overrides_follow_the_last_marker() {
        let over = |output: &str| WorkflowEvent::ForkActivityResultOverridden {
            activity_name: "charge".to_string(),
            occurrence: 1,
            output: json!(output),
        };
        let events = vec![
            started(json!({})),
            marker(ForkEffects::Live),
            over("old"),
            marker(ForkEffects::Recorded),
            over("new"),
        ];
        assert_eq!(own_override_indices(&events), vec![4]);
        assert_eq!(
            own_override_indices(&[started(json!({}))]),
            Vec::<usize>::new()
        );
    }

    #[test]
    fn a_recorded_fork_refuses_to_continue_as_new() {
        let next = || WorkflowCommand::ContinueAsNew {
            input: json!({}),
            new_workflow_type: None,
        };
        assert_eq!(live_effect_refusal(&[next()]), Some("ContinueAsNew"));
        let outcome = crate::executor::WorkflowOutcome::ContinuedAsNew {
            input: json!({}),
            new_workflow_type: None,
        };
        assert_eq!(
            recorded_outcome_refusal(&outcome, &[]),
            Some("ContinueAsNew")
        );
        let suspended = crate::executor::WorkflowOutcome::Suspended {
            commands: vec![next()],
        };
        assert_eq!(
            recorded_outcome_refusal(&suspended, &[]),
            Some("ContinueAsNew")
        );
    }

    #[test]
    fn a_recorded_fork_refuses_a_live_effect_command() {
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let signal = WorkflowCommand::SignalExternalWorkflow {
            signal_id: ExternalSignalId::new(),
            target: ExternalTarget::ExecutionId(ExecutionId::new()),
            signal_name: "go".to_string(),
            payload: json!({}),
            result_tx: tx,
            already_requested: false,
            idempotency_key: None,
        };
        let marker = WorkflowCommand::RecordMarker {
            name: "m".to_string(),
            details: json!({}),
        };
        assert_eq!(live_effect_refusal(&[marker]), None);
        // A durable stream chunk goes to the stream of the fork itself.
        let chunk = WorkflowCommand::PublishDurableProgress {
            offset: 0,
            chunk: json!({ "n": 1 }),
        };
        assert_eq!(live_effect_refusal(&[chunk]), None);
        let (lock_tx, _lock_rx) = tokio::sync::oneshot::channel();
        let acquire = WorkflowCommand::AcquireMutex {
            key: "acct-1".to_string(),
            result_tx: lock_tx,
        };
        assert_eq!(live_effect_refusal(&[acquire]), Some("AcquireMutex"));
        let marker = WorkflowCommand::RecordMarker {
            name: "m".to_string(),
            details: json!({}),
        };
        assert_eq!(
            live_effect_refusal(&[marker, signal]),
            Some("SignalExternalWorkflow")
        );
    }

    /// The failure for a lost blob is a non-retryable fork effect failure.
    /// Its text names the key, and both backends serve the same event.
    #[test]
    fn served_blob_unavailable_is_a_non_retryable_fork_effect_failure() {
        let id = ActivityExecId::new();
        let WorkflowEvent::ActivityFailed {
            activity_id,
            error,
            attempt,
            error_type,
            non_retryable,
            details,
        } = served_blob_unavailable(id, "k-1")
        else {
            panic!("the failure is an ActivityFailed");
        };
        assert_eq!(activity_id, id);
        assert_eq!(
            error,
            "fork record names payload blob k-1, which no run references any more; set an \
             activity override, or fork with effects = live to run it"
        );
        assert_eq!(attempt, 1);
        assert_eq!(error_type, ERROR_TYPE_FORK_EFFECT_UNAVAILABLE);
        assert!(non_retryable);
        assert_eq!(details, None);

        let stored =
            crate::fan_out::StoredResult::new("mem", "k-1".to_string(), 3, "abc".to_string());
        assert_eq!(
            stored_result_key(&completed(id, stored.to_recorded_value())),
            Some("k-1".to_string())
        );
        assert_eq!(stored_result_key(&completed(id, json!("plain"))), None);
        assert_eq!(stored_result_key(&started(json!({}))), None);
    }
}
