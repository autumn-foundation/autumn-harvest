//! Tests of the indexed activity terminal scan (issue #2330).

use super::external_stash::{StashedCancelTerminal, StashedSignalTerminal};
use super::scan_set::EventIndexSet;
use super::*;
use crate::activity_scan_index::{ExternalKey, ScanRole};
use crate::error::TimeoutType;
use crate::event::SideEffectKind;
use crate::types::{
    ActivityExecId, ExecutionId, ExternalAwaitId, ExternalCancelId, ExternalSignalId,
    ParentClosePolicy, TimerId, WorkerId,
};
use proptest::prelude::*;
use std::cell::Cell;

thread_local! {
    /// The walk budget that `scan_budget` returns on this thread.
    static BUDGET: Cell<Option<usize>> = const { Cell::new(None) };
    /// Whether `prepare_match` runs the oracle external scan on this
    /// thread (issue #2338).
    static ORACLE: Cell<bool> = const { Cell::new(false) };
}

/// Whether a test turned on the oracle external scan on this thread.
pub(super) fn oracle_on() -> bool {
    ORACLE.with(Cell::get)
}

/// Runs `run` with the oracle external scan on or off.
fn with_oracle<R>(on: bool, run: impl FnOnce() -> R) -> R {
    let _restore = Restore {
        key: &ORACLE,
        before: ORACLE.with(|o| o.replace(on)),
    };
    run()
}

/// Sets a thread-local back to its old value when it drops. A panic in a
/// proptest case then cannot leave an override set for the next case.
struct Restore<T: Copy + 'static> {
    key: &'static std::thread::LocalKey<Cell<T>>,
    before: T,
}

impl<T: Copy + 'static> Drop for Restore<T> {
    fn drop(&mut self) {
        self.key.with(|cell| cell.set(self.before));
    }
}

/// The walk budget that a test set on this thread, if any.
pub(super) fn budget_override() -> Option<usize> {
    BUDGET.with(Cell::get)
}

/// Runs `run` with the walk budget `budget`. A budget moves every scan
/// to the index after that many events. `None` keeps the production
/// rule.
pub(super) fn with_budget<R>(budget: Option<usize>, run: impl FnOnce() -> R) -> R {
    let _restore = Restore {
        key: &BUDGET,
        before: BUDGET.with(|b| b.replace(budget)),
    };
    run()
}

/// The scan steps that `run` takes. A step is a consumed-set probe, a
/// stash probe, a settle step or an index build step.
fn steps_of(run: impl FnOnce()) -> u64 {
    let before = crate::activity_scan_index::steps::total();
    run();
    crate::activity_scan_index::steps::total() - before
}

// The scan and settle code before issue #2330, as the test oracle.
// Comments are dropped. The logic is unchanged. Only the receiver and
// the names change.
#[allow(clippy::too_many_lines)]
fn oracle_scan_activity_terminal(
    m: &mut HistoryMatcher,
    activity_id: ActivityExecId,
    mut scan_cursor: usize,
) -> HistoryMatch {
    let mut first_interleaved_command = None;

    while scan_cursor < m.events.len() {
        if m.is_consumed(scan_cursor) {
            scan_cursor += 1;
            continue;
        }

        match &m.events[scan_cursor] {
            WorkflowEvent::ActivityCompleted {
                activity_id: id, ..
            } if *id == activity_id => {
                let WorkflowEvent::ActivityCompleted { output, .. } = &mut m.events[scan_cursor]
                else {
                    unreachable!("just matched ActivityCompleted above")
                };
                let result = HistoryMatch::Matched {
                    output: std::mem::take(output),
                };
                return oracle_settle_terminal(m, scan_cursor, first_interleaved_command, result);
            }
            WorkflowEvent::ActivityFailed {
                activity_id: id,
                error,
                attempt,
                error_type,
                details,
                non_retryable,
                ..
            } if *id == activity_id => {
                let result = HistoryMatch::Failed {
                    error: error.clone(),
                    attempt: *attempt,
                    error_type: error_type.clone(),
                    details: details.clone(),
                    non_retryable: *non_retryable,
                };
                return oracle_settle_terminal(m, scan_cursor, first_interleaved_command, result);
            }
            WorkflowEvent::ActivityTimedOut {
                activity_id: id,
                timeout_type,
            } if *id == activity_id => {
                let result = HistoryMatch::TimedOut {
                    timeout_type: timeout_type.clone(),
                };
                return oracle_settle_terminal(m, scan_cursor, first_interleaved_command, result);
            }
            WorkflowEvent::ActivityHeartbeat {
                activity_id: id, ..
            }
            | WorkflowEvent::ActivityStarted {
                activity_id: id, ..
            } if *id == activity_id => {
                scan_cursor += 1;
            }
            WorkflowEvent::ActivityScheduled {
                activity_id: id, ..
            } if *id != activity_id => {
                first_interleaved_command.get_or_insert(scan_cursor);
                scan_cursor += 1;
            }
            WorkflowEvent::ActivityCompleted {
                activity_id: id, ..
            }
            | WorkflowEvent::ActivityFailed {
                activity_id: id, ..
            }
            | WorkflowEvent::ActivityTimedOut {
                activity_id: id, ..
            }
            | WorkflowEvent::ActivityHeartbeat {
                activity_id: id, ..
            }
            | WorkflowEvent::ActivityStarted {
                activity_id: id, ..
            } if *id != activity_id => {
                scan_cursor += 1;
            }
            WorkflowEvent::ChildWorkflowStarted { .. }
            | WorkflowEvent::ChildWorkflowSpawnedDetached { .. } => {
                first_interleaved_command.get_or_insert(scan_cursor);
                scan_cursor += 1;
            }
            WorkflowEvent::SignalReceived { .. }
            | WorkflowEvent::ExternalSignalRequested { .. }
            | WorkflowEvent::ExternalSignalDelivered { .. }
            | WorkflowEvent::ExternalSignalFailed { .. }
            | WorkflowEvent::ExternalCancelRequested { .. }
            | WorkflowEvent::ExternalCancelDelivered { .. }
            | WorkflowEvent::ExternalCancelFailed { .. }
            | WorkflowEvent::ExternalAwaitRequested { .. }
            | WorkflowEvent::ExternalAwaitResolved { .. }
            | WorkflowEvent::ExternalAwaitFailed { .. } => {
                m.stash_transparent_external_event(scan_cursor);
                scan_cursor += 1;
            }
            ev if HistoryMatcher::is_update_event(ev) => {
                scan_cursor += 1;
            }
            WorkflowEvent::MarkerRecorded { .. }
            | WorkflowEvent::SideEffectRecorded { .. }
            | WorkflowEvent::TimerStarted { .. }
            | WorkflowEvent::TimerCancelled { .. }
            | WorkflowEvent::LocalActivityScheduled { .. } => {
                first_interleaved_command.get_or_insert(scan_cursor);
                scan_cursor += 1;
            }
            WorkflowEvent::TimerFired { .. }
            | WorkflowEvent::ChildWorkflowCompleted { .. }
            | WorkflowEvent::ChildWorkflowFailed { .. }
            | WorkflowEvent::LocalActivityCompleted { .. }
            | WorkflowEvent::LocalActivityFailed { .. } => {
                scan_cursor += 1;
            }
            _ => break,
        }
    }

    if let Some(command_cursor) = first_interleaved_command {
        m.cursor = command_cursor;
    }
    let tail = m.cursor..m.events.len();
    oracle_consume_progress(m, activity_id, tail);
    m.advance_to_next_unconsumed_event();
    HistoryMatch::ActivityInProgress { activity_id }
}

/// Consumes the start and heartbeat events of one activity in `range`.
fn oracle_consume_progress(
    m: &mut HistoryMatcher,
    activity_id: ActivityExecId,
    range: std::ops::Range<usize>,
) {
    for idx in range {
        match &m.events[idx] {
            WorkflowEvent::ActivityStarted {
                activity_id: id, ..
            }
            | WorkflowEvent::ActivityHeartbeat {
                activity_id: id, ..
            } if *id == activity_id => {
                m.consumed_out_of_order_events.insert(idx);
            }
            _ => {}
        }
    }
}

fn oracle_settle_terminal(
    m: &mut HistoryMatcher,
    terminal_cursor: usize,
    first_interleaved_command: Option<usize>,
    result: HistoryMatch,
) -> HistoryMatch {
    if let Some(command_cursor) = first_interleaved_command {
        m.consumed_out_of_order_events.insert(terminal_cursor);
        let activity_id = match &m.events[terminal_cursor] {
            WorkflowEvent::ActivityCompleted { activity_id, .. }
            | WorkflowEvent::ActivityFailed { activity_id, .. }
            | WorkflowEvent::ActivityTimedOut { activity_id, .. } => Some(*activity_id),
            _ => None,
        };
        if let Some(aid) = activity_id {
            oracle_consume_progress(m, aid, command_cursor..terminal_cursor);
        }
        m.cursor = command_cursor;
    } else {
        m.cursor = terminal_cursor + 1;
    }
    m.advance_to_next_unconsumed_event();
    result
}

/// `match_activity`, with the oracle scan.
fn oracle_match_activity(m: &mut HistoryMatcher, activity_name: &str) -> HistoryMatch {
    if !m.prepare_match() {
        return HistoryMatch::NoMatch;
    }
    let WorkflowEvent::ActivityScheduled {
        activity_id,
        name: recorded_name,
        ..
    } = &m.events[m.cursor]
    else {
        return HistoryMatch::Diverged {
            expected: format!("ActivityScheduled({activity_name})"),
            actual: HistoryMatcher::actual_event_name(&m.events[m.cursor]),
            event_index: i32::try_from(m.cursor).ok(),
        };
    };
    let activity_id = *activity_id;
    if recorded_name != activity_name {
        return HistoryMatch::Diverged {
            expected: format!("ActivityScheduled({activity_name})"),
            actual: format!("ActivityScheduled({recorded_name})"),
            event_index: i32::try_from(m.cursor).ok(),
        };
    }
    m.cursor += 1;
    oracle_scan_activity_terminal(m, activity_id, m.cursor)
}

// The external, timer and child scans before issue #2338, as the test
// oracle. The same rules as above apply.
pub(super) fn oracle_scan_ahead(m: &mut HistoryMatcher) {
    if m.external.signals.is_empty()
        && m.external.cancels.is_empty()
        && m.external.awaits.is_empty()
    {
        return;
    }

    let mut scan_cursor = m.cursor;
    while scan_cursor < m.events.len() {
        if m.is_consumed(scan_cursor) {
            scan_cursor += 1;
            continue;
        }

        match &m.events[scan_cursor] {
            WorkflowEvent::ExternalSignalDelivered { signal_id } => {
                let id = *signal_id;
                if let Some(p) = m.external.signals.iter_mut().find(|p| p.signal_id == id) {
                    p.terminal = Some(StashedSignalTerminal::Delivered);
                    m.consumed_signal_events.insert(scan_cursor);
                }
            }
            WorkflowEvent::ExternalSignalFailed {
                signal_id,
                reason_code,
            } => {
                let id = *signal_id;
                let code = reason_code.clone();
                if let Some(p) = m.external.signals.iter_mut().find(|p| p.signal_id == id) {
                    p.terminal = Some(StashedSignalTerminal::Failed(code));
                    m.consumed_signal_events.insert(scan_cursor);
                }
            }
            WorkflowEvent::ExternalCancelDelivered { cancel_id } => {
                let id = *cancel_id;
                if let Some(p) = m.external.cancels.iter_mut().find(|p| p.cancel_id == id) {
                    p.terminal = Some(StashedCancelTerminal::Delivered);
                    m.consumed_signal_events.insert(scan_cursor);
                }
            }
            WorkflowEvent::ExternalCancelFailed {
                cancel_id,
                reason_code,
            } => {
                let id = *cancel_id;
                let code = reason_code.clone();
                if let Some(p) = m.external.cancels.iter_mut().find(|p| p.cancel_id == id) {
                    p.terminal = Some(StashedCancelTerminal::Failed(code));
                    m.consumed_signal_events.insert(scan_cursor);
                }
            }
            event => {
                if let Some((id, terminal)) = HistoryMatcher::await_terminal_of(event)
                    && let Some(p) = m
                        .external
                        .awaits
                        .iter_mut()
                        .find(|p| p.await_id == id && p.terminal.is_none())
                {
                    p.terminal = Some(terminal);
                    m.consumed_signal_events.insert(scan_cursor);
                }
            }
        }
        scan_cursor += 1;
    }
}

#[allow(clippy::too_many_lines)]
fn oracle_match_timer_strict(
    m: &mut HistoryMatcher,
    timer_id: &str,
    expected_duration: Option<u64>,
) -> HistoryMatch {
    if !m.prepare_match() {
        return HistoryMatch::NoMatch;
    }

    let WorkflowEvent::TimerStarted {
        timer_id: recorded_id,
        duration_secs: recorded_duration,
    } = &m.events[m.cursor]
    else {
        return HistoryMatch::Diverged {
            expected: format!("TimerStarted({timer_id})"),
            actual: HistoryMatcher::actual_event_name(&m.events[m.cursor]),

            event_index: i32::try_from(m.cursor).ok(),
        };
    };

    if recorded_id.as_str() != timer_id {
        return HistoryMatch::Diverged {
            expected: format!("TimerStarted({timer_id})"),
            actual: format!("TimerStarted({recorded_id})"),

            event_index: i32::try_from(m.cursor).ok(),
        };
    }

    if let Some(expected) = expected_duration
        && *recorded_duration != expected
    {
        return HistoryMatch::Diverged {
            expected: format!("TimerStarted({timer_id}, duration={expected}s)"),
            actual: format!("TimerStarted({recorded_id}, duration={recorded_duration}s)"),

            event_index: i32::try_from(m.cursor).ok(),
        };
    }

    m.cursor += 1;
    let mut scan_cursor = m.cursor;
    let mut first_interleaved_command = None;

    while scan_cursor < m.events.len() {
        if m.is_consumed(scan_cursor) {
            scan_cursor += 1;
            continue;
        }

        if let WorkflowEvent::TimerFired { timer_id: id } = &m.events[scan_cursor]
            && id.as_str() == timer_id
        {
            let result = HistoryMatch::Matched {
                output: Value::Null,
            };
            return m.settle_terminal(scan_cursor, first_interleaved_command, result);
        }

        if matches!(
            m.events[scan_cursor],
            WorkflowEvent::ChildWorkflowStarted { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
        ) {
            first_interleaved_command.get_or_insert(scan_cursor);
            scan_cursor += 1;
            continue;
        }

        if let WorkflowEvent::SignalReceived { .. } = &m.events[scan_cursor] {
            m.stash_transparent_external_event(scan_cursor);
            scan_cursor += 1;
            continue;
        }

        match &m.events[scan_cursor] {
            WorkflowEvent::ExternalSignalRequested { .. }
            | WorkflowEvent::ExternalSignalDelivered { .. }
            | WorkflowEvent::ExternalSignalFailed { .. }
            | WorkflowEvent::ExternalCancelRequested { .. }
            | WorkflowEvent::ExternalCancelDelivered { .. }
            | WorkflowEvent::ExternalCancelFailed { .. }
            | WorkflowEvent::ExternalAwaitRequested { .. }
            | WorkflowEvent::ExternalAwaitResolved { .. }
            | WorkflowEvent::ExternalAwaitFailed { .. } => {
                m.stash_transparent_external_event(scan_cursor);
                scan_cursor += 1;
                continue;
            }
            _ => {}
        }

        if HistoryMatcher::is_update_event(&m.events[scan_cursor]) {
            scan_cursor += 1;
            continue;
        }

        if matches!(
            &m.events[scan_cursor],
            WorkflowEvent::TimerCancelled { .. } | WorkflowEvent::TimerStarted { .. }
        ) {
            first_interleaved_command.get_or_insert(scan_cursor);
            scan_cursor += 1;
            continue;
        }

        if matches!(
            &m.events[scan_cursor],
            WorkflowEvent::ActivityScheduled { .. }
                | WorkflowEvent::LocalActivityScheduled { .. }
                | WorkflowEvent::MarkerRecorded { .. }
                | WorkflowEvent::SideEffectRecorded { .. }
        ) {
            first_interleaved_command.get_or_insert(scan_cursor);
            scan_cursor += 1;
            continue;
        }

        if matches!(
            &m.events[scan_cursor],
            WorkflowEvent::ActivityStarted { .. }
                | WorkflowEvent::ActivityHeartbeat { .. }
                | WorkflowEvent::ActivityCompleted { .. }
                | WorkflowEvent::ActivityFailed { .. }
                | WorkflowEvent::ActivityTimedOut { .. }
                | WorkflowEvent::LocalActivityCompleted { .. }
                | WorkflowEvent::LocalActivityFailed { .. }
                | WorkflowEvent::ChildWorkflowCompleted { .. }
                | WorkflowEvent::ChildWorkflowFailed { .. }
                | WorkflowEvent::TimerFired { .. }
        ) {
            scan_cursor += 1;
            continue;
        }

        break;
    }

    HistoryMatch::NoMatch
}

fn oracle_match_child_workflow(
    m: &mut HistoryMatcher,
    workflow_name: &str,
    input: &Value,
) -> HistoryMatch {
    if !m.prepare_match() {
        return HistoryMatch::NoMatch;
    }

    let start_cursor = m.cursor;
    let WorkflowEvent::ChildWorkflowStarted {
        child_id,
        workflow_name: recorded_name,
        input: recorded_input,
    } = &m.events[m.cursor]
    else {
        return HistoryMatch::Diverged {
            expected: format!("ChildWorkflowStarted({workflow_name})"),
            actual: HistoryMatcher::actual_event_name(&m.events[m.cursor]),

            event_index: i32::try_from(m.cursor).ok(),
        };
    };
    let child_id = *child_id;

    if recorded_name != workflow_name {
        return HistoryMatch::Diverged {
            expected: format!("ChildWorkflowStarted({workflow_name})"),
            actual: format!("ChildWorkflowStarted({recorded_name})"),

            event_index: i32::try_from(m.cursor).ok(),
        };
    }
    if recorded_input != input {
        return HistoryMatch::Diverged {
            expected: format!("ChildWorkflowInput({input})"),
            actual: format!("ChildWorkflowInput({recorded_input})"),

            event_index: i32::try_from(m.cursor).ok(),
        };
    }

    let mut scan_cursor = m.cursor + 1;

    while scan_cursor < m.events.len() {
        match &m.events[scan_cursor] {
            WorkflowEvent::ChildWorkflowCompleted {
                child_id: id,
                output,
            } if *id == child_id => {
                let output = output.clone();
                m.consumed_out_of_order_events.insert(scan_cursor);
                m.cursor = start_cursor + 1;
                m.advance_to_next_unconsumed_event();
                return HistoryMatch::Matched { output };
            }
            WorkflowEvent::ChildWorkflowFailed {
                child_id: id,
                error,
                error_type,
                details,
                non_retryable,
            } if *id == child_id => {
                let error = error.clone();
                let error_type = error_type.clone().unwrap_or_else(|| "Error".to_string());
                let details = details.clone();
                let non_retryable = non_retryable.unwrap_or(false);
                m.consumed_out_of_order_events.insert(scan_cursor);
                m.cursor = start_cursor + 1;
                m.advance_to_next_unconsumed_event();
                return HistoryMatch::Failed {
                    error,
                    attempt: 1,
                    error_type,
                    details,
                    non_retryable,
                };
            }
            _ => scan_cursor += 1,
        }
    }

    m.cursor = start_cursor + 1;
    m.advance_to_next_unconsumed_event();
    HistoryMatch::ChildInProgress { child_id }
}

// The signal stash searches and the signal scan before issue #2349, as
// the test oracle. Comments are dropped, and the logic is unchanged. Each
// search walks every entry in push order, as the old `VecDeque` search
// did. It uses the `SignalStash` API in place of the deque.
fn oracle_claim_buffered_signal_position(
    m: &mut HistoryMatcher,
    signal_name: &str,
    predicate: Option<SignalPredicate<'_>>,
) -> Option<usize> {
    for (push, entry) in m.pending_signals.numbered() {
        if entry.name != signal_name {
            continue;
        }
        match predicate {
            Some(accepts) if !accepts(entry.index, &entry.payload) => {
                m.predicate_rejected_signal_events.insert(entry.index);
            }
            _ => return Some(push),
        }
    }
    None
}

#[allow(clippy::too_many_lines)]
pub(super) fn oracle_match_signal_inner(
    m: &mut HistoryMatcher,
    signal_name: &str,
    tolerate_interleaved: Option<&str>,
    predicate: Option<SignalPredicate<'_>>,
) -> HistoryMatch {
    if let Some(push) = oracle_claim_buffered_signal_position(m, signal_name, predicate)
        && let Some(entry) = m.pending_signals.remove(push)
    {
        return HistoryMatch::Matched {
            output: entry.payload,
        };
    }

    m.advance_to_next_unconsumed_event();
    if !m.is_replaying() {
        return HistoryMatch::NoMatch;
    }

    let mut scan_cursor = m.cursor;
    let mut first_interleaved_command = None;
    while scan_cursor < m.events.len() {
        if m.is_consumed(scan_cursor) {
            scan_cursor += 1;
            continue;
        }

        match &m.events[scan_cursor] {
            WorkflowEvent::SignalReceived {
                signal_name: recorded_name,
                payload,
            } if recorded_name == signal_name
                && predicate.is_some_and(|accepts| !accepts(scan_cursor, payload)) =>
            {
                m.predicate_rejected_signal_events.insert(scan_cursor);
                m.stash_transparent_external_event(scan_cursor);
                scan_cursor += 1;
            }
            WorkflowEvent::SignalReceived {
                signal_name: recorded_name,
                payload,
            } if recorded_name == signal_name => {
                let output = payload.clone();
                m.consumed_signal_events.insert(scan_cursor);
                m.cursor =
                    first_interleaved_command.unwrap_or_else(|| scan_cursor.saturating_add(1));
                m.advance_to_next_unconsumed_event();

                return HistoryMatch::Matched { output };
            }
            WorkflowEvent::SignalReceived { .. } => {
                m.stash_transparent_external_event(scan_cursor);
                scan_cursor += 1;
            }
            ev if HistoryMatcher::is_update_event(ev) => {
                scan_cursor += 1;
            }
            WorkflowEvent::TimerStarted { timer_id, .. }
                if HistoryMatcher::signal_timeout_race_name(timer_id.as_str())
                    == Some(signal_name) =>
            {
                scan_cursor += 1;
            }
            WorkflowEvent::MarkerRecorded { name, .. }
                if tolerate_interleaved == Some(name.as_str()) =>
            {
                return HistoryMatch::NoMatch;
            }
            WorkflowEvent::ActivityScheduled { .. }
            | WorkflowEvent::ChildWorkflowStarted { .. }
            | WorkflowEvent::LocalActivityScheduled { .. }
            | WorkflowEvent::MarkerRecorded { .. }
            | WorkflowEvent::SideEffectRecorded { .. }
            | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
            | WorkflowEvent::TimerCancelled { .. }
            | WorkflowEvent::TimerStarted { .. } => {
                first_interleaved_command.get_or_insert(scan_cursor);
                scan_cursor += 1;
            }
            WorkflowEvent::ActivityStarted { .. }
            | WorkflowEvent::ActivityHeartbeat { .. }
            | WorkflowEvent::ActivityCompleted { .. }
            | WorkflowEvent::ActivityFailed { .. }
            | WorkflowEvent::ActivityTimedOut { .. }
            | WorkflowEvent::ChildWorkflowCompleted { .. }
            | WorkflowEvent::ChildWorkflowFailed { .. }
            | WorkflowEvent::LocalActivityCompleted { .. }
            | WorkflowEvent::LocalActivityFailed { .. }
            | WorkflowEvent::TimerFired { .. } => {
                scan_cursor += 1;
            }
            WorkflowEvent::ExternalSignalRequested { .. }
            | WorkflowEvent::ExternalSignalDelivered { .. }
            | WorkflowEvent::ExternalSignalFailed { .. }
            | WorkflowEvent::ExternalCancelRequested { .. }
            | WorkflowEvent::ExternalCancelDelivered { .. }
            | WorkflowEvent::ExternalCancelFailed { .. }
            | WorkflowEvent::ExternalAwaitRequested { .. }
            | WorkflowEvent::ExternalAwaitResolved { .. }
            | WorkflowEvent::ExternalAwaitFailed { .. } => {
                m.stash_transparent_external_event(scan_cursor);
                scan_cursor += 1;
            }
            other => {
                if tolerate_interleaved.is_some() {
                    first_interleaved_command.get_or_insert(scan_cursor);
                    scan_cursor += 1;
                    continue;
                }
                if first_interleaved_command.is_some() {
                    return HistoryMatch::NoMatch;
                }
                return HistoryMatch::Diverged {
                    expected: format!("SignalReceived({signal_name})"),
                    actual: HistoryMatcher::actual_event_name(other),

                    event_index: i32::try_from(m.cursor).ok(),
                };
            }
        }
    }

    HistoryMatch::NoMatch
}

fn oracle_claim_pending_signal(m: &mut HistoryMatcher, signal_name: &str) -> Vec<(usize, Value)> {
    m.prepare_match();
    m.note_signal_probe(signal_name);

    let pushes = m
        .pending_signals
        .numbered()
        .filter(|(_, entry)| {
            entry.name == signal_name && !m.race_reserved_signal_events.contains(&entry.index)
        })
        .map(|(push, _)| push)
        .collect();
    let matched = m.pending_signals.remove_all(pushes);
    for entry in &matched {
        m.consumed_signal_events.insert(entry.index);
    }
    matched
        .into_iter()
        .map(|entry| (entry.index, entry.payload))
        .collect()
}

fn oracle_try_claim_pending_signal(m: &mut HistoryMatcher, signal_name: &str) -> Option<Value> {
    m.prepare_match();
    m.note_signal_probe(signal_name);
    let (push, _) = m.pending_signals.numbered().find(|(_, entry)| {
        entry.name == signal_name && !m.race_reserved_signal_events.contains(&entry.index)
    })?;
    let entry = m.pending_signals.remove(push)?;
    m.consumed_signal_events.insert(entry.index);
    Some(entry.payload)
}

#[allow(clippy::too_many_lines)]
fn oracle_match_signal_or_timer(
    m: &mut HistoryMatcher,
    signal_name: &str,
    timer_id: &str,
    expected_duration: Option<u64>,
) -> SignalOrTimerMatch {
    let replaying = m.prepare_match();

    let race_pos = m.cursor;
    let early = m
        .pending_signals
        .numbered()
        .find(|(_, entry)| entry.name == signal_name && entry.index < race_pos)
        .map(|(push, _)| push);
    if let Some(push) = early
        && let Some(entry) = m.pending_signals.remove(push)
    {
        return SignalOrTimerMatch::SignalWon {
            payload: entry.payload,
        };
    }

    if !replaying {
        return SignalOrTimerMatch::NoMatch;
    }

    let WorkflowEvent::TimerStarted {
        timer_id: recorded_id,
        duration_secs: recorded_duration,
    } = &m.events[m.cursor]
    else {
        return SignalOrTimerMatch::Diverged {
            expected: format!("TimerStarted({timer_id})"),
            actual: HistoryMatcher::actual_event_name(&m.events[m.cursor]),

            event_index: i32::try_from(m.cursor).ok(),
        };
    };

    if recorded_id.as_str() != timer_id {
        return SignalOrTimerMatch::Diverged {
            expected: format!("TimerStarted({timer_id})"),
            actual: format!("TimerStarted({recorded_id})"),

            event_index: i32::try_from(m.cursor).ok(),
        };
    }

    if let Some(expected) = expected_duration
        && *recorded_duration != expected
    {
        return SignalOrTimerMatch::Diverged {
            expected: format!("TimerStarted({timer_id}, duration={expected}s)"),
            actual: format!("TimerStarted({recorded_id}, duration={recorded_duration}s)"),

            event_index: i32::try_from(m.cursor).ok(),
        };
    }

    m.cursor += 1;
    let mut scan_cursor = m.cursor;
    let mut first_interleaved_command = None;

    while scan_cursor < m.events.len() {
        if m.is_consumed(scan_cursor) {
            let stashed = m
                .pending_signals
                .numbered()
                .find(|(_, entry)| entry.index == scan_cursor && entry.name == signal_name)
                .map(|(push, _)| push);
            if let Some(push) = stashed
                && let Some(entry) = m.pending_signals.remove(push)
            {
                m.settle_race_signal_won(scan_cursor, first_interleaved_command, timer_id);
                return SignalOrTimerMatch::SignalWon {
                    payload: entry.payload,
                };
            }
            scan_cursor += 1;
            continue;
        }

        match &m.events[scan_cursor] {
            WorkflowEvent::SignalReceived {
                signal_name: recorded_name,
                payload,
            } if recorded_name == signal_name => {
                let payload = payload.clone();
                m.settle_race_signal_won(scan_cursor, first_interleaved_command, timer_id);
                return SignalOrTimerMatch::SignalWon { payload };
            }

            WorkflowEvent::TimerFired { timer_id: id } if id.as_str() == timer_id => {
                let loser_index = (scan_cursor + 1..m.events.len()).find(|idx| {
                    !m.late_race_signal_events.contains(idx)
                        && matches!(
                            &m.events[*idx],
                            WorkflowEvent::SignalReceived { signal_name: n, .. } if n == signal_name
                        )
                });
                if let Some(idx) = loser_index {
                    m.late_race_signal_events.insert(idx);
                }
                if let Some(command_cursor) = first_interleaved_command {
                    m.consumed_out_of_order_events.insert(scan_cursor);
                    m.cursor = command_cursor;
                } else {
                    m.cursor = scan_cursor + 1;
                }
                m.advance_to_next_unconsumed_event();
                return SignalOrTimerMatch::TimerWon;
            }

            WorkflowEvent::SignalReceived { .. } => {
                m.stash_transparent_external_event(scan_cursor);
                scan_cursor += 1;
            }

            ev if HistoryMatcher::is_update_event(ev) => {
                scan_cursor += 1;
            }

            WorkflowEvent::ChildWorkflowStarted { .. }
            | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
            | WorkflowEvent::ActivityScheduled { .. }
            | WorkflowEvent::LocalActivityScheduled { .. }
            | WorkflowEvent::MarkerRecorded { .. }
            | WorkflowEvent::SideEffectRecorded { .. }
            | WorkflowEvent::TimerStarted { .. }
            | WorkflowEvent::TimerCancelled { .. } => {
                first_interleaved_command.get_or_insert(scan_cursor);
                scan_cursor += 1;
            }

            WorkflowEvent::ActivityStarted { .. }
            | WorkflowEvent::ActivityHeartbeat { .. }
            | WorkflowEvent::ActivityCompleted { .. }
            | WorkflowEvent::ActivityFailed { .. }
            | WorkflowEvent::ActivityTimedOut { .. }
            | WorkflowEvent::LocalActivityCompleted { .. }
            | WorkflowEvent::LocalActivityFailed { .. }
            | WorkflowEvent::ChildWorkflowCompleted { .. }
            | WorkflowEvent::ChildWorkflowFailed { .. }
            | WorkflowEvent::TimerFired { .. } => {
                scan_cursor += 1;
            }

            WorkflowEvent::ExternalSignalRequested { .. }
            | WorkflowEvent::ExternalSignalDelivered { .. }
            | WorkflowEvent::ExternalSignalFailed { .. }
            | WorkflowEvent::ExternalCancelRequested { .. }
            | WorkflowEvent::ExternalCancelDelivered { .. }
            | WorkflowEvent::ExternalCancelFailed { .. }
            | WorkflowEvent::ExternalAwaitRequested { .. }
            | WorkflowEvent::ExternalAwaitResolved { .. }
            | WorkflowEvent::ExternalAwaitFailed { .. } => {
                m.stash_transparent_external_event(scan_cursor);
                scan_cursor += 1;
            }

            _ => break,
        }
    }

    if let Some(command_cursor) = first_interleaved_command {
        m.cursor = command_cursor;
        m.advance_to_next_unconsumed_event();
    }
    SignalOrTimerMatch::InProgress
}

fn oracle_has_unconsumed_signal(m: &HistoryMatcher, signal_name: &str) -> bool {
    if m.pending_signals
        .iter()
        .any(|entry| entry.name == signal_name)
    {
        return true;
    }
    m.events.iter().enumerate().skip(m.cursor).any(|(i, e)| {
        !m.is_consumed(i)
            && matches!(
                e,
                WorkflowEvent::SignalReceived { signal_name: n, .. } if n == signal_name
            )
    })
}

fn oracle_signal_candidates(m: &HistoryMatcher, signal_name: &str) -> Vec<(usize, Value)> {
    let buffered = m
        .pending_signals
        .iter()
        .filter(|entry| entry.name == signal_name)
        .map(|entry| (entry.index, entry.payload.clone()));
    let recorded = m
        .events
        .iter()
        .enumerate()
        .skip(m.cursor)
        .filter_map(|(index, event)| match event {
            WorkflowEvent::SignalReceived {
                signal_name: name,
                payload,
            } if name == signal_name && !m.is_consumed(index) => Some((index, payload.clone())),
            _ => None,
        });
    buffered.chain(recorded).collect()
}

fn oracle_unconsumed_signals_by_name(
    m: &HistoryMatcher,
) -> std::collections::BTreeMap<String, u64> {
    let mut counts: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    let mut cursor = m.cursor;
    while cursor < m.events.len() {
        if let WorkflowEvent::SignalReceived { signal_name, .. } = &m.events[cursor]
            && !m.is_consumed(cursor)
            && !m.late_race_signal_events.contains(&cursor)
        {
            *counts.entry(signal_name.clone()).or_insert(0) += 1;
        }
        cursor += 1;
    }
    for entry in m.pending_signals.iter() {
        if !m.late_race_signal_events.contains(&entry.index) {
            *counts.entry(entry.name.clone()).or_insert(0) += 1;
        }
    }
    counts
}

// The cut and the restore of a view before issue #2349. The old deque
// operations become plain stash calls. The cut takes the hidden entries
// in push order. The restore takes every entry out, adds the hidden
// entries, runs a stable sort by event index and pushes all of them.
fn oracle_cut_view(m: &mut HistoryMatcher, horizon: usize) -> Option<ViewCut> {
    if horizon >= m.events.len() {
        return None;
    }
    let tail = m.events.split_off(horizon);
    let hidden: Vec<usize> = m
        .pending_signals
        .numbered()
        .filter(|(_, entry)| entry.index >= horizon)
        .map(|(push, _)| push)
        .collect();
    let mut hidden_signals = Vec::new();
    for push in hidden {
        hidden_signals.extend(m.pending_signals.remove(push));
    }
    Some(ViewCut {
        tail,
        hidden_signals,
        cursor: m.cursor,
    })
}

fn oracle_restore_view(m: &mut HistoryMatcher, cut: ViewCut) {
    let horizon = m.events.len();
    m.events.extend(cut.tail);
    let kept: Vec<usize> = m.pending_signals.numbered().map(|(push, _)| push).collect();
    let mut all = Vec::new();
    for push in kept {
        all.extend(m.pending_signals.remove(push));
    }
    all.extend(cut.hidden_signals);
    all.sort_by_key(|entry| entry.index);
    for entry in all {
        m.pending_signals
            .push(entry.name, entry.payload, entry.index);
    }
    if cut.cursor > horizon {
        m.cursor = cut.cursor;
    }
}

fn scheduled(id: ActivityExecId, name: &str) -> WorkflowEvent {
    WorkflowEvent::ActivityScheduled {
        activity_id: id,
        name: name.into(),
        input: Value::Null,
        queue: "default".into(),
        result_cap: None,
    }
}

fn completed(id: ActivityExecId, output: Value) -> WorkflowEvent {
    WorkflowEvent::ActivityCompleted {
        activity_id: id,
        output,
    }
}

fn signal(name: &str, payload: Value) -> WorkflowEvent {
    WorkflowEvent::SignalReceived {
        signal_name: name.into(),
        payload,
    }
}

/// A recorded history of `n` activities.
#[derive(Debug, Clone, Copy)]
enum Shape {
    /// All schedules, then the completions in order.
    FanOut,
    /// All schedules, then the completions in reverse order.
    FanOutReversed,
    /// All schedules, then one signal per activity, then the completions.
    FanOutWithSignals,
    /// Each schedule is followed by its completion.
    Sequential,
}

fn history(shape: Shape, n: usize) -> Vec<WorkflowEvent> {
    let ids: Vec<ActivityExecId> = (0..n).map(|_| ActivityExecId::new()).collect();
    let done = |i: usize| completed(ids[i], serde_json::json!(i));
    let mut events: Vec<WorkflowEvent> = Vec::with_capacity(3 * n);
    if matches!(shape, Shape::Sequential) {
        for (i, id) in ids.iter().enumerate() {
            events.push(scheduled(*id, "charge"));
            events.push(done(i));
        }
        return events;
    }
    events.extend(ids.iter().map(|id| scheduled(*id, "charge")));
    if matches!(shape, Shape::FanOutWithSignals) {
        events.extend((0..n).map(|i| signal("tick", serde_json::json!(i))));
    }
    if matches!(shape, Shape::FanOutReversed) {
        events.extend((0..n).rev().map(done));
    } else {
        events.extend((0..n).map(done));
    }
    events
}

/// The scan steps of a full replay of `shape` with `n` activities.
fn replay_steps(shape: Shape, n: usize) -> u64 {
    let mut matcher = HistoryMatcher::new(history(shape, n));
    steps_of(|| {
        for _ in 0..n {
            let result = matcher.match_activity("charge");
            assert!(
                matches!(result, HistoryMatch::Matched { .. }),
                "{shape:?}: {result:?}"
            );
        }
    })
}

/// A replay of N activities costs O(N log N) steps or less, not O(N²).
/// A doubling of N then costs less than 2.5 times the steps. A
/// quadratic scan costs about 4 times.
#[test]
fn replay_steps_grow_near_linearly_with_the_fan_out() {
    for shape in [
        Shape::FanOut,
        Shape::FanOutReversed,
        Shape::FanOutWithSignals,
        Shape::Sequential,
    ] {
        let small = replay_steps(shape, 256);
        let large = replay_steps(shape, 512);
        assert!(
            large * 2 < small * 5,
            "{shape:?}: {small} steps at N=256, {large} at N=512"
        );
    }
}

/// The scan finds each terminal of a wide fan-out in history order.
#[test]
fn a_fan_out_replays_every_output_in_order() {
    for shape in [
        Shape::FanOut,
        Shape::FanOutReversed,
        Shape::FanOutWithSignals,
    ] {
        let mut matcher = HistoryMatcher::new(history(shape, 64));
        for i in 0..64 {
            assert_eq!(
                matcher.match_activity("charge"),
                HistoryMatch::Matched {
                    output: serde_json::json!(i)
                },
                "{shape:?}"
            );
        }
        if matches!(shape, Shape::FanOutWithSignals) {
            for i in 0..64 {
                assert_eq!(
                    matcher.match_signal("tick"),
                    HistoryMatch::Matched {
                        output: serde_json::json!(i)
                    }
                );
            }
        }
        assert!(!matcher.is_replaying(), "{shape:?}");
    }
}

/// Paddings for the edge tests. With no padding, the scan ends inside
/// its walk. With 20 passed events and a forced budget, it ends on the
/// index.
const PADDINGS: [usize; 2] = [0, 20];

/// Runs `run` for each padding, with the production walk rule and with
/// every scan forced onto the index.
fn each_mode(mut run: impl FnMut(usize)) {
    for pad in PADDINGS {
        for budget in [None, Some(0)] {
            with_budget(budget, || run(pad));
        }
    }
}

/// `n` events that every activity scan steps over.
fn padding(n: usize) -> Vec<WorkflowEvent> {
    (0..n)
        .map(|_| WorkflowEvent::UpdateAdmitted {
            update_id: UpdateId::new(),
            name: "u".into(),
            input: Value::Null,
            timestamp: jiff::Timestamp::UNIX_EPOCH,
        })
        .collect()
}

/// Joins history parts in order.
fn join(parts: Vec<Vec<WorkflowEvent>>) -> Vec<WorkflowEvent> {
    parts.into_iter().flatten().collect()
}

/// A second `ActivityScheduled` with the same id stops the scan.
#[test]
fn a_repeated_schedule_of_the_same_id_stops_the_scan() {
    each_mode(|pad| {
        let a = ActivityExecId::new();
        let mut matcher = HistoryMatcher::new(join(vec![
            vec![scheduled(a, "x")],
            padding(pad),
            vec![scheduled(a, "x"), completed(a, Value::Null)],
        ]));
        assert_eq!(
            matcher.match_activity("x"),
            HistoryMatch::ActivityInProgress { activity_id: a },
            "pad {pad}"
        );
        assert_eq!(matcher.cursor, 1, "pad {pad}");
    });
}

/// An unexpected event stops the scan. The cursor goes back to the first
/// interleaved command.
#[test]
fn an_unexpected_event_stops_the_scan_and_rewinds() {
    each_mode(|pad| {
        let a = ActivityExecId::new();
        let b = ActivityExecId::new();
        let mut matcher = HistoryMatcher::new(join(vec![
            vec![scheduled(a, "x"), scheduled(b, "y")],
            padding(pad),
            vec![
                WorkflowEvent::WorkflowCompleted {
                    output: Value::Null,
                },
                completed(a, Value::Null),
            ],
        ]));
        assert_eq!(
            matcher.match_activity("x"),
            HistoryMatch::ActivityInProgress { activity_id: a },
            "pad {pad}"
        );
        assert_eq!(matcher.cursor, 1, "pad {pad}");
    });
}

/// The scan stashes signals before the terminal, in history order. It
/// leaves signals after the terminal in place.
#[test]
fn the_scan_stashes_only_the_signals_before_the_terminal() {
    each_mode(|pad| {
        let a = ActivityExecId::new();
        let mut matcher = HistoryMatcher::new(join(vec![
            vec![scheduled(a, "x")],
            padding(pad),
            vec![
                signal("s", serde_json::json!(1)),
                signal("s", serde_json::json!(2)),
                completed(a, serde_json::json!("done")),
                signal("s", serde_json::json!(3)),
            ],
        ]));
        assert_eq!(
            matcher.match_activity("x"),
            HistoryMatch::Matched {
                output: serde_json::json!("done")
            },
            "pad {pad}"
        );
        let stashed: Vec<usize> = matcher.pending_signals.iter().map(|s| s.index).collect();
        assert_eq!(stashed, vec![1 + pad, 2 + pad], "pad {pad}");
        for want in 1..=3 {
            assert_eq!(
                matcher.match_signal("s"),
                HistoryMatch::Matched {
                    output: serde_json::json!(want)
                },
                "pad {pad}"
            );
        }
    });
}

/// A scan inside a cut view does not see the hidden tail. A scan after
/// the restore sees it, even when the index was built during the cut.
#[test]
fn a_scan_sees_the_events_that_a_restore_brings_back() {
    each_mode(|pad| {
        let a = ActivityExecId::new();
        let b = ActivityExecId::new();
        let events = join(vec![
            vec![scheduled(a, "x"), scheduled(b, "y")],
            padding(pad),
            vec![
                completed(a, serde_json::json!("a")),
                completed(b, serde_json::json!("b")),
            ],
        ]);
        let horizon = events.len() - 1;
        let mut matcher = HistoryMatcher::new(events);
        let cut = matcher.cut_view(horizon).expect("the cut hides an event");
        assert_eq!(
            matcher.match_activity("x"),
            HistoryMatch::Matched {
                output: serde_json::json!("a")
            },
            "pad {pad}"
        );
        matcher.restore_view(cut);
        assert_eq!(
            matcher.match_activity("y"),
            HistoryMatch::Matched {
                output: serde_json::json!("b")
            },
            "pad {pad}"
        );
    });
}

/// A settle marks the progress events of its activity that sit between
/// the interleaved command and the terminal.
#[test]
fn a_settle_consumes_the_progress_events_of_its_activity() {
    each_mode(|pad| {
        let a = ActivityExecId::new();
        let b = ActivityExecId::new();
        let mut matcher = HistoryMatcher::new(join(vec![
            vec![
                scheduled(a, "x"),
                scheduled(b, "y"),
                WorkflowEvent::ActivityStarted {
                    activity_id: a,
                    worker_id: WorkerId::new("w"),
                },
                WorkflowEvent::ActivityHeartbeat {
                    activity_id: a,
                    details: Value::Null,
                },
                WorkflowEvent::ActivityHeartbeat {
                    activity_id: b,
                    details: Value::Null,
                },
            ],
            padding(pad),
            vec![completed(a, Value::Null), completed(b, Value::Null)],
        ]));
        assert!(matches!(
            matcher.match_activity("x"),
            HistoryMatch::Matched { .. }
        ));
        let mut consumed: Vec<usize> = matcher
            .consumed_out_of_order_events
            .iter()
            .copied()
            .collect();
        consumed.sort_unstable();
        assert_eq!(consumed, vec![2, 3, 5 + pad], "pad {pad}");
        assert!(matches!(
            matcher.match_activity("y"),
            HistoryMatch::Matched { .. }
        ));
        assert!(!matcher.is_replaying(), "pad {pad}");
    });
}

/// An interleaved schedule past the walk becomes the cursor after the
/// scan. Only the index can find it.
#[test]
fn an_interleaved_schedule_past_the_walk_becomes_the_cursor() {
    for budget in [None, Some(0)] {
        with_budget(budget, interleaved_schedule_past_the_walk);
    }
}

fn interleaved_schedule_past_the_walk() {
    let a = ActivityExecId::new();
    let b = ActivityExecId::new();
    let mut matcher = HistoryMatcher::new(join(vec![
        vec![scheduled(a, "x")],
        padding(20),
        vec![
            scheduled(b, "y"),
            completed(a, serde_json::json!("a")),
            completed(b, serde_json::json!("b")),
        ],
    ]));
    assert_eq!(
        matcher.match_activity("x"),
        HistoryMatch::Matched {
            output: serde_json::json!("a")
        }
    );
    assert_eq!(matcher.cursor, 21);
    assert_eq!(
        matcher.match_activity("y"),
        HistoryMatch::Matched {
            output: serde_json::json!("b")
        }
    );
}

/// One recorded event, over small pools of ids.
#[derive(Debug, Clone)]
enum Ev {
    Scheduled(usize, bool),
    Started(usize),
    Heartbeat(usize),
    Completed(usize),
    Failed(usize),
    TimedOut(usize),
    ChildStarted(usize),
    ChildCompleted(usize),
    Marker,
    SideEffect,
    TimerStarted(usize),
    TimerCancelled(usize),
    TimerFired(usize),
    LocalScheduled(usize),
    LocalCompleted(usize),
    Signal(bool),
    CancelRequested(usize),
    CancelDelivered(usize),
    Update,
    Paused,
    Completion,
    Detached(usize),
    ChildFailed(usize),
    LocalFailed(usize),
    SignalRequested(usize),
    SignalDelivered(usize),
    SignalFailed(usize),
    CancelFailed(usize),
    AwaitRequested(usize),
    AwaitResolved(usize),
    AwaitFailed(usize),
    UpdateCompleted,
    UpdateFailed,
    Failure,
    /// The deadline timer of a signal race, for the signal `t` or `s`
    /// (issue #2349).
    ReservedTimer(usize, bool),
    /// The fire of that deadline timer.
    ReservedFired(usize, bool),
    /// The settle marker of race 0, which bounds a race branch scan.
    RaceMarker,
    /// A run of update events that every scan steps over.
    Pad(usize),
}

fn ev() -> impl Strategy<Value = Ev> {
    let id = || 0..3_usize;
    prop_oneof![
        6 => (id(), any::<bool>()).prop_map(|(i, y)| Ev::Scheduled(i, y)),
        1 => id().prop_map(Ev::Started),
        1 => id().prop_map(Ev::Heartbeat),
        5 => id().prop_map(Ev::Completed),
        1 => id().prop_map(Ev::Failed),
        1 => id().prop_map(Ev::TimedOut),
        1 => id().prop_map(Ev::ChildStarted),
        1 => id().prop_map(Ev::ChildCompleted),
        1 => Just(Ev::Marker),
        1 => Just(Ev::SideEffect),
        1 => id().prop_map(Ev::TimerStarted),
        1 => id().prop_map(Ev::TimerCancelled),
        1 => id().prop_map(Ev::TimerFired),
        1 => id().prop_map(Ev::LocalScheduled),
        1 => id().prop_map(Ev::LocalCompleted),
        4 => any::<bool>().prop_map(Ev::Signal),
        1 => id().prop_map(Ev::CancelRequested),
        1 => id().prop_map(Ev::CancelDelivered),
        1 => Just(Ev::Update),
        1 => Just(Ev::Paused),
        1 => Just(Ev::Completion),
        1 => id().prop_map(Ev::Detached),
        1 => id().prop_map(Ev::ChildFailed),
        1 => id().prop_map(Ev::LocalFailed),
        1 => id().prop_map(Ev::SignalRequested),
        1 => id().prop_map(Ev::SignalDelivered),
        1 => id().prop_map(Ev::SignalFailed),
        1 => id().prop_map(Ev::CancelFailed),
        1 => id().prop_map(Ev::AwaitRequested),
        1 => id().prop_map(Ev::AwaitResolved),
        1 => id().prop_map(Ev::AwaitFailed),
        1 => Just(Ev::UpdateCompleted),
        1 => Just(Ev::UpdateFailed),
        1 => Just(Ev::Failure),
        1 => (id(), any::<bool>()).prop_map(|(i, t)| Ev::ReservedTimer(i, t)),
        1 => (id(), any::<bool>()).prop_map(|(i, t)| Ev::ReservedFired(i, t)),
        1 => Just(Ev::RaceMarker),
        3 => (1..24_usize).prop_map(Ev::Pad),
    ]
}

/// The signal name of a signal event or call.
const fn signal_name(t: bool) -> &'static str {
    if t { "t" } else { "s" }
}

/// The id of the deadline timer of signal race `seq` for the signal `t`
/// or `s`.
fn reserved_timer(seq: usize, t: bool) -> String {
    format!("__signal_timeout:{seq}:{}", signal_name(t))
}

/// The payload test of a predicate wait: an even payload.
fn even(payload: &Value) -> bool {
    payload.as_u64().is_some_and(|n| n % 2 == 0)
}

/// The fixed ids that one generated history uses.
struct Pools {
    activities: Vec<ActivityExecId>,
    children: Vec<ExecutionId>,
    cancels: Vec<ExternalCancelId>,
    signals: Vec<ExternalSignalId>,
    awaits: Vec<ExternalAwaitId>,
    targets: Vec<crate::types::ExternalTarget>,
}

impl Pools {
    fn new() -> Self {
        let children: Vec<ExecutionId> = (0..3).map(|_| ExecutionId::new()).collect();
        Self {
            activities: (0..3).map(|_| ActivityExecId::new()).collect(),
            targets: children
                .iter()
                .map(|c| crate::types::ExternalTarget::ExecutionId(*c))
                .collect(),
            children,
            cancels: (0..3).map(|_| ExternalCancelId::new()).collect(),
            signals: (0..3).map(|_| ExternalSignalId::new()).collect(),
            awaits: (0..3).map(|_| ExternalAwaitId::new()).collect(),
        }
    }

    /// The events of `evs`, in order. A pad becomes several events.
    fn history(&self, evs: &[Ev]) -> Vec<WorkflowEvent> {
        let mut events = Vec::new();
        for ev in evs {
            match ev {
                Ev::Pad(n) => events.extend((0..*n).map(|_| self.event(&Ev::Update, 0))),
                other => events.push(self.event(other, events.len())),
            }
        }
        events
    }

    #[allow(clippy::too_many_lines)]
    fn event(&self, ev: &Ev, at: usize) -> WorkflowEvent {
        let a = |i: usize| self.activities[i];
        let payload = serde_json::json!(at);
        match ev {
            Ev::Scheduled(i, y) => scheduled(a(*i), if *y { "y" } else { "x" }),
            Ev::Started(i) => WorkflowEvent::ActivityStarted {
                activity_id: a(*i),
                worker_id: WorkerId::new("w"),
            },
            Ev::Heartbeat(i) => WorkflowEvent::ActivityHeartbeat {
                activity_id: a(*i),
                details: payload,
            },
            Ev::Completed(i) => completed(a(*i), payload),
            Ev::Failed(i) => WorkflowEvent::ActivityFailed {
                activity_id: a(*i),
                error: format!("e{at}"),
                attempt: 1,
                error_type: "Error".into(),
                non_retryable: false,
                details: None,
            },
            Ev::TimedOut(i) => WorkflowEvent::ActivityTimedOut {
                activity_id: a(*i),
                timeout_type: TimeoutType::StartToClose,
            },
            Ev::ChildStarted(i) => WorkflowEvent::ChildWorkflowStarted {
                child_id: self.children[*i],
                workflow_name: "child".into(),
                input: Value::Null,
            },
            Ev::ChildCompleted(i) => WorkflowEvent::ChildWorkflowCompleted {
                child_id: self.children[*i],
                output: payload,
            },
            Ev::Marker => WorkflowEvent::MarkerRecorded {
                name: "m".into(),
                details: payload,
            },
            Ev::SideEffect => WorkflowEvent::SideEffectRecorded {
                kind: SideEffectKind::Random,
                name: None,
                value: payload,
            },
            Ev::TimerStarted(i) => WorkflowEvent::TimerStarted {
                timer_id: TimerId::new(format!("t{i}")),
                duration_secs: 1,
            },
            Ev::TimerCancelled(i) => WorkflowEvent::TimerCancelled {
                timer_id: TimerId::new(format!("t{i}")),
            },
            Ev::TimerFired(i) => WorkflowEvent::TimerFired {
                timer_id: TimerId::new(format!("t{i}")),
            },
            Ev::LocalScheduled(i) => WorkflowEvent::LocalActivityScheduled {
                activity_id: a(*i),
                name: "local".into(),
                input: Value::Null,
                resolved: false,
                retry_policy: None,
                start_to_close_nanos: None,
            },
            Ev::LocalCompleted(i) => WorkflowEvent::LocalActivityCompleted {
                activity_id: a(*i),
                output: payload,
            },
            Ev::Signal(t) => signal(signal_name(*t), payload),
            Ev::CancelRequested(i) => WorkflowEvent::ExternalCancelRequested {
                cancel_id: self.cancels[*i],
                target: self.targets[*i].clone(),
            },
            Ev::CancelDelivered(i) => WorkflowEvent::ExternalCancelDelivered {
                cancel_id: self.cancels[*i],
            },
            Ev::Update => WorkflowEvent::UpdateAdmitted {
                update_id: UpdateId::new(),
                name: "u".into(),
                input: Value::Null,
                timestamp: jiff::Timestamp::UNIX_EPOCH,
            },
            Ev::Paused => WorkflowEvent::WorkflowExecutionPaused {
                paused_at: jiff::Timestamp::UNIX_EPOCH,
                reason: None,
                actor: "op".into(),
            },
            Ev::Completion => WorkflowEvent::WorkflowCompleted { output: payload },
            Ev::Detached(i) => WorkflowEvent::ChildWorkflowSpawnedDetached {
                child_id: self.children[*i],
                workflow_name: "child".into(),
                input: Value::Null,
                parent_close_policy: ParentClosePolicy::Abandon,
            },
            Ev::ChildFailed(i) => WorkflowEvent::ChildWorkflowFailed {
                child_id: self.children[*i],
                error: format!("e{at}"),
                error_type: None,
                details: None,
                non_retryable: None,
            },
            Ev::LocalFailed(i) => WorkflowEvent::LocalActivityFailed {
                activity_id: a(*i),
                error: format!("e{at}"),
                attempt: 1,
                retry_delay_ms: None,
            },
            Ev::SignalRequested(i) => WorkflowEvent::ExternalSignalRequested {
                signal_id: self.signals[*i],
                target: self.targets[*i].clone(),
                signal_name: "go".into(),
                payload,
                idempotency_key: None,
            },
            Ev::SignalDelivered(i) => WorkflowEvent::ExternalSignalDelivered {
                signal_id: self.signals[*i],
            },
            Ev::SignalFailed(i) => WorkflowEvent::ExternalSignalFailed {
                signal_id: self.signals[*i],
                reason_code: format!("gone{at}"),
            },
            Ev::CancelFailed(i) => WorkflowEvent::ExternalCancelFailed {
                cancel_id: self.cancels[*i],
                reason_code: format!("gone{at}"),
            },
            Ev::AwaitRequested(i) => WorkflowEvent::ExternalAwaitRequested {
                await_id: self.awaits[*i],
                target: self.children[*i],
            },
            Ev::AwaitResolved(i) => WorkflowEvent::ExternalAwaitResolved {
                await_id: self.awaits[*i],
                output: payload,
            },
            Ev::AwaitFailed(i) => WorkflowEvent::ExternalAwaitFailed {
                await_id: self.awaits[*i],
                reason_code: format!("gone{at}"),
                message: None,
                error_type: None,
                details: None,
                non_retryable: None,
            },
            Ev::UpdateCompleted => WorkflowEvent::UpdateCompleted {
                update_id: UpdateId::new(),
                output: payload,
            },
            Ev::UpdateFailed => WorkflowEvent::UpdateFailed {
                update_id: UpdateId::new(),
                error: format!("e{at}"),
            },
            Ev::Failure => WorkflowEvent::WorkflowFailed {
                error: format!("e{at}"),
                error_type: None,
                details: None,
                non_retryable: None,
            },
            Ev::ReservedTimer(i, t) => WorkflowEvent::TimerStarted {
                timer_id: TimerId::new(reserved_timer(*i, *t)),
                duration_secs: 1,
            },
            Ev::ReservedFired(i, t) => WorkflowEvent::TimerFired {
                timer_id: TimerId::new(reserved_timer(*i, *t)),
            },
            Ev::RaceMarker => WorkflowEvent::MarkerRecorded {
                name: "race_winner:0".into(),
                details: payload,
            },
            Ev::Pad(_) => unreachable!("`history` expands a pad"),
        }
    }
}

/// One matcher call.
#[derive(Debug, Clone)]
enum Op {
    Activity(bool),
    /// Matches the activity, timer or child at the cursor, so that its
    /// scan runs.
    AtCursor,
    Signal(bool),
    Timer(usize),
    Local,
    Child,
    Cancel(usize),
    ExternalSignal(usize),
    Await(usize),
    /// Appends a consumed event, as a resident workflow does.
    Append(Ev),
    Cut(usize),
    Restore,
    /// Moves the cursor back by this many events. No production path
    /// moves the cursor below the start of the last scan. The scan must
    /// still match the old one after such a move (issue #2346).
    Rewind(usize),
    /// Moves the cursor forward by this many events, and consumes none.
    /// A later rewind then finds unconsumed terminals below the range of
    /// the last scan (issue #2346).
    Skip(usize),
    /// Runs `prepare_match` only. The state is then compared right after
    /// the external scan, before another scan can stash a terminal.
    Prepare,
    /// A payload-matching wait for an even payload (issue #2349).
    SignalWhere(bool),
    /// The signal branch of race 0 (issue #2349).
    RaceSignal(bool),
    /// A non-blocking receive (issue #2349).
    TryClaim(bool),
    /// A push handler claim (issue #2349).
    ClaimAll(bool),
    /// A signal-or-deadline race with this sequence number (issue #2349).
    SignalOrTimer(usize, bool),
    /// The pure signal reads, which change no state (issue #2349).
    Probe(bool),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => any::<bool>().prop_map(Op::Activity),
        6 => Just(Op::AtCursor),
        1 => any::<bool>().prop_map(Op::Signal),
        1 => (0..3_usize).prop_map(Op::Timer),
        1 => Just(Op::Local),
        1 => Just(Op::Child),
        1 => (0..3_usize).prop_map(Op::Cancel),
        1 => (0..3_usize).prop_map(Op::ExternalSignal),
        1 => (0..3_usize).prop_map(Op::Await),
        1 => ev().prop_filter("a pad is not one event", |e| !matches!(e, Ev::Pad(_))).prop_map(Op::Append),
        1 => (0..80_usize).prop_map(Op::Cut),
        1 => Just(Op::Restore),
        1 => (1..30_usize).prop_map(Op::Rewind),
        1 => (1..30_usize).prop_map(Op::Skip),
        2 => Just(Op::Prepare),
        2 => any::<bool>().prop_map(Op::SignalWhere),
        1 => any::<bool>().prop_map(Op::RaceSignal),
        1 => any::<bool>().prop_map(Op::TryClaim),
        1 => any::<bool>().prop_map(Op::ClaimAll),
        1 => (0..3_usize, any::<bool>()).prop_map(|(i, t)| Op::SignalOrTimer(i, t)),
        1 => any::<bool>().prop_map(Op::Probe),
    ]
}

/// Every field that a scan or a settle can change.
fn state(m: &HistoryMatcher) -> String {
    let sorted = |set: &EventIndexSet| {
        let mut v: Vec<usize> = set.iter().copied().collect();
        v.sort_unstable();
        v
    };
    let sorted_std = |set: &HashSet<usize>| {
        let mut v: Vec<usize> = set.iter().copied().collect();
        v.sort_unstable();
        v
    };
    format!(
        "cursor={} ooo={:?} sig={:?} pending={:?} rejected={:?} late={:?} ext_sig={:?} \
         ext_cancel={:?} ext_await={:?} events={:?}",
        m.cursor,
        sorted(&m.consumed_out_of_order_events),
        sorted(&m.consumed_signal_events),
        m.pending_signals,
        sorted_std(&m.predicate_rejected_signal_events),
        sorted_std(&m.late_race_signal_events),
        m.external.signals,
        m.external.cancels,
        m.external.awaits,
        m.events,
    )
}

/// Applies `op` to `m`. `oracle` picks the old or the new scans.
/// `appended` is the event of an `Op::Append`. The caller builds it once,
/// so both matchers get the same event.
fn apply(
    m: &mut HistoryMatcher,
    cut: &mut Option<ViewCut>,
    pools: &Pools,
    op: &Op,
    appended: Option<&WorkflowEvent>,
    oracle: bool,
) -> String {
    with_oracle(oracle, || apply_op(m, cut, pools, op, appended, oracle))
}

#[allow(clippy::too_many_lines)]
fn apply_op(
    m: &mut HistoryMatcher,
    cut: &mut Option<ViewCut>,
    pools: &Pools,
    op: &Op,
    appended: Option<&WorkflowEvent>,
    oracle: bool,
) -> String {
    // The call that matches the command at the cursor, so that its
    // scan runs.
    let at_cursor = || {
        let at = (m.cursor..m.events.len()).find(|&i| !m.is_consumed(i))?;
        match &m.events[at] {
            WorkflowEvent::ActivityScheduled { name, .. } => Some(Op::Activity(name == "y")),
            WorkflowEvent::TimerStarted { timer_id, .. } => {
                match timer_id.as_str().strip_prefix("__signal_timeout:") {
                    Some(race) => {
                        let (seq, name) = race.split_once(':')?;
                        Some(Op::SignalOrTimer(seq.parse().ok()?, name == "t"))
                    }
                    None => timer_id.as_str()[1..].parse().ok().map(Op::Timer),
                }
            }
            WorkflowEvent::ChildWorkflowStarted { .. } => Some(Op::Child),
            _ => None,
        }
    };
    let resolved;
    let op = match op {
        Op::AtCursor => {
            resolved = at_cursor().unwrap_or(Op::Activity(false));
            &resolved
        }
        other => other,
    };
    let result = match op {
        Op::Activity(y) => {
            let name = if *y { "y" } else { "x" };
            if oracle {
                oracle_match_activity(m, name)
            } else {
                m.match_activity(name)
            }
        }
        Op::Signal(t) if oracle => oracle_match_signal_inner(m, signal_name(*t), None, None),
        Op::Signal(t) => m.match_signal(signal_name(*t)),
        Op::SignalWhere(t) if oracle => {
            oracle_match_signal_inner(m, signal_name(*t), None, Some(&|_, payload| even(payload)))
        }
        Op::SignalWhere(t) => m.match_signal_where(signal_name(*t), &even),
        Op::RaceSignal(t) if oracle => {
            oracle_match_signal_inner(m, signal_name(*t), Some("race_winner:0"), None)
        }
        Op::RaceSignal(t) => m.match_race_signal(signal_name(*t), "race_winner:0"),
        Op::TryClaim(t) => {
            let got = if oracle {
                oracle_try_claim_pending_signal(m, signal_name(*t))
            } else {
                m.try_claim_pending_signal(signal_name(*t))
            };
            return format!("{got:?}");
        }
        Op::ClaimAll(t) => {
            let got = if oracle {
                oracle_claim_pending_signal(m, signal_name(*t))
            } else {
                m.claim_pending_signal(signal_name(*t))
            };
            return format!("{got:?}");
        }
        Op::SignalOrTimer(i, t) => {
            let (name, timer) = (signal_name(*t), reserved_timer(*i, *t));
            let got = if oracle {
                oracle_match_signal_or_timer(m, name, &timer, None)
            } else {
                m.match_signal_or_timer(name, &timer, None)
            };
            return format!("{got:?}");
        }
        Op::Probe(t) => {
            let name = signal_name(*t);
            if oracle {
                let candidates = oracle_signal_candidates(m, name);
                return format!(
                    "has={} candidates={candidates:?} walked={candidates:?} \
                     where={} by_name={:?}",
                    oracle_has_unconsumed_signal(m, name),
                    candidates.iter().any(|(_, payload)| even(payload)),
                    oracle_unconsumed_signals_by_name(m),
                );
            }
            let mut walked = Vec::new();
            let mut from = SignalCandidateCursor::default();
            while let Some((next, index, payload)) = m.next_signal_candidate(name, from) {
                walked.push((index, payload));
                from = next;
            }
            return format!(
                "has={} candidates={:?} walked={walked:?} where={} by_name={:?}",
                m.has_unconsumed_signal(name),
                m.signal_candidates(name),
                m.has_unconsumed_signal_where(name, &even),
                m.unconsumed_signals_by_name(),
            );
        }
        Op::Timer(i) if oracle => oracle_match_timer_strict(m, &format!("t{i}"), None),
        Op::Timer(i) => m.match_timer(&format!("t{i}")),
        Op::Local => m.match_local_activity("local"),
        Op::Child if oracle => oracle_match_child_workflow(m, "child", &Value::Null),
        Op::Child => m.match_child_workflow("child", &Value::Null),
        Op::Cancel(i) => m.match_external_cancel(&pools.targets[*i]),
        Op::ExternalSignal(i) => m.match_external_signal(&pools.targets[*i], "go"),
        Op::Await(i) => m.match_external_await(pools.children[*i]),
        Op::Cut(horizon) => {
            if cut.is_none() {
                *cut = if oracle {
                    oracle_cut_view(m, *horizon)
                } else {
                    m.cut_view(*horizon)
                };
            }
            return format!("cut={}", cut.is_some());
        }
        Op::Restore => {
            if let Some(view) = cut.take() {
                if oracle {
                    oracle_restore_view(m, view);
                } else {
                    m.restore_view(view);
                }
            }
            return "restored".into();
        }
        Op::Rewind(back) => {
            m.cursor = m.cursor.saturating_sub(*back);
            return format!("cursor={}", m.cursor);
        }
        Op::Skip(ahead) => {
            m.cursor = (m.cursor + ahead).min(m.events.len());
            return format!("cursor={}", m.cursor);
        }
        Op::Prepare => return format!("replaying={}", m.prepare_match()),
        Op::Append(_) => {
            // Production code never appends inside a cut view.
            let append = cut.is_none();
            if append && let Some(event) = appended {
                m.append_consumed(std::slice::from_ref(event));
            }
            return format!("appended={append}");
        }
        Op::AtCursor => unreachable!("`at_cursor` resolves the call"),
    };
    format!("{result:?}")
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2048))]

    /// The indexed scan gives the same result and the same matcher state
    /// as the oracle scan, after every call.
    #[test]
    fn the_indexed_scan_matches_the_oracle(
        first in prop_oneof![
            (0..3_usize, any::<bool>()).prop_map(|(i, y)| Ev::Scheduled(i, y)),
            (0..3_usize).prop_map(Ev::TimerStarted),
            (0..3_usize).prop_map(Ev::ChildStarted),
        ],
        evs in proptest::collection::vec(ev(), 0..60),
        ops in proptest::collection::vec(op(), 1..60),
        budget in proptest::sample::select(vec![None, Some(0_usize), Some(1), Some(3), Some(4)]),
        small in proptest::sample::select(vec![None, Some(0_usize), Some(2)]),
    ) {
        crate::signal_stash::tests::with_small_stash(small, || {
        let pools = Pools::new();
        let mut all = vec![first];
        all.extend(evs);
        let events = pools.history(&all);
        let mut indexed = HistoryMatcher::new(events.clone());
        let mut oracle = HistoryMatcher::new(events);
        let mut indexed_cut = None;
        let mut oracle_cut = None;
        for (step, op) in ops.iter().enumerate() {
            let appended = match op {
                Op::Append(ev) => Some(pools.event(ev, indexed.events.len())),
                _ => None,
            };
            let got = with_budget(budget, || {
                apply(&mut indexed, &mut indexed_cut, &pools, op, appended.as_ref(), false)
            });
            let want =
                apply(&mut oracle, &mut oracle_cut, &pools, op, appended.as_ref(), true);
            prop_assert_eq!(&got, &want, "step {} {:?}", step, op);
            prop_assert_eq!(state(&indexed), state(&oracle), "step {} {:?}", step, op);
            indexed.pending_signals.check();
        }
        Ok(())
        })?;
    }
}

/// One event of each kind that the differential test generates.
const EVENT_KINDS: [Ev; 37] = [
    Ev::Scheduled(0, false),
    Ev::Started(0),
    Ev::Heartbeat(0),
    Ev::Completed(0),
    Ev::Failed(0),
    Ev::TimedOut(0),
    Ev::ChildStarted(0),
    Ev::ChildCompleted(0),
    Ev::Marker,
    Ev::SideEffect,
    Ev::TimerStarted(0),
    Ev::TimerCancelled(0),
    Ev::TimerFired(0),
    Ev::LocalScheduled(0),
    Ev::LocalCompleted(0),
    Ev::Signal(false),
    Ev::CancelRequested(0),
    Ev::CancelDelivered(0),
    Ev::Update,
    Ev::Paused,
    Ev::Completion,
    Ev::Detached(0),
    Ev::ChildFailed(0),
    Ev::LocalFailed(0),
    Ev::SignalRequested(0),
    Ev::SignalDelivered(0),
    Ev::SignalFailed(0),
    Ev::CancelFailed(0),
    Ev::AwaitRequested(0),
    Ev::AwaitResolved(0),
    Ev::AwaitFailed(0),
    Ev::UpdateCompleted,
    Ev::UpdateFailed,
    Ev::Failure,
    Ev::ReservedTimer(0, false),
    Ev::ReservedFired(0, false),
    Ev::RaceMarker,
];

/// Checks `signal_scan_step` on `event` against its scan role (issue
/// #2349), and returns whether the role puts the event outside the
/// barrier list.
///
/// On an event outside the barrier list, the step changes no state. An
/// interleaved command becomes the rewind target, unless it is a deadline
/// timer of the awaited signal. Any other event sets no rewind target.
fn check_signal_step(event: &WorkflowEvent, name: &str) -> bool {
    let want_first = match HistoryMatcher::activity_scan_role(event) {
        ScanRole::Barrier | ScanRole::ExternalTerminal => return false,
        ScanRole::Scheduled(_) | ScanRole::Interleaved => {
            let own_deadline = matches!(
                event,
                WorkflowEvent::TimerStarted { timer_id, .. }
                    if HistoryMatcher::signal_timeout_race_name(timer_id.as_str()) == Some(name)
            );
            (!own_deadline).then_some(0)
        }
        ScanRole::Terminal(_)
        | ScanRole::Progress(_)
        | ScanRole::Fired(_)
        | ScanRole::ChildTerminal(_)
        | ScanRole::Pass => None,
    };
    let mut m = HistoryMatcher::new(vec![event.clone()]);
    let before = state(&m);
    let mut first_interleaved = None;
    let result = m.signal_scan_step(0, name, None, None, &mut first_interleaved);
    assert_eq!(result, None, "{name} {event:?}");
    assert_eq!(state(&m), before, "{name} {event:?}");
    assert_eq!(first_interleaved, want_first, "{name} {event:?}");
    true
}

/// The signal scan acts only on the events that the scan index lists
/// (issue #2349). The index files every other event kind of the
/// differential test as a step or an interleaved command.
#[test]
fn the_signal_step_acts_only_on_indexed_events() {
    let pools = Pools::new();
    let mut checked = 0;
    for kind in &EVENT_KINDS {
        for name in ["s", "t"] {
            checked += usize::from(check_signal_step(&pools.event(kind, 0), name));
        }
    }
    assert_eq!(checked, 2 * 24, "the kinds outside the barrier list");
}

/// [`check_signal_step`] over random events of every `WorkflowEvent`
/// variant (issue #2349). It guards a new variant that `EVENT_KINDS`
/// lacks. The `fuzzing` feature gives the events an `Arbitrary` form.
#[cfg(feature = "fuzzing")]
#[test]
fn the_signal_step_acts_only_on_indexed_events_of_any_variant() {
    use arbitrary::{Arbitrary, Unstructured};
    let mut seed: u64 = 0x2349;
    let mut bytes = vec![0_u8; 512];
    let mut variants = HashSet::new();
    for _ in 0..4096 {
        for byte in &mut bytes {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            *byte = seed.to_le_bytes()[0];
        }
        let Ok(event) = WorkflowEvent::arbitrary(&mut Unstructured::new(&bytes)) else {
            continue;
        };
        variants.insert(event.type_name());
        for name in ["s", "t"] {
            check_signal_step(&event, name);
        }
    }
    assert_eq!(variants.len(), 54, "every WorkflowEvent variant");
}

/// The scan role and the external key agree on each event kind of the
/// differential test (issue #2346). The external index files only an
/// event with a key. The activity scan stashes an event with the external
/// terminal role.
#[test]
fn the_scan_role_and_the_external_key_agree() {
    let pools = Pools::new();
    let mut terminals = 0;
    for kind in &EVENT_KINDS {
        let event = pools.event(kind, 0);
        let role = HistoryMatcher::activity_scan_role(&event) == ScanRole::ExternalTerminal;
        assert_eq!(
            role,
            ExternalKey::of_terminal(&event).is_some(),
            "{event:?}"
        );
        terminals += usize::from(role);
    }
    assert_eq!(terminals, 6, "the six external terminal kinds");
}

fn started(id: ActivityExecId) -> WorkflowEvent {
    WorkflowEvent::ActivityStarted {
        activity_id: id,
        worker_id: crate::types::WorkerId::new("w"),
    }
}

/// An activity that started, but has no terminal event, is still open.
/// Its start and heartbeat are not drift when the drive ends there.
#[test]
fn the_progress_of_an_open_activity_is_not_drift() {
    each_mode(|pad| {
        let a = ActivityExecId::new();
        let mut matcher = HistoryMatcher::new(join(vec![
            vec![scheduled(a, "x"), started(a)],
            padding(pad),
            vec![
                WorkflowEvent::ActivityHeartbeat {
                    activity_id: a,
                    details: Value::Null,
                },
                WorkflowEvent::WorkflowCancelled {
                    reason: "stop".into(),
                },
            ],
        ]));
        assert_eq!(
            matcher.match_activity("x"),
            HistoryMatch::ActivityInProgress { activity_id: a },
            "pad {pad}"
        );
        assert!(!matcher.has_non_lifecycle_unconsumed(), "pad {pad}");
    });
}

/// Two open activities of one join keep their starts. Neither start is
/// drift.
#[test]
fn the_starts_of_two_open_activities_are_not_drift() {
    let a = ActivityExecId::new();
    let b = ActivityExecId::new();
    let mut matcher = HistoryMatcher::new(vec![
        scheduled(a, "x"),
        scheduled(b, "y"),
        started(a),
        started(b),
    ]);
    assert_eq!(
        matcher.match_activity("x"),
        HistoryMatch::ActivityInProgress { activity_id: a }
    );
    assert_eq!(
        matcher.match_activity("y"),
        HistoryMatch::ActivityInProgress { activity_id: b }
    );
    assert!(!matcher.has_non_lifecycle_unconsumed());
}

/// Control: an activity that the code never schedules is still drift. Its
/// schedule comes before its start, so the schedule flags.
#[test]
fn an_unmatched_schedule_with_a_start_is_still_drift() {
    let a = ActivityExecId::new();
    let matcher = HistoryMatcher::new(vec![scheduled(a, "x"), started(a)]);
    assert!(matcher.has_non_lifecycle_unconsumed());
}
