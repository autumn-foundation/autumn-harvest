//! The view cut and open scope members.

use std::collections::HashSet;

use super::{HistoryMatcher, ViewCut};
use crate::event::WorkflowEvent;

impl HistoryMatcher {
    /// Hide every event at or after `horizon` (issue #1984).
    ///
    /// A replayed cancelled scope polls its body behind this cut. Stashed
    /// signals past the cut are hidden too. Returns `None` when nothing is
    /// hidden.
    pub(crate) fn cut_view(&mut self, horizon: usize) -> Option<ViewCut> {
        if horizon >= self.events.len() {
            return None;
        }
        let tail = self.events.split_off(horizon);
        self.lent_prefix_bytes = None;
        let hidden_signals = self.pending_signals.split_off_from(horizon);
        Some(ViewCut {
            tail,
            hidden_signals,
            cursor: self.cursor,
        })
    }

    /// Undo a [`Self::cut_view`].
    pub(crate) fn restore_view(&mut self, cut: ViewCut) {
        let horizon = self.events.len();
        self.events.extend(cut.tail);
        self.pending_signals.restore(cut.hidden_signals);
        if cut.cursor > horizon {
            self.cursor = cut.cursor;
        }
    }

    /// Keep only the scope members that are still open (issue #1984).
    ///
    /// A member is open when its start event is in history and its terminal
    /// is not. A warm (resident) cycle and a cold replay then name the same
    /// members.
    pub(crate) fn open_members(
        &self,
        members: &crate::cancellation_scope::ScopeMembers,
    ) -> crate::cancellation_scope::ScopeMembers {
        let mut activities = HashSet::new();
        let mut children = HashSet::new();
        let mut timers = HashSet::new();
        for event in &self.events {
            match event {
                WorkflowEvent::ActivityScheduled { activity_id, .. }
                | WorkflowEvent::ActivityAwaitingExternal { activity_id, .. } => {
                    activities.insert(*activity_id);
                }
                WorkflowEvent::ActivityCompleted { activity_id, .. }
                | WorkflowEvent::ActivityFailed { activity_id, .. }
                | WorkflowEvent::ActivityTimedOut { activity_id, .. }
                | WorkflowEvent::ActivityCompletedExternally { activity_id, .. }
                | WorkflowEvent::ActivityFailedExternally { activity_id, .. } => {
                    activities.remove(activity_id);
                }
                WorkflowEvent::ChildWorkflowStarted { child_id, .. } => {
                    children.insert(*child_id);
                }
                WorkflowEvent::ChildWorkflowCompleted { child_id, .. }
                | WorkflowEvent::ChildWorkflowFailed { child_id, .. } => {
                    children.remove(child_id);
                }
                WorkflowEvent::TimerStarted { timer_id, .. } => {
                    timers.insert(timer_id.as_str());
                }
                WorkflowEvent::TimerFired { timer_id }
                | WorkflowEvent::TimerCancelled { timer_id } => {
                    timers.remove(timer_id.as_str());
                }
                _ => {}
            }
        }
        crate::cancellation_scope::ScopeMembers {
            activities: members
                .activities
                .iter()
                .copied()
                .filter(|id| activities.contains(id))
                .collect(),
            children: members
                .children
                .iter()
                .copied()
                .filter(|id| children.contains(id))
                .collect(),
            timers: members
                .timers
                .iter()
                .filter(|id| timers.contains(id.as_str()))
                .cloned()
                .collect(),
        }
    }
}
