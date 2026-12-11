//! Internal bookkeeping types of a workflow run.

use super::WorkflowContext;
use super::command::WorkflowCommand;
use crate::event::WorkflowEvent;

// ---------------------------------------------------------------------------
// WorkflowContext
// ---------------------------------------------------------------------------

/// Disposition of one logical saga compensation unwind, resolved **once** at
/// unwind start by
/// [`WorkflowContext::observe_saga_unwind_start`] (issue #801).
///
/// `counted` records whether the unwind's `saga_compensated:{seq}` marker was
/// recorded or observed (live frontier / already recorded). The matching
/// [`WorkflowContext::observe_saga_unwind_failed`] call follows this
/// disposition and does no positional match of its own. So the
/// compensated/failed counter pair never disagrees about one unwind. The
/// invariant is `failed ≤ compensated`, per unwind. Two independent
/// positional matches broke it: the signal drain of each changed the view
/// of the other at the same code position.
#[derive(Debug, Clone, Copy)]
pub struct SagaUnwindObservation {
    /// The unwind's deterministic per-context sequence number.
    pub(crate) seq: u32,
    /// Whether this unwind is counted (`harvest.saga.compensated` fired on
    /// some cycle). An uncounted unwind's failure stays uncounted.
    pub(crate) counted: bool,
}

/// A buffered command and the cancellation scopes that issued it (issue #1984).
pub(super) struct BufferedCommand {
    /// The push order. A scope cancel keeps it with each record it withdraws.
    pub(super) order: u64,
    pub(super) cmd: WorkflowCommand,
    pub(super) scopes: Vec<u32>,
}

/// How a pending cancel request shows to the workflow body (issue #1984).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PendingCancel {
    /// No pending request. A cancellation reason, if any, is recorded.
    None,
    /// A pending request. A non-cancellable block hides it from its body.
    Pending,
    /// A pending request while the history holds an open block. The body
    /// does not see it, so a check before the block replays as it ran.
    BehindOpenBlock,
}

/// The new events of a resident cycle (issue #1798). See
/// [`WorkflowContext::begin_resident_cycle`].
#[cfg_attr(not(any(feature = "db", feature = "testing")), allow(dead_code))] // Resident paths need the worker or the test harness.
pub enum ResidentDelta<'a> {
    /// The matcher keeps a copy of each event. The workflow owns its
    /// history.
    #[cfg_attr(not(any(test, feature = "testing")), allow(dead_code))]
    // Only the test harness resumes a workflow that owns its history.
    Copied(&'a [WorkflowEvent]),
    /// The matcher takes the events. Its driver lent it the history, and
    /// gets these events back with it.
    Lent(Vec<WorkflowEvent>),
}

#[cfg_attr(not(any(feature = "db", feature = "testing")), allow(dead_code))] // As the enum.
impl ResidentDelta<'_> {
    /// The events, in history order.
    pub(crate) fn events(&self) -> &[WorkflowEvent] {
        match self {
            Self::Copied(events) => events,
            Self::Lent(events) => events,
        }
    }

    /// The lent events, for a cycle that did not begin. A copied delta has
    /// none to give back.
    pub(crate) fn into_lent(self) -> Vec<WorkflowEvent> {
        match self {
            Self::Copied(_) => Vec::new(),
            Self::Lent(events) => events,
        }
    }
}

/// RAII guard returned by `WorkflowContext::hold_signal_pump` (issue #1252).
///
/// Holds `pump_signal_handlers` off for the lifetime of the guard. A
/// multi-call signal phase, such as the branch loop of `ctx.race()`, then
/// keeps its own signals. A push handler registered for the same name cannot
/// take one. The guard exists so the early-error paths of the holder release
/// the hold too. A release is *not* a flush, so the holder still calls
/// `flush_pending_signal_handlers` on its success path.
pub(super) struct SignalPumpHold<'a> {
    pub(super) ctx: &'a WorkflowContext,
}

impl Drop for SignalPumpHold<'_> {
    fn drop(&mut self) {
        self.ctx
            .signal_pump_hold
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}
