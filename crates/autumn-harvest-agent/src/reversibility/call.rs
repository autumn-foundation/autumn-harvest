//! The reversibility input of one tool call and its re-check in the
//! tool-call activity (issue #3000).
//!
//! Section 1.3 of `docs/design/DESIGN-2972.md` holds the wire shape and the
//! bound table. The decision and the call can run on workers with different
//! tools, so the activity reads the class of the tool again.
//!
//! - The workflow writes [`RevCall`] with [`rev_call`] only when the mode of
//!   the run is not `Off`. So a run with no opt-in keeps its request bytes.
//! - The activity computes the live class with the same clamps as the
//!   model-turn activity, and records it on each outcome of the call.
//! - [`recheck`] gives the refusal under `Enforce`. Under `Shadow` the call
//!   runs, and its outcome records any excess over the bound.
//! - In a draw or a probe, [`recheck`] also applies the speculative rule
//!   to the live class (issue #3008).

use super::kernel::{self, Cell};
use super::turn::{SPECULATIVE, acting, speculative};
use super::{CallClass, RevCall, RevMode, RevRun, Reversibility};
use crate::tool::ToolEffect;

/// The `Enforce` refusal of a call whose live class exceeds its bound. A
/// new turn decides the call again at its live class.
pub const EXCEEDS_BOUND: &str =
    "the tool class rose above its bound after the decision; call the tool again";

/// The `Enforce` refusal of a call whose bound this worker cannot read. A
/// new turn records a bound inside the vocab of the run.
pub const UNREADABLE_BOUND: &str =
    "this worker cannot read the reversibility bound of the call; call the tool again";

/// The reversibility input of one call of a run in `run`, or `None` when
/// the run is `Off`.
///
/// `class` is the class that the turn recorded for the call. A call of a
/// turn with no classes has no bound. It gets the bound `Unknown` at the
/// top scope, so the activity skips the re-check under `Shadow` and
/// refuses the call under `Enforce`.
pub fn rev_call(run: RevRun, class: Option<&CallClass>, speculative: bool) -> Option<RevCall> {
    run.is_on().then(|| {
        let (bound, scope, retriable) = class.map_or(
            (Reversibility::Unknown, ToolEffect::External, false),
            |class| (class.class, class.scope, class.retriable),
        );
        RevCall {
            bound,
            scope,
            retriable,
            speculative,
            mode: run.mode,
            vocab: run.vocab,
        }
    })
}

/// The refusal of a call whose live class is `live`, or `None` when the
/// call may run.
///
/// The request mode acts as the model-turn activity reads it. So an
/// `Unknown` mode acts as `Enforce` from phase 2 on (issue #3031). Under
/// `Enforce`:
///
/// - a call of a draw or a probe whose live class the harness does not
///   discard gives [`SPECULATIVE`] (V10, issue #3008). A new turn does not
///   change that answer, so it comes first;
/// - a bound that is `Unknown` or outside the vocab gives
///   [`UNREADABLE_BOUND`]. A bound read as top never refuses. A bound read
///   as bottom blames the tool falsely;
/// - a live class that [`kernel::exceeds`] the bound gives
///   [`EXCEEDS_BOUND`].
///
/// Every other mode runs the call. The outcome then records the live class.
#[must_use]
pub fn recheck(rev: &RevCall, live: &CallClass) -> Option<&'static str> {
    if !matches!(acting(rev.mode), RevMode::Enforce) {
        return None;
    }
    if speculative(rev.speculative, live) {
        return Some(SPECULATIVE);
    }
    if !kernel::inside(rev.bound, rev.vocab) {
        return Some(UNREADABLE_BOUND);
    }
    let live_cell = Cell {
        scope: live.scope,
        class: live.class,
    };
    let bound = Cell {
        scope: rev.scope,
        class: rev.bound,
    };
    kernel::exceeds(live_cell, live.retriable, bound, rev.retriable).then_some(EXCEEDS_BOUND)
}

#[cfg(test)]
mod tests {
    use super::{EXCEEDS_BOUND, SPECULATIVE, UNREADABLE_BOUND, recheck, rev_call};
    use crate::reversibility::{Basis, CallClass, RevCall, RevMode, RevRun, Reversibility};
    use crate::tool::ToolEffect;

    fn class(scope: ToolEffect, class: Reversibility) -> CallClass {
        CallClass::new(scope, class, Basis::Declared)
    }

    fn run(mode: RevMode) -> RevRun {
        RevRun {
            mode,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        }
    }

    fn rev(mode: RevMode, bound: &CallClass) -> RevCall {
        rev_call(run(mode), Some(bound), false).expect("the mode is not Off")
    }

    /// An `Off` run sends no reversibility input.
    #[test]
    fn an_off_run_sends_no_input() {
        let bound = class(ToolEffect::Write, Reversibility::Irreversible);
        assert_eq!(rev_call(RevRun::OFF, Some(&bound), false), None);
        assert_eq!(rev_call(RevRun::OFF, None, true), None);
    }

    /// The input carries the recorded bound, scope and R eligibility, with
    /// the mode and the vocab of the run.
    #[test]
    fn the_input_carries_the_recorded_bound() {
        let mut bound = class(ToolEffect::Internal, Reversibility::Residue);
        bound.retriable = true;
        let rev = rev_call(run(RevMode::Shadow), Some(&bound), true).expect("Shadow");
        assert_eq!(rev.bound, Reversibility::Residue);
        assert_eq!(rev.scope, ToolEffect::Internal);
        assert!(rev.retriable);
        assert!(rev.speculative);
        assert_eq!(rev.mode, RevMode::Shadow);
        assert_eq!(rev.vocab, 1);
        let unbound = rev_call(run(RevMode::Shadow), None, false).expect("Shadow");
        assert_eq!(unbound.bound, Reversibility::Unknown);
        assert_eq!(unbound.scope, ToolEffect::External);
        assert!(!unbound.retriable);
    }

    /// Under `Enforce` the activity refuses a live class above its bound,
    /// and a bound that it cannot read. A call at or below its bound runs.
    #[test]
    fn enforce_refuses_a_live_class_above_its_bound() {
        let live = class(ToolEffect::External, Reversibility::Irreversible);
        let lower = [
            class(ToolEffect::ReadOnly, Reversibility::Clean),
            class(ToolEffect::External, Reversibility::Clean),
            class(ToolEffect::Write, Reversibility::Irreversible),
        ];
        for bound in &lower {
            assert_eq!(
                recheck(&rev(RevMode::Enforce, bound), &live),
                Some(EXCEEDS_BOUND),
                "{bound:?}"
            );
        }
        assert_eq!(recheck(&rev(RevMode::Enforce, &live), &live), None);
        let below = class(ToolEffect::ReadOnly, Reversibility::Clean);
        assert_eq!(recheck(&rev(RevMode::Enforce, &live), &below), None);
        // A bound with R eligibility needs a live R call.
        let mut trusted = live.clone();
        trusted.retriable = true;
        assert_eq!(
            recheck(&rev(RevMode::Enforce, &trusted), &live),
            Some(EXCEEDS_BOUND)
        );
        assert_eq!(recheck(&rev(RevMode::Enforce, &live), &trusted), None);
        // An unreadable bound is never read as top or as bottom.
        let unbound = rev_call(run(RevMode::Enforce), None, false).expect("Enforce");
        assert_eq!(recheck(&unbound, &below), Some(UNREADABLE_BOUND));
        let mut outside = rev(RevMode::Enforce, &live);
        outside.bound = Reversibility::Clean;
        outside.vocab = 0;
        assert_eq!(recheck(&outside, &below), Some(UNREADABLE_BOUND));
        assert!(EXCEEDS_BOUND.ends_with("call the tool again"));
        assert!(UNREADABLE_BOUND.ends_with("call the tool again"));
    }

    /// A request mode that this binary does not know acts as `Enforce`,
    /// the strictest mode that it implements (issue #3031).
    #[test]
    fn an_unknown_request_mode_acts_as_enforce() {
        let live = class(ToolEffect::External, Reversibility::Irreversible);
        let bound = class(ToolEffect::ReadOnly, Reversibility::Clean);
        let mut rev = rev(RevMode::Shadow, &bound);
        rev.mode = RevMode::Unknown;
        assert_eq!(recheck(&rev, &live), Some(EXCEEDS_BOUND));
        rev.bound = Reversibility::Unknown;
        assert_eq!(recheck(&rev, &live), Some(UNREADABLE_BOUND));
    }

    /// `Shadow` and `Off` run every call. The outcome records the excess.
    #[test]
    fn shadow_runs_every_call() {
        let live = class(ToolEffect::External, Reversibility::Irreversible);
        let bound = class(ToolEffect::ReadOnly, Reversibility::Clean);
        for mode in [RevMode::Shadow, RevMode::Off] {
            let mut rev = rev(RevMode::Shadow, &bound);
            rev.mode = mode;
            assert_eq!(recheck(&rev, &live), None, "{mode:?}");
            rev.bound = Reversibility::Unknown;
            assert_eq!(recheck(&rev, &live), None, "{mode:?}");
        }
    }

    /// V10 (issue #3008). Under `Enforce` the activity refuses each call of a
    /// draw or a probe whose live class it does not discard, also at its
    /// bound. A trusted read passes. A run that is not speculative and a
    /// `Shadow` draw run the call.
    #[test]
    fn enforce_refuses_a_speculative_call_that_the_harness_cannot_discard() {
        let read = CallClass::new(
            ToolEffect::ReadOnly,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        let app = class(ToolEffect::ReadOnly, Reversibility::Irreversible);
        let speculative = |mode, bound: &CallClass| {
            rev_call(run(mode), Some(bound), true).expect("the mode is not Off")
        };
        assert_eq!(
            recheck(&speculative(RevMode::Enforce, &app), &app),
            Some(SPECULATIVE)
        );
        assert_eq!(recheck(&speculative(RevMode::Enforce, &read), &read), None);
        assert_eq!(recheck(&rev(RevMode::Enforce, &app), &app), None);
        assert_eq!(recheck(&speculative(RevMode::Shadow, &app), &app), None);
        // A tool that lost its basis after the decision is refused too.
        assert_eq!(
            recheck(&speculative(RevMode::Enforce, &read), &app),
            Some(SPECULATIVE)
        );
    }
}
