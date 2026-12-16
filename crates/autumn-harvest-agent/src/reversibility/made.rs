//! The kind of an outcome that the workflow makes itself (issue #3027).
//!
//! The tool-call activity sets the kind of each outcome that it returns.
//! The workflow makes the other outcomes: its refusals, an interrupted
//! call, and the result of a tool that it runs itself. [`mark`] gives each
//! of them its kind. Section 5.4 of
//! `docs/design/DESIGN-2972-2-unknown-outcome.md` names the bases.
//!
//! Only a run that passed the `agent_reversibility_unknown` patch gets a
//! kind. No history records an outcome that the workflow made, so the kind
//! changes no recorded byte. It moves only the unit fold and the pending
//! gate of the run, and both read it through `landing::read_kind`.

use super::class::CallClass;
use super::kernel::CallPath;
use super::mode::RevRun;
use super::outcome::classified;
use super::wire::{OutcomeKind, UnknownCause, UnknownOutcome};
use crate::types::ToolOutcome;

/// What the workflow knows of a call whose outcome it made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Made<'a> {
    /// The call did not act. This covers a policy Deny, a rejection, an
    /// approval timeout, an unreadable decision, a probe refusal and an
    /// interrupted approval wait. It also covers a refused authorization,
    /// an interrupted connect wait, and a workflow-run tool that refused
    /// before it acted. This is basis 1.
    Refused,
    /// A workflow-run tool acted, or the message of a durable-peer Ask
    /// went out.
    Acted,
    /// A workflow-run tool may have acted before it failed: an inline
    /// delegation whose child did not complete, or a sweep whose child
    /// failed. The workflow cannot ask a child again, so the outcome is
    /// not reconcilable.
    InDoubt(UnknownCause),
    /// An interrupt won the race against a started call (P4). The class is
    /// the one that `ModelTurn.classes` recorded for the call.
    Interrupted(Option<&'a CallClass>),
}

/// The kind of a call that ended as `made`, and the facts of an unknown
/// outcome.
///
/// - [`Made::Refused`] is `NoEffect`, and [`Made::Acted`] is `Effect`.
/// - [`Made::InDoubt`] is `Unknown` with its cause.
/// - [`Made::Interrupted`] asks the kernel with [`CallPath::Interrupted`].
///   A call that the turn recorded as confined or as a trusted read is
///   `NoEffect`, by basis 2 or 3. Any other call is
///   `Unknown{Interrupted}`, also a call with no recorded class.
///
/// An unknown outcome made here is never reconcilable. Its attempt is 1,
/// because the workflow does not read the earlier starts of the activity.
#[must_use]
pub fn kind_of(made: Made<'_>) -> (OutcomeKind, Option<UnknownOutcome>) {
    match made {
        Made::Refused => (OutcomeKind::NoEffect, None),
        Made::Acted => (OutcomeKind::Effect, None),
        Made::InDoubt(cause) => (
            OutcomeKind::Unknown,
            Some(UnknownOutcome {
                cause,
                reconcilable: false,
                attempt: 1,
            }),
        ),
        // The refusal flag reads only on `CallPath::ToolRefused`, so its
        // value does not matter here.
        Made::Interrupted(class) => classified(CallPath::Interrupted, class, false, false, 1),
    }
}

/// Give `outcome`, which the workflow made, the kind of `made` in a run of
/// `run`.
///
/// A run whose mode is `Off`, or that did not pass the
/// `agent_reversibility_unknown` patch, keeps the outcome as it is. Its
/// fold then keeps the landing of phase 1.
#[must_use]
pub fn mark(run: RevRun, mut outcome: ToolOutcome, made: Made<'_>) -> ToolOutcome {
    if run.is_on() && run.unknown_outcome {
        let (kind, unknown) = kind_of(made);
        outcome.kind = Some(kind);
        outcome.unknown = unknown;
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::{Made, kind_of, mark};
    use crate::reversibility::{
        Basis, CallClass, OutcomeKind, RevMode, RevRun, Reversibility, UnknownCause, UnknownOutcome,
    };
    use crate::tool::ToolEffect;
    use crate::types::ToolOutcome;

    /// A run under `mode` that passed the phase 2 patch when
    /// `unknown_outcome` holds.
    fn run(mode: RevMode, unknown_outcome: bool) -> RevRun {
        RevRun {
            mode,
            unknown_outcome,
            compensation: false,
            ..RevRun::OFF
        }
    }

    /// The facts of an unknown outcome that the workflow made.
    const fn facts(cause: UnknownCause) -> UnknownOutcome {
        UnknownOutcome {
            cause,
            reconcilable: false,
            attempt: 1,
        }
    }

    #[test]
    fn each_made_outcome_has_its_kind() {
        let app = CallClass::new(ToolEffect::Write, Reversibility::Clean, Basis::Declared);
        let read = CallClass::new(
            ToolEffect::ReadOnly,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        let app_read = CallClass::new(ToolEffect::ReadOnly, Reversibility::Clean, Basis::Declared);
        let mut confined = CallClass::new(
            ToolEffect::Internal,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        confined.confined = true;
        let unknown = (OutcomeKind::Unknown, Some(facts(UnknownCause::Interrupted)));
        for (made, expected) in [
            (Made::Refused, (OutcomeKind::NoEffect, None)),
            (Made::Acted, (OutcomeKind::Effect, None)),
            (
                Made::InDoubt(UnknownCause::ToolError),
                (OutcomeKind::Unknown, Some(facts(UnknownCause::ToolError))),
            ),
            (Made::InDoubt(UnknownCause::Interrupted), unknown),
            (Made::Interrupted(None), unknown),
            (Made::Interrupted(Some(&app)), unknown),
            (Made::Interrupted(Some(&app_read)), unknown),
            (
                Made::Interrupted(Some(&read)),
                (OutcomeKind::NoEffect, None),
            ),
            (
                Made::Interrupted(Some(&confined)),
                (OutcomeKind::NoEffect, None),
            ),
        ] {
            assert_eq!(kind_of(made), expected, "{made:?}");
        }
    }

    #[test]
    fn only_a_patched_run_gets_a_kind() {
        let bare = ToolOutcome::error("denied by policy: no");
        for (mode, patched) in [
            (RevMode::Off, false),
            (RevMode::Off, true),
            (RevMode::Shadow, false),
            (RevMode::Enforce, false),
        ] {
            let marked = mark(run(mode, patched), bare.clone(), Made::Refused);
            assert_eq!(marked, bare, "{mode:?} {patched}");
        }
        for mode in [RevMode::Shadow, RevMode::Enforce] {
            let marked = mark(run(mode, true), bare.clone(), Made::Interrupted(None));
            assert_eq!(marked.kind, Some(OutcomeKind::Unknown), "{mode:?}");
            assert_eq!(
                marked.unknown,
                Some(facts(UnknownCause::Interrupted)),
                "{mode:?}"
            );
            assert_eq!(
                (marked.content, marked.is_error),
                (bare.content.clone(), true),
                "the kind changes no text"
            );
        }
    }
}
