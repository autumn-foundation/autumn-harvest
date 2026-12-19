//! The outcome kind of one opted-in tool call (issue #3017), and of a
//! call on a fault path (issue #3018).
//!
//! The tool-call activity names the arm that ended a call as a
//! [`CallPath`]. [`classified`] reads the flags of the three trusted bases
//! from the live class of the call, then asks [`classify_outcome`]. Section
//! 5.4 of `docs/design/DESIGN-2972-2-unknown-outcome.md` names the bases.

use super::class::{Basis, CallClass};
use super::kernel::{CallPath, classify_outcome};
use super::wire::{OutcomeKind, UnknownCause, UnknownOutcome};
use crate::error::AgentError;
use crate::mcp_import::Entry;
use crate::tool::{Tool, ToolEffect};

/// The `error` value of the text that the model reads for a call with an
/// unknown outcome (issue #3018).
///
/// The text tells the model not to call the tool again for the same
/// purpose, because the first call may have landed.
pub const OUTCOME_UNKNOWN: &str = "outcome_unknown";

/// Whether `class` is a trusted read: scope `ReadOnly` and basis
/// `HarnessVerified`.
///
/// Hub section 1.1 defines it. Only the `ReadOnly` built-ins on the fixed
/// list get the basis, so an app `ReadOnly` tool is not a trusted read.
#[must_use]
pub fn trusted_read(class: &CallClass) -> bool {
    class.scope == ToolEffect::ReadOnly && class.basis == Basis::HarnessVerified
}

/// Whether the harness trusts the `ErrorKind::Refused` error `err` from
/// `tool`: basis 4.
///
/// A compiled-in tool checks its input before it acts, so its refusal
/// changed nothing. An imported tool gets no such trust (issue #3060). The
/// sealed marker of an imported tool is its concrete adapter type
/// ([`imported`](crate::mcp_import::imported)). Its refusal is trusted in
/// two cases only:
///
/// - the adapter refused the call before the send, so nothing reached the
///   server;
/// - the operator entry that applies trusts a refusal of the server.
///
/// A wrapper that forwards an adapter is compiled-in code of the operator,
/// so its refusal stays trusted.
///
/// Each case proves only that this attempt sent nothing. An earlier start
/// may have acted. So the tool-call activity first reads a refusal of an
/// imported tool after an earlier start as a refused re-run.
#[must_use]
pub fn refusal_trusted(tool: &dyn Tool, err: &AgentError) -> bool {
    if err.was_not_sent() {
        return true;
    }
    crate::mcp_import::imported(tool)
        .is_none_or(|adapter| adapter.entry().is_some_and(Entry::trusts_refusal))
}

/// The kind of a call that ended on `path`, and the facts of an unknown
/// outcome.
///
/// The activity asks it for an opted-in call, and for each call that ends
/// on the fault path P1 (issue #3018).
///
/// - `class` is the live class of the call. A call whose tool did not
///   resolve has none, so neither trusted basis applies.
/// - `reconciles` is [`Tool::reconciles`]. An interrupted call is never
///   reconcilable, because its tool can still be running.
/// - `attempt` is [`ToolContext::attempt`](crate::tool::ToolContext::attempt)
///   of the call. Only an unknown outcome records it.
///
/// The facts are `Some` exactly when the kind is `Unknown`.
#[must_use]
pub fn classified(
    path: CallPath,
    class: Option<&CallClass>,
    refusal_trusted: bool,
    reconciles: bool,
    attempt: u32,
) -> (OutcomeKind, Option<UnknownOutcome>) {
    let confined = class.is_some_and(|class| class.confined);
    let read = class.is_some_and(trusted_read);
    let kind = classify_outcome(path, confined, read, refusal_trusted);
    let facts = (kind == OutcomeKind::Unknown).then(|| UnknownOutcome {
        cause: cause(path),
        reconcilable: reconciles && path != CallPath::Interrupted,
        attempt,
    });
    (kind, facts)
}

/// The cause of an unknown outcome that ended on `path`.
///
/// An imported refusal is a tool error, because the tool may have acted
/// first. A path that never gives `Unknown` (V12) also maps to a tool
/// error, so the match stays total.
const fn cause(path: CallPath) -> UnknownCause {
    match path {
        CallPath::Timeout => UnknownCause::Timeout,
        CallPath::Rerun => UnknownCause::Rerun,
        CallPath::Interrupted => UnknownCause::Interrupted,
        CallPath::ToolError
        | CallPath::ToolRefused
        | CallPath::Refused
        | CallPath::AuthorizationRefused
        | CallPath::Succeeded
        | CallPath::Discarded
        | CallPath::Authorization => UnknownCause::ToolError,
    }
}

#[cfg(test)]
mod tests {
    use super::{CallPath, classified, trusted_read};
    use crate::reversibility::{Basis, CallClass, OutcomeKind, Reversibility, UnknownCause};
    use crate::tool::ToolEffect;

    fn class(scope: ToolEffect, basis: Basis) -> CallClass {
        CallClass::new(scope, Reversibility::Irreversible, basis)
    }

    #[test]
    fn only_a_verified_read_is_a_trusted_read() {
        assert!(trusted_read(&class(
            ToolEffect::ReadOnly,
            Basis::HarnessVerified
        )));
        assert!(!trusted_read(&class(ToolEffect::ReadOnly, Basis::Declared)));
        assert!(!trusted_read(&class(
            ToolEffect::Internal,
            Basis::HarnessVerified
        )));
    }

    #[test]
    fn the_facts_hold_exactly_for_an_unknown_kind() {
        let app = class(ToolEffect::Write, Basis::Declared);
        for (path, cause) in [
            (CallPath::ToolError, UnknownCause::ToolError),
            (CallPath::ToolRefused, UnknownCause::ToolError),
            (CallPath::Timeout, UnknownCause::Timeout),
            (CallPath::Rerun, UnknownCause::Rerun),
            (CallPath::Interrupted, UnknownCause::Interrupted),
        ] {
            let (kind, facts) = classified(path, Some(&app), false, true, 3);
            assert_eq!(kind, OutcomeKind::Unknown, "{path:?}");
            let facts = facts.unwrap();
            assert_eq!(facts.cause, cause, "{path:?}");
            assert_eq!(facts.attempt, 3);
            assert_eq!(
                facts.reconcilable,
                path != CallPath::Interrupted,
                "{path:?}"
            );
        }
        for path in [
            CallPath::Refused,
            CallPath::AuthorizationRefused,
            CallPath::Succeeded,
            CallPath::Discarded,
            CallPath::Authorization,
        ] {
            let (kind, facts) = classified(path, Some(&app), false, true, 1);
            assert_ne!(kind, OutcomeKind::Unknown, "{path:?}");
            assert_eq!(facts, None, "{path:?}");
        }
    }

    #[test]
    fn a_call_with_no_class_gets_no_trusted_basis() {
        let (kind, _) = classified(CallPath::ToolError, None, true, false, 1);
        assert_eq!(kind, OutcomeKind::Unknown);
        let (kind, _) = classified(CallPath::Refused, None, false, false, 1);
        assert_eq!(kind, OutcomeKind::NoEffect);
        let mut confined = class(ToolEffect::Internal, Basis::HarnessVerified);
        confined.confined = true;
        let (kind, facts) = classified(CallPath::ToolError, Some(&confined), false, false, 1);
        assert_eq!((kind, facts), (OutcomeKind::NoEffect, None));
    }
}
