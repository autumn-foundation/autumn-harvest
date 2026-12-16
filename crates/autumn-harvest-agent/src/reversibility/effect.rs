//! Guarded writes through `agent_tool_effect` (issue #3037, phase 3 record
//! section 5.4, "Precondition binding").
//!
//! A run that passed the `agent_reversibility_compensation` patch sends a
//! call to `agent_tool_effect` when it holds a capture or an undo intent. The
//! capture binds the precondition of the call. Only `agent_tool_effect` reads
//! that precondition and the undo intent, so an old worker that lacks the
//! activity releases the task by capability miss. It never runs the write
//! unguarded (R12).
//!
//! A call to an imported MCP tool also goes there when its turn recorded an
//! entry digest (issue #3061). Only that activity passes the digest to the
//! adapter, which compares it with its live entry.
//!
//! This module holds the pure rules of that activity. It checks the
//! request before the tool runs, and it checks the echo after it.

use serde::{Deserialize, Serialize};

use super::undo::{Precondition, UndoIntent};

/// A breach of the tool contract that the harness found in one call
/// (issue #3037).
///
/// The `agent_tool_effect` activity records it on the outcome in
/// [`ToolOutcome::violations`](crate::ToolOutcome::violations). The workflow
/// counts each outcome that holds one as a violation. That raises the phase
/// of the unit and demotes the tool, so each later shared step asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Violation {
    /// The tool returned a result with no echo of the precondition that the
    /// harness sent, or with another one. The write may have run unguarded.
    PreconditionEcho,
    /// The tool returned a token whose `Remote` before-image expires later
    /// than the bound of the token, or has no expiry (issue #3047). The
    /// harness drops the token and deletes the copy.
    LateExpiry,
    /// The tool returned a token that fails the checks of a reconcile
    /// token. It has an unknown version, another key or an invalid target.
    /// Or it claims a remote fence that the sent precondition does not
    /// prove. The harness drops the token.
    TokenRefused,
    /// A violation that this binary does not know. The fold of an older
    /// worker fails its workflow task on it, through the contained-panic
    /// path, so a newer worker runs the task. That fails closed.
    #[serde(other)]
    Unknown,
}

/// The refusal of a request that does not opt in (issue #3037). Only a run
/// that passed the phase 3 patch sends a request to `agent_tool_effect`.
pub const EFFECT_NOT_OPTED_IN: &str =
    "the effect activity runs only a call that opts in to reversibility";

/// The refusal of a precondition that this binary does not know (issue
/// #3037). The harness cannot pass on a predicate that it cannot read.
pub const UNKNOWN_PRECONDITION: &str =
    "the call carries a precondition that this worker cannot read";

/// The refusal of a precondition for a tool that does not capture (issue
/// #3037). Only a recorded capture binds a precondition.
pub const PRECONDITION_WITHOUT_CAPTURE: &str =
    "the call carries a precondition, but its tool does not capture";

/// The refusal of an undo intent that this binary does not know (issue
/// #3037).
pub const UNKNOWN_UNDO_INTENT: &str =
    "the call carries an undo intent that this worker cannot read";

/// The refusal of a precondition or an undo intent on `agent_tool_call`
/// (issue #3037). Only `agent_tool_effect` passes them to the tool, so the
/// plain activity never runs such a write unguarded.
pub const GUARD_ON_PLAIN_CALL: &str =
    "the call carries a precondition or an undo intent, which only the effect activity runs";

/// The refusal of an entry digest on `agent_tool_call` (issue #3061). Only
/// `agent_tool_effect` passes it to the tool.
pub const ENTRY_DIGEST_ON_PLAIN_CALL: &str =
    "the call carries an entry digest, which only the effect activity reads";

/// The refusal of an entry digest that this worker cannot check (issue
/// #3061). The digest has another shape, or the tool is not an imported MCP
/// tool.
pub const ENTRY_DIGEST_REFUSED: &str =
    "the call carries an entry digest that this worker cannot check";

/// The refusal of the entry digest of an effect request, or `None` when the
/// request may run (issue #3061).
///
/// `imported` says that the live tool is the adapter of an imported MCP
/// tool. A request is activity input, so a client can build it. The
/// harness checks the digest before any code acts on it.
///
/// - A request with no digest passes.
/// - A digest with another shape than `sha256:` and 64 lowercase hex digits
///   is refused.
/// - A digest for a tool that is not imported is refused. Only the adapter
///   reads it, so a native tool would drop the check silently.
///
/// The adapter compares a digest that passes with its live entry.
#[must_use]
pub fn entry_digest_refusal(digest: Option<&str>, imported: bool) -> Option<&'static str> {
    match digest {
        Some(digest) if !imported || !crate::mcp_import::canonical::is_digest(digest) => {
            Some(ENTRY_DIGEST_REFUSED)
        }
        Some(_) | None => None,
    }
}

/// The refusal of a request on `agent_tool_call`, or `None` when the
/// request may run there (issue #3037).
///
/// The workflow never sends a precondition or an undo intent to that
/// activity (M6). A request that carries one did not come from it, so the
/// harness refuses it before the tool runs.
#[must_use]
pub const fn call_request_refusal(
    precondition: Option<&Precondition>,
    intent: Option<UndoIntent>,
) -> Option<&'static str> {
    if precondition.is_some() || intent.is_some() {
        Some(GUARD_ON_PLAIN_CALL)
    } else {
        None
    }
}

/// Whether a request with `precondition` and `intent` goes to
/// `agent_tool_effect` (M6, issue #3037).
///
/// `captured` says that the workflow recorded a capture of the call. The
/// capture holds the class of the call, so a captured call goes there even
/// with no precondition. A request with neither goes to `agent_tool_call`.
#[must_use]
pub const fn routes_to_effect(
    captured: bool,
    precondition: Option<&Precondition>,
    intent: Option<UndoIntent>,
) -> bool {
    captured || precondition.is_some() || intent.is_some()
}

/// The refusal of an effect request before its tool runs, or `None` when
/// the request may run (issue #3037).
///
/// `captures` is [`Tool::captures`](crate::tool::Tool::captures) of the live
/// tool, and `workspace` its
/// [`Tool::uses_workspace`](crate::tool::Tool::uses_workspace). Each refusal
/// comes before any effect, so the call is `NoEffect`.
///
/// - An `Unknown` precondition is refused.
/// - A precondition for a tool that does not capture, or that uses the
///   workspace, is refused. The capture refuses such a tool too.
/// - An `Unknown` undo intent is refused.
#[must_use]
pub const fn effect_request_refusal(
    precondition: Option<&Precondition>,
    intent: Option<UndoIntent>,
    captures: bool,
    workspace: bool,
) -> Option<&'static str> {
    match precondition {
        Some(Precondition::Unknown) => return Some(UNKNOWN_PRECONDITION),
        Some(_) if !captures || workspace => return Some(PRECONDITION_WITHOUT_CAPTURE),
        Some(_) | None => {}
    }
    match intent {
        Some(UndoIntent::Unknown) => Some(UNKNOWN_UNDO_INTENT),
        Some(UndoIntent::Token) | None => None,
    }
}

/// Whether the echo of a call that returned a result holds (issue #3037).
///
/// A call with no precondition needs no echo. A call with one needs the
/// same precondition back. A missing or different echo is
/// [`Violation::PreconditionEcho`]. The echo catches wiring drift only. It
/// cannot prove that the target enforced the predicate.
#[must_use]
pub fn echo_holds(sent: Option<&Precondition>, echo: Option<&Precondition>) -> bool {
    sent.is_none_or(|sent| echo == Some(sent))
}

#[cfg(test)]
mod tests {
    use super::{
        ENTRY_DIGEST_REFUSED, GUARD_ON_PLAIN_CALL, PRECONDITION_WITHOUT_CAPTURE,
        UNKNOWN_PRECONDITION, UNKNOWN_UNDO_INTENT, Violation, call_request_refusal, echo_holds,
        effect_request_refusal, entry_digest_refusal, routes_to_effect,
    };
    use crate::reversibility::{Precondition, UndoIntent};
    use serde_json::json;

    fn if_match(version: &str) -> Precondition {
        Precondition::IfMatch {
            version: version.to_owned(),
        }
    }

    /// Issue #3061. Only a digest of the right shape for an imported tool
    /// passes. A request with none always passes.
    #[test]
    fn the_effect_refuses_a_digest_that_it_cannot_check() {
        let digest = format!("sha256:{}", "c".repeat(64));
        assert_eq!(entry_digest_refusal(None, false), None);
        assert_eq!(entry_digest_refusal(None, true), None);
        assert_eq!(entry_digest_refusal(Some(&digest), true), None);
        assert_eq!(
            entry_digest_refusal(Some(&digest), false),
            Some(ENTRY_DIGEST_REFUSED)
        );
        let upper = format!("sha256:{}", "C".repeat(64));
        for bad in ["", "sha256:", "sha256:abc", upper.as_str()] {
            assert_eq!(
                entry_digest_refusal(Some(bad), true),
                Some(ENTRY_DIGEST_REFUSED),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn a_request_routes_to_the_effect_on_a_capture_a_precondition_or_an_intent() {
        let v0 = if_match("0");
        assert!(!routes_to_effect(false, None, None));
        assert!(routes_to_effect(true, None, None));
        assert!(routes_to_effect(false, Some(&v0), None));
        assert!(routes_to_effect(false, None, Some(UndoIntent::Token)));
    }

    #[test]
    fn the_effect_refuses_an_unknown_value_and_a_precondition_with_no_capture() {
        let v0 = if_match("0");
        assert_eq!(effect_request_refusal(None, None, false, false), None);
        assert_eq!(effect_request_refusal(Some(&v0), None, true, false), None);
        assert_eq!(
            effect_request_refusal(None, Some(UndoIntent::Token), false, true),
            None
        );
        assert_eq!(
            effect_request_refusal(Some(&Precondition::Unknown), None, true, false),
            Some(UNKNOWN_PRECONDITION)
        );
        assert_eq!(
            effect_request_refusal(Some(&v0), None, false, false),
            Some(PRECONDITION_WITHOUT_CAPTURE)
        );
        assert_eq!(
            effect_request_refusal(Some(&v0), None, true, true),
            Some(PRECONDITION_WITHOUT_CAPTURE)
        );
        assert_eq!(
            effect_request_refusal(None, Some(UndoIntent::Unknown), true, false),
            Some(UNKNOWN_UNDO_INTENT)
        );
    }

    #[test]
    fn the_plain_call_refuses_a_precondition_and_an_intent() {
        let v0 = if_match("0");
        assert_eq!(call_request_refusal(None, None), None);
        assert_eq!(
            call_request_refusal(Some(&v0), None),
            Some(GUARD_ON_PLAIN_CALL)
        );
        assert_eq!(
            call_request_refusal(None, Some(UndoIntent::Token)),
            Some(GUARD_ON_PLAIN_CALL)
        );
        assert_eq!(
            call_request_refusal(Some(&Precondition::Unknown), Some(UndoIntent::Unknown)),
            Some(GUARD_ON_PLAIN_CALL)
        );
    }

    #[test]
    fn only_the_same_echo_holds() {
        let v0 = if_match("0");
        assert!(echo_holds(None, None));
        assert!(echo_holds(None, Some(&v0)));
        assert!(echo_holds(Some(&v0), Some(&v0)));
        assert!(!echo_holds(Some(&v0), None));
        assert!(!echo_holds(Some(&v0), Some(&if_match("1"))));
        let absent = Precondition::IfAbsent {
            name: "0".to_owned(),
        };
        assert!(!echo_holds(Some(&v0), Some(&absent)));
    }

    #[test]
    fn an_unknown_violation_decodes_to_its_catch_all() {
        let known: Violation = serde_json::from_value(json!("precondition_echo")).unwrap();
        assert_eq!(known, Violation::PreconditionEcho);
        let later: Violation = serde_json::from_value(json!("remote_expiry")).unwrap();
        assert_eq!(later, Violation::Unknown);
        assert_eq!(
            serde_json::to_value(Violation::PreconditionEcho).unwrap(),
            json!("precondition_echo")
        );
    }
}
