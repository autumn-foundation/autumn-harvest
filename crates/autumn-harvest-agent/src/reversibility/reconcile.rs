//! The result of a reconcile, and the two opaque phase 3 types (issue
//! #3014).
//!
//! [`Tool::reconcile`](crate::tool::Tool::reconcile) answers whether a call
//! with an unknown outcome landed. The signature is fixed from phase 2 on
//! (#3011). So [`Classified`] and [`UndoToken`] ship here as opaque names,
//! and phase 3 fills them in place.
//!
//! [`ReconcileRequest`] is the input of the `agent_tool_reconcile`
//! activity (issue #3023). The workflow reads its result with [`found`]
//! and gives the model one result per call id with [`merged`].

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::kernel::{Verdict, merge};
use super::outcome::OUTCOME_UNKNOWN;
use super::wire::{OutcomeKind, UnknownOutcome};
use crate::harness::{cut_bytes, truncate};
use crate::types::{ToolCallRequest, ToolOutcome};

/// The capture of a call, which phase 3 classifies before the call runs.
///
/// Phase 2 ships it as an opaque name, so the signature of
/// [`Tool::reconcile`](crate::tool::Tool::reconcile) never changes (#3011).
/// It has no public field, no constructor and no serde. So no code outside
/// this crate can build one, and each phase 2 reconcile gets `None`:
///
/// ```compile_fail
/// use autumn_harvest_agent::reversibility::Classified;
///
/// let _ = Classified {};
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Classified {}

/// The token that takes back the effect of a call, which phase 3 checks.
///
/// Phase 2 ships it as an opaque name, so [`Reconciled::Landed`] keeps one
/// type in every phase (#3011). No code outside this crate can build one.
/// So no app tool can hand the harness a token before phase 3 can check
/// it:
///
/// ```compile_fail
/// use autumn_harvest_agent::reversibility::UndoToken;
///
/// let _ = UndoToken {};
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UndoToken {}

/// What a reconcile found out about a call with an unknown outcome (issue
/// #3014).
///
/// It has no serde and is not a wire type. The reconcile activity
/// `agent_tool_reconcile` maps `Landed` to `Effect`, `NotLanded` to
/// `NoEffect` and `Unknowable` to `Unknown`.
///
/// Build a result with [`landed`](Self::landed),
/// [`not_landed`](Self::not_landed) or [`unknowable`](Self::unknowable).
/// Each variant is `#[non_exhaustive]`, so a later phase can add evidence to
/// a variant with no break. Code outside this crate that matches a result
/// must read an unknown variant as `Unknowable`:
///
/// ```
/// use autumn_harvest_agent::Reconciled;
///
/// fn landed(result: &Reconciled) -> Option<bool> {
///     match result {
///         Reconciled::Landed { .. } => Some(true),
///         Reconciled::NotLanded { .. } => Some(false),
///         _ => None,
///     }
/// }
///
/// assert_eq!(landed(&Reconciled::landed(serde_json::json!(1))), Some(true));
/// assert_eq!(landed(&Reconciled::not_landed()), Some(false));
/// assert_eq!(landed(&Reconciled::unknowable("no lookup")), None);
/// ```
///
/// Code outside this crate cannot build a variant with a struct literal,
/// so it cannot set an undo:
///
/// ```compile_fail
/// use autumn_harvest_agent::Reconciled;
///
/// let _ = Reconciled::Landed { output: serde_json::json!(1), undo: None };
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reconciled {
    /// The call landed. The model reads `output` as the tool result.
    #[non_exhaustive]
    Landed {
        /// The output of the call, as `execute` returns it.
        output: Value,
        /// The undo of the call. Phase 2 drops it, and code outside this
        /// crate can only set `None`.
        undo: Option<Box<UndoToken>>,
    },
    /// The call did not land, and it cannot land later.
    ///
    /// Return it only when two things hold. A strongly consistent lookup by
    /// the idempotency key found nothing. The reconcile itself applied a
    /// fence, so a delayed forward request cannot land after the lookup. A
    /// search or a dedupe without a fence is `Unknowable`.
    #[non_exhaustive]
    NotLanded {},
    /// The reconcile cannot tell whether the call landed.
    #[non_exhaustive]
    Unknowable {
        /// Why the reconcile cannot tell. It goes to tracing only, never to
        /// the model.
        reason: String,
    },
}

impl Reconciled {
    /// The call landed with `output`, and has no undo.
    #[must_use]
    pub const fn landed(output: Value) -> Self {
        Self::Landed { output, undo: None }
    }

    /// The call did not land, and a fence keeps it from landing later.
    ///
    /// Read the contract on [`Reconciled::NotLanded`] first.
    #[must_use]
    pub const fn not_landed() -> Self {
        Self::NotLanded {}
    }

    /// The reconcile cannot tell, for `reason`.
    #[must_use]
    pub fn unknowable(reason: impl Into<String>) -> Self {
        Self::Unknowable {
            reason: reason.into(),
        }
    }
}

/// The input of one `agent_tool_reconcile` activity (issue #3023).
///
/// It is one argument, because a worker ignores an extra positional
/// argument without an error. Each field is required, and an unknown field
/// fails the decode. So a worker that does not know a later field refuses
/// the request, and the call stays unresolved (#3011). Phase 3 adds
/// `capture` with a serde default.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ReconcileRequest {
    /// The tool-call request of the call whose outcome is unknown. The
    /// activity repeats the harness checks on it, and keeps its key.
    pub call: ToolCallRequest,
    /// The recorded facts of the unknown outcome. The reconcile reads
    /// `attempt + 1` in [`ToolContext::attempt`](crate::tool::ToolContext::attempt).
    pub unknown: UnknownOutcome,
}

impl ReconcileRequest {
    /// The reconcile of `call`, whose outcome had the facts `unknown`.
    #[must_use]
    pub const fn new(call: ToolCallRequest, unknown: UnknownOutcome) -> Self {
        Self { call, unknown }
    }
}

/// The text that the model reads for a call that a readback found not
/// landed (issue #3023).
pub const NOT_LANDED: &str =
    "the call did not take effect (confirmed by a readback); you may call it again";

/// What the workflow read from one reconcile (issue #3023).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// The call landed. The content is the output that the activity cut
    /// to the result cap.
    Landed(String),
    /// A readback found that the call did not land, and a fence keeps it
    /// from landing later.
    NotLanded,
    /// The reconcile could not tell, did not run, or failed.
    Unresolved,
}

impl Found {
    /// The kernel verdict of the read.
    pub const fn verdict(&self) -> Verdict {
        match self {
            Self::Landed(_) => Verdict::Landed,
            Self::NotLanded => Verdict::NotLanded,
            Self::Unresolved => Verdict::Unknowable,
        }
    }
}

/// Read the recorded result of one reconcile activity (issue #3023).
///
/// The activity maps `Landed` to `Effect`, `NotLanded` to `NoEffect` and
/// `Unknowable` to `Unknown`. An undecodable result, a missing kind, a
/// catch-all kind and any other kind read as unresolved. So a result from
/// a newer worker never lifts a call.
pub fn found(result: Value) -> Found {
    let Ok(outcome) = serde_json::from_value::<ToolOutcome>(result) else {
        return Found::Unresolved;
    };
    match outcome.kind {
        Some(OutcomeKind::Effect) => Found::Landed(outcome.content),
        Some(OutcomeKind::NoEffect) => Found::NotLanded,
        Some(OutcomeKind::Unknown | OutcomeKind::AwaitingAuthorization | OutcomeKind::Other)
        | None => Found::Unresolved,
    }
}

/// The one result that the model reads for a call to `tool` whose
/// recorded outcome is `Unknown` (issue #3023).
///
/// The kind is the kernel merge of `Unknown` and the verdict of `found`
/// (V15). The class and the residue of the call stay. The result moves no
/// workspace head and asks for no authorization.
///
/// - `Effect` reads the output of the reconcile, and is not an error.
/// - `NoEffect` reads [`NOT_LANDED`].
/// - `Unknown` keeps the facts of the call, and reads that a person must
///   confirm it. Each text keeps to `max` bytes.
pub fn merged(outcome: ToolOutcome, found: Found, tool: &str, max: usize) -> ToolOutcome {
    let kind = merge(OutcomeKind::Unknown, found.verdict());
    let mut merged = outcome;
    merged.workspace = None;
    merged.authorization = None;
    merged.kind = Some(kind);
    match found {
        Found::Landed(content) => {
            merged.content = content;
            merged.is_error = false;
            merged.unknown = None;
        }
        Found::NotLanded => {
            merged.content = cut_bytes(ToolOutcome::error(NOT_LANDED).content, max);
            merged.is_error = true;
            merged.unknown = None;
        }
        Found::Unresolved => {
            merged.content = unresolved(tool, max);
            merged.is_error = true;
        }
    }
    merged
}

/// The text of a call to `tool` that stays unresolved under `Enforce`.
///
/// It tells the model not to call the tool again for the same purpose,
/// and that a person confirms the call. A text that does not fit `max`
/// keeps only [`OUTCOME_UNKNOWN`].
fn unresolved(tool: &str, max: usize) -> String {
    let tool = truncate(tool, crate::mesh::MAX_NAME_LEN);
    let detail = format!(
        "{tool} may have taken effect. Do not call it again for this. A person must confirm. \
         The next {tool} call needs approval."
    );
    let content = serde_json::json!({ "error": OUTCOME_UNKNOWN, "detail": detail }).to_string();
    if content.len() <= max {
        content
    } else {
        cut_bytes(ToolOutcome::error(OUTCOME_UNKNOWN).content, max)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{Classified, Reconciled, UndoToken};

    /// The two opaque types and the result cross threads and pin freely
    /// (#3011).
    const _: () = {
        const fn auto_traits<T: Send + Sync + Unpin>() {}
        auto_traits::<Classified>();
        auto_traits::<UndoToken>();
        auto_traits::<Reconciled>();
    };

    #[test]
    fn the_constructors_build_each_variant() {
        assert_eq!(
            Reconciled::landed(json!({"id": 7})),
            Reconciled::Landed {
                output: json!({"id": 7}),
                undo: None,
            }
        );
        assert_eq!(Reconciled::not_landed(), Reconciled::NotLanded {});
        assert_eq!(
            Reconciled::unknowable("no lookup"),
            Reconciled::Unknowable {
                reason: "no lookup".to_owned(),
            }
        );
    }
}
