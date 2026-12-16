//! The result of a reconcile (issue #3014).
//!
//! [`Tool::reconcile`](crate::tool::Tool::reconcile) answers whether a call
//! with an unknown outcome landed. The signature is fixed from phase 2 on
//! (#3011). So [`Classified`](super::Classified) and [`UndoToken`] shipped as opaque names in
//! phase 2. Phase 3 fills them in place in the module `undo` (issue
//! #3035), and both keep their path.
//!
//! [`ReconcileRequest`] is the input of the `agent_tool_reconcile`
//! activity (issue #3023). The workflow reads its result with [`found`]
//! and gives the model one result per call id with [`merged`].

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::kernel::{Verdict, merge};
use super::outcome::OUTCOME_UNKNOWN;
use super::presence::{Absence, Presence};
use super::undo::Classified;
use super::undo::UndoToken;
use super::wire::{OutcomeKind, UnknownOutcome};
use crate::harness::{cut_bytes, truncate};
use crate::types::{ToolCallRequest, ToolOutcome};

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
/// Code outside this crate cannot build a variant with a struct literal.
/// It sets an undo with [`with_undo`](Self::with_undo), which the harness
/// checks as it checks a token from `execute_effect`:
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
        /// The undo of the call. Phase 2 drops it. From phase 3 on, it
        /// counts as an undo only after the harness checks it (issue
        /// #3035).
        undo: Option<Box<UndoToken>>,
        /// The proof of presence by key, if the reconcile has one (issue
        /// #3042). Without it, the undo never compensates.
        presence: Option<Presence>,
    },
    /// The call did not land, and it cannot land later.
    ///
    /// Return it only when two things hold. A strongly consistent lookup by
    /// the idempotency key found nothing. The reconcile itself applied a
    /// fence, so a delayed forward request cannot land after the lookup. A
    /// search or a dedupe without a fence is `Unknowable`.
    ///
    /// From phase 3 on, a compensable call keeps it only at its pre-call
    /// state (issue #3042). Name that state with
    /// [`with_absence`](Reconciled::with_absence).
    #[non_exhaustive]
    NotLanded {
        /// What the reconcile read and fenced at, if it says so.
        absence: Option<Absence>,
    },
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
        Self::Landed {
            output,
            undo: None,
            presence: None,
        }
    }

    /// The same result, with the undo `token` when the call landed (issue
    /// #3035). Any other result has no undo, so it stays as it is.
    ///
    /// The harness checks the token as it checks a token from
    /// [`Tool::execute_effect`](crate::tool::Tool::execute_effect). A token
    /// whose key is not the forward key of the call is refused.
    #[must_use]
    pub fn with_undo(self, token: UndoToken) -> Self {
        match self {
            Self::Landed {
                output, presence, ..
            } => Self::Landed {
                output,
                undo: Some(Box::new(token)),
                presence,
            },
            other => other,
        }
    }

    /// The same result, with the proof of presence by key `presence` when
    /// the call landed (issue #3042). Any other result stays as it is.
    ///
    /// The `IfPresent` rule keeps the undo only with this proof, a strong
    /// [`KeyPlacement`](super::KeyPlacement), and a token that names the
    /// forward key.
    #[must_use]
    pub fn with_presence(self, presence: Presence) -> Self {
        match self {
            Self::Landed { output, undo, .. } => Self::Landed {
                output,
                undo,
                presence: Some(presence),
            },
            other => other,
        }
    }

    /// The same result, with the pre-call state `absence` that the
    /// reconcile read and fenced at, when the call did not land (issue
    /// #3042). Any other result stays as it is.
    #[must_use]
    pub fn with_absence(self, absence: Absence) -> Self {
        match self {
            Self::NotLanded { .. } => Self::NotLanded {
                absence: Some(absence),
            },
            other => other,
        }
    }

    /// The call did not land, and a fence keeps it from landing later.
    ///
    /// Read the contract on [`Reconciled::NotLanded`] first.
    #[must_use]
    pub const fn not_landed() -> Self {
        Self::NotLanded { absence: None }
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
/// `capture` with a serde default (issue #3042).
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
    /// The recorded capture of the call, if it has one (issue #3042).
    ///
    /// The activity passes it to [`Tool::reconcile`](crate::tool::Tool::reconcile)
    /// and checks a `NotLanded` against its precondition. A request with
    /// no capture writes no field, so a phase 2 request keeps its bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture: Option<Classified>,
}

impl ReconcileRequest {
    /// The reconcile of `call`, whose outcome had the facts `unknown`.
    #[must_use]
    pub const fn new(call: ToolCallRequest, unknown: UnknownOutcome) -> Self {
        Self {
            call,
            unknown,
            capture: None,
        }
    }

    /// The same request, with the recorded capture of the call.
    #[must_use]
    pub fn with_capture(mut self, capture: Classified) -> Self {
        self.capture = Some(capture);
        self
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
#[cfg(test)]
pub fn found(result: Value) -> Found {
    found_with_undo(result).0
}

/// Read the recorded result of one reconcile activity, with the token that
/// the `IfPresent` rule kept (issue #3042).
///
/// Only a result that landed keeps its token. Each other result reads with
/// none, so a call that a reconcile did not prove present never gets an
/// undo.
pub fn found_with_undo(result: Value) -> (Found, Option<Box<UndoToken>>) {
    let Ok(outcome) = serde_json::from_value::<ToolOutcome>(result) else {
        return (Found::Unresolved, None);
    };
    match outcome.kind {
        Some(OutcomeKind::Effect) => (Found::Landed(outcome.content), outcome.undo),
        Some(OutcomeKind::NoEffect) => (Found::NotLanded, None),
        Some(OutcomeKind::Unknown | OutcomeKind::AwaitingAuthorization | OutcomeKind::Other)
        | None => (Found::Unresolved, None),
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

    use super::Reconciled;
    use crate::reversibility::{Classified, UndoToken};
    use crate::reversibility::{Inverse, TargetRef};

    /// The two filled types and the result cross threads and pin freely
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
                presence: None,
            }
        );
        assert_eq!(
            Reconciled::not_landed(),
            Reconciled::NotLanded { absence: None }
        );
        let token = UndoToken::new("ah1f-k", TargetRef::default(), Inverse::Discard);
        assert_eq!(
            Reconciled::landed(json!(1)).with_undo(token.clone()),
            Reconciled::Landed {
                output: json!(1),
                undo: Some(Box::new(token.clone())),
                presence: None,
            }
        );
        assert_eq!(
            Reconciled::not_landed().with_undo(token.clone()),
            Reconciled::not_landed()
        );
        assert_eq!(
            Reconciled::unknowable("x").with_undo(token),
            Reconciled::unknowable("x")
        );
        assert_eq!(
            Reconciled::unknowable("no lookup"),
            Reconciled::Unknowable {
                reason: "no lookup".to_owned(),
            }
        );
    }
}
