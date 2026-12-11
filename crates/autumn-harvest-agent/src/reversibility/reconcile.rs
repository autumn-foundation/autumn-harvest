//! The result of a reconcile, and the two opaque phase 3 types (issue
//! #3014).
//!
//! [`Tool::reconcile`](crate::tool::Tool::reconcile) answers whether a call
//! with an unknown outcome landed. The signature is fixed from phase 2 on
//! (#3011). So [`Classified`] and [`UndoToken`] ship here as opaque names,
//! and phase 3 fills them in place.

use serde_json::Value;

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
/// It has no serde and is not a wire type. The tool-call activity maps
/// `Landed` to `Effect`, `NotLanded` to `NoEffect` and `Unknowable` to
/// `Unknown`.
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
