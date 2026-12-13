//! The `IfPresent` rule of an unknown outcome (V19, issue #3042).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. A zombie forward can land after a readback (R7). So the harness
//! keeps the answer of a reconcile only on proof by key:
//!
//! - A `NotLanded` needs a strong lookup and the pre-call state: `version
//!   == v0`, or the key name absent. The reconcile applies a fence under
//!   [`ToolContext::fence_key`](crate::tool::ToolContext::fence_key).
//! - A token of a `Landed` compensates only after a proof of presence by
//!   key. Either the object is at a name that holds the forward key, or
//!   the write that gave the post-call version stamped the key.
//! - Similar content and an id from the untrusted result prove nothing.
//!
//! The kernel functions [`kept_verdict`] and [`if_present`] hold the rule,
//! and `formal/verus/src/agent_reversibility.rs` proves it (V19). The rule
//! binds a compensable call only: a call with a capture or an undo intent.
//! Each other call keeps the reconcile contract of phase 2.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::kernel::{Lookup, Provenance, Verdict, if_present, kept_verdict, key_proved};
use super::reconcile::Reconciled;
use super::undo::{Classified, Precondition, UndoToken};

/// Where a create-style call puts its effect key, so that a reconcile can
/// find the call by key (issue #3042).
///
/// A tool declares it with
/// [`Tool::key_placement`](crate::tool::Tool::key_placement). With no
/// placement, a compensable call is not findable by key. Its unknown
/// outcome then escalates to a person and counts as P.
///
/// An unknown kind decodes to [`KeyPlacement::Unknown`], which reads as no
/// placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum KeyPlacement {
    /// The call creates its object at a name that holds the forward key.
    ClientAssignedName,
    /// The target looks a write up by its idempotency key, strongly
    /// consistently.
    RemoteKeyLookup,
    /// The write stores the key in its metadata.
    Metadata {
        /// Whether a read of the metadata sees each write that landed. An
        /// eventually consistent read can miss one, so its `NotLanded`
        /// reads as `Unknowable`.
        strongly_consistent: bool,
    },
    /// A placement of a newer binary. It reads as no placement.
    #[serde(other)]
    Unknown,
}

/// The kernel lookup of `placement` (V19).
pub const fn lookup(placement: Option<KeyPlacement>) -> Lookup {
    match placement {
        Some(
            KeyPlacement::ClientAssignedName
            | KeyPlacement::RemoteKeyLookup
            | KeyPlacement::Metadata {
                strongly_consistent: true,
            },
        ) => Lookup::Strong,
        Some(KeyPlacement::Metadata {
            strongly_consistent: false,
        }) => Lookup::Eventual,
        Some(KeyPlacement::Unknown) | None => Lookup::None,
    }
}

/// The proof of presence by key that a reconcile reports with a `Landed`
/// (issue #3042).
///
/// Set it with [`Reconciled::with_presence`]. The harness checks it against
/// the forward key of the call and the post-call version of the token.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Presence {
    /// The object is at `name`, a name that holds the forward key.
    KeyName {
        /// The name of the object.
        name: String,
    },
    /// The atomic write that gave `version` stamped `key` on the target.
    KeyStamp {
        /// The key that the stamp holds.
        key: String,
        /// The version that the stamped write gave.
        version: String,
    },
}

impl Presence {
    /// The object is at `name`.
    #[must_use]
    pub fn key_name(name: impl Into<String>) -> Self {
        Self::KeyName { name: name.into() }
    }

    /// The write that gave `version` stamped `key`.
    #[must_use]
    pub fn key_stamp(key: impl Into<String>, version: impl Into<String>) -> Self {
        Self::KeyStamp {
            key: key.into(),
            version: version.into(),
        }
    }
}

/// What a reconcile read and fenced at, with a `NotLanded` (issue #3042).
///
/// Set it with [`Reconciled::with_absence`]. The harness compares it with
/// the recorded precondition of the capture. So a `NotLanded` stays only
/// at the pre-call state.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Absence {
    /// The target was at `version`, and the fencing write bumped it under
    /// `If-Match version`.
    AtVersion {
        /// The version that the reconcile read.
        version: String,
    },
    /// No object was at `name`, and the fencing write put a tombstone there
    /// under `If-Absent`.
    NameAbsent {
        /// The name that the reconcile read.
        name: String,
    },
}

impl Absence {
    /// The target was at `version`.
    #[must_use]
    pub fn at_version(version: impl Into<String>) -> Self {
        Self::AtVersion {
            version: version.into(),
        }
    }

    /// No object was at `name`.
    #[must_use]
    pub fn name_absent(name: impl Into<String>) -> Self {
        Self::NameAbsent { name: name.into() }
    }
}

/// The facts that the harness checks the reconcile of a compensable call
/// against (issue #3042).
#[derive(Debug, Clone, Copy)]
pub struct Against<'a> {
    /// The placement that the tool declares.
    pub placement: Option<KeyPlacement>,
    /// The recorded capture of the call.
    pub capture: Option<&'a Classified>,
    /// The forward key of the call.
    pub forward_key: &'a str,
    /// Whether the call may keep a token: the intent `Token` and a tool
    /// that compensates.
    pub wants_token: bool,
}

/// The answer of a reconcile after the checks of the harness (issue
/// #3042).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Checked {
    /// The call landed. `undo` is the token that the `IfPresent` rule
    /// keeps.
    Landed {
        /// The output of the call.
        output: Value,
        /// The kept token, if any.
        undo: Option<Box<UndoToken>>,
    },
    /// The call did not land, and a fence keeps it out.
    NotLanded,
    /// The harness cannot tell, for `reason`.
    Unknowable {
        /// Why. It goes to tracing only.
        reason: String,
    },
}

/// Whether `absence` is the pre-call state of `capture`: `version == v0`,
/// or the key name absent.
fn at_v0(absence: Option<&Absence>, capture: Option<&Classified>) -> bool {
    match (absence, capture.and_then(Classified::precondition)) {
        (Some(Absence::AtVersion { version }), Some(Precondition::IfMatch { version: v0 })) => {
            version == v0
        }
        (Some(Absence::NameAbsent { name }), Some(Precondition::IfAbsent { name: absent })) => {
            name == absent
        }
        _ => false,
    }
}

/// Whether `presence` proves by key that the forward of `token` landed.
fn proved(presence: Option<&Presence>, forward_key: &str, token: &UndoToken) -> bool {
    match presence {
        Some(Presence::KeyName { name }) => {
            key_proved(Provenance::KeyName, name.contains(forward_key), false)
        }
        Some(Presence::KeyStamp { key, version }) => key_proved(
            Provenance::KeyStamp,
            false,
            key == forward_key && token.post_version() == Some(version.as_str()),
        ),
        None => key_proved(Provenance::None, false, false),
    }
}

/// Whether `token` is a token of the call with `forward_key` that the
/// harness can compensate: a known version, the forward key and a valid
/// target.
pub fn token_holds(token: &UndoToken, forward_key: &str) -> bool {
    token.is_supported() && token.key() == forward_key && token.target().is_valid()
}

/// Check the reconcile of a compensable call (V19, issue #3042).
///
/// - A `NotLanded` stays only under [`kept_verdict`]: a strong lookup, at
///   the pre-call state of the capture. Else it is `Unknowable`.
/// - A `Landed` keeps its output. Its token stays only under
///   [`if_present`], for a call that may keep one, and only when it names
///   the forward key.
/// - An `Unknowable` stays.
pub fn check(reconciled: Reconciled, against: Against<'_>) -> Checked {
    let lookup = lookup(against.placement);
    match reconciled {
        Reconciled::Landed {
            output,
            undo,
            presence,
        } => {
            let verdict = kept_verdict(lookup, Verdict::Landed, false);
            let undo = undo.filter(|token| {
                against.wants_token
                    && token_holds(token, against.forward_key)
                    && if_present(
                        lookup,
                        verdict,
                        proved(presence.as_ref(), against.forward_key, token),
                    )
            });
            Checked::Landed { output, undo }
        }
        Reconciled::NotLanded { absence } => {
            let at_v0 = at_v0(absence.as_ref(), against.capture);
            match kept_verdict(lookup, Verdict::NotLanded, at_v0) {
                Verdict::NotLanded => Checked::NotLanded,
                Verdict::Landed | Verdict::Unknowable => Checked::Unknowable {
                    reason: "no strong lookup by key read the pre-call state".to_owned(),
                },
            }
        }
        Reconciled::Unknowable { reason } => Checked::Unknowable { reason },
    }
}
