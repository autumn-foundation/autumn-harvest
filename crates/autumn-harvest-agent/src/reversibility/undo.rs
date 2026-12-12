//! The capture, the undo token and the compensation status of a call
//! (issue #3035).
//!
//! Phase 2 shipped [`Classified`] and [`UndoToken`] as opaque names, so the
//! signature of [`Tool::reconcile`](crate::tool::Tool::reconcile) never
//! changes (#3011). Phase 3 fills them in place. Section 5.4 of
//! `docs/design/DESIGN-2972-3-compensation.md` holds the shapes.
//!
//! The decode rules of section 6 of that record hold here:
//!
//! - Each enum with data is tagged by `kind` and has a catch-all unit
//!   variant. So a kind from a newer binary decodes, and the harness reads
//!   it as the strictest case.
//! - Each field of a token after `v` takes a serde default. So a newer
//!   token decodes, and a token of an unknown `v` gives `Unsupported`.
//! - A bad value is invalid by rule, never by a decode failure. A decode
//!   failure would fail the run (M7).
//!
//! No field holds a secret. A code is a fixed identifier of the tool, never
//! remote text. A before-image is payload data, so it sits only in an
//! erased payload field.

use autumn_harvest::jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::class::{Basis, Residue, Reversibility};
use super::wire::IrreversibleEffect;
use crate::workspace::WorkspaceRef;

/// The most bytes of a [`TargetRef`].
pub const MAX_TARGET_REF_BYTES: usize = 512;

/// The version of the tokens that this binary writes and compensates.
pub const UNDO_TOKEN_VERSION: u8 = 1;

/// The refusal of a [`TargetRef`] longer than [`MAX_TARGET_REF_BYTES`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a target ref has {len} bytes; the limit is {MAX_TARGET_REF_BYTES}")]
pub struct TargetTooLong {
    /// The length of the refused ref, in bytes.
    pub len: usize,
}

/// The opaque name of the target of a call, such as an object path.
///
/// It holds at most [`MAX_TARGET_REF_BYTES`] bytes and no secret. A decoded
/// ref can be longer, because a decode never fails on a bad value. The
/// harness then reads it as invalid with [`TargetRef::is_valid`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TargetRef(String);

impl TargetRef {
    /// The ref `text`.
    ///
    /// # Errors
    ///
    /// [`TargetTooLong`] when `text` has more than [`MAX_TARGET_REF_BYTES`]
    /// bytes.
    pub fn new(text: impl Into<String>) -> Result<Self, TargetTooLong> {
        let text = text.into();
        if text.len() > MAX_TARGET_REF_BYTES {
            return Err(TargetTooLong { len: text.len() });
        }
        Ok(Self(text))
    }

    /// The text of the ref.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether the ref keeps to [`MAX_TARGET_REF_BYTES`].
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        self.0.len() <= MAX_TARGET_REF_BYTES
    }
}

/// A predicate that the target enforces on a write, atomically.
///
/// The workflow copies it from [`Classified::precondition`] into the
/// request, and the tool reads it in
/// [`ToolContext::precondition`](crate::tool::ToolContext::precondition).
/// The activity refuses an `Unknown` precondition as `NoEffect`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Precondition {
    /// The write lands only while the target is at `version`.
    IfMatch {
        /// The version that the capture read.
        version: String,
    },
    /// The write lands only while nothing exists at `name`.
    IfAbsent {
        /// The name that must be free.
        name: String,
    },
    /// A predicate that this binary does not know.
    #[serde(other)]
    Unknown,
}

/// The state of the target before a call, as the capture read it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum BeforeImage {
    /// The state itself. It sits in the erased output of the capture.
    Inline {
        /// The prior state.
        value: Value,
    },
    /// A copy in a third-party system, which Harvest erasure does not
    /// reach.
    ///
    /// Build it with [`BeforeImage::remote`], so the expiry is never left
    /// out. A decoded copy with no expiry is invalid by rule, and the
    /// harness refuses the capture.
    #[non_exhaustive]
    Remote {
        /// Where the copy is. It holds no secret.
        locator: String,
        /// When the target deletes the copy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expires_at: Option<Timestamp>,
    },
    /// A kind that this binary does not know.
    #[serde(other)]
    Unknown,
}

impl BeforeImage {
    /// The prior state `value`, held inline.
    #[must_use]
    pub const fn inline(value: Value) -> Self {
        Self::Inline { value }
    }

    /// A copy at `locator` that the target deletes at `expires_at` (#3033).
    #[must_use]
    pub fn remote(locator: impl Into<String>, expires_at: Timestamp) -> Self {
        Self::Remote {
            locator: locator.into(),
            expires_at: Some(expires_at),
        }
    }
}

impl BeforeImage {
    /// The remote copy of this before-image, if it is a `Remote` (issue
    /// #3047).
    #[must_use]
    pub fn remote_copy(&self) -> Option<RemoteCopy> {
        match self {
            Self::Remote {
                locator,
                expires_at,
            } => Some(RemoteCopy {
                locator: locator.clone(),
                expires_at: *expires_at,
            }),
            Self::Inline { .. } | Self::Unknown => None,
        }
    }
}

/// A copy of a before-image in a third-party system (issue #3047).
///
/// Harvest erasure does not reach it, so the harness asks the tool to
/// delete it with
/// [`Tool::discard_before_image`](crate::tool::Tool::discard_before_image).
/// It holds refs only: where the copy is, and when the target deletes it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct RemoteCopy {
    /// Where the copy is. It holds no secret.
    pub locator: String,
    /// When the target deletes the copy. A decoded copy can lack it, which
    /// is invalid by rule.
    pub expires_at: Option<Timestamp>,
}

impl RemoteCopy {
    /// The copy at `locator` that the target deletes at `expires_at`.
    #[must_use]
    pub fn new(locator: impl Into<String>, expires_at: Timestamp) -> Self {
        Self {
            locator: locator.into(),
            expires_at: Some(expires_at),
        }
    }

    /// Whether the target deleted the copy by `now`, by its own expiry.
    #[must_use]
    pub fn expired(&self, now: Timestamp) -> bool {
        self.expires_at.is_some_and(|at| at <= now)
    }
}

/// Where the before-image of a token is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum BeforeImageRef {
    /// The pre-call head of the workspace, which `ActivityScheduled`
    /// records. `None` is an empty workspace.
    Workspace {
        /// The head before the call.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        head: Option<WorkspaceRef>,
    },
    /// The recorded result of `agent_tool_capture` for the call.
    Capture,
    /// A copy in a third-party system. Build it with
    /// [`BeforeImageRef::remote`].
    #[non_exhaustive]
    Remote {
        /// Where the copy is. It holds no secret.
        locator: String,
        /// When the target deletes the copy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expires_at: Option<Timestamp>,
    },
    /// A kind that this binary does not know.
    #[serde(other)]
    Unknown,
}

impl BeforeImageRef {
    /// A copy at `locator` that the target deletes at `expires_at` (#3033).
    #[must_use]
    pub fn remote(locator: impl Into<String>, expires_at: Timestamp) -> Self {
        Self::Remote {
            locator: locator.into(),
            expires_at: Some(expires_at),
        }
    }

    /// The remote copy that this ref names, if it is a `Remote` (issue
    /// #3047).
    #[must_use]
    pub fn remote_copy(&self) -> Option<RemoteCopy> {
        match self {
            Self::Remote {
                locator,
                expires_at,
            } => Some(RemoteCopy {
                locator: locator.clone(),
                expires_at: *expires_at,
            }),
            Self::Workspace { .. } | Self::Capture | Self::Unknown => None,
        }
    }
}

/// How a compensation takes an effect back.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Inverse {
    /// Put the before-image back, guarded by the post-call version.
    Restore,
    /// Delete what the call made, or nothing when it made nothing.
    Discard,
    /// A native inverse that the tool reads itself.
    Native {
        /// The data of the inverse. It holds no secret.
        data: Value,
    },
    /// A call of an MCP tool, pinned to the entry that the forward used.
    Mcp {
        /// The digest of the MCP entry.
        entry_digest: String,
        /// The tool to call.
        tool: String,
        /// The arguments of the call.
        args: Value,
    },
    /// A kind that this binary does not know. A token decoded with no
    /// inverse reads it, and its compensation gives `Unsupported`.
    #[default]
    #[serde(other)]
    Unknown,
}

/// The fence of a target: a predicate that keeps a late forward from
/// landing after a compensation.
///
/// A non-workspace target is `Clean` only with a fence. Section 5.4 of the
/// phase 3 record holds the rules of each kind, and
/// [`plan_fence`](crate::reversibility::plan_fence) applies them (issue
/// #3039).
///
/// Only `VersionCas` and `KeyedCreate` fence a target outside the harness.
/// These are no fence, so none of them is a kind here:
///
/// - a key dedupe with no pre-emption, because a delayed first request
///   still lands (K5);
/// - a content-hash `ETag`, because a later write can bring the same
///   content back, so the predicate turns true again;
/// - a delete by id, because a late create makes a new object;
/// - a harness-side tombstone, because it is check-then-act;
/// - any claim of an MCP server, because the harness cannot check it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Fence {
    /// No fence. A token decoded with no fence reads it.
    #[default]
    None,
    /// The target compares a write counter.
    VersionCas,
    /// The target refuses a create at a name from the effect key.
    KeyedCreate,
    /// Only a recorded result moves the target, as for the workspace.
    HarnessHistory,
    /// A kind that this binary does not know.
    #[serde(other)]
    Unknown,
}

/// The result of one compensation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum CompensationStatus {
    /// The before-image is back.
    Restored,
    /// The target was already at the before-image.
    AlreadyRestored,
    /// The forward never landed, and a fencing write keeps it out.
    Fenced,
    /// The forward did not land.
    NotLanded,
    /// The undo window of the token closed, or its source is gone.
    Expired,
    /// Another writer changed the target. Nothing was overwritten.
    Conflict,
    /// The source run was erased.
    Erased,
    /// The compensation needs the user to connect an account.
    NeedsAuthorization,
    /// The harness refused the compensation, for a fixed `code`.
    Refused {
        /// The fixed code of the refusal.
        code: String,
    },
    /// The tool cannot compensate this token.
    Unsupported,
    /// The inverse may have landed. A person must confirm.
    InDoubt,
    /// A status that this binary does not know.
    #[serde(other)]
    Unknown,
}

/// The capture of a call: its class at execution time, read before the
/// call runs (issue #3035).
///
/// [`Tool::classify`](crate::tool::Tool::classify) returns it, and the
/// `agent_tool_capture` activity records it. The harness checks it: an
/// accepted class is at most the bound of the call. Build one with
/// [`Classified::new`] and the `with_` methods.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Classified {
    class: Reversibility,
    basis: Basis,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    precondition: Option<Precondition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    before: Option<BeforeImage>,
    #[serde(default)]
    fence: Fence,
    #[serde(default)]
    target: TargetRef,
}

impl Classified {
    /// The class `class` of `target`, with the basis `Declared`, no
    /// precondition, no before-image and no fence.
    #[must_use]
    pub const fn new(class: Reversibility, target: TargetRef) -> Self {
        Self {
            class,
            basis: Basis::Declared,
            precondition: None,
            before: None,
            fence: Fence::None,
            target,
        }
    }

    /// The same capture, with the predicate that the write must hold.
    #[must_use]
    pub fn with_precondition(mut self, precondition: Precondition) -> Self {
        self.precondition = Some(precondition);
        self
    }

    /// The same capture, with the state of the target before the call.
    #[must_use]
    pub fn with_before(mut self, before: BeforeImage) -> Self {
        self.before = Some(before);
        self
    }

    /// The same capture, with the fence of the target.
    #[must_use]
    pub const fn with_fence(mut self, fence: Fence) -> Self {
        self.fence = fence;
        self
    }

    /// The same capture, with the class that the harness accepts (issue
    /// #3039). Only the harness lowers a class, so the method is private
    /// to the crate.
    #[must_use]
    pub(crate) const fn with_class(mut self, class: Reversibility) -> Self {
        self.class = class;
        self
    }

    /// The class at execution time.
    #[must_use]
    pub const fn class(&self) -> Reversibility {
        self.class
    }

    /// The ground of the class.
    #[must_use]
    pub const fn basis(&self) -> &Basis {
        &self.basis
    }

    /// The predicate that the write must hold, if any.
    #[must_use]
    pub const fn precondition(&self) -> Option<&Precondition> {
        self.precondition.as_ref()
    }

    /// The state of the target before the call, if the capture read it.
    #[must_use]
    pub const fn before(&self) -> Option<&BeforeImage> {
        self.before.as_ref()
    }

    /// The fence of the target.
    #[must_use]
    pub const fn fence(&self) -> Fence {
        self.fence
    }

    /// The target of the call.
    #[must_use]
    pub const fn target(&self) -> &TargetRef {
        &self.target
    }
}

/// The token that takes back the effect of one call (issue #3035).
///
/// A tool returns it from
/// [`Tool::execute_effect`](crate::tool::Tool::execute_effect), and
/// [`Tool::compensate`](crate::tool::Tool::compensate) consumes it. The
/// harness checks each token before it counts as an undo: the key, the
/// version, the window and the fence. Build one with [`UndoToken::new`]
/// and the `with_` methods.
///
/// It is a struct, not a tagged enum, and `v` is its version. A token of an
/// unknown `v` decodes, and [`is_supported`](Self::is_supported) reads
/// false. Each later field takes a serde default, so a newer token decodes
/// too.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UndoToken {
    v: u8,
    #[serde(default)]
    key: String,
    #[serde(default)]
    target: TargetRef,
    #[serde(default)]
    inverse: Inverse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    before_image_ref: Option<BeforeImageRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    post_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    valid_until: Option<Timestamp>,
    #[serde(default)]
    fence: Fence,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    residue: Vec<Residue>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    idempotent: bool,
}

impl UndoToken {
    /// A token of the current version that undoes the call of the forward
    /// `key` on `target` with `inverse`.
    ///
    /// Pass [`ToolContext::effect_key`](crate::tool::ToolContext::effect_key)
    /// as `key`. The harness recomputes it from the recorded call and
    /// refuses a mismatch.
    #[must_use]
    pub fn new(key: impl Into<String>, target: TargetRef, inverse: Inverse) -> Self {
        Self {
            v: UNDO_TOKEN_VERSION,
            key: key.into(),
            target,
            inverse,
            before_image_ref: None,
            post_version: None,
            valid_until: None,
            fence: Fence::None,
            residue: Vec::new(),
            idempotent: false,
        }
    }

    /// The same token, with where its before-image is.
    #[must_use]
    pub fn with_before_image_ref(mut self, before: BeforeImageRef) -> Self {
        self.before_image_ref = Some(before);
        self
    }

    /// The same token, with the version of the target after the call.
    #[must_use]
    pub fn with_post_version(mut self, version: impl Into<String>) -> Self {
        self.post_version = Some(version.into());
        self
    }

    /// The same token, valid until `at` at the latest (#3033).
    ///
    /// It only lowers the bound. A later `at` than the one set leaves the
    /// token as it is. The harness also keeps the minimum of the bound and
    /// its undo window.
    #[must_use]
    pub fn with_valid_until(mut self, at: Timestamp) -> Self {
        self.valid_until = Some(self.valid_until.map_or(at, |set| set.min(at)));
        self
    }

    /// The same token, with the fence of the target.
    #[must_use]
    pub const fn with_fence(mut self, fence: Fence) -> Self {
        self.fence = fence;
        self
    }

    /// The same token, with one more residue that its compensation leaves.
    #[must_use]
    pub fn with_residue(mut self, residue: Residue) -> Self {
        self.residue.push(residue);
        self
    }

    /// The same token, with an inverse that is idempotent under the undo key
    /// (issue #3038).
    ///
    /// Declare it only when a repeat of the inverse under
    /// [`ToolContext::compensation_key`](crate::tool::ToolContext::compensation_key)
    /// changes nothing. The harness then runs the inverse again after an
    /// earlier start, and retries a transient failure. A token with no
    /// declaration never runs its inverse twice.
    #[must_use]
    pub const fn with_idempotent_inverse(mut self) -> Self {
        self.idempotent = true;
        self
    }

    /// The version of the token.
    #[must_use]
    pub const fn version(&self) -> u8 {
        self.v
    }

    /// Whether this binary knows the version of the token. A compensation
    /// of a token that it does not know gives `Unsupported`.
    #[must_use]
    pub const fn is_supported(&self) -> bool {
        self.v == UNDO_TOKEN_VERSION
    }

    /// The forward key of the call.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The target of the call.
    #[must_use]
    pub const fn target(&self) -> &TargetRef {
        &self.target
    }

    /// How the compensation takes the effect back.
    #[must_use]
    pub const fn inverse(&self) -> &Inverse {
        &self.inverse
    }

    /// Where the before-image is, if the token names one.
    #[must_use]
    pub const fn before_image_ref(&self) -> Option<&BeforeImageRef> {
        self.before_image_ref.as_ref()
    }

    /// The version of the target after the call, if the tool read it.
    #[must_use]
    pub fn post_version(&self) -> Option<&str> {
        self.post_version.as_deref()
    }

    /// The last time at which the token may compensate, if set.
    #[must_use]
    pub const fn valid_until(&self) -> Option<Timestamp> {
        self.valid_until
    }

    /// The fence of the target.
    #[must_use]
    pub const fn fence(&self) -> Fence {
        self.fence
    }

    /// The residues that the compensation leaves.
    #[must_use]
    pub fn residue(&self) -> &[Residue] {
        &self.residue
    }

    /// Whether the tool declared the inverse idempotent under the undo key
    /// (issue #3038).
    #[must_use]
    pub const fn idempotent_inverse(&self) -> bool {
        self.idempotent
    }
}

/// The result of [`Tool::execute_effect`](crate::tool::Tool::execute_effect)
/// (issue #3035).
///
/// It has no serde. The `agent_tool_effect` activity copies its parts into
/// the recorded outcome. Build one with [`Executed::new`] and the `with_`
/// methods.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Executed {
    /// The output of the call, as `execute` returns it.
    pub output: Value,
    /// The undo of the call, if the tool can take it back.
    pub undo: Option<Box<UndoToken>>,
    /// The precondition that the tool applied, echoed back. The harness
    /// compares it with the one that it sent.
    pub precondition_echo: Option<Precondition>,
    /// The residues that the call left behind.
    pub residue: Vec<Residue>,
    /// The irreversible effects of the call.
    pub irreversible: Vec<IrreversibleEffect>,
}

impl Executed {
    /// A call that returned `output`, with no undo and no echo.
    #[must_use]
    pub const fn new(output: Value) -> Self {
        Self {
            output,
            undo: None,
            precondition_echo: None,
            residue: Vec::new(),
            irreversible: Vec::new(),
        }
    }

    /// The same result, with the undo `token`.
    #[must_use]
    pub fn with_undo(mut self, token: UndoToken) -> Self {
        self.undo = Some(Box::new(token));
        self
    }

    /// The same result, with the echo of the precondition that the tool
    /// applied.
    #[must_use]
    pub fn with_precondition_echo(mut self, precondition: Precondition) -> Self {
        self.precondition_echo = Some(precondition);
        self
    }

    /// The same result, with one more residue.
    #[must_use]
    pub fn with_residue(mut self, residue: Residue) -> Self {
        self.residue.push(residue);
        self
    }

    /// The same result, with one more irreversible effect.
    #[must_use]
    pub fn with_irreversible(mut self, effect: IrreversibleEffect) -> Self {
        self.irreversible.push(effect);
        self
    }
}

/// What the workflow expects of a call to a tool that compensates
/// (issue #3035).
///
/// The workflow sets [`ToolCallRequest::undo_intent`](crate::ToolCallRequest)
/// only for a tool with
/// [`compensates`](crate::tool::Tool::compensates). Such a request goes to
/// `agent_tool_effect`, which refuses an `Unknown` intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum UndoIntent {
    /// The call may return an undo token, which the workflow records.
    Token,
    /// An intent that this binary does not know.
    #[serde(other)]
    Unknown,
}

#[cfg(test)]
mod tests {
    use autumn_harvest::jiff::{Timestamp, ToSpan as _};
    use serde::de::DeserializeOwned;
    use serde_json::{Value, json};

    use super::{
        BeforeImage, BeforeImageRef, Classified, CompensationStatus, Executed, Fence, Inverse,
        MAX_TARGET_REF_BYTES, Precondition, TargetRef, TargetTooLong, UNDO_TOKEN_VERSION,
        UndoIntent, UndoToken,
    };
    use crate::reversibility::{Basis, Residue, Reversibility};
    use crate::types::{ToolCallRequest, ToolOutcome};

    fn decode<T: DeserializeOwned>(value: Value) -> T {
        serde_json::from_value(value).expect("decodes")
    }

    fn round_trip<T: serde::Serialize + DeserializeOwned + PartialEq + std::fmt::Debug>(value: &T) {
        let wire = serde_json::to_value(value).expect("encodes");
        assert_eq!(&decode::<T>(wire), value);
    }

    /// Section 6 of the phase 3 record. A kind from a newer binary decodes
    /// to the catch-all of its enum, so a decode never fails the run (M7).
    #[test]
    fn each_catch_all_decodes() {
        let later = json!({"kind": "if_newer", "at": 3});
        assert_eq!(decode::<Precondition>(later), Precondition::Unknown);
        let later = json!({"kind": "blob", "id": "b"});
        assert_eq!(decode::<BeforeImage>(later), BeforeImage::Unknown);
        let later = json!({"kind": "snapshot"});
        assert_eq!(decode::<BeforeImageRef>(later), BeforeImageRef::Unknown);
        let later = json!({"kind": "replay", "steps": []});
        assert_eq!(decode::<Inverse>(later), Inverse::Unknown);
        assert_eq!(decode::<Fence>(json!("quorum")), Fence::Unknown);
        let later = json!({"kind": "partially_restored", "share": 1});
        assert_eq!(
            decode::<CompensationStatus>(later),
            CompensationStatus::Unknown
        );
        assert_eq!(decode::<UndoIntent>(json!("replay")), UndoIntent::Unknown);
    }

    #[test]
    fn each_known_kind_round_trips() {
        let at: Timestamp = "2026-12-11T10:00:00Z".parse().expect("a time");
        for precondition in [
            Precondition::IfMatch {
                version: "v0".to_owned(),
            },
            Precondition::IfAbsent {
                name: "n".to_owned(),
            },
        ] {
            round_trip(&precondition);
        }
        round_trip(&BeforeImage::inline(json!({"a": 1})));
        round_trip(&BeforeImage::remote("s3://b/k", at));
        for before in [
            BeforeImageRef::Workspace { head: None },
            BeforeImageRef::Capture,
            BeforeImageRef::remote("s3://b/k", at),
        ] {
            round_trip(&before);
        }
        for inverse in [
            Inverse::Restore,
            Inverse::Discard,
            Inverse::Native { data: json!([1]) },
            Inverse::Mcp {
                entry_digest: "d".to_owned(),
                tool: "t".to_owned(),
                args: json!({}),
            },
        ] {
            round_trip(&inverse);
        }
        for fence in [
            Fence::None,
            Fence::VersionCas,
            Fence::KeyedCreate,
            Fence::HarnessHistory,
        ] {
            round_trip(&fence);
        }
        for status in [
            CompensationStatus::Restored,
            CompensationStatus::AlreadyRestored,
            CompensationStatus::Fenced,
            CompensationStatus::NotLanded,
            CompensationStatus::Expired,
            CompensationStatus::Conflict,
            CompensationStatus::Erased,
            CompensationStatus::NeedsAuthorization,
            CompensationStatus::Refused {
                code: "unit_committed".to_owned(),
            },
            CompensationStatus::Unsupported,
            CompensationStatus::InDoubt,
        ] {
            round_trip(&status);
        }
        assert_eq!(
            serde_json::to_value(CompensationStatus::Refused {
                code: "not_in_tree".to_owned()
            })
            .expect("encodes"),
            json!({"kind": "refused", "code": "not_in_tree"})
        );
        round_trip(&UndoIntent::Token);
    }

    /// A remote copy with no expiry decodes. It is invalid by rule, and the
    /// harness refuses it, because a strict decode would fail the run.
    #[test]
    fn a_remote_copy_with_no_expiry_still_decodes() {
        let image: BeforeImage = decode(json!({"kind": "remote", "locator": "l"}));
        assert!(matches!(
            image,
            BeforeImage::Remote {
                expires_at: None,
                ..
            }
        ));
        let at: Timestamp = "2026-12-11T10:00:00Z".parse().expect("a time");
        assert!(matches!(
            BeforeImage::remote("l", at),
            BeforeImage::Remote {
                expires_at: Some(t),
                ..
            } if t == at
        ));
        let before: BeforeImageRef = decode(json!({"kind": "remote", "locator": "l"}));
        assert!(matches!(
            before,
            BeforeImageRef::Remote {
                expires_at: None,
                ..
            }
        ));
    }

    /// Section 9 of the phase 3 record. A token of an unknown `v` decodes,
    /// and this binary does not support it. A newer token with a later
    /// field decodes too.
    #[test]
    fn a_token_of_an_unknown_version_decodes_and_is_not_supported() {
        let later: UndoToken = decode(json!({
            "v": 9,
            "key": "ah1f-k",
            "inverse": {"kind": "replay"},
            "fence": "quorum",
            "lease": {"until": 3},
        }));
        assert_eq!(later.version(), 9);
        assert!(!later.is_supported());
        assert_eq!(later.inverse(), &Inverse::Unknown);
        assert_eq!(later.fence(), Fence::Unknown);
        assert_eq!(later.key(), "ah1f-k");

        let bare: UndoToken = decode(json!({"v": 1}));
        assert!(bare.is_supported());
        assert_eq!(bare.key(), "");
        assert_eq!(bare.target(), &TargetRef::default());
        assert_eq!(bare.inverse(), &Inverse::Unknown);
        assert_eq!(bare.fence(), Fence::None);
        assert_eq!(bare.before_image_ref(), None);
        assert_eq!(bare.post_version(), None);
        assert_eq!(bare.valid_until(), None);
        assert_eq!(bare.residue(), &[]);
    }

    #[test]
    fn a_full_token_round_trips_and_writes_no_empty_field() {
        let at: Timestamp = "2026-12-11T10:00:00Z".parse().expect("a time");
        let target = TargetRef::new("bucket/key").expect("a short ref");
        let token = UndoToken::new("ah1f-k", target.clone(), Inverse::Restore)
            .with_before_image_ref(BeforeImageRef::Capture)
            .with_post_version("v1")
            .with_valid_until(at)
            .with_fence(Fence::VersionCas)
            .with_residue(Residue::Observation {
                code: "read".to_owned(),
            });
        round_trip(&token);
        assert_eq!(token.version(), UNDO_TOKEN_VERSION);
        assert_eq!(token.target(), &target);
        assert_eq!(token.post_version(), Some("v1"));

        let bare = UndoToken::new("ah1f-k", TargetRef::default(), Inverse::Discard);
        assert_eq!(
            serde_json::to_value(&bare).expect("encodes"),
            json!({"v": 1, "key": "ah1f-k", "target": "", "inverse": {"kind": "discard"}, "fence": "none"})
        );
    }

    /// `with_valid_until` only lowers the bound (#3033).
    #[test]
    fn the_valid_until_only_goes_down() {
        let early: Timestamp = "2026-12-11T10:00:00Z".parse().expect("a time");
        let late = early.checked_add(1.hour()).expect("in range");
        let token = UndoToken::new("k", TargetRef::default(), Inverse::Discard);
        assert_eq!(
            token.clone().with_valid_until(late).valid_until(),
            Some(late)
        );
        assert_eq!(
            token
                .clone()
                .with_valid_until(early)
                .with_valid_until(late)
                .valid_until(),
            Some(early)
        );
        assert_eq!(
            token
                .with_valid_until(late)
                .with_valid_until(early)
                .valid_until(),
            Some(early)
        );
    }

    #[test]
    fn a_target_ref_keeps_to_its_bound() {
        let at_bound = "x".repeat(MAX_TARGET_REF_BYTES);
        assert!(TargetRef::new(at_bound.clone()).expect("fits").is_valid());
        let over = format!("{at_bound}y");
        assert_eq!(
            TargetRef::new(over.clone()),
            Err(TargetTooLong {
                len: MAX_TARGET_REF_BYTES + 1
            })
        );
        let decoded: TargetRef = decode(json!(over));
        assert!(!decoded.is_valid());
        assert_eq!(decoded.as_str().len(), MAX_TARGET_REF_BYTES + 1);
    }

    #[test]
    fn a_capture_round_trips_with_its_parts() {
        let target = TargetRef::new("t").expect("a short ref");
        let bare = Classified::new(Reversibility::Residue, target.clone());
        assert_eq!(bare.class(), Reversibility::Residue);
        assert_eq!(bare.basis(), &Basis::Declared);
        assert_eq!(bare.precondition(), None);
        assert_eq!(bare.before(), None);
        assert_eq!(bare.fence(), Fence::None);
        assert_eq!(bare.target(), &target);
        assert_eq!(
            serde_json::to_value(&bare).expect("encodes"),
            json!({"class": "residue", "basis": {"kind": "declared"}, "fence": "none", "target": "t"})
        );
        let full = bare
            .with_precondition(Precondition::IfMatch {
                version: "v0".to_owned(),
            })
            .with_before(BeforeImage::inline(json!("old")))
            .with_fence(Fence::VersionCas);
        round_trip(&full);
        let later: Classified = decode(json!({
            "class": "clean",
            "basis": {"kind": "attested"},
            "precondition": {"kind": "if_newer"},
            "before": {"kind": "blob"},
            "fence": "quorum",
            "target": "t",
            "lease": 1,
        }));
        assert_eq!(later.basis(), &Basis::Unknown);
        assert_eq!(later.precondition(), Some(&Precondition::Unknown));
        assert_eq!(later.before(), Some(&BeforeImage::Unknown));
        assert_eq!(later.fence(), Fence::Unknown);
    }

    #[test]
    fn an_executed_result_carries_its_parts() {
        let token = UndoToken::new("k", TargetRef::default(), Inverse::Discard);
        let executed = Executed::new(json!(1))
            .with_undo(token.clone())
            .with_precondition_echo(Precondition::IfAbsent {
                name: "n".to_owned(),
            })
            .with_residue(Residue::Capture {
                code: "copy".to_owned(),
            });
        assert_eq!(executed.output, json!(1));
        assert_eq!(executed.undo.as_deref(), Some(&token));
        assert!(executed.precondition_echo.is_some());
        assert_eq!(executed.residue.len(), 1);
        assert_eq!(executed.irreversible, Vec::new());
    }

    /// Old JSON decodes, and a call or an outcome with no phase 3 field
    /// writes the bytes of an older release.
    #[test]
    fn old_json_decodes_and_keeps_its_bytes() {
        let outcome: ToolOutcome = decode(json!({"content": "ok", "is_error": false}));
        assert_eq!(outcome.undo, None);
        assert_eq!(
            serde_json::to_value(ToolOutcome::ok("ok")).expect("encodes"),
            json!({"content": "ok", "is_error": false})
        );
        let request: ToolCallRequest = decode(json!({
            "run_id": "r",
            "step": 0,
            "call": {"id": "c", "name": "t", "arguments": {}},
        }));
        assert_eq!(
            (request.precondition.as_ref(), request.undo_intent),
            (None, None)
        );
        let wire = serde_json::to_value(&request).expect("encodes");
        assert!(wire.get("precondition").is_none() && wire.get("undo_intent").is_none());

        let mut outcome = ToolOutcome::ok("ok");
        outcome.undo = Some(Box::new(UndoToken::new(
            "k",
            TargetRef::default(),
            Inverse::Discard,
        )));
        round_trip(&outcome);
    }
}
