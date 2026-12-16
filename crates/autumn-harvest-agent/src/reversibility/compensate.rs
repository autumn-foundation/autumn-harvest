//! The compensation of one undo token (issue #3038).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. One `agent_tool_compensate` activity runs the inverse of one
//! recorded call at most once:
//!
//! - The harness checks the token against the recorded forward call
//!   first. It recomputes the forward key, and it refuses a tool whose
//!   effect is wider than the effect of the forward call.
//! - The inverse runs under the recorded principal of the forward call,
//!   never under a principal of the input.
//! - [`may_compensate`](super::kernel::may_compensate) is the re-run guard.
//!   A re-dispatch of an inverse that is not idempotent gives `InDoubt`
//!   and runs nothing.
//! - [`after_failure`](super::kernel::after_failure) maps a failed inverse.
//!   Only a transient failure of an idempotent inverse retries.
//! - The result is a status with a fixed code, never tool text. So no
//!   payload copy lands outside the erased source run.
//!
//! The input holds refs only. The source reader of issue #3046 finds the
//! forward call from them.

use serde::{Deserialize, Serialize};

use super::kernel::{self, Compensation};
use super::undo::{CompensationStatus, RemoteCopy, UndoToken};
use super::undo_signal::CallRef;
use crate::model::BoxFuture;
use crate::types::ToolCallRequest;

/// The failure type of a compensate whose idempotent inverse failed for a
/// transient cause. The retry policy of the activity runs it again.
pub const COMPENSATE_FAILED_TYPE: &str = "CompensateFailed";

/// The most attempts of one compensate. Only an idempotent inverse uses
/// more than one.
pub const COMPENSATE_ATTEMPTS: u32 = 3;

/// The code of a compensate with no source reader installed (issue
/// #3034). The token stays open.
pub const UNDO_SOURCE_MISSING: &str = "undo_source_missing";

/// The code of a source that the reader could not read or decode (issue
/// #3034). The token stays open.
pub const SOURCE_UNREADABLE: &str = "source_unreadable";

/// The code of a token whose key is not the forward key of its recorded
/// call.
pub const KEY_MISMATCH: &str = "key_mismatch";

/// The code of a token whose target breaks its cap.
pub const TARGET_INVALID: &str = "target_invalid";

/// The code of a forward call that did not opt in, so it holds no bound.
pub const NOT_OPTED_IN: &str = "not_opted_in";

/// The code of a tool that is not in the mandate of the forward call, or
/// that this worker does not know.
pub const TOOL_MISSING: &str = "tool_missing";

/// The code of a tool whose effect is wider than the recorded effect of
/// the forward call.
pub const EFFECT_WIDER: &str = "effect_wider";

/// The code of a tool whose labels grew after the forward call.
pub const LABELS_CHANGED: &str = "labels_changed";

/// The code of a refusal that the tool returned. The harness keeps no
/// code of the tool, because a code is tool text.
pub const TOOL_REFUSED: &str = "tool_refused";

/// The code of an undo whose entry changed after its forward call (issue
/// #3062).
///
/// The token, the live manifest entry or the tool differs from the entry
/// that the forward recorded. So the inverse is not the one that the
/// decision saw.
pub const ENTRY_DIGEST_CHANGED: &str = "entry_digest_changed";

/// The code of an undo of an imported pair whose pins could not be checked
/// again after a `tools/list_changed` (issue #3062). The token stays open.
pub const ENTRY_UNCHECKED: &str = "entry_unchecked";

/// The codes of a refusal that leaves its token open. The harness could not
/// read the source, the root of the tree still runs, or the admission could
/// not return the pass (issue #3048). Or the request named a child run as
/// its root (issue #3049). Or the pins of an imported pair could not be
/// checked again (issue #3062). So the inverse never ran.
const OPEN_CODES: [&str; 6] = [
    UNDO_SOURCE_MISSING,
    SOURCE_UNREADABLE,
    super::compensation::ROOT_RUNNING,
    super::compensation::ADMISSION_TOO_LARGE,
    super::compensation::NOT_ROOT,
    ENTRY_UNCHECKED,
];

/// The longest JSON of a [`Compensated`] that the harness returns, in
/// bytes. The outcome envelope of a tool call is 64 bytes, and the result
/// cap of a harness is at least that.
pub const MAX_COMPENSATED_BYTES: u64 = 64;

/// The input of one `agent_tool_compensate` activity (issue #3038).
///
/// It holds refs only: the root of the run tree and the call. A live undo
/// passes the root as `call.exec`. The principal and the effect bound come
/// from the recorded forward call, never from the input. An unknown field
/// fails the decode, so a worker that does not know a later field runs
/// nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct CompensateRequest {
    /// The execution id of the root of the run tree.
    pub root: String,
    /// The call to compensate.
    pub call: CallRef,
    /// How the caller can wait for the user to connect an account (issue
    /// #3050). `None` means that the caller cannot wait. An unattended
    /// request writes no field, so its bytes do not change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub park: Option<UndoPark>,
    /// The caller runs a readback when the status asks for one (issue
    /// #3042). Only the first compensate of a token sets it, in a live
    /// undo and in the post-terminal run. The readback itself does not. The harness
    /// then keeps the remote copies of an unfenced `NotLanded`, so the
    /// readback can still restore a late landing. A request without it
    /// writes no field, so its bytes do not change.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub readback_follows: bool,
}

impl CompensateRequest {
    /// The compensation of `call` in the tree of `root`.
    #[must_use]
    pub fn new(root: impl Into<String>, call: CallRef) -> Self {
        Self {
            root: root.into(),
            call,
            park: None,
            readback_follows: false,
        }
    }

    /// The same request, marked when the caller runs a readback for a
    /// status that asks for one (issue #3042).
    #[must_use]
    pub const fn with_readback_follows(mut self, readback_follows: bool) -> Self {
        self.readback_follows = readback_follows;
        self
    }

    /// The same request, with the connect wait `park` of the caller (issue
    /// #3050).
    #[must_use]
    pub const fn with_park(mut self, park: Option<UndoPark>) -> Self {
        self.park = park;
        self
    }
}

/// How a compensation may wait for the user to connect an account (issue
/// #3050).
///
/// The caller sets it only when a person can answer: a live run that can
/// wait, or a post-terminal undo that a person asked for. The harness then
/// sends one notice to the end user of the recorded forward call, never to
/// a principal of the input. The caller waits on
/// [`undo_authorization_name`](super::undo_authorization_name) of the call
/// and of `waits`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct UndoPark {
    /// The earlier connect waits of this compensation. The inverse reads
    /// it as [`ToolContext::authorization_waits`](crate::ToolContext).
    pub waits: u32,
    /// How long the caller waits for the answer, in seconds. The notice
    /// states the deadline from it.
    pub timeout_secs: u64,
}

impl UndoPark {
    /// A wait after `waits` earlier waits, of `timeout_secs` seconds.
    #[must_use]
    pub const fn new(waits: u32, timeout_secs: u64) -> Self {
        Self {
            waits,
            timeout_secs,
        }
    }
}

/// The result of one `agent_tool_compensate` activity (issue #3038).
///
/// It holds a status and a fixed code, never tool text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Compensated {
    /// The status of the compensation.
    pub status: CompensationStatus,
    /// Whether the harness sent the connect notice of a `NeedsAuthorization`
    /// (issue #3050). The caller then waits for the answer. A result that
    /// is not parked writes no field, so its bytes do not change.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub parked: bool,
    /// Whether the harness kept the remote copies for a readback (issue
    /// #3042). It holds only when the request set `readback_follows` and
    /// the status is an unfenced `NotLanded`. The caller then reads the
    /// target again before it settles the token. A result without it
    /// writes no field, so its bytes do not change.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub readback: bool,
}

impl Compensated {
    /// A result with `status`.
    #[must_use]
    pub const fn new(status: CompensationStatus) -> Self {
        Self {
            status,
            parked: false,
            readback: false,
        }
    }

    /// A `NeedsAuthorization` whose connect notice went to the end user of
    /// the forward call (issue #3050). The caller waits for the answer.
    #[must_use]
    pub const fn parked() -> Self {
        Self {
            status: CompensationStatus::NeedsAuthorization,
            parked: true,
            readback: false,
        }
    }

    /// A refusal with the fixed `code`.
    #[must_use]
    pub fn refused(code: &str) -> Self {
        Self::new(CompensationStatus::refused(code))
    }
}

impl CompensationStatus {
    /// A refusal with the fixed `code` (issue #3038).
    #[must_use]
    pub fn refused(code: &str) -> Self {
        Self::Refused {
            code: code.to_owned(),
        }
    }

    /// The status as the kernel reads it (issue #3038).
    ///
    /// A refusal that leaves its token open reads
    /// [`Compensation::RefusedOpen`]. These are [`UNDO_SOURCE_MISSING`],
    /// [`SOURCE_UNREADABLE`], [`ENTRY_UNCHECKED`] and the codes of an
    /// admission that cannot run. Each other refusal reads
    /// [`Compensation::Refused`].
    #[must_use]
    pub fn kernel(&self) -> Compensation {
        match self {
            Self::Restored => Compensation::Restored,
            Self::AlreadyRestored => Compensation::AlreadyRestored,
            Self::Fenced => Compensation::Fenced,
            Self::NotLanded => Compensation::NotLanded,
            Self::Expired => Compensation::Expired,
            Self::Conflict => Compensation::Conflict,
            Self::Erased => Compensation::Erased,
            Self::NeedsAuthorization => Compensation::NeedsAuthorization,
            Self::Refused { code } if OPEN_CODES.contains(&code.as_str()) => {
                Compensation::RefusedOpen
            }
            Self::Refused { .. } => Compensation::Refused,
            Self::Unsupported => Compensation::Unsupported,
            Self::InDoubt => Compensation::InDoubt,
            Self::Unknown => Compensation::Unknown,
        }
    }

    /// Whether the status settles its token, so no compensate of the token
    /// runs again (V20, issue #3038).
    #[must_use]
    pub fn settles(&self) -> bool {
        kernel::settles(self.kernel())
    }
}

/// The finder of the recorded forward call of a [`CompensateRequest`]
/// (issue #3038).
///
/// The sealed `UndoSource` of issue #3046 implements it over the Postgres
/// and SQLite readers. No code outside the crate implements it, so no app
/// can hand the harness a made-up principal or a token from before an
/// erasure.
pub trait FindForward: Send + Sync + std::fmt::Debug {
    /// The sealed reader under the finder, if it has one (issue #3048).
    /// The admission of a post-terminal undo reads the root and the
    /// earlier runs of the tree through it. A finder with no reader admits
    /// nothing.
    fn source(&self) -> Option<&dyn super::source::UndoSource> {
        None
    }

    /// The recorded forward call of `request`. A source that gives no such
    /// call returns its status instead, such as `Erased` or a refusal with
    /// a fixed code.
    fn find<'a>(
        &'a self,
        request: &'a CompensateRequest,
    ) -> BoxFuture<'a, Result<Forward, CompensationStatus>>;
}

/// The recorded forward call of a compensation, as the source reader found
/// it (issues #3038 and #3047).
#[derive(Debug, Clone)]
pub struct Forward {
    /// The recorded request of the forward call.
    pub request: ToolCallRequest,
    /// The token of its recorded outcome.
    pub token: UndoToken,
    /// The remote copies of its before-image: the copy of its capture and
    /// the copy of its token. A compensation that settles the token deletes
    /// them.
    pub copies: Vec<RemoteCopy>,
}

#[cfg(test)]
impl Forward {
    /// The call `request` with `token` and no remote copy.
    #[must_use]
    pub const fn new(request: ToolCallRequest, token: UndoToken) -> Self {
        Self {
            request,
            token,
            copies: Vec::new(),
        }
    }
}

/// The status that the harness records for a status that the tool
/// returned.
///
/// A refusal keeps no code of the tool, because a code is tool text. An
/// unknown status reads as `InDoubt`, because the inverse may have landed.
pub fn from_tool(status: CompensationStatus) -> CompensationStatus {
    match status {
        CompensationStatus::Refused { .. } => CompensationStatus::refused(TOOL_REFUSED),
        CompensationStatus::Unknown => CompensationStatus::InDoubt,
        known => known,
    }
}
