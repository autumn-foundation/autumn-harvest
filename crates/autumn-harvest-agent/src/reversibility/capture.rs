//! The capture of a call before it runs (issue #3036).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! capture point. A tool with `captures()` gets one `agent_tool_capture`
//! activity after the approval gate and before the dispatch. The activity
//! runs `classify` and records its [`Classified`] in
//! `ActivityCompleted.output`.
//!
//! - The record comes before the call. So a crash after `execute` keeps the
//!   before-image, and a re-run never reads the state after the write (O10).
//! - A capture that fails, that the harness refuses or that does not fit
//!   [`capture_limit`] runs nothing. The call ends as `NoEffect`, and the
//!   model reads [`refusal_text`].
//! - A workspace tool gets no capture. The request carries its before-image,
//!   the pre-call head.
//! - Only a run that passed the `agent_reversibility_compensation` patch
//!   schedules the activity. So a run with no opt-in records the same bytes.
//!
//! The before-image is payload data. It sits only in the erased `output`
//! field, and the input repeats the call in the erased `input` field.

use serde::{Deserialize, Serialize};

use super::class::Reversibility;
use super::mode::contained_panic;
use super::undo::{BeforeImage, Classified, Fence, Precondition};
use crate::types::ToolCallRequest;

/// The most bytes of the JSON of one recorded capture: 128 KiB.
///
/// It sits below the default offload threshold of 256 KiB
/// (`DEFAULT_PAYLOAD_OFFLOAD_THRESHOLD`). The codec encodes before the
/// offload, and its base64 grows a payload by a third. So an encrypted
/// capture still stays inline, where erasure reaches it.
pub const MAX_CAPTURE_BYTES: u64 = 128 * 1024;

/// The bytes of the result cap that the JSON of a capture leaves free for
/// the activity envelope.
const CAPTURE_ENVELOPE_BYTES: u64 = 64;

/// The code of a capture whose `classify` failed, or whose activity
/// failed.
pub const CAPTURE_FAILED: &str = "capture_failed";

/// The code of a capture over [`capture_limit`].
pub const CAPTURE_TOO_LARGE: &str = "capture_too_large";

/// The code of a capture that breaks a rule of the shapes.
///
/// Such a capture has an unknown class, precondition, before-image or
/// fence. Or it has a target over its cap, or a `Remote` before-image with
/// no expiry.
pub const CAPTURE_INVALID: &str = "capture_invalid";

/// The code of a capture whose `Remote` before-image expires later than
/// the undo deadline of the call (issue #3047).
///
/// The harness deletes such a copy at once. A copy past the deadline would
/// outlive each token that could use it, and erasure does not reach it.
pub const CAPTURE_LATE_EXPIRY: &str = "capture_late_expiry";

/// The code of a capture that a harness check refused before `classify`
/// ran.
///
/// The check is the mandate, an unknown tool, a second check, or a tool
/// that does not capture.
pub const CAPTURE_REFUSED: &str = "capture_refused";

/// The input of one `agent_tool_capture` activity (issue #3036).
///
/// It is one argument, because a worker ignores an extra positional
/// argument without an error. An unknown field fails the decode, so a
/// worker that does not know a later field refuses the capture, and the
/// call runs nothing.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct CaptureRequest {
    /// The tool-call request of the call, after the approval gate. The
    /// activity repeats the harness checks on it.
    pub call: ToolCallRequest,
}

impl CaptureRequest {
    /// The capture of `call`.
    #[must_use]
    pub const fn new(call: ToolCallRequest) -> Self {
        Self { call }
    }
}

/// The result of one `agent_tool_capture` activity (issue #3036).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
// `Classified` is inline for harvest-verify. See the variant.
#[allow(clippy::large_enum_variant)]
pub enum Captured {
    /// The capture passed its checks and fits [`capture_limit`].
    Classified {
        /// The class of the call at execution time, with its before-image.
        ///
        /// The value is not boxed. A box deref is a raw pointer in MIR, and
        /// harvest-verify cannot prove the workflow that reads it.
        classified: Classified,
    },
    /// The harness refused the capture, so the call runs nothing.
    Refused {
        /// A fixed code, such as [`CAPTURE_FAILED`]. It is never tool text.
        code: String,
    },
    /// A result of a newer binary. The workflow fails its task on it (hub
    /// M7).
    #[serde(other)]
    Unknown,
}

impl Captured {
    /// A refusal with the fixed `code`.
    #[must_use]
    pub fn refused(code: &str) -> Self {
        Self::Refused {
            code: code.to_owned(),
        }
    }

    /// An accepted capture of `classified`.
    #[must_use]
    pub const fn classified(classified: Classified) -> Self {
        Self::Classified { classified }
    }
}

/// The most bytes of the JSON of one capture under the result cap `cap`.
///
/// It is the lower of [`MAX_CAPTURE_BYTES`] and the cap less a small
/// envelope. A cap of zero is no cap, as in the engine, so the limit is
/// then [`MAX_CAPTURE_BYTES`]. The limit counts encoded bytes, so escaped
/// text counts at its escaped length.
#[must_use]
pub fn capture_limit(cap: u64) -> u64 {
    if cap == 0 {
        return MAX_CAPTURE_BYTES;
    }
    MAX_CAPTURE_BYTES.min(cap.saturating_sub(CAPTURE_ENVELOPE_BYTES))
}

/// Check the shapes of a capture that a tool returned.
///
/// A value of a newer binary is invalid, because the harness cannot apply
/// it. A `Remote` before-image needs an expiry, because erasure does not
/// reach the remote copy (section 5.4, #3033).
///
/// # Errors
///
/// Returns [`CAPTURE_INVALID`] for a capture that breaks a rule.
pub const fn check(classified: &Classified) -> Result<(), &'static str> {
    let class_known = !matches!(classified.class(), Reversibility::Unknown);
    let precondition_known = !matches!(classified.precondition(), Some(Precondition::Unknown));
    let before_known = match classified.before() {
        None | Some(BeforeImage::Inline { .. }) => true,
        Some(BeforeImage::Remote { expires_at, .. }) => expires_at.is_some(),
        Some(BeforeImage::Unknown) => false,
    };
    let fence_known = !matches!(classified.fence(), Fence::Unknown);
    let valid = class_known
        && precondition_known
        && before_known
        && fence_known
        && classified.target().is_valid();
    if valid { Ok(()) } else { Err(CAPTURE_INVALID) }
}

/// The text that the model reads for a call whose capture was refused.
#[must_use]
pub fn refusal_text(code: &str) -> String {
    format!(
        "the harness could not record the state of the target before this call, so the call did not run ({code})"
    )
}

/// Read the recorded result of one capture in workflow code.
///
/// # Errors
///
/// Returns the fixed code of a refusal.
///
/// # Panics
///
/// Panics on [`Captured::Unknown`]. The engine contains the panic and
/// dispatches the task again, so a newer worker can run it (hub M7).
pub fn read(captured: Captured) -> Result<Classified, String> {
    match captured {
        Captured::Classified { classified } => Ok(classified),
        Captured::Refused { code } => Err(code),
        Captured::Unknown => contained_panic(
            "history recorded a capture result that this binary does not know; a newer worker must run it",
        ),
    }
}

#[cfg(test)]
mod tests {
    use autumn_harvest::builder::DEFAULT_PAYLOAD_OFFLOAD_THRESHOLD;
    use autumn_harvest::jiff::Timestamp;
    use serde_json::json;

    use super::*;
    use crate::reversibility::undo::TargetRef;

    fn target() -> TargetRef {
        TargetRef::new("counter:1").expect("a short target")
    }

    #[test]
    fn the_limit_is_the_lower_of_the_fixed_cap_and_the_result_cap() {
        assert_eq!(capture_limit(0), MAX_CAPTURE_BYTES);
        assert_eq!(capture_limit(4096), 4096 - CAPTURE_ENVELOPE_BYTES);
        assert_eq!(capture_limit(2 * 1024 * 1024), MAX_CAPTURE_BYTES);
        assert_eq!(capture_limit(10), 0, "a tiny cap admits no capture");
        // The base64 of an encrypted capture still stays inline.
        const {
            assert!(MAX_CAPTURE_BYTES * 4 / 3 < DEFAULT_PAYLOAD_OFFLOAD_THRESHOLD);
        }
    }

    #[test]
    fn a_capture_with_known_shapes_passes() {
        let plain = Classified::new(Reversibility::Clean, target());
        assert_eq!(check(&plain), Ok(()));
        let full = plain
            .clone()
            .with_precondition(Precondition::IfMatch {
                version: "v0".to_owned(),
            })
            .with_before(BeforeImage::inline(json!({"n": 0})))
            .with_fence(Fence::VersionCas);
        assert_eq!(check(&full), Ok(()));
        let remote = plain.with_before(BeforeImage::remote("blob:1", Timestamp::UNIX_EPOCH));
        assert_eq!(check(&remote), Ok(()));
    }

    #[test]
    fn a_capture_with_an_unknown_value_is_invalid() {
        let plain = || Classified::new(Reversibility::Clean, target());
        let cases = [
            Classified::new(Reversibility::Unknown, target()),
            plain().with_precondition(Precondition::Unknown),
            plain().with_before(BeforeImage::Unknown),
            plain().with_fence(Fence::Unknown),
        ];
        for case in cases {
            assert_eq!(check(&case), Err(CAPTURE_INVALID), "{case:?}");
        }
    }

    #[test]
    fn a_remote_image_with_no_expiry_or_a_long_target_is_invalid() {
        let decoded: Classified = serde_json::from_value(json!({
            "class": "clean",
            "basis": {"kind": "declared"},
            "before": {"kind": "remote", "locator": "blob:1"},
        }))
        .expect("a missing expiry decodes");
        assert_eq!(check(&decoded), Err(CAPTURE_INVALID));
        let long: Classified = serde_json::from_value(json!({
            "class": "clean",
            "basis": {"kind": "declared"},
            "target": "t".repeat(513),
        }))
        .expect("a long target decodes");
        assert_eq!(check(&long), Err(CAPTURE_INVALID));
    }

    #[test]
    fn a_capture_result_keeps_its_kind_on_the_wire() {
        let refused = Captured::refused(CAPTURE_FAILED);
        let wire = serde_json::to_value(&refused).expect("it encodes");
        assert_eq!(wire, json!({"kind": "refused", "code": "capture_failed"}));
        let back: Captured = serde_json::from_value(wire).expect("it decodes");
        assert_eq!(back, refused);
        assert_eq!(read(back), Err(CAPTURE_FAILED.to_owned()));

        let classified = Classified::new(Reversibility::Residue, target())
            .with_before(BeforeImage::inline(json!({"n": 0})));
        let accepted = Captured::classified(classified.clone());
        let wire = serde_json::to_value(&accepted).expect("it encodes");
        assert_eq!(wire["kind"], json!("classified"));
        assert_eq!(wire["classified"]["before"]["value"], json!({"n": 0}));
        let back: Captured = serde_json::from_value(wire).expect("it decodes");
        assert_eq!(read(back), Ok(classified));

        let newer: Captured =
            serde_json::from_value(json!({"kind": "deferred"})).expect("a newer kind decodes");
        assert_eq!(newer, Captured::Unknown);
    }

    #[test]
    fn an_unknown_capture_result_fails_the_task() {
        let caught = std::panic::catch_unwind(|| read(Captured::Unknown));
        assert!(caught.is_err(), "a newer result never reads as a refusal");
    }

    #[test]
    fn the_refusal_text_names_the_code() {
        assert!(refusal_text(CAPTURE_TOO_LARGE).contains("(capture_too_large)"));
    }
}
