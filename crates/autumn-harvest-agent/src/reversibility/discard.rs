//! The undo window and the remote copies of a before-image (issues #3033
//! and #3047).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. A `Remote` before-image is a copy of payload data in a
//! third-party system. Harvest erasure does not reach it, so the harness
//! bounds its life and deletes it:
//!
//! - The undo window W counts from the call. The capture gives the tool
//!   `ctx.undo_deadline`, and refuses a copy that expires later. The
//!   effect clamps the bound of a token to W, and drops a token whose copy
//!   outlives it.
//! - A tool that may keep a copy declares
//!   [`Tool::discards_before_image`](crate::tool::Tool::discards_before_image).
//!   A copy of any other tool caps the class at `Residue`.
//! - The harness asks the tool to delete a copy at three points. A
//!   compensation settles the token, an erasure reaches the source run, or
//!   the harness refuses or drops the capture or the token of the copy.
//!
//! Every value here is read in an activity, never in workflow code. So a
//! run that does not opt in records the same bytes.

#[cfg(any(feature = "postgres", test))]
use std::collections::HashSet;
use std::time::Duration;

use autumn_harvest::ActivityExecId;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::jiff::Timestamp;
use serde::Deserialize;
use serde_json::Value;

use super::capture::{CaptureRequest, Captured};
use super::kernel::{remote_expiry_kept, undo_valid_until};
#[cfg(any(feature = "postgres", test))]
use super::source::holds_tombstone;
use super::undo::{BeforeImage, BeforeImageRef, RemoteCopy, UndoToken};
use crate::types::{ToolCallRequest, ToolOutcome};

/// The default undo window: 24 hours (#3033).
pub const DEFAULT_UNDO_WINDOW: Duration = Duration::from_hours(24);

/// The longest undo window: 720 hours, or 30 days (#3033). It bounds the
/// life of a remote copy that an erasure could not delete.
pub const MAX_UNDO_WINDOW: Duration = Duration::from_hours(720);

/// The longest time that one delete of a remote copy may take (issue
/// #3047).
pub const DISCARD_TIMEOUT: Duration = Duration::from_secs(30);

/// The name of the capture activity in a history.
const CAPTURE: &str = "agent_tool_capture";

/// The name of the guarded-write activity in a history.
const EFFECT: &str = "agent_tool_effect";

/// The name of the reconcile activity in a history.
const RECONCILE: &str = "agent_tool_reconcile";

/// The window `window` in whole milliseconds, saturated.
fn window_ms(window: Duration) -> i64 {
    i64::try_from(window.as_millis()).unwrap_or(i64::MAX)
}

/// The instant `at` in milliseconds, rounded up. A copy that expires
/// inside a millisecond then never reads as earlier than it is.
fn ceil_ms(at: Timestamp) -> i64 {
    let floor = at.as_millisecond();
    if at.subsec_nanosecond() % 1_000_000 == 0 {
        floor
    } else {
        floor.saturating_add(1)
    }
}

/// The instant of `ms` milliseconds, clamped to the range of a timestamp.
fn from_ms(ms: i64) -> Timestamp {
    Timestamp::from_millisecond(ms).unwrap_or(if ms < 0 {
        Timestamp::MIN
    } else {
        Timestamp::MAX
    })
}

/// The latest bound of a token or a copy for a call at `now`, under the
/// window `window` (#3033). A window of zero gives `None`: no token and no
/// copy.
#[must_use]
pub fn undo_deadline(now: Timestamp, window: Duration) -> Option<Timestamp> {
    undo_valid_until(None, now.as_millisecond(), window_ms(window)).map(from_ms)
}

/// Whether the capture keeps `copy` under the deadline `deadline` of its
/// call (issue #3047).
///
/// A copy with no expiry, a copy past the deadline, and any copy with no
/// deadline are late. The capture refuses a late copy.
#[must_use]
pub fn copy_in_time(copy: &RemoteCopy, deadline: Option<Timestamp>) -> bool {
    deadline.is_some_and(|deadline| {
        remote_expiry_kept(copy.expires_at.map(ceil_ms), deadline.as_millisecond())
    })
}

/// Why the harness dropped the token of a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dropped {
    /// The window is zero, so the worker keeps no token.
    NoWindow,
    /// The remote copy of the token outlives the token. That is a
    /// violation.
    LateCopy,
}

/// The token `token` of a call at `now` under the window `window` (issues
/// #3033 and #3047).
///
/// The bound becomes the lower of the tool bound and `now + window`. A
/// token whose `Remote` copy expires later than that bound, or has no
/// expiry, is dropped.
///
/// # Errors
///
/// Returns why the token is dropped.
pub fn clamp_token(
    token: UndoToken,
    now: Timestamp,
    window: Duration,
) -> Result<UndoToken, Dropped> {
    let tool = token.valid_until().map(Timestamp::as_millisecond);
    let Some(bound) = undo_valid_until(tool, now.as_millisecond(), window_ms(window)) else {
        return Err(Dropped::NoWindow);
    };
    if let Some(copy) = token
        .before_image_ref()
        .and_then(BeforeImageRef::remote_copy)
        && !remote_expiry_kept(copy.expires_at.map(ceil_ms), bound)
    {
        return Err(Dropped::LateCopy);
    }
    Ok(token.with_valid_until(from_ms(bound)))
}

/// The remote copy that `token` names, if any.
#[must_use]
pub fn token_copy(token: &UndoToken) -> Option<RemoteCopy> {
    token
        .before_image_ref()
        .and_then(BeforeImageRef::remote_copy)
}

/// The input of a recorded reconcile, as far as the scan needs it.
#[derive(Deserialize)]
struct ReconcileCall {
    call: ToolCallRequest,
}

/// The completed output of the activity `activity_id`, from `events`.
fn output_of(events: &[WorkflowEvent], activity_id: ActivityExecId) -> Option<&Value> {
    events.iter().find_map(|event| match event {
        WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output,
        } if *id == activity_id => Some(output),
        _ => None,
    })
}

/// Add `copy` to `copies`, once for each locator (issue #3047).
///
/// A locator names one copy. The capture and the token can record it with
/// two expiries, so the later one stays. A copy with no expiry is the
/// latest. The delete then never skips a copy that is still there.
fn merge(copies: &mut Vec<RemoteCopy>, copy: RemoteCopy) {
    let Some(known) = copies
        .iter_mut()
        .find(|known| known.locator == copy.locator)
    else {
        copies.push(copy);
        return;
    };
    known.expires_at = match (known.expires_at, copy.expires_at) {
        (Some(left), Some(right)) => Some(left.max(right)),
        _ => None,
    };
}

/// The remote copy that one recorded activity names, with its call.
fn recorded_copy(
    events: &[WorkflowEvent],
    at: usize,
) -> Result<Option<(ToolCallRequest, RemoteCopy)>, String> {
    let WorkflowEvent::ActivityScheduled {
        activity_id,
        name,
        input,
        ..
    } = &events[at]
    else {
        return Ok(None);
    };
    if !matches!(name.as_str(), CAPTURE | EFFECT | RECONCILE) {
        return Ok(None);
    }
    let later = &events[at..];
    let Some(output) = output_of(later, *activity_id) else {
        return Ok(None);
    };
    let unreadable = |what: &str| format!("a recorded {name} {what} does not decode");
    let call = match name.as_str() {
        CAPTURE => {
            CaptureRequest::deserialize(input)
                .map_err(|_| unreadable("input"))?
                .call
        }
        EFFECT => ToolCallRequest::deserialize(input).map_err(|_| unreadable("input"))?,
        _ => {
            ReconcileCall::deserialize(input)
                .map_err(|_| unreadable("input"))?
                .call
        }
    };
    let copy = if name == CAPTURE {
        match Captured::deserialize(output).map_err(|_| unreadable("output"))? {
            Captured::Classified { classified } => {
                classified.before().and_then(BeforeImage::remote_copy)
            }
            Captured::Refused { .. } | Captured::Unknown => None,
        }
    } else {
        ToolOutcome::deserialize(output)
            .map_err(|_| unreadable("output"))?
            .undo
            .as_deref()
            .and_then(token_copy)
    };
    Ok(copy.map(|copy| (call, copy)))
}

/// Each remote copy that the decoded history `events` names, with the call
/// that made it (issue #3047). It also gives a text for each recorded
/// activity that the scan cannot read.
///
/// The scan reads the captures, the guarded writes and the reconciles. It
/// groups the copies by call: its run id, step and call id. A copy that two
/// activities of one call name counts once, with its latest expiry. An event
/// that an erasure already tombstoned names no copy that the scan can read,
/// so the scan skips it.
///
/// A recorded input or output that does not decode, such as a payload under
/// another codec, gives a text. The scan goes on, so one unreadable
/// activity never hides the copies of the others.
#[cfg(any(feature = "postgres", test))]
pub fn recorded_copies(
    events: &[WorkflowEvent],
) -> (Vec<(ToolCallRequest, RemoteCopy)>, Vec<String>) {
    let erased: HashSet<ActivityExecId> = events
        .iter()
        .filter(|event| holds_tombstone(event))
        .filter_map(|event| match event {
            WorkflowEvent::ActivityScheduled { activity_id, .. }
            | WorkflowEvent::ActivityCompleted { activity_id, .. } => Some(*activity_id),
            _ => None,
        })
        .collect();
    let mut tools: Vec<(ToolCallRequest, Vec<RemoteCopy>)> = Vec::new();
    let mut unreadable = Vec::new();
    for at in 0..events.len() {
        if let WorkflowEvent::ActivityScheduled { activity_id, .. } = &events[at]
            && erased.contains(activity_id)
        {
            continue;
        }
        let (call, copy) = match recorded_copy(events, at) {
            Ok(Some(found)) => found,
            Ok(None) => continue,
            Err(why) => {
                unreadable.push(why);
                continue;
            }
        };
        // Each call keeps its own request, so each copy is deleted under
        // the principal and the context of the call that made it.
        match tools.iter_mut().find(|(known, _)| {
            known.run_id == call.run_id && known.step == call.step && known.call.id == call.call.id
        }) {
            Some((_, copies)) => merge(copies, copy),
            None => tools.push((call, vec![copy])),
        }
    }
    let copies = tools
        .into_iter()
        .flat_map(|(call, copies)| copies.into_iter().map(move |copy| (call.clone(), copy)))
        .collect();
    (copies, unreadable)
}

/// The remote copies of the one call `forward`, from `events`: the copy of
/// its capture and the copy of its token (issue #3047).
///
/// A copy that does not decode is skipped. The token of the call already
/// decoded, so its own copy is always there.
#[must_use]
pub fn call_copies(
    events: &[WorkflowEvent],
    forward: &ToolCallRequest,
    token: &UndoToken,
) -> Vec<RemoteCopy> {
    let mut copies: Vec<RemoteCopy> = Vec::new();
    for at in 0..events.len() {
        let Ok(Some((call, copy))) = recorded_copy(events, at) else {
            continue;
        };
        let same = call.run_id == forward.run_id
            && call.step == forward.step
            && call.call.id == forward.call.id;
        if same {
            merge(&mut copies, copy);
        }
    }
    if let Some(copy) = token_copy(token) {
        merge(&mut copies, copy);
    }
    copies
}
