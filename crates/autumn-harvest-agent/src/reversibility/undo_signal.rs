//! The names and payloads of the undo signals (issue #3035).
//!
//! Each name sits under a reserved prefix of
//! [`RESERVED_SIGNAL_PREFIXES`](crate::RESERVED_SIGNAL_PREFIXES), so no
//! generic signal ingress delivers it. Section 1.6 of
//! `docs/design/DESIGN-2972.md` holds the namespaces.
//!
//! - A person undoes a call of a live run with [`undo_signal`]. Its payload
//!   is an [`UndoRequest`]. The `undo` answer route delivers it (issue
//!   #3045).
//! - A compensation that needs the user to connect an account waits on
//!   [`undo_authorization_signal`]. Its payload is an
//!   [`AuthorizationAnswer`](crate::AuthorizationAnswer).
//! - The post-terminal route sends [`UNDO_REQUEST_TREE`] to the
//!   compensation run of a tree. Its payload is a [`TreeUndoRequest`]. No
//!   answer route accepts it.
//!
//! Each payload holds refs and an actor only, never tool text.

use serde::{Deserialize, Serialize};

use crate::reserved::{TOOL_UNDO_PREFIX, UNDO_AUTHORIZATION_PREFIX};

/// The prefix of every live undo signal name, with no colon.
///
/// [`undo_signal`] builds each name under it.
pub const SIGNAL_TOOL_UNDO: &str = "tool_undo";

/// The signal that asks the compensation run of a tree to undo calls.
///
/// Only the post-terminal route sends it, through an engine call.
pub const UNDO_REQUEST_TREE: &str = "undo_request:tree";

/// The signal name that undoes one call of a live run.
///
/// `round` and `position` place the call in the run tree, as for an
/// approval. `call_id` names the call. The undo covers the suffix from the
/// newest open step back to this call.
#[must_use]
pub fn undo_signal(round: u32, position: usize, call_id: &str) -> String {
    format!("{TOOL_UNDO_PREFIX}{round}:{position}:{call_id}")
}

/// The place of the call that the undo signal `name` names: its round,
/// position and call id (issue #3043). `None` for any other name.
///
/// It reads what [`undo_signal`] writes. A call id may hold a colon, so it
/// takes the rest of the name.
pub fn undo_place(name: &str) -> Option<(u32, usize, String)> {
    let rest = name.strip_prefix(TOOL_UNDO_PREFIX)?;
    let mut parts = rest.splitn(3, ':');
    let round = parts.next()?.parse().ok()?;
    let position = parts.next()?.parse().ok()?;
    let call_id = parts.next()?;
    Some((round, position, call_id.to_owned()))
}

/// The signal name that answers wait `wait` of the compensation of
/// `call_ref`.
///
/// The harness passes the ref of [`undo_authorization_name`]. The name
/// holds refs only, never a requester or tool text.
#[must_use]
pub fn undo_authorization_signal(call_ref: &str, wait: u32) -> String {
    format!("{UNDO_AUTHORIZATION_PREFIX}{call_ref}:{wait}")
}

/// The signal name that answers wait `wait` of the compensation of `call`
/// (issue #3050).
///
/// The call ref is `{exec}:{step}:{call_id}`, so the name is the same for a
/// live run and for a post-terminal run. The run that waits receives the
/// answer. A call id may hold a colon, and the wait comes last, so the
/// name stays unique.
#[must_use]
pub fn undo_authorization_name(call: &CallRef, wait: u32) -> String {
    let call_ref = format!("{}:{}:{}", call.exec, call.step, call.call_id);
    undo_authorization_signal(&call_ref, wait)
}

/// The payload of an [`undo_signal`] (issue #3035).
///
/// The `undo` answer route stamps `requested_by` from its audit actor, and
/// overwrites a value that the client sent. An embedder that sends the
/// signal through the engine sets it itself.
///
/// ```
/// use autumn_harvest_agent::reversibility::UndoRequest;
///
/// let request = UndoRequest::new().requested_by("ops");
/// let wire = serde_json::to_value(&request).unwrap();
/// assert_eq!(wire, serde_json::json!({"requested_by": "ops"}));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UndoRequest {
    /// The actor that asked for the undo. The answer route sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_by: Option<String>,
}

impl UndoRequest {
    /// A request with no actor.
    #[must_use]
    pub const fn new() -> Self {
        Self { requested_by: None }
    }

    /// The same request, stamped with the actor `requested_by`.
    #[must_use]
    pub fn requested_by(mut self, requested_by: impl Into<String>) -> Self {
        self.requested_by = Some(requested_by.into());
        self
    }
}

/// One call in a run tree, by refs only.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CallRef {
    /// The execution id of the run that made the call. It is the root of
    /// the tree or a run under it.
    pub exec: String,
    /// The step of the call in its run.
    pub step: u32,
    /// The provider id of the call.
    pub call_id: String,
}

impl CallRef {
    /// The call `call_id` at `step` of the run `exec`.
    #[must_use]
    pub fn new(exec: impl Into<String>, step: u32, call_id: impl Into<String>) -> Self {
        Self {
            exec: exec.into(),
            step,
            call_id: call_id.into(),
        }
    }
}

/// The payload of [`UNDO_REQUEST_TREE`] (issue #3035).
///
/// It holds refs only: the calls to undo and the requester. The
/// post-terminal route stamps `requested_by` from its audit actor.
///
/// ```
/// use autumn_harvest_agent::reversibility::{CallRef, TreeUndoRequest};
///
/// let request = TreeUndoRequest::new(vec![CallRef::new("exec-1", 2, "toolu_1")])
///     .requested_by("ops");
/// let wire = serde_json::to_value(&request).unwrap();
/// assert_eq!(
///     wire,
///     serde_json::json!({
///         "calls": [{"exec": "exec-1", "step": 2, "call_id": "toolu_1"}],
///         "requested_by": "ops",
///     })
/// );
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TreeUndoRequest {
    /// The calls to undo.
    #[serde(default)]
    pub calls: Vec<CallRef>,
    /// The actor that asked for the undo. The post-terminal route sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_by: Option<String>,
}

impl TreeUndoRequest {
    /// A request to undo `calls`, with no actor.
    #[must_use]
    pub const fn new(calls: Vec<CallRef>) -> Self {
        Self {
            calls,
            requested_by: None,
        }
    }

    /// The same request, stamped with the actor `requested_by`.
    #[must_use]
    pub fn requested_by(mut self, requested_by: impl Into<String>) -> Self {
        self.requested_by = Some(requested_by.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        CallRef, SIGNAL_TOOL_UNDO, TreeUndoRequest, UNDO_REQUEST_TREE, UndoRequest,
        undo_authorization_signal, undo_place, undo_signal,
    };
    use crate::reserved::{
        AnswerKind, RESERVED_SIGNAL_PREFIXES, TOOL_UNDO_PREFIX, UNDO_AUTHORIZATION_PREFIX,
        UNDO_REQUEST_PREFIX, reserved_signal_prefix,
    };

    /// The place of an undo name reads back what the builder wrote, a call
    /// id with a colon included. Any other name has no place (issue #3043).
    #[test]
    fn an_undo_name_reads_back_its_place() {
        assert_eq!(
            undo_place(&undo_signal(3, 1, "toolu_9")),
            Some((3, 1, "toolu_9".to_owned()))
        );
        assert_eq!(
            undo_place(&undo_signal(0, 7, "a:b")),
            Some((0, 7, "a:b".to_owned()))
        );
        for other in ["tool_undo:x:1:c", "tool_undo:1", "tool_approval:1:2:c", ""] {
            assert_eq!(undo_place(other), None, "{other}");
        }
    }

    /// Each undo name builder returns a name in its reserved namespace, so
    /// no generic signal ingress delivers it (hub section 1.6). The `undo`
    /// route accepts `tool_undo:` (issue #3045), and the `authorization`
    /// route accepts the undo authorization. No route ever accepts
    /// `undo_request:`.
    #[test]
    fn each_undo_name_builder_returns_a_reserved_name() {
        assert_eq!(format!("{SIGNAL_TOOL_UNDO}:"), TOOL_UNDO_PREFIX);
        let cases = [
            (
                undo_signal(3, 1, "toolu_9"),
                TOOL_UNDO_PREFIX,
                Some(AnswerKind::Undo),
            ),
            (
                undo_authorization_signal("3:1:toolu_9", 0),
                UNDO_AUTHORIZATION_PREFIX,
                Some(AnswerKind::Authorization),
            ),
            (UNDO_REQUEST_TREE.to_owned(), UNDO_REQUEST_PREFIX, None),
        ];
        for (name, prefix, kind) in cases {
            assert_eq!(reserved_signal_prefix(&name), Some(prefix), "{name}");
            assert!(RESERVED_SIGNAL_PREFIXES.contains(&prefix), "{name}");
            assert_eq!(AnswerKind::for_signal(&name), kind, "{name}");
        }
        assert_eq!(undo_signal(3, 1, "toolu_9"), "tool_undo:3:1:toolu_9");
        assert_eq!(
            undo_authorization_signal("3:1:toolu_9", 2),
            "undo_authorization:3:1:toolu_9:2"
        );
    }

    #[test]
    fn a_payload_decodes_with_or_without_an_actor() {
        let bare: UndoRequest = serde_json::from_value(json!({})).unwrap();
        assert_eq!(bare, UndoRequest::new());
        assert_eq!(serde_json::to_value(&bare).unwrap(), json!({}));
        let later: UndoRequest =
            serde_json::from_value(json!({"requested_by": "ops", "later": 1})).unwrap();
        assert_eq!(later, UndoRequest::new().requested_by("ops"));

        let tree: TreeUndoRequest = serde_json::from_value(json!({})).unwrap();
        assert_eq!(tree, TreeUndoRequest::new(Vec::new()));
        let tree = TreeUndoRequest::new(vec![CallRef::new("e", 1, "c")]).requested_by("ops");
        let back: TreeUndoRequest =
            serde_json::from_value(serde_json::to_value(&tree).unwrap()).unwrap();
        assert_eq!(back, tree);
    }
}
