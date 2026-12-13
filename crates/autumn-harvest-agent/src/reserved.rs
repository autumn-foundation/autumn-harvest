//! The reserved signal namespaces and workflow types (issue #2972).
//!
//! A person answers an agent wait with a signal. An approval releases a tool
//! call, and an authorization answer ends a connect wait. So only a caller
//! with the answer grant may send such a signal over the management API.
//! The generic signal ingresses of the plugin refuse each name under a
//! prefix of [`RESERVED_SIGNAL_PREFIXES`]. Each answer kind has its own
//! route, and [`AnswerKind`] names the prefixes that the route accepts.
//!
//! The match is case-sensitive and includes the colon. It does not trim the
//! name or fold its case. The engine compares signal names byte for byte, so
//! a name that differs in case or by a lookalike character matches no wait.
//!
//! The check runs on a decoded name. The axum extractor decodes a path
//! segment before a handler sees it. This module never decodes a name, so a
//! raw percent-encoded text does not match here.
//!
//! See section 1.6 of `docs/design/DESIGN-2972.md`.

/// The prefix of an approval signal name, colon included.
///
/// [`crate::approval::approval_signal`] builds each name under it.
pub const TOOL_APPROVAL_PREFIX: &str = "tool_approval:";

/// The prefix of an authorization signal name, colon included.
///
/// [`crate::authorization::authorization_signal`] builds each name under it.
pub const TOOL_AUTHORIZATION_PREFIX: &str = "tool_authorization:";

/// The prefix of a reconcile answer, colon included.
///
/// [`reconcile_signal`](crate::reversibility::reconcile_signal) builds each
/// name under it (issue #3024). The workflow drains each such name before
/// it decides the next call of the tool. The `reconcile` route accepts it
/// (issue #3029).
pub const TOOL_RECONCILE_PREFIX: &str = "tool_reconcile:";

/// The prefix of an undo request, colon included.
///
/// [`undo_signal`](crate::reversibility::undo_signal) builds each name
/// under it. A live run drains each such name before its next turn. The
/// `undo` route accepts it (issue #3045).
pub const TOOL_UNDO_PREFIX: &str = "tool_undo:";

/// The prefix of the authorization answer of an undo, colon included.
///
/// Phase 3 of issue #2972 sends it. The `authorization` route accepts it.
pub const UNDO_AUTHORIZATION_PREFIX: &str = "undo_authorization:";

/// The prefix of a post-terminal undo request, colon included.
///
/// No answer route accepts it. Only the post-terminal route of phase 3
/// sends it, through an engine call.
pub const UNDO_REQUEST_PREFIX: &str = "undo_request:";

/// The prefix of an operator clear of a tool demotion, colon included
/// (issue #2996).
///
/// A durable agent drains the one name
/// [`SIGNAL_DEMOTION_CLEAR`](crate::reversibility::SIGNAL_DEMOTION_CLEAR)
/// under it. The `demotion` route accepts it.
pub const TOOL_DEMOTION_PREFIX: &str = "tool_demotion:";

/// Every reserved signal name prefix.
///
/// A generic signal ingress refuses a name that starts with one of them.
/// The fix of section 1.6 of the hub reserved the first six at once. A
/// reservation before use costs nothing, and no app can adopt a name in
/// the meantime. Issue #2996 adds the seventh, `tool_demotion:`.
pub const RESERVED_SIGNAL_PREFIXES: [&str; 7] = [
    TOOL_APPROVAL_PREFIX,
    TOOL_AUTHORIZATION_PREFIX,
    TOOL_RECONCILE_PREFIX,
    TOOL_UNDO_PREFIX,
    UNDO_AUTHORIZATION_PREFIX,
    UNDO_REQUEST_PREFIX,
    TOOL_DEMOTION_PREFIX,
];

/// The workflow type that compensates a terminal run.
///
/// Its input names refs and a requester, so a generic start of it would
/// forge an undo. Only the post-terminal route starts it.
pub const AGENT_COMPENSATION_WORKFLOW: &str = "agent_compensation";

/// Every reserved workflow type.
///
/// A generic ingress that can start a run of a named type refuses each of
/// them. The match is exact and case-sensitive.
pub const RESERVED_WORKFLOW_TYPES: [&str; 1] = [AGENT_COMPENSATION_WORKFLOW];

/// The reserved prefix that `signal_name` starts with, if any.
///
/// The match is exact on bytes. It does not trim, fold case or decode.
#[must_use]
pub fn reserved_signal_prefix(signal_name: &str) -> Option<&'static str> {
    RESERVED_SIGNAL_PREFIXES
        .into_iter()
        .find(|prefix| signal_name.starts_with(prefix))
}

/// Whether `signal_name` is in a reserved namespace.
#[must_use]
pub fn is_reserved_signal_name(signal_name: &str) -> bool {
    reserved_signal_prefix(signal_name).is_some()
}

/// Whether `workflow_name` is a reserved workflow type.
#[must_use]
pub fn is_reserved_workflow_type(workflow_name: &str) -> bool {
    RESERVED_WORKFLOW_TYPES.contains(&workflow_name)
}

/// The kind of an agent answer, and so of its answer route.
///
/// Each kind has one route pair. Its kind segment is a literal, so a custom
/// role can name the routes of one kind only. Issue #3005 adds the
/// `demotion` kind, issue #3029 adds the `reconcile` kind, and issue #3045
/// adds the `undo` kind. A match on this enum fails to compile until each
/// caller handles a new kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AnswerKind {
    /// The answer to an approval wait. Its payload is
    /// [`crate::Approval`].
    Approval,
    /// The answer to a connect wait. Its payload is
    /// [`crate::AuthorizationAnswer`].
    Authorization,
    /// An operator clear of one tool demotion (issue #2996). Its payload is
    /// [`crate::reversibility::DemotionClear`].
    Demotion,
    /// An answer to a call with an unresolved outcome (issue #3029). Its
    /// payload is [`crate::reversibility::ReconcileAnswer`]. The route
    /// stamps its audit actor as `answered_by`.
    Reconcile,
    /// A live undo of one call and the suffix after it (issue #3045). Its
    /// payload is [`crate::reversibility::UndoRequest`]. The route stamps
    /// its audit actor as `requested_by`.
    Undo,
}

impl AnswerKind {
    /// Every answer kind that has a route today.
    pub const ALL: [Self; 5] = [
        Self::Approval,
        Self::Authorization,
        Self::Demotion,
        Self::Reconcile,
        Self::Undo,
    ];

    /// The literal kind segment of the answer routes of this kind.
    #[must_use]
    pub const fn route_segment(self) -> &'static str {
        match self {
            Self::Approval => "approval",
            Self::Authorization => "authorization",
            Self::Demotion => "demotion",
            Self::Reconcile => "reconcile",
            Self::Undo => "undo",
        }
    }

    /// The reserved prefixes that the answer routes of this kind accept.
    #[must_use]
    pub const fn accepted_prefixes(self) -> &'static [&'static str] {
        match self {
            Self::Approval => &[TOOL_APPROVAL_PREFIX],
            Self::Authorization => &[TOOL_AUTHORIZATION_PREFIX, UNDO_AUTHORIZATION_PREFIX],
            Self::Demotion => &[TOOL_DEMOTION_PREFIX],
            Self::Reconcile => &[TOOL_RECONCILE_PREFIX],
            Self::Undo => &[TOOL_UNDO_PREFIX],
        }
    }

    /// The kind whose route segment is `segment`, if any.
    #[must_use]
    pub fn from_route_segment(segment: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.route_segment() == segment)
    }

    /// Whether the answer routes of this kind accept `signal_name`.
    ///
    /// A name under the prefix of another kind is refused, as is an
    /// unreserved name.
    #[must_use]
    pub fn accepts(self, signal_name: &str) -> bool {
        self.accepted_prefixes()
            .iter()
            .any(|prefix| signal_name.starts_with(prefix))
    }

    /// The kind whose answer route accepts `signal_name`, if any.
    ///
    /// Returns `None` for an unreserved name. It also returns `None` for an
    /// `undo_request:` name, which no answer route ever accepts. Only the
    /// post-terminal route sends it.
    #[must_use]
    pub fn for_signal(signal_name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.accepts(signal_name))
    }
}

impl std::fmt::Display for AnswerKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.route_segment())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::approval::SIGNAL_TOOL_APPROVAL;
    use crate::authorization::SIGNAL_TOOL_AUTHORIZATION;
    use proptest::prelude::*;

    #[test]
    fn each_prefix_ends_with_one_colon_and_is_distinct() {
        for (i, prefix) in RESERVED_SIGNAL_PREFIXES.iter().enumerate() {
            assert!(prefix.ends_with(':'), "{prefix}");
            assert_eq!(prefix.matches(':').count(), 1, "{prefix}");
            for other in &RESERVED_SIGNAL_PREFIXES[i + 1..] {
                assert!(!prefix.starts_with(other) && !other.starts_with(prefix));
            }
        }
    }

    #[test]
    fn the_builder_prefixes_match_the_reserved_prefixes() {
        assert_eq!(format!("{SIGNAL_TOOL_APPROVAL}:"), TOOL_APPROVAL_PREFIX);
        assert_eq!(
            format!("{SIGNAL_TOOL_AUTHORIZATION}:"),
            TOOL_AUTHORIZATION_PREFIX
        );
    }

    #[test]
    fn a_case_or_lookalike_variant_is_not_reserved() {
        for name in [
            "Tool_approval:1:0:x",
            "TOOL_APPROVAL:1:0:x",
            "tool_approvals",
            "tool_approvals:1:0:x",
            "tool_approval",
            "tool_approval-1",
            " tool_approval:1:0:x",
            "tool\u{2010}approval:1:0:x",
            "tool_appr\u{043e}val:1:0:x",
            "tool_approval\u{ff1a}1:0:x",
            "x-tool_approval:1",
            "undo_requests:1",
            "",
        ] {
            assert_eq!(reserved_signal_prefix(name), None, "{name:?}");
            assert_eq!(AnswerKind::for_signal(name), None, "{name:?}");
        }
    }

    #[test]
    fn a_percent_encoded_name_is_not_matched_at_this_layer() {
        // The axum extractor decodes the segment before a handler checks it.
        assert_eq!(reserved_signal_prefix("tool_approval%3A0%3A0%3Ac1"), None);
        assert_eq!(
            reserved_signal_prefix("tool_approval:0:0:c1"),
            Some(TOOL_APPROVAL_PREFIX)
        );
    }

    #[test]
    fn each_reserved_prefix_maps_to_its_answer_kind() {
        let expected = [
            (TOOL_APPROVAL_PREFIX, Some(AnswerKind::Approval)),
            (TOOL_AUTHORIZATION_PREFIX, Some(AnswerKind::Authorization)),
            (UNDO_AUTHORIZATION_PREFIX, Some(AnswerKind::Authorization)),
            (TOOL_RECONCILE_PREFIX, Some(AnswerKind::Reconcile)),
            (TOOL_UNDO_PREFIX, Some(AnswerKind::Undo)),
            (UNDO_REQUEST_PREFIX, None),
            (TOOL_DEMOTION_PREFIX, Some(AnswerKind::Demotion)),
        ];
        assert_eq!(expected.len(), RESERVED_SIGNAL_PREFIXES.len());
        for (prefix, kind) in expected {
            assert!(RESERVED_SIGNAL_PREFIXES.contains(&prefix));
            let name = format!("{prefix}1:0:c1");
            assert_eq!(reserved_signal_prefix(&name), Some(prefix));
            assert_eq!(AnswerKind::for_signal(&name), kind, "{name}");
        }
    }

    #[test]
    fn a_kind_refuses_the_prefix_of_another_kind() {
        assert!(AnswerKind::Approval.accepts("tool_approval:1:0:c"));
        assert!(!AnswerKind::Approval.accepts("tool_authorization:1:0:0:c"));
        assert!(!AnswerKind::Approval.accepts("undo_authorization:1"));
        assert!(!AnswerKind::Approval.accepts("ordinary"));
        assert!(AnswerKind::Authorization.accepts("tool_authorization:1:0:0:c"));
        assert!(AnswerKind::Authorization.accepts("undo_authorization:1"));
        assert!(!AnswerKind::Authorization.accepts("tool_approval:1:0:c"));
        assert!(!AnswerKind::Authorization.accepts("tool_reconcile:1"));
        assert!(AnswerKind::Reconcile.accepts("tool_reconcile:1:0:c"));
        assert!(!AnswerKind::Reconcile.accepts("tool_approval:1:0:c"));
        assert!(!AnswerKind::Reconcile.accepts("tool_undo:1"));
        assert!(!AnswerKind::Approval.accepts("tool_reconcile:1:0:c"));
        assert!(AnswerKind::Demotion.accepts("tool_demotion:clear"));
        assert!(!AnswerKind::Demotion.accepts("tool_approval:1:0:c"));
        assert!(!AnswerKind::Approval.accepts("tool_demotion:clear"));
        assert!(AnswerKind::Undo.accepts("tool_undo:1:0:c"));
        assert!(!AnswerKind::Undo.accepts("undo_request:tree"));
        assert!(!AnswerKind::Undo.accepts("undo_authorization:1:0:c:0"));
        assert!(!AnswerKind::Undo.accepts("tool_reconcile:1:0:c"));
        assert!(!AnswerKind::Authorization.accepts("undo_request:tree"));
        assert!(!AnswerKind::Authorization.accepts("tool_undo:1:0:c"));
    }

    /// No answer kind accepts an `undo_request:` name (issue #3045). Only
    /// the post-terminal route sends it, through an engine call.
    #[test]
    fn no_answer_kind_accepts_an_undo_request() {
        for kind in AnswerKind::ALL {
            assert!(!kind.accepts("undo_request:tree"), "{kind}");
            assert!(!kind.accepted_prefixes().contains(&UNDO_REQUEST_PREFIX));
        }
        assert_eq!(AnswerKind::for_signal("undo_request:tree"), None);
    }

    #[test]
    fn each_accepted_prefix_is_reserved() {
        for kind in AnswerKind::ALL {
            for prefix in kind.accepted_prefixes() {
                assert!(
                    RESERVED_SIGNAL_PREFIXES.contains(prefix),
                    "{kind}: {prefix}"
                );
            }
        }
    }

    #[test]
    fn a_route_segment_round_trips() {
        for kind in AnswerKind::ALL {
            assert_eq!(
                AnswerKind::from_route_segment(kind.route_segment()),
                Some(kind)
            );
            assert_eq!(kind.to_string(), kind.route_segment());
        }
        assert_eq!(AnswerKind::from_route_segment("Approval"), None);
        assert_eq!(AnswerKind::from_route_segment("Reconcile"), None);
        assert_eq!(AnswerKind::from_route_segment("Undo"), None);
        assert_eq!(AnswerKind::from_route_segment("undo_request"), None);
    }

    #[test]
    fn the_reserved_workflow_type_matches_exactly() {
        assert!(is_reserved_workflow_type("agent_compensation"));
        for name in [
            "Agent_compensation",
            "agent_compensation ",
            "agent_compensations",
            "agent",
            "",
        ] {
            assert!(!is_reserved_workflow_type(name), "{name:?}");
        }
    }

    proptest! {
        #[test]
        fn a_name_under_a_prefix_is_reserved(i in 0..RESERVED_SIGNAL_PREFIXES.len(), rest in ".*") {
            let prefix = RESERVED_SIGNAL_PREFIXES[i];
            let name = format!("{prefix}{rest}");
            prop_assert_eq!(reserved_signal_prefix(&name), Some(prefix));
        }

        #[test]
        fn the_lookup_agrees_with_starts_with(name in ".*") {
            let any = RESERVED_SIGNAL_PREFIXES.iter().any(|p| name.starts_with(p));
            prop_assert_eq!(is_reserved_signal_name(&name), any);
            if let Some(kind) = AnswerKind::for_signal(&name) {
                prop_assert!(is_reserved_signal_name(&name));
                prop_assert!(kind.accepts(&name));
            }
        }

        #[test]
        fn an_uppercased_prefix_is_never_reserved(i in 0..RESERVED_SIGNAL_PREFIXES.len(), rest in ".*") {
            let upper = RESERVED_SIGNAL_PREFIXES[i].to_ascii_uppercase();
            let name = format!("{upper}{rest}");
            prop_assert_eq!(reserved_signal_prefix(&name), None);
        }
    }
}
