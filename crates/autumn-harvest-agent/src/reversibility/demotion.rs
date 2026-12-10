//! Violations, demotions and the operator clear (issues #3005 and #2996).
//!
//! Section 1.5 of `docs/design/DESIGN-2972.md` defines a violation. Section
//! 5.3 of `docs/design/DESIGN-2972-1-shadow.md` holds the demotion map and
//! the clear.
//!
//! - Each violation adds the tool to the demotion map of the run tree with
//!   [`demote`]. The map is keyed by the tool key of a waiver, so a demotion
//!   and a waiver of one tool name the same entry.
//! - The gate reads a call of a demoted tool at the top cell with
//!   [`demoted_class`]. A waiver on a demoted key matches nothing, so a
//!   standing waiver cannot cancel a demotion without a clear.
//! - A durable agent keeps the map in its state. So a demotion crosses
//!   units, ops and continue-as-new.
//! - Only an operator clear removes an entry. [`apply_clear`] removes one
//!   exact key, and only when the count of the clear equals the count of
//!   the entry. So a clear sent for an old demotion cannot erase a fresh
//!   violation.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{Basis, CallClass, Demotion, Reversibility, kernel, mcp_key, native_key};
use crate::reserved::TOOL_DEMOTION_PREFIX;
use crate::tool::ToolEffect;

/// The one signal name that clears a demotion.
///
/// Each durable op drains it into `AgentState.pending_clears`, whatever its
/// mode. Only an op that is not `Off` applies the clears, at its start.
pub const SIGNAL_DEMOTION_CLEAR: &str = "tool_demotion:clear";

// The name stays under its reserved prefix, so no generic ingress takes it.
const _: () = assert!(starts_with(SIGNAL_DEMOTION_CLEAR, TOOL_DEMOTION_PREFIX));

/// Whether `text` starts with `prefix`, in a `const` context.
const fn starts_with(text: &str, prefix: &str) -> bool {
    let (text, prefix) = (text.as_bytes(), prefix.as_bytes());
    if prefix.len() > text.len() {
        return false;
    }
    let mut at = 0;
    while at < prefix.len() {
        if text[at] != prefix[at] {
            return false;
        }
        at += 1;
    }
    true
}

/// The payload of the signal [`SIGNAL_DEMOTION_CLEAR`].
///
/// One strict type serves the answer route and the workflow. Its `target`
/// is required. The route stamps `cleared_by` from its audit actor and
/// overwrites any value that the client sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DemotionClear {
    /// The one exact entry that the clear removes.
    pub target: ClearTarget,
    /// The actor that cleared the demotion. The route sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleared_by: Option<String>,
    /// Why the operator cleared the demotion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl DemotionClear {
    /// A clear of `target` with no actor and no reason.
    #[must_use]
    pub const fn new(target: ClearTarget) -> Self {
        Self {
            target,
            cleared_by: None,
            reason: None,
        }
    }

    /// The same clear with `reason`.
    #[must_use]
    pub fn reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }

    /// The same clear, stamped with the actor `cleared_by`.
    #[must_use]
    pub fn cleared_by(mut self, cleared_by: impl Into<String>) -> Self {
        self.cleared_by = Some(cleared_by.into());
        self
    }
}

/// The entry that one clear names, and the count that it expects.
///
/// There is no wildcard and no clear-all target. A clear of several entries
/// sends one checked clear for each entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClearTarget {
    /// A compiled-in tool, by its name.
    Native {
        /// The name of the tool.
        tool: String,
        /// The count of the entry that the operator read.
        violations: u32,
    },
    /// One entry of an imported tool.
    Mcp {
        /// The server of the tool.
        server: String,
        /// The name of the tool on the server.
        tool: String,
        /// The digest of the manifest entry.
        entry_digest: String,
        /// The count of the entry that the operator read.
        violations: u32,
    },
    /// A target kind that this binary does not know. It clears nothing.
    #[serde(other)]
    Unknown,
}

impl ClearTarget {
    /// The key of the entry that the target names, built by [`native_key`]
    /// or [`mcp_key`]. `None` for `Unknown`.
    #[must_use]
    pub fn tool_key(&self) -> Option<String> {
        match self {
            Self::Native { tool, .. } => Some(native_key(tool)),
            Self::Mcp {
                server,
                tool,
                entry_digest,
                ..
            } => Some(mcp_key(server, tool, entry_digest)),
            Self::Unknown => None,
        }
    }

    /// The count that the clear expects. `None` for `Unknown`.
    #[must_use]
    pub const fn violations(&self) -> Option<u32> {
        match self {
            Self::Native { violations, .. } | Self::Mcp { violations, .. } => Some(*violations),
            Self::Unknown => None,
        }
    }
}

/// Why a clear removed nothing. The agent keeps the text in `last_error`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ClearRefused {
    /// The payload did not decode as a [`DemotionClear`].
    #[error("a demotion clear did not decode, so it cleared nothing: {0}")]
    Undecodable(String),
    /// The target kind is not known to this binary.
    #[error("a demotion clear names an unknown target kind, so it cleared nothing")]
    UnknownTarget,
    /// No entry has the key of the target.
    #[error("a demotion clear names {key}, which is not demoted, so it cleared nothing")]
    Missing {
        /// The key that the target names.
        key: String,
    },
    /// The entry holds another count than the clear expects.
    #[error(
        "a demotion clear of {key} expects {expected} violations, but the entry holds {held}; \
         read the entry again and send a new clear"
    )]
    Stale {
        /// The key that the target names.
        key: String,
        /// The count that the clear expects.
        expected: u32,
        /// The count that the entry holds.
        held: u32,
    },
}

/// Remove the entry that `target` names from `demoted`.
///
/// The clear removes the entry only when its count equals the count of the
/// target. A clear never adds an entry. On a refusal the map stays as it
/// was.
///
/// # Errors
///
/// Returns [`ClearRefused`] for an unknown target, a missing key or a stale
/// count.
pub fn apply_clear(
    demoted: &mut BTreeMap<String, Demotion>,
    target: &ClearTarget,
) -> Result<(), ClearRefused> {
    let (Some(key), Some(expected)) = (target.tool_key(), target.violations()) else {
        return Err(ClearRefused::UnknownTarget);
    };
    let Some(entry) = demoted.get(&key) else {
        return Err(ClearRefused::Missing { key });
    };
    if entry.violations != expected {
        return Err(ClearRefused::Stale {
            key,
            expected,
            held: entry.violations,
        });
    }
    demoted.remove(&key);
    Ok(())
}

/// Read one drained clear payload and apply it to `demoted`.
///
/// # Errors
///
/// Returns [`ClearRefused`] for a payload that does not decode, and for
/// each refusal of [`apply_clear`].
pub fn apply_clear_payload(
    demoted: &mut BTreeMap<String, Demotion>,
    payload: serde_json::Value,
) -> Result<(), ClearRefused> {
    let clear: DemotionClear = serde_json::from_value(payload)
        .map_err(|error| ClearRefused::Undecodable(error.to_string()))?;
    apply_clear(demoted, &clear.target)
}

/// Add one violation of the tool `key` to `demoted`. The count of the entry
/// saturates, as [`kernel::strike`] does.
pub fn demote(demoted: &mut BTreeMap<String, Demotion>, key: String) {
    let entry = demoted.entry(key).or_default();
    entry.violations = kernel::strike(entry.violations, true);
}

/// The class that the gate reads for a call of a demoted tool.
///
/// The tool lied about its class, so the gate trusts no part of its claim.
/// It reads the top known cell `(External, Irreversible)` on the basis
/// `Declared`, with no R eligibility. So the call is P, and no waiver of a
/// lower cell lowers it. A re-check against this bound never fails, so the
/// call does not break its bound again by its class.
///
/// `recorded` is the class that the turn recorded. Its declared class is
/// kept in `declared`, so the counters still see the declaration.
#[must_use]
pub fn demoted_class(recorded: Option<&CallClass>) -> CallClass {
    let mut class = CallClass::new(
        ToolEffect::External,
        Reversibility::Irreversible,
        Basis::Declared,
    );
    class.declared = recorded
        .map(|recorded| recorded.declared.unwrap_or(recorded.class))
        .filter(|declared| *declared != class.class);
    class
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;

    use super::{
        ClearRefused, ClearTarget, DemotionClear, SIGNAL_DEMOTION_CLEAR, apply_clear,
        apply_clear_payload, demote, demoted_class,
    };
    use crate::reserved::{TOOL_DEMOTION_PREFIX, reserved_signal_prefix};
    use crate::reversibility::kernel::{self, Gate, Gated};
    use crate::reversibility::{
        Basis, CallClass, Demotion, Reversibility, Role, mcp_key, native_key,
    };
    use crate::tool::ToolEffect;

    fn native(tool: &str, violations: u32) -> ClearTarget {
        ClearTarget::Native {
            tool: tool.to_owned(),
            violations,
        }
    }

    fn map(entries: &[(&str, u32)]) -> BTreeMap<String, Demotion> {
        entries
            .iter()
            .map(|(key, violations)| {
                let entry = Demotion {
                    violations: *violations,
                };
                ((*key).to_owned(), entry)
            })
            .collect()
    }

    /// The clear name is under its reserved prefix, so a generic ingress
    /// refuses it.
    #[test]
    fn the_clear_name_is_reserved() {
        assert_eq!(
            reserved_signal_prefix(SIGNAL_DEMOTION_CLEAR),
            Some(TOOL_DEMOTION_PREFIX)
        );
    }

    /// A violation adds the tool, and each later one adds to its count. The
    /// count saturates.
    #[test]
    fn a_violation_demotes_the_tool_and_counts() {
        let mut demoted = BTreeMap::new();
        demote(&mut demoted, native_key("send"));
        assert_eq!(demoted, map(&[("native:send", 1)]));
        demote(&mut demoted, native_key("send"));
        assert_eq!(demoted, map(&[("native:send", 2)]));
        let mut full = map(&[("native:send", u32::MAX)]);
        demote(&mut full, native_key("send"));
        assert_eq!(full, map(&[("native:send", u32::MAX)]));
    }

    /// A clear with the matching count removes its entry and only it.
    #[test]
    fn a_clear_with_the_matching_count_removes_the_entry() {
        let mut demoted = map(&[("native:send", 2), ("native:post", 1)]);
        assert_eq!(apply_clear(&mut demoted, &native("send", 2)), Ok(()));
        assert_eq!(demoted, map(&[("native:post", 1)]));
    }

    /// A stale count, a missing key and an unknown target clear nothing.
    #[test]
    fn a_stale_missing_or_unknown_clear_removes_nothing() {
        let before = map(&[("native:send", 2)]);
        let mut demoted = before.clone();
        assert_eq!(
            apply_clear(&mut demoted, &native("send", 1)),
            Err(ClearRefused::Stale {
                key: "native:send".to_owned(),
                expected: 1,
                held: 2,
            })
        );
        assert_eq!(
            apply_clear(&mut demoted, &native("post", 0)),
            Err(ClearRefused::Missing {
                key: "native:post".to_owned()
            })
        );
        assert_eq!(
            apply_clear(&mut demoted, &ClearTarget::Unknown),
            Err(ClearRefused::UnknownTarget)
        );
        assert_eq!(demoted, before);
    }

    /// An imported tool is keyed by its server, its name and its digest. A
    /// clear of another digest misses.
    #[test]
    fn an_mcp_target_names_one_entry() {
        let key = mcp_key("srv", "send", "d1");
        let mut demoted = map(&[(key.as_str(), 1)]);
        let other = ClearTarget::Mcp {
            server: "srv".to_owned(),
            tool: "send".to_owned(),
            entry_digest: "d2".to_owned(),
            violations: 1,
        };
        assert!(matches!(
            apply_clear(&mut demoted, &other),
            Err(ClearRefused::Missing { .. })
        ));
        let this = ClearTarget::Mcp {
            server: "srv".to_owned(),
            tool: "send".to_owned(),
            entry_digest: "d1".to_owned(),
            violations: 1,
        };
        assert_eq!(this.tool_key(), Some(key));
        assert_eq!(apply_clear(&mut demoted, &this), Ok(()));
        assert!(demoted.is_empty());
    }

    /// The payload needs a target. An unknown kind decodes as `Unknown`. A
    /// payload that does not decode clears nothing.
    #[test]
    fn the_payload_is_strict() {
        let clear = DemotionClear::new(native("send", 1)).reason("fixed");
        let wire = serde_json::to_value(&clear).unwrap();
        assert_eq!(
            wire,
            json!({
                "target": {"kind": "native", "tool": "send", "violations": 1},
                "reason": "fixed",
            })
        );
        let later: DemotionClear =
            serde_json::from_value(json!({"target": {"kind": "all"}})).unwrap();
        assert_eq!(later.target, ClearTarget::Unknown);
        let before = map(&[("native:send", 1)]);
        let mut demoted = before.clone();
        for payload in [
            json!({}),
            json!({"target": {"kind": "native", "tool": "send"}}),
            json!("clear"),
        ] {
            assert!(matches!(
                apply_clear_payload(&mut demoted, payload),
                Err(ClearRefused::Undecodable(_))
            ));
        }
        assert_eq!(
            apply_clear_payload(&mut demoted, json!({"target": {"kind": "all"}})),
            Err(ClearRefused::UnknownTarget)
        );
        assert_eq!(demoted, before);
        assert_eq!(apply_clear_payload(&mut demoted, wire), Ok(()));
        assert!(demoted.is_empty());
    }

    /// A demoted call reads as a P call at the top known cell, and keeps
    /// its declaration for the counters.
    #[test]
    fn a_demoted_call_reads_at_the_top_cell() {
        let mut recorded = CallClass::new(
            ToolEffect::Write,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        recorded.declared = Some(Reversibility::Residue);
        let class = demoted_class(Some(&recorded));
        assert_eq!(kernel::role_of(Some(&class)), Role::P);
        let Gated::Known(cell) = kernel::gated_class(Some(&class)) else {
            panic!("a demoted class is known");
        };
        assert_eq!(
            (cell.scope, cell.class),
            (ToolEffect::External, Reversibility::Irreversible)
        );
        assert_eq!(kernel::table(cell), Gate::Ask);
        assert_eq!(class.declared, Some(Reversibility::Residue));
        assert!(!class.retriable && !class.confined);
        assert_eq!(demoted_class(None).declared, None);
        let mut verified = CallClass::new(
            ToolEffect::ReadOnly,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        verified.retriable = true;
        let class = demoted_class(Some(&verified));
        assert_eq!(class.basis, Basis::Declared);
        assert_eq!(class.declared, Some(Reversibility::Clean));
    }
}
