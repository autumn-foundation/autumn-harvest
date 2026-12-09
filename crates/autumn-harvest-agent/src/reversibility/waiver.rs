//! The operator waivers of reversibility (issues #2981 and #2989).
//!
//! Section 1.3 of `docs/design/DESIGN-2972.md` holds every rule. A waiver
//! lowers one exact cell of the policy table from Ask to Allow. Phase 0
//! ships the type only, and no code reads a waiver yet.
//!
//! - Each known variant refuses an unknown key, so a typo never becomes a
//!   permanent grant.
//! - A variant that this binary does not know decodes to
//!   [`Waiver::Unknown`], which matches nothing.
//! - `expires_at` is a required key. `null` means that the waiver never
//!   expires, so a missing key never means "no limit".
//! - A carrier holds a flat list. An empty list is omitted on encode.

use std::collections::BTreeSet;

use autumn_harvest::time::Timestamp;
use serde::{Deserialize, Serialize};

use super::Reversibility;
use crate::tool::ToolEffect;

/// One operator grant that lowers one cell of the policy table from Ask to
/// Allow.
///
/// A later qualifier is a new variant, never a new field on a known one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[non_exhaustive]
pub enum Waiver {
    /// A waiver for a native tool of the harness.
    Native {
        /// The exact name of the tool in the registry.
        tool: String,
        /// The scope of the cell that the waiver lowers.
        scope: ToolEffect,
        /// The class of the cell that the waiver lowers. `Unknown` matches
        /// no row.
        class: Reversibility,
        /// The segment sources that the waiver applies to. An empty set is
        /// inert.
        sources: BTreeSet<WaiverSource>,
        /// When the waiver expires. `None` means never. The key is required.
        #[serde(deserialize_with = "Option::deserialize")]
        expires_at: Option<Timestamp>,
    },
    /// A waiver for one entry of an imported MCP tool.
    Mcp {
        /// The name of the MCP server.
        server: String,
        /// The name of the tool on the server.
        tool: String,
        /// The digest of the tool entry, as `sha256:<hex>`. A live digest
        /// that differs voids the waiver.
        entry_digest: String,
        /// The scope of the cell that the waiver lowers.
        scope: ToolEffect,
        /// The class of the cell that the waiver lowers. `Unknown` matches
        /// no row.
        class: Reversibility,
        /// The segment sources that the waiver applies to. An empty set is
        /// inert.
        sources: BTreeSet<WaiverSource>,
        /// When the waiver expires. `None` means never. The key is required.
        #[serde(deserialize_with = "Option::deserialize")]
        expires_at: Option<Timestamp>,
    },
    /// A waiver kind that this binary does not know. It matches nothing.
    #[serde(other)]
    Unknown,
}

impl Waiver {
    /// The tool key of the waiver, or `None` for [`Waiver::Unknown`].
    ///
    /// An `AgentState.demoted` entry uses the same key, so a waiver and a
    /// demotion of one tool name the same entry.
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
}

/// The tool key of a native tool: `native:` and the name of the tool.
///
/// The prefix keeps it apart from each [`mcp_key`]. The name is the rest of
/// the key, so no two names share a key.
#[must_use]
pub fn native_key(tool: &str) -> String {
    format!("native:{tool}")
}

/// The tool key of one entry of an imported tool: `mcp:` and the JSON
/// array `[server, tool, entry_digest]`.
///
/// A server name can hold `:`, so a plain join would let two tools share
/// a key. The JSON array quotes each part, so each key names one entry. A
/// new digest gives a new key.
#[must_use]
pub fn mcp_key(server: &str, tool: &str, entry_digest: &str) -> String {
    format!(
        "mcp:{}",
        serde_json::Value::from([server, tool, entry_digest].as_slice())
    )
}

/// The source of a segment that a [`Waiver`] applies to.
///
/// The known names equal the names of
/// [`ReportSource`](crate::delivery::ReportSource). It derives `Ord` only so
/// that a waiver can hold a set of sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WaiverSource {
    /// A segment of an `agent_loop` run.
    Run,
    /// A heartbeat tick.
    Heartbeat,
    /// A follow-up that the agent booked.
    Followup,
    /// A message from another durable agent.
    Peer,
    /// A source that this binary does not know. It matches no segment.
    #[serde(other)]
    Unknown,
}

impl WaiverSource {
    /// The sources that this binary knows, in wire order.
    pub const KNOWN: [Self; 4] = [Self::Run, Self::Heartbeat, Self::Followup, Self::Peer];
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use serde_json::{Value, json};

    use super::{Waiver, WaiverSource, mcp_key, native_key};
    use crate::delivery::ReportSource;
    use crate::reversibility::Reversibility;
    use crate::tool::ToolEffect;

    fn decode(value: Value) -> Result<Waiver, serde_json::Error> {
        serde_json::from_value(value)
    }

    fn native() -> Value {
        json!({
            "kind": "native",
            "tool": "swarm_post",
            "scope": "write",
            "class": "irreversible",
            "sources": ["run", "followup"],
            "expires_at": null,
        })
    }

    fn mcp() -> Value {
        json!({
            "kind": "mcp",
            "server": "mail",
            "tool": "send",
            "entry_digest": "sha256:00ff",
            "scope": "external",
            "class": "irreversible",
            "sources": ["heartbeat"],
            "expires_at": "2027-01-02T03:04:05Z",
        })
    }

    #[test]
    fn a_known_waiver_round_trips_in_its_wire_shape() {
        let waiver = decode(native()).expect("a native waiver decodes");
        assert_eq!(
            waiver,
            Waiver::Native {
                tool: "swarm_post".to_owned(),
                scope: ToolEffect::Write,
                class: Reversibility::Irreversible,
                sources: BTreeSet::from([WaiverSource::Run, WaiverSource::Followup]),
                expires_at: None,
            }
        );
        assert_eq!(
            serde_json::to_value(&waiver).expect("the waiver encodes"),
            native()
        );

        let waiver = decode(mcp()).expect("an mcp waiver decodes");
        let Waiver::Mcp { expires_at, .. } = &waiver else {
            panic!("an mcp waiver decodes as mcp: {waiver:?}");
        };
        let expected = "2027-01-02T03:04:05Z".parse().expect("the time parses");
        assert_eq!(*expires_at, Some(expected));
        assert_eq!(
            serde_json::to_value(&waiver).expect("the waiver encodes"),
            mcp()
        );
    }

    #[test]
    fn an_unknown_waiver_kind_decodes_to_unknown() {
        assert_eq!(
            decode(json!({"kind": "future_kind"})).ok(),
            Some(Waiver::Unknown)
        );
        let later = json!({"kind": "future_kind", "tool": "t", "window": 5});
        assert_eq!(decode(later).ok(), Some(Waiver::Unknown));
    }

    #[test]
    fn an_unknown_key_or_a_missing_key_fails_the_decode() {
        for base in [native(), mcp()] {
            let mut typo = base.clone();
            typo["expires"] = json!(null);
            assert!(decode(typo).is_err(), "an unknown key decodes");

            let keys: Vec<String> = base
                .as_object()
                .expect("a waiver is an object")
                .keys()
                .cloned()
                .collect();
            for key in keys {
                let mut missing = base.clone();
                missing
                    .as_object_mut()
                    .expect("a waiver is an object")
                    .remove(&key);
                assert!(decode(missing).is_err(), "a waiver with no {key} decodes");
            }

            let mut scope = base.clone();
            scope["scope"] = json!("future_scope");
            assert!(decode(scope).is_err(), "an unknown scope decodes");
            let mut expiry = base;
            expiry["expires_at"] = json!("soon");
            assert!(decode(expiry).is_err(), "a malformed expiry decodes");
        }
    }

    #[test]
    fn an_unknown_class_or_source_decodes_to_its_catch_all() {
        let mut wire = native();
        wire["class"] = json!("future_x");
        wire["sources"] = json!(["future", "run"]);
        let waiver = decode(wire).expect("the waiver decodes");
        let Waiver::Native { class, sources, .. } = waiver else {
            panic!("a native waiver decodes as native");
        };
        assert_eq!(class, Reversibility::Unknown);
        assert_eq!(
            sources,
            BTreeSet::from([WaiverSource::Run, WaiverSource::Unknown])
        );
        let only: BTreeSet<WaiverSource> =
            serde_json::from_value(json!(["future"])).expect("the set decodes");
        assert_eq!(only, BTreeSet::from([WaiverSource::Unknown]));
    }

    #[test]
    fn waiver_source_names_equal_report_source_names() {
        let names = |values: Vec<Value>| -> Vec<String> {
            values
                .into_iter()
                .map(|value| value.as_str().expect("a name").to_owned())
                .collect()
        };
        let waiver = names(
            WaiverSource::KNOWN
                .iter()
                .map(|source| serde_json::to_value(source).expect("the source encodes"))
                .collect(),
        );
        // A new `ReportSource` fails to compile here, which forces a waiver
        // decision for it.
        let every_report_source = |source: ReportSource| match source {
            ReportSource::Run
            | ReportSource::Heartbeat
            | ReportSource::Followup
            | ReportSource::Peer => source,
        };
        let report = names(
            [
                ReportSource::Run,
                ReportSource::Heartbeat,
                ReportSource::Followup,
                ReportSource::Peer,
            ]
            .into_iter()
            .map(every_report_source)
            .map(|source| serde_json::to_value(source).expect("the source encodes"))
            .collect(),
        );
        assert_eq!(waiver, report);
        for name in &waiver {
            let source: WaiverSource =
                serde_json::from_value(json!(name)).expect("the name decodes");
            assert_ne!(source, WaiverSource::Unknown, "{name}");
        }
    }

    #[test]
    fn each_tool_key_names_one_tool() {
        assert_eq!(native_key("swarm_post"), "native:swarm_post");
        let digest = "sha256:00ff";
        assert_eq!(
            mcp_key("mail", "send", digest),
            r#"mcp:["mail","send","sha256:00ff"]"#
        );
        // A plain join would give both tools the key `a:b:c`.
        assert_ne!(mcp_key("a:b", "c", digest), mcp_key("a", "b:c", digest));
        assert_ne!(
            mcp_key("a", "b", digest),
            native_key(r#"mcp:["a","b","sha256:00ff"]"#)
        );
        assert_ne!(
            mcp_key("m", "t", "sha256:01"),
            mcp_key("m", "t", "sha256:02")
        );
        let waiver = decode(native()).expect("a native waiver decodes");
        assert_eq!(waiver.tool_key(), Some(native_key("swarm_post")));
        let waiver = decode(mcp()).expect("an mcp waiver decodes");
        assert_eq!(waiver.tool_key(), Some(mcp_key("mail", "send", digest)));
        assert_eq!(Waiver::Unknown.tool_key(), None);
    }
}
