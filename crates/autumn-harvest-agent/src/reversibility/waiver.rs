//! The operator waivers of reversibility (issues #2981, #2989 and #3001).
//!
//! Section 1.3 of `docs/design/DESIGN-2972.md` holds every rule. A waiver
//! lowers one exact cell of the policy table from Ask to Allow. Section 1.4
//! holds the modifiers, and section 5.2 of the phase 1 record holds the
//! sources.
//!
//! - The workflow keeps the waivers of a segment with [`segment_waivers`]
//!   and [`mandate_waivers`]. It never reads a clock for a waiver.
//! - The model-turn activity decides liveness with [`waiver_live`] on its
//!   own clock, and matches a call with [`Waiver::matches`].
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
use super::kernel::Gated;
use crate::delivery::ReportSource;
use crate::mcp_import::{self, McpTool};
use crate::tool::{Tool, ToolEffect};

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

impl Waiver {
    /// Whether `sources` of the waiver holds `source`. An `Unknown` waiver
    /// and an `Unknown` source hold nothing.
    #[must_use]
    pub fn applies_to(&self, source: WaiverSource) -> bool {
        source != WaiverSource::Unknown
            && match self {
                Self::Native { sources, .. } | Self::Mcp { sources, .. } => {
                    sources.contains(&source)
                }
                Self::Unknown => false,
            }
    }

    /// Whether the waiver matches a call of the registered tool whose live
    /// key is `key` and whose gated cell is `gated` (hub section 1.4).
    ///
    /// - The [`tool_key`](Self::tool_key) of the waiver must equal `key`.
    ///   [`live_key`] gives the key of a registered tool.
    /// - So a `native` waiver matches the exact name of a compiled-in tool,
    ///   and never an imported tool, whatever name the harness shows.
    /// - An `mcp` waiver matches the exact server, tool and live entry
    ///   digest of an imported tool (issue #3058). A live digest that
    ///   differs voids it, and a pair with no live digest has no key.
    /// - The waiver must name the exact gated cell, and its class must be
    ///   known. So an `Unknown` class matches no row.
    /// - [`Gated::Top`] matches no waiver, so a call of an `Unknown` class
    ///   never lowers.
    ///
    /// The caller checks that the waiver is live.
    #[must_use]
    pub fn matches(&self, key: &str, gated: Gated) -> bool {
        let (Self::Native { scope, class, .. } | Self::Mcp { scope, class, .. }) = self else {
            return false;
        };
        let Gated::Known(cell) = gated else {
            return false;
        };
        *class != Reversibility::Unknown
            && cell.scope == *scope
            && cell.class == *class
            && self.tool_key().is_some_and(|own| own == key)
    }

    /// The name of the tool that the waiver names, or `None` for
    /// [`Waiver::Unknown`].
    #[must_use]
    pub fn tool(&self) -> Option<&str> {
        match self {
            Self::Native { tool, .. } | Self::Mcp { tool, .. } => Some(tool),
            Self::Unknown => None,
        }
    }
}

/// Why the harness refuses a waiver (hub section 1.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WaiverRefused {
    /// The waiver holds no source, so it could lower no cell.
    NoSource,
    /// The waiver is of a kind that this binary does not know.
    UnknownKind,
}

impl std::fmt::Display for WaiverRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NoSource => "a waiver needs at least one source",
            Self::UnknownKind => "the waiver kind is not known to this binary",
        })
    }
}

impl std::error::Error for WaiverRefused {}

/// Check that `waiver` can lower a cell: its kind is known and its
/// `sources` set is not empty.
///
/// # Errors
///
/// Returns the reason when the waiver is inert.
pub fn check_waiver(waiver: &Waiver) -> Result<(), WaiverRefused> {
    match waiver {
        Waiver::Native { sources, .. } | Waiver::Mcp { sources, .. } if sources.is_empty() => {
            Err(WaiverRefused::NoSource)
        }
        Waiver::Native { .. } | Waiver::Mcp { .. } => Ok(()),
        Waiver::Unknown => Err(WaiverRefused::UnknownKind),
    }
}

/// Whether `waiver` is live at the clock `now` of the model-turn activity.
///
/// A waiver is live when `expires_at` is null or after `now`. The expiry is
/// exclusive. An `Unknown` waiver is never live. The workflow never calls
/// this function, so replay never reads a clock for a waiver.
#[must_use]
pub fn waiver_live(waiver: &Waiver, now: Timestamp) -> bool {
    match waiver {
        Waiver::Native { expires_at, .. } | Waiver::Mcp { expires_at, .. } => {
            expires_at.is_none_or(|expiry| expiry > now)
        }
        Waiver::Unknown => false,
    }
}

/// The waivers of one segment whose source is `source` (issue #3001).
///
/// It keeps each known waiver whose `sources` hold `source`, in order. It
/// drops an `Unknown` waiver, because a dropped waiver only raises a cell.
/// The workflow calls it once per segment, and only when the effective mode
/// is not `Off`.
#[must_use]
pub fn segment_waivers(waivers: &[Waiver], source: WaiverSource) -> Box<[Waiver]> {
    waivers
        .iter()
        .filter(|waiver| waiver.applies_to(source))
        .cloned()
        .collect()
}

/// The waivers of `waivers` that name a tool of the mandate `allowed`.
///
/// `None` means that the mandate permits every tool, so each known waiver
/// stays. A waiver for a tool outside the mandate could lower no call,
/// because the mandate denies that call.
#[must_use]
pub fn mandate_waivers(waivers: &[Waiver], allowed: Option<&BTreeSet<String>>) -> Box<[Waiver]> {
    waivers
        .iter()
        .filter(|waiver| {
            waiver
                .tool()
                .is_some_and(|tool| allowed.is_none_or(|allowed| allowed.contains(tool)))
        })
        .cloned()
        .collect()
}

/// The tool key that a waiver must name to lower a call of `tool` (issue
/// #3058, hub section 1.4).
///
/// - An imported tool ([`mcp_import::imported`]) has the [`mcp_key`] of its
///   live entry digest. A stale or demoted pair, and a pair with no entry,
///   have no key, so no waiver lowers them. A live digest that differs from
///   the digest of a waiver voids the waiver.
/// - Any other tool is compiled in. It has the [`native_key`] of its name.
///   A wrapper that forwards an adapter is another type, so it is
///   compiled-in code and keeps the key of its own name.
///
/// The model-turn activity reads the key once per call, beside the class.
#[must_use]
pub fn live_key(tool: &dyn Tool) -> Option<String> {
    mcp_import::imported(tool).map_or_else(|| Some(native_key(tool.name())), McpTool::key)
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

impl From<ReportSource> for WaiverSource {
    fn from(source: ReportSource) -> Self {
        match source {
            ReportSource::Run => Self::Run,
            ReportSource::Heartbeat => Self::Heartbeat,
            ReportSource::Followup => Self::Followup,
            ReportSource::Peer => Self::Peer,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use serde_json::{Value, json};

    use autumn_harvest::time::Timestamp;

    use super::{
        Waiver, WaiverSource, mandate_waivers, mcp_key, native_key, segment_waivers, waiver_live,
    };
    use crate::delivery::ReportSource;
    use crate::reversibility::Reversibility;
    use crate::reversibility::kernel::{Cell, Gated};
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

    /// Issue #3001. A segment keeps the known waivers whose sources hold
    /// its source, and then only those for a tool of its mandate. An
    /// `Unknown` waiver and an empty set of sources never pass.
    #[test]
    fn a_segment_keeps_the_waivers_of_its_source_and_its_mandate() {
        let run = decode(native()).expect("a native waiver decodes");
        let beat = decode(mcp()).expect("an mcp waiver decodes");
        let mut inert = run.clone();
        if let Waiver::Native { sources, .. } = &mut inert {
            sources.clear();
        }
        let mut odd = run.clone();
        if let Waiver::Native { sources, .. } = &mut odd {
            *sources = BTreeSet::from([WaiverSource::Unknown]);
        }
        let all = [run.clone(), beat.clone(), inert, odd, Waiver::Unknown];
        assert_eq!(
            segment_waivers(&all, WaiverSource::Run),
            Box::from([run.clone()])
        );
        assert_eq!(
            segment_waivers(&all, WaiverSource::Followup),
            Box::from([run.clone()])
        );
        assert_eq!(
            segment_waivers(&all, WaiverSource::Heartbeat),
            Box::from([beat.clone()])
        );
        assert!(segment_waivers(&all, WaiverSource::Peer).is_empty());
        assert!(segment_waivers(&all, WaiverSource::Unknown).is_empty());

        let tools = BTreeSet::from(["send".to_owned()]);
        assert_eq!(
            mandate_waivers(&[run.clone(), beat.clone()], Some(&tools)),
            Box::from([beat.clone()])
        );
        assert_eq!(
            mandate_waivers(&[run.clone(), beat.clone()], None),
            Box::from([run, beat])
        );
    }

    /// Hub 1.4. A waiver is live when `expires_at` is null or after the
    /// clock. An `Unknown` waiver is never live.
    #[test]
    fn a_waiver_is_live_until_its_expiry() {
        let now: Timestamp = "2027-01-02T03:04:05Z".parse().expect("the time parses");
        let never = decode(native()).expect("a native waiver decodes");
        assert!(waiver_live(&never, now));
        let expiring = decode(mcp()).expect("an mcp waiver decodes");
        let before: Timestamp = "2027-01-02T03:04:04Z".parse().expect("the time parses");
        assert!(waiver_live(&expiring, before));
        assert!(!waiver_live(&expiring, now), "the expiry is exclusive");
        assert!(!waiver_live(&Waiver::Unknown, before));
    }

    /// Issue #3058. A waiver matches only the live key that its own tool
    /// key equals, at its exact known cell. A native waiver never matches
    /// an imported key, and an mcp waiver never matches another digest.
    #[test]
    fn a_waiver_matches_only_its_own_key_and_cell() {
        let cell = Gated::Known(Cell {
            scope: ToolEffect::External,
            class: Reversibility::Irreversible,
        });
        let digest = "sha256:00ff";
        let mail = decode(mcp()).expect("an mcp waiver decodes");
        assert!(mail.matches(&mcp_key("mail", "send", digest), cell));
        assert!(!mail.matches(&mcp_key("mail", "send", "sha256:00fe"), cell));
        assert!(!mail.matches(&mcp_key("other", "send", digest), cell));
        assert!(!mail.matches(&native_key("send"), cell));
        assert!(!mail.matches(&mcp_key("mail", "send", digest), Gated::Top));
        let write = Gated::Known(Cell {
            scope: ToolEffect::Write,
            class: Reversibility::Irreversible,
        });
        assert!(!mail.matches(&mcp_key("mail", "send", digest), write));

        let native = decode(native()).expect("a native waiver decodes");
        assert!(native.matches(&native_key("swarm_post"), write));
        assert!(!native.matches(&mcp_key("mail", "swarm_post", digest), write));
        assert!(
            !native.matches("swarm_post", write),
            "a bare name is no key"
        );
        assert!(!Waiver::Unknown.matches(&native_key("swarm_post"), write));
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
