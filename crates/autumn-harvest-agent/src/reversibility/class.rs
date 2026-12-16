//! The reversibility axis, its basis, the class of a call and its residue.
//!
//! Section 1.1 of `docs/design/DESIGN-2972.md` holds every rule. Scope stays
//! [`ToolEffect`]. [`Reversibility`] is the second axis.

use serde::{Deserialize, Serialize};

use crate::tool::ToolEffect;

/// Whether the harness can take back the effect of a call.
///
/// The chain is `Clean < Residue < Irreversible`. [`Reversibility::rank`]
/// gives the order, because no wire enum derives `Ord`. `Irreversible` is
/// the default class of a tool that declares nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reversibility {
    /// The harness holds the undo: a before-image or a discard, a capture
    /// recorded before the call, and a guarded restore.
    Clean,
    /// The effect is compensable, and a typed [`Residue`] list remains.
    Residue,
    /// Nothing takes the effect back.
    Irreversible,
    /// A value that this binary does not know. It ranks above
    /// `Irreversible`, so it never lowers a class.
    #[serde(other)]
    Unknown,
}

impl Reversibility {
    /// The known values, from the least to the most severe class.
    pub const KNOWN: [Self; 3] = [Self::Clean, Self::Residue, Self::Irreversible];

    /// The place of the value in the chain. A higher rank is a more severe
    /// class. `Unknown` ranks highest, so it reads as top. The gate kernel
    /// reads it, and `formal/verus/src/agent_reversibility.rs` proves it.
    #[must_use]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Clean => 0,
            Self::Residue => 1,
            Self::Irreversible => 2,
            Self::Unknown => 3,
        }
    }

    /// The wire name, such as `clean`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::Residue => "residue",
            Self::Irreversible => "irreversible",
            Self::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for Reversibility {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The ground on which a class rests.
///
/// The trust order is `HarnessVerified < CapabilityDerived < Probed <
/// Declared`. [`Basis::trust_rank`] gives it. A lower rank is more trusted.
/// A basis names the ground of a class. It does not give the trust of a
/// role: the sealed [`Builtin`](super::Builtin) marker and a fixed list give
/// that trust.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Basis {
    /// The harness checked the class itself. Only a confined tool or a
    /// built-in on the fixed list gets it. An app tool never gets it.
    HarnessVerified,
    /// The class follows from a capability of the tool, such as the
    /// isolation and the network policy of a sandbox.
    CapabilityDerived,
    /// A probe found the class.
    Probed {
        /// A fixed identifier of the probe evidence, never remote text.
        evidence: String,
    },
    /// The tool declared the class, and nothing checked it.
    Declared,
    /// A basis that this binary does not know. It ranks as the least
    /// trusted basis.
    #[serde(other)]
    Unknown,
}

impl Basis {
    /// The place of the basis in the trust order. A lower rank is more
    /// trusted. `Unknown` ranks highest, so it reads as the least trusted.
    #[must_use]
    pub const fn trust_rank(&self) -> u8 {
        match self {
            Self::HarnessVerified => 0,
            Self::CapabilityDerived => 1,
            Self::Probed { .. } => 2,
            Self::Declared => 3,
            Self::Unknown => 4,
        }
    }
}

/// One typed residue that a `Residue` class leaves behind.
///
/// Each known variant holds a code. A code is a fixed identifier of the
/// tool, never remote text. Content delivered to a party outside the control
/// of the run is an irreversible effect, not a residue.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Residue {
    /// Another party could observe the effect before the compensation.
    Observation {
        /// The fixed code of the residue.
        code: String,
    },
    /// Another writer could act between the effect and the compensation.
    Interleaving {
        /// The fixed code of the residue.
        code: String,
    },
    /// A capture of the prior state remains after the compensation.
    Capture {
        /// The fixed code of the residue.
        code: String,
    },
    /// A capability that the effect granted remains for a time.
    Capability {
        /// The fixed code of the residue.
        code: String,
    },
    /// A side channel, such as a log line or a counter, keeps a trace.
    SideChannel {
        /// The fixed code of the residue.
        code: String,
    },
    /// A residue kind that this binary does not know.
    #[serde(other)]
    Unknown,
}

impl Residue {
    /// The fixed code of a known residue. `Unknown` holds no code.
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Observation { code }
            | Self::Interleaving { code }
            | Self::Capture { code }
            | Self::Capability { code }
            | Self::SideChannel { code } => Some(code),
            Self::Unknown => None,
        }
    }
}

/// The class of one call, as the harness records it at decision time.
///
/// The scope and the class form a product order with top
/// `(External, Irreversible)`. The bound of the call is `class`. The gate
/// and the kernel never read `declared`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CallClass {
    /// Who can see the change.
    pub scope: ToolEffect,
    /// The bound class at decision time, after the clamp and any demotion.
    pub class: Reversibility,
    /// The ground of the class.
    pub basis: Basis,
    /// The effective R eligibility. The harness sets it only for a built-in
    /// on the trusted R list. An app tool records `false`. An old payload
    /// decodes it as `false`, which reads as P.
    #[serde(default)]
    pub retriable: bool,
    /// Whether every effect lands in the workspace of the run, or dies with
    /// a microVM that has no network.
    pub confined: bool,
    /// The class that the tool declared, before the clamp and any demotion.
    /// `None` means that it equals `class`. Only the counters read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declared: Option<Reversibility>,
}

impl CallClass {
    /// A call class with no R eligibility, no confinement and no separate
    /// declared class.
    ///
    /// The type is `#[non_exhaustive]`, so a later field does not break a
    /// caller. Set a public field after the call to change it.
    #[must_use]
    pub const fn new(scope: ToolEffect, class: Reversibility, basis: Basis) -> Self {
        Self {
            scope,
            class,
            basis,
            retriable: false,
            confined: false,
            declared: None,
        }
    }
}
