//! The MCP export hints of a workflow (issue #3064).
//!
//! `#[workflow(mcp)]` publishes a workflow as a `start_{wf}` tool. Three
//! optional arguments describe that tool to an MCP client:
//! `reversibility`, `additive_only` and `idempotent`. [`McpHints`] carries
//! them on [`WorkflowInfo`](crate::WorkflowInfo).
//!
//! The core crate never reads these hints. They have no effect on execution,
//! history or replay. Only the MCP routes of `autumn-harvest-plugin` publish
//! them. Section 5.2 of `docs/design/DESIGN-2972-4-mcp.md` holds the rules.
//!
//! The three values are independent on purpose. A class does not prove
//! `additive_only`: a `clean` workflow can overwrite data and restore it. A
//! class does not prove `idempotent` either: a compensable workflow can
//! create a new object on each start. This matches the split of
//! `reversibility()` and `idempotent()` on an agent tool.

use std::fmt;

/// The reversibility class that a workflow declares for its MCP start tool.
///
/// The chain is `Clean < Residue < Irreversible`. The wire names match the
/// agent crate's `Reversibility`. A workflow cannot declare that enum's
/// `unknown` value, because `unknown` names a value that a binary cannot read.
///
/// A declared class is a claim of the workflow author. No analyser proves it.
/// So the class never lowers an MCP hint. The plugin publishes it only under
/// the vendor `_meta` key `io.autumn-harvest/reversibility`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum McpReversibility {
    /// The workflow can take back its effect exactly.
    Clean,
    /// The workflow can compensate its effect, and a residue remains.
    Residue,
    /// Nothing takes the effect of the workflow back.
    Irreversible,
}

impl McpReversibility {
    /// The declarable classes, from the least to the most severe.
    pub const KNOWN: [Self; 3] = [Self::Clean, Self::Residue, Self::Irreversible];

    /// The wire name, such as `clean`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::Residue => "residue",
            Self::Irreversible => "irreversible",
        }
    }

    /// Read a wire name. An unknown name gives `None`, `unknown` included.
    #[must_use]
    pub fn from_wire(name: &str) -> Option<Self> {
        Self::KNOWN.into_iter().find(|class| class.as_str() == name)
    }
}

impl fmt::Display for McpReversibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The MCP export hints of a workflow, set by `#[workflow(mcp)]` arguments.
///
/// [`McpHints::DEFAULT`] declares nothing. Then the start tool shows the
/// conservative MCP defaults: a destructive start that is not idempotent.
/// Each field can only make the published hints less conservative when the
/// author sets it explicitly.
///
/// The struct is `#[non_exhaustive]`. Build it from [`McpHints::DEFAULT`]
/// with the `with_*` methods, which are `const`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub struct McpHints {
    /// The declared class, from `reversibility = "residue"`. `None` means
    /// that the workflow declares no class, so no `_meta` class key is sent.
    pub reversibility: Option<McpReversibility>,
    /// From `additive_only`. A start never overwrites or deletes existing
    /// data. Only this field sets `destructiveHint: false`.
    pub additive_only: bool,
    /// From `idempotent`. A repeated start with the same input has no effect
    /// beyond the first start. Only this field sets `idempotentHint: true`.
    pub idempotent: bool,
}

impl McpHints {
    /// No class, not additive only and not idempotent.
    pub const DEFAULT: Self = Self {
        reversibility: None,
        additive_only: false,
        idempotent: false,
    };

    /// Declare the class of the workflow.
    #[must_use]
    pub const fn with_reversibility(mut self, class: McpReversibility) -> Self {
        self.reversibility = Some(class);
        self
    }

    /// Set whether a start only adds data.
    #[must_use]
    pub const fn with_additive_only(mut self, additive_only: bool) -> Self {
        self.additive_only = additive_only;
        self
    }

    /// Set whether a repeated start with the same input is idempotent.
    #[must_use]
    pub const fn with_idempotent(mut self, idempotent: bool) -> Self {
        self.idempotent = idempotent;
        self
    }

    /// Whether the hints declare nothing, which is [`McpHints::DEFAULT`].
    #[must_use]
    pub const fn is_default(&self) -> bool {
        self.reversibility.is_none() && !self.additive_only && !self.idempotent
    }
}

#[cfg(test)]
mod tests {
    use super::{McpHints, McpReversibility};

    #[test]
    fn the_default_declares_nothing() {
        assert_eq!(McpHints::DEFAULT, McpHints::default());
        assert!(McpHints::DEFAULT.is_default());
        assert_eq!(
            McpHints::DEFAULT,
            McpHints {
                reversibility: None,
                additive_only: false,
                idempotent: false,
            }
        );
    }

    #[test]
    fn each_builder_sets_only_its_own_field() {
        let class = McpHints::DEFAULT.with_reversibility(McpReversibility::Residue);
        assert_eq!(class.reversibility, Some(McpReversibility::Residue));
        assert!(!class.additive_only && !class.idempotent);

        let additive = McpHints::DEFAULT.with_additive_only(true);
        assert!(additive.additive_only);
        assert!(additive.reversibility.is_none() && !additive.idempotent);

        let idempotent = McpHints::DEFAULT.with_idempotent(true);
        assert!(idempotent.idempotent);
        assert!(idempotent.reversibility.is_none() && !idempotent.additive_only);

        assert!(McpHints::DEFAULT.with_idempotent(false).is_default());
    }

    #[test]
    fn the_wire_names_round_trip_and_refuse_unknown() {
        for class in McpReversibility::KNOWN {
            assert_eq!(McpReversibility::from_wire(class.as_str()), Some(class));
            assert_eq!(class.to_string(), class.as_str());
        }
        assert_eq!(McpReversibility::from_wire("unknown"), None);
        assert_eq!(McpReversibility::from_wire("Clean"), None);
        assert_eq!(McpReversibility::from_wire(""), None);
    }
}
