//! The startup lint of the reversibility declarations (issue #2992).
//!
//! The lint reads the declarations of each app tool when the harness
//! registers it. It lists three findings, and it logs each one with
//! `tracing`. It changes no behaviour, and startup never fails.
//!
//! - [`Finding::Undeclared`]: the tool declares nothing that the harness can
//!   read, so it keeps the default `Irreversible` class.
//! - [`Finding::Clamped`]: the tool declares a class below `Irreversible`
//!   on a basis that is not `HarnessVerified`, and it does not compensate.
//!   Phase 3 lifts the clamp only for an undo that exists, so the harness
//!   reads such a class as `Irreversible` (issue #3052).
//! - [`Finding::UnsafeRetriable`]: the tool declares `retriable` but not
//!   `idempotent`, so the flag reads as `false`. This is an error.
//! - [`Finding::NoFenceCase`]: the tool declares a remote fence but gives
//!   no conformance case (issue #3040). Nothing then proves that its target
//!   enforces the fence atomically.
//!
//! A tool whose own sealed [`Builtin`](super::Builtin) marker binds is
//! skipped, because the table test pins each built-in. A wrapper that
//! forwards the marker of another tool is linted as an app tool.
//!
//! Section 5.2 of `docs/design/DESIGN-2972-0-types.md` and section 1.1 of
//! `docs/design/DESIGN-2972.md` hold the rules.

use std::sync::Arc;

use super::builtin::declared_class;
use super::class::Reversibility;
use super::kernel::{lift, remote_fence, verified};
use super::undo::Fence;
use crate::tool::Tool;

/// How much a [`Finding`] matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Severity {
    /// The tool works, but its declaration does not say what its author may
    /// mean. The harness logs it at `warn`.
    Warning,
    /// The declaration contradicts itself. The harness logs it at `error`.
    Error,
}

/// One defect in the declarations of a tool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Finding {
    /// The tool declares nothing that the harness can read.
    Undeclared,
    /// The clamp raises the declared class to `Irreversible`, because the
    /// harness holds no undo and the tool does not compensate.
    Clamped {
        /// The class that the tool declares.
        declared: Reversibility,
    },
    /// The tool declares `retriable` but not `idempotent`.
    UnsafeRetriable,
    /// The tool declares a remote fence but gives no conformance case
    /// (issue #3040).
    NoFenceCase {
        /// The fence that the tool declares.
        fence: Fence,
    },
}

impl Finding {
    /// How much the finding matters.
    #[must_use]
    pub const fn severity(self) -> Severity {
        match self {
            Self::Undeclared | Self::Clamped { .. } | Self::NoFenceCase { .. } => Severity::Warning,
            Self::UnsafeRetriable => Severity::Error,
        }
    }

    /// The stable name of the finding, such as `unsafe_retriable`.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Undeclared => "undeclared",
            Self::Clamped { .. } => "clamped",
            Self::UnsafeRetriable => "unsafe_retriable",
            Self::NoFenceCase { .. } => "no_fence_case",
        }
    }
}

/// One finding of the lint, with the name of its tool.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ToolLint {
    /// The name of the tool.
    pub tool: String,
    /// The defect.
    pub finding: Finding,
}

/// The findings of the startup lint for one tool, in a fixed order.
///
/// The order is [`Finding::Undeclared`], then [`Finding::Clamped`], then
/// [`Finding::UnsafeRetriable`], then [`Finding::NoFenceCase`]. A tool that
/// declares a remote fence is never undeclared. An undeclared tool has no
/// other finding.
///
/// The lint cannot see whether a tool overrides a method. So a tool that
/// returns each default value reads as undeclared, even when its author
/// means `Irreversible` and not idempotent. Declaring `idempotent` or
/// `retriable` ends the finding. A declared `Unknown` class is also
/// undeclared, because the gate reads it as the top cell.
#[must_use]
pub fn lint_tool(tool: &dyn Tool) -> Vec<ToolLint> {
    if tool
        .builtin()
        .and_then(|marker| marker.grant(tool))
        .is_some()
    {
        return Vec::new();
    }
    let class = declared_class(tool);
    let idempotent = tool.idempotent();
    let retriable = tool.retriable();
    let fence = tool.fence();
    let fenced = remote_fence(fence);
    let mut findings = Vec::new();
    let undeclared = !fenced
        && match class.class {
            Reversibility::Unknown => true,
            Reversibility::Irreversible => !idempotent && !retriable,
            Reversibility::Clean | Reversibility::Residue => false,
        };
    if undeclared {
        findings.push(Finding::Undeclared);
    } else if lift(class.class, verified(&class.basis), tool.compensates()) != class.class {
        findings.push(Finding::Clamped {
            declared: class.class,
        });
    }
    if retriable && !idempotent {
        findings.push(Finding::UnsafeRetriable);
    }
    if fenced && tool.fence_case().is_none() {
        findings.push(Finding::NoFenceCase { fence });
    }
    let name = tool.name();
    findings
        .into_iter()
        .map(|finding| ToolLint {
            tool: name.to_owned(),
            finding,
        })
        .collect()
}

/// The findings of the startup lint for each tool of `tools`, in order.
#[must_use]
pub fn startup_lint(tools: &[Arc<dyn Tool>]) -> Vec<ToolLint> {
    tools
        .iter()
        .flat_map(|tool| lint_tool(tool.as_ref()))
        .collect()
}

/// Log each finding of the startup lint for `tool` (issue #2992).
///
/// A warning logs at `warn`, and an error logs at `error`. The harness
/// keeps the tool either way, so startup never fails.
pub fn log_lint(tool: &dyn Tool) {
    for lint in lint_tool(tool) {
        let code = lint.finding.code();
        match lint.finding {
            Finding::Undeclared => tracing::warn!(
                tool = lint.tool.as_str(),
                code,
                "the tool declares no reversibility, so the harness reads it as irreversible"
            ),
            Finding::Clamped { declared } => tracing::warn!(
                tool = lint.tool.as_str(),
                code,
                declared = declared.as_str(),
                "the harness holds no undo for the declared class, so it reads the tool as irreversible"
            ),
            Finding::UnsafeRetriable => tracing::error!(
                tool = lint.tool.as_str(),
                code,
                "the tool declares retriable but not idempotent, so it reads as not retriable"
            ),
            Finding::NoFenceCase { fence } => tracing::warn!(
                tool = lint.tool.as_str(),
                code,
                fence = ?fence,
                "the tool declares a remote fence with no conformance case, so nothing proves that its target enforces it"
            ),
        }
    }
}
