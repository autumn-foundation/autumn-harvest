//! The undo of an imported call (issue #3062).
//!
//! Section 5.1 of `docs/design/DESIGN-2972-4-mcp.md` holds the rules. The
//! forward request records the digest of the entry that the decision saw
//! (issue #3061). An undo runs the inverse of that entry, so the harness
//! checks the entry again before the inverse runs.
//!
//! - [`check_undo`] compares three digests. These are the one that the
//!   forward recorded, the one that the token names in an `Inverse::Mcp`,
//!   and the live one of the tool. They must agree. A tool that is not an adapter
//!   has no live digest, so it refuses a forward or a token that names one.
//! - A mismatch demotes the pair that the forward recorded, when the adapter
//!   still pins it. A forward of another pin demotes nothing, because the
//!   live pin is a new decision of the operator, not the pair of the forward.
//! - [`undo_failed`] demotes the same pair after its inverse failed.
//! - Every demotion needs a recorded digest. Only a run where phase 3 acts
//!   records one, so a `Shadow` run demotes nothing (the mode rule of phase
//!   3).
//!
//! The harness reads these in the `agent_tool_compensate` activity. Live
//! undo, end compensation, the readback and the post-terminal
//! `agent_compensation` run each run that activity, so the check holds on
//! every path.

use super::adapter::{McpTool, imported};
use super::drift::{Drift, UndoFault};
use crate::reversibility::{CompensationStatus, Inverse};
use crate::tool::Tool;

/// Why the harness refuses the undo of a call before its inverse runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UndoRefusal {
    /// The pins of a stale pair could not be checked again, so the live
    /// entry is unknown. Nothing proves a change, so nothing is demoted and
    /// the token stays open.
    Unchecked,
    /// The entry is not the entry that the forward call recorded.
    Changed,
}

/// Check the entry digests of an undo by `tool` of a forward call that
/// recorded `recorded`, with the inverse `inverse` of its token.
///
/// The check passes when the recorded digest equals the live digest of
/// `tool`, and an `Inverse::Mcp` names the recorded digest too. A call with
/// no digest anywhere passes, so the undo of a native tool is unchanged.
///
/// Call it after the recheck of a stale pair. A pair that is still stale
/// gives [`UndoRefusal::Unchecked`] when the forward recorded its pin. A
/// demoted pair never applies its entry again, so it gives
/// [`UndoRefusal::Changed`] even when it is stale.
///
/// A mismatch demotes the pair that the forward recorded, with
/// [`UndoFault::Mismatch`], when the adapter still pins that entry.
///
/// # Errors
///
/// Returns the [`UndoRefusal`] that refuses the undo.
pub fn check_undo(
    tool: &dyn Tool,
    recorded: Option<&str>,
    inverse: &Inverse,
) -> Result<(), UndoRefusal> {
    let adapter = imported(tool);
    let named = match inverse {
        Inverse::Mcp { entry_digest, .. } => Some(entry_digest.as_str()),
        Inverse::Restore | Inverse::Discard | Inverse::Native { .. } | Inverse::Unknown => None,
    };
    let live = adapter.and_then(McpTool::entry_digest);
    if live == recorded && named.is_none_or(|named| Some(named) == recorded) {
        return Ok(());
    }
    if let Some(adapter) = adapter
        && recorded.is_some()
        && adapter.pinned_digest() == recorded
        && adapter.is_stale()
        && adapter.demotion().is_none()
    {
        return Err(UndoRefusal::Unchecked);
    }
    if let Some(adapter) = adapter {
        demote_recorded(adapter, recorded, UndoFault::Mismatch);
    }
    Err(UndoRefusal::Changed)
}

/// Demote the pair of `tool` after the inverse of a forward call that
/// recorded `recorded` failed.
///
/// Only an adapter that still pins the recorded entry demotes it. A wrapper,
/// a native tool and a forward with no digest demote nothing. Returns `true`
/// when the pair was not demoted before.
pub fn undo_failed(tool: &dyn Tool, recorded: Option<&str>) -> bool {
    imported(tool).is_some_and(|adapter| demote_recorded(adapter, recorded, UndoFault::Failed))
}

/// Whether a status that the tool returned is a failed inverse.
///
/// A refusal of the tool and an unknown end are failures: the inverse may
/// have acted, and it did not take the effect back. A success is no
/// failure. Neither is a status about the token, the target or the source:
/// `Expired`, `Conflict`, `Erased` and `Unsupported`. An authorization ask
/// is none either, because the tool asks before it acts.
pub const fn failed_status(status: &CompensationStatus) -> bool {
    matches!(
        status,
        CompensationStatus::Refused { .. } | CompensationStatus::InDoubt
    )
}

/// Demote the pair of `adapter` for `fault`, when it pins the entry of the
/// digest `recorded`. Returns `true` when the pair was not demoted before.
fn demote_recorded(adapter: &McpTool, recorded: Option<&str>, fault: UndoFault) -> bool {
    recorded.is_some() && adapter.pinned_digest() == recorded && adapter.demote(Drift::Undo(fault))
}
