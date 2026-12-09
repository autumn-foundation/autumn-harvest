//! The reversibility counters of a run and of a durable agent (issues #2982
//! and #2989).
//!
//! Section 1.3 of `docs/design/DESIGN-2972.md` holds every rule. Phase 0
//! ships the types only, and no code adds to a count yet.
//!
//! - Each field is an integer count. A writer adds with `saturating_add`.
//! - Each field is skipped when it is zero, so an empty value encodes as
//!   `{}`. A missing field decodes as zero.
//! - The types have a fixed size. With every count at `u64::MAX`, the JSON
//!   of [`RevCounters`] stays under 8 KiB.
//! - No gate, kernel function or mode read takes a [`RevCounters`].
//! - A new count is a new field that is skipped when zero. No field is
//!   renamed or redefined.

use serde::{Deserialize, Serialize};

/// Whether `value` is 0. A serde skip predicate.
#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// The reversibility counters of a run tree, or of one life of a durable
/// agent.
///
/// The added-load counts are disjoint. A gated call adds to at most one of
/// `would_deny`, `speculative_refusals`, `would_ask`, `pivot_asks` and
/// `pending_gates`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct RevCounters {
    /// The calls of each cell and basis, keyed on the declared class.
    #[serde(skip_serializing_if = "BasisCells::is_empty")]
    pub calls: BasisCells,
    /// The subset of `calls` that ran while a person watched.
    #[serde(skip_serializing_if = "BasisCells::is_empty")]
    pub attended_calls: BasisCells,
    /// The calls whose table cell asks while the app layers allow. The key
    /// is the gate cell.
    #[serde(skip_serializing_if = "CellCounts::is_empty")]
    pub would_ask: CellCounts,
    /// The calls whose table cell denies while the app layers do not. The
    /// key is the gate cell.
    #[serde(skip_serializing_if = "CellCounts::is_empty")]
    pub would_deny: CellCounts,
    /// The calls that only the pivot rule asks for.
    #[serde(skip_serializing_if = "is_zero")]
    pub pivot_asks: u64,
    /// The calls that a speculative run refused, and the table did not
    /// deny.
    #[serde(skip_serializing_if = "is_zero")]
    pub speculative_refusals: u64,
    /// The violations that the run saw. It is observational, and the gate
    /// never reads it.
    #[serde(skip_serializing_if = "is_zero")]
    pub violations: u64,
    /// The opted-in model turns whose classes were missing.
    #[serde(skip_serializing_if = "is_zero")]
    pub unclassified_turns: u64,
    /// The opted-in outcomes from a worker that dropped the call bound.
    #[serde(skip_serializing_if = "is_zero")]
    pub unclassified_outcomes: u64,
    /// The steps whose calls the run cannot see: shadow fan-out siblings,
    /// durable peer asks and sweep draws.
    #[serde(skip_serializing_if = "is_zero")]
    pub opaque_steps: u64,
    /// The units that the run opened, the first one included.
    #[serde(skip_serializing_if = "is_zero")]
    pub units: u64,
    /// The run starts and durable op starts under `Shadow`.
    #[serde(skip_serializing_if = "is_zero")]
    pub shadow_starts: u64,
    /// The run starts and durable op starts under `Enforce`.
    #[serde(skip_serializing_if = "is_zero")]
    pub enforce_starts: u64,
    /// The calls that only the pending gate of phase 2 asks for.
    #[serde(skip_serializing_if = "is_zero")]
    pub pending_gates: u64,
    /// The unknown outcomes of each cause.
    #[serde(skip_serializing_if = "UnknownCounts::is_empty")]
    pub unknown: UnknownCounts,
}

impl RevCounters {
    /// Whether every count is zero.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// The counts of each cell, one set for each basis.
///
/// An unknown basis counts under `declared`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct BasisCells {
    /// The calls whose class the harness verified.
    #[serde(skip_serializing_if = "CellCounts::is_empty")]
    pub harness_verified: CellCounts,
    /// The calls whose class a capability gives.
    #[serde(skip_serializing_if = "CellCounts::is_empty")]
    pub capability_derived: CellCounts,
    /// The calls whose class a probe measured.
    #[serde(skip_serializing_if = "CellCounts::is_empty")]
    pub probed: CellCounts,
    /// The calls whose class the tool declared, or whose basis is unknown.
    #[serde(skip_serializing_if = "CellCounts::is_empty")]
    pub declared: CellCounts,
}

impl BasisCells {
    /// Whether every count is zero.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// The counts of the ten gate cells of the policy table.
///
/// A `ReadOnly` scope above `Clean` counts in the `internal` row, as the
/// gate folds it. An `Unknown` class counts as `irreversible`, and an
/// unknown tool counts as `external_irreversible`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct CellCounts {
    /// The cell `(ReadOnly, Clean)`.
    #[serde(skip_serializing_if = "is_zero")]
    pub read_only_clean: u64,
    /// The cell `(Internal, Clean)`.
    #[serde(skip_serializing_if = "is_zero")]
    pub internal_clean: u64,
    /// The cell `(Write, Clean)`.
    #[serde(skip_serializing_if = "is_zero")]
    pub write_clean: u64,
    /// The cell `(External, Clean)`.
    #[serde(skip_serializing_if = "is_zero")]
    pub external_clean: u64,
    /// The cell `(Internal, Residue)`.
    #[serde(skip_serializing_if = "is_zero")]
    pub internal_residue: u64,
    /// The cell `(Write, Residue)`.
    #[serde(skip_serializing_if = "is_zero")]
    pub write_residue: u64,
    /// The cell `(External, Residue)`.
    #[serde(skip_serializing_if = "is_zero")]
    pub external_residue: u64,
    /// The cell `(Internal, Irreversible)`.
    #[serde(skip_serializing_if = "is_zero")]
    pub internal_irreversible: u64,
    /// The cell `(Write, Irreversible)`.
    #[serde(skip_serializing_if = "is_zero")]
    pub write_irreversible: u64,
    /// The cell `(External, Irreversible)`.
    #[serde(skip_serializing_if = "is_zero")]
    pub external_irreversible: u64,
}

impl CellCounts {
    /// Whether every count is zero.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// The unknown outcomes of each cause. Phase 2 of issue #2972 first fills
/// it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct UnknownCounts {
    /// The calls that passed their deadline.
    #[serde(skip_serializing_if = "is_zero")]
    pub timeout: u64,
    /// The calls whose tool returned an error after it may have acted.
    #[serde(skip_serializing_if = "is_zero")]
    pub tool_error: u64,
    /// The calls whose activity started again.
    #[serde(skip_serializing_if = "is_zero")]
    pub rerun: u64,
    /// The calls that an interrupt cancelled while they ran.
    #[serde(skip_serializing_if = "is_zero")]
    pub interrupted: u64,
    /// The calls of a cause that this binary does not know.
    #[serde(skip_serializing_if = "is_zero")]
    pub other: u64,
}

impl UnknownCounts {
    /// Whether every count is zero.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{BasisCells, CellCounts, RevCounters, UnknownCounts};

    fn full_cells() -> CellCounts {
        CellCounts {
            read_only_clean: u64::MAX,
            internal_clean: u64::MAX,
            write_clean: u64::MAX,
            external_clean: u64::MAX,
            internal_residue: u64::MAX,
            write_residue: u64::MAX,
            external_residue: u64::MAX,
            internal_irreversible: u64::MAX,
            write_irreversible: u64::MAX,
            external_irreversible: u64::MAX,
        }
    }

    fn full_basis() -> BasisCells {
        BasisCells {
            harness_verified: full_cells(),
            capability_derived: full_cells(),
            probed: full_cells(),
            declared: full_cells(),
        }
    }

    fn full() -> RevCounters {
        RevCounters {
            calls: full_basis(),
            attended_calls: full_basis(),
            would_ask: full_cells(),
            would_deny: full_cells(),
            pivot_asks: u64::MAX,
            speculative_refusals: u64::MAX,
            violations: u64::MAX,
            unclassified_turns: u64::MAX,
            unclassified_outcomes: u64::MAX,
            opaque_steps: u64::MAX,
            units: u64::MAX,
            shadow_starts: u64::MAX,
            enforce_starts: u64::MAX,
            pending_gates: u64::MAX,
            unknown: UnknownCounts {
                timeout: u64::MAX,
                tool_error: u64::MAX,
                rerun: u64::MAX,
                interrupted: u64::MAX,
                other: u64::MAX,
            },
        }
    }

    /// The number of integer leaves in `value`.
    fn leaves(value: &Value) -> usize {
        match value {
            Value::Object(map) => map.values().map(leaves).sum(),
            Value::Number(_) => 1,
            _ => 0,
        }
    }

    #[test]
    fn empty_counters_encode_as_an_empty_object() {
        let empty = RevCounters::default();
        assert!(empty.is_empty());
        assert_eq!(
            serde_json::to_string(&Some(empty)).expect("the counters encode"),
            "{}"
        );
        let decoded: RevCounters = serde_json::from_value(json!({})).expect("{} decodes");
        assert_eq!(decoded, empty);

        let one = RevCounters {
            units: 1,
            calls: BasisCells {
                declared: CellCounts {
                    write_irreversible: 2,
                    ..CellCounts::default()
                },
                ..BasisCells::default()
            },
            ..RevCounters::default()
        };
        assert!(!one.is_empty());
        let wire = serde_json::to_value(one).expect("the counters encode");
        assert_eq!(
            wire,
            json!({"calls": {"declared": {"write_irreversible": 2}}, "units": 1})
        );
        assert_eq!(
            serde_json::from_value::<RevCounters>(wire).expect("the counters decode"),
            one
        );
    }

    #[test]
    fn every_count_at_its_maximum_encodes_under_8_kib() {
        let full = full();
        let wire = serde_json::to_string(&full).expect("the counters encode");
        assert!(wire.len() < 8 * 1024, "{} bytes", wire.len());
        let value: Value = serde_json::from_str(&wire).expect("the JSON parses");
        // 10 cell sets of 10 cells, 10 scalar counts and 5 unknown causes.
        assert_eq!(leaves(&value), 10 * 10 + 10 + 5);
        assert_eq!(
            serde_json::from_value::<RevCounters>(value).expect("the counters decode"),
            full
        );
    }

    #[test]
    fn an_unknown_count_is_ignored_by_an_older_reader() {
        let later = json!({"units": 3, "future_count": 9, "unknown": {"future_cause": 1}});
        let counters: RevCounters = serde_json::from_value(later).expect("the counters decode");
        assert_eq!(
            counters,
            RevCounters {
                units: 3,
                ..RevCounters::default()
            }
        );
    }
}
