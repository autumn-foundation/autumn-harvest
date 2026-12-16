//! The reversibility counters of a run and of a durable agent (issues #2982
//! and #2989).
//!
//! Section 1.3 of `docs/design/DESIGN-2972.md` holds every rule. Phase 0
//! ships the types. Issue #2998 carries them in the run tree, the report
//! and the state of a durable agent, and counts each recorded call class.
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

use super::kernel::{Gate, Gated};
use super::{Basis, CallClass, RevMode, Reversibility, UnknownCause};
use crate::tool::ToolEffect;

/// Whether `value` is 0. A serde skip predicate.
#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// The reversibility counters of a run tree, or of one life of a durable
/// agent.
///
/// The added-load counts are disjoint. A gated call adds to at most one of
/// `would_deny`, `speculative_refusals`, `receiver_refusals`, `would_ask`,
/// `pivot_asks` and `pending_gates`.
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
    /// The calls that the receiver rule of a read-only mandate refused,
    /// and that the table and the speculative rule did not (issue #2994).
    #[serde(skip_serializing_if = "is_zero")]
    pub receiver_refusals: u64,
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
    /// The operator clears that removed a demotion (issue #2996). It is
    /// observational, not added load.
    #[serde(skip_serializing_if = "is_zero")]
    pub demotions_cleared: u64,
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

    /// Add every count of `other` to this value, with `saturating_add`.
    ///
    /// The merge names each field and uses no `..`. So a new field does
    /// not compile until it merges.
    pub const fn merge(&mut self, other: &Self) {
        let Self {
            calls,
            attended_calls,
            would_ask,
            would_deny,
            pivot_asks,
            speculative_refusals,
            receiver_refusals,
            violations,
            unclassified_turns,
            unclassified_outcomes,
            opaque_steps,
            units,
            shadow_starts,
            enforce_starts,
            demotions_cleared,
            pending_gates,
            unknown,
        } = other;
        self.calls.merge(calls);
        self.attended_calls.merge(attended_calls);
        self.would_ask.merge(would_ask);
        self.would_deny.merge(would_deny);
        add(&mut self.pivot_asks, *pivot_asks);
        add(&mut self.speculative_refusals, *speculative_refusals);
        add(&mut self.receiver_refusals, *receiver_refusals);
        add(&mut self.violations, *violations);
        add(&mut self.unclassified_turns, *unclassified_turns);
        add(&mut self.unclassified_outcomes, *unclassified_outcomes);
        add(&mut self.opaque_steps, *opaque_steps);
        add(&mut self.units, *units);
        add(&mut self.shadow_starts, *shadow_starts);
        add(&mut self.enforce_starts, *enforce_starts);
        add(&mut self.demotions_cleared, *demotions_cleared);
        add(&mut self.pending_gates, *pending_gates);
        self.unknown.merge(unknown);
    }

    /// Count one call by its recorded class (issue #2998). `None` is an
    /// unknown tool.
    ///
    /// The call counts in `calls` at its declared class, its scope and its
    /// basis. An attended call also counts in `attended_calls`. The cell
    /// folds as the gate folds it, and an unknown tool counts at
    /// `external_irreversible` under `declared`.
    pub(crate) fn add_call(&mut self, class: Option<&CallClass>, attended: bool) {
        let (basis, scope, declared) = class.map_or(
            (
                &Basis::Unknown,
                ToolEffect::External,
                Reversibility::Unknown,
            ),
            |call| (&call.basis, call.scope, call.declared.unwrap_or(call.class)),
        );
        self.calls.cells_mut(basis).add(scope, declared);
        if attended {
            self.attended_calls.cells_mut(basis).add(scope, declared);
        }
    }

    /// Count one run start or durable op start under `mode` (issue #3009).
    /// `Off` and `Unknown` count nothing.
    pub(crate) const fn add_start(&mut self, mode: RevMode) {
        match mode {
            RevMode::Shadow => add(&mut self.shadow_starts, 1),
            RevMode::Enforce => add(&mut self.enforce_starts, 1),
            RevMode::Off | RevMode::Unknown => {}
        }
    }

    /// Count the added load of a table term at its gate cell (issue
    /// #2999).
    ///
    /// The caller passes a term only when it is stricter than the app
    /// layers. An Ask counts in `would_ask`, and a Deny in `would_deny`. A
    /// call adds to at most one count, so the added-load counts stay
    /// disjoint. [`Gated::Top`] counts at `external_irreversible`.
    pub(crate) const fn add_load(&mut self, term: Gate, cell: Gated) {
        let counts = match term {
            Gate::Allow => return,
            Gate::Ask => &mut self.would_ask,
            Gate::Deny => &mut self.would_deny,
        };
        match cell {
            Gated::Known(cell) => counts.add(cell.scope, cell.class),
            Gated::Top => counts.add(ToolEffect::External, Reversibility::Irreversible),
        }
    }
}

/// Add `by` to `count`, with `saturating_add`.
const fn add(count: &mut u64, by: u64) {
    *count = count.saturating_add(by);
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

    /// The cells of `basis`. An unknown basis reads as `declared`.
    const fn cells_mut(&mut self, basis: &Basis) -> &mut CellCounts {
        match basis {
            Basis::HarnessVerified => &mut self.harness_verified,
            Basis::CapabilityDerived => &mut self.capability_derived,
            Basis::Probed { .. } => &mut self.probed,
            Basis::Declared | Basis::Unknown => &mut self.declared,
        }
    }

    /// Add every count of `other`, with `saturating_add`.
    const fn merge(&mut self, other: &Self) {
        let Self {
            harness_verified,
            capability_derived,
            probed,
            declared,
        } = other;
        self.harness_verified.merge(harness_verified);
        self.capability_derived.merge(capability_derived);
        self.probed.merge(probed);
        self.declared.merge(declared);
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

    /// Add one to the cell `(scope, class)`, folded as the gate folds it.
    ///
    /// An `Unknown` class counts as `Irreversible`. A `ReadOnly` scope
    /// above `Clean` counts in the `Internal` row.
    const fn add(&mut self, scope: ToolEffect, class: Reversibility) {
        let slot = match (scope, class) {
            (ToolEffect::ReadOnly, Reversibility::Clean) => &mut self.read_only_clean,
            (ToolEffect::Internal, Reversibility::Clean) => &mut self.internal_clean,
            (ToolEffect::Write, Reversibility::Clean) => &mut self.write_clean,
            (ToolEffect::External, Reversibility::Clean) => &mut self.external_clean,
            (ToolEffect::ReadOnly | ToolEffect::Internal, Reversibility::Residue) => {
                &mut self.internal_residue
            }
            (ToolEffect::Write, Reversibility::Residue) => &mut self.write_residue,
            (ToolEffect::External, Reversibility::Residue) => &mut self.external_residue,
            (
                ToolEffect::ReadOnly | ToolEffect::Internal,
                Reversibility::Irreversible | Reversibility::Unknown,
            ) => &mut self.internal_irreversible,
            (ToolEffect::Write, Reversibility::Irreversible | Reversibility::Unknown) => {
                &mut self.write_irreversible
            }
            (ToolEffect::External, Reversibility::Irreversible | Reversibility::Unknown) => {
                &mut self.external_irreversible
            }
        };
        add(slot, 1);
    }

    /// Add every count of `other`, with `saturating_add`.
    const fn merge(&mut self, other: &Self) {
        let Self {
            read_only_clean,
            internal_clean,
            write_clean,
            external_clean,
            internal_residue,
            write_residue,
            external_residue,
            internal_irreversible,
            write_irreversible,
            external_irreversible,
        } = other;
        add(&mut self.read_only_clean, *read_only_clean);
        add(&mut self.internal_clean, *internal_clean);
        add(&mut self.write_clean, *write_clean);
        add(&mut self.external_clean, *external_clean);
        add(&mut self.internal_residue, *internal_residue);
        add(&mut self.write_residue, *write_residue);
        add(&mut self.external_residue, *external_residue);
        add(&mut self.internal_irreversible, *internal_irreversible);
        add(&mut self.write_irreversible, *write_irreversible);
        add(&mut self.external_irreversible, *external_irreversible);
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

    /// Count one unknown outcome of `cause` (issue #3028).
    pub(crate) const fn add(&mut self, cause: UnknownCause) {
        let slot = match cause {
            UnknownCause::Timeout => &mut self.timeout,
            UnknownCause::ToolError => &mut self.tool_error,
            UnknownCause::Rerun => &mut self.rerun,
            UnknownCause::Interrupted => &mut self.interrupted,
            UnknownCause::Other => &mut self.other,
        };
        add(slot, 1);
    }

    /// Add every count of `other`, with `saturating_add`.
    const fn merge(&mut self, other: &Self) {
        let Self {
            timeout,
            tool_error,
            rerun,
            interrupted,
            other,
        } = other;
        add(&mut self.timeout, *timeout);
        add(&mut self.tool_error, *tool_error);
        add(&mut self.rerun, *rerun);
        add(&mut self.interrupted, *interrupted);
        add(&mut self.other, *other);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{BasisCells, CellCounts, RevCounters, UnknownCounts};
    use crate::reversibility::{Basis, CallClass, Reversibility};
    use crate::tool::ToolEffect;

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
            receiver_refusals: u64::MAX,
            violations: u64::MAX,
            unclassified_turns: u64::MAX,
            unclassified_outcomes: u64::MAX,
            opaque_steps: u64::MAX,
            units: u64::MAX,
            shadow_starts: u64::MAX,
            enforce_starts: u64::MAX,
            demotions_cleared: u64::MAX,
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
        // 10 cell sets of 10 cells, 12 scalar counts and 5 unknown causes.
        assert_eq!(leaves(&value), 10 * 10 + 12 + 5);
        assert_eq!(
            serde_json::from_value::<RevCounters>(value).expect("the counters decode"),
            full
        );
    }

    fn class(scope: ToolEffect, class: Reversibility, basis: Basis) -> CallClass {
        CallClass::new(scope, class, basis)
    }

    /// The fold of a class to its cells, deferred from phase 0 to issue
    /// #2998. Each case names the cell that the hub wire shapes give.
    #[test]
    fn a_call_counts_at_its_declared_cell_and_basis() {
        use ToolEffect::{External, Internal, ReadOnly, Write};
        let probed = || Basis::Probed {
            evidence: "probe-1".to_owned(),
        };
        let cases: Vec<(Option<CallClass>, &str, &str)> = vec![
            (
                Some(class(
                    ReadOnly,
                    Reversibility::Clean,
                    Basis::HarnessVerified,
                )),
                "harness_verified",
                "read_only_clean",
            ),
            // `ReadOnly` above `Clean` counts in the `internal` row.
            (
                Some(class(ReadOnly, Reversibility::Residue, Basis::Declared)),
                "declared",
                "internal_residue",
            ),
            (
                Some(class(ReadOnly, Reversibility::Irreversible, probed())),
                "probed",
                "internal_irreversible",
            ),
            // An `Unknown` class counts as `irreversible`.
            (
                Some(class(
                    Write,
                    Reversibility::Unknown,
                    Basis::CapabilityDerived,
                )),
                "capability_derived",
                "write_irreversible",
            ),
            (
                Some(class(ReadOnly, Reversibility::Unknown, Basis::Declared)),
                "declared",
                "internal_irreversible",
            ),
            // An unknown basis counts under `declared`.
            (
                Some(class(Internal, Reversibility::Clean, Basis::Unknown)),
                "declared",
                "internal_clean",
            ),
            (
                Some(class(External, Reversibility::Residue, Basis::Declared)),
                "declared",
                "external_residue",
            ),
            // An unknown tool counts as `external_irreversible`.
            (None, "declared", "external_irreversible"),
        ];
        for (call, basis, cell) in cases {
            let mut counters = RevCounters::default();
            counters.add_call(call.as_ref(), false);
            assert_eq!(
                serde_json::to_value(counters).expect("the counters encode"),
                json!({"calls": {basis: {cell: 1}}}),
                "{call:?}"
            );
        }
    }

    /// `calls` keys on the declared class, not on the clamped bound. A
    /// class with no `declared` counts at `class`. An attended call also
    /// counts in `attended_calls`.
    #[test]
    fn a_call_counts_at_the_class_that_it_declared() {
        let mut clamped = class(
            ToolEffect::Write,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        clamped.declared = Some(Reversibility::Clean);
        let plain = class(ToolEffect::Write, Reversibility::Residue, Basis::Declared);
        let mut counters = RevCounters::default();
        counters.add_call(Some(&clamped), true);
        counters.add_call(Some(&plain), false);
        counters.add_call(Some(&plain), true);
        assert_eq!(
            serde_json::to_value(counters).expect("the counters encode"),
            json!({
                "calls": {"declared": {"write_clean": 1, "write_residue": 2}},
                "attended_calls": {"declared": {"write_clean": 1, "write_residue": 1}},
            })
        );
    }

    /// A merge adds each count with `saturating_add`. An empty side
    /// changes nothing.
    #[test]
    fn a_merge_adds_every_count_and_saturates() {
        let full = full();
        let mut one = RevCounters::default();
        one.merge(&full);
        assert_eq!(one, full);
        one.merge(&full);
        assert_eq!(one, full, "each count saturates");
        one.merge(&RevCounters::default());
        assert_eq!(one, full);

        let mut sum = RevCounters {
            units: 2,
            receiver_refusals: 1,
            ..RevCounters::default()
        };
        sum.add_call(None, true);
        let mut other = RevCounters {
            units: 3,
            demotions_cleared: 4,
            unknown: UnknownCounts {
                timeout: 5,
                ..UnknownCounts::default()
            },
            ..RevCounters::default()
        };
        other.add_call(None, false);
        sum.merge(&other);
        assert_eq!(
            serde_json::to_value(sum).expect("the counters encode"),
            json!({
                "calls": {"declared": {"external_irreversible": 2}},
                "attended_calls": {"declared": {"external_irreversible": 1}},
                "receiver_refusals": 1,
                "units": 5,
                "demotions_cleared": 4,
                "unknown": {"timeout": 5},
            })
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
