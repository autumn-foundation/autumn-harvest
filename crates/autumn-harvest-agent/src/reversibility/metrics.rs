//! The reversibility metrics of a run tree (issue #3009).
//!
//! Section 1.3 of `docs/design/DESIGN-2972.md` names each metric, its labels
//! and its emit point.
//!
//! - Workflow code emits once at the end of each run tree. An `agent_loop`
//!   run emits at the exits of `drive`. A durable op emits before
//!   `fold_segment`.
//! - A durable op also emits its `start` and `demotion_cleared` counts when
//!   it opens, because they count before its tree exists. A strategy op
//!   has no tree, so it emits its opaque step after its draws.
//! - Each emit is a delta. A tree starts empty for each run and each op,
//!   and a fan-out child emits its own tree.
//! - The emit sends only non-zero counts, and nothing when the mode is
//!   `Off`. The durable replay check of the engine gates it, so a replay
//!   sends nothing.
//! - [`samples`] destructures each count type with no `..`. So a new field
//!   does not compile until it maps to a metric or names its owner.
//! - Metrics are at least once, as `ctx.metrics()` is. The reports hold the
//!   exact counts.

use autumn_harvest::WorkflowContext;

use super::{BasisCells, CellCounts, RevCounters, RevMode, Reversibility, UnknownCounts};
use crate::tool::ToolEffect;

/// The events `kind` of the run starts and the durable op starts.
pub const KIND_START: &str = "start";
/// The events `kind` of each unit that a run opened.
pub const KIND_UNIT_OPENED: &str = "unit_opened";
/// The events `kind` of each call that only the pivot rule asks for.
pub const KIND_PIVOT_ASK: &str = "pivot_ask";
/// The events `kind` of each call that a speculative run refused.
pub const KIND_SPECULATIVE_REFUSAL: &str = "speculative_refusal";
/// The events `kind` of each class violation.
pub const KIND_VIOLATION: &str = "violation";
/// The events `kind` of each opted-in model turn with no classes.
pub const KIND_UNCLASSIFIED_TURN: &str = "unclassified_turn";
/// The events `kind` of each opted-in outcome with no class.
pub const KIND_UNCLASSIFIED_OUTCOME: &str = "unclassified_outcome";
/// The events `kind` of each step whose calls the run cannot see.
pub const KIND_OPAQUE_STEP: &str = "opaque_step";
/// The events `kind` of each call that the receiver rule refused.
pub const KIND_RECEIVER_REFUSAL: &str = "receiver_refusal";
/// The events `kind` of each operator clear that removed a demotion.
pub const KIND_DEMOTION_CLEARED: &str = "demotion_cleared";
/// The events `kind` of each call that only the pending gate asks for
/// (issue #3028).
pub const KIND_PENDING_GATE: &str = "pending_gate";

/// One non-zero sample of the reversibility metrics.
///
/// Every label value is a `&'static str` from a closed set. No sample holds
/// a tool name, an agent kind, a tenant or a run id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sample {
    /// `harvest.agent.reversibility.calls`, at the declared class.
    Calls {
        mode: &'static str,
        scope: &'static str,
        class: &'static str,
        basis: &'static str,
        count: u64,
    },
    /// `harvest.agent.reversibility.would_ask`, at the gate cell.
    WouldAsk {
        mode: &'static str,
        scope: &'static str,
        class: &'static str,
        count: u64,
    },
    /// `harvest.agent.reversibility.would_deny`, at the gate cell.
    WouldDeny {
        mode: &'static str,
        scope: &'static str,
        class: &'static str,
        count: u64,
    },
    /// `harvest.agent.reversibility.events`.
    Event {
        mode: &'static str,
        kind: &'static str,
        count: u64,
    },
    /// `harvest.agent.reversibility.unknown_outcomes`, by the cause of the
    /// outcome (issue #3028).
    UnknownOutcomes {
        mode: &'static str,
        reason: &'static str,
        count: u64,
    },
}

/// The `mode` label of `mode`. `Off` and `Unknown` have none, so they emit
/// nothing.
pub const fn mode_label(mode: RevMode) -> Option<&'static str> {
    match mode {
        RevMode::Shadow => Some("shadow"),
        RevMode::Enforce => Some("enforce"),
        RevMode::Off | RevMode::Unknown => None,
    }
}

/// The ten cells of `cells`, each with its scope, its class and its count.
const fn cells(cells: &CellCounts) -> [(ToolEffect, Reversibility, u64); 10] {
    let CellCounts {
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
    } = *cells;
    [
        (ToolEffect::ReadOnly, Reversibility::Clean, read_only_clean),
        (ToolEffect::Internal, Reversibility::Clean, internal_clean),
        (ToolEffect::Write, Reversibility::Clean, write_clean),
        (ToolEffect::External, Reversibility::Clean, external_clean),
        (
            ToolEffect::Internal,
            Reversibility::Residue,
            internal_residue,
        ),
        (ToolEffect::Write, Reversibility::Residue, write_residue),
        (
            ToolEffect::External,
            Reversibility::Residue,
            external_residue,
        ),
        (
            ToolEffect::Internal,
            Reversibility::Irreversible,
            internal_irreversible,
        ),
        (
            ToolEffect::Write,
            Reversibility::Irreversible,
            write_irreversible,
        ),
        (
            ToolEffect::External,
            Reversibility::Irreversible,
            external_irreversible,
        ),
    ]
}

/// The four bases of `calls`, each with its `basis` label.
const fn bases(calls: &BasisCells) -> [(&'static str, &CellCounts); 4] {
    let BasisCells {
        harness_verified,
        capability_derived,
        probed,
        declared,
    } = calls;
    [
        ("harness_verified", harness_verified),
        ("capability_derived", capability_derived),
        ("probed", probed),
        ("declared", declared),
    ]
}

/// The five causes of `unknown`, each with its `reason` label. The label
/// is the wire name of the cause.
const fn causes(unknown: &UnknownCounts) -> [(&'static str, u64); 5] {
    let UnknownCounts {
        timeout,
        tool_error,
        rerun,
        interrupted,
        other,
    } = *unknown;
    [
        ("timeout", timeout),
        ("tool_error", tool_error),
        ("rerun", rerun),
        ("interrupted", interrupted),
        ("other", other),
    ]
}

/// The non-zero samples of `rev` under `mode`. `Off` and `Unknown` give
/// none.
///
/// A start count carries the mode that it counts, whatever `mode` is.
/// `attended_calls` stays in the reports only. `pending_gates` maps to the
/// `pending_gate` kind. `unknown` maps to
/// `harvest.agent.reversibility.unknown_outcomes` (issue #3028).
pub fn samples(mode: RevMode, rev: &RevCounters) -> Vec<Sample> {
    let Some(mode) = mode_label(mode) else {
        return Vec::new();
    };
    let RevCounters {
        calls,
        attended_calls: _,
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
    } = *rev;
    let mut out = Vec::new();
    for (basis, counts) in bases(&calls) {
        for (scope, class, count) in cells(counts) {
            out.push(Sample::Calls {
                mode,
                scope: scope.as_str(),
                class: class.as_str(),
                basis,
                count,
            });
        }
    }
    for (scope, class, count) in cells(&would_ask) {
        let (scope, class) = (scope.as_str(), class.as_str());
        out.push(Sample::WouldAsk {
            mode,
            scope,
            class,
            count,
        });
    }
    for (scope, class, count) in cells(&would_deny) {
        let (scope, class) = (scope.as_str(), class.as_str());
        out.push(Sample::WouldDeny {
            mode,
            scope,
            class,
            count,
        });
    }
    let events = [
        ("shadow", KIND_START, shadow_starts),
        ("enforce", KIND_START, enforce_starts),
        (mode, KIND_UNIT_OPENED, units),
        (mode, KIND_PIVOT_ASK, pivot_asks),
        (mode, KIND_SPECULATIVE_REFUSAL, speculative_refusals),
        (mode, KIND_VIOLATION, violations),
        (mode, KIND_UNCLASSIFIED_TURN, unclassified_turns),
        (mode, KIND_UNCLASSIFIED_OUTCOME, unclassified_outcomes),
        (mode, KIND_OPAQUE_STEP, opaque_steps),
        (mode, KIND_RECEIVER_REFUSAL, receiver_refusals),
        (mode, KIND_DEMOTION_CLEARED, demotions_cleared),
        (mode, KIND_PENDING_GATE, pending_gates),
    ];
    for (mode, kind, count) in events {
        out.push(Sample::Event { mode, kind, count });
    }
    for (reason, count) in causes(&unknown) {
        out.push(Sample::UnknownOutcomes {
            mode,
            reason,
            count,
        });
    }
    out.retain(|sample| sample.count() > 0);
    out
}

impl Sample {
    /// The count of the sample.
    const fn count(&self) -> u64 {
        match *self {
            Self::Calls { count, .. }
            | Self::WouldAsk { count, .. }
            | Self::WouldDeny { count, .. }
            | Self::Event { count, .. }
            | Self::UnknownOutcomes { count, .. } => count,
        }
    }
}

/// Emit the counts of `rev` under `mode`, once.
///
/// It sends nothing when the mode is `Off`, when every count is zero, or
/// when the cycle replays. So a run with no opt-in reads no replay
/// position.
pub fn emit(ctx: &WorkflowContext, mode: RevMode, rev: &RevCounters) {
    if mode_label(mode).is_none() || rev.is_empty() {
        return;
    }
    let metrics = ctx.agent_reversibility_metrics();
    if !metrics.is_live() {
        return;
    }
    for sample in samples(mode, rev) {
        match sample {
            Sample::Calls {
                mode,
                scope,
                class,
                basis,
                count,
            } => metrics.calls(mode, scope, class, basis, count),
            Sample::WouldAsk {
                mode,
                scope,
                class,
                count,
            } => metrics.would_ask(mode, scope, class, count),
            Sample::WouldDeny {
                mode,
                scope,
                class,
                count,
            } => metrics.would_deny(mode, scope, class, count),
            Sample::Event { mode, kind, count } => metrics.event(mode, kind, count),
            Sample::UnknownOutcomes {
                mode,
                reason,
                count,
            } => metrics.unknown_outcomes(mode, reason, count),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Counters with one count in every field that maps to a metric.
    fn every_count() -> RevCounters {
        serde_json::from_value(serde_json::json!({
            "calls": {"probed": {"read_only_clean": 2}, "declared": {"external_irreversible": 1}},
            "attended_calls": {"declared": {"external_irreversible": 1}},
            "would_ask": {"write_residue": 3},
            "would_deny": {"external_clean": 4},
            "pivot_asks": 5,
            "speculative_refusals": 6,
            "receiver_refusals": 7,
            "violations": 8,
            "unclassified_turns": 9,
            "unclassified_outcomes": 10,
            "opaque_steps": 11,
            "units": 12,
            "shadow_starts": 13,
            "enforce_starts": 14,
            "demotions_cleared": 15,
            "pending_gates": 16,
            "unknown": {"timeout": 17, "tool_error": 18, "rerun": 19, "interrupted": 20, "other": 21},
        }))
        .unwrap()
    }

    #[test]
    fn off_and_an_unknown_mode_give_no_sample() {
        assert_eq!(samples(RevMode::Off, &every_count()), Vec::new());
        assert_eq!(samples(RevMode::Unknown, &every_count()), Vec::new());
        assert_eq!(
            samples(RevMode::Shadow, &RevCounters::default()),
            Vec::new()
        );
    }

    #[test]
    fn each_count_maps_to_one_sample_with_closed_labels() {
        let shadow = "shadow";
        let event = |mode, kind, count| Sample::Event { mode, kind, count };
        let unknown = |mode, reason, count| Sample::UnknownOutcomes {
            mode,
            reason,
            count,
        };
        let expected = vec![
            Sample::Calls {
                mode: shadow,
                scope: "read_only",
                class: "clean",
                basis: "probed",
                count: 2,
            },
            Sample::Calls {
                mode: shadow,
                scope: "external",
                class: "irreversible",
                basis: "declared",
                count: 1,
            },
            Sample::WouldAsk {
                mode: shadow,
                scope: "write",
                class: "residue",
                count: 3,
            },
            Sample::WouldDeny {
                mode: shadow,
                scope: "external",
                class: "clean",
                count: 4,
            },
            event("shadow", KIND_START, 13),
            event("enforce", KIND_START, 14),
            event(shadow, KIND_UNIT_OPENED, 12),
            event(shadow, KIND_PIVOT_ASK, 5),
            event(shadow, KIND_SPECULATIVE_REFUSAL, 6),
            event(shadow, KIND_VIOLATION, 8),
            event(shadow, KIND_UNCLASSIFIED_TURN, 9),
            event(shadow, KIND_UNCLASSIFIED_OUTCOME, 10),
            event(shadow, KIND_OPAQUE_STEP, 11),
            event(shadow, KIND_RECEIVER_REFUSAL, 7),
            event(shadow, KIND_DEMOTION_CLEARED, 15),
            event(shadow, KIND_PENDING_GATE, 16),
            unknown(shadow, "timeout", 17),
            unknown(shadow, "tool_error", 18),
            unknown(shadow, "rerun", 19),
            unknown(shadow, "interrupted", 20),
            unknown(shadow, "other", 21),
        ];
        assert_eq!(samples(RevMode::Shadow, &every_count()), expected);
    }

    /// Issue #3028. Each `reason` label is the wire name of its cause, and
    /// each count of `unknown` maps to the label of its own cause.
    #[test]
    fn each_unknown_reason_is_the_wire_name_of_its_cause() {
        use super::super::UnknownCause;
        for cause in [
            UnknownCause::Timeout,
            UnknownCause::ToolError,
            UnknownCause::Rerun,
            UnknownCause::Interrupted,
            UnknownCause::Other,
        ] {
            let mut rev = RevCounters::default();
            rev.unknown.add(cause);
            let wire = serde_json::to_value(cause).unwrap();
            let got = samples(RevMode::Enforce, &rev);
            let [
                Sample::UnknownOutcomes {
                    mode,
                    reason,
                    count,
                },
            ] = got.as_slice()
            else {
                panic!("one unknown sample: {got:?}");
            };
            assert_eq!(
                (*mode, *reason, *count),
                ("enforce", wire.as_str().unwrap(), 1)
            );
        }
    }

    /// The labels are the wire names of the enums, so a dashboard reads
    /// the same words as a report.
    #[test]
    fn the_label_values_are_the_wire_names() {
        let mut rev = RevCounters::default();
        for scope in ToolEffect::ALL {
            for class in [
                Reversibility::Clean,
                Reversibility::Residue,
                Reversibility::Irreversible,
            ] {
                let call = super::super::CallClass {
                    scope,
                    class,
                    declared: None,
                    basis: super::super::Basis::HarnessVerified,
                    retriable: false,
                    confined: false,
                };
                rev.add_call(Some(&call), false);
            }
        }
        let scopes: Vec<_> = ToolEffect::ALL.iter().map(|s| s.as_str()).collect();
        for sample in samples(RevMode::Enforce, &rev) {
            let Sample::Calls {
                mode,
                scope,
                class,
                basis,
                ..
            } = sample
            else {
                panic!("only calls count: {sample:?}");
            };
            assert_eq!(mode, "enforce");
            assert!(scopes.contains(&scope), "{scope}");
            let decoded: Reversibility = serde_json::from_value(class.into()).unwrap();
            assert_eq!(decoded.as_str(), class);
            let encoded = serde_json::to_value(super::super::Basis::HarnessVerified).unwrap();
            assert_eq!(encoded["kind"], basis);
        }
        // The two `n/a` cells fold into the internal row.
        assert_eq!(samples(RevMode::Enforce, &rev).len(), 10);
    }
}
