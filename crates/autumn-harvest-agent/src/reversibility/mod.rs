//! Reversibility of agent writes: the second axis beside [`ToolEffect`].
//!
//! [`ToolEffect`](crate::tool::ToolEffect) measures who can see a change.
//! [`Reversibility`] says whether the harness can take the change back. The
//! two form a product order with top `(External, Irreversible)`.
//!
//! Phase 0 of issue #2972 shipped these types. Phase 1 reads them in the
//! model turn, the tool-call activity and the run tree under `Shadow`.
//! `docs/design/DESIGN-2972.md` holds the model, and
//! `docs/adr/0023-write-reversibility.md` records the decision.
//!
//! - [`Reversibility`], [`Basis`], [`CallClass`] and [`Residue`] go on the
//!   wire. Each enum has a catch-all `Unknown` variant, and `Unknown` ranks
//!   as top.
//! - [`Confined`] and [`Builtin`] are sealed. Code outside this crate cannot
//!   build them. [`Tool::confinement`] and [`Tool::builtin`] return them.
//! - [`declared_class`] derives the [`CallClass`] that a tool declares. The
//!   fixed lists [`HARNESS_VERIFIED`], [`TRUSTED_RETRIABLE`] and
//!   [`LOCAL_BY_NAME`] name trusted built-ins. An entry needs the sealed
//!   marker and the name.
//! - [`WORKFLOW_TOOLS`] keys each tool that the workflow runs itself by its
//!   name and its [`TaskSetting`]. [`WorkflowRun::class`] gives its class
//!   from a static table, because the harness sees it only through a
//!   generic stand-in.
//! - [`lint_tool`] and [`startup_lint`] list each undeclared, clamped or
//!   unsafe retriable app tool. The harness logs each finding when it
//!   registers a tool, and changes no behaviour.
//! - [`Role`] and [`Phase`] stay free of serde. The pure kernel reads them.
//! - [`kernel`] holds the pure gate: the product order, the clamp, the
//!   policy table, its modifiers and the final rule. It also holds the unit
//!   rules: the roles, the phase machine, the outcome step and the
//!   violation step. Verus proves both.
//! - [`RevMode`], [`RevCall`], [`IrreversibleEffect`], [`OutcomeKind`],
//!   [`UnknownOutcome`] and [`UnknownCause`] go on the call and outcome
//!   payloads. An unset field is omitted, so an old payload keeps its bytes.
//! - [`RevTurn`], [`Waiver`], [`WaiverSource`], [`UnitSeed`], [`SeedPhase`],
//!   [`Demotion`] and [`RevCounters`] go on the model-turn request, the task,
//!   the profile, the state and the report. They follow the same rule.
//! - Phase 1 reads the mode once at run start and once at each durable op
//!   start, behind the `agent_reversibility` patch (issue #2997).
//!   [`effective`] takes the lower rank of the opt-in and the harness
//!   ceiling. The harness refuses an `Unknown` ceiling with
//!   [`CeilingRefused`]. It allows `Enforce` from issue #3031 on.
//! - Phase 1 carries [`RevCounters`] in the run tree, the report and the
//!   state of a durable agent (issue #2998). Each recorded call class
//!   counts at its declared cell and basis. A run that is `Off` counts
//!   nothing and reports `None`.
//! - Phase 1 records the class of each call of an opted-in model turn and
//!   adds the policy table as its own `Strictest` layer (issue #2999). Under
//!   `Shadow` no decision changes, and the workflow counts each would-be
//!   Ask or Deny. The kernel clamp `emit` keeps each class inside the vocab.
//! - Phase 1 sends [`RevCall`] on each tool call of an opted-in run (issue
//!   #3000). The tool-call activity records the live class on the outcome.
//!   Under `Enforce` it refuses a live class above the bound with
//!   [`EXCEEDS_BOUND`]. Under `Shadow` the call runs, and the outcome shows
//!   the excess.
//! - Phase 1 applies the table modifiers `attended` and the operator
//!   waivers (issue #3001). The workflow keeps the waivers of each segment
//!   with [`segment_waivers`] and [`mandate_waivers`]. The model-turn
//!   activity decides liveness with [`waiver_live`] on its own clock. It
//!   honours only a waiver that the harness holds. A waiver matches the
//!   live key of a tool, [`live_key`], so an `mcp` waiver voids when the
//!   live entry digest differs (issue #3058).
//! - Phase 1 keeps the unit of the pivot rule in the run tree (issue
//!   #3002). The module `pivot` holds the unit state. The module `landing`
//!   folds each call by the path that it took. Under `Shadow` the run
//!   treats a pivot-rule Ask as approved, counts it and opens the next
//!   unit.
//! - Under `Enforce` the workflow parks a pivot-rule Ask with the boundary
//!   text of `pivot::boundary_text` (issue #3003). Any approval, an `Edit`
//!   included, opens the next unit. [`kernel::boundary`] decides it.
//! - Each durable op opens a fresh unit, but a follow-up op continues the
//!   unit that booked it (issue #3004). A booking writes a [`UnitSeed`]
//!   with the phase that [`kernel::frozen`] gives. A missing seed starts
//!   the follow-up `Committed` by [`kernel::resumed`].
//! - A live class above the bound of its step is a violation (issue
//!   #3005). It raises the phase and demotes the tool. The gate reads a
//!   demoted tool at the top cell until a [`DemotionClear`] of the
//!   operator clears its entry.
//! - Under `Enforce` the fan-out bound of a round is 1, by
//!   [`kernel::fan_out_bound`], so each delegation runs inline (issue
//!   #3006). Under `Shadow` each sibling counts as one opaque P step of
//!   the parent unit.
//! - A durable-peer Ask is one opaque P step in every mode (issue #3007).
//!   It folds once, when its message goes out, and its reply folds as not
//!   run. A run with a read-only mandate refuses each `Internal` call that
//!   is not Local, by [`kernel::receiver_refuses`]. Under `Enforce` the
//!   workflow denies the call with [`RECEIVER_READ_ONLY`]. Under `Shadow`
//!   it counts the call in `receiver_refusals`.
//! - A draw or a probe is speculative (issue #3008). It may dispatch only
//!   a call that the harness discards, by [`kernel::speculative_refuses`].
//!   Under `Enforce` the activity denies each other call with
//!   [`SPECULATIVE`], and a draw keeps only the `ReadOnly` effect. Under
//!   `Shadow` the workflow counts each such call in
//!   `speculative_refusals`. A `sweep` call or a draw batch that may write
//!   is one opaque P step.
//! - Workflow code emits the counters as the `harvest.agent.reversibility.*`
//!   metrics, once at the end of each run tree (issue #3009). The durable
//!   replay check gates the emit, so a replay sends nothing. A run that is
//!   `Off` emits nothing. The module `metrics` holds the projection.
//! - Phase 2 adds [`Tool::reconcile`], which answers whether a call with an
//!   unknown outcome landed, as a [`Reconciled`] (issue #3014). The opaque
//!   [`Classified`] and [`UndoToken`] keep its signature fixed until phase 3
//!   fills them (#3011).
//! - The tool-call activity sets the [`OutcomeKind`] of each outcome of an
//!   opted-in call (issue #3017). The module `outcome` reads the trusted
//!   bases from the live class and asks [`kernel::classify_outcome`]. A
//!   request with no `rev` gets no kind, so its bytes do not change.
//! - A run that passed the `agent_reversibility_unknown` patch folds each
//!   call by its recorded kind (issue #3022). The module `landing` reads
//!   the kind, maps a missing kind by `is_error`, and fails the workflow
//!   task on a catch-all value (hub M7).
//! - Under `Enforce` a call whose outcome stays `Unknown` gates the next
//!   call of its tool (issue #3024). The module `pending` keeps the entries
//!   of each tool, drains each [`ReconcileAnswer`] on its
//!   [`reconcile_signal`], and applies the kernel gate to the decision.
//! - The workflow gives a kind to each outcome that it makes itself: its
//!   refusals, an interrupted call (P4) and a workflow-run tool (issue
//!   #3027). The module `made` holds the rule, behind the same patch.
//! - Phase 3 adds the effect keys of a call (issue #3035). [`effect_key`]
//!   hashes the [`kernel::key_preimage`], which Verus proves injective
//!   (V17). It fills [`Classified`] and [`UndoToken`] in place, and adds
//!   [`Executed`], [`CompensationStatus`] and the undo signal payloads
//!   [`UndoRequest`] and [`TreeUndoRequest`].
//! - A run that passed the `agent_reversibility_compensation` patch records
//!   a capture before each call of a tool with `captures()` (issue #3036).
//!   [`CaptureRequest`] is the input of `agent_tool_capture`, and
//!   [`Captured`] its result. A refused or oversized capture runs nothing.
//! - Such a run sends each captured call, and each call with an undo
//!   intent, to `agent_tool_effect` (issue #3037). The request carries the
//!   precondition of the capture. A missing or different echo records a
//!   [`Violation`] on the outcome.
//! - `agent_tool_compensate` runs the inverse of one token at most once
//!   (issue #3038). [`CompensateRequest`] is its input, and [`Compensated`]
//!   its result. The kernel fold [`kernel::fold_token`] settles a token for
//!   good, and [`kernel::may_compensate`] guards a re-dispatch (V20).
//! - [`Tool::fence`] declares the remote fence of a tool, and the capture
//!   accepts only that fence (issue #3040). The kit [`conformance`] runs
//!   the concurrent-write case of [`Tool::fence_case`]. The startup lint
//!   lists a fenced tool with no case.
//!
//! [`ToolEffect`]: crate::tool::ToolEffect
//! [`Tool::confinement`]: crate::tool::Tool::confinement
//! [`Tool::builtin`]: crate::tool::Tool::builtin
//! [`Tool::reconcile`]: crate::tool::Tool::reconcile
//! [`Tool::fence`]: crate::tool::Tool::fence
//! [`Tool::fence_case`]: crate::tool::Tool::fence_case

#[cfg(all(test, feature = "sqlite"))]
mod authorization_tests;
mod builtin;
mod call;
mod capture;
#[cfg(test)]
mod capture_tests;
#[cfg(test)]
mod carrier_tests;
mod class;
mod compensate;
#[cfg(test)]
mod compensate_tests;
pub(crate) mod compensation;
#[cfg(all(test, feature = "sqlite"))]
mod compensation_tests;
pub mod conformance;
mod counters;
mod demotion;
mod discard;
#[cfg(test)]
mod discard_tests;
mod effect;
#[cfg(test)]
mod effect_tests;
mod fence;
pub mod kernel;
mod key;
pub(crate) mod landing;
pub mod ledger;
#[cfg(test)]
mod ledger_tests;
mod lint;
pub(crate) mod made;
mod marker;
pub(crate) mod metrics;
mod mode;
#[cfg(all(test, feature = "sqlite"))]
mod op_readback_tests;
pub(crate) mod outcome;
pub(crate) mod pending;
pub(crate) mod pivot;
mod presence;
#[cfg(test)]
mod presence_tests;
mod reconcile;
#[cfg(test)]
mod reconcile_tests;
#[cfg(test)]
mod refused_tests;
pub(crate) mod registry;
#[cfg(all(test, feature = "sqlite"))]
mod registry_tests;
#[cfg(test)]
mod rerun_tests;
mod source;
#[cfg(test)]
mod source_tests;
#[cfg(test)]
mod timeout_tests;
mod turn;
mod undo;
mod undo_signal;
mod unit;
mod waiver;
mod wire;
mod workflow_run;

pub(crate) use builtin::confined;
pub use builtin::{
    Entry, HARNESS_VERIFIED, LOCAL_BY_NAME, TRUSTED_RETRIABLE, declared_class, local_by_name,
};
pub use call::{EXCEEDS_BOUND, UNREADABLE_BOUND};
pub(crate) use call::{recheck, rev_call};
pub use capture::{
    CAPTURE_FAILED, CAPTURE_INVALID, CAPTURE_LATE_EXPIRY, CAPTURE_REFUSED, CAPTURE_TOO_LARGE,
    CaptureRequest, Captured, MAX_CAPTURE_BYTES, capture_limit,
};
pub(crate) use capture::{check as check_capture, read as read_capture, refusal_text};
pub use class::{Basis, CallClass, Residue, Reversibility};
#[cfg(test)]
pub(crate) use compensate::Forward;
pub use compensate::{
    COMPENSATE_ATTEMPTS, COMPENSATE_FAILED_TYPE, CompensateRequest, Compensated, EFFECT_WIDER,
    ENTRY_DIGEST_CHANGED, ENTRY_UNCHECKED, KEY_MISMATCH, LABELS_CHANGED, MAX_COMPENSATED_BYTES,
    NOT_OPTED_IN, SOURCE_UNREADABLE, TARGET_INVALID, TOOL_MISSING, TOOL_REFUSED,
    UNDO_SOURCE_MISSING, UndoPark,
};
pub(crate) use compensate::{FindForward, from_tool as compensation_from_tool};
pub use compensation::{
    ADMISSION_TOO_LARGE, Admission, AdmitPass, AdmitRequest, AdmitStep, COMPENSATION_ATTR,
    COMPENSATION_ID_PREFIX, COMPENSATIONS_PER_RUN, CloseRequest, Closed, CompensationInput,
    CompensationReport, DURABLE_AGENT, MAX_ADMISSION_BYTES, MAX_ADMIT_CALLS, MAX_CALL_ID_BYTES,
    MAX_QUEUED_CALLS, NOT_ROOT, OpenUndo, ROOT_CONTINUED, ROOT_MIGRATED, ROOT_RUNNING, Settled,
    admission_limit, compensation_workflow_id, tree_request_refusal,
};
pub use counters::{BasisCells, CellCounts, RevCounters, UnknownCounts};
pub use demotion::{
    ClearRefused, ClearTarget, DemotionClear, SIGNAL_DEMOTION_CLEAR, apply_clear,
    apply_clear_payload, is_demoted,
};
pub(crate) use demotion::{demote, demoted_class};
#[cfg(any(feature = "postgres", test))]
pub(crate) use discard::recorded_copies;
pub use discard::{DEFAULT_UNDO_WINDOW, DISCARD_TIMEOUT, MAX_UNDO_WINDOW, undo_deadline};
pub(crate) use discard::{Dropped, clamp_token, copy_in_time, token_copy};
pub use effect::{
    EFFECT_NOT_OPTED_IN, ENTRY_DIGEST_ON_PLAIN_CALL, ENTRY_DIGEST_REFUSED, GUARD_ON_PLAIN_CALL,
    PRECONDITION_WITHOUT_CAPTURE, UNKNOWN_PRECONDITION, UNKNOWN_UNDO_INTENT, Violation,
    call_request_refusal, echo_holds, effect_request_refusal, entry_digest_refusal,
    routes_to_effect,
};
pub(crate) use fence::fenced as fence_capture;
pub(crate) use fence::sent_fence;
pub use fence::{FencePlan, plan_fence};
pub use key::{
    EFFECT_KEY_LEN, FENCE_KEY_PREFIX, FORWARD_KEY_PREFIX, UNDO_KEY_PREFIX, effect_key, key_prefix,
};
pub(crate) use lint::log_lint;
pub use lint::{Finding, Severity, ToolLint, lint_tool, startup_lint};
pub use marker::{Builtin, Confined};
pub(crate) use mode::{BASE_VOCAB, RevRun, check_ceiling, read_mode};
pub use mode::{CeilingRefused, effective};
pub use outcome::OUTCOME_UNKNOWN;
pub use pending::{Pending, Unresolved, Unresolveds};
pub use pending::{
    ReconcileAnswer, ReconcileVerdict, SIGNAL_TOOL_RECONCILE, UNKNOWN_OUTCOME_ATTR,
    reconcile_signal,
};
pub(crate) use presence::token_holds;
pub use presence::{Absence, KeyPlacement, Presence};
pub(crate) use presence::{Against, Checked, check as check_reconciled};
#[cfg(test)]
pub(crate) use reconcile::found;
pub(crate) use reconcile::{Found, found_with_undo, merged};
pub use reconcile::{NOT_LANDED, ReconcileRequest, Reconciled};
pub use registry::{NOT_TAIL, UNDO_NOTE_HEAD, UNIT_COMMITTED};
pub(crate) use source::Installed as InstalledSource;
#[cfg(any(feature = "eval", test))]
pub(crate) use source::holds_tombstone;
pub use source::{
    CALL_AMBIGUOUS, COPIED_TOKEN, MAX_SOURCE_CHAIN, NO_TOKEN, NOT_IN_TREE, UndoSource,
};
#[cfg(any(feature = "sqlite", feature = "postgres", test))]
pub(crate) use source::{Read as SourceRead, SourceRun};
#[cfg(test)]
pub(crate) use turn::UNCLASSIFIED;
pub(crate) use turn::{
    Bound, Modifiers, NO_DECISION, Own, RunRules, bounds, read_turn, recorded_class,
    recorded_class_in, run_rule, table_term, waived, with_run_rules, with_table,
};
pub use turn::{RECEIVER_READ_ONLY, SPECULATIVE};
pub use undo::{
    BeforeImage, BeforeImageRef, Classified, CompensationStatus, Executed, Fence, Inverse,
    MAX_TARGET_REF_BYTES, Precondition, RemoteCopy, TargetRef, TargetTooLong, UNDO_TOKEN_VERSION,
    UndoIntent, UndoToken,
};
pub use undo_signal::{
    CallRef, SIGNAL_TOOL_UNDO, TreeUndoRequest, UNDO_REQUEST_TREE, UndoRequest,
    undo_authorization_name, undo_authorization_signal, undo_signal,
};
pub use unit::{Phase, Role};
pub use waiver::{
    Waiver, WaiverRefused, WaiverSource, check_waiver, live_key, mandate_waivers, mcp_key,
    native_key, segment_waivers, waiver_live,
};
pub use wire::{
    Demotion, IrreversibleEffect, OutcomeKind, RevCall, RevMode, RevTurn, SeedPhase, UnitSeed,
    UnknownCause, UnknownOutcome,
};
pub use workflow_run::{
    Case, TaskSetting, WORKFLOW_TOOLS, WorkflowRun, read_only_draws, workflow_run,
};

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{Basis, CallClass, Residue, Reversibility};
    use crate::tool::ToolEffect;

    fn decode<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> T {
        serde_json::from_value(value).expect("the value decodes")
    }

    fn encode<T: serde::Serialize>(value: &T) -> serde_json::Value {
        serde_json::to_value(value).expect("the value encodes")
    }

    fn every_basis() -> [Basis; 5] {
        [
            Basis::HarnessVerified,
            Basis::CapabilityDerived,
            Basis::Probed {
                evidence: "probe.v1".to_owned(),
            },
            Basis::Declared,
            Basis::Unknown,
        ]
    }

    fn every_residue() -> [Residue; 6] {
        let code = || "swarm.lease".to_owned();
        [
            Residue::Observation { code: code() },
            Residue::Interleaving { code: code() },
            Residue::Capture { code: code() },
            Residue::Capability { code: code() },
            Residue::SideChannel { code: code() },
            Residue::Unknown,
        ]
    }

    fn sample_class() -> CallClass {
        CallClass {
            scope: ToolEffect::Write,
            class: Reversibility::Irreversible,
            basis: Basis::Declared,
            retriable: false,
            confined: false,
            declared: None,
        }
    }

    #[test]
    fn unknown_values_decode_to_their_catch_all() {
        let class: Reversibility = decode(json!("future_x"));
        assert_eq!(class, Reversibility::Unknown);

        let basis: Basis = decode(json!({"kind": "future_kind"}));
        assert_eq!(basis, Basis::Unknown);
        let basis: Basis = decode(json!({"kind": "future_kind", "evidence": "x"}));
        assert_eq!(basis, Basis::Unknown);

        let residue: Residue = decode(json!({"kind": "future_kind"}));
        assert_eq!(residue, Residue::Unknown);
        let residue: Residue = decode(json!({"kind": "future_kind", "code": "x"}));
        assert_eq!(residue, Residue::Unknown);

        let call: CallClass = decode(json!({
            "scope": "write",
            "class": "future_x",
            "basis": {"kind": "future_kind"},
            "retriable": false,
            "confined": false,
            "declared": "future_y",
        }));
        assert_eq!(call.class, Reversibility::Unknown);
        assert_eq!(call.basis, Basis::Unknown);
        assert_eq!(call.declared, Some(Reversibility::Unknown));
    }

    #[test]
    fn a_missing_kind_or_code_fails_the_decode() {
        assert!(serde_json::from_value::<Basis>(json!({})).is_err());
        assert!(serde_json::from_value::<Residue>(json!({"code": "x"})).is_err());
        assert!(serde_json::from_value::<Residue>(json!({"kind": "capture"})).is_err());
        let probed = json!({"kind": "probed"});
        assert!(serde_json::from_value::<Basis>(probed).is_err());
    }

    #[test]
    fn the_class_order_puts_unknown_on_top() {
        let ranks = [
            Reversibility::Clean,
            Reversibility::Residue,
            Reversibility::Irreversible,
            Reversibility::Unknown,
        ]
        .map(Reversibility::rank);
        assert_eq!(ranks, [0, 1, 2, 3]);
        let known = Reversibility::KNOWN.map(Reversibility::rank);
        assert!(known.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(
            known
                .iter()
                .all(|rank| *rank < Reversibility::Unknown.rank())
        );
    }

    #[test]
    fn the_basis_trust_order_puts_unknown_last() {
        let ranks = every_basis().map(|basis| basis.trust_rank());
        assert_eq!(ranks, [0, 1, 2, 3, 4]);
    }

    #[test]
    fn known_values_round_trip_in_their_wire_shape() {
        for (class, name) in
            Reversibility::KNOWN
                .into_iter()
                .zip(["clean", "residue", "irreversible"])
        {
            assert_eq!(encode(&class), json!(name));
            assert_eq!(class.as_str(), name);
            assert_eq!(decode::<Reversibility>(json!(name)), class);
        }

        let names = [
            "harness_verified",
            "capability_derived",
            "probed",
            "declared",
            "unknown",
        ];
        for (basis, name) in every_basis().into_iter().zip(names) {
            let wire = encode(&basis);
            assert_eq!(wire["kind"], json!(name));
            assert_eq!(decode::<Basis>(wire), basis);
        }
        let probed = Basis::Probed {
            evidence: "probe.v1".to_owned(),
        };
        assert_eq!(
            encode(&probed),
            json!({"kind": "probed", "evidence": "probe.v1"}),
        );

        let names = [
            "observation",
            "interleaving",
            "capture",
            "capability",
            "side_channel",
            "unknown",
        ];
        for (residue, name) in every_residue().into_iter().zip(names) {
            let wire = encode(&residue);
            assert_eq!(wire["kind"], json!(name));
            assert_eq!(decode::<Residue>(wire), residue);
        }
        let side = Residue::SideChannel {
            code: "swarm.lease".to_owned(),
        };
        assert_eq!(
            encode(&side),
            json!({"kind": "side_channel", "code": "swarm.lease"}),
        );
    }

    #[test]
    fn a_residue_exposes_its_fixed_code() {
        for residue in every_residue() {
            let expected = (residue != Residue::Unknown).then_some("swarm.lease");
            assert_eq!(residue.code(), expected);
        }
    }

    #[test]
    fn a_call_class_omits_an_unset_declared_class() {
        let class = sample_class();
        let wire = encode(&class);
        assert_eq!(
            wire,
            json!({
                "scope": "write",
                "class": "irreversible",
                "basis": {"kind": "declared"},
                "retriable": false,
                "confined": false,
            }),
        );
        assert_eq!(decode::<CallClass>(wire), class);

        let declared = CallClass {
            declared: Some(Reversibility::Clean),
            ..sample_class()
        };
        let wire = encode(&declared);
        assert_eq!(wire["declared"], json!("clean"));
        assert_eq!(decode::<CallClass>(wire), declared);
    }

    #[test]
    fn a_call_class_with_no_retriable_reads_as_not_retriable() {
        let call: CallClass = decode(json!({
            "scope": "internal",
            "class": "clean",
            "basis": {"kind": "harness_verified"},
            "confined": true,
        }));
        assert!(!call.retriable);
        assert_eq!(call.declared, None);
        assert_eq!(call.scope, ToolEffect::Internal);
    }

    #[test]
    fn a_call_class_keeps_the_strict_scope() {
        let wire = json!({
            "scope": "future_scope",
            "class": "clean",
            "basis": {"kind": "declared"},
            "retriable": false,
            "confined": false,
        });
        assert!(serde_json::from_value::<CallClass>(wire).is_err());
    }
}
