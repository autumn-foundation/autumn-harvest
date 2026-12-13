//! The wire types of a call, its outcome, a turn and a seed (issues #2983,
//! #2988 and #2989).
//!
//! Section 1.3 of `docs/design/DESIGN-2972.md` holds every rule. Phase 0
//! shipped these types only. Phase 1 sets and reads the mode, [`RevTurn`],
//! [`RevCall`], the classes and waiver indexes of a turn, the follow-up
//! seed and the counters. Each later phase first sets its own fields.
//!
//! - [`RevMode`], [`RevTurn`] and [`RevCall`] exist only under opt-in.
//!   [`RevTurn`] and [`RevCall`] require every field and refuse an unknown
//!   one. So an old activity fails the decode and does not run the turn or
//!   the call.
//! - [`IrreversibleEffect`], [`OutcomeKind`], [`UnknownCause`] and
//!   [`SeedPhase`] each have a catch-all variant. A value that this binary
//!   does not know decodes to it.
//! - [`SeedPhase::to_phase`] reads a seed phase that it cannot place as
//!   `Breached`, so a seed never lowers the phase of a unit.
//! - No wire enum here derives `Default` or `Ord`. [`RevMode::rank`] gives
//!   the order of the modes.

use serde::{Deserialize, Serialize};

use super::{Phase, Reversibility, Waiver};
use crate::tool::ToolEffect;

/// The reversibility mode of a run.
///
/// The order is `Off < Shadow < Enforce`. [`RevMode::rank`] gives it.
/// `Unknown` ranks highest. An activity that decodes `Unknown` acts as the
/// strictest mode that its binary implements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RevMode {
    /// The run records nothing and gates nothing new.
    Off,
    /// The run records each class and counts what the gate would do. The
    /// gate itself does not change.
    Shadow,
    /// The gate applies the policy table and the pivot rule.
    Enforce,
    /// A mode that this binary does not know.
    #[serde(other)]
    Unknown,
}

impl RevMode {
    /// The place of the mode in the order. A higher rank is a stricter
    /// mode. `Unknown` ranks highest.
    #[must_use]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Off => 0,
            Self::Shadow => 1,
            Self::Enforce => 2,
            Self::Unknown => 3,
        }
    }
}

/// The bound and the mode of one opted-in call.
///
/// The workflow writes it on the tool-call request. The tool-call activity
/// re-checks the live class of the tool against [`bound`](Self::bound).
/// Every field is required and always written. A later field takes
/// `serde(default)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RevCall {
    /// The class of the call at decision time: `CallClass.class`.
    pub bound: Reversibility,
    /// The scope of the call at decision time. It stays the strict
    /// [`ToolEffect`], because a default would let every scope re-check pass.
    pub scope: ToolEffect,
    /// The recorded `CallClass.retriable` of the call.
    pub retriable: bool,
    /// Whether the run is speculative. A default of `false` would be the
    /// lax reading, so the field is required.
    pub speculative: bool,
    /// The effective mode of the run.
    pub mode: RevMode,
    /// The vocab index of the run. The activity clamps the class that it
    /// records to the values of this vocab.
    pub vocab: u32,
}

/// One irreversible effect that a call reports.
///
/// Each known variant holds a fixed code of the tool, never remote text. The
/// workflow never branches on it. A later effect kind is a new variant.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IrreversibleEffect {
    /// The call delivered content to a party outside the control of the run.
    Delivered {
        /// The fixed code of the effect.
        code: String,
    },
    /// An effect kind that this binary does not know.
    #[serde(other)]
    Unknown,
}

impl IrreversibleEffect {
    /// The fixed code of a known effect. `Unknown` holds no code.
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Delivered { code } => Some(code),
            Self::Unknown => None,
        }
    }
}

/// Whether a tool call took effect, as the call reports it.
///
/// Phase 2 of issue #2972 first produces it. `Other` is the catch-all. A
/// workflow that reads it fails the workflow task through the
/// contained-panic path, so a newer worker can run it (hub M7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutcomeKind {
    /// The call did not take effect.
    NoEffect,
    /// The call took effect.
    Effect,
    /// Nobody knows whether the call took effect.
    Unknown,
    /// The tool waits for the end user to connect an account. A tool raises
    /// it before it acts, so the call took no effect.
    AwaitingAuthorization,
    /// An outcome kind that this binary does not know.
    #[serde(other)]
    Other,
}

/// The facts of an outcome whose effect nobody knows.
///
/// Phase 2 of issue #2972 first produces it. Each field is required, because
/// no old payload holds the type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UnknownOutcome {
    /// Why the effect is unknown.
    pub cause: UnknownCause,
    /// Whether a reconcile call can find out whether the effect landed.
    pub reconcilable: bool,
    /// The attempt of the call that gave the unknown outcome.
    pub attempt: u32,
}

/// Why the effect of a call is unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownCause {
    /// The call passed its deadline.
    Timeout,
    /// The tool returned an error, and it may have acted first.
    ToolError,
    /// The activity started again after an earlier start of the same call.
    Rerun,
    /// An interrupt cancelled the call while it ran.
    Interrupted,
    /// A cause that this binary does not know. A workflow that reads it
    /// on an `Unknown` kind fails the workflow task (hub M7).
    #[serde(other)]
    Other,
}

/// The reversibility input of one opted-in model turn.
///
/// The workflow writes it on the model-turn request. Every field is
/// required and always written, and an unknown field fails the decode. An
/// old activity then fails the decode and does not run the turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RevTurn {
    /// The effective mode of the run.
    pub mode: RevMode,
    /// The vocab index of the run. The activity clamps the classes that it
    /// records to the values of this vocab.
    pub vocab: u32,
    /// Whether a person watches the segment.
    pub attended: bool,
    /// The waivers whose sources hold the source of the segment.
    pub waivers: Box<[Waiver]>,
    /// Whether the run is speculative. A default of `false` would be the
    /// lax reading, so the field is required.
    pub speculative: bool,
    /// Whether phase 3 acts in the run: it passed the phase 3 patch under
    /// `Enforce` (issues #3036 and #3052). The activity then lifts the
    /// class clamp and records the calls whose tool captures, in
    /// `ModelTurn.captures`.
    ///
    /// It is a later field, so it takes `serde(default)`. Any other run
    /// writes no field, so its turn keeps its request bytes. A `Shadow` run
    /// is one of them.
    #[serde(default, skip_serializing_if = "is_false")]
    pub compensation: bool,
}

/// Whether `value` is `false`. A field that is `false` writes no bytes.
#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde passes the field by reference"
)]
const fn is_false(value: &bool) -> bool {
    !*value
}

/// The phase of a unit, as a follow-up seed records it.
///
/// The kernel [`Phase`] stays free of serde. [`SeedPhase::to_phase`] reads a
/// seed phase, and `From<Phase>` writes one. A writer never writes
/// `Unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SeedPhase {
    /// No pivot ran yet.
    Open,
    /// A pivot ran.
    Committed,
    /// A violation broke the unit.
    Breached,
    /// A phase that this binary does not know. It reads as `Breached`.
    #[serde(other)]
    Unknown,
}

impl SeedPhase {
    /// The phase of a seed that names none. Such a seed is malformed, so it
    /// reads as `Breached`.
    #[must_use]
    pub const fn unknown() -> Self {
        Self::Unknown
    }

    /// The vocab index of the value, or `None` for `Unknown`. Each phase 0
    /// value has index 1.
    #[must_use]
    pub const fn vocab_index(self) -> Option<u32> {
        match self {
            Self::Open | Self::Committed | Self::Breached => Some(1),
            Self::Unknown => None,
        }
    }

    /// The kernel phase of the seed, as an op of vocab `vocab` reads it.
    ///
    /// A known value inside the vocab maps to its own phase. `Unknown`, or
    /// a value outside the vocab, maps to `Breached`. So a seed that the op
    /// cannot read never lowers the phase.
    #[must_use]
    pub const fn to_phase(self, vocab: u32) -> Phase {
        let inside = match self.vocab_index() {
            Some(index) => index <= vocab,
            None => false,
        };
        match self {
            Self::Open if inside => Phase::Open,
            Self::Committed if inside => Phase::Committed,
            Self::Open | Self::Committed | Self::Breached | Self::Unknown => Phase::Breached,
        }
    }
}

/// The exact seed phase of a kernel phase. It never gives `Unknown`.
impl From<Phase> for SeedPhase {
    fn from(phase: Phase) -> Self {
        match phase {
            Phase::Open => Self::Open,
            Phase::Committed => Self::Committed,
            Phase::Breached => Self::Breached,
        }
    }
}

/// The unit that a booked follow-up continues.
///
/// A durable agent writes it at a booking, and the `FollowupDue` op reads
/// it. A missing seed reads as `Committed`. A seed with no phase reads as
/// `Breached`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UnitSeed {
    /// The sequence number of the unit.
    #[serde(default)]
    pub seq: u32,
    /// The phase of the unit at the booking. A missing phase reads as
    /// `Unknown`.
    #[serde(default = "SeedPhase::unknown")]
    pub phase: SeedPhase,
}

/// The demotion of one tool that lied about its class.
///
/// A durable agent keeps it across units, ops and continue-as-new. Only an
/// operator clear ends a demotion (issue #3005). The clear is a
/// [`DemotionClear`](super::DemotionClear) on the `demotion` answer route,
/// and it must name the count of the entry. Every later field takes a
/// default, so an older reader that drops one keeps the demotion.
///
/// A clear keeps the entry and sets `cleared` to its count. So the count
/// never goes back, and a stale clear cannot match a later demotion.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct Demotion {
    /// The violations of the tool. The count saturates, and a clear does
    /// not reset it.
    pub violations: u32,
    /// The count at the last operator clear. Zero means no clear.
    #[serde(skip_serializing_if = "is_zero_u32")]
    pub cleared: u32,
}

impl Demotion {
    /// The tool is demoted: it has a violation after the last clear.
    #[must_use]
    pub const fn active(&self) -> bool {
        self.violations > self.cleared
    }
}

/// Serde skips a zero clear count, so an entry with no clear keeps its
/// bytes.
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde passes the field by reference"
)]
const fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{
        Demotion, IrreversibleEffect, OutcomeKind, RevCall, RevMode, RevTurn, SeedPhase, UnitSeed,
        UnknownCause, UnknownOutcome,
    };
    use crate::reversibility::{Basis, CallClass, Phase, Residue, Reversibility, Waiver};
    use crate::tool::ToolEffect;
    use crate::types::{ModelTurn, ToolCallRequest, ToolOutcome};

    /// Recorded histories of earlier releases. No fixture changes here.
    const FIXTURES: [&str; 3] = [
        include_str!("../../tests/fixtures/full_round_2456_history.json"),
        include_str!("../../tests/fixtures/pre_draw_history.json"),
        include_str!("../../tests/fixtures/pre_2481_history.json"),
    ];

    fn decode<T: serde::de::DeserializeOwned>(value: Value) -> T {
        serde_json::from_value(value).expect("the value decodes")
    }

    fn encode<T: serde::Serialize>(value: &T) -> Value {
        serde_json::to_value(value).expect("the value encodes")
    }

    /// Decode `old` as `T`, encode it again, and require the same bytes.
    fn same_bytes<T: serde::Serialize + serde::de::DeserializeOwned>(old: &str) {
        let decoded: T = serde_json::from_str(old).expect("the old payload decodes");
        let again = serde_json::to_string(&decoded).expect("the payload encodes");
        assert_eq!(again, old);
    }

    /// Decode `old` as `T`, encode it again, and require the same value.
    fn same_value<T: serde::Serialize + serde::de::DeserializeOwned>(old: &Value) {
        let decoded: T = decode(old.clone());
        assert_eq!(&encode(&decoded), old);
    }

    fn sample_class() -> CallClass {
        CallClass {
            scope: ToolEffect::Write,
            class: Reversibility::Residue,
            basis: Basis::Declared,
            retriable: false,
            confined: false,
            declared: None,
        }
    }

    fn sample_rev() -> RevCall {
        RevCall {
            bound: Reversibility::Residue,
            scope: ToolEffect::Write,
            retriable: false,
            speculative: true,
            mode: RevMode::Shadow,
            vocab: 1,
        }
    }

    #[test]
    fn old_call_payloads_decode_and_reencode_unchanged() {
        let mut seen = [0_u32; 3];
        for fixture in FIXTURES {
            let history: Value = serde_json::from_str(fixture).expect("the fixture parses");
            let events = history["events"]
                .as_array()
                .expect("the fixture has events");
            let mut names = std::collections::BTreeMap::new();
            for event in events {
                let data = &event["data"];
                match event["type"].as_str() {
                    Some("ActivityScheduled") => {
                        let name = data["name"].as_str().expect("an activity has a name");
                        names.insert(data["activity_id"].to_string(), name);
                        if name == "agent_tool_call" {
                            same_value::<ToolCallRequest>(&data["input"]);
                            seen[0] += 1;
                        }
                    }
                    Some("ActivityCompleted") => {
                        match names.get(&data["activity_id"].to_string()) {
                            Some(&"agent_model_turn") => {
                                same_value::<ModelTurn>(&data["output"]);
                                seen[1] += 1;
                            }
                            Some(&"agent_tool_call") => {
                                same_value::<ToolOutcome>(&data["output"]);
                                seen[2] += 1;
                            }
                            _ => {}
                        }
                    }
                    _ => {}
                }
            }
        }
        assert!(seen.iter().all(|count| *count > 0), "{seen:?}");

        same_bytes::<ToolCallRequest>(
            r#"{"run_id":"r1","session_id":null,"step":0,"call":{"id":"c1","name":"t","arguments":{}}}"#,
        );
        same_bytes::<ToolCallRequest>(concat!(
            r#"{"run_id":"r1","session_id":null,"step":3,"#,
            r#""call":{"id":"c1","name":"t","arguments":{"q":1}},"read_only":true,"#,
            r#""allowed_tools":["t"],"labels":["pii"],"flow_labels":["pii"],"#,
            r#""skill":{"kind":"missing"},"allowed_effects":["read_only"],"#,
            r#""probe_effects":["read_only"],"authorization_waits":2}"#,
        ));
        same_bytes::<ModelTurn>(concat!(
            r#"{"content":[{"text":"hi"}],"stop":"end_turn","#,
            r#""usage":{"input_tokens":1,"output_tokens":2,"cache_read_tokens":0,"cache_write_tokens":0},"#,
            r#""decisions":[]}"#,
        ));
        same_bytes::<ModelTurn>(concat!(
            r#"{"content":[{"tool_call":{"id":"c1","name":"t","arguments":{}}}],"#,
            r#""stop":"tool_use","#,
            r#""usage":{"input_tokens":1,"output_tokens":2,"cache_read_tokens":3,"cache_write_tokens":4},"#,
            r#""decisions":[{"decision":"require_approval","reason":"r"}],"cache_hit":true,"#,
            r#""labels":[["pii"]],"oversized":true,"interruptible":[true],"#,
            r#""cost_usd_micros":7}"#,
        ));
        same_bytes::<ToolOutcome>(r#"{"content":"ok","is_error":false}"#);
        same_bytes::<ToolOutcome>(
            r#"{"content":"x","is_error":true,"authorization":{"integration":"github"}}"#,
        );
    }

    #[test]
    fn new_call_fields_are_omitted_when_unset() {
        let outcome = ToolOutcome::ok("ok");
        assert_eq!(
            serde_json::to_string(&outcome).expect("the outcome encodes"),
            r#"{"content":"ok","is_error":false}"#,
        );

        let set = ToolOutcome {
            class: Some(sample_class()),
            residue: vec![Residue::Capture {
                code: "swarm.lease".to_owned(),
            }],
            irreversible: vec![IrreversibleEffect::Delivered {
                code: "mail.sent".to_owned(),
            }],
            kind: Some(OutcomeKind::Unknown),
            unknown: Some(UnknownOutcome {
                cause: UnknownCause::Timeout,
                reconcilable: true,
                attempt: 2,
            }),
            ..ToolOutcome::ok("ok")
        };
        let wire = encode(&set);
        assert_eq!(wire["class"]["class"], json!("residue"));
        assert_eq!(
            wire["residue"],
            json!([{"kind": "capture", "code": "swarm.lease"}])
        );
        assert_eq!(
            wire["irreversible"],
            json!([{"kind": "delivered", "code": "mail.sent"}]),
        );
        assert_eq!(wire["kind"], json!("unknown"));
        assert_eq!(
            wire["unknown"],
            json!({"cause": "timeout", "reconcilable": true, "attempt": 2}),
        );
        assert_eq!(decode::<ToolOutcome>(wire), set);

        let request: ToolCallRequest = decode(json!({
            "run_id": "r1",
            "session_id": null,
            "step": 0,
            "call": {"id": "c1", "name": "t", "arguments": {}},
        }));
        assert_eq!(request.rev, None);
        assert_eq!(request.approval, None);
        let wire = encode(&request);
        assert!(wire.get("rev").is_none() && wire.get("approval").is_none());
        let set = ToolCallRequest {
            rev: Some(sample_rev()),
            approval: Some("agent_approval:c1".to_owned()),
            ..request
        };
        let wire = encode(&set);
        assert_eq!(
            wire["rev"],
            json!({
                "bound": "residue",
                "scope": "write",
                "retriable": false,
                "speculative": true,
                "mode": "shadow",
                "vocab": 1,
            }),
        );
        assert_eq!(wire["approval"], json!("agent_approval:c1"));
        assert_eq!(decode::<ToolCallRequest>(wire), set);

        let turn: ModelTurn = decode(json!({
            "content": [],
            "stop": "end_turn",
            "usage": {"input_tokens": 1, "output_tokens": 2},
            "decisions": [],
        }));
        assert!(turn.classes.is_empty() && turn.waived.is_empty());
        let wire = encode(&turn);
        assert!(wire.get("classes").is_none() && wire.get("waived").is_none());
        let set = ModelTurn {
            classes: vec![sample_class()],
            waived: vec![0],
            ..turn
        };
        let wire = encode(&set);
        assert_eq!(wire["classes"][0]["scope"], json!("write"));
        assert_eq!(wire["waived"], json!([0]));
        assert_eq!(decode::<ModelTurn>(wire), set);
    }

    #[test]
    fn unknown_wire_values_decode_to_their_catch_all() {
        assert_eq!(
            decode::<Reversibility>(json!("future_x")),
            Reversibility::Unknown
        );
        assert_eq!(decode::<RevMode>(json!("future_mode")), RevMode::Unknown);
        assert_eq!(
            decode::<OutcomeKind>(json!("future_kind")),
            OutcomeKind::Other
        );
        assert_eq!(
            decode::<UnknownCause>(json!("future_cause")),
            UnknownCause::Other
        );
        assert_eq!(
            decode::<IrreversibleEffect>(json!({"kind": "future_kind"})),
            IrreversibleEffect::Unknown,
        );
        assert_eq!(
            decode::<IrreversibleEffect>(json!({"kind": "future_kind", "code": "x"})),
            IrreversibleEffect::Unknown,
        );

        let rev: RevCall = decode(json!({
            "bound": "future_x",
            "scope": "write",
            "retriable": false,
            "speculative": false,
            "mode": "future_mode",
            "vocab": 2,
        }));
        assert_eq!(rev.bound, Reversibility::Unknown);
        assert_eq!(rev.mode, RevMode::Unknown);

        let outcome: ToolOutcome = decode(json!({
            "content": "x",
            "is_error": true,
            "irreversible": [{"kind": "future_kind"}],
            "kind": "future_kind",
            "unknown": {"cause": "future_cause", "reconcilable": false, "attempt": 1},
        }));
        assert_eq!(outcome.irreversible, [IrreversibleEffect::Unknown]);
        assert_eq!(outcome.kind, Some(OutcomeKind::Other));
        let unknown = outcome.unknown.expect("the unknown outcome decodes");
        assert_eq!(unknown.cause, UnknownCause::Other);
    }

    #[test]
    fn a_rev_call_requires_every_field_and_refuses_an_unknown_one() {
        let full = encode(&sample_rev());
        assert_eq!(decode::<RevCall>(full.clone()), sample_rev());
        let keys = [
            "bound",
            "scope",
            "retriable",
            "speculative",
            "mode",
            "vocab",
        ];
        for key in keys {
            let mut wire = full.clone();
            wire.as_object_mut()
                .expect("a call is an object")
                .remove(key);
            assert!(
                serde_json::from_value::<RevCall>(wire).is_err(),
                "a call with no {key} decodes",
            );
        }
        let mut wire = full.clone();
        wire["future_field"] = json!(true);
        assert!(serde_json::from_value::<RevCall>(wire).is_err());
        let mut wire = full;
        wire["scope"] = json!("future_scope");
        assert!(serde_json::from_value::<RevCall>(wire).is_err());

        let unknown = json!({"cause": "timeout", "reconcilable": true});
        assert!(serde_json::from_value::<UnknownOutcome>(unknown).is_err());
        assert!(serde_json::from_value::<IrreversibleEffect>(json!({"code": "x"})).is_err());
        let delivered = json!({"kind": "delivered"});
        assert!(serde_json::from_value::<IrreversibleEffect>(delivered).is_err());
    }

    #[test]
    fn known_wire_values_round_trip_in_their_wire_shape() {
        let modes = [
            (RevMode::Off, "off"),
            (RevMode::Shadow, "shadow"),
            (RevMode::Enforce, "enforce"),
            (RevMode::Unknown, "unknown"),
        ];
        for (rank, (mode, name)) in (0_u8..).zip(modes) {
            assert_eq!(mode.rank(), rank);
            assert_eq!(encode(&mode), json!(name));
            assert_eq!(decode::<RevMode>(json!(name)), mode);
        }

        let kinds = [
            (OutcomeKind::NoEffect, "no_effect"),
            (OutcomeKind::Effect, "effect"),
            (OutcomeKind::Unknown, "unknown"),
            (OutcomeKind::AwaitingAuthorization, "awaiting_authorization"),
            (OutcomeKind::Other, "other"),
        ];
        for (kind, name) in kinds {
            assert_eq!(encode(&kind), json!(name));
            assert_eq!(decode::<OutcomeKind>(json!(name)), kind);
        }

        let causes = [
            (UnknownCause::Timeout, "timeout"),
            (UnknownCause::ToolError, "tool_error"),
            (UnknownCause::Rerun, "rerun"),
            (UnknownCause::Interrupted, "interrupted"),
            (UnknownCause::Other, "other"),
        ];
        for (cause, name) in causes {
            assert_eq!(encode(&cause), json!(name));
            assert_eq!(decode::<UnknownCause>(json!(name)), cause);
        }

        let delivered = IrreversibleEffect::Delivered {
            code: "mail.sent".to_owned(),
        };
        assert_eq!(delivered.code(), Some("mail.sent"));
        assert_eq!(IrreversibleEffect::Unknown.code(), None);
        assert_eq!(
            encode(&IrreversibleEffect::Unknown),
            json!({"kind": "unknown"})
        );
    }

    fn sample_turn() -> RevTurn {
        RevTurn {
            mode: RevMode::Shadow,
            vocab: 1,
            attended: false,
            waivers: Box::new([]),
            speculative: false,
            compensation: false,
        }
    }

    /// Issue #3036. The phase 3 flag is a later field. Unset, it writes no
    /// bytes, and a turn with no field decodes it as `false`.
    #[test]
    fn the_compensation_flag_writes_only_when_set() {
        let off = sample_turn();
        assert!(encode(&off).get("compensation").is_none());
        let on = RevTurn {
            compensation: true,
            ..sample_turn()
        };
        let wire = encode(&on);
        assert_eq!(wire["compensation"], json!(true));
        assert_eq!(decode::<RevTurn>(wire), on);
    }

    #[test]
    fn a_rev_turn_requires_every_field_and_refuses_an_unknown_one() {
        let full = encode(&sample_turn());
        assert_eq!(
            full,
            json!({
                "mode": "shadow",
                "vocab": 1,
                "attended": false,
                "waivers": [],
                "speculative": false,
            }),
        );
        assert_eq!(decode::<RevTurn>(full.clone()), sample_turn());
        for key in ["mode", "vocab", "attended", "waivers", "speculative"] {
            let mut wire = full.clone();
            wire.as_object_mut()
                .expect("a turn is an object")
                .remove(key);
            assert!(
                serde_json::from_value::<RevTurn>(wire).is_err(),
                "a turn with no {key} decodes",
            );
        }
        let mut wire = full.clone();
        wire["future_field"] = json!(true);
        assert!(serde_json::from_value::<RevTurn>(wire).is_err());
        let mut wire = full;
        wire["mode"] = json!("future_mode");
        wire["waivers"] = json!([{"kind": "future_kind"}]);
        let turn: RevTurn = decode(wire);
        assert_eq!(turn.mode, RevMode::Unknown);
        assert_eq!(&*turn.waivers, [Waiver::Unknown]);
    }

    #[test]
    fn a_seed_phase_reads_as_breached_unless_it_is_known_and_inside_the_vocab() {
        let phases = [
            (SeedPhase::Open, "open", Phase::Open),
            (SeedPhase::Committed, "committed", Phase::Committed),
            (SeedPhase::Breached, "breached", Phase::Breached),
        ];
        for (seed, name, phase) in phases {
            assert_eq!(encode(&seed), json!(name));
            assert_eq!(decode::<SeedPhase>(json!(name)), seed);
            assert_eq!(SeedPhase::from(phase), seed);
            assert_eq!(seed.vocab_index(), Some(1));
            assert_eq!(seed.to_phase(0), Phase::Breached, "{name} outside vocab 0");
            for vocab in [1, 2, u32::MAX] {
                assert_eq!(seed.to_phase(vocab), phase, "{name} in vocab {vocab}");
            }
        }
        assert_eq!(
            decode::<SeedPhase>(json!("future_phase")),
            SeedPhase::Unknown
        );
        assert_eq!(SeedPhase::Unknown.vocab_index(), None);
        for vocab in [0, 1, u32::MAX] {
            assert_eq!(SeedPhase::Unknown.to_phase(vocab), Phase::Breached);
        }

        let seed = UnitSeed {
            seq: 4,
            phase: SeedPhase::Committed,
        };
        assert_eq!(encode(&seed), json!({"seq": 4, "phase": "committed"}));
        assert_eq!(decode::<UnitSeed>(encode(&seed)), seed);
        let missing: UnitSeed = decode(json!({"seq": 4}));
        assert_eq!(missing.phase, SeedPhase::Unknown);
        assert_eq!(missing.phase.to_phase(1), Phase::Breached);
        let later: UnitSeed = decode(json!({"phase": "future_phase", "future_field": 1}));
        assert_eq!(
            later,
            UnitSeed {
                seq: 0,
                phase: SeedPhase::Unknown,
            }
        );
    }

    #[test]
    fn a_demotion_takes_a_default_for_each_field() {
        assert_eq!(decode::<Demotion>(json!({})), Demotion::default());
        let later: Demotion = decode(json!({"violations": 2, "future_field": "x"}));
        assert_eq!(
            later,
            Demotion {
                violations: 2,
                cleared: 0
            }
        );
        assert_eq!(encode(&later), json!({"violations": 2}));
    }

    /// A cleared entry keeps its count and encodes `cleared`. A reader that
    /// drops `cleared` sees a count above zero, so it keeps the demotion.
    #[test]
    fn a_cleared_demotion_round_trips() {
        let cleared = Demotion {
            violations: 3,
            cleared: 3,
        };
        assert!(!cleared.active());
        assert_eq!(encode(&cleared), json!({"violations": 3, "cleared": 3}));
        assert_eq!(decode::<Demotion>(encode(&cleared)), cleared);
        let older = Demotion {
            violations: 3,
            cleared: 0,
        };
        assert!(
            older.active(),
            "a reader with no `cleared` keeps the demotion"
        );
        assert!(!Demotion::default().active(), "no violation, no demotion");
    }
}
