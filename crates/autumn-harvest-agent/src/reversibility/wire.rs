//! The wire types of a call and its outcome (issues #2983 and #2988).
//!
//! Section 1.3 of `docs/design/DESIGN-2972.md` holds every rule. Phase 0
//! ships these types only, and no code sets or reads them yet. Each later
//! phase first sets its own fields.
//!
//! - [`RevMode`] and [`RevCall`] exist only under opt-in. [`RevCall`] requires
//!   every field and refuses an unknown one, so an old activity fails the
//!   decode and does not run the call.
//! - [`IrreversibleEffect`], [`OutcomeKind`] and [`UnknownCause`] each have a
//!   catch-all variant. A value that this binary does not know decodes to it.
//! - No wire enum here derives `Default` or `Ord`. [`RevMode::rank`] gives
//!   the order of the modes.

use serde::{Deserialize, Serialize};

use super::Reversibility;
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
/// Phase 2 of issue #2972 first produces it. `Other` is the catch-all, and
/// the workflow reads it as an unknown outcome.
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
    /// A cause that this binary does not know.
    #[serde(other)]
    Other,
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{IrreversibleEffect, OutcomeKind, RevCall, RevMode, UnknownCause, UnknownOutcome};
    use crate::reversibility::{Basis, CallClass, Residue, Reversibility};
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
}
