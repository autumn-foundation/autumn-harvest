//! Property tests for [`autumn_harvest::completion_trigger`] condition
//! evaluation (Tier B target 11).
//!
//! Contract under test:
//! - `TriggerCondition::evaluate` is **total** (never panics) for a bounded
//!   condition against an arbitrary JSON value;
//! - `gate_stored_condition` is **total**, including on an arbitrary/corrupt
//!   stored `Value` (which must resolve to `Invalid`, never a panic);
//! - for a valid, round-trippable condition, `gate_stored_condition(Some(json),
//!   v)` agrees with `evaluate`: `Pass` iff `evaluate` is `true`, else `Unmet`
//!   (this also exercises the `TriggerCondition` serde round-trip);
//! - `gate_stored_condition(None, _)` is always `Pass` (legacy unconditional).
//! - `plan_trigger_fire` is total on arbitrary stored columns and output.
//! - For a valid guard, the fire plan agrees with the gate: a pass starts the
//!   target with the passthrough input, and an unmet guard records a row.

use autumn_harvest::completion_trigger::{
    CompletionTriggerView, ConditionGate, FirePlan, FireSource, InputMapping,
    OUTCOME_CONDITION_UNMET, TerminalState, TriggerCondition, gate_stored_condition,
    plan_trigger_fire,
};
use autumn_harvest::types::ExecutionId;
use proptest::prelude::*;
use serde_json::Value;

use super::prop_config::config;

/// Bounded, finite JSON leaf values.
fn json_leaf() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        (-1.0e6f64..1.0e6).prop_map(Value::from),
        "[a-z0-9]{0,8}".prop_map(Value::from),
    ]
}

/// Bounded recursive JSON value (depth <= 3): the evaluation target.
fn json_value() -> impl Strategy<Value = Value> {
    json_leaf().prop_recursive(3, 16, 5, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..4).prop_map(Value::from),
            proptest::collection::hash_map("[a-c]", inner, 0..4)
                .prop_map(|m| Value::Object(m.into_iter().collect())),
        ]
    })
}

/// Dotted path with no empty segments (or the whole-output empty path).
fn path() -> impl Strategy<Value = String> {
    prop_oneof![Just(String::new()), "[a-c](\\.[a-c]){0,2}"]
}

/// Bounded recursive `TriggerCondition` (well within the depth/node caps so
/// `validate()` is `Ok`).
fn condition() -> impl Strategy<Value = TriggerCondition> {
    let leaf = prop_oneof![
        (path(), json_value()).prop_map(|(p, v)| TriggerCondition::Eq { path: p, value: v }),
        (path(), json_value()).prop_map(|(p, v)| TriggerCondition::NotEq { path: p, value: v }),
        (path(), json_value())
            .prop_map(|(p, v)| TriggerCondition::GreaterThan { path: p, value: v }),
        (path(), json_value())
            .prop_map(|(p, v)| TriggerCondition::GreaterThanOrEq { path: p, value: v }),
        (path(), json_value()).prop_map(|(p, v)| TriggerCondition::LessThan { path: p, value: v }),
        (path(), json_value())
            .prop_map(|(p, v)| TriggerCondition::LessThanOrEq { path: p, value: v }),
        (path(), proptest::collection::vec(json_value(), 0..8))
            .prop_map(|(p, values)| TriggerCondition::In { path: p, values }),
        path().prop_map(|p| TriggerCondition::Exists { path: p }),
        path().prop_map(|p| TriggerCondition::IsNull { path: p }),
    ];
    leaf.prop_recursive(4, 32, 4, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..4).prop_map(TriggerCondition::All),
            proptest::collection::vec(inner.clone(), 0..4).prop_map(TriggerCondition::Any),
            inner.prop_map(|c| TriggerCondition::Not(Box::new(c))),
        ]
    })
}

proptest! {
    #![proptest_config(config())]

    /// `evaluate` never panics for a bounded condition and arbitrary value.
    #[test]
    fn evaluate_is_total(cond in condition(), value in json_value()) {
        let _ = cond.evaluate(&value);
    }

    /// For a valid condition, the stored-gate agrees with direct evaluation, and
    /// never returns `Invalid` (it round-trips through JSON cleanly).
    #[test]
    fn gate_agrees_with_evaluate_for_valid_conditions(
        cond in condition(),
        value in json_value(),
    ) {
        // The generator stays within the caps, but guard defensively so the
        // property is honest even if a future generator tweak drifts over.
        prop_assume!(cond.validate().is_ok());

        let json = serde_json::to_value(&cond).unwrap();
        let gate = gate_stored_condition(Some(&json), &value);
        let expected = if cond.evaluate(&value) {
            ConditionGate::Pass
        } else {
            ConditionGate::Unmet
        };
        prop_assert_eq!(gate, expected, "gate disagreed with evaluate for {:?}", cond);
    }

    /// `gate_stored_condition` is total on an arbitrary/corrupt stored value —
    /// it never panics; an undeserializable guard resolves to `Invalid`.
    #[test]
    fn gate_is_total_on_arbitrary_stored(stored in json_value(), value in json_value()) {
        let _ = gate_stored_condition(Some(&stored), &value);
    }

    /// No stored condition is always `Pass` (byte-identical legacy behaviour).
    #[test]
    fn gate_none_is_always_pass(value in json_value()) {
        prop_assert_eq!(gate_stored_condition(None, &value), ConditionGate::Pass);
    }
}

/// A stored trigger with the given JSON columns.
fn view(states: Value, mapping: Value, condition: Option<Value>) -> CompletionTriggerView {
    CompletionTriggerView {
        id: uuid::Uuid::from_u128(1),
        source_workflow_name: "source".to_string(),
        terminal_states: states,
        target_workflow_name: "target".to_string(),
        input_mapping: mapping,
        queue_name: None,
        is_static: false,
        created_at: jiff::Timestamp::UNIX_EPOCH,
        updated_at: jiff::Timestamp::UNIX_EPOCH,
        condition,
    }
}

/// Each terminal state.
fn terminal_state() -> impl Strategy<Value = TerminalState> {
    prop_oneof![
        Just(TerminalState::Completed),
        Just(TerminalState::Failed),
        Just(TerminalState::Cancelled),
        Just(TerminalState::TimedOut),
        Just(TerminalState::Terminated),
    ]
}

proptest! {
    #![proptest_config(config())]

    /// The fire plan never panics on arbitrary stored columns and output.
    #[test]
    fn plan_trigger_fire_is_total(
        states in json_value(),
        mapping in json_value(),
        stored in proptest::option::of(json_value()),
        output in proptest::option::of(json_value()),
        state in terminal_state(),
        schema in proptest::option::of(json_value()),
    ) {
        let source = FireSource {
            exec_id: ExecutionId::new(),
            workflow_id: "w",
            workflow_name: "source",
            error: None,
        };
        let _ = plan_trigger_fire(
            &view(states, mapping, stored),
            state,
            output.as_ref(),
            &source,
            || schema,
        );
    }

    /// For a valid guard, the fire plan follows the gate.
    #[test]
    fn plan_trigger_fire_agrees_with_the_gate(cond in condition(), output in json_value()) {
        prop_assume!(cond.validate().is_ok());
        let stored = serde_json::to_value(&cond).unwrap();
        let gate = gate_stored_condition(Some(&stored), &output);
        let source = FireSource {
            exec_id: ExecutionId::new(),
            workflow_id: "w",
            workflow_name: "source",
            error: None,
        };
        let plan = plan_trigger_fire(
            &view(
                serde_json::json!(["Completed"]),
                serde_json::to_value(InputMapping::Passthrough).unwrap(),
                Some(stored),
            ),
            TerminalState::Completed,
            Some(&output),
            &source,
            || None,
        );
        match gate {
            ConditionGate::Pass => match plan {
                FirePlan::Start { input, .. } => prop_assert_eq!(input, output),
                other => prop_assert!(false, "a passed guard starts the target: {:?}", other),
            },
            ConditionGate::Unmet => prop_assert_eq!(
                plan,
                FirePlan::Record { outcome: OUTCOME_CONDITION_UNMET }
            ),
            ConditionGate::Invalid => prop_assert!(false, "a valid guard is never invalid"),
        }
    }
}
