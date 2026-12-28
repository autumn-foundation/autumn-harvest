use proptest::prelude::*;
use serde_json::{Value, json};

use super::{Condition, MAX_DEPTH, MAX_NODES, MAX_SOURCE_BYTES, is_identifier};

fn value(source: &str, names: &[&str], outputs: &[Value]) -> Result<Value, String> {
    Condition::compile(source, names)
        .map_err(|e| e.to_string())?
        .evaluate_value(outputs)
}

fn eval0(source: &str) -> Result<Value, String> {
    value(source, &[], &[])
}

#[test]
fn literals_and_arithmetic() {
    assert_eq!(eval0("1 + 2 * 3"), Ok(json!(7)));
    assert_eq!(eval0("(1 + 2) * 3"), Ok(json!(9)));
    assert_eq!(eval0("7 / 2"), Ok(json!(3)));
    assert_eq!(eval0("-7 / 2"), Ok(json!(-3)));
    assert_eq!(eval0("7 % 3"), Ok(json!(1)));
    assert_eq!(eval0("1.5 + 1"), Ok(json!(2.5)));
    assert_eq!(eval0("2e2"), Ok(json!(200.0)));
    assert_eq!(eval0("'a' + \"b\""), Ok(json!("ab")));
    assert_eq!(eval0("[1] + [2]"), Ok(json!([1, 2])));
    assert_eq!(eval0("-(3)"), Ok(json!(-3)));
    assert_eq!(eval0("null"), Ok(Value::Null));
    assert_eq!(eval0("'\\u0041\\n\\t\\'\\\"\\\\'"), Ok(json!("A\n\t'\"\\")));
}

#[test]
fn integer_errors_are_values() {
    assert!(eval0("1 / 0").is_err());
    assert!(eval0("1 % 0").is_err());
    assert!(eval0("9223372036854775807 + 1").is_err());
    assert!(eval0("-9223372036854775807 - 2").is_err());
    assert!(eval0("1.5 % 1").is_err());
    assert!(eval0("1e308 * 10.0").is_err());
}

#[test]
fn comparisons_cross_number_kinds() {
    assert_eq!(eval0("1 == 1.0"), Ok(json!(true)));
    assert_eq!(eval0("1 < 1.5"), Ok(json!(true)));
    assert_eq!(eval0("'a' < 'b'"), Ok(json!(true)));
    assert_eq!(
        eval0("2 >= 2 && 2 <= 2 && 3 > 2 && 1 != 2"),
        Ok(json!(true))
    );
    assert_eq!(eval0("[1, 2] == [1.0, 2]"), Ok(json!(true)));
    assert_eq!(eval0("'a' == 1"), Ok(json!(false)));
    assert!(eval0("'a' < 1").is_err());
}

#[test]
fn large_numbers_compare_exactly() {
    // 2^53 + 1 has no exact double, so a rounded compare calls it equal.
    assert_eq!(
        eval0("9007199254740993 == 9007199254740992.0"),
        Ok(json!(false))
    );
    assert_eq!(
        eval0("9007199254740993 > 9007199254740992.0"),
        Ok(json!(true))
    );
    assert_eq!(
        eval0("9007199254740992.0 < 9007199254740993"),
        Ok(json!(true))
    );
    assert_eq!(eval0("-3 < -2.5"), Ok(json!(true)));
    assert_eq!(eval0("-2 > -2.5"), Ok(json!(true)));
    assert_eq!(eval0("2 == 2.0"), Ok(json!(true)));
    assert_eq!(eval0("1 < 1e300"), Ok(json!(true)));
    // Integers above i64::MAX keep their exact value in a compare.
    let big = [
        json!(18_446_744_073_709_551_615_u64),
        json!(18_446_744_073_709_551_614_u64),
    ];
    assert_eq!(value("a == b", &["a", "b"], &big), Ok(json!(false)));
    assert_eq!(value("a > b", &["a", "b"], &big), Ok(json!(true)));
    assert_eq!(value("a > 1", &["a", "b"], &big), Ok(json!(true)));
    // Arithmetic has no exact form for them, so it fails.
    assert!(value("a + 1", &["a", "b"], &big).is_err());
}

#[test]
fn logic_follows_cel_error_rules() {
    assert_eq!(eval0("false && (1 / 0 == 1)"), Ok(json!(false)));
    assert_eq!(eval0("(1 / 0 == 1) && false"), Ok(json!(false)));
    assert_eq!(eval0("true || (1 / 0 == 1)"), Ok(json!(true)));
    assert_eq!(eval0("(1 / 0 == 1) || true"), Ok(json!(true)));
    assert!(eval0("(1 / 0 == 1) || false").is_err());
    assert!(eval0("true && 1").is_err());
    assert_eq!(eval0("!false"), Ok(json!(true)));
    assert_eq!(eval0("true ? 1 : 2"), Ok(json!(1)));
    assert_eq!(eval0("false ? 1 : 2"), Ok(json!(2)));
    assert!(eval0("1 ? 1 : 2").is_err());
}

#[test]
fn upstream_fields_indexes_and_functions() {
    let names = ["fetch", "score"];
    let outputs = [
        json!({"items": [1, 2, 3], "name": "Invoices", "meta": {"k": "v"}}),
        json!(0.7),
    ];
    let v = |s: &str| value(s, &names, &outputs);
    assert_eq!(v("size(fetch.items) > 2"), Ok(json!(true)));
    assert_eq!(v("fetch.items.size()"), Ok(json!(3)));
    assert_eq!(v("fetch.items[0]"), Ok(json!(1)));
    assert_eq!(v("fetch['name']"), Ok(json!("Invoices")));
    assert_eq!(v("fetch.name.startsWith('Inv')"), Ok(json!(true)));
    assert_eq!(v("fetch.name.endsWith('ces')"), Ok(json!(true)));
    assert_eq!(v("fetch.name.contains('voi')"), Ok(json!(true)));
    assert_eq!(v("has(fetch.meta)"), Ok(json!(true)));
    assert_eq!(v("has(fetch.missing)"), Ok(json!(false)));
    assert_eq!(v("'k' in fetch.meta"), Ok(json!(true)));
    assert_eq!(v("2 in fetch.items"), Ok(json!(true)));
    assert_eq!(v("score > 0.5"), Ok(json!(true)));
    assert_eq!(v("int(score * 10)"), Ok(json!(7)));
    assert_eq!(v("double(1)"), Ok(json!(1.0)));
    assert_eq!(v("int('42') + 1"), Ok(json!(43)));
    assert_eq!(v("string(3) + string(true)"), Ok(json!("3true")));
    assert_eq!(v("size('héllo')"), Ok(json!(5)));
    assert!(v("fetch.missing == 1").is_err());
    assert!(v("fetch.items[9]").is_err());
    assert!(v("fetch.items[-1]").is_err());
    assert!(v("score.x").is_err());
    assert!(v("int('x')").is_err());
}

#[test]
fn evaluate_turns_errors_and_non_bools_into_false() {
    let cond = Condition::compile("a.missing", &["a"]).unwrap();
    assert!(!cond.evaluate(&[json!({})]));
    let cond = Condition::compile("1", &[]).unwrap();
    assert!(!cond.evaluate(&[]));
    let cond = Condition::compile("a == null", &["a"]).unwrap();
    assert!(cond.evaluate(&[]), "a missing output reads as null");
    assert_eq!(cond.source(), "a == null");
}

#[test]
fn compile_refuses_bad_text_with_an_offset() {
    let e = Condition::compile("fetch.x > 1", &["other"]).unwrap_err();
    assert_eq!(e.offset, 0);
    assert!(e.message.contains("not an upstream"), "{e}");
    let e = Condition::compile("a == ", &["a"]).unwrap_err();
    assert_eq!(e.offset, 5);
    for bad in [
        "1 +",
        "(1",
        "'open",
        "1 2",
        "a.",
        "a.foo()",
        "has(1)",
        "size(1, 2)",
        "'a'.contains()",
        "12abc",
        "99999999999999999999",
        "1 # 2",
        "while",
        "'\\q'",
        "'\\u12'",
        "'line\nbreak'",
        "[1,",
        "true ? 1",
    ] {
        assert!(
            Condition::compile(bad, &["a"]).is_err(),
            "{bad} must not parse"
        );
    }
}

#[test]
fn a_name_bound_twice_is_ambiguous() {
    let e = Condition::compile("a > 1", &["a", "a"]).unwrap_err();
    assert!(e.message.contains("two upstreams"), "{e}");
    assert!(Condition::compile("1 > 0", &["a", "a"]).is_ok());
}

#[test]
fn limits_hold() {
    let long = "1".repeat(MAX_SOURCE_BYTES + 1);
    assert!(Condition::compile(&long, &[]).is_err());
    let deep = format!(
        "{}1{}",
        "(".repeat(MAX_DEPTH + 1),
        ")".repeat(MAX_DEPTH + 1)
    );
    assert!(Condition::compile(&deep, &[]).is_err());
    let nots = format!("{}true", "!".repeat(MAX_DEPTH + 1));
    assert!(Condition::compile(&nots, &[]).is_err());
    let wide = vec!["1"; MAX_NODES + 1].join(" + ");
    assert!(Condition::compile(&wide, &[]).is_err());
}

#[test]
fn identifiers() {
    assert!(is_identifier("fetch_2"));
    assert!(is_identifier("_x"));
    assert!(!is_identifier(""));
    assert!(!is_identifier("2x"));
    assert!(!is_identifier("a-b"));
    assert!(!is_identifier("in"));
    assert!(!is_identifier("size"));
}

fn json_leaf() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(Value::from),
        (-1.0e6f64..1.0e6).prop_map(Value::from),
        "[a-z]{0,6}".prop_map(Value::String),
    ]
}

fn json_value() -> impl Strategy<Value = Value> {
    json_leaf().prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            prop::collection::btree_map("[a-z]{1,3}", inner, 0..4)
                .prop_map(|m| Value::Object(m.into_iter().collect())),
        ]
    })
}

proptest! {
    /// Each condition is a pure function of the outputs: two evaluations of
    /// one input agree, and none of them panics.
    #[test]
    fn evaluation_is_deterministic(a in json_value(), b in json_value()) {
        for source in [
            "a == b", "a < b", "a + b", "a - b", "a * b", "a / b", "a % b", "a in b",
            "size(a)", "has(a.x)", "a.x", "a[0]", "a['x']", "!a", "-a", "a && b",
            "a || b", "a ? a : b", "int(a)", "double(a)", "string(a)", "a.contains(b)",
        ] {
            let cond = Condition::compile(source, &["a", "b"]).unwrap();
            let outputs = [a.clone(), b.clone()];
            prop_assert_eq!(cond.evaluate_value(&outputs), cond.evaluate_value(&outputs));
        }
    }

    /// Equality is reflexive on every JSON value.
    #[test]
    fn equality_is_reflexive(a in json_value()) {
        let cond = Condition::compile("a == a", &["a"]).unwrap();
        prop_assert!(cond.evaluate(&[a]));
    }

    /// Any text either parses or gives an error. It never panics.
    #[test]
    fn any_text_compiles_or_errs(source in "\\PC{0,64}") {
        let _ = Condition::compile(&source, &["a"]);
    }
}
