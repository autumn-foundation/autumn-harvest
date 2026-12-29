use proptest::prelude::*;
use rhai::{Dynamic, Scope};
use serde_json::{Value, json};

use super::{
    Condition, ENGINE_VERSION, MAX_COLLECTION_ITEMS, MAX_DEPTH, MAX_SOURCE_BYTES, bind, engine,
    is_identifier,
};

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
    assert_eq!(eval0("7 % 3"), Ok(json!(1)));
    assert_eq!(eval0("1.5 + 1"), Ok(json!(2.5)));
    assert_eq!(eval0("\"a\" + \"b\""), Ok(json!("ab")));
    assert_eq!(eval0("[1, 2].len()"), Ok(json!(2)));
    assert_eq!(
        eval0("if 1 > 0 { \"yes\" } else { \"no\" }"),
        Ok(json!("yes"))
    );
    assert_eq!(eval0("()"), Ok(Value::Null));
}

#[test]
fn integer_errors_fail_the_condition() {
    assert!(eval0("1 / 0").is_err());
    assert!(eval0("9223372036854775807 + 1").is_err());
    let c = Condition::compile("1 / 0 == 0", &[]).unwrap();
    assert!(!c.evaluate(&[]));
}

#[test]
fn upstream_fields_indexes_and_functions() {
    let out = json!({"items": [1, 2, 3], "name": "Fetch", "ok": true});
    let names = ["fetch"];
    let outs = [out];
    let v = |s: &str| value(s, &names, &outs);
    assert_eq!(v("fetch.items.len() > 2"), Ok(json!(true)));
    assert_eq!(v("fetch.items[0] == 1"), Ok(json!(true)));
    assert_eq!(v("fetch[\"name\"].starts_with(\"Fe\")"), Ok(json!(true)));
    assert_eq!(v("fetch.name.contains(\"tc\")"), Ok(json!(true)));
    assert_eq!(v("\"ok\" in fetch"), Ok(json!(true)));
    assert_eq!(v("\"nope\" in fetch"), Ok(json!(false)));
    assert_eq!(v("2 in fetch.items"), Ok(json!(true)));
    assert_eq!(v("fetch.missing == ()"), Ok(json!(true)));
    assert_eq!(v("upstream.fetch.ok"), Ok(json!(true)));
}

#[test]
fn a_name_that_is_not_an_identifier_is_in_the_upstream_map() {
    let names = ["fetch-orders"];
    let outs = [json!(5)];
    assert_eq!(
        value("upstream[\"fetch-orders\"] > 4", &names, &outs),
        Ok(json!(true))
    );
}

#[test]
fn evaluate_turns_errors_and_non_bools_into_false() {
    let names = ["a"];
    let c = |s: &str| Condition::compile(s, &names).unwrap();
    assert!(c("a > 1").evaluate(&[json!(2)]));
    assert!(!c("a > 1").evaluate(&[json!(0)]));
    assert!(!c("a").evaluate(&[json!(1)]), "a non-bool is false");
    assert!(
        !c("a.missing > 1").evaluate(&[json!({})]),
        "an error is false"
    );
    assert!(!c("a > 1").evaluate(&[]), "a missing output is ()");
}

#[test]
fn compile_refuses_statements_unknown_names_and_locked_symbols() {
    for source in [
        "a +",
        "let x = 1; x",
        "while true {}",
        "loop { break; }",
        "fn f() { 1 }",
        "import \"m\" as m; true",
        "missing > 1",
        "eval(\"1\")",
        "2.0 ** 3.0",
        "timestamp()",
        "sin(1.0) > 0.0",
    ] {
        let compiled = Condition::compile(source, &["a"]);
        let refused =
            compiled.is_err() || compiled.is_ok_and(|c| c.evaluate_value(&[json!(1)]).is_err());
        assert!(refused, "{source} must be refused");
    }
    let e = Condition::compile("1 +", &[]).unwrap_err();
    assert!(e.offset <= 3, "{e}");
}

#[test]
fn print_and_debug_have_no_output_and_run() {
    assert_eq!(eval0("print(\"x\") == ()"), Ok(json!(true)));
    assert_eq!(eval0("debug(\"y\") == ()"), Ok(json!(true)));
}

#[test]
fn a_name_bound_twice_is_ambiguous() {
    let e = Condition::compile("a > 1", &["a", "a"]).unwrap_err();
    assert!(e.message.contains("ambiguous"), "{e}");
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
    // A large output stays readable, but a new collection over the cap fails.
    let big = Value::Array(vec![json!(1); MAX_COLLECTION_ITEMS]);
    assert_eq!(
        value("a.len()", &["a"], std::slice::from_ref(&big)),
        Ok(json!(MAX_COLLECTION_ITEMS))
    );
    assert!(value("(a + a).len() > 0", &["a"], &[big]).is_err());
    assert!(eval0("\"x\".pad(100000, \"y\") == \"\"").is_err());
}

#[test]
fn identifiers() {
    assert!(is_identifier("fetch_2"));
    assert!(!is_identifier("_x"));
    assert!(!is_identifier(""));
    assert!(!is_identifier("2x"));
    assert!(!is_identifier("a-b"));
    assert!(!is_identifier("in"));
    assert!(!is_identifier("is"));
    assert!(!is_identifier("yield"));
    assert!(!is_identifier("upstream"));
    assert!(!is_identifier("is"));
}

/// Each short name that [`is_identifier`] accepts compiles as a condition
/// name. Rhai reserves some words that are not keywords, such as `is`.
#[test]
fn each_accepted_short_name_compiles() {
    let tail: Vec<char> = ('a'..='z').chain('0'..='9').chain(['_']).collect();
    let mut names = Vec::new();
    for first in 'a'..='z' {
        names.push(first.to_string());
        for second in &tail {
            names.push(format!("{first}{second}"));
            for third in &tail {
                names.push(format!("{first}{second}{third}"));
            }
        }
    }
    for name in names.iter().filter(|n| is_identifier(n)) {
        let compiled = Condition::compile(&format!("{name} != ()"), &[name.as_str()]);
        assert!(compiled.is_ok(), "{name}: {compiled:?}");
    }
}

/// The engine takes each name that `is_identifier` accepts. The test tries
/// every short lowercase name, because `RESERVED` is a copy of the engine
/// list and once missed `is`.
#[test]
fn a_condition_can_use_each_short_identifier() {
    let letters = || (b'a'..=b'z').map(char::from);
    let pairs = letters().flat_map(|a| letters().map(move |b| format!("{a}{b}")));
    let refused: Vec<String> = letters()
        .map(String::from)
        .chain(pairs)
        .filter(|name| is_identifier(name))
        .filter(|name| Condition::compile(&format!("{name} != ()"), &[name.as_str()]).is_err())
        .collect();
    assert!(refused.is_empty(), "the engine refuses {refused:?}");
}

/// The `=` pin in `Cargo.toml` and the lock file name the release that
/// [`ENGINE_VERSION`] states.
#[test]
fn the_engine_pin_matches_the_stated_version() {
    let manifest = include_str!("../../Cargo.toml");
    assert!(
        manifest.contains(&format!("rhai = {{ version = \"={ENGINE_VERSION}\"")),
        "Cargo.toml must pin rhai to ={ENGINE_VERSION}"
    );
    // A Windows checkout can turn each line end into CRLF.
    let lock = include_str!("../../../../Cargo.lock").replace("\r\n", "\n");
    assert!(
        lock.contains(&format!("name = \"rhai\"\nversion = \"{ENGINE_VERSION}\"")),
        "Cargo.lock must hold rhai {ENGINE_VERSION}"
    );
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
            "a.len()", "a.x", "a[0]", "a[\"x\"]", "!a", "-a", "a && b", "a || b",
            "if a { a } else { b }", "a.contains(b)", "type_of(a)", "upstream.a == a",
        ] {
            let c = Condition::compile(source, &["a", "b"]).unwrap();
            let outputs = [a.clone(), b.clone()];
            prop_assert_eq!(c.evaluate_value(&outputs), c.evaluate_value(&outputs));
            prop_assert_eq!(c.evaluate(&outputs), c.evaluate(&outputs));
        }
    }

    /// An output that the text does not name is not copied. The result is
    /// the same as with every output bound.
    #[test]
    fn an_unread_output_changes_no_result(
        a in json_value(), ab in json_value(), dashed in json_value(),
    ) {
        let names = ["a", "ab", "c-d"];
        let outputs = [a, ab, dashed];
        for source in [
            "1 < 2", "a", "ab", "a == ab", "a.x == ()", "a.len() > 1", "ab in [a]",
            "upstream", "upstream.a", "upstream[\"c-d\"]", "upstream.len()",
            "upstream.ab == ab", "`${ab + \"\"}`", "\"a\" in upstream",
            "is_def_var(\"a\")", "is_def_var(\"a\" + \"b\")", "is_def_var(\"up\" + \"stream\")",
            "is_def_var(\"no\")", "a[0]", "if ab == () { a } else { ab }",
        ] {
            let c = Condition::compile(source, &names).unwrap();
            let mut scope = Scope::new();
            bind(&mut scope, &names, "a ab upstream", |i| outputs.get(i));
            let all = engine()
                .eval_ast_with_scope::<Dynamic>(&mut scope, &c.ast)
                .map_err(|e| e.to_string())
                .and_then(|v| rhai::serde::from_dynamic::<Value>(&v).map_err(|e| e.to_string()));
            prop_assert_eq!(c.evaluate_value(&outputs), all, "{}", source);
        }
    }

    /// A JSON output reads back unchanged.
    #[test]
    fn an_output_round_trips(a in json_value()) {
        let c = Condition::compile("a", &["a"]).unwrap();
        prop_assert_eq!(c.evaluate_value(std::slice::from_ref(&a)), Ok(a));
    }
}
