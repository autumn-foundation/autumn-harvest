use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use proptest::prelude::*;
use serde_json::{Value, json};

use super::cache::{DagCache, lookup, same_json};
use super::store::{ActivateDecision, Expected, decide_activate};
use super::workflow::{build_pin, load};
use super::*;
use crate::dag::{DagBuildError, DagBuilder, DagDefinition, DagInputBinding, GateTimeoutAction};
use crate::policy::{JitterPolicy, MapFailurePolicy, RetryPolicy, TriggerRule};

fn doc(value: &Value) -> StoredDagDocument {
    StoredDagDocument::from_json(&value.to_string()).unwrap()
}

fn compile(value: &Value) -> Result<DagDefinition, StoredDagError> {
    StoredDagDocument::from_json(&value.to_string())?.compile()
}

/// The shape of a definition, for comparison: tasks with their conditions
/// as text, and the levels.
fn shape(def: &DagDefinition) -> String {
    format!("{:?} {:?}", def.tasks(), def.execution_levels())
}

fn full_document() -> Value {
    json!({
        "harvest_dag": 1,
        "name": "invoices",
        "default_queue": "integrations",
        "tasks": [
            {"activity": "fetch", "timeout": "30s",
             "retry": {"max_attempts": 5, "initial_interval": "2s", "backoff_coefficient": 1.5,
                       "max_interval": "1m", "non_retryable_errors": ["Auth"], "jitter": "none"}},
            {"activity": "split", "input_from": "fetch", "when": "fetch.items.len() > 1"},
            {"activity": "post", "map_over": "split", "map_failure": "collect_all",
             "queue": "jira", "compensate": "unpost"},
            {"signal_gate": {"signal": "approved", "timeout": "4h", "on_timeout": "continue"},
             "upstream": ["post"]},
            {"activity": "report", "upstream": ["approved"], "trigger_rule": "all_done",
             "input_from": {"posted": "post", "approval": "approved"}},
            {"activity": "notify", "input_from": ["fetch", "report"]}
        ]
    })
}

#[test]
fn a_full_document_compiles_to_the_expected_definition() {
    let def = compile(&full_document()).unwrap();
    let tasks = def.tasks();
    assert_eq!(tasks.len(), 6);

    let fetch = &tasks[0];
    assert_eq!(fetch.activity_name, "fetch");
    assert_eq!(fetch.queue.as_deref(), Some("integrations"));
    assert_eq!(fetch.start_to_close, Some(Duration::from_secs(30)));
    assert_eq!(
        fetch.retry_policy,
        Some(RetryPolicy {
            max_attempts: 5,
            initial_interval: Duration::from_secs(2),
            backoff_coefficient: 1.5,
            max_interval: Duration::from_secs(60),
            non_retryable_errors: vec!["Auth".to_string()],
            jitter: JitterPolicy::None,
        })
    );

    let split = &tasks[1];
    assert_eq!(split.upstreams, [0]);
    assert_eq!(split.input_from, Some(DagInputBinding::Single(0)));
    let condition = split.condition.as_ref().unwrap();
    assert_eq!(condition.source(), Some("fetch.items.len() > 1"));
    assert!(condition.evaluate(&[json!({"items": [1, 2]})]));
    assert!(!condition.evaluate(&[json!({"items": [1]})]));

    let post = &tasks[2];
    assert_eq!(post.map_upstream, Some(1));
    assert_eq!(post.map_failure_policy, MapFailurePolicy::CollectAll);
    assert_eq!(post.queue.as_deref(), Some("jira"));
    assert_eq!(post.compensate.as_deref(), Some("unpost"));

    let gate = tasks[3].signal.as_ref().unwrap();
    assert_eq!(gate.signal_name, "approved");
    assert_eq!(gate.timeout, Some(Duration::from_hours(4)));
    assert_eq!(gate.on_timeout, GateTimeoutAction::Continue);

    let report = &tasks[4];
    assert_eq!(report.trigger_rule, TriggerRule::AllDone);
    let Some(DagInputBinding::Merged(sources)) = &report.input_from else {
        panic!("report binds a merged input");
    };
    let keys: Vec<&str> = sources.iter().map(|s| s.key.as_str()).collect();
    assert_eq!(keys, ["approval", "posted"]);

    let Some(DagInputBinding::Merged(sources)) = &tasks[5].input_from else {
        panic!("notify binds a merged input");
    };
    let keys: Vec<&str> = sources.iter().map(|s| s.key.as_str()).collect();
    assert_eq!(keys, ["fetch", "report"]);

    // The gate sits alone in its level.
    assert!(def.execution_levels().contains(&vec![3]));
}

#[test]
fn a_forward_reference_resolves() {
    let def = compile(&json!({
        "harvest_dag": 1, "name": "fwd",
        "tasks": [
            {"activity": "b", "upstream": ["a"]},
            {"activity": "a"}
        ]
    }))
    .unwrap();
    assert_eq!(def.tasks()[0].upstreams, [1]);
    assert_eq!(def.execution_levels(), [vec![1], vec![0]]);
}

#[test]
fn the_canonical_form_round_trips_and_normalizes() {
    let written = json!({
        "harvest_dag": 1, "name": "norm",
        "tasks": [{"activity": "a", "timeout": "60s",
                   "retry": {"max_attempts": 2, "initial_interval": "1000ms"}}]
    });
    let parsed = doc(&written);
    let canonical = parsed.canonical_json().unwrap();
    assert!(canonical.contains(r#""timeout":"1m""#), "{canonical}");
    assert!(
        canonical.contains(r#""initial_interval":"1s""#),
        "{canonical}"
    );
    let again = StoredDagDocument::from_json(&canonical).unwrap();
    assert_eq!(again, parsed);
    assert_eq!(again.canonical_json().unwrap(), canonical);
    assert_eq!(parsed.content_hash().unwrap(), hash_text(&canonical));
    assert_eq!(parsed.content_hash().unwrap().len(), 64);
}

#[test]
fn durations_parse_and_print() {
    for (text, millis, canonical) in [
        ("0s", 0, "0s"),
        ("500ms", 500, "500ms"),
        ("1500ms", 1500, "1500ms"),
        ("90s", 90_000, "90s"),
        ("120s", 120_000, "2m"),
        ("2h", 7_200_000, "2h"),
        ("48h", 172_800_000, "2d"),
    ] {
        let d = DocDuration::parse(text).unwrap();
        assert_eq!(d.0, Duration::from_millis(millis), "{text}");
        assert_eq!(d.text(), canonical, "{text}");
    }
    for bad in [
        "",
        "5",
        "s",
        "5x",
        "1.5s",
        "-1s",
        "1s2",
        "9999999999999999s",
        "999999999999999d",
    ] {
        assert!(DocDuration::parse(bad).is_err(), "{bad} must not parse");
    }
    assert!(DocDuration::exact("n", Duration::from_micros(1500)).is_err());
}

#[test]
fn a_compiled_dag_exports_and_compiles_back_to_the_same_definition() {
    let mut dag = DagBuilder::with_default_queue("q");
    let fetch = dag
        .activity_named("fetch")
        .retry(RetryPolicy::exponential(3, Duration::from_millis(250)))
        .start_to_close(Duration::from_secs(10));
    let gate = dag
        .signal_gate_with_timeout("ok", Duration::from_secs(60), GateTimeoutAction::FailRun)
        .upstream(&fetch);
    let mapped = dag
        .map_activity_named("each")
        .over(&fetch)
        .map_failure_policy(MapFailurePolicy::CollectAll)
        .queue("other")
        .compensate_named("undo_each");
    let _merge = dag
        .activity_named("merge")
        .input_from_aliased(&[("x", &mapped), ("y", &gate)])
        .trigger_rule(TriggerRule::OneSuccess)
        .when("\"ok\" in each || ok == ()");
    let _all = dag.activity_named("all").input_from_all(&[&fetch, &mapped]);
    let _plain_gate = dag.signal_gate("wait").upstream(&fetch);
    let def = dag.build().unwrap();

    let exported = StoredDagDocument::from_definition("exported", Some("q"), &def).unwrap();
    let canonical = exported.canonical_json().unwrap();
    let back = StoredDagDocument::from_json(&canonical).unwrap();
    assert_eq!(back, exported);
    assert_eq!(shape(&back.compile().unwrap()), shape(&def));
    assert!(
        !canonical.contains(r#""queue":"q""#),
        "the default queue is not repeated"
    );
}

#[test]
fn an_export_refuses_what_a_document_cannot_hold() {
    let mut dag = DagBuilder::new();
    let a = dag.activity_named("a");
    let _b = dag.activity_named("b").upstream(&a).condition(|_| true);
    let def = dag.build().unwrap();
    assert!(matches!(
        StoredDagDocument::from_definition("x", None, &def),
        Err(StoredDagError::ClosureCondition { node }) if node == "b"
    ));

    let mut dag = DagBuilder::new();
    let _a = dag.activity_named("a");
    let _b = dag.activity_named("a");
    let def = dag.build().unwrap();
    assert!(matches!(
        StoredDagDocument::from_definition("x", None, &def),
        Err(StoredDagError::DuplicateNode { .. })
    ));

    let mut dag = DagBuilder::new();
    let _a = dag
        .activity_named("a")
        .start_to_close(Duration::from_micros(10));
    let def = dag.build().unwrap();
    assert!(matches!(
        StoredDagDocument::from_definition("x", None, &def),
        Err(StoredDagError::Unrepresentable { .. })
    ));
}

#[test]
fn when_on_the_builder_checks_names_at_build() {
    let mut dag = DagBuilder::new();
    let a = dag.activity_named("a");
    let _b = dag.activity_named("b").upstream(&a).when("missing > 1");
    let err = dag.build().unwrap_err();
    assert!(
        matches!(&err, DagBuildError::InvalidCondition { task, .. } if task == "b"),
        "{err}"
    );
    assert!(
        err.to_string().contains("Undefined variable: missing"),
        "{err}"
    );

    // A later closure replaces the text, and a later text replaces the closure.
    let mut dag = DagBuilder::new();
    let a = dag.activity_named("a");
    let _b = dag
        .activity_named("b")
        .upstream(&a)
        .when("bad bad")
        .condition(|_| true);
    assert!(dag.build().is_ok());
    let mut dag = DagBuilder::new();
    let a = dag.activity_named("a");
    let _b = dag
        .activity_named("b")
        .upstream(&a)
        .condition(|_| false)
        .when("true");
    let def = dag.build().unwrap();
    assert_eq!(
        def.tasks()[1].condition.as_ref().unwrap().source(),
        Some("true")
    );
    assert!(format!("{:?}", def.tasks()[1].condition).contains("\"true\""));
}

fn refused(value: &Value) -> StoredDagError {
    compile(value).unwrap_err()
}

fn one(task: &Value) -> Value {
    json!({"harvest_dag": 1, "name": "x", "tasks": [task]})
}

#[test]
#[allow(clippy::too_many_lines, reason = "one case per refusal")]
fn bad_documents_are_refused_with_a_precise_error() {
    assert!(matches!(
        refused(&json!({"harvest_dag": 2, "name": "x", "tasks": [{"activity": "a"}]})),
        StoredDagError::UnsupportedSchema {
            found: 2,
            supported: 1
        }
    ));
    assert!(matches!(
        refused(&json!({"harvest_dag": 1, "name": "x", "tasks": []})),
        StoredDagError::NoTasks
    ));
    assert!(matches!(
        refused(&json!({"harvest_dag": 1, "name": " x", "tasks": [{"activity": "a"}]})),
        StoredDagError::InvalidName { kind: "DAG", .. }
    ));
    assert!(matches!(
        refused(
            &json!({"harvest_dag": 1, "name": "x", "default_queue": "", "tasks": [{"activity": "a"}]})
        ),
        StoredDagError::InvalidName { kind: "queue", .. }
    ));
    assert!(matches!(
        refused(&one(&json!({}))),
        StoredDagError::NodeKind { index: 0 }
    ));
    assert!(matches!(
        refused(&one(
            &json!({"activity": "a", "signal_gate": {"signal": "s"}})
        )),
        StoredDagError::NodeKind { .. }
    ));
    assert!(matches!(
        refused(&one(&json!({"activity": "a\u{7}"}))),
        StoredDagError::InvalidName { kind: "node", .. }
    ));
    assert!(matches!(
        refused(&one(&json!({"activity": "a", "queue": ""}))),
        StoredDagError::InvalidName { kind: "queue", .. }
    ));
    assert!(matches!(
        refused(&one(&json!({"activity": "a", "compensate": ""}))),
        StoredDagError::InvalidName {
            kind: "compensator",
            ..
        }
    ));
    assert!(matches!(
        refused(&one(&json!({"activity": "a", "upstream": ["ghost"]}))),
        StoredDagError::UnknownNode { reference, .. } if reference == "ghost"
    ));
    for (field, task) in [
        (
            "map_over",
            json!({"signal_gate": {"signal": "s"}, "map_over": "s"}),
        ),
        (
            "input_from",
            json!({"signal_gate": {"signal": "s"}, "input_from": "s"}),
        ),
        (
            "retry",
            json!({"signal_gate": {"signal": "s"}, "retry": {"max_attempts": 1, "initial_interval": "1s"}}),
        ),
        (
            "timeout",
            json!({"signal_gate": {"signal": "s"}, "timeout": "1s"}),
        ),
        (
            "queue",
            json!({"signal_gate": {"signal": "s"}, "queue": "q"}),
        ),
        (
            "map_failure",
            json!({"signal_gate": {"signal": "s"}, "map_failure": "fail_fast"}),
        ),
        (
            "compensate",
            json!({"signal_gate": {"signal": "s"}, "compensate": "c"}),
        ),
        (
            "on_timeout without timeout",
            json!({"signal_gate": {"signal": "s", "on_timeout": "fail"}}),
        ),
    ] {
        assert!(
            matches!(refused(&one(&task)), StoredDagError::GateField { field: f, .. } if f == field),
            "{field}"
        );
    }
    assert!(matches!(
        refused(&one(
            &json!({"signal_gate": {"signal": "s", "timeout": "0s"}})
        )),
        StoredDagError::ZeroTimeout { .. }
    ));
    assert!(matches!(
        refused(&one(&json!({"activity": "a", "timeout": "0ms"}))),
        StoredDagError::ZeroTimeout { .. }
    ));
    assert!(matches!(
        refused(&one(
            &json!({"activity": "a", "map_failure": "collect_all"})
        )),
        StoredDagError::MapFailureWithoutMap { .. }
    ));
    for retry in [
        json!({"max_attempts": 0, "initial_interval": "1s"}),
        json!({"max_attempts": 1, "initial_interval": "1s", "backoff_coefficient": 0.5}),
        json!({"max_attempts": 1, "initial_interval": "10m", "max_interval": "1m"}),
    ] {
        assert!(matches!(
            refused(&one(&json!({"activity": "a", "retry": retry}))),
            StoredDagError::InvalidRetry { .. }
        ));
    }
    assert!(matches!(
        refused(
            &json!({"harvest_dag": 1, "name": "x", "tasks": [{"activity": "a"}, {"activity": "a"}]})
        ),
        StoredDagError::DuplicateNode { .. }
    ));
    assert!(matches!(
        refused(&json!({"harvest_dag": 1, "name": "x", "tasks": [
            {"activity": "a", "upstream": ["b"]}, {"activity": "b", "upstream": ["a"]}]})),
        StoredDagError::Build(DagBuildError::CycleDetected)
    ));
    assert!(matches!(
        refused(&json!({"harvest_dag": 1, "name": "x", "tasks": [
            {"activity": "a"}, {"activity": "b", "upstream": ["a"], "when": "a +"}]})),
        StoredDagError::Build(DagBuildError::InvalidCondition { .. })
    ));
    assert!(matches!(
        refused(&json!({"harvest_dag": 1, "name": "x", "tasks": [
            {"activity": "a", "compensate": "a"}]})),
        StoredDagError::Build(DagBuildError::CompensatorNameCollidesWithNode { .. })
    ));
    assert!(matches!(
        StoredDagDocument::from_json(r#"{"harvest_dag": 1, "name": "x", "tasks": [], "extra": 1}"#),
        Err(StoredDagError::Parse(_))
    ));
    let many: Vec<Value> = (0..=MAX_TASKS)
        .map(|i| json!({"activity": format!("a{i}")}))
        .collect();
    assert!(matches!(
        refused(&json!({"harvest_dag": 1, "name": "x", "tasks": many})),
        StoredDagError::TooManyTasks { .. }
    ));
    let queue = "q".repeat(MAX_NAME_BYTES);
    let wide: Vec<Value> = (0..MAX_TASKS)
        .map(|i| json!({"activity": format!("a{i:0>199}"), "queue": queue}))
        .collect();
    assert!(matches!(
        refused(&json!({"harvest_dag": 1, "name": "x", "tasks": wide})),
        StoredDagError::TooLarge { .. }
    ));
    let huge = "x".repeat(MAX_DOCUMENT_BYTES * 2 + 1);
    assert!(matches!(
        StoredDagDocument::from_json(&huge),
        Err(StoredDagError::TooLarge { .. })
    ));
}

#[test]
fn every_error_has_a_message() {
    let samples = [
        StoredDagError::Parse("p".into()),
        StoredDagError::NoTasks,
        StoredDagError::TooLarge { bytes: 1 },
        StoredDagError::Build(DagBuildError::CycleDetected),
        StoredDagError::UnknownActivity {
            node: "n".into(),
            activity: "a".into(),
        },
        StoredDagError::HashMismatch {
            expected: "e".into(),
            actual: "a".into(),
        },
    ];
    for e in samples {
        assert_ne!(e.to_string(), "");
    }
}

#[test]
fn the_upload_check_uses_the_catalog_and_the_linter() {
    let text = full_document().to_string();
    let catalog = ActivityCatalog::from_names(["fetch", "split", "post", "report", "notify"]);
    assert!(matches!(
        check_document(&text, &catalog),
        Err(StoredDagError::UnknownActivity { activity, .. }) if activity == "unpost"
    ));
    let catalog = catalog.with_names(["unpost"]);
    assert!(catalog.contains("unpost"));
    assert_eq!(catalog.names().count(), 6);
    let checked = check_document(&text, &catalog).unwrap();
    assert_eq!(checked.hash(), hash_text(checked.canonical_json()));
    assert_eq!(checked.hash(), checked.document().content_hash().unwrap());
    assert_eq!(checked.definition().tasks().len(), 6);
    assert!(
        checked
            .warnings()
            .iter()
            .any(|w| w.rule_name.contains("Retry") || w.message.contains("retry")),
        "{:?}",
        checked.warnings()
    );
    assert!(matches!(
        check_document("{", &catalog),
        Err(StoredDagError::Parse(_))
    ));
    assert!(
        ActivityCatalog::from_activity_infos(&[])
            .names()
            .next()
            .is_none()
    );
}

#[test]
fn a_start_input_pins_the_document_and_its_hash() {
    let document = doc(&json!({"harvest_dag": 1, "name": "h", "tasks": [{"activity": "a"}]}));
    let start = StoredDagStart::new(document.clone(), json!({"k": 1})).unwrap();
    let value = start.to_value().unwrap();
    assert_eq!(
        value["harvest_stored_dag"]["hash"],
        json!(document.content_hash().unwrap())
    );
    let (dag, input) = load(None, value.clone()).unwrap();
    assert_eq!(dag.execution_levels(), [vec![0]]);
    assert_eq!(dag.tasks()[0].activity_name, "a");
    assert_eq!(input, json!({"k": 1}));

    let mut tampered = value.clone();
    tampered["harvest_stored_dag"]["document"]["tasks"][0]["activity"] = json!("b");
    assert!(matches!(
        load(None, tampered),
        Err(StoredDagError::HashMismatch { .. })
    ));
    assert!(matches!(
        load(None, json!({"nope": 1})),
        Err(StoredDagError::Parse(_))
    ));
    let mut no_input = value;
    no_input.as_object_mut().unwrap().remove("input");
    assert_eq!(load(None, no_input).unwrap().1, Value::Null);
}

fn dag_cache(entries: usize, json_bytes: usize) -> Mutex<DagCache> {
    Mutex::new(DagCache::new(
        NonZeroUsize::new(entries).unwrap(),
        json_bytes,
    ))
}

fn pin(name: &str, with: &Value) -> Value {
    let document = doc(&json!({
        "harvest_dag": 1, "name": name, "tasks": [{"activity": "a", "with": with}]
    }));
    let start = StoredDagStart::new(document, Value::Null).unwrap();
    start.to_value().unwrap()["harvest_stored_dag"].take()
}

fn json_bytes(pin: &Value) -> usize {
    doc(&pin["document"]).canonical_json().unwrap().len()
}

#[test]
fn an_equal_pin_takes_the_built_dag() {
    let cache = dag_cache(4, 10_000);
    let first = pin("h", &json!({"n": 1}));
    let built = build_pin(&cache, first.clone(), "start input").unwrap();
    let again = build_pin(&cache, first, "start input").unwrap();
    assert!(Arc::ptr_eq(&built, &again));
}

#[test]
fn a_cached_hash_does_not_admit_a_changed_document() {
    let cache = dag_cache(4, 10_000);
    let good = pin("h", &json!({"n": 0.0}));
    build_pin(&cache, good.clone(), "start input").unwrap();

    for changed in [json!({"n": 1.0}), json!({"n": -0.0}), json!({"n": 0})] {
        let mut tampered = good.clone();
        tampered["document"]["tasks"][0]["with"] = changed;
        assert!(matches!(
            build_pin(&cache, tampered, "start input"),
            Err(StoredDagError::HashMismatch { .. })
        ));
    }
    let mut extra = good.clone();
    extra["more"] = json!(1);
    assert!(matches!(
        build_pin(&cache, extra, "start input"),
        Err(StoredDagError::Parse(_))
    ));
    assert_eq!(cache.lock().unwrap().sizes().0, 1);
    assert!(lookup(&cache, &good).is_some());
}

#[test]
fn a_cached_pin_of_another_name_is_refused() {
    let start = json!({"harvest_stored_dag": pin("other_name", &json!(1))});
    load(Some("other_name"), start.clone()).unwrap();
    assert!(matches!(
        load(Some("mine"), start),
        Err(StoredDagError::NameMismatch { .. })
    ));
}

#[test]
fn the_dag_cache_stays_in_its_bounds() {
    let pins: Vec<Value> = (0..4).map(|i| pin(&format!("d{i}"), &json!(i))).collect();
    let size = json_bytes(&pins[0]);
    let build = |cache: &Mutex<DagCache>, i: usize| {
        build_pin(cache, pins[i].clone(), "start input").unwrap();
    };

    // The entry bound drops the least recently used pin.
    let cache = dag_cache(2, 10 * size);
    build(&cache, 0);
    build(&cache, 1);
    build(&cache, 0);
    build(&cache, 2);
    assert!(lookup(&cache, &pins[0]).is_some());
    assert!(lookup(&cache, &pins[1]).is_none());
    assert_eq!(cache.lock().unwrap().sizes(), (2, 2 * size));

    // So does the byte bound.
    let cache = dag_cache(10, 2 * size);
    for i in 0..4 {
        build(&cache, i);
    }
    assert_eq!(cache.lock().unwrap().sizes(), (2, 2 * size));
    assert!(lookup(&cache, &pins[3]).is_some());

    // A document over the byte bound builds, but takes no place.
    let cache = dag_cache(10, size - 1);
    build(&cache, 0);
    assert_eq!(cache.lock().unwrap().sizes(), (0, 0));
}

#[test]
fn a_repeated_put_counts_its_bytes_once() {
    let cache = dag_cache(4, 10_000);
    let raw = pin("h", &json!(1));
    let dag = build_pin(&cache, raw.clone(), "start input").unwrap();
    let before = cache.lock().unwrap().sizes();
    let hash = raw["hash"].as_str().unwrap().to_owned();
    cache.lock().unwrap().put(hash, raw, dag, before.1);
    assert_eq!(cache.lock().unwrap().sizes(), before);
}

proptest! {
    /// Equal under `same_json` means the same canonical text.
    #[test]
    fn same_json_agrees_with_the_text(
        a in prop_oneof![Just(json!(0.0)), Just(json!(-0.0)), Just(json!(0)), Just(json!([0]))],
        b in prop_oneof![Just(json!(0.0)), Just(json!(-0.0)), Just(json!(0)), Just(json!([0]))],
        key in "[ab]", other in "[ab]",
    ) {
        let (a, b) = (json!({ key: [a, null, "s"] }), json!({ other: [b, null, "s"] }));
        let (text_a, text_b) = (a.to_string(), b.to_string());
        prop_assert_eq!(same_json(&a, &b), text_a == text_b);
    }
}

#[test]
fn the_workflow_info_names_the_trampoline() {
    let info = workflow_info();
    assert_eq!(info.name, STORED_DAG_WORKFLOW);
    assert!(info.declared_activities.is_none());
}

#[test]
fn a_store_row_checks_its_hash() {
    let document = doc(&json!({"harvest_dag": 1, "name": "h", "tasks": [{"activity": "a"}]}));
    let canonical = document.canonical_json().unwrap();
    let mut row = store::StoredDagRow {
        name: "h".into(),
        hash: hash_text(&canonical),
        schema_version: 1,
        document: canonical,
        published_by: "me".into(),
        published_at: jiff::Timestamp::UNIX_EPOCH,
    };
    assert_eq!(row.parse_document().unwrap(), document);
    let input = row.start_input(json!(7)).unwrap();
    assert_eq!(input["input"], json!(7));
    row.document.push(' ');
    assert!(matches!(
        row.parse_document(),
        Err(StoredDagError::HashMismatch { .. })
    ));
}

#[test]
fn the_activation_kernel_follows_its_table() {
    use ActivateDecision::{Activate, Conflict, Unchanged, UnknownVersion};
    let h = "h";
    let g = "g";
    let cases = [
        (false, None, Expected::Any, UnknownVersion),
        (false, Some(h), Expected::Hash(h), UnknownVersion),
        (true, None, Expected::Any, Activate),
        (true, None, Expected::Empty, Activate),
        (true, None, Expected::Hash(g), Conflict),
        (true, Some(g), Expected::Empty, Conflict),
        (true, Some(g), Expected::Hash(g), Activate),
        (true, Some(g), Expected::Hash(h), Conflict),
        (true, Some(g), Expected::Any, Activate),
        (true, Some(h), Expected::Any, Unchanged),
        (true, Some(h), Expected::Hash(h), Unchanged),
        (true, Some(h), Expected::Empty, Conflict),
    ];
    for (known, actual, expected, want) in cases {
        assert_eq!(
            decide_activate(known, actual, expected, h),
            want,
            "{known} {actual:?} {expected:?}"
        );
    }
}

fn arb_name() -> impl Strategy<Value = String> {
    "[a-z][a-z0-9_]{0,5}"
}

prop_compose! {
    fn arb_document()(
        names in prop::collection::btree_set(arb_name(), 1..8),
        seed in prop::collection::vec((any::<u8>(), any::<bool>(), 0u64..5000), 8),
    ) -> StoredDagDocument {
        let names: Vec<String> = names.into_iter().filter(|n| crate::dag_expr::is_identifier(n)).collect();
        let names = if names.is_empty() { vec!["root".to_string()] } else { names };
        let tasks = names.iter().enumerate().map(|(i, name)| {
            let (pick, flag, millis) = seed[i % seed.len()];
            let upstream = if i == 0 { vec![] } else { vec![names[usize::from(pick) % i].clone()] };
            StoredTask {
                activity: Some(name.clone()),
                when: (flag && i > 0).then(|| format!("{} != ()", upstream[0])),
                timeout: (millis > 0).then(|| DocDuration(Duration::from_millis(millis))),
                upstream,
                ..StoredTask::default()
            }
        }).collect();
        StoredDagDocument {
            harvest_dag: 1,
            name: "p".to_string(),
            default_queue: None,
            tasks,
            schedule: None,
        }
    }
}

proptest! {
    /// The canonical form parses back to the same document, and both build
    /// the same definition.
    #[test]
    fn canonical_documents_round_trip(document in arb_document()) {
        let canonical = document.canonical_json().unwrap();
        let back = StoredDagDocument::from_json(&canonical).unwrap();
        prop_assert_eq!(&back, &document);
        prop_assert_eq!(shape(&back.compile().unwrap()), shape(&document.compile().unwrap()));
        let exported = StoredDagDocument::from_definition("p", None, &document.compile().unwrap()).unwrap();
        prop_assert_eq!(shape(&exported.compile().unwrap()), shape(&document.compile().unwrap()));
    }

    /// An activation never moves to an unknown version, never moves on a
    /// failed expectation, and never logs a move to the active version.
    #[test]
    fn the_activation_kernel_is_safe(
        known in any::<bool>(),
        actual in prop::option::of("[ab]"),
        expected in prop_oneof![Just(0u8), Just(1), Just(2), Just(3)],
        target in "[ab]",
    ) {
        let expected = match expected {
            0 => Expected::Any,
            1 => Expected::Empty,
            2 => Expected::Hash("a"),
            _ => Expected::Hash("b"),
        };
        let decision = decide_activate(known, actual.as_deref(), expected, &target);
        if decision == ActivateDecision::Activate {
            prop_assert!(known);
            prop_assert_ne!(actual.as_deref(), Some(target.as_str()));
            match expected {
                Expected::Any => {}
                Expected::Empty => prop_assert!(actual.is_none()),
                Expected::Hash(h) => prop_assert_eq!(actual.as_deref(), Some(h)),
            }
        }
    }
}

fn two_proxy_calls() -> Value {
    json!({
        "harvest_dag": 1,
        "name": "sweep",
        "tasks": [
            {"id": "list_stale", "activity": "proxy"},
            {"id": "close_stale", "activity": "proxy", "input_from": "list_stale",
             "when": "list_stale.len() > 0"},
            {"activity": "report", "input_from": ["list_stale", "close_stale"]}
        ]
    })
}

#[test]
fn node_ids_let_one_activity_run_in_many_nodes() {
    let def = compile(&two_proxy_calls()).unwrap();
    let tasks = def.tasks();
    assert_eq!(tasks[0].activity_name, "proxy@list_stale");
    assert_eq!(tasks[1].activity_name, "proxy@close_stale");
    assert_eq!(tasks[0].node_name(), "list_stale");
    assert_eq!(tasks[2].node_name(), "report");
    assert_eq!(tasks[1].input_from, Some(DagInputBinding::Single(0)));
    assert_eq!(
        tasks[1].condition.as_ref().and_then(|c| c.source()),
        Some("list_stale.len() > 0")
    );
    let Some(DagInputBinding::Merged(sources)) = &tasks[2].input_from else {
        panic!("expected a merged binding");
    };
    let keys: Vec<&str> = sources.iter().map(|s| s.key.as_str()).collect();
    assert_eq!(keys, ["list_stale", "close_stale"]);
}

#[test]
fn node_ids_round_trip_through_an_export() {
    let original = doc(&two_proxy_calls());
    let def = original.compile().unwrap();
    let exported = StoredDagDocument::from_definition("sweep", None, &def).unwrap();
    assert_eq!(exported.tasks[0].id.as_deref(), Some("list_stale"));
    assert_eq!(exported.tasks[0].activity.as_deref(), Some("proxy"));
    assert_eq!(exported.tasks[2].id, None);
    assert_eq!(shape(&exported.compile().unwrap()), shape(&def));
}

#[test]
fn a_document_without_ids_keeps_its_canonical_form() {
    let document = doc(&full_document());
    assert!(document.tasks.iter().all(|t| t.id.is_none()));
    assert!(!document.canonical_json().unwrap().contains("\"id\""));
}

#[test]
fn bad_node_ids_are_refused() {
    let with = |task: Value| refused(&one(&task));
    assert!(matches!(
        with(json!({"id": "a@b", "activity": "proxy"})),
        StoredDagError::InvalidName {
            kind: "node id",
            ..
        }
    ));
    assert!(matches!(
        with(json!({"activity": "pro@xy"})),
        StoredDagError::InvalidName {
            kind: "activity",
            ..
        }
    ));
    assert!(matches!(
        with(json!({"id": "", "activity": "proxy"})),
        StoredDagError::InvalidName { .. }
    ));
    assert!(matches!(
        with(json!({"id": "x", "signal_gate": {"signal": "go"}})),
        StoredDagError::GateField { field: "id", .. }
    ));
    let duplicate = json!({
        "harvest_dag": 1,
        "name": "d",
        "tasks": [
            {"id": "same", "activity": "a"},
            {"id": "same", "activity": "b"}
        ]
    });
    assert!(matches!(
        refused(&duplicate),
        StoredDagError::DuplicateNode { .. }
    ));
}

#[test]
fn the_upload_check_reads_the_activity_of_a_node_with_an_id() {
    let text = two_proxy_calls().to_string();
    let catalog = ActivityCatalog::from_names(["proxy", "report"]);
    assert!(check_document(&text, &catalog).is_ok());
    let missing = ActivityCatalog::from_names(["report"]);
    assert!(matches!(
        check_document(&text, &missing),
        Err(StoredDagError::UnknownActivity { activity, .. }) if activity == "proxy"
    ));
}

fn templated() -> Value {
    json!({
        "harvest_dag": 1,
        "name": "sweep",
        "tasks": [
            {"id": "list_stale", "activity": "proxy",
             "with": {"method": "GET", "path": "/issues", "query": {"older_than": "{{ input.days }}d"}}},
            {"id": "close_stale", "activity": "proxy",
             "when": "list_stale.ids.len() > 0",
             "with": {"method": "POST", "path": "/issues/close", "body": {"ids": "{{ list_stale.ids }}"}}}
        ]
    })
}

#[test]
fn a_with_template_adds_its_nodes_as_upstreams() {
    let def = compile(&templated()).unwrap();
    let tasks = def.tasks();
    assert!(
        matches!(&tasks[0].input_from, Some(DagInputBinding::Template(t)) if t.sources.is_empty())
    );
    assert_eq!(tasks[1].upstreams, [0]);
    let Some(DagInputBinding::Template(template)) = &tasks[1].input_from else {
        panic!("expected a template");
    };
    assert_eq!(template.sources, [("list_stale".to_owned(), 0)]);
    assert_eq!(
        template.render(&json!({}), &[json!({"ids": [4, 5]}), Value::Null]),
        json!({"method": "POST", "path": "/issues/close", "body": {"ids": [4, 5]}})
    );
    let Some(DagInputBinding::Template(first)) = &tasks[0].input_from else {
        panic!("expected a template");
    };
    assert_eq!(
        first.render(&json!({"days": 30}), &[]),
        json!({"method": "GET", "path": "/issues", "query": {"older_than": "30d"}})
    );
}

#[test]
fn a_with_template_round_trips_through_an_export() {
    let def = compile(&templated()).unwrap();
    let exported = StoredDagDocument::from_definition("sweep", None, &def).unwrap();
    assert_eq!(exported.tasks[1].with, doc(&templated()).tasks[1].with);
    assert_eq!(exported.tasks[1].input_from, None);
    assert_eq!(shape(&exported.compile().unwrap()), shape(&def));
}

#[test]
fn bad_with_templates_are_refused() {
    let build = |e: StoredDagError| match e {
        StoredDagError::Build(DagBuildError::InvalidInputTemplate { message, .. }) => message,
        other => panic!("unexpected {other:?}"),
    };
    let msg = build(refused(&one(
        &json!({"activity": "a", "with": "{{ input.x"}),
    )));
    assert!(msg.contains("`{{`"), "{msg}");
    assert!(matches!(
        refused(&one(&json!({"activity": "a", "with": "{{ ghost.x }}"}))),
        StoredDagError::UnknownNode { .. }
    ));
    let both = json!({
        "harvest_dag": 1,
        "name": "x",
        "tasks": [
            {"activity": "a"},
            {"activity": "b", "input_from": "a", "with": {"k": 1}}
        ]
    });
    assert!(build(refused(&both)).contains("whole input"));
    assert!(matches!(
        refused(&one(&json!({"signal_gate": {"signal": "go"}, "with": {}}))),
        StoredDagError::GateField { field: "with", .. }
    ));
}

#[test]
fn the_builder_refuses_a_template_that_names_a_node_that_is_not_an_upstream() {
    let mut dag = DagBuilder::new();
    let _a = dag.activity_named("a");
    let _b = dag.activity_named("b").with_input(json!("{{ a }}"));
    assert!(matches!(
        dag.build(),
        Err(DagBuildError::InvalidInputTemplate { message, .. }) if message.contains("not an upstream")
    ));
}

/// An `id` equal to the activity name still dispatches `<activity>@<id>`, so
/// an export keeps it.
#[test]
fn an_id_equal_to_the_activity_name_survives_an_export() {
    let def = compile(&one(&json!({"id": "proxy", "activity": "proxy"}))).unwrap();
    assert_eq!(def.tasks()[0].activity_name, "proxy@proxy");
    let exported = StoredDagDocument::from_definition("x", None, &def).unwrap();
    assert_eq!(exported.tasks[0].id.as_deref(), Some("proxy"));
    assert_eq!(shape(&exported.compile().unwrap()), shape(&def));
}

/// An explicit `"with": null` is a template that gives a `null` input. An
/// absent `with` is no template.
#[test]
fn a_null_with_template_is_kept() {
    let document = doc(&one(&json!({"activity": "a", "with": null})));
    assert_eq!(document.tasks[0].with, Some(Value::Null));
    assert!(document.canonical_json().unwrap().contains("\"with\":null"));
    let def = document.compile().unwrap();
    let Some(DagInputBinding::Template(template)) = &def.tasks()[0].input_from else {
        panic!("expected a template");
    };
    assert_eq!(template.render(&json!({"x": 1}), &[]), Value::Null);
    let exported = StoredDagDocument::from_definition("x", None, &def).unwrap();
    let reread = doc(&serde_json::to_value(&exported).unwrap());
    assert_eq!(reread.tasks[0].with, Some(Value::Null));
    assert_eq!(doc(&one(&json!({"activity": "a"}))).tasks[0].with, None);
}

// ── Runs by name ────────────────────────────────────────────────────────────

/// A source with fixed answers.
struct FixedSource(Result<Option<store::StoredDagRow>, String>);

impl ActiveDagSource for FixedSource {
    fn active<'a>(&'a self, _name: &'a str) -> ActiveFuture<'a> {
        Box::pin(std::future::ready(self.0.clone()))
    }
}

fn row_of(value: &Value) -> store::StoredDagRow {
    let canonical = doc(value).canonical_json().unwrap();
    store::StoredDagRow {
        name: value["name"].as_str().unwrap().into(),
        hash: hash_text(&canonical),
        schema_version: 1,
        document: canonical,
        published_by: "ops".into(),
        published_at: jiff::Timestamp::UNIX_EPOCH,
    }
}

fn failure(payload: &str) -> crate::failure::ActivityFailure {
    crate::failure::parse_typed_payload(payload).unwrap()
}

#[tokio::test]
async fn resolve_returns_the_pin_of_the_active_version() {
    let value = json!({"harvest_dag": 1, "name": "nightly", "tasks": [{"activity": "a"}]});
    let row = row_of(&value);
    let source = StoredDagSource::new(FixedSource(Ok(Some(row.clone()))));
    let out = resolve(&source, json!({"name": "nightly"})).await.unwrap();
    let pin: StoredDagPin = serde_json::from_value(out).unwrap();
    assert_eq!(pin.hash, row.hash);
    assert_eq!(pin.document, doc(&value));
}

#[tokio::test]
async fn resolve_classifies_its_failures() {
    let none = StoredDagSource::new(FixedSource(Ok(None)));
    let err = failure(&resolve(&none, json!({"name": "ghost"})).await.unwrap_err());
    assert!(
        err.non_retryable && err.error_type == "NoActiveVersion",
        "{err:?}"
    );

    let down = StoredDagSource::new(FixedSource(Err("connection refused".into())));
    let err = failure(&resolve(&down, json!({"name": "x"})).await.unwrap_err());
    assert!(
        !err.non_retryable && err.error_type == "StoredDagReadFailed",
        "{err:?}"
    );

    let err = failure(&resolve(&none, json!({"nam": "x"})).await.unwrap_err());
    assert!(
        err.non_retryable && err.error_type == "BadResolveInput",
        "{err:?}"
    );

    let mut damaged = row_of(&json!({"harvest_dag": 1, "name": "d", "tasks": [{"activity": "a"}]}));
    damaged.hash = "0".repeat(64);
    let bad = StoredDagSource::new(FixedSource(Ok(Some(damaged))));
    let err = failure(&resolve(&bad, json!({"name": "d"})).await.unwrap_err());
    assert!(
        err.non_retryable && err.error_type == "DamagedVersion",
        "{err:?}"
    );
}

fn with_schedule(schedule: &Value) -> Value {
    json!({
        "harvest_dag": 1,
        "name": "sweep",
        "tasks": [{"activity": "purge"}],
        "schedule": schedule,
    })
}

/// A document can name the schedule of its DAG name. The field round-trips
/// through the canonical form, and the defaults fill what it leaves out.
#[test]
fn a_document_holds_the_schedule_of_its_name() {
    let document = doc(&with_schedule(
        &json!({"cron": "0 3 * * *", "timezone": "Europe/Berlin", "input": {"days": 30}}),
    ));
    document.compile().unwrap();
    let schedule = document.schedule.clone().unwrap();
    assert_eq!(schedule.timezone(), "Europe/Berlin");
    assert_eq!(schedule.input(), json!({"days": 30}));
    let again = StoredDagDocument::from_json(&document.canonical_json().unwrap()).unwrap();
    assert_eq!(again, document);

    let bare = doc(&with_schedule(&json!({"cron": "interval:60"})));
    bare.compile().unwrap();
    let schedule = bare.schedule.unwrap();
    assert_eq!(schedule.timezone(), "UTC");
    assert_eq!(schedule.input(), json!({}));
    assert!(matches!(
        schedule.to_policy().unwrap(),
        crate::policy::Schedule::Interval(d) if d == Duration::from_secs(60)
    ));
}

/// A document without a schedule keeps its old canonical form, so the
/// hash of a stored version does not change.
#[test]
fn a_document_without_a_schedule_keeps_its_hash() {
    let document =
        doc(&json!({"harvest_dag": 1, "name": "sweep", "tasks": [{"activity": "purge"}]}));
    assert!(!document.canonical_json().unwrap().contains("schedule"));
}

/// The upload check refuses a schedule that never fires or misfires.
#[test]
fn the_check_refuses_a_bad_schedule() {
    for schedule in [
        json!({"cron": "not a cron"}),
        json!({"cron": "0 3 * * *", "timezone": "Mars/Olympus"}),
        json!({"cron": "interval:0"}),
        json!({"cron": "interval:abc"}),
        json!({"cron": "interval:60", "timezone": "UTC"}),
        json!({"cron": "0 3 * * *", "paused": true}),
    ] {
        let outcome = StoredDagDocument::from_json(&with_schedule(&schedule).to_string())
            .and_then(|document| document.compile());
        assert!(
            matches!(
                outcome,
                Err(StoredDagError::InvalidSchedule { .. } | StoredDagError::Parse(_))
            ),
            "{schedule}: {outcome:?}"
        );
    }
}
