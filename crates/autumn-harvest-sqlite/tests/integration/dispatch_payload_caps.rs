//! A raised `#[activity(max_input_bytes = .., max_result_bytes = ..)]` on the
//! SQLite runtime.
//!
//! These tests mirror the Postgres tests
//! `activity_cap_override_raises_global_cap`,
//! `activity_cap_override_does_not_lower_global_cap`,
//! `activity_result_cap_resolves_per_activity_override` and
//! `activity_input_cap_resolves_per_activity_override`.
//!
//! The cap of an activity is the larger of its declared cap and the global
//! cap of 2 MiB. A declared cap never lowers the global cap.

#![allow(clippy::unused_async)]
#![allow(clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::{Value, json};

use super::dispatch_support::assert_replays;

const MIB: usize = 1024 * 1024;

#[activity(max_result_bytes = "4MiB")]
async fn big_result(_ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    Ok(String::new())
}

#[activity(max_result_bytes = "1MiB")]
async fn lowered_result(_ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    Ok(String::new())
}

#[activity(max_result_bytes = "4MiB")]
async fn over_result(_ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    Ok(String::new())
}

#[activity]
async fn plain_result(_ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    Ok(String::new())
}

#[workflow]
async fn result_wf(ctx: &WorkflowContext, name: String) -> Result<String, String> {
    match ctx.execute_activity_raw(&name, json!(0), "default").await {
        Ok(v) => Ok(format!("completed {}", v.as_str().map_or(0, str::len))),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// A body that returns a string of `bytes` bytes.
fn sized(bytes: usize) -> impl Fn(Value) -> Result<Value, String> + Send + Sync + 'static {
    move |_| Ok(json!("x".repeat(bytes)))
}

/// Drive `result_wf` for `name` and return its final value.
async fn result_of(rt: &mut SqliteRuntime, name: &str) -> Value {
    let exec = rt.start_workflow("result_wf", json!(name)).unwrap();
    let RunState::Completed(value) = rt.run_until_blocked(exec).await.unwrap() else {
        panic!("result_wf for {name} did not complete");
    };
    assert_replays(
        "result_wf",
        result_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
    value
}

/// A raised result cap takes a result over the global cap, and it is still a
/// ceiling. A lower one does not lower the global cap. With no override the
/// global cap applies.
#[tokio::test]
async fn a_declared_result_cap_raises_and_never_lowers_the_global_cap() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&result_wf_info());
    rt.register_activity_with_body(&big_result_info(), sized(3 * MIB));
    rt.register_activity_with_body(&lowered_result_info(), sized(3 * MIB / 2));
    rt.register_activity_with_body(&plain_result_info(), sized(3 * MIB));
    rt.register_activity_with_body(&over_result_info(), sized(5 * MIB));

    let raised = result_of(&mut rt, "big_result").await;
    assert_eq!(raised, json!(format!("completed {}", 3 * MIB)));

    let lowered = result_of(&mut rt, "lowered_result").await;
    assert_eq!(
        lowered,
        json!(format!("completed {}", 3 * MIB / 2)),
        "a lower override keeps the global cap"
    );

    let plain = result_of(&mut rt, "plain_result").await;
    assert!(plain.as_str().unwrap().contains("exceeds cap"), "{plain}");

    let over = result_of(&mut rt, "over_result").await;
    assert!(
        over.as_str().unwrap().contains("exceeds cap"),
        "a raised cap is still a ceiling: {over}"
    );
}

#[activity(max_input_bytes = "4MiB")]
async fn big_input(_ctx: &ActivityContext, s: String) -> Result<usize, String> {
    Ok(s.len())
}

#[activity(max_input_bytes = "1MiB")]
async fn lowered_input(_ctx: &ActivityContext, s: String) -> Result<usize, String> {
    Ok(s.len())
}

#[activity]
async fn plain_input(_ctx: &ActivityContext, s: String) -> Result<usize, String> {
    Ok(s.len())
}

#[workflow]
async fn input_wf(ctx: &WorkflowContext, which: String) -> Result<String, String> {
    let (info, bytes) = match which.as_str() {
        "big" => (big_input_info(), 3 * MIB),
        "lowered" => (lowered_input_info(), 3 * MIB / 2),
        "over" => (big_input_info(), 5 * MIB),
        _ => (plain_input_info(), 3 * MIB),
    };
    match ctx
        .execute_activity::<_, usize>(&info, "x".repeat(bytes))
        .await
    {
        Ok(n) => Ok(format!("completed {n}")),
        Err(e) => Ok(format!("refused: {e}")),
    }
}

/// A raised input cap lets the workflow schedule an input over the global
/// cap. A lower one does not lower the global cap. With no override, or
/// over the raised cap, the workflow sees `PayloadTooLarge`.
#[tokio::test]
async fn a_declared_input_cap_raises_and_never_lowers_the_global_cap() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&input_wf_info());
    rt.register_activity(&big_input_info());
    rt.register_activity(&lowered_input_info());
    rt.register_activity(&plain_input_info());

    for (which, expected) in [
        ("big", Some(3 * MIB)),
        ("lowered", Some(3 * MIB / 2)),
        ("plain", None),
        ("over", None),
    ] {
        let exec = rt.start_workflow("input_wf", json!(which)).unwrap();
        let RunState::Completed(value) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("input_wf {which} did not complete");
        };
        match expected {
            Some(n) => assert_eq!(value, json!(format!("completed {n}")), "{which}"),
            None => assert!(
                value
                    .as_str()
                    .unwrap()
                    .starts_with("refused: payload too large"),
                "{which}: {value}"
            ),
        }
        assert_replays(
            "input_wf",
            input_wf_info().handler,
            rt.load_history(exec).unwrap(),
        )
        .await;
    }
}
