//! The order in which a driver pass claims the tasks of its runs.
//!
//! A pass drives each running run once. It drives the run of the highest
//! priority first, as a Postgres claim takes the task of the highest
//! priority first. With `set_fairness_keys(true)`, it takes the fairness
//! key with the smallest lag among runs of one priority. This is the
//! Postgres fair claim. A claim charges the key of its run. The order then
//! matters when a cap, a rate limit or a hold keeps a task back.
//!
//! The Postgres twins are `queue::tests` (priority order) and
//! `fair_claim_matches_the_model_sequence`.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::sync::{Arc, Mutex};

use autumn_harvest::prelude::*;
use autumn_harvest::types::Priority;
use autumn_harvest_sqlite::{SqliteRuntime, StartOptions};
use serde_json::json;

use super::dispatch_support::{T0, TestClock, file_runtime};

#[activity]
async fn dco_note(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs one [`dco_note`] with its input.
#[workflow]
async fn dco_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&dco_note_info(), json!(n))
        .await
        .map_err(|e| e.to_string())
}

/// A runtime whose [`dco_note`] body records each input in start order.
fn recording(dir: &tempfile::TempDir) -> (SqliteRuntime, Arc<Mutex<Vec<i64>>>) {
    let (mut rt, _path) = file_runtime(dir);
    rt.set_fairness_keys(true);
    rt.register_workflow(&dco_flow_info());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    rt.register_activity_with_body(&dco_note_info(), move |input| {
        log.lock().unwrap().push(input.as_i64().unwrap());
        Ok(input)
    });
    (rt, seen)
}

fn start(rt: &mut SqliteRuntime, n: i64, options: StartOptions) -> ExecutionId {
    rt.start_workflow_with_options("dco_flow", json!(n), options)
        .unwrap()
        .exec_id
}

/// Run passes until the fleet is idle.
async fn drain(rt: &mut SqliteRuntime) {
    for _ in 0..16 {
        if !rt.poll_once().await.unwrap() {
            return;
        }
    }
    panic!("the fleet did not go idle");
}

#[tokio::test]
async fn a_pass_drives_the_run_of_the_higher_priority_first() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, seen) = recording(&dir);
    start(&mut rt, 1, StartOptions::new().priority(Priority::Low));
    start(&mut rt, 2, StartOptions::new());
    start(&mut rt, 3, StartOptions::new().priority(Priority::High));
    drain(&mut rt).await;
    assert_eq!(*seen.lock().unwrap(), [3, 2, 1]);
}

#[tokio::test]
async fn runs_of_one_priority_keep_their_start_order() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, seen) = recording(&dir);
    for n in 1..=4 {
        start(&mut rt, n, StartOptions::new());
    }
    drain(&mut rt).await;
    assert_eq!(*seen.lock().unwrap(), [1, 2, 3, 4]);
}

#[tokio::test]
async fn a_pass_takes_the_fairness_keys_in_turn() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, seen) = recording(&dir);
    for n in 1..=3 {
        start(&mut rt, n, StartOptions::new().fairness_key("acme"));
    }
    start(&mut rt, 10, StartOptions::new().fairness_key("globex"));
    drain(&mut rt).await;
    assert_eq!(*seen.lock().unwrap(), [1, 10, 2, 3]);
}

#[activity(queue = "dco-bulk")]
async fn dco_bulk(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs one [`dco_bulk`] on the `dco-bulk` queue.
#[workflow]
async fn dco_bulk_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&dco_bulk_info(), json!(n))
        .await
        .map_err(|e| e.to_string())
}

/// The runs start on `default`, and their activities go to `dco-bulk`. The
/// decision of each run charges its key on `default`, as a Postgres
/// workflow task claim does. So the keys still take turns.
#[tokio::test]
async fn the_keys_take_turns_when_the_activity_is_on_another_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    rt.set_fairness_keys(true);
    rt.register_workflow(&dco_bulk_flow_info());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    rt.register_activity_with_body(&dco_bulk_info(), move |input| {
        log.lock().unwrap().push(input.as_i64().unwrap());
        Ok(input)
    });
    for (n, key) in [(1, "acme"), (2, "acme"), (3, "acme"), (10, "globex")] {
        rt.start_workflow_with_options(
            "dco_bulk_flow",
            json!(n),
            StartOptions::new().fairness_key(key),
        )
        .unwrap();
    }
    drain(&mut rt).await;
    assert_eq!(*seen.lock().unwrap(), [1, 10, 2, 3]);
}

/// A run on a held queue runs no decision, but its drive still claims its
/// tasks of another queue. Those claims charge their keys within the pass,
/// so the keys take turns.
#[tokio::test]
async fn the_claims_of_a_held_run_charge_their_keys_in_the_pass() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    rt.set_fairness_keys(true);
    rt.register_workflow(&dco_bulk_flow_info());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    rt.register_activity_with_body(&dco_bulk_info(), move |input| {
        log.lock().unwrap().push(input.as_i64().unwrap());
        Ok(input)
    });
    rt.pause_queue("dco-bulk", "hold the tasks", "ops").unwrap();
    for (n, key) in [(1, "acme"), (2, "acme"), (3, "acme"), (10, "globex")] {
        rt.start_workflow_with_options(
            "dco_bulk_flow",
            json!(n),
            StartOptions::new().fairness_key(key),
        )
        .unwrap();
    }
    while rt.poll_once().await.unwrap() {}
    assert!(seen.lock().unwrap().is_empty(), "the tasks wait");

    rt.pause_queue("default", "hold the decisions", "ops")
        .unwrap();
    rt.resume_queue("dco-bulk", "ops").unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), [1, 10, 2, 3]);
}

/// A decision that claims a task of another queue charges that queue too.
/// The rest of the pass reads the charge.
#[tokio::test]
async fn a_decision_charges_the_queue_of_its_claim_in_the_pass() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    rt.set_fairness_keys(true);
    rt.register_workflow(&dco_bulk_flow_info());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    rt.register_activity_with_body(&dco_bulk_info(), move |input| {
        log.lock().unwrap().push(input.as_i64().unwrap());
        Ok(input)
    });
    rt.pause_queue("dco-bulk", "hold the tasks", "ops").unwrap();
    for (n, key) in [(1, "acme"), (10, "globex")] {
        rt.start_workflow_with_options(
            "dco_bulk_flow",
            json!(n),
            StartOptions::new().fairness_key(key),
        )
        .unwrap();
    }
    while rt.poll_once().await.unwrap() {}
    rt.resume_queue("dco-bulk", "ops").unwrap();
    rt.start_workflow_with_options(
        "dco_bulk_flow",
        json!(3),
        StartOptions::new()
            .fairness_key("acme")
            .priority(Priority::High),
    )
    .unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), [3, 10, 1]);
}

/// With fair claims on, no task starts in the transaction of its cycle, as
/// a Postgres worker with fairness keys starts none. A run with the
/// default key then still pays for its claim.
#[tokio::test]
async fn an_unkeyed_run_takes_its_turn_with_eager_starts_on() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, seen) = recording(&dir);
    rt.set_eager_activity_start(true);
    for n in 1..=3 {
        start(&mut rt, n, StartOptions::new());
    }
    start(&mut rt, 10, StartOptions::new().fairness_key("globex"));
    drain(&mut rt).await;
    assert_eq!(*seen.lock().unwrap(), [1, 10, 2, 3]);
}

#[tokio::test]
async fn a_heavier_key_gets_more_turns() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, seen) = recording(&dir);
    rt.set_fairness_weight("default", "acme", 2.0, "ops")
        .unwrap();
    for n in 1..=4 {
        start(&mut rt, n, StartOptions::new().fairness_key("acme"));
    }
    for n in 10..=11 {
        start(&mut rt, n, StartOptions::new().fairness_key("globex"));
    }
    drain(&mut rt).await;
    assert_eq!(*seen.lock().unwrap(), [1, 10, 2, 3, 11, 4]);
}

#[tokio::test]
async fn priority_comes_before_the_fairness_key() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, seen) = recording(&dir);
    start(&mut rt, 1, StartOptions::new().fairness_key("acme"));
    start(&mut rt, 2, StartOptions::new().fairness_key("acme"));
    start(
        &mut rt,
        3,
        StartOptions::new()
            .fairness_key("acme")
            .priority(Priority::High),
    );
    start(&mut rt, 10, StartOptions::new().fairness_key("globex"));
    drain(&mut rt).await;
    assert_eq!(*seen.lock().unwrap(), [3, 10, 1, 2]);
}

#[activity(rate_limit_rps = 1.0)]
async fn dco_paced(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs one [`dco_paced`] with its input.
#[workflow]
async fn dco_paced_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&dco_paced_info(), json!(n))
        .await
        .map_err(|e| e.to_string())
}

/// A rate limit keeps tasks back over many passes. The charge of a claim
/// stays in the file, so the next pass gives the other key its turn.
#[tokio::test]
async fn the_fair_clock_carries_over_to_the_next_pass() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    let clock = TestClock::install(&mut rt, T0);
    rt.set_fairness_keys(true);
    rt.register_workflow(&dco_paced_flow_info());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    rt.register_activity_with_body(&dco_paced_info(), move |input| {
        log.lock().unwrap().push(input.as_i64().unwrap());
        Ok(input)
    });
    for (n, key) in [(1, "acme"), (2, "acme"), (3, "acme"), (10, "globex")] {
        rt.start_workflow_with_options(
            "dco_paced_flow",
            json!(n),
            StartOptions::new().fairness_key(key),
        )
        .unwrap();
    }
    for _ in 0..8 {
        while rt.poll_once().await.unwrap() {}
        clock.advance(1_000);
    }
    assert_eq!(*seen.lock().unwrap(), [1, 10, 2, 3]);
}

/// With the fair claim off, the keys keep the start order, as a Postgres
/// claim with no `fairness_keys` does. Priority still comes first.
#[tokio::test]
async fn without_fair_claims_the_keys_keep_the_start_order() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, seen) = recording(&dir);
    rt.set_fairness_keys(false);
    for n in 1..=3 {
        start(&mut rt, n, StartOptions::new().fairness_key("acme"));
    }
    start(&mut rt, 10, StartOptions::new().fairness_key("globex"));
    start(&mut rt, 20, StartOptions::new().priority(Priority::High));
    drain(&mut rt).await;
    assert_eq!(*seen.lock().unwrap(), [20, 1, 2, 3, 10]);
}
