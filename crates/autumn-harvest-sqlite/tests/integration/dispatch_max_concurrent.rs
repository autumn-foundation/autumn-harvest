//! `#[activity(max_concurrent = .., concurrency_key = ..)]` on the SQLite
//! runtime.
//!
//! These tests mirror the Postgres tests
//! `concurrency_cap_limits_concurrent_claims_cluster_wide`,
//! `concurrency_cap_shared_key_budget_is_not_doubled`,
//! `concurrency_cap_failure_frees_slot_and_does_not_wedge_queue`,
//! `concurrency_cap_null_key_tasks_are_unaffected_by_saturated_key` and the
//! builder tests `builder_rejects_zero_concurrency_cap` and
//! `builder_rejects_mismatched_concurrency_key_caps`.
//!
//! A `RUNNING` task holds a slot of its key. A task whose key has no free
//! slot stays `PENDING`. A drive that the caller drops leaves its task
//! `RUNNING`, so the tests use one to hold a slot.

#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use autumn_harvest::ActivityInfo;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::json;

use super::dispatch_support::{
    assert_completed, assert_replays, assert_waiting, file_runtime, task_column, task_states,
};

#[activity(max_concurrent = 1, concurrency_key = "stripe")]
async fn charge(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity(max_concurrent = 1, concurrency_key = "stripe")]
async fn refund(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity]
async fn audit(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn charge_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&charge_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

#[workflow]
async fn refund_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&refund_info(), n)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn audit_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&audit_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The future of a context body.
type BodyFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>,
>;

/// A body that counts its start in `started`, waits until `release` is set,
/// then succeeds or fails.
fn held(
    release: &Arc<AtomicBool>,
    started: &Arc<AtomicU32>,
    succeed: bool,
) -> impl for<'a> Fn(&'a ActivityContext, serde_json::Value) -> BodyFuture<'a> + Send + Sync + 'static
{
    let release = Arc::clone(release);
    let started = Arc::clone(started);
    move |_ctx, input| {
        let release = Arc::clone(&release);
        started.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            while !release.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            if succeed {
                Ok(input)
            } else {
                Err("declined".to_owned())
            }
        })
    }
}

/// Drive `exec` until `started` reaches `count`, then drop the drive. The
/// held body leaves its task `RUNNING`, so it holds a slot of its key.
async fn hold(
    rt: &mut SqliteRuntime,
    exec: autumn_harvest::ExecutionId,
    started: &AtomicU32,
    count: u32,
) {
    let drive = rt.run_until_blocked(exec);
    tokio::pin!(drive);
    let begun = async {
        while started.load(Ordering::SeqCst) < count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::select! {
        state = &mut drive => panic!("the held body ended: {state:?}"),
        waited = tokio::time::timeout(Duration::from_secs(30), begun) => {
            waited.expect("the held body starts");
        }
    }
}

/// A full key holds a task of another activity with the same key. A task
/// with no key still runs. When the slot frees, the held task runs.
#[tokio::test]
async fn a_full_key_holds_tasks_of_every_activity_that_shares_it() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    rt.register_workflow(&charge_wf_info());
    rt.register_workflow(&refund_wf_info());
    rt.register_workflow(&audit_wf_info());
    let release = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_context(&charge_info(), held(&release, &started, true));
    let refunds = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&refunds);
    rt.register_activity_with_body(&refund_info(), move |input| {
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(input)
    });
    rt.register_activity(&audit_info());

    let holder = rt.start_workflow("charge_wf", json!(1)).unwrap();
    hold(&mut rt, holder, &started, 1).await;
    assert_eq!(task_states(&path, holder), ["RUNNING"]);

    let waiter = rt.start_workflow("refund_wf", json!(2)).unwrap();
    assert_waiting(
        &rt.run_until_blocked(waiter).await.unwrap(),
        "stripe has no free slot",
    );
    assert_eq!(refunds.load(Ordering::SeqCst), 0, "the refund did not run");
    assert_eq!(task_states(&path, waiter), ["PENDING"]);
    assert_eq!(
        task_column(&path, waiter, "attempt"),
        [Some("0".to_owned())]
    );

    let free = rt.start_workflow("audit_wf", json!(3)).unwrap();
    assert_completed(
        &rt.run_until_blocked(free).await.unwrap(),
        &json!(3),
        "a task with no key is not held",
    );

    release.store(true, Ordering::SeqCst);
    assert_completed(
        &rt.run_until_blocked(holder).await.unwrap(),
        &json!("completed 1"),
        "",
    );
    assert_completed(
        &rt.run_until_blocked(waiter).await.unwrap(),
        &json!(2),
        "the freed slot takes the refund",
    );
    assert_replays(
        "refund_wf",
        refund_wf_info().handler,
        rt.load_history(waiter).unwrap(),
    )
    .await;
}

/// A failed task frees its slot.
#[tokio::test]
async fn a_failed_task_frees_its_slot() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&charge_wf_info());
    rt.register_workflow(&refund_wf_info());
    let release = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_context(&charge_info(), held(&release, &started, false));
    rt.register_activity(&refund_info());

    let holder = rt.start_workflow("charge_wf", json!(1)).unwrap();
    hold(&mut rt, holder, &started, 1).await;
    let waiter = rt.start_workflow("refund_wf", json!(2)).unwrap();
    assert_waiting(&rt.run_until_blocked(waiter).await.unwrap(), "");

    release.store(true, Ordering::SeqCst);
    let state = rt.run_until_blocked(holder).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v.as_str().unwrap().starts_with("failed")),
        "{state:?}"
    );
    assert_completed(&rt.run_until_blocked(waiter).await.unwrap(), &json!(2), "");
}

#[activity(max_concurrent = 2, concurrency_key = "pair")]
async fn paired(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn paired_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&paired_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A cap of two runs two tasks of the key at once. The third waits until a
/// slot frees.
#[tokio::test]
async fn a_cap_of_two_runs_two_tasks_and_holds_the_third() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    rt.register_workflow(&paired_wf_info());
    let release = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_context(&paired_info(), held(&release, &started, true));

    let first = rt.start_workflow("paired_wf", json!(1)).unwrap();
    hold(&mut rt, first, &started, 1).await;
    let second = rt.start_workflow("paired_wf", json!(2)).unwrap();
    hold(&mut rt, second, &started, 2).await;
    assert_eq!(task_states(&path, first), ["RUNNING"]);
    assert_eq!(task_states(&path, second), ["RUNNING"]);

    let third = rt.start_workflow("paired_wf", json!(3)).unwrap();
    assert_waiting(
        &rt.run_until_blocked(third).await.unwrap(),
        "the key is full",
    );
    assert_eq!(
        started.load(Ordering::SeqCst),
        2,
        "the third body did not start"
    );
    assert_eq!(task_states(&path, third), ["PENDING"]);

    release.store(true, Ordering::SeqCst);
    assert_completed(&rt.run_until_blocked(first).await.unwrap(), &json!(1), "");
    assert_completed(&rt.run_until_blocked(third).await.unwrap(), &json!(3), "");
    assert_completed(&rt.run_until_blocked(second).await.unwrap(), &json!(2), "");
}

#[activity(max_concurrent = 1)]
async fn solo(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn solo_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&solo_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// With no `concurrency_key`, the activity name is the key, as on Postgres.
#[tokio::test]
async fn the_activity_name_is_the_implicit_key() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    rt.register_workflow(&solo_wf_info());
    let release = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicU32::new(0));
    rt.register_activity_with_context(&solo_info(), held(&release, &started, true));

    let holder = rt.start_workflow("solo_wf", json!(1)).unwrap();
    hold(&mut rt, holder, &started, 1).await;
    assert_eq!(
        task_column(&path, holder, "concurrency_key"),
        [Some("solo".to_owned())]
    );
    let waiter = rt.start_workflow("solo_wf", json!(2)).unwrap();
    assert_waiting(&rt.run_until_blocked(waiter).await.unwrap(), "solo is full");
    release.store(true, Ordering::SeqCst);
    assert_completed(&rt.run_until_blocked(holder).await.unwrap(), &json!(1), "");
    assert_completed(&rt.run_until_blocked(waiter).await.unwrap(), &json!(2), "");
}

/// Register `infos` and return the panic message, if any.
fn registration_panic(infos: Vec<ActivityInfo>) -> Option<String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        for info in &infos {
            rt.register_activity(info);
        }
    }))
    .err()
    .map(autumn_harvest::error::panic_message)
}

/// Registration refuses a zero cap, and two caps for one key, as the
/// Postgres builder does.
#[test]
fn registration_refuses_an_invalid_concurrency_cap() {
    let base = audit_info;
    let zero = ActivityInfo {
        max_concurrent: Some(0),
        ..base()
    };
    let message = registration_panic(vec![zero]).expect("a zero cap panics");
    assert!(message.contains("max_concurrent"), "{message}");

    let lone = ActivityInfo {
        concurrency_key: Some("stripe"),
        ..base()
    };
    let message = registration_panic(vec![lone]).expect("a key with no cap panics");
    assert!(
        message.contains("concurrency_key") && message.contains("max_concurrent"),
        "{message}"
    );

    let mismatch = vec![
        ActivityInfo {
            name: "a",
            max_concurrent: Some(2),
            concurrency_key: Some("stripe"),
            ..base()
        },
        ActivityInfo {
            name: "b",
            max_concurrent: Some(3),
            concurrency_key: Some("stripe"),
            ..base()
        },
    ];
    let message = registration_panic(mismatch).expect("two caps for one key panic");
    assert!(message.contains("stripe"), "{message}");

    let implicit = vec![
        ActivityInfo {
            name: "stripe",
            max_concurrent: Some(2),
            ..base()
        },
        ActivityInfo {
            name: "b",
            max_concurrent: Some(3),
            concurrency_key: Some("stripe"),
            ..base()
        },
    ];
    assert!(
        registration_panic(implicit).is_some(),
        "the name is the implicit key"
    );

    let agree = vec![
        ActivityInfo {
            name: "a",
            max_concurrent: Some(2),
            concurrency_key: Some("stripe"),
            ..base()
        },
        ActivityInfo {
            name: "b",
            max_concurrent: Some(2),
            concurrency_key: Some("stripe"),
            ..base()
        },
    ];
    assert_eq!(registration_panic(agree), None, "equal caps register");
}
