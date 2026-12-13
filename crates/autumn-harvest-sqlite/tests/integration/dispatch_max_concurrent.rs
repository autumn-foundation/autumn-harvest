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

/// A `charge` body that waits until `release` is set, then returns `outcome`.
fn held(
    release: &Arc<AtomicBool>,
    succeed: bool,
) -> impl for<'a> Fn(&'a ActivityContext, serde_json::Value) -> BodyFuture<'a> + Send + Sync + 'static
{
    let release = Arc::clone(release);
    move |_ctx, input| {
        let release = Arc::clone(&release);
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
    rt.register_activity_with_context(&charge_info(), held(&release, true));
    let refunds = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&refunds);
    rt.register_activity_with_body(&refund_info(), move |input| {
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(input)
    });
    rt.register_activity(&audit_info());

    let holder = rt.start_workflow("charge_wf", json!(1)).unwrap();
    let dropped =
        tokio::time::timeout(Duration::from_millis(50), rt.run_until_blocked(holder)).await;
    assert!(dropped.is_err(), "the held body keeps the drive busy");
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
    rt.register_activity_with_context(&charge_info(), held(&release, false));
    rt.register_activity(&refund_info());

    let holder = rt.start_workflow("charge_wf", json!(1)).unwrap();
    let _ = tokio::time::timeout(Duration::from_millis(50), rt.run_until_blocked(holder)).await;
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
