//! Update-with-start on the `SQLite` backend.
//!
//! The tests mirror `autumn-harvest/tests/integration/updt_with_start_tests.rs`.
//! One call starts a run of the key or attaches to the live run. It then
//! admits one update. On this backend the handler runs in the call, so the
//! outcome carries the update result.
//!
//! No Docker: `SQLite` is embedded (`rusqlite` `bundled`).

// The `#[workflow]` macro reads the input parameter, so an unused one is a
// used underscore binding.
#![allow(clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{HistoryMatch, HistoryMatcher};
use autumn_harvest::{UpdateId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    ExecutionFilter, RunState, SqliteError, SqliteRuntime, UpdateWithStart,
};
use serde_json::{Value, json};

// ── Workflows ────────────────────────────────────────────────────────────────

/// Registers `add`, then waits for `checkout` and returns its payload.
#[workflow]
async fn cart(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    ctx.wait_for_signal("checkout")
        .await
        .map_err(|e| e.to_string())
}

/// The same body under a start throttle.
#[workflow(throttle(rate = "1/h", burst = 1, key = "input.k"))]
async fn throttled_cart(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    ctx.wait_for_signal("checkout")
        .await
        .map_err(|e| e.to_string())
}

/// Registers `hang`, whose handler never ends, then waits for `checkout`.
#[workflow]
async fn hanging_cart(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("hang", |_input: Value| async move {
        std::future::pending::<()>().await;
        Ok(Value::Null)
    });
    ctx.wait_for_signal("checkout")
        .await
        .map_err(|e| e.to_string())
}

// ── Helpers ──────────────────────────────────────────────────────────────────

fn runtime() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&cart_info());
    rt.register_workflow(&throttled_cart_info());
    rt.register_workflow(&hanging_cart_info());
    rt
}

/// An update-with-start of `add` on the `cart` key `workflow_id`.
fn request(
    workflow_id: &str,
    update_id: UpdateId,
    reuse_policy: WorkflowIdReusePolicy,
) -> UpdateWithStart<'_> {
    UpdateWithStart {
        workflow_name: "cart",
        workflow_id,
        input: json!({ "k": 1 }),
        reuse_policy,
        update_name: "add",
        update_input: json!(1),
        update_id,
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: false,
    }
}

/// The runs of the key, newest first.
fn runs_of(rt: &SqliteRuntime, workflow_name: &str, workflow_id: &str) -> usize {
    rt.list_executions(
        &ExecutionFilter::new()
            .workflow_name(workflow_name)
            .workflow_id(workflow_id),
    )
    .unwrap()
    .executions
    .len()
}

/// The number of `UpdateAdmitted` events of `update_id` in `exec`.
fn admissions(rt: &SqliteRuntime, exec: ExecutionId, update_id: UpdateId) -> usize {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .filter(|e| {
            matches!(e, WorkflowEvent::UpdateAdmitted { update_id: id, .. } if *id == update_id)
        })
        .count()
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn should_start_fresh_and_admit_update_when_no_prior_execution() {
    let mut rt = runtime();
    let update_id = UpdateId::new();

    let outcome = rt
        .update_with_start(request(
            "cart-no-prior",
            update_id,
            WorkflowIdReusePolicy::AllowDuplicate,
        ))
        .await
        .expect("a fresh key starts a run");

    assert!(
        outcome.started_fresh,
        "no prior run, so the call starts one"
    );
    assert!(outcome.update_admitted);
    assert_eq!(outcome.update_id, update_id);
    assert_eq!(outcome.state, "RUNNING");
    // The handler ran in the call, so the result is in the outcome.
    assert_eq!(outcome.result, Some(Ok(json!({ "added": 1 }))));
    let history = rt.load_history(outcome.exec_id).unwrap();
    assert!(matches!(
        history.first(),
        Some(WorkflowEvent::WorkflowStarted { .. })
    ));
    assert_eq!(admissions(&rt, outcome.exec_id, update_id), 1);
    assert!(matches!(
        HistoryMatcher::new(history).match_update(update_id),
        HistoryMatch::Matched { .. }
    ));
}

#[tokio::test]
async fn should_attach_update_to_running_execution_with_allow_duplicate() {
    let mut rt = runtime();
    let exec = rt
        .start_workflow_with_id("cart", "cart-running", json!({ "k": 1 }))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let update_id = UpdateId::new();
    let outcome = rt
        .update_with_start(request(
            "cart-running",
            update_id,
            WorkflowIdReusePolicy::AllowDuplicate,
        ))
        .await
        .expect("the call attaches to the running run");

    assert!(!outcome.started_fresh, "a RUNNING prior takes the update");
    assert!(outcome.update_admitted);
    assert_eq!(outcome.exec_id, exec, "the call reuses the running run");
    assert_eq!(outcome.result, Some(Ok(json!({ "added": 1 }))));
    assert_eq!(admissions(&rt, exec, update_id), 1);
    assert_eq!(runs_of(&rt, "cart", "cart-running"), 1);
}

#[tokio::test]
async fn should_return_already_exists_under_reject_duplicate_with_running_prior() {
    let mut rt = runtime();
    let exec = rt
        .start_workflow_with_id("cart", "cart-reject", json!({ "k": 1 }))
        .unwrap();

    let result = rt
        .update_with_start(request(
            "cart-reject",
            UpdateId::new(),
            WorkflowIdReusePolicy::RejectDuplicate,
        ))
        .await;

    assert!(
        matches!(
            result,
            Err(SqliteError::AlreadyExists { existing_exec_id, .. }) if existing_exec_id == exec
        ),
        "RejectDuplicate with a RUNNING prior is AlreadyExists, got: {result:?}"
    );
    assert_eq!(runs_of(&rt, "cart", "cart-reject"), 1);
}

#[tokio::test]
async fn should_deduplicate_via_idempotency_key() {
    let mut rt = runtime();
    // A caller derives the id from the key, as the HTTP route does.
    let key = "idm-key-001";
    let update_id = UpdateId::from_uuid(uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_DNS,
        key.as_bytes(),
    ));
    let keyed = || UpdateWithStart {
        idempotency_key: Some(key),
        ..request(
            "cart-idem",
            update_id,
            WorkflowIdReusePolicy::AllowDuplicate,
        )
    };

    let first = rt.update_with_start(keyed()).await.expect("first call");
    assert!(first.started_fresh);
    assert!(first.update_admitted);

    let second = rt.update_with_start(keyed()).await.expect("the retry");
    assert!(!second.started_fresh, "a retry must not start a run");
    assert!(!second.update_admitted, "a retry must not admit again");
    assert_eq!(second.exec_id, first.exec_id);
    assert_eq!(second.update_id, update_id);
    // The retry answers the recorded result.
    assert_eq!(second.result, Some(Ok(json!({ "added": 1 }))));
    assert_eq!(admissions(&rt, first.exec_id, update_id), 1);
    assert_eq!(runs_of(&rt, "cart", "cart-idem"), 1);
}

#[tokio::test]
async fn an_update_with_start_history_replays() {
    let mut rt = runtime();
    let outcome = rt
        .update_with_start(request(
            "cart-replay",
            UpdateId::new(),
            WorkflowIdReusePolicy::AllowDuplicate,
        ))
        .await
        .unwrap();
    rt.send_signal(outcome.exec_id, "checkout", json!("paid"))
        .unwrap();
    let state = rt.run_until_blocked(outcome.exec_id).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let report = WorkflowReplayer::new()
        .register(vec![cart_info()])
        .replay_from_events(rt.load_history(outcome.exec_id).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "the history must replay on the core:\n{report}"
    );
}

#[tokio::test]
async fn update_with_start_rejects_a_throttled_workflow() {
    let mut rt = runtime();
    let result = rt
        .update_with_start(UpdateWithStart {
            workflow_name: "throttled_cart",
            input: json!({ "k": 3 }),
            ..request(
                "throttled-uws-1",
                UpdateId::new(),
                WorkflowIdReusePolicy::AllowDuplicate,
            )
        })
        .await;

    assert!(
        matches!(
            result,
            Err(SqliteError::DeferrableStart {
                feature: "throttle",
                ..
            })
        ),
        "a throttle can hold the start, got: {result:?}"
    );
    assert_eq!(runs_of(&rt, "throttled_cart", "throttled-uws-1"), 0);
}

#[tokio::test]
async fn a_refused_update_starts_no_run() {
    let mut rt = runtime();
    let result = rt
        .update_with_start(UpdateWithStart {
            update_name: "missing",
            ..request(
                "cart-refused",
                UpdateId::new(),
                WorkflowIdReusePolicy::AllowDuplicate,
            )
        })
        .await;

    assert!(
        matches!(result, Err(SqliteError::UpdateHandlerNotFound { .. })),
        "{result:?}"
    );
    // The start and the update commit together, so the refusal rolls the
    // start back.
    assert_eq!(runs_of(&rt, "cart", "cart-refused"), 0);
}

#[tokio::test]
async fn an_update_with_start_to_a_paused_run_is_refused() {
    let mut rt = runtime();
    let exec = rt
        .start_workflow_with_id("cart", "cart-paused", json!({ "k": 1 }))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.pause_workflow(exec, None, "ops").unwrap();

    let result = rt
        .update_with_start(request(
            "cart-paused",
            UpdateId::new(),
            WorkflowIdReusePolicy::AllowDuplicate,
        ))
        .await;

    assert!(
        matches!(result, Err(SqliteError::WorkflowPaused { execution_id }) if execution_id == exec),
        "{result:?}"
    );
    assert_eq!(runs_of(&rt, "cart", "cart-paused"), 1);
}

#[tokio::test]
async fn an_empty_idempotency_key_replays_the_first_admission() {
    let mut rt = runtime();
    // The HTTP route derives the id from every key it gets, the empty key too.
    let update_id = UpdateId::from_uuid(uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_DNS, b""));
    let keyed = |update_input: Value| UpdateWithStart {
        idempotency_key: Some(""),
        update_input,
        ..request(
            "cart-empty-key",
            update_id,
            WorkflowIdReusePolicy::AllowDuplicate,
        )
    };

    let first = rt
        .update_with_start(keyed(json!(1)))
        .await
        .expect("first call");
    assert!(first.started_fresh);
    assert!(first.update_admitted);

    // Postgres dedups every provided key, so an empty key is a key too.
    let retry = rt
        .update_with_start(keyed(json!(2)))
        .await
        .expect("the retry");
    assert!(!retry.update_admitted, "a retry must not admit again");
    assert_eq!(retry.exec_id, first.exec_id);
    assert_eq!(retry.update_id, update_id);
    assert_eq!(retry.result, Some(Ok(json!({ "added": 1 }))));
    assert_eq!(admissions(&rt, first.exec_id, update_id), 1);

    // The replay comes before the reuse check, as on Postgres.
    let rejected = rt
        .update_with_start(UpdateWithStart {
            reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
            ..keyed(json!(1))
        })
        .await
        .expect("an identical retry replays under reject_duplicate");
    assert!(!rejected.update_admitted);
    assert_eq!(rejected.exec_id, first.exec_id);
    assert_eq!(admissions(&rt, first.exec_id, update_id), 1);
    assert_eq!(runs_of(&rt, "cart", "cart-empty-key"), 1);
}

#[tokio::test]
async fn a_cancelled_fresh_start_rolls_back_and_frees_the_connection() {
    let mut rt = runtime();
    rt.set_update_timeout(std::time::Duration::from_secs(30));

    // The handler never ends, so the timeout drops the call at its await.
    let cancelled = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        rt.update_with_start(UpdateWithStart {
            workflow_name: "hanging_cart",
            update_name: "hang",
            ..request(
                "cart-cancelled",
                UpdateId::new(),
                WorkflowIdReusePolicy::AllowDuplicate,
            )
        }),
    )
    .await;
    assert!(
        cancelled.is_err(),
        "the handler must still pend: {cancelled:?}"
    );

    // The dropped call rolls its start back.
    assert_eq!(runs_of(&rt, "hanging_cart", "cart-cancelled"), 0);
    // The connection has no open transaction, so a later write commits.
    let exec = rt
        .start_workflow_with_id("cart", "cart-after-cancel", json!({ "k": 1 }))
        .expect("a start after the cancel");
    rt.run_until_blocked(exec).await.unwrap();
    let outcome = rt
        .update_with_start(request(
            "cart-after-cancel",
            UpdateId::new(),
            WorkflowIdReusePolicy::AllowDuplicate,
        ))
        .await
        .expect("an update after the cancel");
    assert_eq!(outcome.exec_id, exec);
    assert_eq!(outcome.result, Some(Ok(json!({ "added": 1 }))));
}

#[tokio::test]
async fn a_keyed_retry_of_another_tenant_is_a_tenant_conflict() {
    let mut rt = runtime();
    let key = "tenant-uws-key";
    let update_id = UpdateId::from_uuid(uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_DNS,
        key.as_bytes(),
    ));
    let keyed = |tenant| UpdateWithStart {
        idempotency_key: Some(key),
        tenant,
        ..request(
            "cart-tenant",
            update_id,
            WorkflowIdReusePolicy::AllowDuplicate,
        )
    };

    let first = rt
        .update_with_start(keyed(Some("acme")))
        .await
        .expect("the acme call");
    assert!(first.started_fresh && first.update_admitted);

    // The key is shared, but the run and its result belong to acme.
    let other = rt.update_with_start(keyed(Some("globex"))).await;
    assert!(
        matches!(
            &other,
            Err(SqliteError::TenantConflict { workflow_name, workflow_id })
                if workflow_name == "cart" && workflow_id == "cart-tenant"
        ),
        "another tenant must not replay the acme admission, got: {other:?}"
    );

    // The owner and trusted code with no tenant replay the first outcome.
    for tenant in [Some("acme"), None] {
        let retry = rt
            .update_with_start(keyed(tenant))
            .await
            .expect("the retry");
        assert_eq!(retry.exec_id, first.exec_id, "{tenant:?}");
        assert!(!retry.update_admitted, "{tenant:?}");
        assert!(!retry.started_fresh, "{tenant:?}");
    }
    assert_eq!(admissions(&rt, first.exec_id, update_id), 1);
    assert_eq!(runs_of(&rt, "cart", "cart-tenant"), 1);
}
