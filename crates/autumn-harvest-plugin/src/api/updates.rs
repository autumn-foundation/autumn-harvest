//! Workflow update admission and result routes.

use super::db_access::db_conn_for_execution_with_shard;
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_list::schema_validation_response;
use crate::state::HarvestDbPool;
use autumn_harvest::queue;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::types::{ExecutionId, UpdateId};
use autumn_harvest::{HistoryMatch, HistoryMatcher, WorkflowEvent, store};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::{Extension, Json};
use diesel::{OptionalExtension, QueryDsl};
use diesel_async::RunQueryDsl;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

// ---------------------------------------------------------------------------
// Update primitive (issue #140)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct AdmitUpdateRequest {
    #[serde(default)]
    pub(super) input: Value,
}

impl AdmitUpdateRequest {
    /// Request that carries the update input, for the MCP update tools (issue #597).
    ///
    /// Only `mcp_tools.rs` calls it, and the build drops that file without the
    /// `mcp` cargo feature. A default build then sees zero callers, and clippy's
    /// `-D warnings` makes that a hard error.
    #[cfg_attr(not(feature = "mcp"), allow(dead_code))]
    pub(crate) const fn new(input: Value) -> Self {
        Self { input }
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct AdmitUpdateQuery {
    /// Controls how long to wait for a result.
    /// `"admitted"` — return 202 as soon as the event is durably written.
    /// `"completed"` (default) — block until the handler returns or the timeout fires.
    pub(super) wait: Option<String>,
    /// Wall-clock timeout in seconds for `wait=completed` mode. Default: 30.
    pub(super) timeout_secs: Option<u64>,
}

#[derive(Debug, Serialize)]
struct UpdateAdmittedResponse {
    update_id: String,
}

#[derive(Debug, Serialize)]
struct UpdateCompletedResponse {
    update_id: String,
    output: Value,
}

#[derive(Debug, Serialize)]
struct UpdateFailedResponse {
    update_id: String,
    error: String,
}

#[derive(Debug, Serialize)]
struct UpdateOrphanedResponse {
    update_id: String,
    error_type: String,
    workflow_state: String,
}

/// `POST /workflows/{id}/update/{update_name}`
///
/// Durably appends an `UpdateAdmitted` event for the named handler and wakes the
/// workflow worker. With `?wait=admitted` it returns at once. With
/// `?wait=completed`, the default, it polls for the terminal
/// `UpdateCompleted`/`UpdateFailed` event until the configurable timeout fires.
// Grew past the 100-line cap when `poll_update_result` gained the codec
// registry argument, which turned a one-line tail call into a seven-line one.
// The body is a flat sequence of validation steps, not nested logic.
#[allow(clippy::too_many_lines)]
pub async fn admit_update(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, update_name)): Path<(String, String)>,
    Query(query): Query<AdmitUpdateQuery>,
    Json(request): Json<AdmitUpdateRequest>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let exec_id = match parse_execution_id(&id) {
        Ok(id) => id,
        Err(e) => return e.into_response(),
    };
    let (mut conn, shard) = match db_conn_for_execution_with_shard(&api_state, exec_id).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };

    // Fail closed if the runtime is not installed yet. Do not skip the validator
    // check below. Plugin startup runs `install_storage_pool` before
    // `install(runtime)`, with a real `.await` between them (the boot-time
    // admission-gate load). So a request can reach this handler with a working
    // storage pool while `runtime()` still errors. Without this check, a
    // validator-bearing update could enter durable history unvalidated in that
    // window (PR #908). `update_with_start_workflow` has the same requirement.
    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => return map_error(e).into_response(),
    };

    // Run the validator of the registered update handler, if any, before
    // admission. `update_with_start_workflow_execution` runs the same check. So
    // an invalid payload is rejected at the edge and does not become durable
    // history that fails deep inside the workflow. The scope is
    // (workflow_name, update_name), because two workflows can register update
    // handlers with the same name.
    //
    // Issue #843: an update addresses the LOGICAL run. So follow the
    // workflow-level retry chain (#523/#842) to the live attempt before
    // validation and admission.
    //
    // A retry successor is minted on the predecessor's shard. It can still be
    // rebalanced away later (issue #1596). `resolve_live_attempt` re-resolves
    // residence at each hop and does not trust `conn` to own the whole chain.
    // It returns the resolved row, so the validation below reuses that row.
    let pool = match api_state.storage_pool() {
        Ok(pool) => pool,
        Err(e) => return map_error(e).into_response(),
    };
    let (resolved, mut target_shard) = match autumn_harvest::execution::resolve_live_attempt(
        &mut conn,
        pool.sharded_pool(),
        shard,
        exec_id,
    )
    .await
    {
        Ok(resolved) => resolved,
        Err(e) => return map_error(e).into_response(),
    };
    let mut target = ExecutionId::from_uuid(resolved.id);
    let execution_for_validation: Result<_, autumn_harvest::HarvestError> = Ok(resolved);

    // Resolve the registered update handler once and reuse it for both the
    // #610 schema-400 check and the #684 validator-422 check. Scoped by
    // (workflow_name, update_name), not update_name alone, since two different
    // workflows may register update handlers with the same name.
    if let Ok(execution) = &execution_for_validation
        && let Some(update_info) = runtime
            .registry
            .update_handlers
            .iter()
            .find(|h| h.workflow == execution.workflow_name && h.name == update_name)
    {
        // Issue #610: validate the update argument against the handler's
        // published `arg_schema`, if any. This runs before the semantic validator
        // below, so a malformed payload gets a field-level 400 at the edge. It
        // does not reach the validator (422) or durable history. A handler with
        // no published schema validates Ok.
        if let Err(violations) = update_info.validate_arg(&request.input) {
            return schema_validation_response("update payload validation failed", violations);
        }

        // Issue #684: a durable pre-admission validator rejection.
        if let Some(validator) = update_info.validator
            && let Err(reason) = (validator)(&request.input)
        {
            runtime
                .registry
                .telemetry()
                .metrics
                .record_update_rejected(&execution.workflow_name, &update_name);
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(serde_json::json!({
                    "error": "update rejected by validator",
                    "reason": reason,
                })),
            )
                .into_response();
        }
    }

    let update_id = UpdateId::new();

    // Append the UpdateAdmitted event in a FOR UPDATE transaction that also
    // checks the execution is still RUNNING. The check and the insert share one
    // row lock. That prevents a TOCTOU race in which the workflow completes
    // between a separate read and the insert. A non-RUNNING execution returns
    // UpdateRejected. The recorder emits harvest.update.admitted after commit
    // (issue #684).
    //
    // Issue #843: if the resolved attempt fails and the chain advances before
    // the admit, re-drive onto the fresh live attempt. `admit_update_event`
    // checks RUNNING under the same FOR UPDATE lock and rolls back on
    // rejection, so a re-driven admit can never double-admit.
    //
    // Bound to `target_shard`, not `conn` (issue #1596, comment 4052389744).
    // The resolved attempt, and each re-drive's fresh one, can live on a
    // different shard than `conn`. `conn` stays on the shard of `exec_id`.
    let mut bound = match autumn_harvest::shard_rebalance::bind_to_shard(
        &mut conn,
        pool.sharded_pool(),
        shard,
        target_shard,
    )
    .await
    {
        Ok(b) => b,
        Err(e) => return map_error(e).into_response(),
    };
    let mut admit = store::admit_update_event_with_codecs(
        bound.as_mut(),
        target,
        update_id,
        update_name.clone(),
        request.input.clone(),
        Some(runtime.registry.telemetry().metrics.as_ref()),
        runtime.registry.payload_codecs(),
    )
    .await;
    for _ in 0..autumn_harvest::execution::RETRY_CHAIN_MAX_REDRIVES {
        let Err(error) = admit else { break };
        drop(bound);
        let (fresh, fresh_shard) = autumn_harvest::execution::resolve_live_attempt_id(
            &mut conn,
            pool.sharded_pool(),
            shard,
            exec_id,
        )
        .await
        .unwrap_or((target, target_shard));
        if !autumn_harvest::execution::redrive_target(target, fresh) {
            return map_error(error).into_response();
        }
        target = fresh;
        target_shard = fresh_shard;
        bound = match autumn_harvest::shard_rebalance::bind_to_shard(
            &mut conn,
            pool.sharded_pool(),
            shard,
            target_shard,
        )
        .await
        {
            Ok(b) => b,
            Err(e) => return map_error(e).into_response(),
        };
        admit = store::admit_update_event_with_codecs(
            bound.as_mut(),
            target,
            update_id,
            update_name.clone(),
            request.input.clone(),
            Some(runtime.registry.telemetry().metrics.as_ref()),
            runtime.registry.payload_codecs(),
        )
        .await;
    }
    if let Err(e) = admit {
        return map_error(e).into_response();
    }

    // Wake the workflow worker so it picks up the new admitted update.
    if let Err(e) = queue::wake_workflow_task(bound.as_mut(), target).await {
        return map_error(e).into_response();
    }

    // Return immediately if the caller only wanted durable admission.
    let wait_mode = query.wait.as_deref().unwrap_or("completed");
    if wait_mode == "admitted" {
        return (
            axum::http::StatusCode::ACCEPTED,
            Json(UpdateAdmittedResponse {
                update_id: update_id.to_string(),
            }),
        )
            .into_response();
    }

    let timeout_secs = query.timeout_secs.unwrap_or(30);
    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => return map_error(e).into_response(),
    };
    poll_update_result(
        &pool,
        target,
        update_id,
        timeout_secs,
        &api_state.payload_codecs(),
    )
    .await
}

/// Poll history until `update_id` resolves to `UpdateCompleted`/`UpdateFailed`
/// or the wall-clock `timeout_secs` elapses (→ 504 Gateway Timeout).
enum PollOutcome {
    Matched(Value),
    Failed(String),
    Orphaned(String),
}

fn get_terminal_workflow_state(events: &[WorkflowEvent]) -> Option<&'static str> {
    for ev in events.iter().rev() {
        match ev {
            WorkflowEvent::WorkflowCompleted { .. } => return Some("COMPLETED"),
            WorkflowEvent::WorkflowFailed { .. } => return Some("FAILED"),
            WorkflowEvent::WorkflowCancelled { .. } => return Some("CANCELLED"),
            WorkflowEvent::WorkflowContinuedAsNew { .. } => return Some("CONTINUED_AS_NEW"),
            WorkflowEvent::WorkflowResetTerminated { .. } => return Some("TERMINATED"),
            WorkflowEvent::WorkflowExecutionTimedOut { .. } => return Some("TIMED_OUT"),
            WorkflowEvent::WorkflowRedriven { .. } => return None,
            _ => {}
        }
    }
    None
}

/// Poll history until `update_id` resolves to `UpdateCompleted`/`UpdateFailed`
/// or the wall-clock `timeout_secs` elapses (→ 504 Gateway Timeout).
pub async fn poll_update_result(
    pool: &HarvestDbPool,
    exec_id: ExecutionId,
    update_id: UpdateId,
    timeout_secs: u64,
    // The update's `output` is a payload field returned verbatim to the HTTP
    // caller. So this must be the configured registry. The identity registry
    // would raise `UnknownCodecKey` or serve a ciphertext envelope as the result.
    codecs: &autumn_harvest::payload_codec::PayloadCodecs,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let poll_interval = Duration::from_millis(300);

    let poll_result = tokio::time::timeout(Duration::from_secs(timeout_secs), async {
        loop {
            let result = {
                // Scope the connection so it returns to the pool before the sleep.
                // Forwarding-aware (issue #964). The admit-and-wake half of an
                // update follows the durable pointer to the live copy through
                // `db_conn_for_execution`. Without forwarding, a rebalanced
                // workflow runs its update on the target while this loop reads
                // the frozen history of the sealed source. The loop then never
                // sees `UpdateCompleted`/`UpdateFailed` and answers 504 for a
                // completed update.
                let mut c = autumn_harvest::shard_rebalance::conn_for_execution_forwarded(
                    pool.sharded_pool(),
                    exec_id,
                )
                .await?;
                let h = store::load_history_with_codecs(&mut c, exec_id, codecs).await?;
                // c is dropped here, releasing the connection back to the pool.
                let mut terminal_state = get_terminal_workflow_state(&h.events);
                if (terminal_state == Some("CANCELLED") || terminal_state == Some("FAILED"))
                    && let Ok(Some(db_state)) = harvest_workflow_executions::table
                        .find(exec_id.as_uuid())
                        .select(harvest_workflow_executions::state)
                        .first::<String>(&mut c)
                        .await
                        .optional()
                {
                    if terminal_state == Some("CANCELLED") && db_state == "TERMINATED" {
                        terminal_state = Some("TERMINATED");
                    } else if terminal_state == Some("FAILED") && db_state == "TIMED_OUT" {
                        terminal_state = Some("TIMED_OUT");
                    }
                }
                match HistoryMatcher::new(h.events).match_update(update_id) {
                    HistoryMatch::Matched { output } => Some(Ok(PollOutcome::Matched(output))),
                    HistoryMatch::Failed { error, .. } => Some(Ok(PollOutcome::Failed(error))),
                    _ => terminal_state.map(|state| Ok(PollOutcome::Orphaned(state.to_string()))),
                }
            };
            match result {
                Some(v) => return v,
                None => tokio::time::sleep(poll_interval).await,
            }
        }
    })
    .await;

    match poll_result {
        Ok(Ok(PollOutcome::Matched(output))) => (
            axum::http::StatusCode::OK,
            Json(UpdateCompletedResponse {
                update_id: update_id.to_string(),
                output,
            }),
        )
            .into_response(),
        Ok(Ok(PollOutcome::Failed(error))) => (
            axum::http::StatusCode::CONFLICT,
            Json(UpdateFailedResponse {
                update_id: update_id.to_string(),
                error,
            }),
        )
            .into_response(),
        Ok(Ok(PollOutcome::Orphaned(state))) => (
            axum::http::StatusCode::CONFLICT,
            Json(UpdateOrphanedResponse {
                update_id: update_id.to_string(),
                error_type: "update_orphaned".to_string(),
                workflow_state: state,
            }),
        )
            .into_response(),
        Ok(Err(e)) => map_error(e).into_response(),
        Err(_timeout) => (
            axum::http::StatusCode::GATEWAY_TIMEOUT,
            Json(serde_json::json!({
                "update_id": update_id.to_string(),
                "message": format!("update did not complete within {timeout_secs}s"),
            })),
        )
            .into_response(),
    }
}

/// `GET /workflows/{id}/update/{update_id}/result`
///
/// Look up the durable result of a previously admitted update by its
/// `update_id`. Returns:
/// - `200 OK` with `output` if the handler completed successfully.
/// - `409 Conflict` with `error` if the handler failed or the update was rejected.
/// - `202 Accepted` if the update is still in-flight.
/// - `404 Not Found` if no `UpdateAdmitted` event exists for the given ID.
// Issue #1596 review: threading the sharded pool and shard through the
// residence-aware `retry_chain_ids` call pushed this past the clippy line
// limit. An allow is cheaper than refactoring an unrelated large function
// for a four-line fix (mirrors `execute_query_in_process`'s own allow).
#[allow(clippy::too_many_lines)]
pub(super) async fn get_update_result(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, update_id_str)): Path<(String, String)>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let exec_id = match parse_execution_id(&id) {
        Ok(id) => id,
        Err(e) => return e.into_response(),
    };
    let update_id: UpdateId = match update_id_str.parse() {
        Ok(id) => id,
        Err(_) => {
            return AutumnError::bad_request_msg(format!("invalid update id '{update_id_str}'"))
                .into_response();
        }
    };

    let (mut conn, shard) = match db_conn_for_execution_with_shard(&api_state, exec_id).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    let pool = match api_state.storage_pool() {
        Ok(pool) => pool,
        Err(e) => return map_error(e).into_response(),
    };

    // Issue #843: `admit_update` admits to the live attempt of the
    // workflow-level retry chain. Its `wait=admitted` 202 carries only the
    // `update_id`, with no execution id. So this read MUST follow the same
    // chain, or the only follow-up of the caller would 404 forever.
    //
    // Resolving *straight to the live attempt* is not enough. Each admission
    // mints an `update_id`, so it lives on exactly ONE attempt. Suppose attempt
    // N admitted (and maybe completed) the update, then failed and scheduled
    // N+1. The durable `UpdateAdmitted` / `UpdateCompleted` pair stays on N,
    // and N+1 replays an empty history. So search the CHAIN for the attempt
    // that carries this admission, deepest first. The live attempt is the
    // common case, and a workflow that never retried has a one-element chain.
    // That is exactly one history load.
    //
    // Issue #1596: `retry_chain_ids` re-resolves residence at each hop. So the
    // walk finds a chain member rebalanced onto another shard and does not stop
    // at its stale origin-side seal.
    let chain = match autumn_harvest::execution::retry_chain_ids(
        &mut conn,
        pool.sharded_pool(),
        shard,
        exec_id,
    )
    .await
    {
        Ok(c) => c,
        Err(e) => return map_error(e).into_response(),
    };
    let mut found = None;
    for (candidate, candidate_shard) in chain.into_iter().rev() {
        // Bound to THIS candidate's own shard (issue #1596 follow-up
        // review, comment 4052389744). Different links of the chain can
        // live on different shards. `conn` is fixed on `shard`, `exec_id`'s
        // own, and does not follow any of them on its own.
        let mut bound = match autumn_harvest::shard_rebalance::bind_to_shard(
            &mut conn,
            pool.sharded_pool(),
            shard,
            candidate_shard,
        )
        .await
        {
            Ok(b) => b,
            Err(e) => return map_error(e).into_response(),
        };
        let history = match store::load_history_with_codecs(
            bound.as_mut(),
            candidate,
            &api_state.payload_codecs(),
        )
        .await
        {
            Ok(h) => h,
            Err(e) => return map_error(e).into_response(),
        };
        if history.events.iter().any(
            |ev| matches!(ev, WorkflowEvent::UpdateAdmitted { update_id: id, .. } if *id == update_id),
        ) {
            found = Some((candidate, candidate_shard, history));
            break;
        }
    }
    let Some((target, target_shard, history)) = found else {
        return AutumnError::not_found_msg(format!("update {update_id_str}")).into_response();
    };

    let mut terminal_state = get_terminal_workflow_state(&history.events);
    // Bound to `target`'s own shard, not `conn` directly (issue #1596
    // follow-up review, comment 4052389744). `target` is the chain member
    // found above. It may not be `exec_id` itself.
    let mut bound = match autumn_harvest::shard_rebalance::bind_to_shard(
        &mut conn,
        pool.sharded_pool(),
        shard,
        target_shard,
    )
    .await
    {
        Ok(b) => b,
        Err(e) => return map_error(e).into_response(),
    };
    if (terminal_state == Some("CANCELLED") || terminal_state == Some("FAILED"))
        && let Ok(Some(db_state)) = harvest_workflow_executions::table
            .find(target.as_uuid())
            .select(harvest_workflow_executions::state)
            .first::<String>(bound.as_mut())
            .await
            .optional()
    {
        if terminal_state == Some("CANCELLED") && db_state == "TERMINATED" {
            terminal_state = Some("TERMINATED");
        } else if terminal_state == Some("FAILED") && db_state == "TIMED_OUT" {
            terminal_state = Some("TIMED_OUT");
        }
    }
    let matcher = HistoryMatcher::new(history.events);
    match matcher.match_update(update_id) {
        HistoryMatch::Matched { output } => (
            axum::http::StatusCode::OK,
            Json(UpdateCompletedResponse {
                update_id: update_id.to_string(),
                output,
            }),
        )
            .into_response(),
        HistoryMatch::Failed { error, .. } => (
            axum::http::StatusCode::CONFLICT,
            Json(UpdateFailedResponse {
                update_id: update_id.to_string(),
                error,
            }),
        )
            .into_response(),
        _ => terminal_state.map_or_else(
            || {
                (
                    axum::http::StatusCode::ACCEPTED,
                    Json(UpdateAdmittedResponse {
                        update_id: update_id.to_string(),
                    }),
                )
                    .into_response()
            },
            |state| {
                (
                    axum::http::StatusCode::CONFLICT,
                    Json(UpdateOrphanedResponse {
                        update_id: update_id.to_string(),
                        error_type: "update_orphaned".to_string(),
                        workflow_state: state.to_string(),
                    }),
                )
                    .into_response()
            },
        ),
    }
}
