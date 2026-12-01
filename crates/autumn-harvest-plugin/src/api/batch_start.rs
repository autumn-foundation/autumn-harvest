//! The batch start route.

use super::audit_list::audit_context;
use super::auth::has_harvest_admin_access;
use super::batch_reset::audit_batch_start_failure;
use super::db_access::{acquire_conn, db_conn_for_shard};
use super::errors::map_error;
use super::start_support::{
    clamp_info_default_sla, workflow_has_resolving_debounce, workflow_resolving_throttle,
};
use super::state::HarvestApiState;
use autumn_harvest::StartWorkflowParams;
use autumn_harvest::audit::{self, OP_BATCH_START, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_BATCH};
use autumn_harvest::batch_start::{BatchStartItem, BatchStartItemResult, BatchStartItemStatus};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::telemetry::{ATTR_EXECUTION_ID, ATTR_QUEUE, ATTR_SHARD_ID, ATTR_WORKFLOW_ID};
use autumn_harvest::types::{ExecutionId, Priority, ShardId, WorkflowIdReusePolicy};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::body::Bytes;
use axum::http::StatusCode;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::RunQueryDsl;
use serde::{Deserialize, Serialize};
use serde_json::Value;

// ── Batch workflow start (issue #357) ────────────────────────────────────────

/// Request body for `POST /workflows/batch_start`.
#[derive(Debug, Deserialize)]
struct BatchStartRequest {
    /// Workflows to start.
    items: Vec<BatchStartItem>,
    /// `true` = all-or-nothing; `false` = best-effort per-item results.
    atomic: bool,
}

/// Response for `atomic = false`: one entry per item.
#[derive(Debug, Serialize)]
struct BatchStartResponse {
    results: Vec<BatchStartItemResult>,
}

/// Response for `atomic = true` rejection: describes which items failed.
#[derive(Debug, Serialize)]
struct BatchStartRejectedResponse {
    message: String,
    rejected: Vec<BatchStartItemResult>,
}

#[allow(clippy::too_many_lines)]
pub(super) async fn batch_start_workflows(
    Extension(api_state): Extension<HarvestApiState>,
    maybe_session: Option<Extension<Session>>,
    headers: axum::http::HeaderMap,
    body_bytes: Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    if !has_harvest_admin_access(&api_state, maybe_session.map(|Extension(s)| s)).await {
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/batch_start";

    // ── Enforce byte-size cap ────────────────────────────────────────────────
    let max_bytes = api_state.batch_start_max_bytes();
    let body_len = u64::try_from(body_bytes.len()).unwrap_or(u64::MAX);
    if body_len > max_bytes {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(serde_json::json!({
                "error": format!(
                    "request body ({body_len} bytes) exceeds max_total_bytes ({max_bytes} bytes)"
                )
            })),
        )
            .into_response();
    }

    // ── Parse request ────────────────────────────────────────────────────────
    let request: BatchStartRequest = match serde_json::from_slice(&body_bytes) {
        Ok(r) => r,
        Err(e) => {
            return AutumnError::bad_request_msg(format!("invalid request body: {e}"))
                .into_response();
        }
    };

    // ── Enforce item count cap ───────────────────────────────────────────────
    let max_items = api_state.batch_start_max_items();
    if request.items.len() > max_items {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(serde_json::json!({
                "error": format!(
                    "batch contains {} items; max_items_per_batch is {max_items}",
                    request.items.len()
                )
            })),
        )
            .into_response();
    }

    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => return map_error(e).into_response(),
    };

    // ── Pre-validate all items in-memory (issue #357) ───────────────────────
    // Check: workflow name registered, no DAG collision.
    // Schema validation (issue #373) is intentionally deferred to the per-shard
    // execution loop. batch_start always uses AllowDuplicate. So any item whose
    // (workflow_name, workflow_id) already exists is returned as-is, without
    // storing or deserializing the submitted input. Rejecting those items in
    // pre-validation would cause spurious 400s on idempotent retries that carry
    // stale or omitted input. Payload-size checks are deferred to
    // start_or_load_workflow_execution for the same reason.
    let mut pre_rejected: Vec<BatchStartItemResult> = Vec::new();
    for (idx, item) in request.items.iter().enumerate() {
        let err = if !runtime.registry.workflows.contains_key(&item.workflow_name) {
            Some(format!(
                "workflow '{}' is not registered",
                item.workflow_name
            ))
        } else if runtime.is_registered_dag(&item.workflow_name) {
            Some(format!(
                "workflow '{}' is a registered DAG; use POST /dags/{{name}}/trigger",
                item.workflow_name
            ))
        } else if item.workflow_id.as_deref() == Some("") {
            // issue #1353: an explicit empty workflow_id is a degenerate
            // business id the by-id route family cannot address consistently.
            // Reject it per-item, same as the standalone start route.
            Some("workflow_id must not be empty".to_string())
        } else if item.workflow_id.is_none()
            && workflow_has_resolving_debounce(
                &runtime.registry,
                &item.workflow_name,
                item.input.as_ref().unwrap_or(&Value::Null),
            )
        {
            // A debounced item with no explicit workflow_id is *definitely* a fresh
            // start (a generated id cannot collide), which batch cannot debounce-admit.
            // Reject it in pre-validation so an atomic batch aborts before any earlier
            // item is started + committed (issue #499). A debounced item *with* a
            // workflow_id may attach to an existing run, so it is resolved per-item
            // below (reject_fresh_if_debounced rejects only the fresh case).
            Some(format!(
                "workflow '{0}' has a debounce policy and no workflow_id; a fresh \
                 debounced start must use POST /workflows/{0}/start",
                item.workflow_name
            ))
        } else if request.atomic
            && workflow_resolving_throttle(
                &runtime.registry,
                &item.workflow_name,
                item.input.as_ref().unwrap_or(&Value::Null),
            )
            .is_some()
        {
            // A start-throttle admission (issue #607) can durably defer before any
            // execution row exists. The per-item throttle block below reports a
            // deferral as `Deferred`, not `Started`/`Rejected`. Atomic batches cannot
            // express that third outcome. They are all-or-nothing synchronous
            // inserts, and a deferral is neither a commit nor a rejection.
            // Debounce is rejected only when a fresh start is certain, i.e. no
            // workflow_id. Throttle differs. A throttled item can attach to an
            // already-active execution (bypassing the bucket, same as a plain start)
            // or admit fresh. Telling the two apart requires a DB lookup. This
            // in-memory pre-validation pass deliberately does not perform one
            // (issue #357). So every atomic item for a throttled workflow is
            // rejected unconditionally. That conservative choice closes the bypass
            // without a false admit. Reject here rather than silently skip the
            // throttle check. Then an atomic batch can never circumvent a workflow's
            // rate policy by simply setting atomic=true. Use a non-atomic
            // (atomic=false) batch or the standalone start route instead. Both honor
            // the throttle.
            Some(format!(
                "workflow '{0}' has a start-throttle policy; a throttled start \
                 cannot be expressed atomically (it may durably defer rather than \
                 start or fail) — use POST /workflows/{0}/start or a non-atomic \
                 batch (atomic=false) instead",
                item.workflow_name
            ))
        } else if let Some(Err(err)) = item
            .fairness_key
            .as_deref()
            .map(autumn_harvest::queue_fairness::validate_fairness_key)
        {
            // Issue #1976: check the key before any item starts, so an atomic
            // batch with a bad key inserts nothing.
            Some(err.to_string())
        } else if item.fairness_key.is_some()
            && workflow_resolving_throttle(
                &runtime.registry,
                &item.workflow_name,
                item.input.as_ref().unwrap_or(&Value::Null),
            )
            .is_some()
        {
            // A throttled start can defer. The deferred start takes the quota
            // key, so it would drop the explicit key. Reject the combination,
            // as the standalone start route does.
            Some("fairness_key cannot be combined with a throttled start".to_string())
        } else {
            // Debounce for an explicit-id item is NOT rejected here: an idempotent
            // retry (existing workflow_id) must still return the existing run.
            // The per-item start below passes reject_fresh_if_debounced so only a
            // *fresh* start is rejected, under the start's lock (issue #499).
            None
        };
        if let Some(reason) = err {
            pre_rejected.push(BatchStartItemResult {
                index: idx,
                workflow_id: item.workflow_id.clone(),
                status: BatchStartItemStatus::Rejected,
                execution_id: None,
                error: Some(reason),
            });
        }
    }

    // Atomic mode: fail fast if any item is invalid.
    if request.atomic && !pre_rejected.is_empty() {
        // Audit the rejection.
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_BATCH_START,
                target_type: TARGET_BATCH,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("atomic batch rejected: one or more items invalid"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return (
            StatusCode::CONFLICT,
            Json(BatchStartRejectedResponse {
                message: format!(
                    "{} of {} items failed validation; no executions inserted (atomic=true)",
                    pre_rejected.len(),
                    request.items.len()
                ),
                rejected: pre_rejected,
            }),
        )
            .into_response();
    }

    // ── Derive per-item parameters ───────────────────────────────────────────
    let queue_name = runtime
        .queues
        .as_slice()
        .first()
        .cloned()
        .unwrap_or_else(|| "default".to_string());
    let max_wf_input_bytes = runtime.registry.max_workflow_input_bytes;
    let max_exec_timeout_ceiling = api_state.max_workflow_execution_timeout().map(|d| {
        autumn_harvest::time::from_std_bounded(d)
            .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
    });
    // Chain-scoped lifetime cap ceiling / fleet-wide default (issue #617),
    // resolved once for every batch item.
    let max_chain_timeout_ceiling = api_state.max_workflow_chain_timeout().map(|d| {
        autumn_harvest::time::from_std_bounded(d)
            .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
    });

    // ── OTel batch span (issue #357 telemetry AC) ──────────────────────────────
    // Created before any DB work. Code after the loop records the dynamic
    // attributes (shards_touched, rejected_count) via span.record().
    let batch_span = tracing::info_span!(
        "harvest.batch.start",
        "batch.size" = request.items.len(),
        "batch.atomic" = request.atomic,
        "batch.shards_touched" = tracing::field::Empty,
        "batch.rejected_count" = tracing::field::Empty,
    );

    let mut results: Vec<BatchStartItemResult> = Vec::with_capacity(request.items.len());

    // Pre-populate with the pre-validation rejections so indexes stay aligned.
    let pre_rejected_idxs: std::collections::HashSet<usize> =
        pre_rejected.iter().map(|r| r.index).collect();
    for r in pre_rejected {
        results.push(r);
    }

    let mut rejected_count = pre_rejected_idxs.len();

    // ── Phase 1: compute routing data, gate-check with actual shard, group by shard ──
    // Precompute workflow_ids here. Shard selection and
    // start_or_load_workflow_execution below then use the same value.
    let item_queue = runtime
        .queues
        .as_slice()
        .first()
        .map_or("default", String::as_str);
    let mut shard_groups: std::collections::BTreeMap<ShardId, Vec<(usize, String)>> =
        std::collections::BTreeMap::new();
    let mut gate_rejected: Vec<BatchStartItemResult> = Vec::new();
    // Load shedding (issue #1794). A throttle defer in Phase 2 skips the
    // primitive's check, so each item is checked here. The first check per
    // item is a hint. A fresh check after the idempotency lookups decides.
    let mut shed_rejected = 0_usize;
    let mut last_shed: Option<autumn_harvest::load_shed::ShedDecision> = None;
    for (idx, item) in request.items.iter().enumerate() {
        if pre_rejected_idxs.contains(&idx) {
            continue;
        }
        let workflow_id = item
            .workflow_id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let shard = runtime
            .router
            .pick_for_new_workflow(&item.workflow_name, &workflow_id);

        // issue #377: gate check with the actual target shard.
        let item_owner = runtime
            .registry
            .workflows
            .get(&item.workflow_name)
            .and_then(|i| i.owner);
        let gate_hit = api_state.gate_cache().check(
            &item.workflow_name,
            item_queue,
            shard.as_i32(),
            item_owner,
        );
        let shed_hit = api_state
            .gate_cache()
            .load_shedder()
            .check(item_queue, std::time::Instant::now());
        if gate_hit.is_some() || shed_hit.is_some() {
            // Idempotent retry bypass: if the caller supplied an explicit
            // workflow_id, check whether an active (RUNNING/SUSPENDED) execution
            // already exists on this shard. AllowDuplicate would return the
            // existing run without creating anything new, so the gate must not
            // block an idempotent re-attach. The DB call is lazy. It runs only
            // when the gate is actually active, so the common path with no gate
            // set has no overhead.
            //
            // A retry can equally land on an already-pending *throttle* row
            // (issue #607, mirroring the same fix on the single-start route).
            // `reserve_or_defer`'s own idempotency shortcut in Phase 2 below would
            // resolve it to that same pending row without creating anything new.
            // That is also not a fresh admission, so the gate must not block it
            // either. Checked only when this item's workflow actually resolves a
            // throttle policy.
            let is_idempotent_retry = if item.workflow_id.is_some() {
                match api_state.storage_pool() {
                    Ok(pool) => match acquire_conn(pool.pool_for(shard)).await {
                        Ok(mut pre_conn) => {
                            // Load the prior run's STATE (not a bare existence
                            // boolean) using the SAME non-sealed filter the
                            // authoritative locked gate applies. Then decide the
                            // bypass with `start_will_create_new_execution`, as the
                            // single-start route does (issue #1051).
                            // The batch route starts every item under AllowDuplicate.
                            // Phase 2 hardcodes it below, and `BatchStartItem` has no
                            // reuse-policy field. So the predicate agrees with the old
                            // bare-existence heuristic for every prior state today.
                            // This structural/defensive change stays correct if a
                            // per-item reuse policy is ever added (issue #1053).
                            // One residual remains: a bypass prior force-terminated
                            // between this unlocked read and the deferred throttle
                            // fire. The throttle scanner's CheckCached gate closes it
                            // authoritatively at fire time (issue #1053, item 2). The
                            // deferred batch item fires through the SAME
                            // `fire_claimed_throttle_row`.
                            let prior_state = harvest_workflow_executions::table
                                .filter(
                                    harvest_workflow_executions::workflow_name
                                        .eq(&item.workflow_name),
                                )
                                .filter(harvest_workflow_executions::workflow_id.eq(&workflow_id))
                                .filter(
                                    harvest_workflow_executions::state
                                        .ne_all(["CONTINUED_AS_NEW", "TERMINATED"]),
                                )
                                .filter(
                                    harvest_workflow_executions::migrated_run_terminal_at.is_null(),
                                )
                                .select(harvest_workflow_executions::state)
                                .first::<String>(&mut pre_conn)
                                .await
                                .optional()
                                .unwrap_or(None);
                            let attaches_to_existing =
                                !autumn_harvest::execution::start_will_create_new_execution(
                                    prior_state.as_deref(),
                                    WorkflowIdReusePolicy::AllowDuplicate,
                                    autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
                                );
                            attaches_to_existing
                                || (workflow_resolving_throttle(
                                    &runtime.registry,
                                    &item.workflow_name,
                                    item.input.as_ref().unwrap_or(&Value::Null),
                                )
                                .is_some()
                                    && autumn_harvest::throttle::has_pending_throttle_for_workflow_id(
                                        &mut pre_conn,
                                        &item.workflow_name,
                                        &workflow_id,
                                    )
                                    .await
                                    .unwrap_or(false))
                        }
                        Err(_) => false,
                    },
                    Err(_) => false,
                }
            } else {
                false
            };
            if is_idempotent_retry {
                // Active execution found — let Phase 2 return it via AllowDuplicate.
                shard_groups
                    .entry(shard)
                    .or_default()
                    .push((idx, workflow_id));
                continue;
            }
            if let Some((gate_id, gate_reason, scope_kind)) = gate_hit {
                let reason_label = match gate_reason.char_indices().nth(64) {
                    Some((idx2, _)) => &gate_reason[..idx2],
                    None => &gate_reason,
                };
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_admission_blocked(scope_kind, reason_label);
                gate_rejected.push(BatchStartItemResult {
                    index: idx,
                    workflow_id: Some(workflow_id.clone()),
                    status: BatchStartItemStatus::Rejected,
                    execution_id: None,
                    error: Some(format!(
                        "admission blocked by gate {gate_id}: {gate_reason}"
                    )),
                });
                continue;
            }
            // `shed_hit` is only a hint. The lookups above can outlast a
            // sample, so the decision comes from a fresh check, as on the
            // single-start route. A cleared or stale state then fails open.
            if let Some(decision) = api_state
                .gate_cache()
                .load_shedder()
                .check(item_queue, std::time::Instant::now())
            {
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_load_shed_rejected(&decision.queue);
                shed_rejected += 1;
                gate_rejected.push(BatchStartItemResult {
                    index: idx,
                    workflow_id: Some(workflow_id.clone()),
                    status: BatchStartItemStatus::Rejected,
                    execution_id: None,
                    error: Some(
                        HarvestError::LoadShed {
                            queue: decision.queue.clone(),
                            oldest_pending_age_secs: decision.oldest_pending_age_secs,
                            retry_after_secs: decision.retry_after_secs,
                        }
                        .to_string(),
                    ),
                });
                last_shed = Some(decision);
                continue;
            }
        }

        shard_groups
            .entry(shard)
            .or_default()
            .push((idx, workflow_id));
    }

    // Atomic mode: if any item was gate-rejected, fail the whole batch.
    if request.atomic && !gate_rejected.is_empty() {
        let only_shed = shed_rejected == gate_rejected.len();
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_BATCH_START,
                target_type: TARGET_BATCH,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(if only_shed {
                    "atomic batch rejected: one or more items shed"
                } else {
                    "atomic batch rejected: one or more items blocked by gate"
                }),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        // Only sheds: answer 429 with `Retry-After`, so the caller retries.
        // A manual-gate block keeps the 409.
        if let Some(decision) = last_shed.as_ref().filter(|_| only_shed) {
            let mut response = (
                StatusCode::TOO_MANY_REQUESTS,
                Json(BatchStartRejectedResponse {
                    message: format!(
                        "{} of {} items shed on queue '{}'; no executions inserted (atomic=true)",
                        gate_rejected.len(),
                        request.items.len(),
                        decision.queue
                    ),
                    rejected: gate_rejected,
                }),
            )
                .into_response();
            response.headers_mut().insert(
                axum::http::header::RETRY_AFTER,
                axum::http::HeaderValue::from(decision.retry_after_secs),
            );
            return response;
        }
        return (
            StatusCode::CONFLICT,
            Json(BatchStartRejectedResponse {
                message: format!(
                    "{} of {} items blocked by admission gate; no executions inserted (atomic=true)",
                    gate_rejected.len(),
                    request.items.len()
                ),
                rejected: gate_rejected,
            }),
        )
            .into_response();
    }

    // Non-atomic: add gate rejections to the result list.
    for r in gate_rejected {
        results.push(r);
        rejected_count += 1;
    }

    // ── Atomic pre-flight schema check ──────────────────────────────────────
    // For atomic=true we guarantee zero inserts when any item is invalid.
    // Gate rejections are already handled above.  Schema validation is pure
    // (no DB), so run it over every surviving item now, before Phase 2 acquires
    // any shard connection.  This prevents the race where item N's validation
    // failure returns 409 after items 0..N-1 were already started.
    if request.atomic {
        let mut schema_violations: Vec<BatchStartItemResult> = Vec::new();
        for (idx, workflow_id) in shard_groups.values().flatten() {
            let item = &request.items[*idx];
            let input = item.input.clone().unwrap_or(Value::Null);
            if let Some(info) = runtime.registry.workflows.get(&item.workflow_name)
                && let Err(violations) = info.validate_input(&input)
            {
                let err_msg = violations
                    .iter()
                    .map(|v| {
                        v.field_path.as_ref().map_or_else(
                            || v.message.clone(),
                            |fp| format!("{} at {fp}", v.message),
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("; ");
                schema_violations.push(BatchStartItemResult {
                    index: *idx,
                    workflow_id: Some(workflow_id.clone()),
                    status: BatchStartItemStatus::Rejected,
                    execution_id: None,
                    error: Some(format!("input validation failed: {err_msg}")),
                });
            }
        }
        if !schema_violations.is_empty() {
            let () = audit_batch_start_failure(
                &api_state,
                &actor,
                &source,
                request_id.as_deref(),
                route,
                "atomic batch rejected: input schema validation failed",
            )
            .await;
            schema_violations.sort_by_key(|r| r.index);
            return (
                StatusCode::CONFLICT,
                Json(BatchStartRejectedResponse {
                    message: format!(
                        "{} of {} items failed input schema validation; no executions inserted (atomic=true)",
                        schema_violations.len(),
                        request.items.len()
                    ),
                    rejected: schema_violations,
                }),
            )
                .into_response();
        }
    }

    // ── Phase 2: per-shard, acquire ONE connection and process all items ──────
    // O(shards) connection acquisitions instead of O(items).
    for (shard, shard_items) in &shard_groups {
        let conn_result = db_conn_for_shard(&api_state, *shard).await;
        let mut conn = match conn_result {
            Ok(c) => c,
            Err(e) => {
                // All items on this shard are rejected due to connection failure.
                let err_str = e.to_string();
                for (idx, workflow_id) in shard_items {
                    rejected_count += 1;
                    results.push(BatchStartItemResult {
                        index: *idx,
                        workflow_id: Some(workflow_id.clone()),
                        status: BatchStartItemStatus::Rejected,
                        execution_id: None,
                        error: Some(err_str.clone()),
                    });
                }
                if request.atomic {
                    let () = audit_batch_start_failure(
                        &api_state,
                        &actor,
                        &source,
                        request_id.as_deref(),
                        route,
                        "atomic batch rejected: shard connection failure",
                    )
                    .await;
                    results.sort_by_key(|r| r.index);
                    return (
                        StatusCode::CONFLICT,
                        Json(BatchStartRejectedResponse {
                            message: "atomic batch aborted: shard connection failure".to_string(),
                            rejected: results,
                        }),
                    )
                        .into_response();
                }
                continue;
            }
        };

        for (idx, workflow_id) in shard_items {
            let item = &request.items[*idx];
            let input = item.input.clone().unwrap_or(Value::Null);

            // Validate input against the workflow's published JSON Schema (if any).
            if let Some(info) = runtime.registry.workflows.get(&item.workflow_name)
                && let Err(violations) = info.validate_input(&input)
            {
                rejected_count += 1;
                let err_msg = violations
                    .iter()
                    .map(|v| {
                        v.field_path.as_ref().map_or_else(
                            || v.message.clone(),
                            |fp| format!("{} at {fp}", v.message),
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("; ");
                results.push(BatchStartItemResult {
                    index: *idx,
                    workflow_id: Some(workflow_id.clone()),
                    status: BatchStartItemStatus::Rejected,
                    execution_id: None,
                    error: Some(format!("input validation failed: {err_msg}")),
                });
                if request.atomic {
                    let () = audit_batch_start_failure(
                        &api_state,
                        &actor,
                        &source,
                        request_id.as_deref(),
                        route,
                        "atomic batch rejected: input schema validation failed",
                    )
                    .await;
                    results.sort_by_key(|r| r.index);
                    return (
                        StatusCode::CONFLICT,
                        Json(BatchStartRejectedResponse {
                            message: format!(
                                "atomic batch aborted: item {idx} failed input schema validation"
                            ),
                            rejected: results,
                        }),
                    )
                        .into_response();
                }
                continue;
            }

            // Workflow-specific cap takes precedence; global cap is the fallback.
            let effective_wf_cap = runtime
                .registry
                .workflows
                .get(&item.workflow_name)
                .and_then(|info| info.max_input_bytes)
                .map_or(max_wf_input_bytes, |per_wf| {
                    // Per-workflow limits only raise the global floor; consistent
                    // with single-start and signal-with-start paths.
                    per_wf.max(max_wf_input_bytes)
                });

            let (concurrency_key, concurrency_limit, concurrency_on_conflict) = runtime
                .registry
                .concurrency_policy(&item.workflow_name)
                .map_or(
                    (
                        None,
                        None,
                        autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
                    ),
                    |policy| {
                        let key = autumn_harvest::concurrency::resolve_concurrency_key(
                            policy.key_expr,
                            &input,
                        );
                        (key, Some(policy.limit), policy.on_conflict)
                    },
                );

            let exec_id = ExecutionId::new_for_shard(*shard);

            let trace_ctx = tracing::info_span!(
                "harvest.workflow.schedule",
                "otel.kind" = "producer",
                { ATTR_WORKFLOW_ID } = %item.workflow_name,
                { ATTR_EXECUTION_ID } = %exec_id,
                { ATTR_SHARD_ID } = i64::from(shard.as_i32()),
                { ATTR_QUEUE } = %queue_name,
            )
            .in_scope(|| runtime.registry.telemetry().capture_trace_context());

            let (owner, runbook_url, severity, info_sla, info_execution_timeout, info_retry_policy) =
                runtime.registry.workflows.get(&item.workflow_name).map_or(
                    (None, None, None, None, None, None),
                    |info| {
                        (
                            info.owner,
                            info.runbook_url,
                            info.severity,
                            info.sla,
                            info.execution_timeout,
                            info.retry_policy.clone(),
                        )
                    },
                );
            // Issues #2387 and #2406: an operator override wins over the declared value.
            let (info_execution_timeout, info_sla) = runtime.registry.apply_run_defaults(
                &item.workflow_name,
                info_execution_timeout,
                info_sla,
            );
            let info_chain_execution_timeout = runtime
                .registry
                .chain_execution_timeout(&item.workflow_name);
            let sla = clamp_info_default_sla(info_sla, info_execution_timeout);
            // Both start paths take this timeout. The start caps it at the
            // fleet ceiling, and clamps the SLA to the result.
            let execution_timeout =
                info_execution_timeout.and_then(autumn_harvest::time::from_std_bounded);
            let item_workflow_retry_policy = info_retry_policy;

            // Start-throttle admission (issue #607) — best-effort batches only.
            // Atomic batches are all-or-nothing synchronous inserts, which is
            // fundamentally incompatible with pacing/deferral, so throttle does
            // not apply to them. On defer, the item is reported `deferred` (not a
            // failure) and the durable pending row is admitted later by the
            // scanner. On reserve, the token is refunded below if the start
            // short-circuits (AC-a).
            let mut item_throttle_bucket: Option<String> = None;
            if !request.atomic
                && let Some((throttle_policy, resolved_throttle_key)) =
                    workflow_resolving_throttle(&runtime.registry, &item.workflow_name, &input)
            {
                // Mutual exclusion mirrors the single-start endpoint (issue #607).
                // Debounce collapses a burst into one run, and throttle paces and
                // defers every start. Combining them has no coherent semantics.
                // Reject the item explicitly. Otherwise it would reserve and then
                // waste a throttle token, and the debounce gate would reject the
                // fresh start anyway.
                if workflow_has_resolving_debounce(&runtime.registry, &item.workflow_name, &input) {
                    rejected_count += 1;
                    results.push(BatchStartItemResult {
                        index: *idx,
                        workflow_id: Some(workflow_id.clone()),
                        status: BatchStartItemStatus::Rejected,
                        execution_id: None,
                        error: Some(
                            "start throttle is mutually exclusive with debounce".to_string(),
                        ),
                    });
                    continue;
                }
                // Fail fast on an oversized input rather than persisting a
                // pending row that would fail at fire time on every scanner
                // tick (issue #607). This mirrors the single-start throttle path's
                // early cap check. Skip it when `reserve_or_defer` would resolve via
                // `Bypassed` or an idempotent attach to an already-pending row.
                // Neither inserts a fresh row, so a retry with a stale/oversized
                // body must not be rejected.
                let skip_cap_check = match autumn_harvest::throttle::skip_size_check(
                    &mut conn,
                    &item.workflow_name,
                    workflow_id,
                    None,
                )
                .await
                {
                    Ok(skip) => skip,
                    Err(e) => {
                        rejected_count += 1;
                        results.push(BatchStartItemResult {
                            index: *idx,
                            workflow_id: Some(workflow_id.clone()),
                            status: BatchStartItemStatus::Rejected,
                            execution_id: None,
                            error: Some(e.to_string()),
                        });
                        continue;
                    }
                };
                // The queue can trip after Phase 1 (issue #1794). A fresh row
                // would defer past the primitive's check, so check here too.
                // `skip_cap_check` marks an attach or a bypass, which is no
                // fresh admission.
                if !skip_cap_check
                    && let Some(decision) = api_state
                        .gate_cache()
                        .load_shedder()
                        .check(&queue_name, std::time::Instant::now())
                {
                    runtime
                        .registry
                        .telemetry()
                        .metrics
                        .record_load_shed_rejected(&decision.queue);
                    rejected_count += 1;
                    results.push(BatchStartItemResult {
                        index: *idx,
                        workflow_id: Some(workflow_id.clone()),
                        status: BatchStartItemStatus::Rejected,
                        execution_id: None,
                        error: Some(
                            HarvestError::LoadShed {
                                queue: decision.queue,
                                oldest_pending_age_secs: decision.oldest_pending_age_secs,
                                retry_after_secs: decision.retry_after_secs,
                            }
                            .to_string(),
                        ),
                    });
                    continue;
                }
                if !skip_cap_check && effective_wf_cap > 0 {
                    let observed = serde_json::to_string(&input).map_or(0u64, |s| s.len() as u64);
                    if observed > effective_wf_cap {
                        rejected_count += 1;
                        results.push(BatchStartItemResult {
                            index: *idx,
                            workflow_id: Some(workflow_id.clone()),
                            status: BatchStartItemStatus::Rejected,
                            execution_id: None,
                            error: Some(format!(
                                "workflow input ({observed} bytes) exceeds cap ({effective_wf_cap} bytes)"
                            )),
                        });
                        continue;
                    }
                }
                let start_options = autumn_harvest::debounce::DebounceStartOptions {
                    reuse_policy: None,
                    execution_timeout_secs: execution_timeout.map(|d| d.as_secs()),
                    memo: None,
                    search_attrs: item.search_attributes.clone(),
                    sla_secs: sla.map(|d| d.as_secs()),
                    context_headers: item.context_headers.clone(),
                    priority: item.priority.map(Priority::as_i32),
                    concurrency_key: concurrency_key.clone(),
                    concurrency_limit,
                    concurrency_on_conflict: Some(concurrency_on_conflict),
                    owner: owner.map(str::to_string),
                    runbook_url: runbook_url.map(str::to_string),
                    severity: severity.map(str::to_string),
                    max_execution_timeout_ceiling_secs: max_exec_timeout_ceiling
                        .map(|d| d.as_secs()),
                    // Chain-scoped lifetime cap (issue #617): workflow-type default
                    // + fleet-wide ceiling captured so a batched fire keeps the cap.
                    chain_execution_timeout_secs: info_chain_execution_timeout
                        .and_then(autumn_harvest::time::from_std_bounded)
                        .map(|d| d.as_secs()),
                    max_workflow_chain_timeout_ceiling_secs: max_chain_timeout_ceiling
                        .map(|d| d.as_secs()),
                    max_workflow_input_bytes: Some(effective_wf_cap),
                    trace_context: trace_ctx.clone(),
                    workflow_retry_policy: item_workflow_retry_policy
                        .as_ref()
                        .and_then(|p| serde_json::to_value(p).ok()),
                    max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
                    completion_callbacks: None,
                    schedule_id: None,
                    scheduled_for: None,
                    origin: None,
                    // Batch-start API item (issue #740): provenance is `batch`,
                    // attributed to the operator that issued the batch.
                    start_source: Some(autumn_harvest::StartSource::Batch.as_str().to_string()),
                    start_source_ref: None,
                    started_by: Some(actor.clone()),
                };
                match autumn_harvest::throttle::reserve_or_defer_or_shed_with_codecs(
                    &mut conn,
                    autumn_harvest::throttle::AdmitThrottleParams {
                        workflow_name: &item.workflow_name,
                        throttle_key: &resolved_throttle_key,
                        workflow_id,
                        queue_name: &queue_name,
                        input: input.clone(),
                        start_options,
                        refill_per_sec: throttle_policy.refill_per_sec,
                        burst: throttle_policy.burst,
                        schedule_to_start: throttle_policy.schedule_to_start,
                        shard_id: shard.as_i32(),
                    },
                    runtime.registry.payload_codecs(),
                )
                .await
                {
                    Ok(autumn_harvest::throttle::ThrottleAdmission::Deferred(_)) => {
                        runtime
                            .registry
                            .telemetry()
                            .metrics
                            .record_start_throttled(&item.workflow_name);
                        results.push(BatchStartItemResult {
                            index: *idx,
                            workflow_id: Some(workflow_id.clone()),
                            status: BatchStartItemStatus::Deferred,
                            execution_id: None,
                            error: None,
                        });
                        continue;
                    }
                    Ok(autumn_harvest::throttle::ThrottleAdmission::Reserved { bucket_key }) => {
                        item_throttle_bucket = Some(bucket_key);
                    }
                    Ok(autumn_harvest::throttle::ThrottleAdmission::Bypassed) => {
                        // Active execution already resolves this reuse policy as a
                        // no-op/immediate reject; no token reserved, fall through to
                        // the normal start below.
                    }
                    Err(e) => {
                        // A deferral-point shed (issue #1794) counts like any
                        // other shed item.
                        if let HarvestError::LoadShed { queue, .. } = &e {
                            runtime
                                .registry
                                .telemetry()
                                .metrics
                                .record_load_shed_rejected(queue);
                        }
                        rejected_count += 1;
                        results.push(BatchStartItemResult {
                            index: *idx,
                            workflow_id: Some(workflow_id.clone()),
                            status: BatchStartItemStatus::Rejected,
                            execution_id: None,
                            error: Some(e.to_string()),
                        });
                        continue;
                    }
                }
            }

            // Debounced item: AllowDuplicate returns an existing run unchanged
            // (idempotent retry — allowed), but a *fresh* start must go through
            // debounce admission. reject_fresh_if_debounced makes the start path
            // reject the fresh case under its lock; we map that to a per-item
            // rejection below (issue #499).
            let item_reject_fresh =
                workflow_has_resolving_debounce(&runtime.registry, &item.workflow_name, &input);
            let start_result =
                autumn_harvest::execution::start_or_load_workflow_execution_collect_with_codecs(
                    &mut conn,
                    StartWorkflowParams {
                        search_attrs: item.search_attributes.clone(),
                        trace_context: trace_ctx,
                        execution_timeout,
                        max_execution_timeout_ceiling: max_exec_timeout_ceiling,
                        // Chain-scoped lifetime cap (issue #617): workflow-type default
                        // + fleet-wide ceiling-as-default, at parity with the per-run
                        // ceiling threaded above.
                        chain_execution_timeout: info_chain_execution_timeout
                            .and_then(autumn_harvest::time::from_std_bounded),
                        max_workflow_chain_timeout_ceiling: max_chain_timeout_ceiling,
                        concurrency_key,
                        concurrency_limit,
                        concurrency_on_conflict,
                        priority: item.priority.unwrap_or_default(),
                        fairness_key: item.fairness_key.clone(),
                        max_workflow_input_bytes: effective_wf_cap,
                        owner,
                        runbook_url,
                        severity,
                        context_headers: item.context_headers.clone(),
                        sla,
                        workflow_retry_policy: item_workflow_retry_policy,
                        max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
                        // Batch-start API immediate path (issue #740): provenance is
                        // `batch`, attributed to the operator that issued the batch.
                        // Mirrors the throttle-carrier branch above.
                        start_source: autumn_harvest::StartSource::Batch,
                        started_by: Some(actor.as_str()),
                        ..StartWorkflowParams::new(
                            &item.workflow_name,
                            workflow_id,
                            exec_id,
                            input,
                            &queue_name,
                        )
                    },
                    false,
                    item_reject_fresh,
                    Some(runtime.registry.telemetry().metrics.as_ref()),
                    // issue #618 (PR #1014): gate each batch item authoritatively under
                    // the primitive's `FOR UPDATE` lock. This closes the batch TOCTOU
                    // (Phase 1's policy-blind pre-check can skip the gate for an item
                    // whose prior seals before Phase 2 starts it). The `Err(e)` arm
                    // below maps a blocked item's `Err(AdmissionBlocked)` to a per-item
                    // rejection, never a hard batch failure. The primitive counts the
                    // block once.
                    Some(autumn_harvest::admission_gate::GateMode::Check),
                    runtime.registry.payload_codecs(),
                )
                .await;

            let start_result = match start_result {
                Ok((started, deferred, checks, cancel_metrics)) => {
                    for start in deferred {
                        start.spawn();
                    }
                    for check in checks {
                        let _ = autumn_harvest::execution::check_and_report_unfinished_handlers(
                            &mut conn,
                            check.0,
                            &check.1,
                            Some(runtime.registry.telemetry().metrics.as_ref()),
                        )
                        .await;
                    }
                    let m = runtime.registry.telemetry().metrics.as_ref();
                    // Route through the single choke point. Then a synthetic liveness
                    // canary (issue #796, AC8) never leaks into
                    // harvest.workflow.terminal via a batch cancel. A latest-wins
                    // supersede (issue #811) also can never be emitted as a plain
                    // cancel with its own counter dropped.
                    autumn_harvest::execution::emit_start_cancel_metrics(m, &cancel_metrics);
                    Ok(started)
                }
                Err(e) => Err(e),
            };

            match start_result {
                Ok(started) => {
                    // `harvest.workflow.started` is emitted by the worker on first
                    // claim (attempt == 1, no scheduling events). Emitting it here
                    // too would double-count every batch-started workflow vs. those
                    // started via the single-start endpoint. Do NOT call
                    // record_workflow_started here.
                    //
                    // If AllowDuplicate returned an existing execution, report it as
                    // rejected so callers know no new execution was inserted.
                    if started.created {
                        results.push(BatchStartItemResult {
                            index: *idx,
                            workflow_id: Some(workflow_id.clone()),
                            status: BatchStartItemStatus::Started,
                            execution_id: Some(started.exec_id.to_string()),
                            error: None,
                        });
                    } else {
                        // AC-a: attached to an existing run — no admission, refund.
                        if let Some(ref bucket) = item_throttle_bucket {
                            let _ =
                                autumn_harvest::queue::refund_rate_limit_token(&mut conn, bucket)
                                    .await;
                        }
                        rejected_count += 1;
                        results.push(BatchStartItemResult {
                            index: *idx,
                            workflow_id: Some(workflow_id.clone()),
                            status: BatchStartItemStatus::Rejected,
                            execution_id: Some(started.exec_id.to_string()),
                            error: Some(format!(
                                "workflow_id '{workflow_id}' already has an existing execution"
                            )),
                        });
                        if request.atomic {
                            let () = audit_batch_start_failure(
                                &api_state,
                                &actor,
                                &source,
                                request_id.as_deref(),
                                route,
                                "atomic batch rejected: duplicate workflow_id",
                            )
                            .await;
                            results.sort_by_key(|r| r.index);
                            return (
                                StatusCode::CONFLICT,
                                Json(BatchStartRejectedResponse {
                                    message: format!(
                                        "atomic batch aborted: item {idx} has an existing \
                                         execution for workflow_id '{workflow_id}'"
                                    ),
                                    rejected: results,
                                }),
                            )
                                .into_response();
                        }
                    }
                }
                Err(e) => {
                    // The start failed — no run admitted, refund the reserved token.
                    if let Some(ref bucket) = item_throttle_bucket {
                        let _ =
                            autumn_harvest::queue::refund_rate_limit_token(&mut conn, bucket).await;
                    }
                    rejected_count += 1;
                    let err_str = e.to_string();
                    // The queue can trip between Phase 1 and this start (issue
                    // #1794). A shed keeps its 429 and `Retry-After` here too.
                    let shed_retry_after = match &e {
                        HarvestError::LoadShed {
                            retry_after_secs, ..
                        } => Some(*retry_after_secs),
                        _ => None,
                    };
                    results.push(BatchStartItemResult {
                        index: *idx,
                        workflow_id: Some(workflow_id.clone()),
                        status: BatchStartItemStatus::Rejected,
                        execution_id: None,
                        error: Some(err_str.clone()),
                    });
                    if request.atomic {
                        // Return all results so the client knows which items
                        // started before the failure (broken-atomicity visibility).
                        let () = audit_batch_start_failure(
                            &api_state,
                            &actor,
                            &source,
                            request_id.as_deref(),
                            route,
                            if shed_retry_after.is_some() {
                                "atomic batch rejected: item shed"
                            } else {
                                "atomic batch rejected: start failure"
                            },
                        )
                        .await;
                        results.sort_by_key(|r| r.index);
                        let status = if shed_retry_after.is_some() {
                            StatusCode::TOO_MANY_REQUESTS
                        } else {
                            StatusCode::CONFLICT
                        };
                        let mut response = (
                            status,
                            Json(BatchStartRejectedResponse {
                                message: format!(
                                    "atomic batch aborted: item {idx} failed: {err_str}"
                                ),
                                rejected: results,
                            }),
                        )
                            .into_response();
                        if let Some(secs) = shed_retry_after {
                            response.headers_mut().insert(
                                axum::http::header::RETRY_AFTER,
                                axum::http::HeaderValue::from(secs),
                            );
                        }
                        return response;
                    }
                }
            }
        }
    }

    // Record dynamic attributes now that we have the final counts.
    batch_span.record("batch.shards_touched", shard_groups.len());
    batch_span.record("batch.rejected_count", rejected_count);

    // ── Audit the overall batch start ────────────────────────────────────────
    let started_count = results
        .iter()
        .filter(|r| r.status == BatchStartItemStatus::Started)
        .count();
    let audit_status = if rejected_count == 0 {
        STATUS_SUCCEEDED
    } else {
        STATUS_FAILED
    };
    let error_summary = if rejected_count > 0 {
        Some(
            format!("{rejected_count} of {} items rejected", request.items.len())
                .as_str()
                .to_owned(),
        )
    } else {
        None
    };
    if let Ok(pool) = api_state.storage_pool()
        && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
    {
        let error_summary_str = error_summary.as_deref();
        let ar = NewAuditRecord {
            actor: &actor,
            operation: OP_BATCH_START,
            target_type: TARGET_BATCH,
            target_id: None,
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key: None,
            status: audit_status,
            error_summary: error_summary_str,
            shard_id: None,
            source: &source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
    }

    tracing::debug!(
        started = started_count,
        rejected = rejected_count,
        atomic = request.atomic,
        "batch_start complete"
    );

    // Sort results by index for deterministic output.
    results.sort_by_key(|r| r.index);
    (StatusCode::OK, Json(BatchStartResponse { results })).into_response()
}
