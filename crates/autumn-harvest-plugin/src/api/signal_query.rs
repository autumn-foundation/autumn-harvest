//! Signal and query routes, and the handler list route.

use super::audit_list::audit_context;
use super::db_access::{PoolConn, acquire_conn, db_conn_for_execution_with_shard};
use super::decode::undecodable_stored_payload;
use super::errors::map_error;
use super::parsing::{check_signal_payload_cap, parse_execution_id};
use super::reserved_names::{AnswerRouteForm, RefusalAudit, refuse_reserved_signal};
use super::start_support::reject_reserved_idempotency_key;
use super::state::HarvestApiState;
use super::workflow_bodies::{SignalAck, SignalQuery, routed_execution_id};
use super::workflow_detail::is_terminal_state;
use super::workflow_list::schema_validation_response;
use autumn_harvest::audit::{
    self, HEADER_IDEMPOTENCY_KEY, OP_WORKFLOW_SIGNAL, STATUS_FAILED, STATUS_SUCCEEDED,
    TARGET_WORKFLOW,
};
use autumn_harvest::context::WorkflowContext;
use autumn_harvest::error::HarvestError;
use autumn_harvest::executor::{
    QueryReplayOutcome, TerminalQueryDecision, classify_terminal_query, drive_query_replay_async,
    history_reached_terminal_seal,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::{erase, signal, store};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::body::Bytes;
use axum::extract::{Path, Query};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::{Duration, Instant};

/// The route template of the generic signal route.
const SIGNAL_ROUTE: &str = "POST /workflows/{id}/signal/{signal_name}";

/// The caller key of a signal request, as the request carries it.
///
/// A present `Idempotency-Key` header wins outright. An empty or non-UTF-8
/// header value is an error, never a silent fall back to at-least-once. The
/// `?idempotency_key=` query parameter counts only when the header is
/// absent, and an empty parameter counts as omitted. No key at all gives
/// at-least-once delivery.
pub(super) fn signal_request_key(
    headers: &axum::http::HeaderMap,
    query_key: Option<String>,
) -> Result<Option<String>, AutumnError> {
    let Some(raw) = headers.get(HEADER_IDEMPOTENCY_KEY) else {
        return Ok(query_key.filter(|s| !s.is_empty()));
    };
    let Ok(key) = raw.to_str() else {
        return Err(AutumnError::bad_request_msg(
            "Idempotency-Key header is not valid UTF-8",
        ));
    };
    if key.is_empty() {
        return Err(AutumnError::bad_request_msg(
            "Idempotency-Key header is empty",
        ));
    }
    Ok(Some(key.to_string()))
}

/// `POST /workflows/{id}/signal/{signal_name}`: the generic signal route.
///
/// It refuses a reserved signal name first, before any key check, replay
/// probe, id lookup or delivery (issue #2972). Only an answer route
/// delivers a reserved name, through `deliver_signal`. This handler has
/// no flag that skips the check.
pub async fn signal_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, signal_name)): Path<(String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let key = signal_request_key(&headers, query.idempotency_key);

    // The name is the decoded path segment, so a percent-encoded reserved
    // name is refused too. The check runs before the key is validated, so a
    // forge never learns more than the refusal.
    let refusal = RefusalAudit {
        request_id: request_id.as_deref(),
        idempotency_key: key.as_ref().ok().and_then(Option::as_deref),
        ..RefusalAudit::workflow(&actor, OP_WORKFLOW_SIGNAL, Some(&id), SIGNAL_ROUTE, &source)
    };
    if let Some(response) = refuse_reserved_signal(
        &api_state,
        &signal_name,
        AnswerRouteForm::Execution,
        &refusal,
    )
    .await
    {
        return response;
    }

    let idempotency_key = match key {
        Ok(key) => key,
        Err(e) => return e.into_response(),
    };

    // A connector's `SignalsWithStart` binding derives its key into this same `(workflow_exec_id,
    // idempotency_key)` scope on `harvest_signals`. So a caller must not be able to claim one. An
    // answer route stores its keys in this scope too, under `agent_answer:`.
    if let Some(key) = idempotency_key.as_deref()
        && let Some(resp) = reject_reserved_idempotency_key(key)
    {
        return resp;
    }

    // Apply the promise settlement rules before the keyed dedupe probe in `deliver_signal`. A
    // mismatched key can match an unrelated row. The probe then reports success, and the promise
    // stays unsettled.
    let idempotency_key = match autumn_harvest::durable_promise::settlement_idempotency_key(
        &signal_name,
        &payload,
        idempotency_key.as_deref(),
    ) {
        Ok(key) => key.map(str::to_owned),
        Err(e) => return map_error(e).into_response(),
    };

    deliver_signal(
        &api_state,
        SignalDelivery {
            id: &id,
            signal_name: &signal_name,
            payload,
            idempotency_key: idempotency_key.as_deref(),
            audit: DeliveryAudit {
                actor: &actor,
                source: &source,
                request_id: request_id.as_deref(),
                operation: OP_WORKFLOW_SIGNAL,
                route: SIGNAL_ROUTE,
                idempotency_key: idempotency_key.as_deref(),
            },
        },
    )
    .await
}

/// The audit fields of one signal delivery.
#[derive(Debug, Clone, Copy)]
pub(super) struct DeliveryAudit<'a> {
    /// The caller.
    pub(super) actor: &'a str,
    /// The source of the request, such as `api` or `cli`.
    pub(super) source: &'a str,
    /// The request id, if any.
    pub(super) request_id: Option<&'a str>,
    /// The operation of each audit row, such as `workflow.signal`.
    pub(super) operation: &'a str,
    /// The route template of each audit row.
    pub(super) route: &'a str,
    /// The key of each audit row.
    ///
    /// The generic route records the stored key. An answer route records
    /// the caller key, so a search by the key of a relay finds each row.
    pub(super) idempotency_key: Option<&'a str>,
}

/// One signal that an ingress has checked and now delivers.
#[derive(Debug)]
pub(super) struct SignalDelivery<'a> {
    /// The execution id as the caller sent it. A malformed id gets `400`.
    pub(super) id: &'a str,
    /// The decoded signal name.
    pub(super) signal_name: &'a str,
    /// The payload. The caller has decoded it, if its route has a type.
    pub(super) payload: Value,
    /// The key to store, after each rule of the ingress applied.
    ///
    /// The delivery does not check the key again. An answer route passes a
    /// key under `agent_answer:` here, which the generic route refuses.
    pub(super) idempotency_key: Option<&'a str>,
    /// The audit fields of each row that the delivery writes.
    pub(super) audit: DeliveryAudit<'a>,
}

/// Deliver one signal to the live attempt of a run.
///
/// It holds the delivery path of the generic signal route. That path is
/// live-attempt routing, the keyed replay probe, the schema gate and the
/// payload cap. Then come the delivery and its audit rows. It runs no name
/// or key check. So only a
/// route that has checked both may call it: the generic route, and the
/// answer routes of issue #2972.
///
/// A delivery answers `202` with a [`SignalAck`]. A keyed retry of a stored
/// key answers `202` with `signal_delivered: false`.
#[allow(clippy::too_many_lines)]
pub(super) async fn deliver_signal(
    api_state: &HarvestApiState,
    delivery: SignalDelivery<'_>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let delivery_audit = delivery.audit;
    let SignalDelivery {
        id,
        signal_name,
        payload,
        idempotency_key,
        audit:
            DeliveryAudit {
                actor,
                source,
                request_id,
                operation,
                route,
                idempotency_key: audit_key,
            },
    } = delivery;
    // Each exit that stops before the send writes one failed row. An answer
    // route promises one row per request (issue #2972).
    let failed = |target_id: &str, error: String| FailedDelivery {
        audit: delivery_audit,
        idempotency_key: audit_key,
        target_id: target_id.to_owned(),
        error,
    };

    let exec_id = match parse_execution_id(id) {
        Ok(eid) => eid,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor,
                    operation,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(id),
                    route_or_command: route,
                    request_id,
                    idempotency_key: audit_key,
                    status: STATUS_FAILED,
                    error_summary: Some("malformed execution id"),
                    shard_id: None,
                    source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return e.into_response();
        }
    };
    let exec_id_str = exec_id.to_string();
    let (mut conn, shard) = match db_conn_for_execution_with_shard(api_state, exec_id).await {
        Ok(c) => c,
        Err(e) => {
            failed(&exec_id_str, e.to_string())
                .write(api_state, None)
                .await;
            return e.into_response();
        }
    };

    // A signal names the LOGICAL run, so it is routed to the live attempt of the workflow-level
    // retry chain. Unrouted, a signal sent after attempt 1 sealed `FAILED` would reach the sealed
    // predecessor and be lost while the retry ran on. Without a retry policy this resolves to
    // `exec_id` and is a no-op.
    //
    // A retry successor can itself have been rebalanced off `shard` after being minted. Residence
    // is re-resolved at this hop too, rather than trusting `conn` to already own the whole chain.
    let pool = match api_state.storage_pool() {
        Ok(pool) => pool,
        Err(e) => {
            failed(&exec_id_str, e.to_string())
                .write(api_state, Some(&mut conn))
                .await;
            return map_error(e).into_response();
        }
    };
    let (execution, target_shard) = match autumn_harvest::execution::resolve_live_attempt(
        &mut conn,
        pool.sharded_pool(),
        shard,
        exec_id,
    )
    .await
    {
        Ok(resolved) => resolved,
        Err(e) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor,
                operation,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id,
                idempotency_key: audit_key,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return map_error(e).into_response();
        }
    };

    // The routed live attempt — the execution the signal will actually be
    // queued for. Equal to `exec_id` unless the retry chain has advanced.
    let target = ExecutionId::from_uuid(execution.id);

    // Committed keyed-replay short-circuit. A keyed retry whose `(exec_id, idempotency_key)` row
    // already landed returns the dedup no-op (202, `signal_delivered: false`). It returns before
    // the schema gate and the payload cap below. Either may have changed since the original
    // delivery. A 400 for an accepted signal would break the exactly-once contract, also for a
    // retry after the run went terminal. A known duplicate needs neither the runtime nor
    // validation. So this also works in the startup window before `install(runtime)`. The
    // authoritative dedup stays in the insert-time `ON CONFLICT` of `send_signal_idempotent`. This
    // read-only probe is a fast path for committed rows. A concurrent first-delivery race, where
    // neither request sees a row, still goes to validation and the `ON CONFLICT` insert. With no
    // key, a delivery is fully validated before enqueue.
    if let Some(key) = idempotency_key {
        // `target` can live on a different shard than `conn`. `conn` is still resolved for the
        // ORIGINAL `exec_id`, and the retry chain can hop shards mid-walk. Bind to `target`'s own
        // shard before probing it, rather than reading whatever row happens to be on `conn`'s
        // database.
        let exists = {
            let mut bound = match autumn_harvest::shard_rebalance::bind_to_shard(
                &mut conn,
                pool.sharded_pool(),
                shard,
                target_shard,
            )
            .await
            {
                Ok(b) => b,
                Err(e) => {
                    failed(&exec_id_str, e.to_string())
                        .write(api_state, Some(&mut conn))
                        .await;
                    return map_error(e).into_response();
                }
            };
            signal::signal_idempotency_key_exists(bound.as_mut(), target, key).await
        };
        match exists {
            Ok(true) => {
                // Same success audit + response the normal on-conflict path writes when
                // `send_signal_idempotent` returns `Ok(false)`. Audit the routed attempt the key
                // landed on.
                let target_id_str = target.to_string();
                let ar = NewAuditRecord {
                    actor,
                    operation,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(target_id_str.as_str()),
                    route_or_command: route,
                    request_id,
                    idempotency_key: audit_key,
                    status: STATUS_SUCCEEDED,
                    error_summary: None,
                    shard_id: None,
                    source,
                };
                if let Err(e) = audit::insert_audit(&mut conn, &ar).await {
                    return map_error(e).into_response();
                }
                return (
                    axum::http::StatusCode::ACCEPTED,
                    Json(SignalAck {
                        ok: true,
                        signal_delivered: false,
                        routed_execution_id: routed_execution_id(exec_id, target),
                    }),
                )
                    .into_response();
            }
            Ok(false) => {}
            Err(e) => {
                let err_str = e.to_string();
                let ar = NewAuditRecord {
                    actor,
                    operation,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(exec_id_str.as_str()),
                    route_or_command: route,
                    request_id,
                    idempotency_key: audit_key,
                    status: STATUS_FAILED,
                    error_summary: Some(err_str.as_str()),
                    shard_id: None,
                    source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                return map_error(e).into_response();
            }
        }
    }

    // Fail closed if the runtime is not installed yet, rather than silently skipping the schema/cap
    // checks below. `install_storage_pool` runs before `install(runtime)` during plugin startup,
    // with a real `.await` between them (the admission-gate load). So a request can arrive with a
    // working storage pool while `runtime()` still errors. In that window, a payload could reach a
    // durable signal row unvalidated and uncapped. `admit_update` and `update_with_start_workflow`
    // have the same rule.
    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => {
            failed(&exec_id_str, e.to_string())
                .write(api_state, Some(&mut conn))
                .await;
            return map_error(e).into_response();
        }
    };

    // Structural schema validation of the signal payload against the signal handler's published
    // `arg_schema` (if any). Resolved by (execution.workflow_name, signal_name) and run before
    // enqueue so a malformed payload is rejected at the edge with a field-level 400. A signal with
    // no published schema validates Ok.
    //
    // Enforce signal payload cap before inserting the signal row.
    if let Some(handler) = runtime
        .registry
        .signal_handlers
        .iter()
        .find(|h| h.workflow == execution.workflow_name && h.name == signal_name)
        && let Err(violations) = handler.validate_arg(&payload)
    {
        const SCHEMA_FAILED: &str = "signal payload validation failed";
        failed(&exec_id_str, SCHEMA_FAILED.to_owned())
            .write(api_state, Some(&mut conn))
            .await;
        return schema_validation_response(SCHEMA_FAILED, violations);
    }
    if let Err(e) = check_signal_payload_cap(&payload, runtime.registry.max_signal_payload_bytes) {
        failed(&exec_id_str, e.to_string())
            .write(api_state, Some(&mut conn))
            .await;
        return e.into_response();
    }

    // Signal payload is intentionally not stored in the audit record (no PII). The schema check
    // validated against `target`, so the delivery takes it directly. A second chain walk costs one
    // row load per hop on the busiest mutating route. A re-drive inside still re-resolves from
    // `exec_id`.
    //
    // Bound to `target_shard`, not `conn` directly. Same reason as the idempotency-key probe above:
    // `target` can have moved off `conn`'s own shard.
    let signal_result = {
        let mut bound = match autumn_harvest::shard_rebalance::bind_to_shard(
            &mut conn,
            pool.sharded_pool(),
            shard,
            target_shard,
        )
        .await
        {
            Ok(b) => b,
            Err(e) => {
                failed(&exec_id_str, e.to_string())
                    .write(api_state, Some(&mut conn))
                    .await;
                return map_error(e).into_response();
            }
        };
        signal::send_signal_from_resolved_with_codecs(
            bound.as_mut(),
            exec_id,
            target,
            signal_name,
            payload,
            idempotency_key,
            &api_state.payload_codecs(),
        )
        .await
    };

    let (signal_delivered, delivered_to) = match signal_result {
        Ok(delivery) => (delivery.delivered, delivery.target),
        Err(e) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor,
                operation,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id,
                idempotency_key: audit_key,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return map_error(e).into_response();
        }
    };
    // Audit the routed attempt the signal was queued for.
    let delivered_to_str = delivered_to.to_string();
    let ar = NewAuditRecord {
        actor,
        operation,
        target_type: TARGET_WORKFLOW,
        target_id: Some(delivered_to_str.as_str()),
        route_or_command: route,
        request_id,
        idempotency_key: audit_key,
        status: STATUS_SUCCEEDED,
        error_summary: None,
        shard_id: None,
        source,
    };
    if let Err(e) = audit::insert_audit(&mut conn, &ar).await {
        return map_error(e).into_response();
    }
    (
        axum::http::StatusCode::ACCEPTED,
        Json(SignalAck {
            ok: true,
            signal_delivered,
            routed_execution_id: routed_execution_id(exec_id, delivered_to),
        }),
    )
        .into_response()
}

/// The failed audit row of a delivery that stopped before the send.
struct FailedDelivery<'a> {
    /// The audit fields of the delivery.
    audit: DeliveryAudit<'a>,
    /// The key that the audit row records, if any.
    idempotency_key: Option<&'a str>,
    /// The execution id as the delivery resolved it.
    target_id: String,
    /// The error summary of the row.
    error: String,
}

impl FailedDelivery<'_> {
    /// Write the row on `conn`, else on a connection to the default shard.
    ///
    /// A write error is dropped. The caller already returns the delivery
    /// error, and an audit failure must not replace it.
    async fn write(self, api_state: &HarvestApiState, conn: Option<&mut PoolConn>) {
        let ar = NewAuditRecord {
            actor: self.audit.actor,
            operation: self.audit.operation,
            target_type: TARGET_WORKFLOW,
            target_id: Some(self.target_id.as_str()),
            route_or_command: self.audit.route,
            request_id: self.audit.request_id,
            idempotency_key: self.idempotency_key,
            status: STATUS_FAILED,
            error_summary: Some(self.error.as_str()),
            shard_id: None,
            source: self.audit.source,
        };
        if let Some(conn) = conn {
            let _ = audit::insert_audit(conn, &ar).await;
            return;
        }
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
    }
}

/// The replay context of the run `execution`, with each value that its row
/// holds and its history does not.
///
/// The query replay and the awaitables report both build it, so both replay
/// the run as the worker ran it. The values are these:
///
/// - The `execution_timeout` and the `deadline_at`. A workflow with an
///   execution timeout records a deadline probe on each call of
///   `should_continue_as_new()`. Without the budget, `ctx.deadline()` is
///   `None`, the probe stays unconsumed, and the next replayed command
///   diverges.
/// - The parent id, the start source, the type name and the business
///   `workflow_id`, which `ctx.info()` reports.
/// - The context headers. A workflow that branches on a header takes the
///   branch of the run only with them.
pub(super) fn row_replay_context(
    runtime: &super::HarvestApiRuntime,
    exec_id: ExecutionId,
    events: Vec<autumn_harvest::WorkflowEvent>,
    execution: &autumn_harvest::models::WorkflowExecution,
    context_headers: std::collections::HashMap<String, String>,
) -> WorkflowContext {
    WorkflowContext::for_replay_with_state_and_history_policy(
        exec_id,
        events,
        runtime.registry.shared_state(),
        runtime.registry.history_policy(),
    )
    .with_execution_timeout(execution.execution_timeout)
    .with_deadline(execution.deadline_at)
    .with_parent_execution_id(execution.parent_id.map(ExecutionId::from_uuid))
    .with_start_provenance(autumn_harvest::types::StartProvenance::from_row(
        execution.start_source.as_deref(),
        execution.continued_from_exec_id,
    ))
    .with_workflow_name(execution.workflow_name.clone())
    .with_workflow_id(execution.workflow_id.clone())
    .with_context_headers(context_headers)
}

/// Hydrate a workflow context by replaying its history into the workflow
/// handler long enough for it to register its query handlers.
// One linear context setup. A split would only move the lines.
#[allow(clippy::too_many_lines)]
async fn hydrate_ctx_for_query(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
    query_label: &str,
) -> Result<WorkflowContext, AutumnError> {
    match hydrate_or_project(api_state, exec_id, query_label, false).await? {
        QueryTarget::Replay(ctx) => Ok(*ctx),
        QueryTarget::Projected(..) => Err(map_error(HarvestError::Config(
            "a query hydrate with no projection read returned a projection".to_string(),
        ))),
    }
}

/// How a query is served.
enum QueryTarget {
    /// The entity state projection answered, in the given read time. No replay ran.
    Projected(Value, Duration),
    /// The replayed context of the run. Boxed, because a context is large.
    Replay(Box<WorkflowContext>),
}

/// Answer `query_name` from the entity state projection when `project` is set and the projection
/// row of the run can answer it. Otherwise hydrate the run for a replayed query.
///
/// The projection read comes after the live-attempt walk and the erasure
/// check, so it answers for the same run as a replay would.
// The body holds the query hydrate and the projection read. Splitting it would move the resolved
// connection across helpers.
#[allow(clippy::too_many_lines)]
async fn hydrate_or_project(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
    query_label: &str,
    project: bool,
) -> Result<QueryTarget, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let pool = api_state.storage_pool().map_err(map_error)?;
    let (mut conn, shard) = db_conn_for_execution_with_shard(api_state, exec_id).await?;
    // A query addresses the LOGICAL run, so follow the workflow-level retry chain to the live
    // attempt.
    //
    // A retry successor is minted on the predecessor's shard. Nothing stops it from being
    // rebalanced away afterwards. `resolve_live_attempt` re-resolves residence at each hop, rather
    // than trusting `conn` to already own the whole chain.
    let (execution, target_shard) = autumn_harvest::execution::resolve_live_attempt(
        &mut conn,
        pool.sharded_pool(),
        shard,
        exec_id,
    )
    .await
    .map_err(map_error)?;
    let target = ExecutionId::from_uuid(execution.id);
    // Bind to `target`'s own shard. A retry successor found mid-walk can itself have moved off
    // `shard`. `conn` does not move there on its own.
    let mut bound = autumn_harvest::shard_rebalance::bind_to_shard(
        &mut conn,
        pool.sharded_pool(),
        shard,
        target_shard,
    )
    .await
    .map_err(map_error)?;

    // A terminal execution is queryable for post-mortem inspection. Replay drives the workflow
    // function, and the query reads its reconstructed state. A run that returned gives its final
    // state. A run the engine sealed while parked mid-command gives its partial state at the
    // terminal point (TIMED_OUT / CONTINUED_AS_NEW / mid-await CANCELLED/FAILED). See the
    // classify_terminal_query call below. For a running or suspended execution, the drive stops at
    // the first genuine suspension and the query reads the current partial state.
    let terminal = is_terminal_state(&execution.state);

    // A PII-erased terminal execution replays structurally but over `{"_harvest_erased": true}`
    // payloads, which would compute a misleading answer. `erase_workflow_payloads` always
    // tombstones the row's own `input` column. So this O(1) check is authoritative and avoids a
    // history scan on every terminal query. It takes precedence over the terminal-seal check below.
    if terminal && erase::execution_input_is_erased(&execution.input) {
        return Err(map_error(HarvestError::HistoryUnavailable {
            exec_id: target,
            reason: "payloads erased".to_string(),
        }));
    }

    // An entity query on a running run reads the projection row of this run. It replays nothing. A
    // terminal run keeps the replay path and its checks.
    if project && !terminal {
        let read_start = Instant::now();
        if let Some(answer) = autumn_harvest::entity_state::answer_query(
            bound.as_mut(),
            &api_state.payload_codecs(),
            target,
            query_label,
        )
        .await
        .map_err(map_error)?
        {
            return Ok(QueryTarget::Projected(answer, read_start.elapsed()));
        }
    }

    let workflow = runtime
        .registry
        .workflows
        .get(&execution.workflow_name)
        .ok_or_else(|| {
            AutumnError::not_found_msg(format!(
                "workflow handler '{}' is not registered",
                execution.workflow_name
            ))
        })?;
    let history =
        store::load_history_with_codecs(bound.as_mut(), target, &api_state.payload_codecs())
            .await
            .map_err(map_error)?;

    // Drop the DB connection before driving user code. This prevents holding a pool slot during
    // replay, which would starve other management and worker DB operations for the entire replay
    // duration.
    //
    // `drop(bound)` alone is not enough. `ResidentConn::Held` is the overwhelmingly common case,
    // per `bind_to_shard`'s own doc comment. It holds only a `&mut` borrow of `conn`, so dropping
    // it ends the borrow without releasing `conn`'s own pool checkout. Even the `Fresh` sibling
    // variant leaves `conn` itself untouched: it owns a SEPARATE checkout on the target shard. So
    // `conn`'s original checkout stays held regardless of which variant this resolved to. Ending
    // `bound`'s borrow first, then dropping `conn` explicitly, releases both pool slots before the
    // replay below runs.
    drop(bound);
    drop(conn);

    // Whether the recorded history reached a terminal seal. A run the engine seals while its
    // function is parked mid-command (TIMED_OUT, CONTINUED_AS_NEW, mid-await CANCELLED/FAILED)
    // replays to a suspension, not Poll::Ready. But its history does carry the terminal lifecycle
    // event. So this tells a sealed run (serve the partial state) from a truncated one (pruned or
    // released, 410). It runs before the history moves into the context below.
    let sealed = terminal && history_reached_terminal_seal(&history.events);

    // The replay reads the run headers. A header-branching workflow takes the
    // branch of the run only with them.
    let context_headers = api_state
        .payload_codecs()
        .decode_headers_opt(execution.context_headers.as_ref())
        .map_err(|_| map_error(undecodable_stored_payload()))?;
    let ctx = row_replay_context(
        &runtime,
        target,
        history.events,
        &execution,
        context_headers,
    );

    // Seed declarative query handlers (registered via `.queries(queries![...])`)
    // before replaying, so execute_query_with_args can find them.
    let wf_name = execution.workflow_name.as_str();
    for h in runtime
        .registry
        .query_handlers
        .iter()
        .filter(|h| h.workflow == wf_name)
    {
        ctx.register_declarative_query_handler(h);
    }

    // Drive the workflow future in replay, bounded by `query_timeout`. The shared driver stops at
    // either `Poll::Ready` (full history drained), a genuine workflow-command suspension, or the
    // deadline. Recorded events resolve through pre-sent oneshot channels, so the history replays
    // synchronously. This is read-only and writes nothing. The replayed handler gets the plaintext
    // input.
    let input = api_state
        .payload_codecs()
        .decode_column(&execution.input)
        .map_err(|_| map_error(undecodable_stored_payload()))?;
    let outcome =
        drive_query_replay_async(&ctx, workflow.handler, input, api_state.query_timeout()).await;

    if terminal {
        // Drift guard. The handler can settle to a servable state while recorded non-lifecycle
        // history stays unmatched. Then the workflow code changed since the run, and the state is
        // misleading. `has_non_lifecycle_unconsumed` excludes trailing terminal-lifecycle events.
        // So a faithful replay of a completed or sealed run still reports false and serves.
        // Computed after the drive moves the cursor.
        let has_unconsumed_history = ctx.history_has_unconsumed_events();
        match classify_terminal_query(outcome, sealed, has_unconsumed_history) {
            // A full drive to Poll::Ready, or a run sealed while parked
            // mid-command. All recorded non-lifecycle history is consumed.
            // Serve the reconstructed state at the recorded terminal point.
            TerminalQueryDecision::Serve => Ok(QueryTarget::Replay(Box::new(ctx))),
            TerminalQueryDecision::TimedOut => Err(map_error(HarvestError::QueryTimedOut {
                query_name: query_label.to_string(),
                timeout_ms: u64::try_from(api_state.query_timeout().as_millis())
                    .unwrap_or(u64::MAX),
            })),
            // The history has no terminal seal (pruned by retention or released
            // on reset). Or a drifted handler stopped short of recorded
            // non-lifecycle history. Never serve a misleading answer; return 410.
            TerminalQueryDecision::HistoryUnavailable => {
                Err(map_error(HarvestError::HistoryUnavailable {
                    exec_id: target,
                    reason: "pruned by retention, released, or replay diverged from \
                             recorded history (workflow code changed)"
                        .to_string(),
                }))
            }
        }
    } else {
        // Running or suspended: serve the state the drive reconstructed. The drive stops at the
        // first suspension or the deadline.
        //
        // The shared driver catches a workflow-handler panic in any state, such as a code-changed
        // in-flight run. The reconstructed context is then untrustworthy. So return
        // `QueryHandlerPanicked` (503), not torn state with a 200. The terminal path does the same
        // through `classify_terminal_query`.
        if matches!(outcome, QueryReplayOutcome::Panicked) {
            return Err(map_error(HarvestError::QueryHandlerPanicked(format!(
                "workflow handler panicked during query replay for execution {target}"
            ))));
        }
        Ok(QueryTarget::Replay(Box::new(ctx)))
    }
}

/// `GET /workflows/{id}/query/{query_name}` — query with no args (backward compat).
pub(super) async fn query_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, query_name)): Path<(String, String)>,
) -> Result<Json<Value>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let ctx = match hydrate_or_project(&api_state, exec_id, &query_name, true).await? {
        QueryTarget::Projected(answer, read) => {
            record_projected_query(&api_state, &query_name, read);
            return Ok(Json(answer));
        }
        QueryTarget::Replay(ctx) => ctx,
    };
    let start = Instant::now(); // measure handler invocation latency, not hydration cost

    let harvest_result = ctx.execute_query(&query_name);
    // Skip metric for not-found: query_name is user-supplied and recording it
    // creates unbounded cardinality; registered names are low-cardinality.
    if !matches!(&harvest_result, Err(HarvestError::QueryHandlerNotFound(_)))
        && let Ok(runtime) = api_state.runtime()
    {
        runtime.registry.telemetry().metrics.record_query_completed(
            &query_name,
            start.elapsed().as_secs_f64(),
            harvest_result.is_ok(),
        );
    }
    harvest_result.map_err(map_error).map(Json)
}

/// Record a query that the entity state projection answered.
///
/// `read` is the time of the projection read, which takes the place of the
/// handler time of a replayed query. The projection answers only the fixed
/// entity query names, so the metric label stays bounded.
fn record_projected_query(api_state: &HarvestApiState, query_name: &str, read: Duration) {
    if let Ok(runtime) = api_state.runtime() {
        runtime.registry.telemetry().metrics.record_query_completed(
            query_name,
            read.as_secs_f64(),
            true,
        );
    }
}

/// Request body for `POST /workflows/{id}/query/{query_name}`.
#[derive(Debug, Deserialize)]
struct QueryWorkflowRequest {
    #[serde(default)]
    args: Value,
}

/// Response body for `POST /workflows/{id}/query/{query_name}`.
#[derive(Debug, Serialize)]
pub(super) struct QueryWorkflowResponse {
    pub(super) result: Value,
}

/// `POST /workflows/{id}/query/{query_name}` — query with typed args.
///
/// The request body is optional. Clients may omit the body entirely or send
/// `Content-Type: application/json` with an empty body; both default `args`
/// to `null`. A non-empty body must be `{"args": <value>}`.
pub(super) async fn query_workflow_post(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, query_name)): Path<(String, String)>,
    body: Bytes,
) -> Result<Json<QueryWorkflowResponse>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let target = hydrate_or_project(&api_state, exec_id, &query_name, true).await?;
    let start = Instant::now(); // measure handler invocation latency, not hydration cost
    let args: Value = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice::<QueryWorkflowRequest>(&body)
            .map(|r| r.args)
            .map_err(|e| AutumnError::bad_request_msg(format!("invalid JSON body: {e}")))?
    };
    let ctx = match target {
        // The entity queries take no args, so a projected answer ignores them.
        QueryTarget::Projected(result, read) => {
            record_projected_query(&api_state, &query_name, read);
            return Ok(Json(QueryWorkflowResponse { result }));
        }
        QueryTarget::Replay(ctx) => ctx,
    };

    let harvest_result = ctx.execute_query_with_args(&query_name, args);
    // Skip metric for not-found: user-supplied names create unbounded cardinality.
    if !matches!(&harvest_result, Err(HarvestError::QueryHandlerNotFound(_)))
        && let Ok(runtime) = api_state.runtime()
    {
        runtime.registry.telemetry().metrics.record_query_completed(
            &query_name,
            start.elapsed().as_secs_f64(),
            harvest_result.is_ok(),
        );
    }
    harvest_result
        .map_err(map_error)
        .map(|result| Json(QueryWorkflowResponse { result }))
}

/// `GET /workflows/{id}/queries` — list registered query handler names.
///
/// Returns the names the workflow has registered via `register_query` /
/// `register_query_handler`, which the Vantage UI uses to populate the
/// *"Run query"* control.
pub(super) async fn list_workflow_queries(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<String>>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let ctx = hydrate_ctx_for_query(&api_state, exec_id, "history replay").await?;
    let mut names = ctx.list_query_names();
    names.sort(); // deterministic order for UI
    Ok(Json(names))
}

/// Response body for `GET /workflows/types/{workflow_name}/handlers`.
#[derive(Serialize)]
pub struct WorkflowTypeHandlers {
    workflow: String,
    queries: Vec<HandlerSummary>,
    updates: Vec<UpdateHandlerSummary>,
}

#[derive(Serialize)]
struct HandlerSummary {
    name: &'static str,
    input_type_hint: &'static str,
    output_type_hint: &'static str,
}

#[derive(Serialize)]
struct UpdateHandlerSummary {
    name: &'static str,
    input_type_hint: &'static str,
    output_type_hint: &'static str,
    has_validator: bool,
}

pub(super) async fn list_workflow_type_handlers(
    Extension(api_state): Extension<HarvestApiState>,
    Path(workflow_name): Path<String>,
) -> Result<Json<WorkflowTypeHandlers>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    Ok(Json(workflow_type_handlers(
        workflow_name,
        &runtime.registry.query_handlers,
        &runtime.registry.update_handlers,
    )))
}

/// The declared query and update handlers of `workflow_name`. An unknown
/// type lists none. Both backends answer the handlers route with it.
pub fn workflow_type_handlers(
    workflow_name: String,
    queries: &[autumn_harvest::QueryHandlerInfo],
    updates: &[autumn_harvest::UpdateHandlerInfo],
) -> WorkflowTypeHandlers {
    let queries = queries
        .iter()
        .filter(|h| h.workflow == workflow_name)
        .map(|h| HandlerSummary {
            name: h.name,
            input_type_hint: h.input_type_hint,
            output_type_hint: h.output_type_hint,
        })
        .collect();

    let updates = updates
        .iter()
        .filter(|h| h.workflow == workflow_name)
        .map(|h| UpdateHandlerSummary {
            name: h.name,
            input_type_hint: h.input_type_hint,
            output_type_hint: h.output_type_hint,
            has_validator: h.has_validator,
        })
        .collect();

    WorkflowTypeHandlers {
        workflow: workflow_name,
        queries,
        updates,
    }
}
