//! The batch routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes, body and audit row:
//!
//! - `POST /workflows/batch_reset`: reset a cohort of runs.
//! - `POST /workflows/batch_start`: start many runs in one call.
//! - `GET` and `POST /batch-operations`, and `GET /batch-operations/{id}`:
//!   cancel, terminate or signal each run that a filter matches.
//!
//! The writes need harvest admin, as on Postgres. The reads do not.
//!
//! Outside slot mode a batch runs on the file of its request. So a batch
//! answer is always `complete`, and a preview names the shard of that file
//! only. In slot mode a batch reaches each slot file and the control file,
//! as a Postgres batch reaches each shard:
//!
//! - A batch reset resets the cohort of each file. The cohort cap counts
//!   the runs of every file. A file that fails is an unavailable shard, and
//!   the answer is `partial`.
//! - A batch job goes to each file under one id. The driver of each file
//!   runs it on the runs of that file. A read of the job merges the rows of
//!   that id.
//! - A dry run counts and samples each file.
//!
//! The driver runs a batch job one bounded chunk per pass, so a large job
//! cannot hold the single writer.

// An audit route label such as `POST /batch-operations` sits next to path
// labels with axum parameters, not format arguments.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::audit::{
    OP_BATCH_RESET, OP_BATCH_START, OP_BATCH_SUBMIT, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_BATCH,
};
use autumn_harvest::batch::{
    BATCH_EMPTY_FILTER_ERR, BatchAction, BatchFilter, BatchJobStatus, BatchJobView,
    BatchSubmission, BatchTargetSample, ListFilters,
};
use autumn_harvest::batch_start::{
    BATCH_START_BODY_HARD_LIMIT, BatchStartItem, BatchStartItemResult, BatchStartItemStatus,
};
use autumn_harvest::shard::ShardPlacement;
use autumn_harvest::shard_rules::{StartPlacementInput, plan_start_shard};
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{
    BATCH_RESET_MAX_COHORT, BatchResetReport, BatchResetRequest, BatchStartReport,
    BatchStartRequest, SqliteError,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::api::{ApiState, Caller, audit_route, map_error};
use super::forwarded::on_driver;
use super::front::Forward;
use super::ops::{Audit, AuditOutcome, audit_outcome};
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::{
    AnswerRouteForm, BATCH_DRY_RUN_SAMPLE_CAP, BatchOperationPreview, HarvestApiState,
    KNOWN_WORKFLOW_STATES, ListBatchOperationsQuery, ShardPreviewOutcome,
    SubmitBatchOperationRequest, SubmitBatchOperationResponse, fold_batch_shard_previews,
};
use crate::shard_fanout::UnavailableShard;

const BATCH_RESET_ROUTE: &str = "POST /workflows/batch_reset";
const BATCH_START_ROUTE: &str = "POST /workflows/batch_start";
const BATCH_SUBMIT_ROUTE: &str = "POST /batch-operations";

/// The batch routes. The writes need harvest admin, as on Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/workflows/batch_reset",
            post(batch_reset).route_layer(admin.clone()),
        )
        // The handler checks the configured byte cap. The layer only lifts
        // the default body limit of axum to the hard ceiling, as on
        // Postgres.
        .route(
            "/workflows/batch_start",
            post(batch_start).route_layer(admin.clone()).layer(
                axum::extract::DefaultBodyLimit::max(
                    usize::try_from(BATCH_START_BODY_HARD_LIMIT).unwrap_or(usize::MAX),
                ),
            ),
        )
        .route("/batch-operations", get(list_batch_operations))
        .route(
            "/batch-operations",
            post(submit_batch_operation).route_layer(admin),
        )
        .route("/batch-operations/{id}", get(get_batch_operation))
}

/// A `{"error": ..}` body with `status`, as the Postgres batch routes answer.
fn error_body(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

/// One batch audit row with no target.
const fn batch_row(operation: &'static str, route: &'static str) -> Audit<'static> {
    Audit {
        operation,
        target_type: TARGET_BATCH,
        target_id: None,
        route,
    }
}

// ── POST /workflows/batch_reset ──────────────────────────────────────────────

/// `POST /workflows/batch_reset`.
///
/// An empty filter or a cohort over the cap is a `400` with no audit row.
/// Otherwise the answer is `200` with one item for each run, and one audit
/// row. The row fails only when the batch skipped each run and reset none.
async fn batch_reset(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(request): Json<BatchResetRequest>,
) -> Response {
    let (report, unavailable) = if super::fanout::slot_mode(&state) {
        match reset_every_file(&state, request).await {
            Ok(spread) => spread,
            Err(response) => return *response,
        }
    } else {
        let handle = match state.handle() {
            Ok(handle) => handle,
            Err(error) => return error.into_response(),
        };
        match handle.forward(BatchReset { request }).await {
            Ok(report) => (report, Vec::new()),
            Err(error) => return reset_refusal(error),
        }
    };
    let all_skipped = !report.preview && report.skipped_count > 0 && report.reset_count == 0;
    let summary = all_skipped.then(|| format!("all {} executions skipped", report.skipped_count));
    let outcome = AuditOutcome {
        status: if all_skipped {
            STATUS_FAILED
        } else {
            STATUS_SUCCEEDED
        },
        summary: summary.as_deref(),
        ..AuditOutcome::default()
    };
    let row = batch_row(OP_BATCH_RESET, BATCH_RESET_ROUTE);
    audit_outcome(&state, &headers, &row, &outcome).await;
    let mut body = json!({
        "status": if unavailable.is_empty() { "complete" } else { "partial" },
        "preview": report.preview,
        "total": report.total,
        "reset_count": report.reset_count,
        "skipped_count": report.skipped_count,
        "items": report.items,
    });
    if !unavailable.is_empty() {
        body["unavailable_shards"] = json!(unavailable);
    }
    (StatusCode::OK, Json(body)).into_response()
}

/// The answer to a batch reset that a file refused. An empty filter and a
/// cohort over the cap are the Postgres `400`.
fn reset_refusal(error: HarvestSqliteError) -> Response {
    match error {
        HarvestSqliteError::Sqlite(SqliteError::InvalidBatch(message)) => {
            error_body(StatusCode::BAD_REQUEST, &message)
        }
        error => map_error(error).into_response(),
    }
}

/// The `400` of a cohort over the cap, with the Postgres text.
fn cohort_too_large(size: usize) -> Response {
    error_body(
        StatusCode::BAD_REQUEST,
        &format!(
            "cohort size ({size}) exceeds DEFAULT_BATCH_RESET_MAX_COHORT \
             ({BATCH_RESET_MAX_COHORT}); narrow the filter or use a streaming API"
        ),
    )
}

/// Reset the cohort of each file of a slot fleet, as the Postgres reset
/// resets the cohort of each shard.
///
/// A preview of each file comes first, so the cap counts the runs of every
/// file before any file resets a run. A file that fails, in the preview or
/// in the reset, is an unavailable shard. The other files still reset. A
/// slot of another host resets through its owner.
///
/// # Errors
///
/// Returns the `400` of an empty filter or of a cohort over the cap.
async fn reset_every_file(
    state: &ApiState,
    request: BatchResetRequest,
) -> Result<(BatchResetReport, Vec<UnavailableShard>), Box<Response>> {
    let preview = BatchResetRequest {
        preview: true,
        ..request.clone()
    };
    let previewed = super::fanout::write_every_file(state, false, |_, file| {
        let preview = preview.clone();
        async move { file.forward(BatchReset { request: preview }).await }
    })
    .await;
    let mut failed = previewed.failed;
    if let Some(index) = failed.iter().position(|(_, error)| {
        matches!(
            error,
            HarvestSqliteError::Sqlite(SqliteError::InvalidBatch(_))
        )
    }) {
        return Err(Box::new(reset_refusal(failed.swap_remove(index).1)));
    }
    let cohort: usize = previewed
        .per_shard
        .iter()
        .map(|(_, report)| report.total)
        .sum();
    if cohort > BATCH_RESET_MAX_COHORT {
        return Err(Box::new(cohort_too_large(cohort)));
    }
    let reports = if request.preview {
        previewed.per_shard
    } else {
        let skip: Vec<i32> = failed.iter().map(|(shard, _)| *shard).collect();
        let reset = super::fanout::write_every_file(state, false, |shard, file| {
            let request = request.clone();
            let skipped = skip.contains(&shard);
            async move {
                if skipped {
                    return Ok(None);
                }
                file.forward(BatchReset { request }).await.map(Some)
            }
        })
        .await;
        failed.extend(reset.failed);
        reset
            .per_shard
            .into_iter()
            .filter_map(|(shard, report)| report.map(|report| (shard, report)))
            .collect()
    };
    let mut merged = BatchResetReport {
        preview: request.preview,
        total: 0,
        reset_count: 0,
        skipped_count: 0,
        items: Vec::new(),
    };
    for (_, report) in reports {
        merged.total += report.total;
        merged.reset_count += report.reset_count;
        merged.skipped_count += report.skipped_count;
        merged.items.extend(report.items);
    }
    failed.sort_by_key(|(shard, _)| *shard);
    let unavailable = failed
        .into_iter()
        .map(|(shard_id, error)| UnavailableShard {
            shard_id,
            reason: error.to_string(),
        })
        .collect();
    Ok((merged, unavailable))
}

// ── POST /workflows/batch_start ──────────────────────────────────────────────

/// The audit summary of an atomic batch that started nothing.
///
/// The runtime names the cause in its message: a pre-validation failure, an
/// open run on a workflow id, or a failed start. The summaries are the
/// Postgres summaries.
fn rejected_summary(message: &str) -> &'static str {
    if message.contains("failed validation") {
        "atomic batch rejected: one or more items invalid"
    } else if message.contains("has an existing execution") {
        "atomic batch rejected: duplicate workflow_id"
    } else {
        "atomic batch rejected: start failure"
    }
}

/// `POST /workflows/batch_start`.
///
/// The checks run in the Postgres order: the byte cap, the body, a reserved
/// workflow type, then the item cap. A best-effort batch answers `200` with
/// one result for each item. An atomic batch that starts nothing answers
/// `409` with the items that stopped it.
async fn batch_start(State(state): State<ApiState>, headers: HeaderMap, body: Bytes) -> Response {
    let max_bytes = state.flags.batch_start_max_bytes();
    let body_len = u64::try_from(body.len()).unwrap_or(u64::MAX);
    if body_len > max_bytes {
        return error_body(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!("request body ({body_len} bytes) exceeds max_total_bytes ({max_bytes} bytes)"),
        );
    }
    let request: BatchStartRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(error) => {
            return AutumnError::bad_request_msg(format!("invalid request body: {error}"))
                .into_response();
        }
    };
    let caller = Caller::of(&headers, &state);
    let route = audit_route(&state, BATCH_START_ROUTE);
    if let Some(item) = request
        .items
        .iter()
        .find(|item| autumn_harvest_agent::is_reserved_workflow_type(&item.workflow_name))
    {
        let refusal = crate::api::RefusalAudit {
            target_type: TARGET_BATCH,
            ..caller.refusal(OP_BATCH_START, None, &route)
        };
        if let Some(response) =
            crate::api::refuse_reserved_workflow_type(&state.flags, &item.workflow_name, &refusal)
                .await
        {
            return response;
        }
    }
    let max_items = state.flags.batch_start_max_items();
    if request.items.len() > max_items {
        return error_body(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!(
                "batch contains {} items; max_items_per_batch is {max_items}",
                request.items.len()
            ),
        );
    }
    let handle = match state.handle() {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    let count = request.items.len();
    let started = match state.fleet.get() {
        Some(fleet) if fleet.slot_placement().is_some() => {
            start_on_slots(fleet, &handle, request).await
        }
        _ => handle
            .forward(BatchStart { request, at: None })
            .await
            .map(Spread::Report),
    };
    let report = match started {
        Ok(Spread::Report(report)) => report,
        Ok(Spread::Unreachable(rejected)) => return unreachable(&state, &headers, rejected).await,
        Err(HarvestSqliteError::Sqlite(SqliteError::BatchTooLarge(message))) => {
            return error_body(StatusCode::PAYLOAD_TOO_LARGE, &message);
        }
        Err(error) => return map_error(error).into_response(),
    };
    report_response(&state, &headers, count, report).await
}

/// The answer to a batch start, with its audit row.
///
/// An atomic batch that started nothing gets `409`. When only load shedding
/// stopped it, it gets `429` with `Retry-After`, so the caller retries, as on
/// Postgres.
async fn report_response(
    state: &ApiState,
    headers: &HeaderMap,
    count: usize,
    report: BatchStartReport,
) -> Response {
    let row = batch_row(OP_BATCH_START, BATCH_START_ROUTE);
    match report {
        BatchStartReport::Results(results) => {
            let rejected = results
                .iter()
                .filter(|result| result.status == BatchStartItemStatus::Rejected)
                .count();
            let summary = (rejected > 0).then(|| format!("{rejected} of {count} items rejected"));
            let outcome = AuditOutcome {
                status: if rejected == 0 {
                    STATUS_SUCCEEDED
                } else {
                    STATUS_FAILED
                },
                summary: summary.as_deref(),
                ..AuditOutcome::default()
            };
            audit_outcome(state, headers, &row, &outcome).await;
            (StatusCode::OK, Json(json!({ "results": results }))).into_response()
        }
        BatchStartReport::Rejected {
            message,
            rejected,
            retry_after_secs,
        } => {
            let summary = if retry_after_secs.is_some() {
                "atomic batch rejected: one or more items shed"
            } else {
                rejected_summary(&message)
            };
            let outcome = AuditOutcome {
                status: STATUS_FAILED,
                summary: Some(summary),
                ..AuditOutcome::default()
            };
            audit_outcome(state, headers, &row, &outcome).await;
            let body = json!({ "message": message, "rejected": rejected });
            let Some(secs) = retry_after_secs else {
                return (StatusCode::CONFLICT, Json(body)).into_response();
            };
            let mut response = (StatusCode::TOO_MANY_REQUESTS, Json(body)).into_response();
            response
                .headers_mut()
                .insert(axum::http::header::RETRY_AFTER, secs.into());
            response
        }
    }
}

/// The `409` of an atomic batch that stopped at a file that did not open,
/// with its audit row. The message and the summary are those of Postgres.
async fn unreachable(
    state: &ApiState,
    headers: &HeaderMap,
    rejected: Vec<BatchStartItemResult>,
) -> Response {
    let row = batch_row(OP_BATCH_START, BATCH_START_ROUTE);
    let outcome = AuditOutcome {
        status: STATUS_FAILED,
        summary: Some("atomic batch rejected: shard connection failure"),
        ..AuditOutcome::default()
    };
    audit_outcome(state, headers, &row, &outcome).await;
    let body = json!({
        "message": "atomic batch aborted: shard connection failure",
        "rejected": rejected,
    });
    (StatusCode::CONFLICT, Json(body)).into_response()
}

/// The outcome of a batch start over the slot files.
enum Spread {
    /// The answer of the runtime, with the results of each file.
    Report(BatchStartReport),
    /// An atomic batch stopped at a file that did not open. It holds every
    /// result so far, and a rejection for each item of that file.
    Unreachable(Vec<BatchStartItemResult>),
}

/// Start the items of `request` on their slot files, as the Postgres batch
/// starts its items on their shards.
///
/// The pre-validation runs over the whole batch on the control file first.
/// So an atomic batch with a bad item starts nothing in any file. Each
/// valid item then goes to the slot of `plan_start_shard`, and each slot
/// runs its items in ascending slot order.
///
/// An atomic batch is atomic in each file only, as on Postgres, where each
/// shard commits apart. A failure in one file leaves the runs of the files
/// before it. The answer lists them with the item that stopped the batch.
/// A file that does not open rejects each of its items.
///
/// # Errors
///
/// Returns [`SqliteError::BatchTooLarge`] for a batch over the item cap.
async fn start_on_slots(
    fleet: &super::HarvestFleet,
    control: &HarvestSqlite,
    request: BatchStartRequest,
) -> Result<Spread, HarvestSqliteError> {
    let Some((router, _)) = fleet.slot_placement() else {
        return control
            .forward(BatchStart { request, at: None })
            .await
            .map(Spread::Report);
    };
    let checked = BatchStartRejections {
        request: request.clone(),
    };
    let mut results = control.forward(checked).await?;
    if request.atomic && !results.is_empty() {
        return Ok(Spread::Report(BatchStartReport::invalid(
            request.items.len(),
            results,
        )));
    }
    let skipped: std::collections::BTreeSet<usize> =
        results.iter().map(|result| result.index).collect();
    let mut groups: std::collections::BTreeMap<ShardId, (Vec<usize>, Vec<BatchStartItem>)> =
        std::collections::BTreeMap::new();
    for (index, item) in request.items.into_iter().enumerate() {
        if skipped.contains(&index) {
            continue;
        }
        let plan = plan_start_shard(
            router,
            &StartPlacementInput {
                workflow_name: &item.workflow_name,
                workflow_id: item.workflow_id.as_deref(),
                idempotency_key: None,
                placement: &ShardPlacement::Auto,
            },
        )
        .map_err(|error| HarvestSqliteError::Tenant(error.client_message()))?;
        let group = groups.entry(plan.shard).or_default();
        group.0.push(index);
        group.1.push(BatchStartItem {
            workflow_id: Some(plan.workflow_id),
            ..item
        });
    }
    for (shard, (at, items)) in groups {
        let file = super::slots::start_file_on(fleet, shard).await;
        let file =
            match file {
                Ok(file) => file,
                Err(error) => {
                    let error = error.to_string();
                    results.extend(at.iter().zip(&items).map(|(index, item)| {
                        BatchStartItemResult {
                            index: *index,
                            workflow_id: item.workflow_id.clone(),
                            status: BatchStartItemStatus::Rejected,
                            execution_id: None,
                            error: Some(error.clone()),
                        }
                    }));
                    if request.atomic {
                        results.sort_by_key(|result| result.index);
                        return Ok(Spread::Unreachable(results));
                    }
                    continue;
                }
            };
        let group = BatchStartRequest {
            items,
            atomic: request.atomic,
        };
        let write = BatchStart {
            request: group,
            at: Some(at),
        };
        match file.forward(write).await? {
            BatchStartReport::Results(started) => results.extend(started),
            BatchStartReport::Rejected {
                message,
                rejected,
                retry_after_secs,
            } => {
                results.extend(rejected);
                results.sort_by_key(|result| result.index);
                return Ok(Spread::Report(BatchStartReport::Rejected {
                    message,
                    rejected: results,
                    retry_after_secs,
                }));
            }
        }
    }
    results.sort_by_key(|result| result.index);
    Ok(Spread::Report(BatchStartReport::Results(results)))
}

// ── /batch-operations ────────────────────────────────────────────────────────

/// A refused submission: one failed audit row with the key, then `400`.
async fn refuse_submission(
    state: &ApiState,
    headers: &HeaderMap,
    idempotency_key: Option<&str>,
    message: String,
) -> Result<Response, AutumnError> {
    let row = batch_row(OP_BATCH_SUBMIT, BATCH_SUBMIT_ROUTE);
    let outcome = AuditOutcome {
        status: STATUS_FAILED,
        summary: Some(&message),
        idempotency_key,
        ..AuditOutcome::default()
    };
    audit_outcome(state, headers, &row, &outcome).await;
    Err(AutumnError::bad_request_msg(message))
}

/// `POST /batch-operations`.
///
/// A dry run answers `200` with the blast radius and writes nothing, not
/// even an audit row. A submission answers `202` with the job id. A retry
/// with the same `idempotency_key` names the same job.
async fn submit_batch_operation(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(request): Json<SubmitBatchOperationRequest>,
) -> Result<Response, AutumnError> {
    let key = request.idempotency_key.clone();
    let action: BatchAction = match request.action.parse() {
        Ok(action) => action,
        Err(message) if request.dry_run => return Err(AutumnError::bad_request_msg(message)),
        Err(message) => return refuse_submission(&state, &headers, key.as_deref(), message).await,
    };
    if let Some(state_name) = request
        .filter
        .states
        .iter()
        .find(|name| !KNOWN_WORKFLOW_STATES.contains(&name.as_str()))
    {
        let message = format!("unknown workflow state '{state_name}' in batch filter");
        if request.dry_run {
            return Err(AutumnError::bad_request_msg(message));
        }
        return refuse_submission(&state, &headers, key.as_deref(), message).await;
    }
    if request.dry_run && super::fanout::slot_mode(&state) {
        return preview_every_file(&state, action, request).await;
    }
    let handle = state.handle()?;
    if request.dry_run {
        let shard = super::fanout::shard_of(&state, &handle);
        return preview(&handle, shard, action, request).await;
    }
    if action == BatchAction::Signal
        && let Some(signal_name) = request.signal_name.as_deref()
    {
        let caller = Caller::of(&headers, &state);
        let route = audit_route(&state, BATCH_SUBMIT_ROUTE);
        let refusal = crate::api::RefusalAudit {
            target_type: TARGET_BATCH,
            target_id: None,
            idempotency_key: key.as_deref(),
            ..caller.refusal(OP_BATCH_SUBMIT, None, &route)
        };
        if let Some(response) = crate::api::refuse_reserved_signal(
            &state.flags,
            signal_name,
            AnswerRouteForm::Execution,
            &refusal,
        )
        .await
        {
            return Ok(response);
        }
    }
    let submission = BatchSubmission {
        action,
        filter: request.filter,
        signal_name: request.signal_name,
        signal_payload: request.signal_payload,
        idempotency_key: request.idempotency_key,
        created_by: request.created_by,
    };
    let row = batch_row(OP_BATCH_SUBMIT, BATCH_SUBMIT_ROUTE);
    let submitted = if super::fanout::slot_mode(&state) {
        submit_every_file(&state, &handle, submission).await
    } else {
        handle.forward(SubmitBatchJob::fresh(submission)).await
    };
    match submitted {
        Ok(id) => {
            let id = id.to_string();
            let row = Audit {
                target_id: Some(&id),
                ..row
            };
            let outcome = AuditOutcome {
                status: STATUS_SUCCEEDED,
                idempotency_key: key.as_deref(),
                ..AuditOutcome::default()
            };
            audit_outcome(&state, &headers, &row, &outcome).await;
            let body = SubmitBatchOperationResponse { batch_job_id: id };
            Ok((StatusCode::ACCEPTED, Json(body)).into_response())
        }
        // Postgres refuses an oversized payload before it writes the job,
        // with no audit row.
        Err(error @ HarvestSqliteError::Sqlite(SqliteError::PayloadTooLarge { .. })) => {
            Err(map_error(error))
        }
        Err(error) => {
            let message = error.to_string();
            let outcome = AuditOutcome {
                status: STATUS_FAILED,
                summary: Some(&message),
                idempotency_key: key.as_deref(),
                ..AuditOutcome::default()
            };
            audit_outcome(&state, &headers, &row, &outcome).await;
            Err(map_error(error))
        }
    }
}

/// The dry-run preview of a submission, with the Postgres fold.
///
/// It skips the signal checks, as on Postgres. A preview reports the blast
/// radius, not whether the signal is valid. A batch runs on the file that
/// takes its submission, so the preview reads that file only, as `shard`.
async fn preview(
    handle: &HarvestSqlite,
    shard: i32,
    action: BatchAction,
    request: SubmitBatchOperationRequest,
) -> Result<Response, AutumnError> {
    if request.filter.is_empty() {
        return Err(AutumnError::bad_request_msg(BATCH_EMPTY_FILTER_ERR));
    }
    let filter = request.filter;
    // The reader serves the preview, so a front process previews the file
    // that the driver of the file holds.
    let (count, sample_rows, filter) = handle
        .read(move |reader| {
            let count = reader.count_batch_targets(action, &filter)?;
            let sample = reader.sample_batch_targets(action, &filter, BATCH_DRY_RUN_SAMPLE_CAP)?;
            Ok((count, sample, filter))
        })
        .await
        .map_err(map_error)?;
    let outcome = ShardPreviewOutcome::Counted {
        shard_id: shard,
        count,
        sample_rows,
    };
    let folded = fold_batch_shard_previews(vec![outcome], BATCH_DRY_RUN_SAMPLE_CAP);
    let preview = BatchOperationPreview {
        dry_run: true,
        action: action.as_str().to_string(),
        filter,
        matched_count: folded.matched_count,
        per_shard: folded.per_shard,
        sample: folded.sample,
        sample_cap: BATCH_DRY_RUN_SAMPLE_CAP,
        sample_truncated: folded.sample_truncated,
        status: folded.status,
        unavailable_shards: folded.unavailable_shards,
    };
    Ok((StatusCode::OK, Json(preview)).into_response())
}

/// The dry run of a submission over each file of a slot fleet, with the
/// Postgres fold. A file that cannot be read is an unavailable shard, so
/// the preview is `partial`. The sample cap counts the rows of every file.
async fn preview_every_file(
    state: &ApiState,
    action: BatchAction,
    request: SubmitBatchOperationRequest,
) -> Result<Response, AutumnError> {
    if request.filter.is_empty() {
        return Err(AutumnError::bad_request_msg(BATCH_EMPTY_FILTER_ERR));
    }
    let filter = request.filter;
    let mut outcomes = Vec::new();
    let mut pulled = 0;
    let mut files = super::fanout::owner_files(state);
    while let Some(super::fanout::ShardFile { shard_id, file }) = files.next().await {
        let op = PreviewBatchTargets {
            action,
            filter: filter.clone(),
            sample: BATCH_DRY_RUN_SAMPLE_CAP.saturating_sub(pulled),
        };
        let read = match file {
            Ok(Some(handle)) => handle.forward(op).await,
            Ok(None) => Ok(vec![(0, Vec::new())]),
            Err(error) => Err(error),
        };
        match read.map(|rows| rows.into_iter().next().unwrap_or_default()) {
            Ok((count, sample_rows)) => {
                pulled += sample_rows.len();
                outcomes.push(ShardPreviewOutcome::Counted {
                    shard_id,
                    count,
                    sample_rows,
                });
            }
            Err(error) => outcomes.push(ShardPreviewOutcome::Unavailable {
                shard_id,
                reason: error.to_string(),
            }),
        }
    }
    let folded = fold_batch_shard_previews(outcomes, BATCH_DRY_RUN_SAMPLE_CAP);
    let preview = BatchOperationPreview {
        dry_run: true,
        action: action.as_str().to_string(),
        filter,
        matched_count: folded.matched_count,
        per_shard: folded.per_shard,
        sample: folded.sample,
        sample_cap: BATCH_DRY_RUN_SAMPLE_CAP,
        sample_truncated: folded.sample_truncated,
        status: folded.status,
        unavailable_shards: folded.unavailable_shards,
    };
    Ok((StatusCode::OK, Json(preview)).into_response())
}

/// Submit a job to each file of a slot fleet under one id.
///
/// The control file takes the job first and gives the id. It also stores
/// each other file of the fleet as a slot that still waits for the job. A
/// retry with the same key names the same job there. Each slot file then
/// takes the job under that id, so its driver runs the job on the runs of
/// the file. A missing slot file holds no run and takes no job. A slot of
/// another host takes the job through its owner. The control file then
/// stops waiting for each slot that took the job. A read does not call the
/// job ended while a slot still waits. A retry with the key reaches a file
/// that missed the job.
///
/// # Errors
///
/// Returns the refusal of the control file, or a `Remote` error that names
/// each file that did not take the job.
async fn submit_every_file(
    state: &ApiState,
    control: &HarvestSqlite,
    submission: BatchSubmission,
) -> Result<uuid::Uuid, HarvestSqliteError> {
    let fresh = uuid::Uuid::new_v4();
    let control_shard = super::fanout::shard_of(state, control);
    // A new job enrolls each slot, also a slot with no file yet. So a later
    // retry repairs this set only, and a run that comes later never joins
    // the job.
    let enrolled: Vec<i32> = super::fanout::expected(state)
        .into_iter()
        .filter(|shard| *shard != control_shard)
        .collect();
    let id = control
        .forward(SubmitBatchJob {
            submission: submission.clone(),
            id: Some(fresh),
            awaiting: enrolled.clone(),
        })
        .await?;
    // A retry of the key names the stored job. It repairs a file that missed
    // the job with the stored submission only. Another submission changes no
    // file, as a Postgres retry of the key returns the stored job.
    if id != fresh {
        let stored = control
            .forward(BatchJobMatches {
                id,
                submission: submission.clone(),
            })
            .await?;
        if !stored {
            return Ok(id);
        }
    }
    let applied = super::fanout::write_every_file(state, true, |shard, file| {
        let submission = submission.clone();
        async move {
            if shard == control_shard {
                return Ok(id);
            }
            file.forward(SubmitBatchJob {
                submission,
                id: Some(id),
                awaiting: Vec::new(),
            })
            .await
        }
    })
    .await;
    // A slot with no file holds no run, so it took the job too.
    let taken: Vec<i32> = enrolled
        .into_iter()
        .filter(|shard| !applied.failed.iter().any(|(failed, _)| failed == shard))
        .collect();
    let recorded = control.forward(TakeBatchShards { id, shards: taken }).await;
    if let Some(failures) = applied.partial() {
        return Err(HarvestSqliteError::Remote {
            status: 503,
            message: format!(
                "batch job {id} did not reach each file; retry with the same \
                 idempotency_key: {failures}"
            ),
        });
    }
    // The control file still names each slot as waiting. So the job does
    // not read as ended, and a retry with the key records the slots.
    recorded
        .map(|()| id)
        .map_err(|error| HarvestSqliteError::Remote {
            status: 503,
            message: format!(
                "batch job {id} reached each file, but the control file did not \
             record it; retry with the same idempotency_key: {error}"
            ),
        })
}

/// One view of a job from the rows of each file that holds it.
///
/// The counts and the errors add up. The job is `Completed` once each file
/// completed it, and `Failed` once each file ended it and one failed it. A
/// job that no file began is `Pending`. Any other mix is `Running`.
///
/// `waits` tells whether the control file still waits for a slot that has
/// not taken the job. That slot counts as a file that has not begun the
/// job. So a slot that missed the job never lets it read as ended.
fn merge_job_views(views: Vec<BatchJobView>, waits: bool) -> Option<BatchJobView> {
    let mut views = views.into_iter();
    let mut merged = views.next()?;
    let mut statuses = vec![merged.status.clone()];
    if waits {
        statuses.push(BatchJobStatus::Pending.as_str().to_owned());
    }
    for view in views {
        merged.total += view.total;
        merged.completed += view.completed;
        merged.failed += view.failed;
        merged.errors.extend(view.errors);
        merged.started_at = match (merged.started_at, view.started_at) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        merged.completed_at = merged.completed_at.max(view.completed_at);
        merged.created_at = merged.created_at.min(view.created_at);
        statuses.push(view.status);
    }
    let parsed: Vec<Option<BatchJobStatus>> =
        statuses.iter().map(|status| status.parse().ok()).collect();
    let all = |wanted: BatchJobStatus| parsed.iter().all(|status| *status == Some(wanted));
    let ended = parsed
        .iter()
        .all(|status| status.is_some_and(BatchJobStatus::is_terminal));
    let status = if all(BatchJobStatus::Completed) {
        BatchJobStatus::Completed
    } else if ended {
        BatchJobStatus::Failed
    } else if all(BatchJobStatus::Pending) {
        BatchJobStatus::Pending
    } else {
        BatchJobStatus::Running
    };
    status.as_str().clone_into(&mut merged.status);
    if !status.is_terminal() {
        merged.completed_at = None;
    }
    Some(merged)
}

/// The newest jobs of a slot fleet, with the rows of each file merged.
///
/// Each file lists its newest jobs with no status filter. The control file
/// holds each job, so its list names every job that can show. The status
/// filter then reads the merged status, and the limit applies last.
///
/// # Errors
///
/// Returns the error of the first file that cannot be read, as the
/// Postgres list fails on its pool.
async fn list_every_file(
    state: &ApiState,
    filters: &ListFilters,
) -> Result<Vec<BatchJobView>, AutumnError> {
    let limit = usize::try_from(filters.limit.clamp(1, LIST_SCAN)).unwrap_or(1);
    let mut scan = LIST_SCAN;
    loop {
        let views = super::fanout::gather_owned(state, |_| ListBatchJobs {
            action: filters.action,
            limit: scan,
        })
        .await?;
        let waiting = waiting_jobs(state).await?;
        // Each file gave fewer rows than the scan, so no file has more.
        let exhausted = i64::try_from(views.len()).is_ok_and(|read| read < scan);
        let mut merged = merge_job_list(views, filters, &waiting);
        // A status filter applies to the merged status. So the scan grows
        // until it finds enough jobs, or no file has more, as the Postgres
        // list filters the status before its limit.
        if merged.len() >= limit || exhausted || filters.status.is_none() {
            merged.truncate(limit);
            return Ok(merged);
        }
        scan = scan.saturating_mul(4);
    }
}

/// The id of each job that the control file of a slot fleet still waits
/// for a slot to take.
///
/// The read opens the control file as a fan-out does. So a standby process
/// whose sibling drives the control file reads it through the relay.
///
/// # Errors
///
/// Returns the error of the control file, as the list fails on a file.
async fn waiting_jobs(state: &ApiState) -> Result<std::collections::BTreeSet<String>, AutumnError> {
    let control = Some(super::fanout::CONTROL_SHARD);
    let mut files = super::fanout::scoped_files(state, control);
    let mut waiting = std::collections::BTreeSet::new();
    while let Some(super::fanout::ShardFile { file, .. }) = files.next().await {
        if let Some(handle) = file.map_err(map_error)? {
            let rows = handle.forward(AwaitingBatchJobs).await.map_err(map_error)?;
            waiting.extend(rows.into_iter().map(|(id, _)| id.to_string()));
        }
    }
    Ok(waiting)
}

/// One view of each job of `views`, newest first, that the status filter of
/// `filters` keeps. `waiting` holds each job that still waits for a slot.
fn merge_job_list(
    views: Vec<BatchJobView>,
    filters: &ListFilters,
    waiting: &std::collections::BTreeSet<String>,
) -> Vec<BatchJobView> {
    let mut by_id: std::collections::BTreeMap<String, Vec<BatchJobView>> =
        std::collections::BTreeMap::new();
    for view in views {
        by_id.entry(view.id.clone()).or_default().push(view);
    }
    let mut merged: Vec<BatchJobView> = by_id
        .into_iter()
        .filter_map(|(id, views)| merge_job_views(views, waiting.contains(&id)))
        .filter(|view| {
            filters
                .status
                .is_none_or(|status| view.status == status.as_str())
        })
        .collect();
    merged.sort_by(|a, b| b.created_at.cmp(&a.created_at).then(b.id.cmp(&a.id)));
    merged
}

/// The first scan of a slot-mode list in each file, and the list cap. A
/// status filter can grow the scan.
const LIST_SCAN: i64 = 200;

#[derive(Deserialize)]
struct JobParams {
    id: String,
}

/// `GET /batch-operations/{id}`. A malformed id is a `400`. An unknown job
/// is a `404`.
async fn get_batch_operation(
    State(state): State<ApiState>,
    Path(JobParams { id }): Path<JobParams>,
) -> Result<Json<BatchJobView>, AutumnError> {
    let job = id
        .parse::<uuid::Uuid>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid batch job id '{id}'")))?;
    let view = if super::fanout::slot_mode(&state) {
        let views = super::fanout::gather_owned(&state, |_| ReadBatchJob { id: job }).await?;
        let waits = waiting_jobs(&state).await?.contains(&job.to_string());
        merge_job_views(views, waits)
    } else {
        let handle = state.handle()?;
        handle
            .read(move |reader| reader.batch_job(job))
            .await
            .map_err(map_error)?
    };
    view.map(Json)
        .ok_or_else(|| AutumnError::not_found_msg(format!("batch job {id}")))
}

/// `GET /batch-operations`: the newest jobs first, at most `limit`.
async fn list_batch_operations(
    State(state): State<ApiState>,
    Query(query): Query<ListBatchOperationsQuery>,
) -> Result<Json<Vec<BatchJobView>>, AutumnError> {
    let status = query
        .status
        .as_deref()
        .map(str::parse::<BatchJobStatus>)
        .transpose()
        .map_err(AutumnError::bad_request_msg)?;
    let action = query
        .action
        .as_deref()
        .map(str::parse::<BatchAction>)
        .transpose()
        .map_err(AutumnError::bad_request_msg)?;
    let filters = ListFilters {
        status,
        action,
        limit: query.limit.unwrap_or(50),
    };
    if super::fanout::slot_mode(&state) {
        return list_every_file(&state, &filters).await.map(Json);
    }
    let handle = state.handle()?;
    handle
        .read(move |reader| reader.list_batch_jobs(&filters))
        .await
        .map(Json)
        .map_err(map_error)
}

// ── Forwarded writes ─────────────────────────────────────────────────────────

/// The reset of a cohort of the file. A front sends it to the driver.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchReset {
    pub request: BatchResetRequest,
}

impl Forward for BatchReset {
    type Output = BatchResetReport;

    const MANY_RUNS: bool = true;

    /// A missing slot file holds no run, so its cohort is empty.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(BatchResetReport {
            preview: self.request.preview,
            total: 0,
            reset_count: 0,
            skipped_count: 0,
            items: Vec::new(),
        })
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { request } = self;
        on_driver(file, move |rt| rt.batch_reset(&request)).await
    }
}

/// A batch start in one file. `at` names the index of each item in the
/// request of the caller, for a group of the items of one slot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchStart {
    pub request: BatchStartRequest,
    pub at: Option<Vec<usize>>,
}

impl Forward for BatchStart {
    type Output = BatchStartReport;

    const CREATES_FILE: bool = true;
    const MANY_RUNS: bool = true;

    /// The input and the search attributes of each item.
    fn payload(&self) -> Vec<String> {
        (0..self.request.items.len())
            .flat_map(|index| {
                [
                    format!("/write/request/items/{index}/input"),
                    format!("/write/request/items/{index}/search_attributes"),
                ]
            })
            .collect()
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { request, at } = self;
        on_driver(file, move |rt| match at {
            Some(at) => rt.batch_start_at(&request, &at),
            None => rt.batch_start(&request),
        })
        .await
    }
}

/// The checks of a whole batch on the control file, before the slot
/// groups start. It only reads.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchStartRejections {
    pub request: BatchStartRequest,
}

impl Forward for BatchStartRejections {
    type Output = Vec<BatchStartItemResult>;

    const READ: bool = true;
    const MANY_RUNS: bool = true;

    /// The input and the search attributes of each item.
    fn payload(&self) -> Vec<String> {
        BatchStart {
            request: self.request.clone(),
            at: None,
        }
        .payload()
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { request } = self;
        on_driver(file, move |rt| rt.batch_start_rejections(&request)).await
    }
}

/// The submission of a batch job. The driver of the file runs the job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitBatchJob {
    pub submission: BatchSubmission,
    /// The id of the job in slot mode. Each file holds the job under the
    /// id that the control file gave it. `None` gives a new id.
    #[serde(default)]
    pub id: Option<uuid::Uuid>,
    /// The slots that the control file waits for. Only the control file
    /// of a slot fleet gets a list. See
    /// [`submit_batch_job_awaiting`](autumn_harvest_sqlite::SqliteRuntime::submit_batch_job_awaiting).
    #[serde(default)]
    pub awaiting: Vec<i32>,
}

impl Forward for SubmitBatchJob {
    type Output = uuid::Uuid;

    const PAYLOAD: &'static [&'static str] = &["/write/submission/signal_payload"];
    const MANY_RUNS: bool = true;

    /// A missing slot file holds no run, so it takes no job. The job keeps
    /// its id.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        self.id.ok_or_else(|| HarvestSqliteError::Remote {
            status: 503,
            message: "the file of the write is missing".to_owned(),
        })
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            submission,
            id,
            awaiting,
        } = self;
        on_driver(file, move |rt| match id {
            Some(id) => rt.submit_batch_job_awaiting(&submission, id, &awaiting),
            None => rt.submit_batch_job(&submission),
        })
        .await
    }
}

impl SubmitBatchJob {
    /// The submission of a job with a new id, outside slot mode.
    const fn fresh(submission: BatchSubmission) -> Self {
        Self {
            submission,
            id: None,
            awaiting: Vec::new(),
        }
    }
}

/// The slots that took the job `id`, for the control file of a slot fleet.
/// The control file then stops waiting for them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TakeBatchShards {
    pub id: uuid::Uuid,
    pub shards: Vec<i32>,
}

impl Forward for TakeBatchShards {
    type Output = ();

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { id, shards } = self;
        on_driver(file, move |rt| rt.take_batch_shards(id, &shards)).await
    }
}

/// Each job that the control file of a slot fleet still waits for a slot
/// to take, as a read-only front op.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AwaitingBatchJobs;

impl Forward for AwaitingBatchJobs {
    type Output = Vec<(uuid::Uuid, Vec<i32>)>;

    const READ: bool = true;

    /// A missing file holds no job.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        file.read(autumn_harvest_sqlite::SqliteReader::batch_jobs_awaiting_shards)
            .await
    }
}

/// Whether the job `id` of the control file stores `submission`, as a
/// read-only front op.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchJobMatches {
    pub id: uuid::Uuid,
    pub submission: BatchSubmission,
}

impl Forward for BatchJobMatches {
    type Output = bool;

    const READ: bool = true;
    const PAYLOAD: &'static [&'static str] = &["/write/submission/signal_payload"];

    /// A missing file holds no job.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(false)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { id, submission } = self;
        file.read(move |reader| reader.batch_job_matches(id, &submission))
            .await
    }
}

/// The job `id` in one file, as a read-only front op. The owner of a slot
/// of another host answers it through the inbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadBatchJob {
    pub id: uuid::Uuid,
}

impl Forward for ReadBatchJob {
    type Output = Vec<BatchJobView>;

    const READ: bool = true;

    /// A missing slot file holds no job.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let id = self.id;
        let view = file.read(move |reader| reader.batch_job(id)).await?;
        Ok(view.into_iter().collect())
    }
}

/// The newest jobs of one file, as a read-only front op. A slot-mode list
/// reads each file with no status filter, because the status of a job is
/// the merge of the rows of every file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListBatchJobs {
    pub action: Option<BatchAction>,
    pub limit: i64,
}

impl Forward for ListBatchJobs {
    type Output = Vec<BatchJobView>;

    const READ: bool = true;

    /// A missing slot file holds no job.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let (action, limit) = (self.action, self.limit);
        file.read(move |reader| reader.newest_batch_jobs(action, limit))
            .await
    }
}

/// The dry-run count and sample of one file, as a read-only front op.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreviewBatchTargets {
    pub action: BatchAction,
    pub filter: BatchFilter,
    /// The most sample rows that the file gives.
    pub sample: usize,
}

impl Forward for PreviewBatchTargets {
    type Output = Vec<(usize, Vec<BatchTargetSample>)>;

    const READ: bool = true;

    /// A missing slot file holds no run.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(vec![(0, Vec::new())])
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            action,
            filter,
            sample,
        } = self;
        file.read(move |reader| {
            let count = reader.count_batch_targets(action, &filter)?;
            let rows = if sample == 0 {
                Vec::new()
            } else {
                reader.sample_batch_targets(action, &filter, sample)?
            };
            Ok(vec![(count, rows)])
        })
        .await
    }
}
