//! Batch operation routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::list_filters::KNOWN_WORKFLOW_STATES;
use super::list_query::resolve_expected_shard_pools;
use super::parsing::{check_signal_payload_cap, parse_uuid};
use super::reserved_names::{AnswerRouteForm, RefusalAudit, refuse_reserved_signal};
use super::schedule_pause_delete::batch_submit_audit_failed;
use super::state::HarvestApiState;
use crate::shard_fanout::UnavailableShard;
use autumn_harvest::audit::{self, OP_BATCH_SUBMIT, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_BATCH};
use autumn_harvest::batch::{
    self, BatchAction, BatchFilter, BatchJobStatus, BatchJobView, BatchSubmission,
    BatchTargetSample,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, Query};
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Deserialize)]
pub(super) struct SubmitBatchOperationRequest {
    /// `Cancel`, `Terminate`, or `Signal`.
    action: String,
    /// Mirrors the `GET /workflows` filter contract.
    #[serde(default)]
    filter: BatchFilter,
    /// Required when `action == "Signal"`.
    #[serde(default)]
    signal_name: Option<String>,
    /// Optional payload sent to each matched workflow when `action == "Signal"`.
    #[serde(default)]
    signal_payload: Option<Value>,
    /// Operator-supplied retry token. Re-submitting with the same key returns
    /// the existing `batch_job_id` instead of starting a duplicate batch.
    #[serde(default)]
    idempotency_key: Option<String>,
    /// Optional caller identity (e.g. the on-call handle) for audit.
    #[serde(default)]
    created_by: Option<String>,
    /// When `true`, resolve the filter and return a read-only preview (200) with the exact blast
    /// radius instead of submitting a job. Omitting it (`false`) submits a real batch,
    /// byte-for-byte unchanged.
    #[serde(default)]
    dry_run: bool,
}

#[derive(Debug, Serialize)]
struct SubmitBatchOperationResponse {
    batch_job_id: String,
}

/// Global cap on the dry-run preview sample size across all shards.
const BATCH_DRY_RUN_SAMPLE_CAP: usize = 100;

/// Per-shard matched-count breakdown in a dry-run preview.
#[derive(Debug, Serialize)]
pub(super) struct ShardMatchCount {
    pub(super) shard_id: i32,
    pub(super) matched_count: usize,
}

/// Read-only dry-run preview of a batch operation's blast radius.
#[derive(Debug, Serialize)]
struct BatchOperationPreview {
    /// Always `true` — echoes that this was a preview, not a submission.
    dry_run: bool,
    /// The resolved action (`Cancel`/`Terminate`/`Signal`).
    action: String,
    /// The normalized filter echoed back.
    filter: BatchFilter,
    /// Total number of matched executions across all REACHABLE shards. When
    /// `status == "partial"` this is a LOWER BOUND — matches on an unavailable
    /// shard are not counted.
    matched_count: usize,
    /// Per-shard matched-count breakdown for reachable shards; the counts sum
    /// to `matched_count`.
    per_shard: Vec<ShardMatchCount>,
    /// A bounded sample (≤ `sample_cap`, global across shards) of matched
    /// executions.
    sample: Vec<BatchTargetSample>,
    /// The global sample cap (constant, 100).
    sample_cap: usize,
    /// `true` when `matched_count > sample.len()` — the sample is truncated.
    sample_truncated: bool,
    /// `"complete"` when every shard was reachable, `"partial"` when at least
    /// one shard could not be queried (mirrors `POST /workflows/batch_reset`).
    status: &'static str,
    /// Shards that could not be queried, named with a reason. Empty (and
    /// omitted from the JSON) on the happy path.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    unavailable_shards: Vec<UnavailableShard>,
}

/// One shard's contribution to a dry-run preview.
///
/// It is an exact count with a sample, possibly empty, or an unavailable shard
/// with a reason. The plugin handler builds a `Vec` of these during the DB
/// I/O. It skips the sample query once the global cap is full. The pure
/// [`fold_batch_shard_previews`] then accumulates them across shards.
#[derive(Debug)]
pub(super) enum ShardPreviewOutcome {
    /// A reachable shard: exact `count` of matched executions plus up to the
    /// remaining global cap of sample rows.
    Counted {
        shard_id: i32,
        count: usize,
        sample_rows: Vec<BatchTargetSample>,
    },
    /// A shard that could not be queried (connection or query failure).
    Unavailable { shard_id: i32, reason: String },
}

/// The cross-shard parts of a dry-run preview.
///
/// A pure fold of per-shard [`ShardPreviewOutcome`]s builds them, with no DB.
/// So unit tests cover the multi-shard sum, the global sample cap and the
/// partial degradation without a multi-shard database.
#[derive(Debug)]
pub(super) struct FoldedBatchPreview {
    pub(super) matched_count: usize,
    pub(super) per_shard: Vec<ShardMatchCount>,
    pub(super) sample: Vec<BatchTargetSample>,
    pub(super) sample_truncated: bool,
    pub(super) status: &'static str,
    pub(super) unavailable_shards: Vec<UnavailableShard>,
}

/// Fold per-shard preview outcomes into the cross-shard preview parts.
///
/// It sums the exact counts of reachable shards. It fills the GLOBAL `sample_cap` across shards,
/// NOT per shard, and computes `sample_truncated`. It degrades to `status = "partial"` and names
/// each unavailable shard, as `POST /workflows/batch_reset` does. `matched_count` covers reachable
/// shards only, so it is a lower bound when a shard is unavailable.
pub(super) fn fold_batch_shard_previews(
    outcomes: Vec<ShardPreviewOutcome>,
    sample_cap: usize,
) -> FoldedBatchPreview {
    let mut matched_count: usize = 0;
    let mut per_shard: Vec<ShardMatchCount> = Vec::new();
    let mut sample: Vec<BatchTargetSample> = Vec::new();
    let mut unavailable_shards: Vec<UnavailableShard> = Vec::new();

    for outcome in outcomes {
        match outcome {
            ShardPreviewOutcome::Counted {
                shard_id,
                count,
                sample_rows,
            } => {
                matched_count += count;
                per_shard.push(ShardMatchCount {
                    shard_id,
                    matched_count: count,
                });
                let remaining = sample_cap.saturating_sub(sample.len());
                if remaining > 0 {
                    sample.extend(sample_rows.into_iter().take(remaining));
                }
            }
            ShardPreviewOutcome::Unavailable { shard_id, reason } => {
                unavailable_shards.push(UnavailableShard { shard_id, reason });
            }
        }
    }

    unavailable_shards.sort_by_key(|s| s.shard_id);
    let status = if unavailable_shards.is_empty() {
        "complete"
    } else {
        "partial"
    };
    let sample_truncated = matched_count > sample.len();

    FoldedBatchPreview {
        matched_count,
        per_shard,
        sample,
        sample_truncated,
        status,
        unavailable_shards,
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct ListBatchOperationsQuery {
    status: Option<String>,
    action: Option<String>,
    limit: Option<i64>,
}

#[allow(clippy::too_many_lines)]
pub(super) async fn submit_batch_operation(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Json(request): Json<SubmitBatchOperationRequest>,
) -> Result<axum::response::Response, AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /batch-operations";
    let idempotency_key = request.idempotency_key.clone();

    let action: BatchAction = match request.action.parse() {
        Ok(a) => a,
        Err(err_msg) => {
            // A dry-run is a read-only preview and writes NO audit row for any outcome, including a
            // rejected request.
            if !request.dry_run {
                batch_submit_audit_failed(
                    &api_state,
                    &actor,
                    &source,
                    request_id.as_deref(),
                    idempotency_key.as_deref(),
                    &err_msg,
                )
                .await;
            }
            return Err(AutumnError::bad_request_msg(err_msg));
        }
    };

    // Reject `state=` values outside the canonical list before we hit the DB
    // — otherwise the executor would silently match nothing and look like a
    // success.
    for state in &request.filter.states {
        if !KNOWN_WORKFLOW_STATES.contains(&state.as_str()) {
            let err_msg = format!("unknown workflow state '{state}' in batch filter");
            if !request.dry_run {
                batch_submit_audit_failed(
                    &api_state,
                    &actor,
                    &source,
                    request_id.as_deref(),
                    idempotency_key.as_deref(),
                    &err_msg,
                )
                .await;
            }
            return Err(AutumnError::bad_request_msg(err_msg));
        }
    }

    // Dry-run preview. Resolve the SAME filter across every shard with the `apply_batch_filters`
    // predicate of the real submit. Return a 200 preview with an exact matched_count, a per-shard
    // breakdown, and a bounded sample. It performs ZERO writes: no job row, no transitions, no
    // signals, and, per the read-only contract, no audit row. It skips the Signal `signal_name`
    // requirement and the signal-payload cap on purpose. The preview reports blast radius, not
    // signal validity.
    if request.dry_run {
        if request.filter.is_empty() {
            return Err(AutumnError::bad_request_msg(batch::BATCH_EMPTY_FILTER_ERR));
        }

        // Fail-closed: a totally-unconfigured storage layer is an honest error,
        // not a partial-200 (mirrors `observe_shards`). `pools_by_shard` below
        // returns the live per-shard pools. This guard still makes a boot-window
        // or misconfigured storage return the storage error, not an empty
        // fan-out.
        let _pool = api_state.storage_pool().map_err(map_error)?;
        // Fan out across the ROUTER-KNOWN shard set — every shard with a live pool AND every shard
        // the router advertises via `readable_shards`/`default_shard`. In a shard-add rollout, a
        // shard with no pool here yet goes into `unavailable_shards`, so `status` becomes
        // `partial`. Silently omitting it would let `status` read `complete` for a shard that was
        // never queried. Mirrors `observe_shards`/`workflow_count`.
        let pools = crate::shard_fanout::pools_by_shard(&api_state);
        let expected = crate::shard_fanout::expected_shards(&api_state, &pools);
        // Track how many sample rows are already pulled, to SKIP the sample
        // query on a shard once the global cap is filled (count-only
        // continuation). An unreachable shard degrades this preview to
        // `status = "partial"` instead of failing the whole request with a 500
        // (mirrors `POST /workflows/batch_reset`).
        let mut outcomes: Vec<ShardPreviewOutcome> = Vec::new();
        let mut sample_pulled: usize = 0;

        for (sid, maybe_pool) in resolve_expected_shard_pools(&expected, &pools) {
            // A shard that the router advertises, with no pool here yet (as in a
            // shard-add rollout), is reported unavailable. A default-shard
            // fallback would query the wrong DB and falsely read `complete`.
            let Some(shard_pool) = maybe_pool else {
                outcomes.push(ShardPreviewOutcome::Unavailable {
                    shard_id: sid,
                    reason: format!("shard {sid} has no configured storage pool"),
                });
                continue;
            };
            let mut conn = match acquire_conn(shard_pool).await {
                Ok(c) => c,
                Err(e) => {
                    outcomes.push(ShardPreviewOutcome::Unavailable {
                        shard_id: sid,
                        reason: format!("connection unavailable: {e}"),
                    });
                    continue;
                }
            };
            let shard_count =
                match batch::count_targets_on_shard(&mut conn, action, &request.filter).await {
                    Ok(c) => c,
                    Err(e) => {
                        outcomes.push(ShardPreviewOutcome::Unavailable {
                            shard_id: sid,
                            reason: format!("count query failed: {e}"),
                        });
                        continue;
                    }
                };
            // The cap is global across ALL shards, not per shard. Pull only
            // enough to fill it, and skip the query once it is full.
            let remaining = BATCH_DRY_RUN_SAMPLE_CAP.saturating_sub(sample_pulled);
            let sample_rows = if remaining > 0 {
                match batch::sample_targets_on_shard(
                    &mut conn,
                    action,
                    &request.filter,
                    i64::try_from(remaining).unwrap_or(i64::MAX),
                )
                .await
                {
                    Ok(rows) => rows,
                    Err(e) => {
                        outcomes.push(ShardPreviewOutcome::Unavailable {
                            shard_id: sid,
                            reason: format!("sample query failed: {e}"),
                        });
                        continue;
                    }
                }
            } else {
                Vec::new()
            };
            sample_pulled += sample_rows.len();
            outcomes.push(ShardPreviewOutcome::Counted {
                shard_id: sid,
                count: shard_count,
                sample_rows,
            });
        }

        let folded = fold_batch_shard_previews(outcomes, BATCH_DRY_RUN_SAMPLE_CAP);
        let preview = BatchOperationPreview {
            dry_run: true,
            action: action.as_str().to_string(),
            filter: request.filter,
            matched_count: folded.matched_count,
            per_shard: folded.per_shard,
            sample: folded.sample,
            sample_cap: BATCH_DRY_RUN_SAMPLE_CAP,
            sample_truncated: folded.sample_truncated,
            status: folded.status,
            unavailable_shards: folded.unavailable_shards,
        };
        return Ok((axum::http::StatusCode::OK, Json(preview)).into_response());
    }

    // A reserved signal name targets one call of one run, so a batch never needs one (issue
    // #2972). Refuse it at submit, before the job row exists. A dry run writes nothing and skips
    // this check, as it skips the other signal checks.
    if action == BatchAction::Signal
        && let Some(signal_name) = request.signal_name.as_deref()
    {
        let refusal = RefusalAudit {
            actor: &actor,
            operation: OP_BATCH_SUBMIT,
            target_type: TARGET_BATCH,
            target_id: None,
            route,
            request_id: request_id.as_deref(),
            idempotency_key: idempotency_key.as_deref(),
            source: &source,
        };
        if let Some(response) = refuse_reserved_signal(
            &api_state,
            signal_name,
            AnswerRouteForm::Execution,
            &refusal,
        )
        .await
        {
            return Ok(response);
        }
    }

    // Enforce the signal payload cap at submission. An oversized payload is
    // then rejected before the job is persisted. It does not silently bypass
    // the cap once per matched execution during dispatch. The single-signal
    // API enforces the same cap before it calls signal::send_signal.
    if action == BatchAction::Signal
        && let Some(payload) = &request.signal_payload
        && let Ok(rt) = api_state.runtime()
    {
        check_signal_payload_cap(payload, rt.registry.max_signal_payload_bytes)?;
    }

    let pool = api_state.storage_pool().map_err(map_error)?;

    // Persist the row on the default shard. The executor will fan out across
    // every configured shard at run time via iter_shards().
    let mut conn = acquire_conn(pool.default_pool()).await?;
    // The registry holds the write codec. The API mirror serves the read path, and it defaults to
    // the identity registry.
    let write_codecs = api_state.runtime().map_or_else(
        |_| api_state.payload_codecs(),
        |rt| rt.registry.payload_codecs().clone(),
    );
    let submit_result = batch::submit_batch_job_with_codecs(
        &mut conn,
        BatchSubmission {
            action,
            filter: request.filter,
            signal_name: request.signal_name,
            signal_payload: request.signal_payload,
            idempotency_key: request.idempotency_key,
            created_by: request.created_by,
        },
        &write_codecs,
    )
    .await;

    match submit_result {
        Err(e) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_BATCH_SUBMIT,
                target_type: TARGET_BATCH,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            Err(map_error(e))
        }
        Ok(job_id) => {
            let job_id_str = job_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_BATCH_SUBMIT,
                target_type: TARGET_BATCH,
                target_id: Some(job_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: idempotency_key.as_deref(),
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: None,
                source: &source,
            };
            audit::insert_audit(&mut conn, &ar)
                .await
                .map_err(map_error)?;
            Ok((
                axum::http::StatusCode::ACCEPTED,
                Json(SubmitBatchOperationResponse {
                    batch_job_id: job_id_str,
                }),
            )
                .into_response())
        }
    }
}

pub(super) async fn get_batch_operation(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
) -> Result<Json<BatchJobView>, AutumnError> {
    let job_id = parse_uuid(&id, "batch job id")?;
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;
    let row = batch::get_batch_job(&mut conn, job_id)
        .await
        .map_err(map_error)?
        .ok_or_else(|| AutumnError::not_found_msg(format!("batch job {id}")))?;
    Ok(Json(BatchJobView::from_row(row)))
}

pub(super) async fn list_batch_operations(
    Extension(api_state): Extension<HarvestApiState>,
    Query(query): Query<ListBatchOperationsQuery>,
) -> Result<Json<Vec<BatchJobView>>, AutumnError> {
    let status = query
        .status
        .as_deref()
        .map(BatchJobStatus::from_str_or_err)
        .transpose()?;
    let action = query
        .action
        .as_deref()
        .map(BatchAction::from_str_or_err)
        .transpose()?;
    let limit = query.limit.unwrap_or(50);

    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;
    let rows = batch::list_batch_jobs(
        &mut conn,
        &batch::ListFilters {
            status,
            action,
            limit,
        },
    )
    .await
    .map_err(map_error)?;
    Ok(Json(rows.into_iter().map(BatchJobView::from_row).collect()))
}

trait ParseFromStrOrErr: Sized {
    fn from_str_or_err(s: &str) -> Result<Self, AutumnError>;
}

impl ParseFromStrOrErr for BatchJobStatus {
    fn from_str_or_err(s: &str) -> Result<Self, AutumnError> {
        s.parse::<Self>().map_err(AutumnError::bad_request_msg)
    }
}

impl ParseFromStrOrErr for BatchAction {
    fn from_str_or_err(s: &str) -> Result<Self, AutumnError> {
        s.parse::<Self>().map_err(AutumnError::bad_request_msg)
    }
}
