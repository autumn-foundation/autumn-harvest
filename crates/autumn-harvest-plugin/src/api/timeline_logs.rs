//! Workflow timeline and log routes.

use super::audit_list::parse_audit_datetime;
use super::db_access::{db_conn_for_execution, db_conn_for_execution_exact, load_execution};
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use autumn_harvest::error::HarvestError;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};

/// `GET /workflows/{id}/timeline` — reconstruct a single execution's timeline.
///
/// Purely read-only (issue #739): projects the recorded `harvest_events` history
/// into ordered per-step durations (queue-wait vs execution split, slowest step,
/// busy/wait rollup) via [`autumn_harvest::derive_timeline`]. No new events are
/// appended and no state is recomputed. Shard routing is O(1) from the
/// `ExecutionId`. An unknown execution returns a clear 404, including a classic
/// DAG run, which is not on the standard execution path.
///
/// The timeline surfaces only durations, names, ids, and outcomes. It never
/// carries an `input`/`output`/`payload`/`error`/`value` field. So read-path
/// payload decoding (issue #608) is a no-op here and is deliberately skipped
/// (no `read_path_decoder`, no `audit_decoded_read`).
pub(super) async fn get_workflow_timeline(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
) -> Result<Json<autumn_harvest::Timeline>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;

    let execution = match load_execution(&mut conn, exec_id).await {
        Ok(execution) => execution,
        Err(HarvestError::NotFound(_)) => {
            return Err(AutumnError::not_found_msg(format!(
                "workflow execution {exec_id} not found \
                 (classic DAG runs are not on the execution path)"
            )));
        }
        Err(err) => return Err(map_error(err)),
    };

    let rows = autumn_harvest::store::load_timestamped_history(&mut conn, exec_id)
        .await
        .map_err(map_error)?;

    let now = jiff::Timestamp::now();
    let timeline = autumn_harvest::derive_timeline(
        &rows,
        execution.started_at,
        now,
        execution.completed_at,
        exec_id.to_string(),
        execution.workflow_id.clone(),
        execution.workflow_name.clone(),
        execution.state.clone(),
    );

    Ok(Json(timeline))
}

// ── Durable per-execution workflow logs (issue #790) ──────────────────────

const DEFAULT_WORKFLOW_LOG_PAGE: i64 = 200;
const MAX_WORKFLOW_LOG_PAGE: i64 = 1000;

/// One durable log line as served by `GET /workflows/{id}/logs`.
#[derive(Debug, serde::Serialize)]
pub struct WorkflowLogLineResponse {
    /// Deterministic emission-order key; also the pagination cursor.
    pub seq: i64,
    /// `info` | `warn` | `error`.
    pub level: String,
    /// The author-emitted message (capped at write time).
    pub message: String,
    /// Wall-clock instant the line was persisted.
    pub occurred_at: jiff::Timestamp,
    /// `true` for the synthetic per-execution cap marker (issue #790, AC4).
    /// Omitted for ordinary lines.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub truncation_marker: bool,
}

/// Response of `GET /workflows/{id}/logs`.
#[derive(Debug, serde::Serialize)]
pub struct WorkflowLogsResponse {
    /// The execution's id (echoed).
    pub execution_id: String,
    /// The log lines for this page, in emission order.
    pub lines: Vec<WorkflowLogLineResponse>,
    /// Opaque cursor; pass as `?cursor=` for the next page. `null` = last page.
    pub next_cursor: Option<i64>,
    /// Total persisted line count for this execution, unaffected by filters.
    pub total_lines: i64,
    /// `true` when this execution hit its per-execution cap and later lines
    /// were dropped (issue #790, AC4). Independent of the current page's
    /// filters, so a `?level=error` page still reports it.
    pub truncated: bool,
}

/// Parsed `GET /workflows/{id}/logs` query: `(limit, cursor, levels, since)`.
type WorkflowLogsQueryParams = (i64, Option<i64>, Vec<String>, Option<jiff::Timestamp>);

/// Parse query parameters for `GET /workflows/{id}/logs`.
///
/// An unknown `level=` value is rejected, not silently ignored. A typo would
/// otherwise answer "no lines" for a run that has plenty. That is the worst
/// possible outcome for a triage endpoint.
pub fn parse_workflow_logs_query(
    pairs: &[(String, String)],
) -> Result<WorkflowLogsQueryParams, AutumnError> {
    let mut limit = DEFAULT_WORKFLOW_LOG_PAGE;
    let mut cursor: Option<i64> = None;
    let mut levels: Vec<String> = Vec::new();
    let mut since: Option<jiff::Timestamp> = None;

    for (k, v) in pairs {
        match k.as_str() {
            "limit" => {
                let parsed = v.parse::<i64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!(
                        "invalid limit {v:?}: must be a positive integer"
                    ))
                })?;
                if parsed <= 0 {
                    return Err(AutumnError::bad_request_msg(format!(
                        "invalid limit {parsed}: must be a positive integer"
                    )));
                }
                limit = parsed.clamp(1, MAX_WORKFLOW_LOG_PAGE);
            }
            // `after` is accepted as an alias for parity with
            // `GET /workflows/{id}/history`.
            "cursor" | "after" => {
                let parsed = v.parse::<i64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!(
                        "invalid cursor {v:?}: must be a non-negative integer"
                    ))
                })?;
                if parsed < 0 {
                    return Err(AutumnError::bad_request_msg(format!(
                        "invalid cursor {parsed}: must be non-negative"
                    )));
                }
                cursor = Some(parsed);
            }
            "level" => {
                for part in v.split(',') {
                    let part = part.trim();
                    if part.is_empty() {
                        continue;
                    }
                    let level =
                        autumn_harvest::WorkflowLogLevel::from_wire(part).ok_or_else(|| {
                            AutumnError::bad_request_msg(format!(
                                "invalid level {part:?}: expected one of info, warn, error"
                            ))
                        })?;
                    let wire = level.as_str().to_string();
                    if !levels.contains(&wire) {
                        levels.push(wire);
                    }
                }
            }
            "since" => {
                since = Some(parse_audit_datetime(v.trim())?);
            }
            _ => {}
        }
    }

    Ok((limit, cursor, levels, since))
}

/// `GET /workflows/{id}/logs` — durable per-execution author log lines.
///
/// Read-only projection of `harvest_workflow_logs` (issue #790). Lines are
/// returned in **emission order** (`seq`, the deterministic logical-position
/// key), never `occurred_at` — which is wall clock and can be non-monotonic
/// across workers.
///
/// Admin-gated, matching the sibling per-execution diagnostic reads
/// (`/awaitables`, the eligibility endpoints). A log message is free-form
/// author text that routinely carries business detail. So it gets the stricter
/// posture rather than the plain-execution-row one.
///
/// Shard routing uses the **exact** resolver, with no default-shard fallback.
/// An empty log list is a legitimate answer for a run that never logged. So a
/// mis-routed read would be indistinguishable from "this run has no logs".
/// Failing closed with a 503 keeps the answer honest.
///
/// Logs are observational only (AC7): they are not part of the event history,
/// carry no determinism guarantee, and are never read back into workflow logic.
pub(super) async fn get_workflow_logs(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<Json<WorkflowLogsResponse>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let exec_id = parse_execution_id(&id)?;
    let (limit, cursor, levels, since) = parse_workflow_logs_query(&pairs)?;

    let Some(mut conn) = db_conn_for_execution_exact(&api_state, exec_id).await? else {
        return Err(AutumnError::not_found_msg(format!(
            "workflow execution {exec_id} not found"
        )));
    };

    // Existence check first, so an unknown id is a 404 rather than an empty page.
    match load_execution(&mut conn, exec_id).await {
        Ok(_) => {}
        Err(HarvestError::NotFound(_)) => {
            return Err(AutumnError::not_found_msg(format!(
                "workflow execution {exec_id} not found"
            )));
        }
        Err(err) => return Err(map_error(err)),
    }

    let level_refs: Vec<&str> = levels.iter().map(String::as_str).collect();
    // Fetch `limit + 1` and compare, the repo's pagination idiom (see the
    // schedule-runs / audit / dead-letter loaders). A cursor emitted only
    // because the page came back full hands the caller a non-null
    // `next_cursor` with an empty follow-up page. That happens whenever the
    // remaining line count is an exact multiple of `limit`. On a capped run,
    // that spurious cursor is the `i64::MAX` marker slot.
    let mut rows = autumn_harvest::store::load_workflow_logs(
        &mut conn,
        exec_id,
        &autumn_harvest::store::WorkflowLogQuery {
            after_seq: cursor,
            since,
            levels: &level_refs,
            limit: limit.saturating_add(1),
        },
    )
    .await
    .map_err(map_error)?;
    let has_more = i64::try_from(rows.len()).unwrap_or(i64::MAX) > limit;
    if has_more {
        rows.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    }

    let total_lines = autumn_harvest::store::count_workflow_logs(&mut conn, exec_id)
        .await
        .map_err(map_error)?;

    // The cap marker is a single sentinel row at `seq = i64::MAX`; probe for it
    // directly so `truncated` is filter-independent.
    let truncated = !autumn_harvest::store::load_workflow_logs(
        &mut conn,
        exec_id,
        &autumn_harvest::store::WorkflowLogQuery {
            after_seq: Some(autumn_harvest::store::WORKFLOW_LOG_TRUNCATION_SEQ - 1),
            limit: 1,
            ..Default::default()
        },
    )
    .await
    .map_err(map_error)?
    .is_empty();

    drop(conn);

    let next_cursor = if has_more {
        rows.last().map(|r| r.seq)
    } else {
        None
    };

    let lines = rows
        .into_iter()
        .map(|r| WorkflowLogLineResponse {
            truncation_marker: r.seq == autumn_harvest::store::WORKFLOW_LOG_TRUNCATION_SEQ,
            seq: r.seq,
            level: r.level,
            message: r.message,
            occurred_at: r.occurred_at,
        })
        .collect();

    Ok(Json(WorkflowLogsResponse {
        execution_id: exec_id.to_string(),
        lines,
        next_cursor,
        total_lines,
        truncated,
    }))
}
