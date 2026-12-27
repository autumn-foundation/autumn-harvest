//! External handoff routes.

use super::db_access::acquire_conn;
use super::errors::map_error;
use super::external_activities::parse_external_token;
use super::list_filters::{DEFAULT_EXTERNAL_HANDOFF_LIMIT, MAX_EXTERNAL_HANDOFF_LIMIT};
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_detail::{
    ExternalHandoffActivity, ExternalHandoffDetailResponse, ExternalHandoffListResponse,
    ExternalHandoffResponse, ExternalHandoffShardCoverage, ExternalHandoffWorkflow,
    RedactedPayloadSummary,
};
use crate::shard_fanout::UnavailableShard;
use autumn_harvest::external_task;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};

impl From<external_task::ExternalHandoffRow> for ExternalHandoffResponse {
    fn from(row: external_task::ExternalHandoffRow) -> Self {
        let token = row.token.to_string();
        Self {
            complete_path: format!("/activities/external/{token}/complete"),
            fail_path: format!("/activities/external/{token}/fail"),
            heartbeat_path: format!("/activities/external/{token}/heartbeat"),
            token,
            workflow: ExternalHandoffWorkflow {
                execution_id: row.workflow_exec_id.to_string(),
                workflow_id: row.workflow_id,
                workflow_name: row.workflow_name,
                shard_id: row.shard_id,
            },
            activity: ExternalHandoffActivity {
                activity_id: row.activity_id.to_string(),
                activity_name: row.activity_name,
            },
            state: row.state,
            created_at: row.created_at,
            updated_at: row.updated_at,
            deadline_at: row.deadline_at,
            payloads: RedactedPayloadSummary {
                redacted: true,
                summary: "raw workflow inputs, activity inputs, outputs, signals, and secrets are redacted",
            },
        }
    }
}

pub(super) async fn list_external_handoffs(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<Json<ExternalHandoffListResponse>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let filters = parse_external_handoff_filters(&pairs)?;
    let limit = filters.limit;
    let (mut rows, coverage) = load_external_handoffs_from_shards(&api_state, &filters).await?;
    sort_external_handoff_rows(&mut rows);
    rows.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    let status = external_handoff_status(&coverage);

    Ok(Json(ExternalHandoffListResponse {
        status,
        items: rows
            .into_iter()
            .map(ExternalHandoffResponse::from)
            .collect(),
        shard_coverage: coverage,
    }))
}

pub(super) async fn get_external_handoff(
    Extension(api_state): Extension<HarvestApiState>,
    Path(token_str): Path<String>,
) -> Result<Json<ExternalHandoffDetailResponse>, AutumnError> {
    let token = parse_external_token(&token_str)?;
    let filters = external_task::ExternalHandoffFilters {
        token: Some(token),
        limit: 1,
        ..external_task::ExternalHandoffFilters::default()
    };
    let (mut rows, coverage) = load_external_handoffs_from_shards(&api_state, &filters).await?;
    sort_external_handoff_rows(&mut rows);

    let Some(row) = rows.into_iter().next() else {
        if coverage.unavailable.is_empty() {
            return Err(AutumnError::not_found_msg(format!(
                "external handoff token {token}"
            )));
        }
        return Err(AutumnError::service_unavailable_msg(format!(
            "external handoff token {token} was not found on inspected shards; unavailable shards: {}",
            unavailable_shards_summary(&coverage.unavailable)
        )));
    };

    Ok(Json(ExternalHandoffDetailResponse {
        status: external_handoff_status(&coverage),
        item: ExternalHandoffResponse::from(row),
        shard_coverage: coverage,
    }))
}

pub(super) fn parse_external_handoff_filters(
    pairs: &[(String, String)],
) -> Result<external_task::ExternalHandoffFilters, AutumnError> {
    let mut limit_raw = None;
    let mut filters =
        external_task::ExternalHandoffFilters::default().with_limit(DEFAULT_EXTERNAL_HANDOFF_LIMIT);

    for (key, value) in pairs {
        match key.as_str() {
            "state" => {
                for raw in value.split(',') {
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let state = parse_external_handoff_state(trimmed)?;
                    if !filters.states.contains(&state) {
                        filters.states.push(state);
                    }
                }
            }
            "workflow_name" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.workflow_name = Some(trimmed.to_string());
                }
            }
            "execution_id" => {
                filters.execution_id = Some(parse_execution_id(value)?);
            }
            "activity_name" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.activity_name = Some(trimmed.to_string());
                }
            }
            "token" => {
                filters.token = Some(parse_external_token(value)?);
            }
            "shard_id" | "shard" => {
                let shard_id = value.parse::<i32>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid shard_id '{value}'"))
                })?;
                filters.shard_id = Some(shard_id);
            }
            "due_before" => {
                filters.due_before = Some(parse_external_handoff_datetime(value, "due_before")?);
            }
            "updated_before" => {
                filters.updated_before =
                    Some(parse_external_handoff_datetime(value, "updated_before")?);
            }
            "limit" => {
                let parsed = value.parse::<i64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid limit '{value}'"))
                })?;
                limit_raw = Some(parsed);
            }
            _ => {}
        }
    }

    let limit = limit_raw
        .unwrap_or(DEFAULT_EXTERNAL_HANDOFF_LIMIT)
        .clamp(1, MAX_EXTERNAL_HANDOFF_LIMIT);
    Ok(filters.with_limit(limit))
}

fn parse_external_handoff_state(raw: &str) -> Result<String, AutumnError> {
    let normalized = raw
        .chars()
        .filter(|ch| *ch != '_' && *ch != '-')
        .flat_map(char::to_lowercase)
        .collect::<String>();
    let state = match normalized.as_str() {
        "pending" => "PENDING",
        "completed" => "COMPLETED",
        "failed" => "FAILED",
        "timedout" => "TIMED_OUT",
        "cancelled" | "canceled" => "CANCELLED",
        _ => {
            return Err(AutumnError::bad_request_msg(format!(
                "unknown external handoff state '{raw}'; expected one of {:?}",
                external_task::KNOWN_EXTERNAL_TASK_STATES
            )));
        }
    };
    Ok(state.to_string())
}

fn parse_external_handoff_datetime(raw: &str, label: &str) -> Result<jiff::Timestamp, AutumnError> {
    autumn_harvest::time::parse::rfc3339(raw).map_err(|_| {
        AutumnError::bad_request_msg(format!(
            "invalid {label} '{raw}'; expected RFC 3339 format, e.g. 2026-05-08T00:00:00Z"
        ))
    })
}

async fn load_external_handoffs_from_shards(
    api_state: &HarvestApiState,
    filters: &external_task::ExternalHandoffFilters,
) -> Result<
    (
        Vec<external_task::ExternalHandoffRow>,
        ExternalHandoffShardCoverage,
    ),
    AutumnError,
> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut rows = Vec::new();
    let mut inspected_shards = Vec::new();
    let mut matched_shards = Vec::new();
    let mut unavailable_shards = Vec::new();
    let mut matched_target = false;

    for (shard, shard_pool) in pool.iter_shards() {
        let shard_id = shard.as_i32();
        if filters.shard_id.is_some_and(|target| target != shard_id) {
            continue;
        }
        matched_target = true;

        let mut conn = match acquire_conn(shard_pool).await {
            Ok(conn) => conn,
            Err(error) => {
                unavailable_shards.push(UnavailableShard {
                    shard_id,
                    reason: error.to_string(),
                });
                continue;
            }
        };
        inspected_shards.push(shard_id);

        match external_task::list_external_handoffs(&mut conn, filters).await {
            Ok(mut shard_rows) => {
                if !shard_rows.is_empty() {
                    matched_shards.push(shard_id);
                }
                rows.append(&mut shard_rows);
            }
            Err(error) => unavailable_shards.push(UnavailableShard {
                shard_id,
                reason: error.to_string(),
            }),
        }
    }

    if let Some(shard_id) = filters.shard_id
        && !matched_target
    {
        unavailable_shards.push(UnavailableShard {
            shard_id,
            reason: "shard pool is not configured".to_string(),
        });
    }

    inspected_shards.sort_unstable();
    inspected_shards.dedup();
    matched_shards.sort_unstable();
    matched_shards.dedup();
    unavailable_shards.sort_by_key(|shard| shard.shard_id);

    Ok((
        rows,
        ExternalHandoffShardCoverage {
            inspected: inspected_shards,
            matched: matched_shards,
            unavailable: unavailable_shards,
        },
    ))
}

fn sort_external_handoff_rows(rows: &mut [external_task::ExternalHandoffRow]) {
    rows.sort_by(|left, right| {
        left.deadline_at
            .cmp(&right.deadline_at)
            .then_with(|| right.updated_at.cmp(&left.updated_at))
            .then_with(|| left.token.as_uuid().cmp(&right.token.as_uuid()))
    });
}

fn external_handoff_status(coverage: &ExternalHandoffShardCoverage) -> String {
    if coverage.unavailable.is_empty() {
        "ok"
    } else if coverage.inspected.is_empty() {
        "unavailable"
    } else {
        "partial"
    }
    .to_string()
}

fn unavailable_shards_summary(shards: &[UnavailableShard]) -> String {
    shards
        .iter()
        .map(|shard| format!("{} ({})", shard.shard_id, shard.reason))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The handoff filters of a raw list query, parsed as on Postgres.
///
/// The SQLite plugin reads the same query keys with this parser. So a key
/// has the same meaning on both backends.
#[cfg(feature = "sqlite")]
pub fn parse_external_handoff_query(
    raw_query: Option<&str>,
) -> Result<external_task::ExternalHandoffFilters, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query)?;
    parse_external_handoff_filters(&pairs)
}

/// The rows and the shard coverage of one observation for each store file.
///
/// A filter on a shard that no file serves inspects nothing. It names that
/// shard as unavailable, as the Postgres fan-out does for a shard with no
/// pool. The rows come back in the Postgres order.
#[cfg(feature = "sqlite")]
fn observed_handoffs(
    observations: Vec<crate::shard_fanout::ShardObservation<external_task::ExternalHandoffRow>>,
    target: Option<i32>,
) -> (
    Vec<external_task::ExternalHandoffRow>,
    ExternalHandoffShardCoverage,
) {
    let mut rows = Vec::new();
    let mut coverage = ExternalHandoffShardCoverage {
        inspected: Vec::new(),
        matched: Vec::new(),
        unavailable: Vec::new(),
    };
    let mut matched_target = false;
    for observation in observations {
        let shard_id = observation.shard_id;
        if target.is_some_and(|target| target != shard_id) {
            continue;
        }
        matched_target = true;
        if let Some(reason) = observation.error {
            coverage
                .unavailable
                .push(UnavailableShard { shard_id, reason });
            continue;
        }
        coverage.inspected.push(shard_id);
        if !observation.rows.is_empty() {
            coverage.matched.push(shard_id);
        }
        rows.extend(observation.rows);
    }
    if let Some(shard_id) = target
        && !matched_target
    {
        coverage.unavailable.push(UnavailableShard {
            shard_id,
            reason: "shard pool is not configured".to_string(),
        });
    }
    coverage.inspected.sort_unstable();
    coverage.matched.sort_unstable();
    coverage.unavailable.sort_by_key(|shard| shard.shard_id);
    sort_external_handoff_rows(&mut rows);
    (rows, coverage)
}

/// The list body of a store with one observation for each file.
///
/// The body has the Postgres shape, field for field. The rows take the
/// Postgres order, cut to the limit of `filters`.
#[cfg(feature = "sqlite")]
pub fn fanout_handoff_list(
    observations: Vec<crate::shard_fanout::ShardObservation<external_task::ExternalHandoffRow>>,
    filters: &external_task::ExternalHandoffFilters,
) -> serde_json::Value {
    let (mut rows, coverage) = observed_handoffs(observations, filters.shard_id);
    rows.truncate(usize::try_from(filters.limit).unwrap_or(usize::MAX));
    let body = ExternalHandoffListResponse {
        status: external_handoff_status(&coverage),
        items: rows
            .into_iter()
            .map(ExternalHandoffResponse::from)
            .collect(),
        shard_coverage: coverage,
    };
    serde_json::to_value(body).unwrap_or(serde_json::Value::Null)
}

/// The detail body of `token` in a store with one observation for each file.
///
/// A missing row is a `404` when every file answered, and a `503` that
/// names the unread files otherwise, as on Postgres.
#[cfg(feature = "sqlite")]
pub fn fanout_handoff_detail(
    observations: Vec<crate::shard_fanout::ShardObservation<external_task::ExternalHandoffRow>>,
    token: autumn_harvest::types::ExternalActivityToken,
) -> Result<serde_json::Value, AutumnError> {
    let (rows, coverage) = observed_handoffs(observations, None);
    let Some(row) = rows.into_iter().next() else {
        if coverage.unavailable.is_empty() {
            return Err(AutumnError::not_found_msg(format!(
                "external handoff token {token}"
            )));
        }
        return Err(AutumnError::service_unavailable_msg(format!(
            "external handoff token {token} was not found on inspected shards; unavailable shards: {}",
            unavailable_shards_summary(&coverage.unavailable)
        )));
    };
    let body = ExternalHandoffDetailResponse {
        status: external_handoff_status(&coverage),
        item: ExternalHandoffResponse::from(row),
        shard_coverage: coverage,
    };
    Ok(serde_json::to_value(body).unwrap_or(serde_json::Value::Null))
}
