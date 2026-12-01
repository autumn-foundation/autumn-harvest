//! Bulk dead-letter replay, discard and redrive routes.

use super::audit_list::audit_context;
use super::dlq::{
    DlqBulkAuditContext, DlqBulkSelector, RedriveApiBody, RedriveRequest,
    dlq_bulk_empty_filter_response, dlq_bulk_flash, dlq_form_redirect, insert_dlq_bulk_audit,
    parse_bulk_dlq_request, parse_bulk_replay_request,
};
use super::errors::map_error;
use super::lifecycle::metrics_recorder_or_noop;
use super::schedule_pause_delete::dlq_bulk_audit_reject_empty_filter;
use super::state::HarvestApiState;
use autumn_harvest::audit::{
    OP_DLQ_DISCARD_BULK, OP_DLQ_REDRIVE, OP_DLQ_REPLAY_BULK, SOURCE_API, STATUS_FAILED,
    STATUS_SUCCEEDED,
};
use autumn_harvest::dlq;
use autumn_harvest::error::{HarvestError, HarvestResult, database_error};
use autumn_harvest::models::DeadLetter;
use autumn_harvest::schema::harvest_dead_letters;
use autumn_harvest::worker::HandlerRegistry;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff_diesel::ToDiesel;

pub(super) async fn bulk_replay_dead_letters_handler(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let request = match parse_bulk_replay_request(&headers, &body) {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };
    let (actor, mut source, request_id) = audit_context(&headers, &api_state);
    if request.wants_redirect && source == SOURCE_API {
        source = "ui".to_string();
    }
    let route = "POST /dead-letters/replay";

    if request.selector.is_empty() {
        dlq_bulk_audit_reject_empty_filter(
            &api_state,
            &actor,
            &source,
            request_id.as_deref(),
            OP_DLQ_REPLAY_BULK,
            route,
        )
        .await;
        return dlq_bulk_empty_filter_response(&request);
    }

    // Dry-run previews are read-only: no audit record needed.
    if request.selector.dry_run() {
        return match bulk_replay_from_shards(&api_state, &request.selector).await {
            Ok(result) => {
                if request.wants_redirect {
                    dlq_form_redirect(
                        request.return_to.as_deref(),
                        &dlq_bulk_flash(&result, "previewed"),
                    )
                } else {
                    (axum::http::StatusCode::OK, Json(result)).into_response()
                }
            }
            Err(e) => map_error(e).into_response(),
        };
    }

    let target_id = request.selector.dead_letter_id.map(|id| id.to_string());
    let shard_id = request.selector.shard_id;
    let replay_result = bulk_replay_from_shards(&api_state, &request.selector).await;
    let audit_context = DlqBulkAuditContext {
        actor: &actor,
        source: &source,
        request_id: request_id.as_deref(),
        operation: OP_DLQ_REPLAY_BULK,
        route,
        target_id: target_id.as_deref(),
        shard_id,
    };

    match replay_result {
        Ok(result) => {
            let status = if result.acted_on == 0 && !result.failures.is_empty() {
                axum::http::StatusCode::INTERNAL_SERVER_ERROR
            } else {
                axum::http::StatusCode::OK
            };
            let (audit_status, audit_error) = if result.failures.is_empty() {
                (STATUS_SUCCEEDED, None)
            } else {
                (
                    STATUS_FAILED,
                    Some(format!("{} failures", result.failures.len())),
                )
            };
            if let Err(error) = insert_dlq_bulk_audit(
                &api_state,
                &audit_context,
                audit_status,
                audit_error.as_deref(),
            )
            .await
            {
                return error.into_response();
            }
            if request.wants_redirect {
                dlq_form_redirect(
                    request.return_to.as_deref(),
                    &dlq_bulk_flash(&result, "replayed"),
                )
            } else {
                (status, Json(result)).into_response()
            }
        }
        Err(e) => {
            let err_str = e.to_string();
            let _ = insert_dlq_bulk_audit(
                &api_state,
                &audit_context,
                STATUS_FAILED,
                Some(err_str.as_str()),
            )
            .await;
            map_error(e).into_response()
        }
    }
}

pub(super) async fn bulk_discard_dead_letters_handler(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let request = match parse_bulk_dlq_request(&headers, &body) {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };
    let (actor, mut source, request_id) = audit_context(&headers, &api_state);
    if request.wants_redirect && source == SOURCE_API {
        source = "ui".to_string();
    }
    let route = "POST /dead-letters/discard";

    if request.selector.is_empty() {
        dlq_bulk_audit_reject_empty_filter(
            &api_state,
            &actor,
            &source,
            request_id.as_deref(),
            OP_DLQ_DISCARD_BULK,
            route,
        )
        .await;
        return dlq_bulk_empty_filter_response(&request);
    }

    // Dry-run previews are read-only: no audit record needed.
    if request.selector.dry_run() {
        return match bulk_discard_from_shards(&api_state, &request.selector).await {
            Ok(result) => {
                if request.wants_redirect {
                    dlq_form_redirect(
                        request.return_to.as_deref(),
                        &dlq_bulk_flash(&result, "previewed"),
                    )
                } else {
                    (axum::http::StatusCode::OK, Json(result)).into_response()
                }
            }
            Err(e) => map_error(e).into_response(),
        };
    }

    let target_id = request.selector.dead_letter_id.map(|id| id.to_string());
    let shard_id = request.selector.shard_id;
    let discard_result = bulk_discard_from_shards(&api_state, &request.selector).await;
    let audit_context = DlqBulkAuditContext {
        actor: &actor,
        source: &source,
        request_id: request_id.as_deref(),
        operation: OP_DLQ_DISCARD_BULK,
        route,
        target_id: target_id.as_deref(),
        shard_id,
    };

    match discard_result {
        Ok(result) => {
            let status = if result.acted_on == 0 && !result.failures.is_empty() {
                axum::http::StatusCode::INTERNAL_SERVER_ERROR
            } else {
                axum::http::StatusCode::OK
            };
            let (audit_status, audit_error) = if result.failures.is_empty() {
                (STATUS_SUCCEEDED, None)
            } else {
                (
                    STATUS_FAILED,
                    Some(format!("{} failures", result.failures.len())),
                )
            };
            if let Err(error) = insert_dlq_bulk_audit(
                &api_state,
                &audit_context,
                audit_status,
                audit_error.as_deref(),
            )
            .await
            {
                return error.into_response();
            }
            if request.wants_redirect {
                dlq_form_redirect(
                    request.return_to.as_deref(),
                    &dlq_bulk_flash(&result, "discarded"),
                )
            } else {
                (status, Json(result)).into_response()
            }
        }
        Err(e) => {
            let err_str = e.to_string();
            let _ = insert_dlq_bulk_audit(
                &api_state,
                &audit_context,
                STATUS_FAILED,
                Some(err_str.as_str()),
            )
            .await;
            map_error(e).into_response()
        }
    }
}

/// The `spread_secs` each shard gets in a DLQ fan-out (issue #1832).
///
/// The default window scales with the rows in one call. Each shard sees only
/// its own rows. So with N shards, each shard gets a shorter window, and the
/// shards together start tasks N times faster than one shard. A call that
/// spans more than one shard therefore gives every shard the window of all
/// `rows` the call selects, rounded up to whole seconds. An explicit value is
/// kept.
fn fan_out_spread_secs(spread_secs: Option<u64>, rows: usize, shards: usize) -> Option<u64> {
    if spread_secs.is_some() || shards <= 1 {
        return spread_secs;
    }
    let window = dlq::redrive_spread_window(None, rows);
    Some(window.as_secs() + u64::from(window.subsec_nanos() > 0))
}

/// The rows a fan-out selects: the matches on every shard, capped at `budget`.
fn fan_out_rows(matched: usize, budget: u32) -> usize {
    matched.min(usize::try_from(budget).unwrap_or(usize::MAX))
}

async fn bulk_replay_from_shards(
    api_state: &HarvestApiState,
    selector: &DlqBulkSelector,
) -> Result<dlq::BulkDlqResult, HarvestError> {
    let pool = api_state.storage_pool()?;
    let runtime = api_state.runtime().ok();
    let registry = runtime.as_ref().map(|r| r.registry().as_ref());
    let mut total = dlq::BulkDlqResult {
        matched: 0,
        acted_on: 0,
        skipped: 0,
        ids: Vec::new(),
        dry_run: selector.dry_run(),
        failures: Vec::new(),
    };

    // Enforce the limit as a global cap across all shards, not per-shard.
    // effective_limit() is guaranteed to be in [1, 1000] so both try_from
    // conversions below are infallible in practice.
    let mut remaining: u32 =
        u32::try_from(selector.filter.effective_limit()).unwrap_or(dlq::DEFAULT_BULK_LIMIT);
    let shards = pool
        .iter_shards()
        .filter(|(shard_id, _)| selector.shard_id.is_none_or(|w| w == shard_id.as_i32()))
        .count();
    let mut spread_secs = selector.filter.spread_secs;
    // A dry run schedules nothing, so it skips the extra count.
    if spread_secs.is_none() && shards > 1 && !selector.dry_run() {
        // Size the shared window from the rows the call selects.
        let mut matched = 0_usize;
        for (shard_id, shard_pool) in pool.iter_shards() {
            if selector
                .shard_id
                .is_some_and(|wanted| wanted != shard_id.as_i32())
            {
                continue;
            }
            let mut conn = autumn_harvest::replication::fenced_checkout(shard_pool).await?;
            let n = count_api_bulk_filter_matches(&mut conn, selector).await?;
            matched = matched.saturating_add(usize::try_from(n).unwrap_or(0));
        }
        spread_secs = fan_out_spread_secs(None, fan_out_rows(matched, remaining), shards);
    }

    for (shard_id, shard_pool) in pool.iter_shards() {
        if selector
            .shard_id
            .is_some_and(|wanted| wanted != shard_id.as_i32())
        {
            continue;
        }
        let mut conn = autumn_harvest::replication::fenced_checkout(shard_pool).await?;

        if remaining == 0 {
            // Budget exhausted: count-only so matched reflects all shards.
            let shard_matched = count_api_bulk_filter_matches(&mut conn, selector)
                .await
                .map(|n| usize::try_from(n).unwrap_or(0))?;
            total.matched += shard_matched;
            continue;
        }

        let mut shard_selector = selector.clone();
        shard_selector.filter.limit = Some(remaining);
        shard_selector.filter.spread_secs = spread_secs;
        let shard_result =
            bulk_replay_dead_letters_for_selector(&mut conn, &shard_selector, registry).await?;
        // Rows consumed = acted + skipped + failed (or preview ids in dry-run).
        let consumed = shard_result.ids.len() + shard_result.skipped + shard_result.failures.len();
        remaining = remaining.saturating_sub(u32::try_from(consumed).unwrap_or(remaining));
        total.matched += shard_result.matched;
        total.acted_on += shard_result.acted_on;
        total.skipped += shard_result.skipped;
        total.ids.extend(shard_result.ids);
        total.failures.extend(shard_result.failures);
    }

    Ok(total)
}

/// `POST /dlq/redrive` (issue #510): re-enqueue dead-lettered work matching a
/// filter, reactivating `FAILED` owning executions. Idempotent and shard-aware.
pub(super) async fn redrive_dead_letters_handler(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let request = match serde_json::from_slice::<RedriveApiBody>(&body) {
        Ok(body) => body.into_request(),
        Err(e) => {
            return AutumnError::bad_request_msg(format!("invalid JSON body: {e}")).into_response();
        }
    };
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /dlq/redrive";

    if request.filter.is_empty() {
        dlq_bulk_audit_reject_empty_filter(
            &api_state,
            &actor,
            &source,
            request_id.as_deref(),
            OP_DLQ_REDRIVE,
            route,
        )
        .await;
        return AutumnError::bad_request_msg(
            "redrive filter must set at least one of queue / workflow_name / \
             dead_lettered_after / dead_lettered_before / error_contains / dead_letter_ids",
        )
        .into_response();
    }

    // Dry-run previews are read-only: no audit record needed.
    if request.filter.dry_run {
        return match redrive_from_shards(&api_state, &request).await {
            Ok(result) => (axum::http::StatusCode::OK, Json(result)).into_response(),
            Err(e) => map_error(e).into_response(),
        };
    }

    let redrive_result = redrive_from_shards(&api_state, &request).await;
    let audit_ctx = DlqBulkAuditContext {
        actor: &actor,
        source: &source,
        request_id: request_id.as_deref(),
        operation: OP_DLQ_REDRIVE,
        route,
        target_id: None,
        shard_id: request.shard_id,
    };

    match redrive_result {
        Ok(result) => {
            let status = if result.redriven == 0 && !result.failures.is_empty() {
                axum::http::StatusCode::INTERNAL_SERVER_ERROR
            } else {
                axum::http::StatusCode::OK
            };
            let (audit_status, audit_error) = if result.failures.is_empty() {
                (STATUS_SUCCEEDED, None)
            } else {
                (
                    STATUS_FAILED,
                    Some(format!("{} failures", result.failures.len())),
                )
            };
            if let Err(error) =
                insert_dlq_bulk_audit(&api_state, &audit_ctx, audit_status, audit_error.as_deref())
                    .await
            {
                return error.into_response();
            }
            (status, Json(result)).into_response()
        }
        Err(e) => {
            let err_str = e.to_string();
            let _ = insert_dlq_bulk_audit(
                &api_state,
                &audit_ctx,
                STATUS_FAILED,
                Some(err_str.as_str()),
            )
            .await;
            map_error(e).into_response()
        }
    }
}

async fn redrive_from_shards(
    api_state: &HarvestApiState,
    request: &RedriveRequest,
) -> Result<dlq::RedriveResult, HarvestError> {
    let pool = api_state.storage_pool()?;
    let runtime = api_state.runtime().ok();
    let registry = runtime.as_ref().map(|r| r.registry().as_ref());
    let metrics = metrics_recorder_or_noop(api_state);
    let reason = request.reason.as_deref();

    let mut total = dlq::RedriveResult {
        matched: 0,
        redriven: 0,
        skipped: 0,
        failed: 0,
        ids: Vec::new(),
        dry_run: request.filter.dry_run,
        failures: Vec::new(),
    };

    // Enforce `max` as a global cap across all shards, not per-shard.
    let mut remaining: u32 =
        u32::try_from(request.filter.effective_max()).unwrap_or(dlq::DEFAULT_BULK_LIMIT);
    let shards = pool
        .iter_shards()
        .filter(|(shard_id, _)| request.shard_id.is_none_or(|w| w == shard_id.as_i32()))
        .count();
    let mut spread_secs = request.filter.spread_secs;
    // A dry run schedules nothing, so it skips the extra count.
    if spread_secs.is_none() && shards > 1 && !request.filter.dry_run {
        // Size the shared window from the rows the call selects.
        let mut matched = 0_usize;
        for (shard_id, shard_pool) in pool.iter_shards() {
            if request
                .shard_id
                .is_some_and(|wanted| wanted != shard_id.as_i32())
            {
                continue;
            }
            let mut conn = autumn_harvest::replication::fenced_checkout(shard_pool).await?;
            let n = dlq::count_redrive_filter_matches(&mut conn, &request.filter).await?;
            matched = matched.saturating_add(usize::try_from(n).unwrap_or(0));
        }
        spread_secs = fan_out_spread_secs(None, fan_out_rows(matched, remaining), shards);
    }

    for (shard_id, shard_pool) in pool.iter_shards() {
        if request
            .shard_id
            .is_some_and(|wanted| wanted != shard_id.as_i32())
        {
            continue;
        }
        let mut conn = autumn_harvest::replication::fenced_checkout(shard_pool).await?;

        if remaining == 0 {
            // Budget exhausted: count-only so `matched` reflects all shards.
            let shard_matched = dlq::count_redrive_filter_matches(&mut conn, &request.filter)
                .await
                .map(|n| usize::try_from(n).unwrap_or(0))?;
            total.matched += shard_matched;
            continue;
        }

        let mut shard_filter = request.filter.clone();
        shard_filter.max = Some(remaining);
        shard_filter.spread_secs = spread_secs;
        let shard_result =
            dlq::redrive_dead_letters(&mut conn, &shard_filter, registry, reason, metrics.as_ref())
                .await?;
        let consumed = shard_result.redriven + shard_result.skipped + shard_result.failed;
        remaining = remaining.saturating_sub(u32::try_from(consumed).unwrap_or(remaining));
        total.matched += shard_result.matched;
        total.redriven += shard_result.redriven;
        total.skipped += shard_result.skipped;
        total.failed += shard_result.failed;
        total.ids.extend(shard_result.ids);
        total.failures.extend(shard_result.failures);
    }

    Ok(total)
}

async fn bulk_discard_from_shards(
    api_state: &HarvestApiState,
    selector: &DlqBulkSelector,
) -> Result<dlq::BulkDlqResult, HarvestError> {
    let pool = api_state.storage_pool()?;
    let mut total = dlq::BulkDlqResult {
        matched: 0,
        acted_on: 0,
        skipped: 0,
        ids: Vec::new(),
        dry_run: selector.dry_run(),
        failures: Vec::new(),
    };

    // Enforce the limit as a global cap across all shards, not per-shard.
    let mut remaining: u32 =
        u32::try_from(selector.filter.effective_limit()).unwrap_or(dlq::DEFAULT_BULK_LIMIT);

    for (shard_id, shard_pool) in pool.iter_shards() {
        if selector
            .shard_id
            .is_some_and(|wanted| wanted != shard_id.as_i32())
        {
            continue;
        }
        let mut conn = autumn_harvest::replication::fenced_checkout(shard_pool).await?;

        if remaining == 0 {
            // Budget exhausted: count-only so matched reflects all shards.
            let shard_matched = count_api_bulk_filter_matches(&mut conn, selector)
                .await
                .map(|n| usize::try_from(n).unwrap_or(0))?;
            total.matched += shard_matched;
            continue;
        }

        let mut shard_selector = selector.clone();
        shard_selector.filter.limit = Some(remaining);
        let shard_result =
            bulk_discard_dead_letters_for_selector(&mut conn, &shard_selector).await?;
        let consumed = shard_result.ids.len() + shard_result.skipped + shard_result.failures.len();
        remaining = remaining.saturating_sub(u32::try_from(consumed).unwrap_or(remaining));
        total.matched += shard_result.matched;
        total.acted_on += shard_result.acted_on;
        total.skipped += shard_result.skipped;
        total.ids.extend(shard_result.ids);
        total.failures.extend(shard_result.failures);
    }

    Ok(total)
}

async fn count_api_bulk_filter_matches(
    conn: &mut AsyncPgConnection,
    selector: &DlqBulkSelector,
) -> HarvestResult<i64> {
    let mut query = harvest_dead_letters::table.into_boxed();
    query = apply_api_bulk_filters(query, selector);
    // Cause dimensions (issue #613) are compute-on-read: load the SQL-filtered
    // `error` strings and count the ones passing the cause post-filter.
    if selector.filter.has_cause_filter() {
        let errors: Vec<String> = query
            .select(harvest_dead_letters::error)
            .load(conn)
            .await
            .map_err(database_error)?;
        let matched = errors
            .iter()
            .filter(|e| selector.filter.cause_matches(e))
            .count();
        return Ok(i64::try_from(matched).unwrap_or(i64::MAX));
    }
    query.count().get_result(conn).await.map_err(database_error)
}

async fn query_dead_letters_for_api_bulk(
    conn: &mut AsyncPgConnection,
    selector: &DlqBulkSelector,
) -> HarvestResult<Vec<DeadLetter>> {
    // Cause dimensions (issue #613) are compute-on-read, so the SQL row limit
    // cannot precede the post-filter (it would clip pre-filter rows). Drop the
    // SQL limit, order oldest-first, then post-filter and `take` the limit — so
    // the cause post-filter precedes the limit.
    let cause = selector.filter.has_cause_filter();
    let mut query = harvest_dead_letters::table
        .into_boxed()
        .order(harvest_dead_letters::failed_at.asc());
    if !cause {
        query = query.limit(selector.filter.effective_limit());
    }
    query = apply_api_bulk_filters(query, selector);
    let rows = query
        .select(DeadLetter::as_select())
        .load(conn)
        .await
        .map_err(database_error)?;
    if cause {
        let limit = usize::try_from(selector.filter.effective_limit()).unwrap_or(usize::MAX);
        Ok(rows
            .into_iter()
            .filter(|r| selector.filter.cause_matches(&r.error))
            .take(limit)
            .collect())
    } else {
        Ok(rows)
    }
}

fn apply_api_bulk_filters<'a>(
    mut query: harvest_dead_letters::BoxedQuery<'a, diesel::pg::Pg>,
    selector: &DlqBulkSelector,
) -> harvest_dead_letters::BoxedQuery<'a, diesel::pg::Pg> {
    if let Some(id) = selector.dead_letter_id {
        query = query.filter(harvest_dead_letters::id.eq(id));
    }
    if let Some(ref name) = selector.filter.activity_name {
        query = query.filter(harvest_dead_letters::activity_name.eq(name.clone()));
    }
    if let Some(ref task_type) = selector.task_type {
        query = query.filter(
            diesel::dsl::sql::<diesel::sql_types::Bool>("LOWER(task_type) = LOWER(")
                .bind::<diesel::sql_types::Text, _>(task_type.clone())
                .sql(")"),
        );
    }
    if let Some(ref queue) = selector.filter.queue_name {
        query = query.filter(harvest_dead_letters::queue_name.eq(queue.clone()));
    }
    if let Some(min) = selector.filter.min_attempts {
        query = query.filter(harvest_dead_letters::attempts.ge(min));
    }
    if let Some(after) = selector.filter.failed_after {
        query = query.filter(harvest_dead_letters::failed_at.ge(after.to_diesel()));
    }
    if let Some(before) = selector.filter.failed_before {
        query = query.filter(harvest_dead_letters::failed_at.lt(before.to_diesel()));
    }
    if let Some(ref workflow_name) = selector.filter.workflow_name {
        query = query.filter(
            diesel::dsl::sql::<diesel::sql_types::Bool>(
                "workflow_exec_id IN (SELECT id FROM harvest_workflow_executions WHERE workflow_name = ",
            )
            .bind::<diesel::sql_types::Text, _>(workflow_name.clone())
            .sql(")"),
        );
    }
    query
}

async fn bulk_replay_dead_letters_for_selector(
    conn: &mut AsyncPgConnection,
    selector: &DlqBulkSelector,
    registry: Option<&HandlerRegistry>,
) -> HarvestResult<dlq::BulkDlqResult> {
    let matched = count_api_bulk_filter_matches(conn, selector)
        .await
        .map(|n| usize::try_from(n).unwrap_or(0))?;
    let rows = query_dead_letters_for_api_bulk(conn, selector).await?;

    if selector.dry_run() {
        return Ok(dlq::BulkDlqResult {
            matched,
            acted_on: 0,
            skipped: 0,
            ids: rows.into_iter().map(|row| row.id.to_string()).collect(),
            dry_run: true,
            failures: Vec::new(),
        });
    }

    // The core batch spreads the replayed tasks over a window (issue #1832).
    let ids: Vec<uuid::Uuid> = rows.iter().map(|row| row.id).collect();
    let mut result =
        dlq::replay_dead_letter_batch(conn, &ids, selector.filter.spread_secs, registry).await?;
    result.matched = matched;
    Ok(result)
}

async fn bulk_discard_dead_letters_for_selector(
    conn: &mut AsyncPgConnection,
    selector: &DlqBulkSelector,
) -> HarvestResult<dlq::BulkDlqResult> {
    let matched = count_api_bulk_filter_matches(conn, selector)
        .await
        .map(|n| usize::try_from(n).unwrap_or(0))?;
    let rows = query_dead_letters_for_api_bulk(conn, selector).await?;
    let mut result = dlq::BulkDlqResult {
        matched,
        acted_on: 0,
        skipped: 0,
        ids: Vec::new(),
        dry_run: selector.dry_run(),
        failures: Vec::new(),
    };

    if selector.dry_run() {
        result.ids = rows.into_iter().map(|row| row.id.to_string()).collect();
        return Ok(result);
    }

    // One statement replaces one DELETE per row (issue #1421).
    // `dlq::discard_dead_letters_batch` binds `id = ANY($1)` as a single
    // array parameter. A 1,000-row bulk discard -- the endpoint's own
    // `MAX_BULK_LIMIT` -- costs one round trip, not 1,000. See
    // `docs/performance-dlq-bulk-discard.md`.
    //
    // A batch failure (statement timeout, lock contention) goes into
    // `result.failures` and does not propagate with `?` (PR #1422).
    // `bulk_discard_from_shards` calls this once per shard and stops
    // at the first `Err`. Raising here would abort every later shard. It
    // would also discard already-accumulated totals from earlier shards, for
    // a single Postgres-side hiccup on one shard's one statement, not a
    // per-row business failure. Returning `Ok` with `failures` populated
    // lets that loop move on to the next shard. It also lets the handler's
    // existing failures-aware status logic apply to discard exactly as it
    // already does for replay. That logic returns 500 only when nothing in
    // the whole request succeeded, and 200-with-failures otherwise.
    let ids: Vec<uuid::Uuid> = rows.iter().map(|row| row.id).collect();
    match dlq::discard_dead_letters_batch(conn, &ids).await {
        Ok(deleted_ids) => {
            let deleted: std::collections::HashSet<uuid::Uuid> = deleted_ids.into_iter().collect();
            result.ids = ids
                .iter()
                .filter(|id| deleted.contains(id))
                .map(ToString::to_string)
                .collect();
            result.acted_on = result.ids.len();
            result.skipped = ids.len() - result.acted_on;
        }
        Err(e) => {
            let reason = e.to_string();
            result.failures = ids
                .iter()
                .map(|id| dlq::BulkDlqFailure {
                    id: id.to_string(),
                    reason: reason.clone(),
                })
                .collect();
        }
    }

    Ok(result)
}

#[cfg(test)]
mod fan_out_spread_secs_tests {
    use super::fan_out_spread_secs;

    #[test]
    fn one_shard_keeps_the_per_call_default() {
        assert_eq!(fan_out_spread_secs(None, 1000, 1), None);
    }

    #[test]
    fn many_shards_share_the_window_of_all_selected_rows() {
        // Two shards of 500 rows must not each get a 30 s window.
        assert_eq!(fan_out_spread_secs(None, 1000, 2), Some(60));
        // 100 rows: 6 s. 1 row: 60 ms, rounded up to 1 s.
        assert_eq!(fan_out_spread_secs(None, 100, 4), Some(6));
        assert_eq!(fan_out_spread_secs(None, 1, 4), Some(1));
    }

    #[test]
    fn the_window_follows_the_matches_not_the_budget() {
        use super::fan_out_rows;
        // One match under the default budget of 100 waits at most 1 s, not 6 s.
        assert_eq!(fan_out_spread_secs(None, fan_out_rows(1, 100), 2), Some(1));
        // More matches than the budget scale to the budget.
        assert_eq!(fan_out_rows(5000, 1000), 1000);
    }

    #[test]
    fn an_explicit_value_is_kept() {
        assert_eq!(fan_out_spread_secs(Some(0), 1000, 4), Some(0));
        assert_eq!(fan_out_spread_secs(Some(90), 1000, 4), Some(90));
    }
}
