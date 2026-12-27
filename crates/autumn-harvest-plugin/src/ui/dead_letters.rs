//! The dead letter list handler, its filters and its shard loads.

use super::DEFAULT_DLQ_PAGE_SIZE;
use super::dead_letters_render::aggregate_dead_letters_for_ui;
use super::dead_letters_render::dead_letter_summary_params;
use super::dead_letters_render::render_dead_letters_page;
use super::dead_letters_render::render_dead_letters_summary_view;
use super::forms::DeadLetterListParams;
use super::forms::DeadLetterTaskKind;
use super::forms::DeadLetterUiFilters;
use super::forms::DeadLetterUiRow;
use super::forms::ShardDeadLetterResult;
use super::workflow_list::parse_limit_query_field;
use super::workflow_list::parse_page_query_field;
use super::workflow_list::parse_refresh_query_field;
use crate::api::HarvestApiState;
use crate::api::acquire_conn;
use crate::api::audit_decoded_read;
use crate::api::decode_error_field;
use crate::api::extension_session;
use crate::api::map_error;
use crate::api::read_path_decoder;
use autumn_harvest::audit::SOURCE_UI;
use autumn_harvest::audit::TARGET_DEAD_LETTER;
use autumn_harvest::error::HarvestResult;
use autumn_harvest::error::database_error;
use autumn_harvest::models::DeadLetter;
use autumn_harvest::models::HarvestEvent;
use autumn_harvest::payload_codec::LossyDecodeOutcome;
use autumn_harvest::schema::harvest_dead_letters;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::extract::Query;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Extension;
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel::dsl::sql;
use diesel::sql_types::Bool;
use diesel::sql_types::Text;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use maud::Markup;
use std::collections::HashMap;
use std::collections::HashSet;

// ---------------------------------------------------------------------------
// Dead-letter UI
// ---------------------------------------------------------------------------

pub(super) async fn list_dead_letters_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Query(params): Query<DeadLetterListParams>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Markup, AutumnError> {
    // Read-path payload decoding (issue #608): the page is admin-gated, so an
    // arriving request passes the same predicate the decoder re-checks.
    let decoder = read_path_decoder(&api_state, extension_session(maybe_session)).await;
    let query = parse_dead_letter_page_query(&params);
    let pool = api_state.storage_pool().map_err(map_error)?;

    // Summary toggle (issue #385): the root-cause aggregation view.
    if query.summary {
        let (aggregate, group_by) =
            dead_letter_summary_params(&query.filters, params.group_by.as_deref())?;
        let (response, shard_errors) =
            aggregate_dead_letters_for_ui(&pool, &aggregate, query.filters.shard_id).await;
        return Ok(render_dead_letters_summary_view(
            &query,
            &group_by,
            &response,
            &shard_errors,
        ));
    }

    let shard_results =
        load_dead_letters_from_shards_for_ui(&pool, &query.filters, query.fetch_limit()).await;
    let total_matching = count_dead_letters_from_shards_for_ui(&pool, &query.filters).await;
    let mut paged = page_dead_letter_rows(&query, shard_results, total_matching.ok());

    if let Some(codecs) = decoder.as_ref() {
        // Read-path payload decoding (issue #608): decode each rendered row's
        // JSONB input, TEXT error, and last-events copies. Write one
        // best-effort audit row per page render that touched ≥1 envelope.
        let outcome = decode_dead_letter_rows(codecs, &mut paged.rows);
        // No live connection here: the per-shard DLQ loads are scoped inside
        // their `_from_shards_for_ui` helpers, so the pool-acquiring branch
        // is safe (PR #936 review).
        audit_decoded_read(
            &api_state,
            None,
            &headers,
            TARGET_DEAD_LETTER,
            None,
            "GET /ui/dead-letters",
            None,
            outcome,
            Some(SOURCE_UI),
        )
        .await;
    }
    Ok(render_paged_dead_letters(&query, &paged))
}

/// The parsed query of the dead-letter page.
///
/// Each backend reads the rows of the page with these filters. The parse
/// rules stay here, so the Postgres and the SQLite page agree.
#[derive(Debug, Clone)]
pub struct DeadLetterPageQuery {
    pub limit: i64,
    pub limit_raw: String,
    pub limit_error: Option<String>,
    pub page: i64,
    pub page_error: Option<String>,
    pub filters: DeadLetterUiFilters,
    pub filter_raw: DeadLetterUiFilterRaw,
    pub refresh: Option<u64>,
    pub refresh_error: Option<String>,
    pub flash: Option<String>,
    /// Whether the request asks for the summary view.
    pub summary: bool,
}

impl DeadLetterPageQuery {
    /// The rows that each shard reads: every row up to the end of the
    /// page, and one more, which says whether a next page exists.
    pub const fn fetch_limit(&self) -> i64 {
        self.page
            .saturating_mul(self.limit)
            .saturating_add(self.limit)
            .saturating_add(1)
    }
}

/// Parse the query of the dead-letter page.
pub fn parse_dead_letter_page_query(params: &DeadLetterListParams) -> DeadLetterPageQuery {
    // Issue: `page`/`limit` were still typed `Option<i64>` directly on
    // `DeadLetterListParams`. That is the same page-abort mechanism
    // #1540/#1560 already fixed on the Workflows and Workers pages. A
    // non-numeric value on either reaches this struct through a
    // hand-edited URL, a bookmarked link, or a mistyped "Per page".
    // Any of those failed axum's own query deserialization with a bare
    // 400. That 400 landed before this handler, or the filter form, ever
    // ran. It discarded every filter (`workflow_name`, `task_kind`,
    // `failed_after`, `failed_before`, `shard_id`) the operator had
    // already entered. This is the DLQ page an operator is
    // mid-incident-triage on, per docs/runbooks/harvest-alerts.md and
    // seven other runbooks that point here. Degrade to a default and
    // report the bad value inline instead.
    let (limit, limit_raw, limit_error) =
        parse_limit_query_field(params.limit.as_deref(), DEFAULT_DLQ_PAGE_SIZE);
    let (page, _page_raw, page_error) = parse_page_query_field(params.page.as_deref());
    let (filters, filter_raw) = parse_dead_letter_ui_filters(
        params.workflow_name.as_deref(),
        params.task_kind.as_deref(),
        params.failed_after.as_deref(),
        params.failed_before.as_deref(),
        params.shard_id.as_deref(),
    );

    // Same fix, `refresh` (issue #1604): reuses the DAG-detail page's own
    // `parse_refresh_query_field` (issue #1630).
    let (refresh, refresh_error) = parse_refresh_query_field(params.refresh.as_deref());
    DeadLetterPageQuery {
        limit,
        limit_raw,
        limit_error,
        page,
        page_error,
        filters,
        filter_raw,
        refresh,
        refresh_error,
        flash: params.flash.clone(),
        summary: params.view.as_deref() == Some("summary"),
    }
}

/// One page of dead-letter rows, merged over the shards.
#[derive(Debug)]
pub struct DeadLetterPage {
    pub rows: Vec<DeadLetterUiRow>,
    pub shard_errors: Vec<(ShardId, String)>,
    pub is_multi_shard: bool,
    pub has_next: bool,
    pub total: usize,
}

/// Merge the rows of each shard newest first, then cut the page.
///
/// `total_matching` is the count over every shard. `None` means a count
/// failed, so the page counts the rows that it holds.
pub fn page_dead_letter_rows(
    query: &DeadLetterPageQuery,
    shard_results: Vec<ShardDeadLetterResult>,
    total_matching: Option<usize>,
) -> DeadLetterPage {
    let is_multi_shard = shard_results.len() > 1;
    let mut shard_errors = Vec::new();
    let mut all_rows: Vec<DeadLetterUiRow> = Vec::new();
    for (shard_id, result) in shard_results {
        match result {
            Ok(rows) => all_rows.extend(rows),
            Err(error) => shard_errors.push((shard_id, error)),
        }
    }
    all_rows.sort_by(|left, right| {
        right
            .dead_letter
            .failed_at
            .cmp(&left.dead_letter.failed_at)
            .then_with(|| right.dead_letter.id.cmp(&left.dead_letter.id))
            .then_with(|| left.shard_id.as_i32().cmp(&right.shard_id.as_i32()))
    });
    let total = total_matching.unwrap_or(all_rows.len());
    let offset = usize::try_from(query.page.saturating_mul(query.limit)).unwrap_or(usize::MAX);
    let limit = usize::try_from(query.limit).unwrap_or(usize::MAX);
    let has_next = total > offset.saturating_add(limit);
    let rows = all_rows.into_iter().skip(offset).take(limit).collect();
    DeadLetterPage {
        rows,
        shard_errors,
        is_multi_shard,
        has_next,
        total,
    }
}

/// Decode the input, the error and the last events of each row in place.
/// The outcome says whether a row held an envelope, for the audit row.
pub fn decode_dead_letter_rows(
    codecs: &autumn_harvest::payload_codec::PayloadCodecs,
    rows: &mut [DeadLetterUiRow],
) -> LossyDecodeOutcome {
    let mut outcome = LossyDecodeOutcome::default();
    for row in rows {
        outcome = outcome.merged(codecs.decode_column_lossy(&mut row.dead_letter.input));
        outcome = outcome.merged(decode_error_field(codecs, &mut row.dead_letter.error));
        for event in &mut row.events {
            outcome = outcome.merged(codecs.decode_value_lossy(&mut event.event_data));
        }
    }
    outcome
}

/// Render one page of dead-letter rows.
pub fn render_paged_dead_letters(query: &DeadLetterPageQuery, paged: &DeadLetterPage) -> Markup {
    let shard_errors: Vec<(ShardId, &str)> = paged
        .shard_errors
        .iter()
        .map(|(shard_id, error)| (*shard_id, error.as_str()))
        .collect();
    render_dead_letters_page(
        &query.filters,
        &query.filter_raw,
        &paged.rows,
        &shard_errors,
        paged.is_multi_shard,
        query.page,
        query.limit,
        &query.limit_raw,
        paged.has_next,
        paged.total,
        query.refresh,
        query.refresh_error.as_deref(),
        query.flash.as_deref(),
        query.limit_error.as_deref(),
        query.page_error.as_deref(),
    )
}

/// Raw text and validation errors for the DLQ filter fields that can fail
/// to parse: `task_kind`, `failed_after`, `failed_before`. Carried alongside
/// `DeadLetterUiFilters`, which holds only the successfully parsed values.
/// This lets an invalid value's inline error and its exact typed text
/// persist. They survive the filter form, pagination, and the bulk-action
/// forms. Without this, they would revert the moment the request moves past
/// the initial submit. Same `(parsed, raw_display, error)` contract as
/// `parse_worker_status_filter` uses on the Workers page (#1378).
#[derive(Debug, Clone, Default)]
pub struct DeadLetterUiFilterRaw {
    pub(super) task_kind: String,
    pub(super) task_kind_error: Option<String>,
    pub(super) failed_after: String,
    pub(super) failed_after_error: Option<String>,
    pub(super) failed_before: String,
    pub(super) failed_before_error: Option<String>,
    pub(super) shard_id: String,
    pub(super) shard_id_error: Option<String>,
}

/// Parses the DLQ page's filters from raw query-string values. An
/// unrecognized `task_kind`, or an unparseable `failed_after`/`failed_before`,
/// used to `?`-abort the whole page. This happened before the filter form
/// ever rendered. It discarded whichever of the five filters the operator
/// had already typed. This now degrades each bad field to "not applied"
/// instead. It hands back the raw text plus an error to redisplay inline. A
/// bad value now costs one field, not the page. Same fix as
/// `parse_started_bound` (#1333) and `parse_worker_status_filter` (#1378)
/// use on the sibling list pages.
fn parse_dead_letter_ui_filters(
    workflow_name: Option<&str>,
    task_kind: Option<&str>,
    failed_after: Option<&str>,
    failed_before: Option<&str>,
    shard_id: Option<&str>,
) -> (DeadLetterUiFilters, DeadLetterUiFilterRaw) {
    let workflow_name = workflow_name
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let (task_kind, task_kind_raw, task_kind_error) = parse_dead_letter_task_kind_filter(task_kind);
    let (failed_after, failed_after_raw, failed_after_error) =
        parse_dead_letter_time_filter("failed_after", failed_after);
    let (failed_before, failed_before_raw, failed_before_error) =
        parse_dead_letter_time_filter("failed_before", failed_before);
    let (shard_id, shard_id_raw, shard_id_error) = parse_shard_id_filter("shard_id", shard_id);

    (
        DeadLetterUiFilters {
            workflow_name,
            task_kind,
            failed_after,
            failed_before,
            shard_id,
        },
        DeadLetterUiFilterRaw {
            task_kind: task_kind_raw,
            task_kind_error,
            failed_after: failed_after_raw,
            failed_after_error,
            failed_before: failed_before_raw,
            failed_before_error,
            shard_id: shard_id_raw,
            shard_id_error,
        },
    )
}

/// Parses the DLQ page's `task_kind` filter. Returns `(parsed, raw_display,
/// error)`. On an unrecognized value, `parsed` is `None`, so the filter is
/// not applied. `error` then carries a message to render next to the field.
/// `raw_display` echoes the operator's exact trimmed input. The caller uses
/// it to carry the value through pagination and resubmission.
pub(super) fn parse_dead_letter_task_kind_filter(
    raw: Option<&str>,
) -> (Option<DeadLetterTaskKind>, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (None, String::new(), None);
    };
    match trimmed.to_ascii_lowercase().as_str() {
        "activity" => (
            Some(DeadLetterTaskKind::Activity),
            trimmed.to_string(),
            None,
        ),
        "workflow" => (
            Some(DeadLetterTaskKind::Workflow),
            trimmed.to_string(),
            None,
        ),
        other => (
            None,
            trimmed.to_string(),
            Some(format!(
                "Unknown task_kind '{other}'; expected Activity or Workflow. Filter not applied."
            )),
        ),
    }
}

/// Parses one of the DLQ page's `failed_after`/`failed_before` filters with
/// the same "filter not applied, raw input carried through, error
/// redisplayed inline" contract as [`parse_dead_letter_task_kind_filter`].
pub(super) fn parse_dead_letter_time_filter(
    field: &str,
    raw: Option<&str>,
) -> (Option<Timestamp>, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (None, String::new(), None);
    };
    let Ok(parsed) = autumn_harvest::time::parse::rfc3339(trimmed) else {
        return (
            None,
            trimmed.to_string(),
            Some(format!(
                "Invalid {field}; expected RFC 3339 timestamp. Filter not applied."
            )),
        );
    };
    (Some(parsed), trimmed.to_string(), None)
}

/// Parses a `shard`/`shard_id` filter shared by the Workers, Dead-Letters,
/// and Schedules list pages. Returns `(parsed, raw_display, error)` with the
/// same "filter not applied, raw input carried through, error redisplayed
/// inline" contract as [`parse_dead_letter_time_filter`].
///
/// Issue: on all three pages this field used to be typed `Option<i32>`
/// directly on the `Query<..>` extractor struct. Axum deserializes query
/// structs before the handler body runs, so a non-numeric value never
/// reached the page's own graceful-degradation code. It failed the
/// extractor itself instead, aborting the request with a bare framework
/// 400. That happened before any `HarvestApiState`, any HTML, or any of
/// the operator's other filters were even looked at. It is the same
/// page-abort defect the sibling string filters already fix, but one
/// layer earlier and with no styled error at all.
///
/// The fix retypes the field `Option<String>` on the params struct and
/// parses it here, like every other filter on these pages. That moves the
/// failure from the extractor into the handler, where it can degrade
/// gracefully. `field` names the query parameter in the error message,
/// since the pages spell it `shard` or `shard_id`.
pub(super) fn parse_shard_id_filter(
    field: &str,
    raw: Option<&str>,
) -> (Option<i32>, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (None, String::new(), None);
    };
    let Ok(parsed) = trimmed.parse::<i32>() else {
        return (
            None,
            trimmed.to_string(),
            Some(format!(
                "Invalid {field} '{trimmed}'; expected a whole number. Filter not applied."
            )),
        );
    };
    (Some(parsed), trimmed.to_string(), None)
}

async fn load_dead_letters_from_shards_for_ui(
    pool: &crate::HarvestDbPool,
    filters: &DeadLetterUiFilters,
    limit: i64,
) -> Vec<ShardDeadLetterResult> {
    let futs: Vec<_> = pool
        .iter_shards()
        .map(|(shard_id, shard_pool)| async move {
            if filters
                .shard_id
                .is_some_and(|wanted| wanted != shard_id.as_i32())
            {
                return (shard_id, Ok(Vec::new()));
            }
            let result = async {
                let mut conn = acquire_conn(shard_pool).await.map_err(|e| e.to_string())?;
                let rows = query_dead_letters_for_ui(&mut conn, filters, limit)
                    .await
                    .map_err(|e| e.to_string())?;
                // Deduplicated. Two dead letters can share one execution.
                // An `unnest($1::uuid[])` id appearing twice would run the
                // per-id LATERAL event lookup twice for that id. The rendered
                // event count would double instead of staying capped at 10.
                let exec_ids: Vec<uuid::Uuid> = rows
                    .iter()
                    .filter_map(|d| d.workflow_exec_id)
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .collect();
                let (names, events) = load_dead_letter_details_batch(&mut conn, &exec_ids)
                    .await
                    .map_err(|e| e.to_string())?;
                let mut out = Vec::with_capacity(rows.len());
                for dead_letter in rows {
                    let workflow_name = dead_letter
                        .workflow_exec_id
                        .and_then(|id| names.get(&id).cloned());
                    let row_events = dead_letter
                        .workflow_exec_id
                        .and_then(|id| events.get(&id).cloned())
                        .unwrap_or_default();
                    out.push(DeadLetterUiRow {
                        shard_id,
                        dead_letter,
                        workflow_name,
                        events: row_events,
                    });
                }
                Ok(out)
            }
            .await;
            (shard_id, result)
        })
        .collect();
    futures::future::join_all(futs).await
}

async fn count_dead_letters_from_shards_for_ui(
    pool: &crate::HarvestDbPool,
    filters: &DeadLetterUiFilters,
) -> Result<usize, String> {
    let futs: Vec<_> = pool
        .iter_shards()
        .map(|(shard_id, shard_pool)| async move {
            if filters
                .shard_id
                .is_some_and(|wanted| wanted != shard_id.as_i32())
            {
                return Ok(0usize);
            }
            let mut conn = acquire_conn(shard_pool).await.map_err(|e| e.to_string())?;
            count_dead_letters_for_ui(&mut conn, filters)
                .await
                .map(|count| usize::try_from(count).unwrap_or(0))
                .map_err(|e| e.to_string())
        })
        .collect();
    let counts = futures::future::join_all(futs).await;
    counts.into_iter().try_fold(0usize, |acc, count| {
        count.map(|count| acc.saturating_add(count))
    })
}

macro_rules! apply_dead_letter_ui_filters {
    ($query:ident, $filters:expr) => {
        if let Some(ref workflow_name) = $filters.workflow_name {
            $query = $query.filter(
                sql::<Bool>("workflow_exec_id IN (SELECT id FROM harvest_workflow_executions WHERE workflow_name = ")
                    .bind::<Text, _>(workflow_name.clone())
                    .sql(")"),
            );
        }
        if let Some(task_kind) = $filters.task_kind {
            $query = $query.filter(
                sql::<Bool>("LOWER(task_type) = LOWER(")
                    .bind::<Text, _>(task_kind.as_db_value().to_string())
                    .sql(")"),
            );
        }
        if let Some(failed_after) = $filters.failed_after {
            $query = $query.filter(harvest_dead_letters::failed_at.ge(failed_after.to_diesel()));
        }
        if let Some(failed_before) = $filters.failed_before {
            $query = $query.filter(harvest_dead_letters::failed_at.lt(failed_before.to_diesel()));
        }
    };
}

async fn query_dead_letters_for_ui(
    conn: &mut AsyncPgConnection,
    filters: &DeadLetterUiFilters,
    limit: i64,
) -> HarvestResult<Vec<DeadLetter>> {
    let mut query = harvest_dead_letters::table
        .into_boxed()
        .order(harvest_dead_letters::failed_at.desc())
        .limit(limit);
    apply_dead_letter_ui_filters!(query, filters);
    query
        .select(DeadLetter::as_select())
        .load(conn)
        .await
        .map_err(database_error)
}

async fn count_dead_letters_for_ui(
    conn: &mut AsyncPgConnection,
    filters: &DeadLetterUiFilters,
) -> HarvestResult<i64> {
    let mut query = harvest_dead_letters::table.into_boxed();
    apply_dead_letter_ui_filters!(query, filters);
    query.count().get_result(conn).await.map_err(database_error)
}

/// Batched replacement for two lookups this function used to run once per
/// dead letter in a page (`load_dead_letter_workflow_name` and
/// `load_dead_letter_events`). A page holds up to `MAX_PAGE_SIZE` (200) rows.
/// The old shape issued up to 400 extra round trips per page load. Each
/// round trip was cheap alone, an index lookup or less. The count stayed
/// invisible in a buffer-ranked profile and dominant in a calls-ranked one.
///
/// Returns `(workflow_name_by_exec_id, last_10_events_by_exec_id)`. A dead
/// letter absent from a map had no matching row. That matches the `None` or
/// empty `Vec` the old per-row functions returned for the same case.
async fn load_dead_letter_details_batch(
    conn: &mut AsyncPgConnection,
    exec_ids: &[uuid::Uuid],
) -> HarvestResult<(
    HashMap<uuid::Uuid, String>,
    HashMap<uuid::Uuid, Vec<HarvestEvent>>,
)> {
    if exec_ids.is_empty() {
        return Ok((HashMap::new(), HashMap::new()));
    }

    let names: HashMap<uuid::Uuid, String> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq_any(exec_ids))
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::workflow_name,
        ))
        .load::<(uuid::Uuid, String)>(conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .collect();

    // One `LATERAL`-per-id "last 10" query instead of N separate
    // `ORDER BY ... LIMIT 10` queries. Each `LATERAL` subquery uses the
    // same `(workflow_exec_id, event_id)` unique key
    // the old per-row query relied on. The outer `ORDER BY` groups each
    // id's rows in ascending `event_id` order already, so no per-group
    // reverse step is needed here. The old function fetched descending
    // order and reversed each group in Rust instead.
    let rows: Vec<HarvestEvent> = diesel::sql_query(
        "SELECT e.id, e.workflow_exec_id, e.event_id, e.event_type, e.event_data, e.timestamp \
         FROM unnest($1::uuid[]) AS w(exec_id) \
         CROSS JOIN LATERAL ( \
             SELECT * FROM harvest_events \
             WHERE workflow_exec_id = w.exec_id \
             ORDER BY event_id DESC \
             LIMIT 10 \
         ) e \
         ORDER BY e.workflow_exec_id, e.event_id",
    )
    .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(exec_ids)
    .load(conn)
    .await
    .map_err(database_error)?;

    let mut events: HashMap<uuid::Uuid, Vec<HarvestEvent>> = HashMap::new();
    for event in rows {
        events
            .entry(event.workflow_exec_id)
            .or_default()
            .push(event);
    }

    Ok((names, events))
}
