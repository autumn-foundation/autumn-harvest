//! The dead-letter routes on SQLite, as on Postgres.
//!
//! Each route keeps its Postgres path, gate, body, status codes and audit
//! row. The request parsers and the answer types are those of the Postgres
//! routes, so the two backends cannot drift on a field.
//!
//! - `GET /dead-letters` lists the rows, newest first, with the runbook of
//!   the workflow type of each row.
//! - `GET /dead-letters/aggregate` groups the rows by the shared grouping.
//! - `POST /dead-letters/replay` and `/discard` act on the rows of a bulk
//!   filter. A form post answers a redirect to the Vantage page.
//! - `POST /dead-letters/{id}/replay` replays one row.
//! - `POST /dlq/redrive` reopens the `FAILED` runs of the matched rows.
//!
//! Each Harvest file is one shard, as `super::fanout` names it. Each route
//! reads and changes every file of its request, as a Postgres route spans
//! the shards:
//!
//! ```text
//! one Harvest file ─────────► shard 0
//! a tenant route ───────────► the file of the tenant
//! slot mode: each slot file ► its slot, then the control file
//! ```
//!
//! - The list merges the rows of each file newest first, and the aggregate
//!   merges the partial of each file. A file that fails to read makes the
//!   answer `partial`.
//! - A bulk call caps its rows over all files, in shard order. A file past
//!   the cap only counts its matches. A `shard_id` selects the rows of that
//!   file only, and a shard that no file serves selects no row.
//! - The single replay acts in the file that holds the row. A history cap
//!   writes the row into the file of its run, so that is the slot of its
//!   exec id.
//! - A write on a file that another process drives goes through the inbox
//!   to that driver, as a front start does. A slot with no file holds no
//!   row, so a write never creates one.
//!
//! A run here has no task row. So a replay schedules nothing: the drive
//! pass drives each running run already. The single replay answers the run
//! id as its `task_id`.
//!
//! A replay or a redrive of a `CALLBACK` dead letter redrives its
//! completion delivery, as on Postgres. The single replay then answers the
//! delivery id as its `task_id`.

// An audit route label such as `POST /dead-letters/{id}/replay` names an
// axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::audit::{
    OP_DLQ_DISCARD_BULK, OP_DLQ_REDRIVE, OP_DLQ_REPLAY, OP_DLQ_REPLAY_BULK, OP_PAYLOAD_DECODE_READ,
    SOURCE_API, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_DEAD_LETTER,
};
use autumn_harvest::dlq_model::{
    BulkDlqResult, DEFAULT_BULK_LIMIT, DlqAggregateParams, RedriveFilter, RedriveResult,
    merge_dlq_aggregates,
};
use autumn_harvest::payload_codec::LossyDecodeOutcome;
use autumn_harvest_sqlite::{DeadLetter, DeadLetterSelection, SqliteError};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::{Path, Query, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router, middleware};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::api::{ApiState, map_error};
use super::fanout::ShardFile;
use super::front::{DeadLetterBulk, Forward, WireSelection};
use super::ops::{Audit, AuditOutcome, audit_outcome};
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::{
    DeadLetterListQuery, DlqBulkSelector, HarvestApiState, ParsedBulkDlqRequest, RedriveApiBody,
    ReplayDeadLetterResponse, dlq_bulk_empty_filter_response, dlq_bulk_flash, dlq_form_redirect,
    parse_bulk_dlq_request, parse_bulk_replay_request,
};
use crate::shard_fanout::{FanoutRows, ShardObservation, collect_fanout_rows, newest_first};

const LIST_ROUTE: &str = "GET /dead-letters";
const REPLAY_ROUTE: &str = "POST /dead-letters/{id}/replay";
const REDRIVE_ROUTE: &str = "POST /dlq/redrive";

/// The audit summary of a bulk call with no criterion, as on Postgres.
const EMPTY_FILTER: &str = "empty bulk filter";

/// The dead-letter routes. Each needs harvest admin, as on Postgres. The
/// two bulk routes take Vantage form posts, so they also need a same-origin
/// request.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    let same_origin = middleware::from_fn(crate::same_origin::require_same_origin);
    Router::new()
        .route("/dead-letters", get(list).route_layer(admin.clone()))
        .route(
            "/dead-letters/aggregate",
            get(aggregate).route_layer(admin.clone()),
        )
        .route(
            "/dead-letters/replay",
            post(bulk_replay)
                .route_layer(admin.clone())
                .route_layer(same_origin.clone()),
        )
        .route(
            "/dead-letters/discard",
            post(bulk_discard)
                .route_layer(admin.clone())
                .route_layer(same_origin),
        )
        .route(
            "/dead-letters/{id}/replay",
            post(replay).route_layer(admin.clone()),
        )
        .route("/dlq/redrive", post(redrive).route_layer(admin))
}

/// `{id}`, by name, so a tenant route can add `{tenant}`.
#[derive(Deserialize)]
struct IdParams {
    id: String,
}

/// One row of the list, in the Postgres shape: the stored row and the
/// runbook of its workflow type.
#[derive(Serialize)]
struct ListedDeadLetter {
    #[serde(flatten)]
    dead_letter: DeadLetter,
    runbook_url: Option<String>,
}

/// Write one audit row on the dead letters, best effort.
async fn audit(
    state: &ApiState,
    headers: &HeaderMap,
    (operation, route, target): (&str, &str, Option<&str>),
    outcome: &AuditOutcome<'_>,
) {
    let row = Audit {
        operation,
        target_type: TARGET_DEAD_LETTER,
        target_id: target,
        route,
    };
    audit_outcome(state, headers, &row, outcome).await;
}

/// The outcome of a failed call with `summary`.
const fn failed(summary: Option<&str>) -> AuditOutcome<'_> {
    AuditOutcome {
        status: STATUS_FAILED,
        summary,
        shard_id: None,
        idempotency_key: None,
        actor: None,
        source: None,
    }
}

/// `GET /dead-letters`.
///
/// `limit` is 50 by default and at most 200. `owner` keeps the rows of one
/// triage owner. Each file gives its newest `limit` rows, and the merge
/// keeps the newest `limit` of all. A run here stores no runbook, so the
/// runbook comes from the registered workflow type of the row. Postgres
/// copies the same value from that type at the start of the run.
async fn list(
    State(state): State<ApiState>,
    Query(query): Query<DeadLetterListQuery>,
    headers: HeaderMap,
    session: Option<Extension<Session>>,
) -> Result<Json<Value>, AutumnError> {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let owner = query.owner;
    // A slot of another host answers through its owner. Each host keeps the
    // same workflow types, so the runbook comes from the catalog here.
    let catalog = state.handle()?;
    let observations = super::fanout::observe_owned(&state, |_| ReadDeadLetters {
        limit,
        owner: owner.clone(),
    })
    .await
    .into_iter()
    .map(|observation| ShardObservation {
        shard_id: observation.shard_id,
        rows: observation
            .rows
            .into_iter()
            .map(|dead_letter| listed(&catalog, dead_letter))
            .collect(),
        error: observation.error,
    })
    .collect();
    let FanoutRows {
        rows: mut listed,
        status,
        unavailable_shards,
    } = newest_first(collect_fanout_rows(observations), limit, |row| {
        (row.dead_letter.failed_at, row.dead_letter.id)
    });
    if let Some(codecs) = super::decode::decoder(&state, session).await {
        let mut outcome = LossyDecodeOutcome::default();
        for row in &mut listed {
            let row = &mut row.dead_letter;
            outcome = outcome.merged(codecs.decode_column_lossy(&mut row.input));
            outcome = outcome.merged(crate::api::decode_error_field(&codecs, &mut row.error));
        }
        if outcome.touched() {
            let decoded = AuditOutcome {
                status: STATUS_SUCCEEDED,
                shard_id: Some(super::fanout::request_shard(&state)),
                ..AuditOutcome::default()
            };
            audit(
                &state,
                &headers,
                (OP_PAYLOAD_DECODE_READ, LIST_ROUTE, None),
                &decoded,
            )
            .await;
        }
    }
    crate::api::fanout_list_json("dead_letters", listed, status, &unavailable_shards)
}

/// The newest dead letters of one file, as a read-only front op. The owner
/// of a slot of another host answers it through the inbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadDeadLetters {
    limit: i64,
    owner: Option<String>,
}

impl super::front::Forward for ReadDeadLetters {
    type Output = Vec<DeadLetter>;
    const READ: bool = true;

    /// A missing slot file holds no dead letter.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { limit, owner } = self;
        file.read(move |reader| reader.list_dead_letters(limit, owner.as_deref()))
            .await
    }
}

/// `dead_letter` with the runbook of its workflow type in `handle`.
fn listed(handle: &HarvestSqlite, dead_letter: DeadLetter) -> ListedDeadLetter {
    let runbook_url = dead_letter
        .workflow_name
        .as_deref()
        .and_then(|name| handle.workflow_info(name))
        .and_then(|info| info.runbook_url)
        .map(ToOwned::to_owned);
    ListedDeadLetter {
        dead_letter,
        runbook_url,
    }
}

/// `GET /dead-letters/aggregate`. Each file gives one partial, and the
/// shared merge shapes them, as on Postgres.
async fn aggregate(
    State(state): State<ApiState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<Value>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw.as_deref())?;
    let params = DlqAggregateParams::from_query_pairs(&pairs, jiff::Timestamp::now())
        .map_err(AutumnError::bad_request_msg)?;
    let observations = super::fanout::observe(&state, |_, handle| {
        let read = params.clone();
        async move {
            handle
                .read(move |reader| reader.aggregate_dead_letters(&read))
                .await
                .map(|partial| vec![partial])
        }
    })
    .await;
    let FanoutRows {
        rows: partials,
        status,
        unavailable_shards,
    } = collect_fanout_rows(observations);
    let merged = merge_dlq_aggregates(&params, partials);
    let mut value = serde_json::to_value(merged).map_err(|error| json_error(&error))?;
    if let Value::Object(map) = &mut value {
        map.insert(
            "status".to_owned(),
            serde_json::to_value(status).map_err(|error| json_error(&error))?,
        );
        map.insert(
            "unavailable_shards".to_owned(),
            serde_json::to_value(unavailable_shards).map_err(|error| json_error(&error))?,
        );
    }
    Ok(Json(value))
}

/// The `500` of a body that does not serialize.
fn json_error(error: &serde_json::Error) -> AutumnError {
    AutumnError::internal_server_error_msg(error.to_string())
}

/// `POST /dead-letters/{id}/replay`.
///
/// A malformed id is a `400`, an unknown id a `404`, and a run that is not
/// running a `409`, as on Postgres. Each outcome writes one audit row.
async fn replay(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<ReplayDeadLetterResponse>), AutumnError> {
    let dead_letter_id = match crate::api::parse_uuid(&id, "dead-letter id") {
        Ok(dead_letter_id) => dead_letter_id,
        Err(error) => {
            let labels = (OP_DLQ_REPLAY, REPLAY_ROUTE, Some(id.as_str()));
            audit(
                &state,
                &headers,
                labels,
                &failed(Some("malformed dead-letter id")),
            )
            .await;
            return Err(error);
        }
    };
    let target = dead_letter_id.to_string();
    let labels = (OP_DLQ_REPLAY, REPLAY_ROUTE, Some(target.as_str()));
    match replay_in_files(&state, dead_letter_id).await {
        Ok(exec) => {
            let succeeded = AuditOutcome {
                status: STATUS_SUCCEEDED,
                ..AuditOutcome::default()
            };
            audit(&state, &headers, labels, &succeeded).await;
            Ok((
                StatusCode::ACCEPTED,
                Json(ReplayDeadLetterResponse {
                    ok: true,
                    dead_letter_id: target,
                    task_id: exec.to_string(),
                }),
            ))
        }
        Err(error) => {
            let summary = error.to_string();
            audit(&state, &headers, labels, &failed(Some(&summary))).await;
            Err(error)
        }
    }
}

/// Replay `id` in the file that holds it, as the Postgres replay tries
/// each shard. A file that fails to open or to read fails the replay. The
/// owner of a slot of another host reads and replays its file.
async fn replay_in_files(state: &ApiState, id: uuid::Uuid) -> Result<uuid::Uuid, AutumnError> {
    let mut files = super::fanout::scoped_files(state, None);
    while let Some(ShardFile { file, .. }) = files.next().await {
        let Some(handle) = file.map_err(map_error)? else {
            continue;
        };
        let held = handle
            .forward(HoldsDeadLetter { id })
            .await
            .map_err(map_error)?;
        if !held {
            continue;
        }
        return handle
            .replay_dead_letter(id)
            .await
            .map_err(|error| match error {
                HarvestSqliteError::Sqlite(error) => replay_refusal(id, error),
                other => map_error(other),
            });
    }
    Err(AutumnError::not_found_msg(format!("dead-letter {id}")))
}

/// The HTTP form of a refused replay, with the Postgres text and status.
fn replay_refusal(id: uuid::Uuid, error: SqliteError) -> AutumnError {
    match error {
        SqliteError::DeadLetterNotFound(_) => {
            AutumnError::not_found_msg(format!("dead-letter {id}"))
        }
        SqliteError::WorkflowNotRunning { execution_id, .. } => {
            AutumnError::bad_request_msg(format!("workflow not running: {execution_id}"))
                .with_status(StatusCode::CONFLICT)
        }
        // A `CALLBACK` row whose delivery is not `FAILED` is a Postgres
        // `Config` error, so a `400` with its text.
        SqliteError::DeadLetterRefused(text) => AutumnError::bad_request_msg(text),
        other => map_error(HarvestSqliteError::from(other)),
    }
}

/// The two bulk calls.
#[derive(Clone, Copy)]
enum Bulk {
    Replay,
    Discard,
}

impl Bulk {
    const fn operation(self) -> &'static str {
        match self {
            Self::Replay => OP_DLQ_REPLAY_BULK,
            Self::Discard => OP_DLQ_DISCARD_BULK,
        }
    }

    const fn route(self) -> &'static str {
        match self {
            Self::Replay => "POST /dead-letters/replay",
            Self::Discard => "POST /dead-letters/discard",
        }
    }

    const fn verb(self) -> &'static str {
        match self {
            Self::Replay => "replayed",
            Self::Discard => "discarded",
        }
    }

    const fn wire(self) -> DeadLetterBulk {
        match self {
            Self::Replay => DeadLetterBulk::Replay,
            Self::Discard => DeadLetterBulk::Discard,
        }
    }
}

/// `POST /dead-letters/replay`. The body also takes `spread_secs`, as on
/// Postgres. It spreads the redriven deliveries of `CALLBACK` rows. A run
/// row schedules nothing, so the window does not change it.
async fn bulk_replay(
    State(state): State<ApiState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    match parse_bulk_replay_request(&headers, &body) {
        Ok(request) => bulk(&state, &headers, &request, Bulk::Replay).await,
        Err(error) => error.into_response(),
    }
}

/// `POST /dead-letters/discard`.
async fn bulk_discard(
    State(state): State<ApiState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    match parse_bulk_dlq_request(&headers, &body) {
        Ok(request) => bulk(&state, &headers, &request, Bulk::Discard).await,
        Err(error) => error.into_response(),
    }
}

/// One bulk call, as the Postgres handlers run it.
///
/// An empty filter is a `400` with a failed audit row. A dry run writes no
/// audit row. A call that acts on no row and fails on some answers `500`.
/// A form post answers a redirect with a flash, and its audit row names the
/// `ui` source.
async fn bulk(
    state: &ApiState,
    headers: &HeaderMap,
    request: &ParsedBulkDlqRequest,
    call: Bulk,
) -> Response {
    let (_, source, _) = crate::api::audit_context(headers, &state.flags);
    let source = (request.wants_redirect && source == SOURCE_API).then_some("ui");
    let selector = &request.selector;
    if selector.is_empty() {
        let outcome = AuditOutcome {
            source,
            ..failed(Some(EMPTY_FILTER))
        };
        audit(
            state,
            headers,
            (call.operation(), call.route(), None),
            &outcome,
        )
        .await;
        return dlq_bulk_empty_filter_response(request);
    }
    let result = run_bulk(state, selector, call).await;
    if selector.dry_run() {
        return match result {
            Ok(result) => bulk_answer(request, &result, "previewed", StatusCode::OK),
            Err(error) => error.into_response(),
        };
    }
    let target = selector.dead_letter_id.map(|id| id.to_string());
    let labels = (call.operation(), call.route(), target.as_deref());
    match result {
        Ok(result) => {
            let status = if result.acted_on == 0 && !result.failures.is_empty() {
                StatusCode::INTERNAL_SERVER_ERROR
            } else {
                StatusCode::OK
            };
            let summary = failures_summary(result.failures.len());
            let outcome = AuditOutcome {
                status: if summary.is_some() {
                    STATUS_FAILED
                } else {
                    STATUS_SUCCEEDED
                },
                summary: summary.as_deref(),
                shard_id: selector.shard_id,
                source,
                ..AuditOutcome::default()
            };
            audit(state, headers, labels, &outcome).await;
            bulk_answer(request, &result, call.verb(), status)
        }
        Err(error) => {
            let summary = error.to_string();
            let outcome = AuditOutcome {
                shard_id: selector.shard_id,
                source,
                ..failed(Some(&summary))
            };
            audit(state, headers, labels, &outcome).await;
            error.into_response()
        }
    }
}

/// The audit summary of a call with `failures` failed rows, if any.
fn failures_summary(failures: usize) -> Option<String> {
    (failures > 0).then(|| format!("{failures} failures"))
}

/// The answer of a bulk call: a redirect for a form post, else the JSON.
fn bulk_answer(
    request: &ParsedBulkDlqRequest,
    result: &BulkDlqResult,
    verb: &str,
    status: StatusCode,
) -> Response {
    if request.wants_redirect {
        dlq_form_redirect(request.return_to.as_deref(), &dlq_bulk_flash(result, verb))
    } else {
        (status, Json(result)).into_response()
    }
}

/// Run one bulk call on the files of the request, as the Postgres bulk
/// calls run over the shards.
///
/// The limit caps the rows over all files. A file past the cap only counts
/// its matches, so `matched` counts every file. A replay over several files
/// gives each file the spread window of all the rows that it selects.
async fn run_bulk(
    state: &ApiState,
    selector: &DlqBulkSelector,
    call: Bulk,
) -> Result<BulkDlqResult, AutumnError> {
    let selection = DeadLetterSelection {
        filter: selector.filter.clone(),
        dead_letter_id: selector.dead_letter_id,
        task_type: selector.task_type.clone(),
    };
    let mut total = BulkDlqResult {
        matched: 0,
        acted_on: 0,
        skipped: 0,
        ids: Vec::new(),
        dry_run: selector.dry_run(),
        failures: Vec::new(),
    };
    let mut remaining =
        u32::try_from(selector.filter.effective_limit()).unwrap_or(DEFAULT_BULK_LIMIT);
    let shards = super::fanout::scoped_shards(state, selector.shard_id).len();
    let mut spread_secs = selector.filter.spread_secs;
    // A dry run schedules nothing, so it skips the extra count.
    if matches!(call, Bulk::Replay) && spread_secs.is_none() && shards > 1 && !selector.dry_run() {
        let matched = count_bulk(state, selector.shard_id, &selection).await?;
        spread_secs = crate::api::fan_out_spread_secs(
            None,
            crate::api::fan_out_rows(matched, remaining),
            shards,
        );
    }
    let mut files = super::fanout::scoped_files(state, selector.shard_id);
    while let Some(ShardFile { file, .. }) = files.next().await {
        let Some(handle) = file.map_err(map_error)? else {
            continue;
        };
        if remaining == 0 {
            total.matched += bulk_matches(&handle, &selection).await?;
            continue;
        }
        let mut scoped = selection.clone();
        scoped.filter.limit = Some(remaining);
        if matches!(call, Bulk::Replay) {
            scoped.filter.spread_secs = spread_secs;
        }
        let result = handle
            .bulk_dead_letters(scoped, call.wire())
            .await
            .map_err(map_error)?;
        let consumed = result.ids.len() + result.skipped + result.failures.len();
        remaining = remaining.saturating_sub(u32::try_from(consumed).unwrap_or(remaining));
        total.matched += result.matched;
        total.acted_on += result.acted_on;
        total.skipped += result.skipped;
        total.ids.extend(result.ids);
        total.failures.extend(result.failures);
    }
    Ok(total)
}

/// The rows that `selection` matches in the file `handle`, before its
/// limit.
async fn bulk_matches(
    handle: &HarvestSqlite,
    selection: &DeadLetterSelection,
) -> Result<usize, AutumnError> {
    let count = handle
        .forward(CountBulkMatches {
            selection: selection.clone().into(),
        })
        .await
        .map_err(map_error)?;
    Ok(usize::try_from(count).unwrap_or(0))
}

/// The rows that `selection` matches in the files of `scope`.
async fn count_bulk(
    state: &ApiState,
    scope: Option<i32>,
    selection: &DeadLetterSelection,
) -> Result<usize, AutumnError> {
    let mut matched = 0_usize;
    let mut files = super::fanout::scoped_files(state, scope);
    while let Some(ShardFile { file, .. }) = files.next().await {
        if let Some(handle) = file.map_err(map_error)? {
            matched = matched.saturating_add(bulk_matches(&handle, selection).await?);
        }
    }
    Ok(matched)
}

/// The rows that `filter` matches in the file `handle`, before its cap.
async fn redrive_matches(
    handle: &HarvestSqlite,
    filter: &RedriveFilter,
) -> Result<usize, AutumnError> {
    let count = handle
        .forward(CountRedriveMatches {
            filter: filter.clone(),
        })
        .await
        .map_err(map_error)?;
    Ok(usize::try_from(count).unwrap_or(0))
}

/// Redrive the rows that `filter` matches on the files of `scope`, as the
/// Postgres redrive runs over the shards. The cap and the spread window
/// span the files, as in [`run_bulk`].
async fn run_redrive(
    state: &ApiState,
    scope: Option<i32>,
    filter: &RedriveFilter,
    reason: Option<&str>,
) -> Result<RedriveResult, AutumnError> {
    let mut total = RedriveResult {
        matched: 0,
        redriven: 0,
        skipped: 0,
        failed: 0,
        ids: Vec::new(),
        dry_run: filter.dry_run,
        failures: Vec::new(),
    };
    let mut remaining = u32::try_from(filter.effective_max()).unwrap_or(DEFAULT_BULK_LIMIT);
    let shards = super::fanout::scoped_shards(state, scope).len();
    let mut spread_secs = filter.spread_secs;
    // A dry run schedules nothing, so it skips the extra count.
    if spread_secs.is_none() && shards > 1 && !filter.dry_run {
        let mut matched = 0_usize;
        let mut files = super::fanout::scoped_files(state, scope);
        while let Some(ShardFile { file, .. }) = files.next().await {
            if let Some(handle) = file.map_err(map_error)? {
                matched = matched.saturating_add(redrive_matches(&handle, filter).await?);
            }
        }
        spread_secs = crate::api::fan_out_spread_secs(
            None,
            crate::api::fan_out_rows(matched, remaining),
            shards,
        );
    }
    let mut files = super::fanout::scoped_files(state, scope);
    while let Some(ShardFile { file, .. }) = files.next().await {
        let Some(handle) = file.map_err(map_error)? else {
            continue;
        };
        if remaining == 0 {
            total.matched += redrive_matches(&handle, filter).await?;
            continue;
        }
        let mut scoped = filter.clone();
        scoped.max = Some(remaining);
        scoped.spread_secs = spread_secs;
        let result = handle
            .redrive_dead_letters(scoped, reason.map(ToOwned::to_owned))
            .await
            .map_err(map_error)?;
        let consumed = result.redriven + result.skipped + result.failed;
        remaining = remaining.saturating_sub(u32::try_from(consumed).unwrap_or(remaining));
        total.matched += result.matched;
        total.redriven += result.redriven;
        total.skipped += result.skipped;
        total.failed += result.failed;
        total.ids.extend(result.ids);
        total.failures.extend(result.failures);
    }
    Ok(total)
}

/// `POST /dlq/redrive`, as on Postgres.
///
/// An empty filter is a `400` with a failed audit row. A dry run writes no
/// audit row. A call that reopens no run and fails on some answers `500`.
async fn redrive(
    State(state): State<ApiState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let request = match serde_json::from_slice::<RedriveApiBody>(&body) {
        Ok(body) => body.into_request(),
        Err(error) => {
            return AutumnError::bad_request_msg(format!("invalid JSON body: {error}"))
                .into_response();
        }
    };
    if request.filter.is_empty() {
        audit(
            &state,
            &headers,
            (OP_DLQ_REDRIVE, REDRIVE_ROUTE, None),
            &failed(Some(EMPTY_FILTER)),
        )
        .await;
        return AutumnError::bad_request_msg(
            "redrive filter must set at least one of queue / workflow_name / \
             dead_lettered_after / dead_lettered_before / error_contains / dead_letter_ids",
        )
        .into_response();
    }
    let dry_run = request.filter.dry_run;
    let result = run_redrive(
        &state,
        request.shard_id,
        &request.filter,
        request.reason.as_deref(),
    )
    .await;
    if dry_run {
        return match result {
            Ok(result) => (StatusCode::OK, Json(result)).into_response(),
            Err(error) => error.into_response(),
        };
    }
    let labels = (OP_DLQ_REDRIVE, REDRIVE_ROUTE, None);
    match result {
        Ok(result) => {
            let status = if result.redriven == 0 && !result.failures.is_empty() {
                StatusCode::INTERNAL_SERVER_ERROR
            } else {
                StatusCode::OK
            };
            let summary = failures_summary(result.failures.len());
            let outcome = AuditOutcome {
                status: if summary.is_some() {
                    STATUS_FAILED
                } else {
                    STATUS_SUCCEEDED
                },
                summary: summary.as_deref(),
                shard_id: request.shard_id,
                ..AuditOutcome::default()
            };
            audit(&state, &headers, labels, &outcome).await;
            (status, Json(result)).into_response()
        }
        Err(error) => {
            let summary = error.to_string();
            let outcome = AuditOutcome {
                shard_id: request.shard_id,
                ..failed(Some(&summary))
            };
            audit(&state, &headers, labels, &outcome).await;
            error.into_response()
        }
    }
}

/// Whether the file holds the dead letter `id`. A front asks the driver of
/// the file, so a slot of another host answers too.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HoldsDeadLetter {
    pub id: uuid::Uuid,
}

impl Forward for HoldsDeadLetter {
    type Output = bool;
    const READ: bool = true;

    /// A missing slot file holds no dead letter.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(false)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { id } = self;
        let held = file.read(move |reader| reader.dead_letter(id)).await?;
        Ok(held.is_some())
    }
}

/// The rows of the file that a bulk selection matches, before its limit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CountBulkMatches {
    pub selection: WireSelection,
}

impl Forward for CountBulkMatches {
    type Output = i64;
    const READ: bool = true;

    /// A missing slot file holds no dead letter.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(0)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let selection = DeadLetterSelection::from(self.selection);
        file.read(move |reader| reader.count_bulk_filter_matches(&selection))
            .await
    }
}

/// The rows of the file that a redrive filter matches, before its cap.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CountRedriveMatches {
    pub filter: RedriveFilter,
}

impl Forward for CountRedriveMatches {
    type Output = i64;
    const READ: bool = true;

    /// A missing slot file holds no dead letter.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(0)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { filter } = self;
        file.read(move |reader| reader.count_redrive_filter_matches(&filter))
            .await
    }
}
