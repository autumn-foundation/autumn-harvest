//! The read routes of the SQLite management API (issue #2468).
//!
//! Each route keeps its Postgres path, status codes and JSON shape. A route
//! that reads no query key refuses one, as the core routes do. A route reads
//! the file through `SqliteReader`, never the writer task. It then calls the
//! same pure step as the Postgres route:
//!
//! | Route | Pure step |
//! |---|---|
//! | `count` | `build_count_response` |
//! | `children` | the Postgres filters, sort and cursor |
//! | `tree` | `LineageWalk` |
//! | `run-chain` | `reconstruct_legacy_chain_order`, `assemble_run_chain` |
//! | `timeline` | `derive_timeline` |
//! | `awaitables` | `drive_query_replay_async`, `classify_replayed_wait_set` |
//! | `diagnose` | `diagnose_core::finish` |
//! | `history/export` | `HistoryExportRun::export` |
//! | `admin/history/exports` | `history_bundle::export_batch` |
//! | `admin/history/export-sample` | `history_bundle::export_sample` |
//!
//! So a change to one of these shapes changes both backends.
//!
//! Each file is one shard, as `super::fanout` names it. The count, the
//! summaries and the exports read every file, and a row carries the shard
//! of its file. Slot mode can place a child in another slot file. So the
//! children read and the tree read walk every file, level by level. See
//! `super::lineage_reads`.

use std::collections::{HashMap, HashSet};

use autumn_harvest::ExecutionId;
use autumn_harvest::history_export::HistoryExportRun;
use autumn_harvest::history_export::HistoryPayloadPolicy;
use autumn_harvest::models::ExecutionSummary;
use autumn_harvest::retention::SummaryQuery;
use autumn_harvest::store::{AwaitMode, LineageChildRow, WorkflowChildRow};
use autumn_harvest_sqlite::{
    CountFilter, ExecutionDescription, HistoryExportFilter, HistorySampleFilter, LogFilter,
    SqliteError, SqliteReader, SummaryRow,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Json;
use axum::extract::{Path, RawQuery, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use jiff::Timestamp;
use serde::Deserialize;

use super::HarvestSqlite;
use super::api::{ApiState, map_error, parse_exec, resolve_key};
use super::market::claim_state::{ClaimState, ClaimStates, Pollers};
use crate::api;
use crate::history_bundle::{
    self, CandidateHistory, ExportCandidate, HistoryBundleSource, SampleCandidate, VANISHED_REASON,
    history_export_error_response,
};

/// A stored time, or the Unix epoch when the row has none.
///
/// A row from before issue #2027 has no start time. Postgres always has one,
/// so the field cannot be `null`.
fn or_epoch(at: Option<Timestamp>) -> Timestamp {
    at.unwrap_or(Timestamp::UNIX_EPOCH)
}

/// The stored fields of a run that a read route reports.
struct Run {
    exec: ExecutionId,
    workflow_name: String,
    workflow_id: String,
    state: String,
    started_at: Option<Timestamp>,
    closed_at: Option<Timestamp>,
}

impl Run {
    fn of(exec: ExecutionId, row: &ExecutionDescription) -> Self {
        let text = |field: &autumn_harvest_sqlite::Stored<String>| {
            field.value().cloned().unwrap_or_default()
        };
        Self {
            exec,
            workflow_name: text(&row.summary.workflow_name),
            workflow_id: text(&row.summary.workflow_id),
            state: text(&row.summary.state),
            started_at: row.summary.started_at.value().copied(),
            closed_at: row.summary.closed_at.value().copied(),
        }
    }

    fn read(reader: &SqliteReader, exec: ExecutionId) -> autumn_harvest_sqlite::SqliteResult<Self> {
        Ok(Self::of(exec, &reader.describe(exec)?))
    }
}

fn bad_request(message: impl Into<String>) -> AutumnError {
    AutumnError::bad_request_msg(message.into())
}

fn decode(raw: Option<&str>) -> Result<Vec<(String, String)>, AutumnError> {
    crate::strict_query::decode_or_autumn_error(raw)
}

#[derive(Deserialize)]
pub(super) struct IdParams {
    pub(super) id: String,
}

#[derive(Deserialize)]
pub(super) struct NameParams {
    name: String,
}

#[derive(Deserialize)]
pub(super) struct ByIdParams {
    workflow_name: String,
    workflow_id: String,
}

// ── Count and summaries ─────────────────────────────────────────────────────

/// `GET /workflows/count` (issue #544).
pub(super) async fn count(
    State(state): State<ApiState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<crate::workflow_count::WorkflowCountResponse>, AutumnError> {
    use autumn_harvest::execution::{WorkflowCountDimension, WorkflowCountRow};
    let pairs = decode(raw.as_deref())?;
    let params = crate::workflow_count::WorkflowCountParams::from_query_pairs(
        &pairs,
        api::KNOWN_WORKFLOW_STATES,
    )
    .map_err(bad_request)?;
    let filter = CountFilter {
        workflow_name: params.workflow_name.clone(),
        states: params.states.clone(),
        started_after: params.started_after,
        started_before: params.started_before,
    };
    let by_state = params.group_by.contains(&WorkflowCountDimension::State);
    let by_name = params
        .group_by
        .contains(&WorkflowCountDimension::WorkflowName);
    // The merge sums the rows of one key, so a dimension that is not grouped
    // folds its groups together.
    // A slot of another host answers through its owner. A file that still
    // fails is an unavailable shard.
    let observations = super::fanout::observe_owned(&state, |_| ReadCounts {
        filter: filter.clone(),
    })
    .await
    .into_iter()
    .map(|observation| crate::shard_fanout::ShardObservation {
        shard_id: observation.shard_id,
        rows: observation
            .rows
            .into_iter()
            .map(|row| WorkflowCountRow {
                state: by_state.then_some(row.state),
                workflow_name: by_name.then_some(row.workflow_name),
                count: row.count,
            })
            .collect(),
        error: observation.error,
    })
    .collect();
    Ok(Json(crate::workflow_count::build_count_response(
        Timestamp::now(),
        usize::try_from(params.limit_groups).unwrap_or(usize::MAX),
        observations,
    )))
}

/// The run counts of one file, as a read-only front op. The owner of a
/// slot of another host answers it through the inbox.
#[derive(Debug, Clone, serde::Serialize, Deserialize)]
pub struct ReadCounts {
    filter: CountFilter,
}

impl super::front::Forward for ReadCounts {
    type Output = Vec<autumn_harvest_sqlite::ExecutionCount>;
    const READ: bool = true;

    /// A missing slot file holds no run.
    fn absent(&self) -> Result<Self::Output, super::HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, super::HarvestSqliteError> {
        let filter = self.filter;
        file.read(move |reader| reader.count_executions(&filter))
            .await
    }
}

/// `GET /workflows/summaries` (issue #752).
///
/// The filters, the order and the cursor are the Postgres ones. The read
/// asks for one row past the page, as each Postgres shard does. That row
/// only says that a next page exists.
pub(super) async fn summaries(
    State(state): State<ApiState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<api::SummaryListPage>, AutumnError> {
    let filters = api::parse_summary_filters(&decode(raw.as_deref())?)?;
    let query = SummaryQuery {
        workflow_name: filters.workflow_name.clone(),
        workflow_id: filters.workflow_id.clone(),
        states: filters.states.clone(),
        completed_after: filters.completed_after,
        completed_before: filters.completed_before,
        search_attrs: filters.search_attrs.clone(),
        cursor: filters.cursor,
        ascending: filters.order == api::WorkflowSortOrder::Asc,
    };
    let ascending = query.ascending;
    let probe = u32::try_from(filters.limit.saturating_add(1)).unwrap_or(u32::MAX);
    // Each file gives one row past the page. A slot of another host answers
    // through its owner. A file that still fails fails the call, as an
    // unreachable Postgres shard does.
    let mut rows =
        super::fanout::gather_owned(&state, |shard| ReadSummaries::of(&query, probe, shard))
            .await?;
    rows.sort_by(|left, right| {
        let order = left
            .completed_at
            .cmp(&right.completed_at)
            .then_with(|| left.execution_id.cmp(&right.execution_id));
        if ascending { order } else { order.reverse() }
    });
    let limit = usize::try_from(filters.limit).unwrap_or(usize::MAX);
    let more = rows.len() > limit;
    rows.truncate(limit);
    let summaries = rows
        .into_iter()
        .map(|summary| api::SummaryListItem {
            summary,
            summarized: true,
            history_available: false,
        })
        .collect::<Vec<_>>();
    let next_cursor = more.then(|| summaries.last()).flatten().map(|last| {
        api::encode_workflow_list_cursor_raw(&last.summary.completed_at, &last.summary.execution_id)
    });
    Ok(Json(api::SummaryListPage {
        summaries,
        next_cursor,
    }))
}

/// One page of the summaries of one file, as a read-only front op. The
/// owner of a slot of another host answers it through the inbox.
#[derive(Debug, Clone, serde::Serialize, Deserialize)]
pub struct ReadSummaries {
    workflow_name: Option<String>,
    workflow_id: Option<String>,
    states: Vec<String>,
    completed_after: Option<Timestamp>,
    completed_before: Option<Timestamp>,
    search_attrs: Vec<serde_json::Value>,
    cursor: Option<(Timestamp, uuid::Uuid)>,
    ascending: bool,
    /// The rows to read, one past the page.
    probe: u32,
    /// The shard of the file, which each summary names.
    shard: i32,
}

impl ReadSummaries {
    /// The read of `query` in the file of `shard`.
    fn of(query: &SummaryQuery, probe: u32, shard: i32) -> Self {
        Self {
            workflow_name: query.workflow_name.clone(),
            workflow_id: query.workflow_id.clone(),
            states: query.states.clone(),
            completed_after: query.completed_after,
            completed_before: query.completed_before,
            search_attrs: query.search_attrs.clone(),
            cursor: query.cursor,
            ascending: query.ascending,
            probe,
            shard,
        }
    }
}

impl super::front::Forward for ReadSummaries {
    type Output = Vec<ExecutionSummary>;
    const READ: bool = true;

    /// A missing slot file holds no summary.
    fn absent(&self) -> Result<Self::Output, super::HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, super::HarvestSqliteError> {
        let query = SummaryQuery {
            workflow_name: self.workflow_name,
            workflow_id: self.workflow_id,
            states: self.states,
            completed_after: self.completed_after,
            completed_before: self.completed_before,
            search_attrs: self.search_attrs,
            cursor: self.cursor,
            ascending: self.ascending,
        };
        let (probe, shard) = (self.probe, self.shard);
        file.read(move |reader| reader.list_summaries(&query, probe))
            .await?
            .into_iter()
            .map(|row| {
                execution_summary(row, shard)
                    .map_err(|error| super::HarvestSqliteError::Read(error.to_string()))
            })
            .collect()
    }
}

/// A stored summary in the Postgres shape, on the shard of its file. A file
/// has one residence, so no summary names an earlier shard.
fn execution_summary(row: SummaryRow, shard_id: i32) -> Result<ExecutionSummary, AutumnError> {
    let id = |text: &str| {
        uuid::Uuid::parse_str(text).map_err(|_| {
            AutumnError::internal_server_error_msg(format!("summary id '{text}' is not a uuid"))
        })
    };
    Ok(ExecutionSummary {
        execution_id: id(&row.exec_id)?,
        workflow_name: row.workflow_name,
        workflow_id: row.workflow_id,
        state: row.state,
        started_at: row.started_at,
        completed_at: row.completed_at,
        duration_ms: row.duration_ms,
        shard_id,
        search_attrs: row.search_attrs,
        result: row.result,
        error: row.error,
        parent_id: row.parent_exec_id.as_deref().map(id).transpose()?,
        summarized_at: row.summarized_at,
        migrated_from_shards: None,
    })
}

// ── Registered workflows ────────────────────────────────────────────────────

fn not_registered(name: &str) -> AutumnError {
    AutumnError::not_found_msg(format!("workflow '{name}' is not registered"))
}

/// `GET /workflows/registered/{name}/schema` (issue #373).
pub(super) async fn registered_schema(
    State(state): State<ApiState>,
    Path(NameParams { name }): Path<NameParams>,
) -> Result<Json<autumn_harvest::info::RegisteredWorkflowRecord>, AutumnError> {
    let handle = state.handle()?;
    let info = handle
        .workflow_info(&name)
        .ok_or_else(|| not_registered(&name))?;
    Ok(Json(
        autumn_harvest::info::RegisteredWorkflowRecord::from_info(info),
    ))
}

/// `GET /workflows/registered/{name}/interface` (issue #610).
pub(super) async fn registered_interface(
    State(state): State<ApiState>,
    Path(NameParams { name }): Path<NameParams>,
) -> Result<Json<autumn_harvest::WorkflowInterfaceRecord>, AutumnError> {
    use autumn_harvest::InterfaceHandlerRecord;
    let handle = state.handle()?;
    if handle.workflow_info(&name).is_none() {
        return Err(not_registered(&name));
    }
    let catalog = handle.catalog();
    let sorted = |mut records: Vec<InterfaceHandlerRecord>| {
        records.sort_by(|a, b| a.name.cmp(&b.name));
        records
    };
    Ok(Json(autumn_harvest::WorkflowInterfaceRecord {
        signals: sorted(
            catalog
                .signals
                .iter()
                .filter(|h| h.workflow == name)
                .map(InterfaceHandlerRecord::from_signal)
                .collect(),
        ),
        queries: sorted(
            catalog
                .queries
                .iter()
                .filter(|h| h.workflow == name)
                .map(InterfaceHandlerRecord::from_query)
                .collect(),
        ),
        updates: sorted(
            catalog
                .updates
                .iter()
                .filter(|h| h.workflow == name)
                .map(InterfaceHandlerRecord::from_update)
                .collect(),
        ),
    }))
}

// ── Children and tree ───────────────────────────────────────────────────────

/// The children page of `exec`, read from every file of its lineage.
async fn children_page(
    state: &ApiState,
    handle: &HarvestSqlite,
    exec: ExecutionId,
    pairs: &[(String, String)],
) -> Result<Json<api::WorkflowChildrenResponse>, AutumnError> {
    let filters = api::parse_workflow_children_filters(pairs)?;
    handle
        .read(move |reader| reader.describe(exec).map(drop))
        .await
        .map_err(map_error)?;
    let walk = super::lineage_reads::descendants(state, exec, &filters).await;
    let mut rows: Vec<WorkflowChildRow> = walk
        .rows
        .into_iter()
        .filter(|row| {
            api::workflow_child_matches_filters(row, &filters)
                && api::workflow_child_is_after_cursor(row, filters.cursor.as_ref())
        })
        .collect();
    api::sort_workflow_child_rows(&mut rows);
    let next_cursor = (rows.len() > filters.limit).then(|| {
        let cursor = api::encode_workflow_children_cursor(&rows[filters.limit - 1]);
        rows.truncate(filters.limit);
        cursor
    });
    Ok(Json(api::WorkflowChildrenResponse {
        items: rows
            .into_iter()
            .map(api::WorkflowChildResponse::from)
            .collect(),
        next_cursor,
        status: walk.status,
        unavailable_shards: walk.unavailable_shards,
    }))
}

/// `GET /workflows/{id}/children` (issue #956).
pub(super) async fn children(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    RawQuery(raw): RawQuery,
) -> Result<Json<api::WorkflowChildrenResponse>, AutumnError> {
    let pairs = decode(raw.as_deref())?;
    let exec = parse_exec(&id)?;
    children_page(&state, &state.handle()?, exec, &pairs).await
}

/// `GET /workflows/by-id/{workflow_name}/{workflow_id}/children` (issue #805).
pub(super) async fn children_by_id(
    State(state): State<ApiState>,
    Path(ByIdParams {
        workflow_name,
        workflow_id,
    }): Path<ByIdParams>,
    RawQuery(raw): RawQuery,
) -> Result<Response, AutumnError> {
    let pairs = decode(raw.as_deref())?;
    let handle = state.handle()?;
    let exec = resolve_key(&handle, &workflow_name, &workflow_id).await?;
    Ok(super::api::by_id_response(
        children_page(&state, &handle, exec, &pairs).await,
        exec,
    ))
}

/// The root row of a tree read: the run `root`, read from the file of its
/// slot. A child as the root keeps its parent and its own mode, as on
/// Postgres.
fn tree_root(
    reader: &SqliteReader,
    exec: ExecutionId,
    shard_id: i32,
) -> autumn_harvest_sqlite::SqliteResult<LineageChildRow> {
    let root = Run::read(reader, exec)?;
    let link = reader.parent_link(exec)?;
    let policy = link.as_ref().and_then(|(_, policy)| policy.clone());
    Ok(LineageChildRow {
        exec_id: root.exec,
        parent_id: link.map(|(parent, _)| parent),
        workflow_name: root.workflow_name,
        workflow_id: root.workflow_id,
        state: root.state,
        started_at: or_epoch(root.started_at),
        completed_at: root.closed_at,
        shard_id,
        await_mode: if policy.is_some() {
            AwaitMode::Detached
        } else {
            AwaitMode::Awaited
        },
        parent_close_policy: policy.and_then(|policy| policy.parse().ok()),
    })
}

/// `GET /workflows/{id}/tree` (issue #621).
pub(super) async fn tree(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    RawQuery(raw): RawQuery,
) -> Result<Response, AutumnError> {
    let pairs = decode(raw.as_deref())?;
    let exec = parse_exec(&id)?;
    let params = api::parse_lineage_query(&pairs)?;
    let handle = state.handle()?;
    let shard = super::fanout::shard_of(&state, &handle);
    let root = handle
        .read(move |reader| tree_root(reader, exec, shard))
        .await
        .map_err(map_error)?;
    let report = super::lineage_reads::lineage_report(&state, &root, params.limits).await;
    Ok(if params.summary {
        Json(report.into_summary()).into_response()
    } else {
        Json(report).into_response()
    })
}

// ── Run chain ───────────────────────────────────────────────────────────────

/// The continue-as-new chain that `exec` belongs to (issue #701).
///
/// A run names its successor in its last event. A successor keeps the
/// workflow id, so the runs of the id hold the whole chain. A cross-type
/// successor has another type, so the read does not filter by type. The read
/// links each `CONTINUED_AS_NEW` run to its successor, then orders the links
/// from the queried run. A run of the id outside the chain has no link to
/// it, so the order skips that run.
fn run_chain(
    reader: &SqliteReader,
    exec: ExecutionId,
) -> autumn_harvest_sqlite::SqliteResult<autumn_harvest::run_chain::RunChainResponse> {
    use autumn_harvest::run_chain::{
        RunChainRow, assemble_run_chain, reconstruct_legacy_chain_order,
    };
    let queried = Run::read(reader, exec)?;
    let cap = u32::try_from(api::MAX_LEGACY_CANDIDATES + 1).unwrap_or(u32::MAX);
    let filter = autumn_harvest_sqlite::ExecutionFilter::new()
        .workflow_id(queried.workflow_id.clone())
        .limit(cap);
    let mut candidates = Vec::new();
    reader.visit_executions(&filter, |row| {
        if let Some(id) = row.summary.execution_id() {
            candidates.push(Run::of(id, &row));
        }
    })?;
    let row_of = |run: &Run, links: &[(uuid::Uuid, uuid::Uuid)], head: uuid::Uuid| RunChainRow {
        exec_id: run.exec.as_uuid(),
        // This backend has no run id. The execution id stands in for it.
        run_id: run.exec.as_uuid(),
        workflow_id: run.workflow_id.clone(),
        state: run.state.clone(),
        started_at: or_epoch(run.started_at),
        completed_at: run.closed_at,
        continued_from_exec_id: links
            .iter()
            .find(|(successor, _)| *successor == run.exec.as_uuid())
            .map(|(_, predecessor)| *predecessor),
        first_exec_id: (run.exec.as_uuid() != head).then_some(head),
    };
    if candidates.len() > api::MAX_LEGACY_CANDIDATES {
        // Too many runs of the key to order safely. Serve the queried run and
        // say that its head is unknown, as Postgres does.
        let mut response =
            assemble_run_chain(vec![row_of(&queried, &[], exec.as_uuid())], exec.as_uuid());
        response.head_unknown = true;
        return Ok(response);
    }
    let mut links = Vec::new();
    for run in candidates
        .iter()
        .filter(|run| run.state == "CONTINUED_AS_NEW")
    {
        if let Some(successor) = reader.successor(run.exec)? {
            links.push((successor.as_uuid(), run.exec.as_uuid()));
        }
    }
    // The walk stays inside the runs of the key, so their number bounds it.
    // Postgres reads a whole chain, so a fixed hop bound would cut a long one.
    let ordered = reconstruct_legacy_chain_order(exec.as_uuid(), &links, candidates.len());
    let head = ordered.first().copied().unwrap_or_else(|| exec.as_uuid());
    let by_id: HashMap<uuid::Uuid, &Run> = candidates
        .iter()
        .map(|run| (run.exec.as_uuid(), run))
        .collect();
    let rows: Vec<RunChainRow> = ordered
        .iter()
        .filter_map(|id| by_id.get(id))
        .map(|run| row_of(run, &links, head))
        .collect();
    Ok(assemble_run_chain(rows, head))
}

/// `GET /workflows/{id}/run-chain` (issue #701).
pub(super) async fn run_chain_route(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
) -> Result<Json<autumn_harvest::run_chain::RunChainResponse>, AutumnError> {
    let exec = parse_exec(&id)?;
    Ok(Json(
        state
            .handle()?
            .read(move |reader| run_chain(reader, exec))
            .await
            .map_err(map_error)?,
    ))
}

// ── Timeline ────────────────────────────────────────────────────────────────

/// The history of `exec` with a time on each event.
///
/// An event from before issue #2489 has no time. It takes the time of the
/// event before it, or the run start. So the event keeps its order and adds
/// no duration.
fn timed_rows(
    reader: &SqliteReader,
    exec: ExecutionId,
    started_at: Timestamp,
) -> autumn_harvest_sqlite::SqliteResult<Vec<(Timestamp, autumn_harvest::WorkflowEvent)>> {
    let mut last = started_at;
    Ok(reader
        .timed_history(exec)?
        .into_iter()
        .map(|timed| {
            last = timed.recorded_at.unwrap_or(last);
            (last, timed.event)
        })
        .collect())
}

/// `GET /workflows/{id}/timeline` (issue #739).
pub(super) async fn timeline(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
) -> Result<Json<autumn_harvest::Timeline>, AutumnError> {
    let exec = parse_exec(&id)?;
    let now = Timestamp::now();
    let (_, timeline) = state
        .handle()?
        .read(move |reader| read_timeline(reader, exec, now))
        .await
        .map_err(map_error)?;
    Ok(Json(timeline))
}

/// The describe of `exec` and its timeline at `now`.
///
/// The JSON route and the Vantage page derive the timeline here, so the two
/// agree. A run that has not started takes the epoch as its start.
pub(super) fn read_timeline(
    reader: &SqliteReader,
    exec: ExecutionId,
    now: Timestamp,
) -> autumn_harvest_sqlite::SqliteResult<(ExecutionDescription, autumn_harvest::Timeline)> {
    let description = reader.describe(exec)?;
    let run = Run::of(exec, &description);
    let rows: Vec<autumn_harvest::timeline::TimelineEventRow> =
        timed_rows(reader, exec, or_epoch(run.started_at))?
            .into_iter()
            .map(
                |(timestamp, event)| autumn_harvest::timeline::TimelineEventRow {
                    timestamp,
                    event,
                },
            )
            .collect();
    let timeline = autumn_harvest::derive_timeline(
        &rows,
        or_epoch(run.started_at),
        now,
        run.closed_at,
        exec.to_string(),
        run.workflow_id,
        run.workflow_name,
        run.state,
    );
    Ok((description, timeline))
}

// ── Logs ────────────────────────────────────────────────────────────────────

/// `GET /workflows/{id}/logs` (issue #790). Admin only, as on Postgres.
pub(super) async fn logs(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    RawQuery(raw): RawQuery,
) -> Result<Json<api::WorkflowLogsResponse>, AutumnError> {
    let pairs = decode(raw.as_deref())?;
    let exec = parse_exec(&id)?;
    let (limit, cursor, levels, since) = api::parse_workflow_logs_query(&pairs)?;
    // One row past the page says whether a next page exists.
    let filter = LogFilter {
        after_seq: cursor,
        since,
        levels,
        limit: u32::try_from(limit.saturating_add(1)).unwrap_or(u32::MAX),
    };
    let (mut lines, total_lines, truncated) = state
        .handle()?
        .read(move |reader| {
            reader.describe(exec)?;
            Ok((
                reader.workflow_logs(exec, &filter)?,
                reader.count_workflow_logs(exec)?,
                reader.workflow_log_truncated(exec)?,
            ))
        })
        .await
        .map_err(map_error)?;
    let page = usize::try_from(limit).unwrap_or(usize::MAX);
    let has_more = lines.len() > page;
    lines.truncate(page);
    let next_cursor = if has_more {
        lines.last().map(|line| line.seq)
    } else {
        None
    };
    Ok(Json(api::WorkflowLogsResponse {
        execution_id: exec.to_string(),
        lines: lines
            .into_iter()
            .map(|line| api::WorkflowLogLineResponse {
                truncation_marker: line.seq == autumn_harvest_sqlite::WORKFLOW_LOG_TRUNCATION_SEQ,
                seq: line.seq,
                level: line.level,
                message: line.message,
                occurred_at: line.occurred_at,
            })
            .collect(),
        next_cursor,
        total_lines,
        truncated,
    }))
}

// ── Awaitables ──────────────────────────────────────────────────────────────

/// What an awaitables report reads from the file in one call.
struct AwaitablesRows {
    run: Run,
    rows: Vec<(Timestamp, autumn_harvest::WorkflowEvent)>,
    timers: HashSet<String>,
    deadlines: HashMap<String, Timestamp>,
    replay: autumn_harvest_sqlite::ReplayInput,
}

/// `GET /workflows/{id}/awaitables` (issue #615). Admin only, as on
/// Postgres.
pub(super) async fn awaitables(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
) -> Result<Json<api::WorkflowAwaitablesResponse>, AutumnError> {
    let exec = parse_exec(&id)?;
    awaitables_report(&state.handle()?, exec).await.map(Json)
}

/// The awaitables report of `exec`. The diagnose route replays with it too.
async fn awaitables_report(
    handle: &HarvestSqlite,
    exec: ExecutionId,
) -> Result<api::WorkflowAwaitablesResponse, AutumnError> {
    use autumn_harvest::awaitables::AWAITABLE_CATEGORY_CAP;
    // One read decides the branch and loads the rows. A run that ends
    // between two reads then cannot answer as live with a terminal state.
    let read = handle
        .read(move |reader| {
            let replay = reader.replay_input(exec)?;
            let run = Run::read(reader, exec)?;
            if replay.is_terminal() || api::is_terminal_state(&run.state) {
                return Ok(Err(run));
            }
            let rows = timed_rows(reader, exec, or_epoch(run.started_at))?;
            let work = reader.pending_work(exec)?;
            Ok(Ok(AwaitablesRows {
                rows,
                timers: work
                    .timers
                    .into_iter()
                    .map(|timer| timer.timer_id)
                    .collect(),
                deadlines: work
                    .tasks
                    .into_iter()
                    .filter_map(|task| Some((task.activity_id, task.schedule_to_close_at?)))
                    .collect(),
                replay,
                run,
            }))
        })
        .await
        .map_err(map_error)?;
    let read = match read {
        Ok(read) => read,
        Err(run) => {
            return Ok(api::WorkflowAwaitablesResponse {
                execution_id: exec.to_string(),
                workflow_id: run.workflow_id,
                workflow_name: run.workflow_name,
                state: run.state,
                is_terminal: true,
                wait_set: "terminal".to_owned(),
                wait_set_reason: None,
                awaitables: Vec::new(),
                truncated: false,
                truncated_kinds: Vec::new(),
                category_cap: AWAITABLE_CATEGORY_CAP,
            });
        }
    };
    let AwaitablesRows {
        run,
        rows,
        timers,
        deadlines,
        replay,
    } = read;
    let (wait_set, reason, mut projection) =
        wait_set(handle.catalog(), &run.workflow_name, replay, &rows, &timers).await;
    api::enrich_activity_deadlines(&mut projection, &deadlines);
    Ok(api::WorkflowAwaitablesResponse {
        execution_id: exec.to_string(),
        workflow_id: run.workflow_id,
        workflow_name: run.workflow_name,
        state: run.state,
        is_terminal: false,
        wait_set: wait_set.to_owned(),
        wait_set_reason: reason.map(str::to_owned),
        awaitables: projection.awaitables,
        truncated: projection.truncated,
        truncated_kinds: projection.truncated_kinds,
        category_cap: projection.category_cap,
    })
}

/// The wait-set of a parked run, by a replay with the drive's handlers.
///
/// A workflow that this app does not register degrades to the history-only
/// scan, as on Postgres.
async fn wait_set(
    catalog: &super::handle::Catalog,
    workflow_name: &str,
    replay: autumn_harvest_sqlite::ReplayInput,
    rows: &[(Timestamp, autumn_harvest::WorkflowEvent)],
    timers: &HashSet<String>,
) -> (
    &'static str,
    Option<&'static str>,
    autumn_harvest::awaitables::AwaitablesProjection,
) {
    use autumn_harvest::awaitables::{AWAITABLE_CATEGORY_CAP, WaitSetInput, project_awaitables};
    let Some(workflow) = catalog
        .workflows
        .iter()
        .find(|info| info.name == workflow_name)
    else {
        return (
            "history_only",
            Some("handler_not_registered"),
            project_awaitables(
                rows,
                WaitSetInput::HistoryOnly {
                    fire_eligible_timers: Some(timers),
                },
                AWAITABLE_CATEGORY_CAP,
            ),
        );
    };
    let (ctx, input) = replay.into_context(
        catalog.state(),
        autumn_harvest::WorkflowHistoryPolicy::default(),
    );
    // Register the declarative handlers before the drive, as the drive does.
    // Otherwise a pending update would drop out of the wait-set.
    for query in catalog
        .queries
        .iter()
        .filter(|h| h.workflow == workflow_name)
    {
        ctx.register_declarative_query_handler(query);
    }
    for update in catalog
        .updates
        .iter()
        .filter(|h| h.workflow == workflow_name)
    {
        ctx.register_declarative_update_handler(update);
    }
    let outcome = autumn_harvest::executor::drive_query_replay_async(
        &ctx,
        workflow.handler,
        input,
        autumn_harvest_sqlite::DEFAULT_QUERY_TIMEOUT,
    )
    .await;
    api::classify_replayed_wait_set(&ctx, outcome, rows, Some(timers))
}

// ── Diagnose ────────────────────────────────────────────────────────────────

/// The route template of the diagnosis, for its decode audit row.
const DIAGNOSE_ROUTE: &str = "GET /workflows/{id}/diagnose";

/// How long the diagnosis waits for the driver to give its breakers.
///
/// The driver runs each activity body in its own turn. A long body keeps the
/// driver busy, and a diagnosis must not wait for that body. A busy driver
/// still runs, so its rows keep their live worker. The report then reads no
/// breaker.
const DRIVER_ANSWER_BUDGET: std::time::Duration = std::time::Duration::from_secs(1);

/// The breakers of the driver, as a diagnosis reads them.
///
/// `list` prunes the window of each breaker and reads its phase, but never
/// moves it. Only a claim moves a breaker from open to half-open. With no
/// registry, the report knows the tracked activities from the catalog, and
/// no phase.
fn driver_breakers(
    breakers: Option<&autumn_harvest::circuit_breaker::CircuitBreakerRegistry>,
    catalog: &super::handle::Catalog,
) -> crate::diagnose_core::DiagnoseBreakers {
    breakers.map_or_else(
        || crate::diagnose_core::DiagnoseBreakers {
            tracked: catalog.breaker_tracked.clone(),
            phases: HashMap::new(),
        },
        |breakers| crate::diagnose_core::DiagnoseBreakers {
            tracked: breakers.tracked_activity_names().to_vec(),
            phases: breakers
                .list(std::time::Instant::now())
                .into_iter()
                .map(|snap| (snap.activity_name.clone(), snap))
                .collect(),
        },
    )
}

/// What a diagnosis knows of the driver of the file.
struct DriverView {
    /// Whether a driver of the file runs.
    runs: bool,
    /// The worker id of the driver.
    worker_id: String,
    /// The labels of the driver.
    labels: HashMap<String, String>,
    /// The breakers that the report reads.
    breakers: crate::diagnose_core::DiagnoseBreakers,
    /// Whether `breakers` holds the live phases of the driver.
    breakers_live: bool,
}

/// The driver of the file of `handle`, as this process sees it.
///
/// A local driver answers for itself. A front handle has no driver in this
/// process. Its view comes from the worker registry: the worker whose
/// heartbeat names the file, as the worker routes resolve it. A Postgres
/// API replica reads the worker table the same way. The breakers of that
/// worker live in its memory, so the view reads no phase.
async fn driver_view(state: &ApiState, handle: &HarvestSqlite) -> DriverView {
    let catalog = handle.catalog();
    if handle.is_front() {
        let driver = super::workers::driver_of(state, handle.path()).await;
        let runs = driver.is_some();
        let (worker_id, labels) = driver.map_or_else(
            || (catalog.worker_id.clone(), catalog.worker_labels.clone()),
            |driver| (driver.worker_id, driver.labels),
        );
        return DriverView {
            runs,
            worker_id,
            labels,
            breakers: driver_breakers(None, catalog),
            breakers_live: false,
        };
    }
    let probe = tokio::time::timeout(
        DRIVER_ANSWER_BUDGET,
        handle.run(|runtime| runtime.circuit_breakers()),
    )
    .await;
    let (runs, breakers) = match probe {
        Ok(Ok(breakers)) => (true, Some(breakers)),
        Ok(Err(_)) => (false, None),
        Err(_) => (true, None),
    };
    DriverView {
        runs,
        worker_id: catalog.worker_id.clone(),
        labels: catalog.worker_labels.clone(),
        breakers: driver_breakers(breakers.as_deref(), catalog),
        breakers_live: true,
    }
}

/// `GET /workflows/{id}/diagnose` (issue #809). Admin only, as on Postgres.
///
/// The file gives the facts, and the driver is the one worker of the file.
/// The shared `finish` gives the verdict, so both backends share one rule.
/// The report writes nothing and never moves a breaker. It decodes the one
/// error that it surfaces, and audits that decode as Postgres does.
pub(super) async fn diagnose(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Json<crate::diagnose_core::WorkflowDiagnoseResponse>, AutumnError> {
    let exec = parse_exec(&id)?;
    let decoder = super::decode::decoder(&state, session).await;
    let handle = state.handle()?;
    // This instant backs the event age only. It is never compared.
    let report_started_at = Timestamp::now();
    let driver = driver_view(&state, &handle).await;
    // `now` follows the breaker read at once. Each comparison of the report
    // uses it, so a cooldown that already ended reads as ended.
    let now = Timestamp::now();
    let facts = handle
        .read(move |reader| reader.diagnose_facts(exec, now))
        .await
        .map_err(|error| match error {
            super::HarvestSqliteError::Sqlite(SqliteError::ExecutionNotFound(_)) => {
                AutumnError::not_found_msg(format!(
                    "workflow execution {exec} not found \
                     (classic DAG runs are not on the execution path)"
                ))
            }
            other => map_error(other),
        })?;
    let mut facts = facts;
    // A child can live in another slot file, so the read asks each file.
    // A relay row of an awaited child that waits for its start counts too.
    facts.children = super::lineage_reads::open_children(&state, exec)
        .await
        .into_iter()
        .filter(|child| !child.detached)
        .map(|child| autumn_harvest::stall_diagnosis::PendingChildFacts {
            child_exec_id: child.exec_id.to_string(),
            child_state: child.state,
        })
        .collect();
    let catalog = handle.catalog();
    let (claims, pollers) = market_view(&state, exec).await?;
    let key = super::market::claim_state::key_of(&handle);
    let liveness = super::diagnose::SqliteLiveness {
        driver_runs: driver.runs,
        worker_id: driver.worker_id,
        labels: driver.labels,
        breakers_live: driver.breakers_live,
        activities: catalog.activities.keys().cloned().collect(),
        workflow_registered: catalog
            .workflows
            .iter()
            .any(|info| info.name == facts.run.workflow_name),
        market: super::diagnose::MarketLiveness::of(
            &claims,
            pollers,
            facts.run.workflow_name.clone(),
        ),
    };
    let market = super::diagnose::Market { key: &key, claims };
    let mut snapshot = super::diagnose::snapshot_in_market(
        exec,
        facts,
        report_started_at,
        now,
        &catalog.requirements,
        &market,
    );
    snapshot.breakers = driver.breakers;
    let replay_handle = handle.clone();
    let replay = move || async move { awaitables_report(&replay_handle, exec).await };
    let mut outcome = autumn_harvest::payload_codec::LossyDecodeOutcome::default();
    let report = crate::diagnose_core::finish(
        snapshot,
        &liveness,
        replay,
        autumn_harvest_sqlite::DEFAULT_QUERY_TIMEOUT,
        decoder.as_ref(),
        &mut outcome,
    )
    .await;
    super::decode::audit_decoded(&state, &headers, exec, DIAGNOSE_ROUTE, outcome).await;
    Ok(Json(report))
}

/// The market rows of the run `exec` and the live processes of the worker
/// registry. With no registry, the market holds no work of the run.
async fn market_view(
    state: &ApiState,
    exec: ExecutionId,
) -> Result<(ClaimStates, Pollers), AutumnError> {
    let Some(workers) = state.workers.get() else {
        return Ok(Default::default());
    };
    let threshold = state.flags.worker_stale_threshold();
    let claims = ClaimStates::of_run(workers, &exec.to_string(), threshold)
        .await
        .map_err(AutumnError::internal_server_error_msg)?;
    let rows = workers
        .health_rows(state)
        .await
        .map_err(AutumnError::internal_server_error_msg)?;
    Ok((claims, Pollers::of(&rows)))
}

// ── Stack ───────────────────────────────────────────────────────────────────

/// What a stack reads from the file in one call.
struct StackRows {
    run: Run,
    work: autumn_harvest_sqlite::PendingWork,
    history: Vec<(Timestamp, autumn_harvest::WorkflowEvent)>,
}

/// The route template of the stack, for its decode audit row.
const STACK_ROUTE: &str = "GET /workflows/{id}/stack";

/// One pending activity of a stack, as the Postgres stack builds it.
///
/// The task holds the stored input and checkpoint. With a decoder the
/// checkpoint decodes in place, and the input decodes as a column, then
/// meets the input cap. With none the input stays out, and the checkpoint
/// is the stored value. Each cap is the cap of the activity, so a declared
/// cap raises the global cap, as on Postgres. `market` is the claim state of
/// a remote task. It gives the status and the claimant, as a Postgres row
/// does.
fn pending_activity(
    mut task: autumn_harvest_sqlite::PendingTask,
    market: Option<super::market::claim_state::ClaimState>,
    now: Timestamp,
    catalog: &super::handle::Catalog,
    decoder: Option<&autumn_harvest::payload_codec::PayloadCodecs>,
    outcome: &mut autumn_harvest::payload_codec::LossyDecodeOutcome,
) -> api::PendingActivity {
    let decoded_input = decoder.map(|codecs| {
        if let Some(checkpoint) = task.heartbeat_details.as_mut() {
            *outcome = outcome.merged(codecs.decode_value_lossy(checkpoint));
        }
        let mut input = std::mem::take(&mut task.input);
        *outcome = outcome.merged(codecs.decode_column_lossy(&mut input));
        input
    });
    let (input, input_truncated, input_bytes) =
        decoded_input.map_or((None, None, None), |decoded| {
            let (payload, truncated, bytes) =
                api::project_heartbeat_details(Some(decoded), catalog.input_cap(&task.name));
            (payload, Some(truncated), bytes)
        });
    let (heartbeat_details, heartbeat_details_truncated, heartbeat_details_bytes) =
        api::project_heartbeat_details(task.heartbeat_details, catalog.result_cap(&task.name));
    let attempt = i32::try_from(task.attempt).unwrap_or(i32::MAX);
    // A task that no claim resolved yet gets the cap that the claim will
    // give it.
    let max_attempts = task
        .max_attempts
        .and_then(|max| i32::try_from(max).ok())
        .unwrap_or_else(|| catalog.max_attempts(&task.name));
    let last_failure = task.last_error.map(|error| api::LastFailure {
        error_type: "Error".to_owned(),
        error,
        attempt,
        non_retryable: false,
        failed_at: None,
        details: None,
    });
    let (task_status, claimed_by_worker_id) = match market {
        None => (task.state, None),
        Some(ClaimState::Waiting) => ("PENDING".to_owned(), None),
        Some(ClaimState::Held { claimant, .. }) => ("RUNNING".to_owned(), Some(claimant)),
        Some(ClaimState::Posted) => ("RUNNING".to_owned(), None),
    };
    api::PendingActivity {
        activity_exec_id: task.activity_id,
        activity_name: task.name,
        queue: task.queue,
        // Postgres moves `scheduled_at` to the retry time. `run_at` is that
        // time on this backend.
        scheduled_at: task.run_at,
        attempt,
        max_attempts,
        next_retry_at: (task_status == "PENDING" && task.run_at > now).then_some(task.run_at),
        task_status,
        claimed_by_worker_id,
        input,
        input_truncated,
        input_omitted_for_budget: input_truncated.map(|_| false),
        input_bytes,
        last_heartbeat_at: None,
        heartbeat_details,
        heartbeat_details_truncated,
        heartbeat_details_omitted_for_budget: false,
        heartbeat_details_bytes,
        // This backend stores no attempt start and no heartbeat time, so it
        // derives neither deadline.
        schedule_to_start_deadline: None,
        start_to_close_deadline: None,
        heartbeat_deadline: None,
        last_failure,
    }
}

/// The pending activities of a stack. A remote task maps through its market
/// row, so a task that waits in the task market reads as `PENDING`.
async fn pending_activities(
    state: &ApiState,
    handle: &HarvestSqlite,
    exec: ExecutionId,
    tasks: Vec<autumn_harvest_sqlite::PendingTask>,
    decoder: Option<&autumn_harvest::payload_codec::PayloadCodecs>,
    outcome: &mut autumn_harvest::payload_codec::LossyDecodeOutcome,
) -> Result<Vec<api::PendingActivity>, AutumnError> {
    let now = Timestamp::now();
    let claims = if tasks.iter().any(|task| task.remote.is_some()) {
        market_view(state, exec).await?.0
    } else {
        ClaimStates::default()
    };
    let key = super::market::claim_state::key_of(handle);
    Ok(tasks
        .into_iter()
        .map(|task| {
            let market = task
                .remote
                .as_ref()
                .map(|remote| claims.of_task(&key, remote));
            pending_activity(task, market, now, handle.catalog(), decoder, outcome)
        })
        .collect())
}

async fn stack_body(
    state: &ApiState,
    handle: &HarvestSqlite,
    exec: ExecutionId,
    decoder: Option<&autumn_harvest::payload_codec::PayloadCodecs>,
    outcome: &mut autumn_harvest::payload_codec::LossyDecodeOutcome,
) -> Result<Json<api::WorkflowStackResponse>, AutumnError> {
    let read = handle
        .read(move |reader| {
            let run = Run::read(reader, exec)?;
            Ok(StackRows {
                work: reader.pending_work(exec)?,
                history: timed_rows(reader, exec, or_epoch(run.started_at))?,
                run,
            })
        })
        .await
        .map_err(map_error)?;
    let is_terminal = api::is_terminal_state(&read.run.state);
    // The 0-based index of the newest event, as on Postgres.
    let last_event_id = i64::try_from(read.history.len().saturating_sub(1)).unwrap_or(i64::MAX);
    let mut body = api::WorkflowStackResponse {
        exec_id: exec.to_string(),
        workflow_id: read.run.workflow_id,
        workflow_name: read.run.workflow_name,
        state: read.run.state,
        is_terminal,
        pending_activities: Vec::new(),
        pending_external_handoffs: Vec::new(),
        pending_local_activities: Vec::new(),
        pending_timers: Vec::new(),
        pending_signals: Vec::new(),
        buffered_signals: Vec::new(),
        pending_child_workflows: Vec::new(),
        checkpoints_truncated_for_budget: false,
        inputs_truncated_for_budget: None,
        last_event_id,
    };
    if is_terminal {
        return Ok(Json(body));
    }
    body.pending_activities =
        pending_activities(state, handle, exec, read.work.tasks, decoder, outcome).await?;
    body.checkpoints_truncated_for_budget = api::apply_checkpoint_response_budget(
        &mut body.pending_activities,
        autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES,
    );
    // The decoded inputs share one budget, as on Postgres. A read with no
    // decoder surfaces no input, so the flag stays absent.
    body.inputs_truncated_for_budget = decoder.map(|_| {
        api::apply_input_response_budget(
            &mut body.pending_activities,
            autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
        )
    });
    let numbered: Vec<(i64, autumn_harvest::WorkflowEvent, Timestamp)> = read
        .history
        .iter()
        .enumerate()
        .map(|(index, (at, event))| (i64::try_from(index).unwrap_or(i64::MAX), event.clone(), *at))
        .collect();
    let failures = api::latest_failures_by_activity(&numbered);
    let local = read.history.into_iter().filter_map(|(at, event)| {
        let kind = event.type_name();
        kind.starts_with("LocalActivity")
            .then(|| serde_json::to_value(&event).ok())
            .flatten()
            .map(|data| (kind.to_owned(), data, at))
    });
    body.pending_local_activities = api::fold_pending_local_activities(local, &failures);
    body.pending_timers = read
        .work
        .timers
        .into_iter()
        .map(|timer| api::PendingTimer {
            timer_id: timer.timer_id,
            name: None,
            fires_at: timer.fire_at,
            created_at: None,
        })
        .collect();
    body.buffered_signals = read
        .work
        .signals
        .into_iter()
        .map(|signal| api::BufferedSignal {
            signal_name: signal.name,
            buffered: signal.count,
            oldest_received_at: signal.oldest_received_at,
        })
        .collect();
    // A child can live in another slot file, so the read asks each file.
    // A relay row that waits for its start counts too.
    body.pending_child_workflows = super::lineage_reads::open_children(state, exec)
        .await
        .into_iter()
        .map(|child| api::PendingChildWorkflow {
            child_exec_id: child.exec_id.to_string(),
            child_workflow_name: child.workflow_name,
            state: child.state,
        })
        .collect();
    Ok(Json(body))
}

/// `GET /workflows/{id}/stack` (issue #486).
///
/// The stack decodes for an admin under the read-path gate, as on Postgres.
/// It decodes the input and the checkpoint of each pending activity. Then
/// it writes one audit row.
pub(super) async fn stack(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Json<api::WorkflowStackResponse>, AutumnError> {
    let exec = parse_exec(&id)?;
    let decoder = super::decode::decoder(&state, session).await;
    let mut outcome = autumn_harvest::payload_codec::LossyDecodeOutcome::default();
    let body = stack_body(
        &state,
        &state.handle()?,
        exec,
        decoder.as_ref(),
        &mut outcome,
    )
    .await?;
    super::decode::audit_decoded(&state, &headers, exec, STACK_ROUTE, outcome).await;
    Ok(body)
}

/// `GET /workflows/by-id/{workflow_name}/{workflow_id}/stack` (issue #805).
///
/// It decodes and audits as [`stack`] does, under the route template of
/// the stack, as on Postgres.
pub(super) async fn stack_by_id(
    State(state): State<ApiState>,
    Path(ByIdParams {
        workflow_name,
        workflow_id,
    }): Path<ByIdParams>,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    let exec = resolve_key(&handle, &workflow_name, &workflow_id).await?;
    let decoder = super::decode::decoder(&state, session).await;
    let mut outcome = autumn_harvest::payload_codec::LossyDecodeOutcome::default();
    let body = stack_body(&state, &handle, exec, decoder.as_ref(), &mut outcome).await;
    super::decode::audit_decoded(&state, &headers, exec, STACK_ROUTE, outcome).await;
    Ok(super::api::by_id_response(body, exec))
}

// ── History export ──────────────────────────────────────────────────────────

/// The route template of the export, for its decode audit row.
const EXPORT_ROUTE: &str = "GET /workflows/{id}/history/export";

/// `GET /workflows/{id}/history/export` (issue #544).
///
/// The export reads the stored history, as on Postgres. The `redacted`
/// policy drops each payload, envelope and all, and never decodes. The
/// `full` policy decodes under the read-path gate and writes its audit row.
pub(super) async fn history_export(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Response, AutumnError> {
    let pairs = decode(raw.as_deref())?;
    let exec = parse_exec(&id)?;
    let query = api::parse_history_export_query(&pairs)?;
    let handle = state.handle()?;
    let shard = super::fanout::shard_of(&state, &handle);
    let (run, replay) = handle
        .read(move |reader| Ok((Run::read(reader, exec)?, reader.stored_replay_input(exec)?)))
        .await
        .map_err(map_error)?;
    // A decode only to redact would expose plaintext for nothing.
    let decoder = if query.payload_policy == HistoryPayloadPolicy::Full {
        super::decode::decoder(&state, session).await
    } else {
        None
    };
    let (execution_timeout, deadline_at) = replay.deadline();
    let export_run = HistoryExportRun {
        workflow_name: run.workflow_name,
        workflow_id: Some(run.workflow_id),
        execution_id: exec,
        state: run.state,
        parent_execution_id: replay.parent(),
        execution_timeout,
        deadline_at,
        context_headers: replay.stored_context_headers().cloned(),
        queue_name: Some(replay.queue_name().to_owned()),
        ..export_run_defaults(exec, shard)
    };
    let mut outcome = autumn_harvest::payload_codec::LossyDecodeOutcome::default();
    let result = export_run.export(
        replay.into_history(),
        query.payload_policy,
        query.max_bytes,
        decoder.as_ref(),
        &mut outcome,
    );
    // The decode runs before the size check, so a rejected export is
    // audited too, as on Postgres.
    super::decode::audit_decoded(&state, &headers, exec, EXPORT_ROUTE, outcome).await;
    Ok(match result {
        Ok(document) => Json(document).into_response(),
        Err(error) => history_export_error_response(error),
    })
}

/// The export fields that this backend never stores, and no context
/// headers or queue.
///
/// The drive of a run feeds no start provenance to the workflow context. An
/// export that carried one would make a replay diverge from the run, so it
/// stays `None`. Each caller sets the stored queue of the run, and its
/// stored header cell. The export decodes that cell only under its gate.
const fn export_run_defaults(exec: ExecutionId, shard_id: i32) -> HistoryExportRun {
    HistoryExportRun {
        workflow_name: String::new(),
        workflow_id: None,
        queue_name: None,
        execution_id: exec,
        shard_id,
        state: String::new(),
        context_headers: None,
        execution_timeout: None,
        deadline_at: None,
        parent_execution_id: None,
        start_provenance: None,
    }
}

/// The route template of the batch export, for its decode audit row.
const BATCH_EXPORT_ROUTE: &str = "GET /admin/history/exports";

/// `GET /admin/history/exports`.
///
/// The query, the order, the limit, the documents and the response are those
/// of Postgres. Each file is the shard of `super::fanout`. A file that cannot
/// be read is unavailable, so the status reads `partial`. The `full` policy
/// decodes under the read-path gate and writes one audit row for the whole
/// request.
pub(super) async fn history_exports(
    State(state): State<ApiState>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Response, AutumnError> {
    let pairs = decode(raw.as_deref())?;
    let query = api::parse_history_batch_export_query(&pairs)?;
    let source = SqliteHistorySource::of(&state);
    // A decode only to redact would expose plaintext for nothing.
    let decoder = if query.payload_policy == HistoryPayloadPolicy::Full {
        super::decode::decoder(&state, session).await
    } else {
        None
    };
    let mut outcome = autumn_harvest::payload_codec::LossyDecodeOutcome::default();
    let response =
        history_bundle::export_batch(&source, &query, decoder.as_ref(), &mut outcome).await;
    super::decode::audit_decoded_request(&state, &headers, BATCH_EXPORT_ROUTE, outcome).await;
    Ok(Json(response).into_response())
}

/// The route template of the sample export, for its decode audit row.
const SAMPLE_EXPORT_ROUTE: &str = "GET /admin/history/export-sample";

/// `GET /admin/history/export-sample`.
///
/// The query, the stratification, the byte budget, the manifest and the
/// response are those of Postgres. Each file is the shard of
/// `super::fanout`. A file that cannot be read is unavailable, so the status
/// reads `partial`. The `full` policy decodes under the read-path gate and
/// writes one audit row for the whole request.
pub(super) async fn history_sample(
    State(state): State<ApiState>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
) -> Result<Response, AutumnError> {
    let pairs = decode(raw.as_deref())?;
    let query = api::parse_history_sample_export_query(&pairs)?;
    let source = SqliteHistorySource::of(&state);
    // A decode only to redact would expose plaintext for nothing.
    let decoder = if query.payload_policy == HistoryPayloadPolicy::Full {
        super::decode::decoder(&state, session).await
    } else {
        None
    };
    let mut outcome = autumn_harvest::payload_codec::LossyDecodeOutcome::default();
    let response =
        history_bundle::export_sample(&source, &query, decoder.as_ref(), &mut outcome).await;
    super::decode::audit_decoded_request(&state, &headers, SAMPLE_EXPORT_ROUTE, outcome).await;
    Ok(Json(response).into_response())
}

/// The candidate reads and history loads of the Harvest files, by shard.
///
/// A slot with no file holds no candidate. A file that this process cannot
/// open keeps its error, so the export names its shard as unavailable. A
/// load reads the file that its candidate read opened. See
/// [`HeldFiles`](super::fanout::HeldFiles).
///
/// A slot of another host is read through its owner. A read whose owner does
/// not answer in time marks the shard down. Each later read of that shard
/// then fails at once. An [`OwnerWatch`](super::fanout::OwnerWatch) also
/// fails each other slot of that owner at once, and pings the other owner
/// hosts at the first forward. So the export waits about one deadline, not
/// one for each slot of a host that is down.
struct SqliteHistorySource<'a> {
    state: &'a ApiState,
    shards: Vec<i32>,
    files: super::fanout::HeldFiles<'a>,
    down: std::sync::Mutex<HashMap<i32, String>>,
    owners: tokio::sync::Mutex<super::fanout::OwnerWatch>,
}

impl<'a> SqliteHistorySource<'a> {
    /// The files of the request.
    fn of(state: &'a ApiState) -> Self {
        Self {
            state,
            shards: super::fanout::expected(state),
            files: super::fanout::HeldFiles::new(state),
            down: std::sync::Mutex::new(HashMap::new()),
            owners: tokio::sync::Mutex::new(super::fanout::OwnerWatch::new()),
        }
    }

    /// Read `read` from the file of `shard_id`. `None` is a slot with no
    /// file.
    async fn read<T: serde::de::DeserializeOwned>(
        &self,
        shard_id: i32,
        read: super::owned_reads::FileRead,
    ) -> Result<Option<T>, String> {
        if let Some(error) = self.down_error(shard_id) {
            return Err(error);
        }
        let Some(handle) = self.file(shard_id).await? else {
            return Ok(None);
        };
        if handle.is_of_another_host() {
            let rest: Vec<i32> = self
                .shards
                .iter()
                .copied()
                .filter(|shard| *shard != shard_id)
                .collect();
            let silent = self
                .owners
                .lock()
                .await
                .silent_shard(self.state, shard_id, &rest)
                .await;
            if let Some(error) = silent {
                return Err(self.mark_down(shard_id, &error));
            }
        }
        match super::owned_reads::read_maybe(&handle, read).await {
            Ok(value) => Ok(value),
            Err(error @ super::HarvestSqliteError::FrontTimeout { .. }) => {
                Err(self.mark_down(shard_id, &error))
            }
            Err(error) => Err(error.to_string()),
        }
    }

    /// Mark `shard_id` down with `error`, and return the text of `error`.
    fn mark_down(&self, shard_id: i32, error: &super::HarvestSqliteError) -> String {
        let text = error.to_string();
        if let Ok(mut down) = self.down.lock() {
            down.insert(shard_id, text.clone());
        }
        text
    }

    /// The error of a shard whose owner did not answer in time.
    fn down_error(&self, shard_id: i32) -> Option<String> {
        self.down
            .lock()
            .ok()
            .and_then(|down| down.get(&shard_id).cloned())
    }

    /// The file of `shard_id`. `None` is a slot with no file.
    async fn file(&self, shard_id: i32) -> Result<Option<super::HarvestSqlite>, String> {
        self.files.get(shard_id).await
    }
}

impl HistoryBundleSource for SqliteHistorySource<'_> {
    fn shards(&self) -> Vec<i32> {
        self.shards.clone()
    }

    async fn candidates(
        &self,
        shard_id: i32,
        query: &history_bundle::HistoryBatchExportQuery,
    ) -> Result<Vec<ExportCandidate>, String> {
        let filter = HistoryExportFilter {
            workflow_name: query.workflow_name.clone(),
            states: query.states.clone(),
            updated_after: query.updated_after,
            updated_before: query.updated_before,
            limit: query.limit,
        };
        let rows: Vec<autumn_harvest_sqlite::HistoryExportRow> = self
            .read(
                shard_id,
                super::owned_reads::FileRead::HistoryExportRows { filter },
            )
            .await?
            .unwrap_or_default();
        Ok(rows
            .into_iter()
            .map(|row| ExportCandidate {
                run: HistoryExportRun {
                    workflow_name: row.workflow_name,
                    workflow_id: Some(row.workflow_id),
                    state: row.state,
                    parent_execution_id: row.parent,
                    context_headers: row.context_headers,
                    queue_name: Some(row.queue_name),
                    ..export_run_defaults(row.exec_id, shard_id)
                },
                last_history_event_at: row.last_history_event_at,
            })
            .collect())
    }

    async fn load(&self, candidate: &ExportCandidate) -> CandidateHistory {
        let exec = candidate.run.execution_id;
        let shard_id = candidate.run.shard_id;
        // A local file loads in place, with no copy and no size bound.
        match self.file(shard_id).await {
            Ok(Some(handle)) if !handle.is_of_another_host() => {
                return handle
                    .read(move |reader| Ok(load_export_candidate(reader, exec)))
                    .await
                    .unwrap_or_else(|error| CandidateHistory::Failed(error.to_string()));
            }
            Ok(Some(_)) => {}
            Ok(None) => return CandidateHistory::Dropped(VANISHED_REASON.to_owned()),
            Err(error) => return CandidateHistory::Failed(error),
        }
        let read = super::owned_reads::FileRead::HistoryLoad { exec };
        match self.read(shard_id, read).await {
            Ok(Some(history)) => history,
            Ok(None) => CandidateHistory::Dropped(VANISHED_REASON.to_owned()),
            Err(error) => CandidateHistory::Failed(error),
        }
    }

    async fn sample_candidates(
        &self,
        shard_id: i32,
        query: &history_bundle::HistorySampleExportQuery,
    ) -> Result<Vec<SampleCandidate>, String> {
        let filter = HistorySampleFilter {
            states: query.states.clone(),
            workflow_name: query.workflow_name.clone(),
            per_workflow: query.per_workflow,
            order: query.order,
            max_total: autumn_harvest::replay_sample::MAX_SAMPLE_TOTAL,
        };
        let rows: Vec<autumn_harvest_sqlite::HistorySampleRow> = self
            .read(
                shard_id,
                super::owned_reads::FileRead::HistorySampleRows { filter },
            )
            .await?
            .unwrap_or_default();
        Ok(rows
            .into_iter()
            .map(|row| SampleCandidate {
                run: HistoryExportRun {
                    workflow_name: row.workflow_name,
                    workflow_id: Some(row.workflow_id),
                    state: row.state,
                    parent_execution_id: row.parent,
                    context_headers: row.context_headers,
                    queue_name: Some(row.queue_name),
                    ..export_run_defaults(row.exec_id, shard_id)
                },
                started_at: row.started_at,
                in_flight_total: row.in_flight_total,
            })
            .collect())
    }
}

/// Load the history of the batch export candidate `exec`.
///
/// The read takes the stored history first and the deadline fields last, the
/// safe order of the Postgres load. A run that retention purged after the
/// candidate read is dropped with the Postgres reason.
pub(super) fn load_export_candidate(reader: &SqliteReader, exec: ExecutionId) -> CandidateHistory {
    match reader.stored_replay_input(exec) {
        Ok(replay) => {
            let (execution_timeout, deadline_at) = replay.deadline();
            CandidateHistory::Loaded {
                events: replay.into_history(),
                execution_timeout,
                deadline_at,
            }
        }
        Err(SqliteError::ExecutionNotFound(_)) => {
            CandidateHistory::Dropped(VANISHED_REASON.to_owned())
        }
        Err(error) => CandidateHistory::Failed(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    // The `#[workflow]` macro needs an `async fn`.
    #![allow(clippy::unused_async)]

    use super::*;
    use autumn_harvest::prelude::*;
    use autumn_harvest_sqlite::{HistoryExportFilter, RunState, SqliteRuntime};

    /// Returns its input.
    #[workflow]
    async fn echo(
        _ctx: &WorkflowContext,
        input: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        Ok(input)
    }

    /// A run that retention purges between the candidate read and the load
    /// is dropped with the Postgres reason. A live run loads its history.
    #[tokio::test]
    async fn a_run_purged_after_the_candidate_read_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let mut runtime = SqliteRuntime::open(&path).unwrap();
        runtime.register_workflow(&echo_info());
        let kept = runtime
            .start_workflow("echo", serde_json::json!(1))
            .unwrap();
        let purged = runtime
            .start_workflow("echo", serde_json::json!(2))
            .unwrap();
        for exec in [kept, purged] {
            let state = runtime.run_until_blocked(exec).await.unwrap();
            assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        }
        let reader = SqliteReader::open(&path).unwrap();
        let rows = reader
            .history_export_rows(&HistoryExportFilter {
                limit: 10,
                ..HistoryExportFilter::default()
            })
            .unwrap();
        assert_eq!(rows.len(), 2);

        let conn = rusqlite::Connection::open(&path).unwrap();
        for table in ["harvest_events", "harvest_executions"] {
            conn.execute(
                &format!("DELETE FROM {table} WHERE exec_id = ?1"),
                [purged.to_string()],
            )
            .unwrap();
        }

        match load_export_candidate(&reader, purged) {
            CandidateHistory::Dropped(reason) => assert_eq!(reason, VANISHED_REASON),
            other => panic!("{other:?}"),
        }
        match load_export_candidate(&reader, kept) {
            CandidateHistory::Loaded { events, .. } => assert!(!events.is_empty()),
            other => panic!("{other:?}"),
        }
    }
}
