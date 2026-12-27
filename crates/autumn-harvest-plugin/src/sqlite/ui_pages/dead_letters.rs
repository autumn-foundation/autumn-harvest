//! `ui/dead-letters`: the dead-letter list and its summary view. Admin
//! only, as on Postgres.
//!
//! The query rules, the paging and the markup are the shared Postgres
//! code. Each file reads its own rows with the filters of the page, as each
//! Postgres shard does. The summary view merges the aggregate of each file.

use std::collections::{HashMap, HashSet};

use autumn_harvest::audit::{OP_PAYLOAD_DECODE_READ, SOURCE_UI, STATUS_SUCCEEDED};
use autumn_harvest::dlq_model::BulkDlqFilter;
use autumn_harvest::models::{DeadLetter, HarvestEvent};
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{DeadLetterSelection, HistoryFilter, SqliteReader, SqliteResult};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Extension;
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use maud::Markup;

use super::super::api::ApiState;
use super::super::fanout;
use super::super::ops::{Audit, AuditOutcome, audit_outcome};
use crate::ui::{
    DeadLetterListParams, DeadLetterPageQuery, DeadLetterUiFilters, DeadLetterUiRow,
    ShardDeadLetterResult,
};

/// The events of a run that each row shows, newest last, as on Postgres.
const LAST_EVENTS: i64 = 10;

/// The route of the page, for its decode audit row.
const PAGE_ROUTE: &str = "GET /ui/dead-letters";

/// The bulk selection of the filters of the page. The selection terms are
/// the terms of the Postgres page.
fn selection_of(filters: &DeadLetterUiFilters) -> DeadLetterSelection {
    DeadLetterSelection {
        filter: BulkDlqFilter {
            workflow_name: filters.workflow_name.clone(),
            failed_after: filters.failed_after,
            failed_before: filters.failed_before,
            ..BulkDlqFilter::default()
        },
        dead_letter_id: None,
        task_type: filters.task_kind.map(|kind| kind.as_db_value().to_owned()),
    }
}

/// The dead letter `row` in the Postgres row shape.
fn dead_letter_of(row: autumn_harvest_sqlite::DeadLetter) -> DeadLetter {
    DeadLetter {
        id: row.id,
        original_task_id: row.original_task_id,
        queue_name: row.queue_name,
        task_type: row.task_type,
        workflow_exec_id: row.workflow_exec_id,
        activity_name: row.activity_name,
        input: row.input,
        error: row.error,
        attempts: row.attempts,
        failed_at: row.failed_at,
        owner: row.owner,
        severity: row.severity,
        workflow_name: row.workflow_name,
        quota_key: row.quota_key,
    }
}

/// The workflow name and the last events of the run `exec`, or `None` when
/// the file no longer holds the run.
fn run_details(
    reader: &SqliteReader,
    exec: autumn_harvest::ExecutionId,
    fallback: jiff::Timestamp,
) -> SqliteResult<Option<(Option<String>, Vec<HarvestEvent>)>> {
    let description = match reader.describe(exec) {
        Ok(description) => description,
        Err(autumn_harvest_sqlite::SqliteError::ExecutionNotFound(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    let name = description.summary.workflow_name.value().cloned();
    let probe = reader.history_page(exec, &HistoryFilter::new().limit(1))?;
    let after = (probe.last_event_id - LAST_EVENTS).max(0);
    let page = reader.history_page(
        exec,
        &HistoryFilter::new()
            .after(Some(after))
            .limit(u32::try_from(LAST_EVENTS).unwrap_or(u32::MAX)),
    )?;
    let events = page
        .events
        .into_iter()
        .map(|paged| HarvestEvent {
            id: paged.id,
            workflow_exec_id: exec.as_uuid(),
            event_id: i32::try_from(paged.event_id).unwrap_or(i32::MAX),
            event_type: paged.event.type_name().to_owned(),
            event_data: serde_json::to_value(&paged.event).unwrap_or_default(),
            timestamp: paged.recorded_at.unwrap_or(fallback),
        })
        .collect();
    Ok(Some((name, events)))
}

/// One dead letter of the page, with the workflow name and the last events
/// of its run. The owner of a slot of another host reads it for the page.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UiDeadLetter {
    /// The dead letter, in the Postgres row shape.
    pub dead_letter: DeadLetter,
    /// The workflow name of its run, if the file still holds the run.
    pub workflow_name: Option<String>,
    /// The last events of its run.
    pub events: Vec<HarvestEvent>,
}

/// The rows of one file that the page reads, and the count of the
/// selection. The rows are each match up to `limit`. Each row has the
/// workflow name and the last events of its run.
///
/// # Errors
///
/// Returns the error of a failed read.
pub fn ui_dead_letters(
    reader: &SqliteReader,
    selection: &DeadLetterSelection,
    limit: i64,
) -> SqliteResult<super::super::owned_reads::UiDeadLetters> {
    let rows = reader.list_selected_dead_letters(selection, limit)?;
    let execs: HashSet<uuid::Uuid> = rows.iter().filter_map(|row| row.workflow_exec_id).collect();
    let mut details = HashMap::new();
    for exec in execs {
        let fallback = rows
            .iter()
            .find(|row| row.workflow_exec_id == Some(exec))
            .map_or(jiff::Timestamp::UNIX_EPOCH, |row| row.failed_at);
        let id = autumn_harvest::ExecutionId::from_uuid(exec);
        if let Some(found) = run_details(reader, id, fallback)? {
            details.insert(exec, found);
        }
    }
    let count = reader.count_bulk_filter_matches(selection)?;
    let rows = rows
        .into_iter()
        .map(|row| {
            let (workflow_name, events) = row
                .workflow_exec_id
                .and_then(|exec| details.get(&exec).cloned())
                .unwrap_or_default();
            UiDeadLetter {
                dead_letter: dead_letter_of(row),
                workflow_name,
                events,
            }
        })
        .collect();
    Ok(super::super::owned_reads::UiDeadLetters {
        rows,
        count: u64::try_from(count).unwrap_or(0),
    })
}

/// `GET ui/dead-letters`.
///
/// For an admin with `decode_payloads_on_read`, the page decodes the
/// input, the error and the events of each row. A page that decodes an
/// envelope writes one `payload.decode_read` row with the source `ui`.
pub(super) async fn list(
    State(state): State<ApiState>,
    Query(params): Query<DeadLetterListParams>,
    headers: HeaderMap,
    session: Option<Extension<Session>>,
) -> Result<Markup, AutumnError> {
    let codecs = super::super::decode::decoder(&state, session).await;
    let query = crate::ui::parse_dead_letter_page_query(&params);
    if query.summary {
        return summary(&state, &query, params.group_by.as_deref()).await;
    }
    let selection = selection_of(&query.filters);
    let limit = query.fetch_limit();
    let wanted = query.filters.shard_id;
    // A slot of another host answers through its owner.
    let observations = fanout::observe_read_some(&state, |shard| {
        wanted.is_none_or(|wanted| wanted == shard).then(|| {
            super::super::owned_reads::FileRead::UiDeadLetters {
                selection: selection.clone(),
                limit,
            }
        })
    })
    .await
    .into_iter()
    .map(|observation| {
        let shard = ShardId::new(observation.shard_id);
        let rows = observation.rows.into_iter().next().map(
            |file: super::super::owned_reads::UiDeadLetters| {
                let rows: Vec<DeadLetterUiRow> = file
                    .rows
                    .into_iter()
                    .map(|row| DeadLetterUiRow {
                        shard_id: shard,
                        dead_letter: row.dead_letter,
                        workflow_name: row.workflow_name,
                        events: row.events,
                    })
                    .collect();
                (rows, file.count)
            },
        );
        (observation.shard_id, observation.error, rows)
    });
    let mut total = Some(0usize);
    let mut shard_results: Vec<ShardDeadLetterResult> = Vec::new();
    for (shard, error, rows) in observations {
        let shard = ShardId::new(shard);
        match (error, rows) {
            (Some(error), _) => {
                total = None;
                shard_results.push((shard, Err(error)));
            }
            (None, Some((rows, count))) => {
                total = total.map(|sum| sum + usize::try_from(count).unwrap_or(0));
                shard_results.push((shard, Ok(rows)));
            }
            (None, None) => shard_results.push((shard, Ok(Vec::new()))),
        }
    }
    let mut paged = crate::ui::page_dead_letter_rows(&query, shard_results, total);
    if let Some(codecs) = codecs.as_ref() {
        let outcome = crate::ui::decode_dead_letter_rows(codecs, &mut paged.rows);
        if outcome.touched() {
            let row = Audit {
                operation: OP_PAYLOAD_DECODE_READ,
                target_type: autumn_harvest::audit::TARGET_DEAD_LETTER,
                target_id: None,
                route: PAGE_ROUTE,
            };
            let decoded = AuditOutcome {
                status: STATUS_SUCCEEDED,
                shard_id: Some(fanout::request_shard(&state)),
                source: Some(SOURCE_UI),
                ..AuditOutcome::default()
            };
            audit_outcome(&state, &headers, &row, &decoded).await;
        }
    }
    Ok(crate::ui::render_paged_dead_letters(&query, &paged))
}

/// The summary view: the aggregate of each file, merged as on Postgres.
///
/// An unknown `group_by` dimension is a `400`.
async fn summary(
    state: &ApiState,
    query: &DeadLetterPageQuery,
    group_by: Option<&str>,
) -> Result<Markup, AutumnError> {
    let (params, group_by) = crate::ui::dead_letter_summary_params(&query.filters, group_by)?;
    let wanted = query.filters.shard_id;
    // A slot of another host answers through its owner.
    let observations = fanout::observe_read_some(state, |shard| {
        wanted
            .is_none_or(|wanted| wanted == shard)
            .then(|| super::super::owned_reads::FileRead::DeadLetterAggregate(params.clone()))
    })
    .await;
    let mut partials = Vec::new();
    let mut shard_errors = Vec::new();
    for observation in observations {
        match observation.error {
            Some(error) => shard_errors.push((ShardId::new(observation.shard_id), error)),
            None => partials.extend(observation.rows),
        }
    }
    let response = autumn_harvest::dlq::merge_dlq_aggregates(&params, partials);
    Ok(crate::ui::render_dead_letters_summary_view(
        query,
        &group_by,
        &response,
        &shard_errors,
    ))
}
