//! The workflow detail handler, archived history and the blocked-on data.

use super::common::format_timestamp;
use super::common::layout;
use super::common::pretty_json;
use super::forms::BlockedOnData;
use super::forms::WorkflowActionEcho;
use super::forms::WorkflowDetailParams;
use super::workflow_detail_render::ACTIVITY_PANEL_EVENT_TYPES;
use super::workflow_detail_render::ACTIVITY_PANEL_MAX_EVENTS;
use super::workflow_detail_render::DETAIL_EVENT_PAGE_SIZE;
use super::workflow_detail_render::SIGNAL_UPDATE_PANEL_LIMIT;
use super::workflow_detail_render::SIGNAL_UPDATE_TYPES;
use super::workflow_detail_render::WORKFLOW_LOG_PANEL_LIMIT;
use super::workflow_detail_render::WorkflowLogsPanelData;
use super::workflow_detail_render::render_workflow_detail_live;
use super::workflow_list::resolve_workflow_detail_event_page;
use crate::api::HarvestApiState;
use crate::api::audit_decoded_read;
use crate::api::db_conn_for_execution;
use crate::api::decode_workflow_execution_fields;
use crate::api::extension_session;
use crate::api::fetch_archived_history;
use crate::api::load_execution;
use crate::api::map_error;
use crate::api::parse_execution_id;
use crate::api::read_path_decoder;
use autumn_harvest::audit::SOURCE_UI;
use autumn_harvest::audit::TARGET_WORKFLOW;
use autumn_harvest::error::database_error;
use autumn_harvest::models::ExternalTask;
use autumn_harvest::models::HarvestEvent;
use autumn_harvest::models::HarvestSignal;
use autumn_harvest::models::HarvestTimer;
use autumn_harvest::models::TaskQueueItem;
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::payload_codec::LossyDecodeOutcome;
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::schema::harvest_events;
use autumn_harvest::schema::harvest_external_tasks;
use autumn_harvest::schema::harvest_signals;
use autumn_harvest::schema::harvest_task_queue;
use autumn_harvest::schema::harvest_timers;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::types::ExecutionId as HarvestExecutionId;
use autumn_web::error::AutumnError;
use autumn_web::extract::Path;
use autumn_web::extract::Query;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Extension;
use axum::response::IntoResponse as _;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use maud::Markup;
use maud::html;
use serde_json::Value;
use tracing::warn;

#[allow(clippy::too_many_lines)]
pub(super) async fn workflow_detail_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    Query(params): Query<WorkflowDetailParams>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
    token: Option<Extension<crate::api_token::TokenPrincipal>>,
    role: Option<Extension<crate::roles::RolePrincipal>>,
) -> axum::response::Response {
    let hint_session = extension_session(maybe_session.clone());
    let page = render_workflow_detail_page(
        &api_state,
        &id,
        params.event_page.as_deref(),
        params.jump_event.as_deref(),
        params.log_level.as_deref(),
        params.flash.as_deref(),
        WorkflowActionEcho::default(),
        false,
        "GET /ui/workflows/{id}",
        &headers,
        maybe_session,
    )
    .await;
    match page {
        Ok(markup) => markup.into_response(),
        Err(err) => {
            let token = token.map(|Extension(token)| token);
            let role = role.map(|Extension(role)| role);
            let is_admin = caller_is_harvest_admin(&api_state, token, role, hint_session).await;
            archived_history_hint(&api_state, &id, err, is_admin)
        }
    }
}

/// Whether the caller passes `require_harvest_admin` (issue #1983).
///
/// The guard admits a verified API token, then a role principal, then an
/// admin session. This check does the same, so each of them gets the link.
///
/// The role layer admits a role on every Vantage `GET` by its scope. So a
/// role that reached the detail page can also open the archive page.
pub(super) async fn caller_is_harvest_admin(
    api_state: &HarvestApiState,
    token: Option<crate::api_token::TokenPrincipal>,
    role: Option<crate::roles::RolePrincipal>,
    session: Option<Session>,
) -> bool {
    token.is_some()
        || role.is_some()
        || crate::api::has_harvest_admin_access(api_state, session).await
}

/// Turn a 404 on the detail page into a link to the archive (issue #1983).
///
/// Retention deletes a pruned run from Postgres. When an archiver is set, the
/// 404 page links to the archived history. The archive page is admin only,
/// so only an admin gets the link. Other errors pass through.
pub(super) fn archived_history_hint(
    api_state: &HarvestApiState,
    id: &str,
    err: AutumnError,
    is_admin: bool,
) -> axum::response::Response {
    let has_archiver = api_state
        .runtime()
        .is_ok_and(|runtime| runtime.history_archiver().is_some());
    let exec_id = match parse_execution_id(id) {
        Ok(exec_id)
            if is_admin && has_archiver && err.status() == axum::http::StatusCode::NOT_FOUND =>
        {
            exec_id
        }
        _ => return err.into_response(),
    };
    let body = html! {
        div.card {
            h3 { "Execution not found" }
            p {
                "Postgres has no row for execution " code { (exec_id) } ". "
                "Retention deletes a finished run after its retention age."
            }
            // The page is at `ui/workflows/{id}`, so this resolves to
            // `ui/workflows/{id}/archived-history`.
            a href={ (exec_id) "/archived-history" } { "View archived history" }
        }
    };
    let page = layout("Execution not found · Vantage", &body, "../", None);
    (axum::http::StatusCode::NOT_FOUND, page).into_response()
}

/// Vantage page for the archived history of a run (issue #1983).
pub(super) async fn archived_history_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Markup, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let decoder = read_path_decoder(&api_state, extension_session(maybe_session)).await;
    let doc = fetch_archived_history(
        &api_state,
        &headers,
        exec_id,
        decoder,
        "GET /ui/workflows/{id}/archived-history",
        Some(SOURCE_UI),
    )
    .await?;
    let title = format!("Archived history · {} · Vantage", doc.workflow_name);
    Ok(layout(
        &title,
        &render_archived_history_body(&doc),
        "../../",
        None,
    ))
}

/// The archived-history page shows at most this many events.
///
/// An archive holds a whole history and has no pagination. The API route
/// returns every event.
const ARCHIVED_HISTORY_UI_EVENT_LIMIT: usize = 1000;

/// Body of the archived-history page: run metadata, then the event table.
fn render_archived_history_body(
    doc: &autumn_harvest::history_export::HistoryExportDocument,
) -> Markup {
    let optional = |value: Option<&str>| value.unwrap_or("—").to_string();
    html! {
        div.card {
            h2 { "Archived history" }
            p {
                "Read from the history archiver. "
                "Retention archives a run before it deletes the run from Postgres."
            }
            table {
                tbody {
                    tr { th { "Workflow" } td { (doc.workflow_name) } }
                    tr { th { "Workflow ID" } td { (optional(doc.workflow_id.as_deref())) } }
                    tr { th { "Execution ID" } td { code { (doc.execution_id) } } }
                    tr { th { "State" } td { (doc.status.state) } }
                    tr { th { "Queue" } td { (optional(doc.queue_name.as_deref())) } }
                    tr { th { "Shard" } td { (doc.shard_id) } }
                    @if let Some(parent) = doc.parent_execution_id {
                        tr { th { "Parent" } td { code { (parent) } } }
                    }
                    tr { th { "Archived at" } td { (format_timestamp(Some(doc.exported_at))) } }
                }
            }
        }
        div.card {
            h3 { "Event history (" (doc.events.len()) " events)" }
            @if doc.events.is_empty() {
                div.empty { "The archive holds no events." }
            } @else {
                @if doc.events.len() > ARCHIVED_HISTORY_UI_EVENT_LIMIT {
                    p.flash {
                        "This page shows the first " (ARCHIVED_HISTORY_UI_EVENT_LIMIT)
                        " events. Use GET /workflows/" (doc.execution_id)
                        "/archived-history for the full document."
                    }
                }
                table {
                    thead {
                        tr {
                            th { "#" }
                            th { "Type" }
                            th { "Data" }
                        }
                    }
                    tbody {
                        @for (index, event) in doc.events.iter().take(ARCHIVED_HISTORY_UI_EVENT_LIMIT).enumerate() {
                            tr {
                                td { (index + 1) }
                                td { code { (event.get("type").and_then(Value::as_str).unwrap_or("?")) } }
                                td {
                                    details {
                                        summary { "view payload" }
                                        pre { (pretty_json(event.get("data").unwrap_or(&Value::Null))) }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Loads and renders the workflow detail page.
///
/// Shared by the `GET` route and by the three action-form handlers. Those
/// are Send signal, Reset to event N, and Trigger update, on a rejected
/// submission (issue #1687 review). A rejected submission renders this
/// page directly. It does not redirect with the entered values in the
/// query string. Putting a signal or update payload in a redirect URL
/// would put it in browser history, in proxy/server access logs, and in
/// the same-origin referrer. A payload near the engine's own size cap
/// could also push the URL past a typical request-line limit.
/// `action_echo` carries the rejected values and error in memory instead.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn render_workflow_detail_page(
    api_state: &HarvestApiState,
    id: &str,
    event_page_raw: Option<&str>,
    jump_event_raw: Option<&str>,
    log_level_raw: Option<&str>,
    flash: Option<&str>,
    action_echo: WorkflowActionEcho,
    rendered_at_action_url: bool,
    // The caller's own route, for the payload-decode audit trail (issue
    // #1687). Before this parameter existed, every caller's
    // decoded-payload reads were attributed to the hard-coded
    // `"GET /ui/workflows/{id}"`. That was wrong for the three POST
    // handlers rendering this page directly on a rejected submission.
    // A sensitive-read audit trail must name the request that actually
    // triggered the read, not a different route that happens to share
    // the same renderer.
    route_or_command: &'static str,
    headers: &axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Markup, AutumnError> {
    let exec_id = parse_execution_id(id)?;
    let exec_uuid = exec_id.as_uuid();
    let mut conn = db_conn_for_execution(api_state, exec_id).await?;

    // The newest event id (issue #1982). Only a live page needs it. It is read
    // before the run row and the events. So an event that lands after this
    // read is past the cursor, and the stream sends it. A failed read makes
    // the page static. It does not fail the page.
    let last_event_id: Option<i32> = if rendered_at_action_url {
        None
    } else {
        harvest_events::table
            .filter(harvest_events::workflow_exec_id.eq(exec_uuid))
            .select(diesel::dsl::max(harvest_events::event_id))
            .first(&mut conn)
            .await
            .unwrap_or_else(|e| {
                warn!(
                    error = %e,
                    "workflow detail: newest event id read failed; the page is not live"
                );
                None
            })
    };

    let execution = load_execution(&mut conn, exec_id)
        .await
        .map_err(map_error)?;

    // Resolve event_page before any DB queries so we can use OFFSET/LIMIT directly.
    let page_size = DETAIL_EVENT_PAGE_SIZE;
    let (event_page, event_page_error, jump_event_error) =
        resolve_workflow_detail_event_page(event_page_raw, jump_event_raw, page_size);

    // Total event count — used for pagination controls.
    let total_events: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_uuid))
        .count()
        .get_result(&mut conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;

    // Page of events for the timeline — only the current page is fetched.
    let page_offset = event_page.saturating_mul(page_size);
    let page_events: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_uuid))
        .order(harvest_events::event_id.asc())
        .offset(page_offset)
        .limit(page_size)
        .select(HarvestEvent::as_select())
        .load(&mut conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;

    // Activity-type events for the attempts panel; the type filter excludes
    // heartbeats. Fetch the most recent ACTIVITY_PANEL_MAX_EVENTS rows (DESC)
    // and reverse them, so collect_activity_attempts sees chronological order.
    // The cap then never silently drops activities scheduled near the end of
    // a long history.
    let mut activity_events: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_uuid))
        .filter(harvest_events::event_type.eq_any(ACTIVITY_PANEL_EVENT_TYPES))
        .order(harvest_events::event_id.desc())
        .limit(ACTIVITY_PANEL_MAX_EVENTS)
        .select(HarvestEvent::as_select())
        .load(&mut conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;
    activity_events.reverse();

    // Signal/update events for the signals panel. Fetch DESC so the most recent
    // entries are kept when the panel is capped; reverse before rendering so the
    // table reads oldest→newest.
    let signal_update_events_raw: Vec<HarvestEvent> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_uuid))
        .filter(harvest_events::event_type.eq_any(SIGNAL_UPDATE_TYPES))
        .order(harvest_events::event_id.desc())
        .limit(i64::try_from(SIGNAL_UPDATE_PANEL_LIMIT).unwrap_or(20) + 1)
        .select(HarvestEvent::as_select())
        .load(&mut conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;

    let signal_update_overflow = signal_update_events_raw.len() > SIGNAL_UPDATE_PANEL_LIMIT;
    // Take the most recent SIGNAL_UPDATE_PANEL_LIMIT entries (raw is DESC) and
    // restore chronological order for the panel table.
    let mut signal_update_events: Vec<HarvestEvent> = signal_update_events_raw
        .into_iter()
        .take(SIGNAL_UPDATE_PANEL_LIMIT)
        .collect();
    signal_update_events.reverse();

    // Load direct children (cap at 50 to avoid overwhelming the UI).
    let children: Vec<WorkflowExecution> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(exec_uuid)))
        .order(harvest_workflow_executions::created_at.asc())
        .limit(50)
        .select(WorkflowExecution::as_select())
        .load(&mut conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;

    // Load blocked-on data for non-terminal workflows. Reuse the #252
    // activity-result payload cap as the response-side guard for heartbeat
    // checkpoints (#503); fall back to the default when no runtime is installed.
    let heartbeat_details_cap = api_state.runtime().ok().map_or(
        autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES,
        |r| r.registry().max_activity_result_bytes,
    );
    let mut blocked_on = load_blocked_on_data(
        &mut conn,
        exec_uuid,
        &execution.state,
        heartbeat_details_cap,
    )
    .await?;
    resolve_blocked_on_heartbeat_caps(api_state, &mut blocked_on);

    // Resolve the continue-as-new threshold from the runtime registry if available.
    // This is a lightweight read of an in-memory value — no extra DB query.
    let continue_as_new_threshold = api_state
        .runtime()
        .ok()
        .map(|r| r.registry().history_policy().continue_as_new_threshold());

    // Read-path payload decoding (issue #608): decode the loaded copies only;
    // stored rows are never touched. Write one best-effort audit row per page
    // render that decoded or marked ≥1 envelope. Only the rendered fields are
    // decoded. The attempts/signals panel event copies
    // (`activity_events`/`signal_update_events`) are deliberately excluded,
    // since those panels never render payload fields (PR #936).
    let mut execution = execution;
    let mut page_events = page_events;
    let session = extension_session(maybe_session);
    decode_and_audit_workflow_detail(
        api_state,
        &mut conn,
        headers,
        session.clone(),
        exec_id,
        &mut execution,
        &mut page_events,
        &mut blocked_on,
        route_or_command,
    )
    .await;

    // Open-awaitables diagnostic (issue #615): re-source the blocked-on panel
    // from the SAME replay-derived report `GET /workflows/{id}/awaitables`
    // serves. So the UI and the API can never disagree about why a run is
    // parked. It is gated on harvest-admin access, like the API route's
    // `require_admin` (the #608 `read_path_decoder` pattern in this handler).
    // A non-admin principal sees the side-table panels only, never the
    // replay-derived report the API would deny them. Best-effort: a
    // failure degrades to the side-table panels rather than failing the page,
    // with a warn so a persistent failure is diagnosable. The pooled
    // connection is dropped first, so the report's own connection checkout
    // never overlaps this one (pool-size-1 safety).
    // Durable per-execution author log lines (issue #790, AC5). Admin-gated to
    // mirror `GET /workflows/{id}/logs`'s `require_admin` posture — a non-admin
    // principal must not read through the UI what the API would deny them.
    // Loaded on the page's own connection before it is dropped. Best-effort: a
    // failure hides the panel rather than failing the page (logs are
    // observational, AC7), with a warn so a persistent failure is diagnosable.
    let logs_admin = crate::api::has_harvest_admin_access(api_state, session.clone()).await;
    let log_level_filter = autumn_harvest::WorkflowLogLevel::from_wire(log_level_raw.unwrap_or(""));
    let mut log_read_failed = false;
    let mut log_truncated = false;
    let log_lines: Vec<autumn_harvest::models::HarvestWorkflowLog> = if logs_admin {
        let level_refs: Vec<&str> = log_level_filter
            .map(autumn_harvest::WorkflowLogLevel::as_str)
            .into_iter()
            .collect();
        // Probe for the cap marker DIRECTLY rather than scanning the page. The
        // marker sits at `seq = i64::MAX`, so it sorts last. This panel loads
        // only the first `WORKFLOW_LOG_PANEL_LIMIT` rows. Under the default
        // 1,000-line cap a truncated run's marker can never land in a 200-row
        // page. A scan would report "not truncated" for exactly the runs that
        // dropped the most. Mirrors the API route's own filter-independent probe.
        match autumn_harvest::store::load_workflow_logs(
            &mut conn,
            exec_id,
            &autumn_harvest::store::WorkflowLogQuery {
                after_seq: Some(autumn_harvest::store::WORKFLOW_LOG_TRUNCATION_SEQ - 1),
                limit: 1,
                ..Default::default()
            },
        )
        .await
        {
            Ok(rows) => log_truncated = !rows.is_empty(),
            Err(err) => {
                tracing::warn!(
                    execution_id = %exec_id,
                    error = ?err,
                    "workflow detail: durable log truncation probe failed"
                );
                log_read_failed = true;
            }
        }
        match autumn_harvest::store::load_workflow_logs(
            &mut conn,
            exec_id,
            &autumn_harvest::store::WorkflowLogQuery {
                levels: &level_refs,
                limit: WORKFLOW_LOG_PANEL_LIMIT,
                ..Default::default()
            },
        )
        .await
        {
            Ok(rows) => rows,
            Err(err) => {
                // Best-effort: never fail the page over an observational read.
                // But surface it AS a failure. Otherwise the empty state claims
                // the sink is disabled, which during an incident is the
                // opposite of what happened.
                tracing::warn!(
                    execution_id = %exec_id,
                    error = ?err,
                    "workflow detail: durable log read failed"
                );
                log_read_failed = true;
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };

    drop(conn);
    if !is_terminal_workflow_state(&execution.state)
        && crate::api::has_harvest_admin_access(api_state, session).await
    {
        blocked_on.awaitables = match crate::api::build_awaitables_report(api_state, exec_id).await
        {
            Ok(report) => Some(report),
            Err(err) => {
                tracing::warn!(
                    execution_id = %exec_id,
                    error = ?err,
                    "workflow detail: awaitables report failed; falling back to side tables"
                );
                None
            }
        };
    }

    Ok(render_workflow_detail_live(
        &execution,
        total_events,
        &page_events,
        &activity_events,
        &signal_update_events,
        signal_update_overflow,
        &children,
        event_page,
        &blocked_on,
        flash,
        event_page_error.as_deref(),
        jump_event_error.as_deref(),
        continue_as_new_threshold,
        &WorkflowLogsPanelData {
            lines: &log_lines,
            level_filter: log_level_filter,
            admin: logs_admin,
            truncated: log_truncated,
            read_failed: log_read_failed,
        },
        &action_echo,
        rendered_at_action_url,
        last_event_id,
    ))
}

/// Decode only the workflow-detail fields the renderer actually displays
/// (PR #936). The first is the execution row's payload fields: the
/// Input/Output/Memo/Search-attributes cards and the error banner. The second
/// is the timeline page's event payloads, rendered in full under "view
/// payload". The third is the blocked-on panel's heartbeat checkpoints.
///
/// Hidden fields are deliberately NOT decoded. The pending-activity `input`,
/// pending-signal payloads, and the attempts/signals panel event copies render
/// only names / error strings / timestamps, never payload fields. Decoding them
/// would burn codec/KMS work. It would also count envelopes in the
/// `payload.decode_read` audit outcome for plaintext the operator is never
/// shown. Returns the merged outcome for the page's single audit row, so the
/// audit accounting covers exactly the surfaced fields.
pub(super) fn decode_workflow_detail_rendered_fields(
    codecs: &PayloadCodecs,
    execution: &mut WorkflowExecution,
    timeline_events: &mut [HarvestEvent],
    blocked_on: &mut BlockedOnData,
) -> LossyDecodeOutcome {
    let mut outcome = decode_workflow_execution_fields(execution, codecs);
    for event in timeline_events.iter_mut() {
        outcome = outcome.merged(codecs.decode_value_lossy(&mut event.event_data));
    }
    for task in &mut blocked_on.activities {
        if let Some(checkpoint) = task.heartbeat_details.as_mut() {
            outcome = outcome.merged(codecs.decode_value_lossy(checkpoint));
        }
    }
    outcome
}

/// Read-path payload decoding for the workflow-detail page (issue #608).
///
/// It resolves the decode-only-when-admin gate ([`read_path_decoder`]). When
/// active, it tolerantly decodes the loaded copies of the rendered fields only
/// (see [`decode_workflow_detail_rendered_fields`]). It then writes the page's
/// single best-effort audit row when ≥1 surfaced envelope was touched.
/// Operates on in-memory copies only; stored rows are untouched.
///
/// `conn` is the page handler's own (execution-shard) pooled connection. The
/// audit row is written through it, so no second connection is acquired
/// while the caller's is still live (PR #936).
#[allow(clippy::too_many_arguments)]
async fn decode_and_audit_workflow_detail(
    api_state: &HarvestApiState,
    conn: &mut AsyncPgConnection,
    headers: &axum::http::HeaderMap,
    session: Option<Session>,
    exec_id: HarvestExecutionId,
    execution: &mut WorkflowExecution,
    timeline_events: &mut [HarvestEvent],
    blocked_on: &mut BlockedOnData,
    route_or_command: &'static str,
) {
    let Some(codecs) = read_path_decoder(api_state, session).await else {
        return;
    };
    let outcome =
        decode_workflow_detail_rendered_fields(&codecs, execution, timeline_events, blocked_on);
    let target = exec_id.to_string();
    audit_decoded_read(
        api_state,
        Some(conn),
        headers,
        TARGET_WORKFLOW,
        Some(&target),
        route_or_command,
        Some(exec_id.shard()),
        outcome,
        Some(SOURCE_UI),
    )
    .await;
}

pub(super) fn is_terminal_workflow_state(state: &str) -> bool {
    matches!(
        state,
        "COMPLETED" | "FAILED" | "CANCELLED" | "TIMED_OUT" | "CONTINUED_AS_NEW" | "TERMINATED"
    )
}

async fn load_blocked_on_data(
    conn: &mut AsyncPgConnection,
    exec_uuid: uuid::Uuid,
    state: &str,
    heartbeat_details_cap: u64,
) -> Result<BlockedOnData, AutumnError> {
    if is_terminal_workflow_state(state) {
        return Ok(BlockedOnData {
            activities: vec![],
            external_tasks: vec![],
            timers: vec![],
            signals: vec![],
            heartbeat_details_cap,
            heartbeat_caps: std::collections::HashMap::new(),
            awaitables: None,
        });
    }

    let activities: Vec<TaskQueueItem> = harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_uuid)))
        .filter(
            harvest_task_queue::state
                .eq("PENDING")
                .or(harvest_task_queue::state.eq("CLAIMED"))
                .or(harvest_task_queue::state.eq("RUNNING"))
                .or(harvest_task_queue::state.eq("BACKOFF")),
        )
        .filter(harvest_task_queue::task_type.eq("activity"))
        // Stable ordering (id tiebreaker) so the per-page checkpoint budget
        // (#503) keeps/omits the same checkpoints deterministically.
        .order((
            harvest_task_queue::scheduled_at.asc(),
            harvest_task_queue::id.asc(),
        ))
        .limit(20)
        .select(TaskQueueItem::as_select())
        .load::<TaskQueueItem>(conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;

    let timers: Vec<HarvestTimer> = harvest_timers::table
        .filter(harvest_timers::workflow_exec_id.eq(exec_uuid))
        .filter(harvest_timers::fired.eq(false))
        .order(harvest_timers::fires_at.asc())
        .limit(20)
        .select(HarvestTimer::as_select())
        .load(conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;

    let signals: Vec<HarvestSignal> = harvest_signals::table
        .filter(harvest_signals::workflow_exec_id.eq(exec_uuid))
        .filter(diesel::dsl::not(harvest_signals::consumed))
        .order(harvest_signals::received_at.asc())
        .limit(20)
        .select(HarvestSignal::as_select())
        .load(conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;

    // External activities awaiting a third-party result (state = 'PENDING').
    let external_tasks: Vec<ExternalTask> = harvest_external_tasks::table
        .filter(harvest_external_tasks::workflow_exec_id.eq(exec_uuid))
        .filter(harvest_external_tasks::state.eq("PENDING"))
        .order(harvest_external_tasks::created_at.asc())
        .limit(20)
        .select(ExternalTask::as_select())
        .load(conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;

    Ok(BlockedOnData {
        activities,
        external_tasks,
        timers,
        signals,
        heartbeat_details_cap,
        heartbeat_caps: std::collections::HashMap::new(),
        awaitables: None,
    })
}

/// Resolve each pending activity's effective heartbeat checkpoint cap
/// (per-activity `max_result_bytes` raised against the global ceiling).
/// This mirrors the stack API, so a configured large-payload activity keeps
/// full checkpoint visibility in the UI too (#503). No-op when no runtime is
/// installed; the global default cap then applies at render time.
fn resolve_blocked_on_heartbeat_caps(api_state: &HarvestApiState, blocked_on: &mut BlockedOnData) {
    if let Ok(rt) = api_state.runtime() {
        let registry = rt.registry();
        blocked_on.heartbeat_caps = blocked_on
            .activities
            .iter()
            .filter_map(|t| t.activity_name.clone())
            .map(|name| {
                let cap = registry.activity_result_cap(&name);
                (name, cap)
            })
            .collect();
    }
}
