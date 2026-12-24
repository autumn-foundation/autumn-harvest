//! Rendering of the workflow detail page and its panels.

use super::common::badge_class;
use super::common::format_timestamp;
use super::common::json_card;
use super::common::kv;
use super::common::layout_live;
use super::common::pretty_json;
use super::common::short_id;
use super::common::state_badge;
use super::common::url_encode;
use super::dead_letters_render::truncate_error;
use super::forms::BlockedOnData;
use super::forms::WorkflowActionEcho;
use super::workflow_detail::is_terminal_workflow_state;
use super::workflow_list::LiveView;
use autumn_harvest::models::HarvestEvent;
use autumn_harvest::models::TaskQueueItem;
use autumn_harvest::models::WorkflowExecution;
use maud::Markup;
use maud::PreEscaped;
use maud::html;
use serde_json::Value;
use std::collections::HashMap;

pub(super) const DETAIL_EVENT_PAGE_SIZE: i64 = 100;

/// Maximum activity-type events fetched for the attempts panel.
/// Heartbeats are excluded from the filter, so this cap is only reached
/// on executions with a very large number of distinct activity attempts.
pub(super) const ACTIVITY_PANEL_MAX_EVENTS: i64 = 2000;

pub(super) const SIGNAL_UPDATE_TYPES: &[&str] = &[
    "SignalReceived",
    "UpdateAdmitted",
    "UpdateCompleted",
    "UpdateFailed",
];

pub(super) const SIGNAL_UPDATE_PANEL_LIMIT: usize = 20;

/// Maximum durable workflow-log lines rendered on the detail page (issue #790).
/// The API route (`GET /workflows/{id}/logs`) paginates the full set. The
/// panel shows the FIRST window (oldest-first, in the store's `seq` order)
/// and links out for the rest.
pub(super) const WORKFLOW_LOG_PANEL_LIMIT: i64 = 200;

pub(super) const ACTIVITY_PANEL_EVENT_TYPES: &[&str] = &[
    "ActivityScheduled",
    "ActivityStarted",
    "ActivityCompleted",
    "ActivityFailed",
    "ActivityTimedOut",
    // ActivityHeartbeat intentionally excluded — heartbeats are high-cardinality
    // and carry no information useful for the attempts panel triage view.
    "ActivityAwaitingExternal",
    "ActivityCompletedExternally",
    "ActivityFailedExternally",
    "ActivityExternalDeadlineExtended",
    "LocalActivityScheduled",
    "LocalActivityCompleted",
    "LocalActivityFailed",
    "LocalActivityExhausted",
];

/// Extract a string field from the inner `data` object of an adjacently-tagged event payload.
///
/// Events are stored as `{"type": "...", "data": {...}}`. This helper reaches through the outer
/// wrapper so callers do not have to repeat the two-step lookup everywhere.
fn event_data_field<'a>(event_data: &'a Value, field: &str) -> Option<&'a str> {
    event_data.get("data")?.get(field)?.as_str()
}

/// Extract a numeric field from the inner `data` object of an adjacently-tagged event payload.
fn event_data_u64(event_data: &Value, field: &str) -> Option<u64> {
    event_data.get("data")?.get(field)?.as_u64()
}

/// Map a raw `event_type` string to a human-readable label.
///
/// `execution_state` disambiguates the `WorkflowCancelled` event. It is
/// reused for force-terminate (issue #504, no new event variant). A terminal
/// `WorkflowCancelled` on a `TERMINATED` execution is labelled "Workflow
/// terminated", so the timeline matches the (already correct) state badge.
pub(super) fn event_human_label(
    event_type: &str,
    event_data: &Value,
    execution_state: &str,
) -> String {
    match event_type {
        "WorkflowStarted" => "Workflow started".to_string(),
        "WorkflowCompleted" => "Workflow completed".to_string(),
        "WorkflowFailed" => "Workflow failed".to_string(),
        "WorkflowCancelled" => {
            if execution_state == "TERMINATED" {
                "Workflow terminated".to_string()
            } else {
                "Workflow cancelled".to_string()
            }
        }
        "WorkflowTerminated" => "Workflow terminated".to_string(),
        "WorkflowCancelRequested" => "Cancel requested (deferred)".to_string(),
        "ActivityScheduled" => {
            let name = event_data_field(event_data, "name").unwrap_or("?");
            format!("Activity scheduled: {name}")
        }
        "ActivityStarted" => "Activity started".to_string(),
        "ActivityCompleted" => "Activity completed".to_string(),
        "ActivityFailed" => {
            let err = event_data_field(event_data, "error").unwrap_or("error");
            format!("Activity failed: {}", truncate_error(err))
        }
        "ActivityTimedOut" => "Activity timed out".to_string(),
        "ActivityHeartbeat" => "Activity heartbeat".to_string(),
        "ActivityAwaitingExternal" => {
            let name = event_data_field(event_data, "name").unwrap_or("?");
            format!("Activity awaiting external: {name}")
        }
        "ActivityCompletedExternally" => "Activity completed externally".to_string(),
        "ActivityFailedExternally" => "Activity failed externally".to_string(),
        "ActivityExternalDeadlineExtended" => "External activity deadline extended".to_string(),
        "DecisionCommitted" => {
            let build = event_data_field(event_data, "build_id")
                .filter(|build| !build.is_empty())
                .unwrap_or("<none>");
            let worker = event_data_field(event_data, "worker_id").unwrap_or("?");
            format!("Decision committed: build {build}, worker {worker}")
        }
        "TimerStarted" => "Timer started".to_string(),
        "TimerFired" => "Timer fired".to_string(),
        "TimerCancelled" => "Timer cancelled".to_string(),
        "SignalReceived" => {
            let name = event_data_field(event_data, "signal_name").unwrap_or("?");
            format!("Signal received: {name}")
        }
        "ChildWorkflowStarted" => "Child workflow started".to_string(),
        "ChildWorkflowCompleted" => "Child workflow completed".to_string(),
        "ChildWorkflowFailed" => "Child workflow failed".to_string(),
        "UpdateAdmitted" => "Update admitted".to_string(),
        "UpdateCompleted" => "Update completed".to_string(),
        "UpdateFailed" => "Update failed".to_string(),
        "LocalActivityScheduled" => "Local activity scheduled".to_string(),
        "LocalActivityCompleted" => "Local activity completed".to_string(),
        "LocalActivityFailed" => "Local activity failed".to_string(),
        "LocalActivityExhausted" => "Local activity exhausted".to_string(),
        "VersionMarker" => "Version marker".to_string(),
        "ContinueAsNew" => "Continue as new".to_string(),
        other => other.to_string(),
    }
}

/// A grouped summary row for the activity attempts panel.
struct ActivityAttemptRow {
    name: String,
    attempt_count: usize,
    last_status: String,
    last_ts: String,
    last_error: Option<String>,
}

fn collect_activity_attempts(events: &[HarvestEvent]) -> Vec<ActivityAttemptRow> {
    let mut order: Vec<String> = Vec::new();
    let mut groups: HashMap<String, ActivityAttemptRow> = HashMap::new();

    for event in events {
        if !ACTIVITY_PANEL_EVENT_TYPES.contains(&event.event_type.as_str()) {
            continue;
        }
        let Some(aid) = event_data_field(&event.event_data, "activity_id") else {
            continue;
        };
        let aid = aid.to_string();
        if !groups.contains_key(&aid) {
            let name = event_data_field(&event.event_data, "name")
                .unwrap_or("")
                .to_string();
            order.push(aid.clone());
            groups.insert(
                aid.clone(),
                ActivityAttemptRow {
                    name,
                    attempt_count: 0,
                    last_status: event.event_type.clone(),
                    last_ts: format_timestamp(Some(event.timestamp)),
                    last_error: None,
                },
            );
        }
        if let Some(row) = groups.get_mut(&aid) {
            // Scheduling events: one per attempt for regular activities, one total
            // for local activities (retries are tracked via the attempt field on
            // LocalActivityFailed/LocalActivityExhausted instead).
            if matches!(
                event.event_type.as_str(),
                "ActivityScheduled" | "ActivityAwaitingExternal" | "LocalActivityScheduled"
            ) {
                row.attempt_count += 1;
                if row.name.is_empty() {
                    row.name = event_data_field(&event.event_data, "name")
                        .unwrap_or("")
                        .to_string();
                }
            }
            // Failure events carry an authoritative `attempt` count. Use max() so the
            // panel is accurate whether or not every scheduled event was captured.
            // This covers regular retries, external failures, and local activity retries.
            // `attempt` is serialized as a JSON number, so use the u64 accessor.
            if matches!(
                event.event_type.as_str(),
                "ActivityFailed" | "LocalActivityFailed" | "LocalActivityExhausted"
            ) && let Some(n) = event_data_u64(&event.event_data, "attempt")
            {
                row.attempt_count = row
                    .attempt_count
                    .max(usize::try_from(n).unwrap_or(usize::MAX));
            }
            // Copy the error message from any failure event type.
            if matches!(
                event.event_type.as_str(),
                "ActivityFailed"
                    | "ActivityFailedExternally"
                    | "LocalActivityFailed"
                    | "LocalActivityExhausted"
            ) {
                row.last_error =
                    event_data_field(&event.event_data, "error").map(ToOwned::to_owned);
            }
            row.last_status.clone_from(&event.event_type);
            row.last_ts = format_timestamp(Some(event.timestamp));
        }
    }

    order
        .into_iter()
        .filter_map(|id| groups.remove(&id))
        .collect()
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
#[cfg(test)]
pub(super) fn render_workflow_detail(
    execution: &WorkflowExecution,
    total_events: i64,
    page_events: &[HarvestEvent],
    activity_events: &[HarvestEvent],
    signal_update_events: &[HarvestEvent],
    signal_update_overflow: bool,
    children: &[WorkflowExecution],
    event_page: i64,
    blocked_on: &BlockedOnData,
    flash: Option<&str>,
    event_page_error: Option<&str>,
    jump_event_error: Option<&str>,
    continue_as_new_threshold: Option<u64>,
    logs: &WorkflowLogsPanelData<'_>,
    action_echo: &WorkflowActionEcho,
    rendered_at_action_url: bool,
) -> Markup {
    render_workflow_detail_live(
        execution,
        total_events,
        page_events,
        activity_events,
        signal_update_events,
        signal_update_overflow,
        children,
        event_page,
        blocked_on,
        flash,
        event_page_error,
        jump_event_error,
        continue_as_new_threshold,
        logs,
        action_echo,
        rendered_at_action_url,
        None,
    )
}

/// Renders the workflow detail page.
///
/// `last_event_id` is the newest event of the run (issue #1982). The live
/// script resumes the #324 stream after it, so the stream sends no backfill.
/// `None` gives a static page.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) fn render_workflow_detail_live(
    execution: &WorkflowExecution,
    total_events: i64,
    page_events: &[HarvestEvent],
    activity_events: &[HarvestEvent],
    signal_update_events: &[HarvestEvent],
    signal_update_overflow: bool,
    children: &[WorkflowExecution],
    event_page: i64,
    blocked_on: &BlockedOnData,
    flash: Option<&str>,
    event_page_error: Option<&str>,
    jump_event_error: Option<&str>,
    continue_as_new_threshold: Option<u64>,
    logs: &WorkflowLogsPanelData<'_>,
    action_echo: &WorkflowActionEcho,
    rendered_at_action_url: bool,
    last_event_id: Option<i32>,
) -> Markup {
    let exec_id_str = execution.id.to_string();
    let title = format!("{} · Vantage", execution.workflow_name);
    let detail_badge_class = format!("badge {}", badge_class(&execution.state));

    // Duration string.
    let duration = execution.completed_at.map(|end| {
        let secs = (end - execution.started_at).as_secs().max(0);
        if secs < 60 {
            format!("{secs}s")
        } else if secs < 3600 {
            format!("{}m {}s", secs / 60, secs % 60)
        } else {
            format!("{}h {}m", secs / 3600, (secs % 3600) / 60)
        }
    });

    // Activity attempts from the pre-filtered activity events.
    let activity_attempts = collect_activity_attempts(activity_events);

    // Signal/update panel counts.
    let signal_update_shown = signal_update_events.len();
    let signal_update_label_total = if signal_update_overflow {
        signal_update_shown + 1
    } else {
        signal_update_shown
    };

    // Pagination arithmetic based on the DB-level total.
    let total_events_usize = usize::try_from(total_events).unwrap_or(usize::MAX);
    let page_size = usize::try_from(DETAIL_EVENT_PAGE_SIZE).unwrap_or(100);
    // Preserved across every event-pagination link so paging the timeline does
    // not silently reset the log-level filter (and vice-versa).
    let selected_log_level = logs
        .level_filter
        .map(autumn_harvest::WorkflowLogLevel::as_str);
    let event_page_idx = usize::try_from(event_page).unwrap_or(0);
    let page_start = event_page_idx
        .saturating_mul(page_size)
        .min(total_events_usize);
    let page_end = (page_start + page_events.len()).min(total_events_usize);
    let has_prev_page = event_page > 0;
    let has_next_page = page_end < total_events_usize;
    let last_page = if total_events == 0 {
        0_i64
    } else {
        (total_events - 1) / DETAIL_EVENT_PAGE_SIZE
    };

    let body = html! {
        div.detail-row { a.back href="../workflows" { (PreEscaped("&larr;")) " Back to workflows" } }

        // Issue #1982: `assets/live.js` swaps each region. The flash and the
        // action forms keep their state: a swap waits while a form has focus
        // or typed text.
        div #live-heading data-live-region {
            h2 {
                (execution.workflow_name) " "
                span class=(detail_badge_class) aria-label={ "Status: " (execution.state) } role="status" {
                    (execution.state)
                }
            }
        }

        @if let Some(message) = flash {
            div.flash role="status" tabindex="-1" autofocus { (message) }
        }

        @if let Some(error) = event_page_error {
            span.field-error role="alert" { (error) }
        }
        @if let Some(error) = jump_event_error {
            span.field-error role="alert" { (error) }
        }

        div #live-detail data-live-region {
            @if let Some(error) = execution.error.as_deref() {
                div."error-banner" {
                    strong { "Error:" } " " (error)
                }
            }

            (render_operator_actions(&exec_id_str, &execution.state, logs.admin, action_echo, OperatorForms::ALL))

            div.card {
                h3 { "Metadata" }
                div.kv {
                    (kv("Execution ID", &exec_id_str, true))
                    (kv("Workflow ID", &execution.workflow_id, true))
                    (kv("Run ID", &execution.run_id.to_string(), true))
                    (kv("Shard ID", &execution.shard_id.to_string(), true))
                    (kv("Queue", &execution.queue_name, true))
                    (kv("Started", &format_timestamp(Some(execution.started_at)), false))
                    (kv("Completed", &format_timestamp(execution.completed_at), false))
                    @if let Some(dur) = &duration {
                        (kv("Duration", dur, false))
                    }
                    @if let Some(parent) = execution.parent_id {
                        div.k { "Parent" }
                        div.v {
                            a href={ "../../workflows/" (parent.to_string()) } {
                                code { (short_id(&parent.to_string())) }
                            }
                        }
                    }
                    @if let Some(worker) = execution.sticky_worker_id.as_deref() {
                        (kv("Current worker", worker, true))
                    }
                    @if let Some(timeout) = execution.execution_timeout {
                        (kv("Execution timeout", &format!("{}s", timeout.as_secs()), false))
                    }
                    @if let Some(ref build_id) = execution.assigned_build_id {
                        div.k { "Assigned build" }
                        div.v {
                            a href={ "../build-routing?build_id=" (url_encode(build_id)) }
                               title="View in Build Routing" {
                                code { (build_id) }
                            }
                        }
                    }
                    @if let Some(threshold) = continue_as_new_threshold {
                        (kv("History events", &format!("{total_events} / threshold: {threshold}"), false))
                    } @else {
                        (kv("History events", &total_events.to_string(), false))
                    }
                    @if let Some(ref owner) = execution.owner {
                        div.k { "Owner" }
                        div.v {
                            span class="badge badge-owner" { (owner) }
                        }
                    }
                    @if let Some(ref sev) = execution.severity {
                        @let sev_class = match sev.to_lowercase().as_str() {
                            "sev1" => "badge-sev-sev1",
                            "sev2" => "badge-sev-sev2",
                            "sev3" => "badge-sev-sev3",
                            "sev4" => "badge-sev-sev4",
                            _ => "",
                        };
                        div.k { "Severity" }
                        div.v {
                            span class={ "badge " (sev_class) } { (sev.to_uppercase()) }
                        }
                    }
                    @if let Some(ref rb) = execution.runbook_url {
                        div.k { "Runbook" }
                        div.v {
                            a href=(rb) target="_blank" rel="noopener noreferrer" { (rb) }
                        }
                    }
                }
            }

            // Blocked-on panel
            (render_blocked_on_panel(blocked_on))

            (json_card("Input", &execution.input))
            @if let Some(output) = execution.output.as_ref() {
                (json_card("Output", output))
            }
            @if let Some(memo) = execution.memo.as_ref() {
                (json_card("Memo", memo))
            }
            @if let Some(attrs) = execution.search_attrs.as_ref() {
                (json_card("Search attributes", attrs))
            }

            // Activity attempts panel
            @if !activity_attempts.is_empty() {
                div.card {
                    h3 { "Activity attempts" }
                    table {
                        thead {
                            tr {
                                th { "Activity" }
                                th { "Attempts" }
                                th { "Last status" }
                                th { "Last updated" }
                            }
                        }
                        tbody {
                            @for row in &activity_attempts {
                                @let display_name = if row.name.is_empty() { "—".to_string() } else { row.name.clone() };
                                tr {
                                    td { (display_name) }
                                    td { (row.attempt_count.max(1)) }
                                    td {
                                        code { (row.last_status) }
                                        @if let Some(err) = &row.last_error {
                                            " — " (truncate_error(err))
                                        }
                                    }
                                    td { (row.last_ts) }
                                }
                            }
                        }
                    }
                }
            }

            // Children panel
            @if !children.is_empty() {
                div.card {
                    h3 { "Children (" (children.len()) ")" }
                    table {
                        thead {
                            tr {
                                th { "Exec ID" }
                                th { "Workflow" }
                                th { "Status" }
                                th { "Started" }
                            }
                        }
                        tbody {
                            @for child in children {
                                @let child_id = child.id.to_string();
                                tr {
                                    td {
                                        a href={ "../../workflows/" (child_id) } {
                                            code { (short_id(&child_id)) }
                                        }
                                    }
                                    td { (child.workflow_name) }
                                    td { (state_badge(&child.state)) }
                                    td { (format_timestamp(Some(child.started_at))) }
                                }
                            }
                        }
                    }
                }
            }

            // Signals & updates panel
            @if !signal_update_events.is_empty() {
                div.card {
                    @if signal_update_overflow {
                        h3 { "Signals & Updates (showing " (SIGNAL_UPDATE_PANEL_LIMIT) " of " (signal_update_label_total) "+)" }
                    } @else {
                        h3 { "Signals & Updates" }
                    }
                    table {
                        thead {
                            tr {
                                th { "Type" }
                                th { "Name / ID" }
                                th { "Timestamp" }
                            }
                        }
                        tbody {
                            @for event in signal_update_events {
                                @let label =
                                    event_human_label(&event.event_type, &event.event_data, &execution.state);
                                @let name_or_id = event_data_field(&event.event_data, "signal_name")
                                    .or_else(|| event_data_field(&event.event_data, "update_id"))
                                    .unwrap_or("—");
                                tr {
                                    td { (label) }
                                    td { code { (name_or_id) } }
                                    td { (format_timestamp(Some(event.timestamp))) }
                                }
                            }
                        }
                    }
                }
            }

            // Durable workflow logs panel (issue #790, AC5)
            @if logs.admin {
                (render_workflow_logs_panel(&exec_id_str, logs, event_page))
            }

            // Event timeline
            div.card {
                h3 { "Event history (" (total_events) " events)" }
                @if total_events == 0 {
                    div.empty { "No events recorded yet." }
                } @else {
                    // Jump controls for large histories
                    @if total_events > DETAIL_EVENT_PAGE_SIZE {
                        div.pagination style="margin-bottom:12px" {
                            @if has_prev_page {
                                a href=(workflow_detail_href(&exec_id_str, event_page - 1, selected_log_level)) {
                                    (PreEscaped("&larr;")) " Previous"
                                }
                            } @else {
                                span.disabled { (PreEscaped("&larr;")) " Previous" }
                            }
                            span { " Events " (page_start + 1) "–" (page_end) " of " (total_events) " " }
                            @if has_next_page {
                                a href=(workflow_detail_href(&exec_id_str, event_page + 1, selected_log_level)) {
                                    "Next " (PreEscaped("&rarr;"))
                                }
                            } @else {
                                span.disabled { "Next " (PreEscaped("&rarr;")) }
                            }
                            a href=(workflow_detail_href(&exec_id_str, last_page, selected_log_level)) { "Jump to latest" }
                        }
                    }
                    table {
                        thead {
                            tr {
                                th { "#" }
                                th { "Type" }
                                th { "Timestamp" }
                                th { "Data" }
                            }
                        }
                        tbody {
                            @for event in page_events {
                                @let label =
                                    event_human_label(&event.event_type, &event.event_data, &execution.state);
                                @let ts = format_timestamp(Some(event.timestamp));
                                tr {
                                    td { (event.event_id + 1) }
                                    td title=(event.event_type) {
                                        span.event-label {
                                            (label)
                                            code { "(" (event.event_type) ")" }
                                        }
                                    }
                                    td { (ts) }
                                    td {
                                        details {
                                            summary { "view payload" }
                                            pre { (pretty_json(&event.event_data)) }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    // Bottom pagination with jump-to-event control
                    @if total_events > DETAIL_EVENT_PAGE_SIZE {
                        div.pagination style="margin-top:12px" {
                            @if has_prev_page {
                                a href=(workflow_detail_href(&exec_id_str, event_page - 1, selected_log_level)) {
                                    (PreEscaped("&larr;")) " Previous"
                                }
                            } @else {
                                span.disabled { (PreEscaped("&larr;")) " Previous" }
                            }
                            span { "Page " (event_page + 1) }
                            @if has_next_page {
                                a href=(workflow_detail_href(&exec_id_str, event_page + 1, selected_log_level)) {
                                    "Next " (PreEscaped("&rarr;"))
                                }
                            } @else {
                                span.disabled { "Next " (PreEscaped("&rarr;")) }
                            }
                            a href=(workflow_detail_href(&exec_id_str, last_page, selected_log_level)) { "Jump to latest" }
                            // `action=(exec_id_str)`, not the default omitted
                            // action (issue #1687). A GET
                            // form with no `action` submits to the document's
                            // base url with its query replaced. On this page's
                            // `<base href="..">` fallback (see `layout`'s doc
                            // comment) that base url is `/workflows/`, not
                            // `/workflows/{id}`. It drops the execution id the
                            // same way a bare `workflow_detail_href` link would.
                            form method="get" action=(exec_id_str) style="display:inline-flex;gap:6px;align-items:center;margin-left:8px" {
                                label style="font-size:12px;color:#94a3b8;display:inline-flex;align-items:center;gap:6px" {
                                    "Jump to event:"
                                    input type="number" name="jump_event" min="1" max=(total_events) placeholder="N"
                                        style="width:70px;background:#1e293b;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:4px 6px;font-size:12px";
                                }
                                button type="submit" style="background:#2563eb;color:#fff;border:0;border-radius:4px;padding:4px 10px;font-size:12px;cursor:pointer" { "Go" }
                            }
                        }
                    }
                }
            }
        }
    };

    // See `layout`'s own doc comment for why this is a real `<base>`
    // element and not just a string prefix (issue #1687 review).
    let html_base = rendered_at_action_url.then(|| action_echo.action_base.unwrap_or(".."));
    // A run that ended has no more events. A page from a rejected action
    // holds typed values that a swap must not remove. `last_event_id` is
    // `None` for a page that is not live.
    let live = last_event_id
        .filter(|_| !rendered_at_action_url && !is_terminal_workflow_state(&execution.state))
        .map(|last_event_id| LiveView {
            script_src: "../assets/live.js",
            stream: format!("../../executions/{exec_id_str}/events/stream"),
            self_url: Some(workflow_detail_href(
                &exec_id_str,
                event_page,
                selected_log_level,
            )),
            last_event_id: Some(last_event_id),
            gap_ms: 3000,
            poll_ms: 10_000,
        });
    layout_live(&title, &body, "../", html_base, live.as_ref())
}

/// Per-row checkpoint rendering decision for the pending-activities table, after
/// applying both the per-activity cap and the cumulative per-page budget (#503
/// review). Carries the observed byte size for the marker text.
#[derive(Clone, Copy)]
enum CheckpointCellState {
    /// No heartbeat checkpoint has been flushed.
    Absent,
    /// Render the checkpoint JSON (within its cap and the page budget).
    Show,
    /// Withheld because this payload's own size exceeded its activity cap.
    Truncated(u64),
    /// Withheld because the cumulative per-page checkpoint budget was exhausted.
    OmittedForBudget(u64),
}

/// Build the per-row checkpoint decisions for the pending-activities table.
/// This mirrors the stack API (#503 review). Each checkpoint is judged against
/// its activity's effective cap: the per-activity `max_result_bytes`, raised
/// against the global ceiling. Then a cumulative per-page budget (the global
/// cap) bounds the total rendered bytes, so a large fan-out cannot generate a
/// huge HTML page.
/// The first payload-bearing checkpoint is always shown. The byte size is
/// measured once here via the shared non-allocating counter; the renderer reads
/// the resulting state without re-serializing.
fn plan_checkpoint_cells(blocked_on: &BlockedOnData) -> Vec<CheckpointCellState> {
    let per_item: Vec<(bool, Option<u64>)> = blocked_on
        .activities
        .iter()
        .map(|item| {
            let cap = item
                .activity_name
                .as_deref()
                .and_then(|n| blocked_on.heartbeat_caps.get(n).copied())
                .unwrap_or(blocked_on.heartbeat_details_cap);
            crate::api::heartbeat_details_truncation(item.heartbeat_details.as_ref(), cap)
        })
        .collect();
    // Only present, not-individually-truncated checkpoints participate in the
    // cumulative budget.
    let sizes: Vec<Option<u64>> = per_item
        .iter()
        .map(|(truncated, bytes)| match bytes {
            Some(b) if !truncated => Some(*b),
            _ => None,
        })
        .collect();
    let omit = crate::api::checkpoint_budget_decisions(&sizes, blocked_on.heartbeat_details_cap);
    per_item
        .iter()
        .zip(omit)
        .map(
            |((truncated, bytes), omit_budget)| match (bytes, truncated, omit_budget) {
                (None, _, _) => CheckpointCellState::Absent,
                (Some(b), true, _) => CheckpointCellState::Truncated(*b),
                (Some(b), false, true) => CheckpointCellState::OmittedForBudget(*b),
                (Some(_), false, false) => CheckpointCellState::Show,
            },
        )
        .collect()
}

/// Render the latest heartbeat checkpoint payload for a pending activity as a
/// collapsible JSON cell, from the precomputed [`CheckpointCellState`] (#503).
/// Shows `"—"` when absent, a truncation marker when over the activity cap, and
/// an omission marker when withheld by the per-page budget.
fn render_heartbeat_checkpoint_cell(item: &TaskQueueItem, state: CheckpointCellState) -> Markup {
    html! {
        @match state {
            CheckpointCellState::Absent => "—",
            CheckpointCellState::Show => {
                @if let Some(value) = item.heartbeat_details.as_ref() {
                    details {
                        summary { "checkpoint" }
                        pre { (pretty_json(value)) }
                    }
                } @else {
                    "—"
                }
            }
            CheckpointCellState::Truncated(bytes) => {
                span title="heartbeat payload exceeds the response size cap" {
                    "truncated (" (bytes) " bytes)"
                }
            }
            CheckpointCellState::OmittedForBudget(bytes) => {
                span title="omitted: per-page checkpoint budget exceeded" {
                    "omitted (" (bytes) " bytes)"
                }
            }
        }
    }
}

/// Build a workflow-detail URL that preserves BOTH view dimensions.
///
/// The detail page has two independent filters: the event-history page and
/// the log-level filter (issue #790). A bare `?log_level=` / `?event_page=`
/// link silently resets the other one. Every link that changes one dimension
/// goes through here so it carries the other.
///
/// `jump_event` is deliberately NOT preserved. It is a one-shot "take me to
/// event N" action that `event_page` already resolves to a concrete page.
/// Carrying it would re-trigger the jump on every subsequent click.
///
/// Prefixed with `exec_id_str`, not a bare `?query` (issue #1687). A
/// relative reference with an empty path inherits the browser's
/// *entire* current base path, not just its directory. See
/// `layout`'s doc comment for this page's `<base href="..">` fallback, on
/// a direct-rendered rejected action. A bare `?event_page=1` there would
/// resolve to `/workflows/?event_page=1`, dropping the execution id
/// entirely. A path-relative reference merges against only the base's
/// directory component instead, which `<base href="..">` already
/// restores to the correct one. Prefixing here fixes it under both the
/// base-tag case and the ordinary `GET` page load.
pub(super) fn workflow_detail_href(
    exec_id_str: &str,
    event_page: i64,
    log_level: Option<&str>,
) -> String {
    let mut url = format!("{exec_id_str}?event_page={event_page}");
    if let Some(level) = log_level {
        url.push_str("&log_level=");
        url.push_str(level);
    }
    url
}

/// Inputs for the durable workflow-logs panel (issue #790, AC5).
///
/// Bundled rather than passed as three more positional parameters:
/// `render_workflow_detail` already takes eleven.
#[derive(Debug, Default)]
pub struct WorkflowLogsPanelData<'a> {
    /// The page of log lines, in emission order (`seq`).
    pub lines: &'a [autumn_harvest::models::HarvestWorkflowLog],
    /// The active `?log_level=` filter; `None` means "all levels".
    pub level_filter: Option<autumn_harvest::WorkflowLogLevel>,
    /// Whether the viewing principal has harvest-admin access. The panel is
    /// rendered only when `true`, mirroring the API route's `require_admin`.
    pub admin: bool,
    /// Whether this execution hit its per-execution log cap.
    ///
    /// The caller resolves it with a direct probe for the marker row, NOT by
    /// scanning `lines`. The marker sits at `seq = i64::MAX`, so it sorts last.
    /// The panel only loads the FIRST `WORKFLOW_LOG_PANEL_LIMIT` rows. With
    /// the default cap (1,000) a truncated run's marker can never appear in a
    /// 200-row page. A scan-based check would render `false` for exactly the
    /// runs that dropped the most. That silent loss is the one failure mode
    /// the marker exists to prevent.
    pub truncated: bool,
    /// Whether the log read itself failed (as opposed to returning no rows).
    ///
    /// Without this the empty state tells the operator "the sink is disabled"
    /// during an incident where the read errored. An example is a node that
    /// has not yet run the migration. Every detail page would then claim every
    /// run logged nothing.
    pub read_failed: bool,
}

/// Renders the durable per-execution author-log panel (issue #790, AC5).
///
/// Sourced from the SAME `harvest_workflow_logs` rows `GET /workflows/{id}/logs`
/// serves, in the same emission order (`seq`). So the UI and the API can never
/// disagree about what a run logged. Level filtering is a plain link-based
/// filter (`?log_level=`) — no JS, matching the Workers/DLQ page precedent.
///
/// The panel is rendered only for a harvest-admin principal (the caller gates
/// it), mirroring the API route's `require_admin`.
///
/// Logs are observational only (AC7). A run that never logged, or a deployment
/// with the durable sink disabled, shows the empty state rather than an error.
/// There is nothing wrong with either.
fn render_workflow_logs_panel(
    exec_id_str: &str,
    logs: &WorkflowLogsPanelData<'_>,
    event_page: i64,
) -> Markup {
    use autumn_harvest::WorkflowLogLevel;

    let WorkflowLogsPanelData {
        lines,
        level_filter,
        admin: _,
        truncated,
        read_failed,
    } = *logs;

    let capped = i64::try_from(lines.len()).unwrap_or(i64::MAX) >= WORKFLOW_LOG_PANEL_LIMIT;
    let selected = level_filter.map(WorkflowLogLevel::as_str);

    html! {
        div.card {
            h3 { "Logs" }
            div.log-filters style="margin-bottom:12px" {
                @let all_class = if selected.is_none() { "active" } else { "" };
                a class=(all_class) href=(workflow_detail_href(exec_id_str, event_page, None)) { "All" }
                @for level in [WorkflowLogLevel::Info, WorkflowLogLevel::Warn, WorkflowLogLevel::Error] {
                    @let wire = level.as_str();
                    @let class = if selected == Some(wire) { "active" } else { "" };
                    " "
                    a class=(class) href=(workflow_detail_href(exec_id_str, event_page, Some(wire))) { (wire) }
                }
            }
            @if truncated {
                div.empty {
                    "This execution reached its per-execution log cap; later lines were dropped."
                }
            }
            @if read_failed {
                div.empty {
                    "Could not read this execution's durable log lines. This is a read "
                    "failure, not an empty log \u{2014} see the server logs. If this node has "
                    "not yet run the "
                    code { "20260719000000_harvest_workflow_logs" }
                    " migration, apply it."
                }
            } @else if lines.is_empty() {
                div.empty {
                    @if selected.is_some() {
                        "No log lines at this level."
                    } @else {
                        "No durable log lines recorded. "
                        "Author lines are persisted only when the opt-in sink is enabled "
                        "(HarvestPlugin/HarvestBuilder::workflow_log_persistence)."
                    }
                }
            } @else {
                table {
                    thead {
                        tr {
                            th { "Level" }
                            th { "Time" }
                            th { "Message" }
                        }
                    }
                    tbody {
                        @for line in lines {
                            tr {
                                td { code { (&line.level) } }
                                td { (format_timestamp(Some(line.occurred_at))) }
                                td { (&line.message) }
                            }
                        }
                    }
                }
                @if capped {
                    div.empty style="margin-top:8px" {
                        "Showing the first " (WORKFLOW_LOG_PANEL_LIMIT) " lines. "
                        "Page the rest via "
                        code {
                            "GET /api/harvest/workflows/" (exec_id_str) "/logs"
                            @if let Some(wire) = selected { "?level=" (wire) }
                        }
                        "."
                    }
                }
            }
        }
    }
}

/// Render the "Pending activities" table, including each activity's latest
/// heartbeat checkpoint judged against its effective (per-activity) cap and the
/// cumulative per-page checkpoint budget (#503).
fn render_pending_activities_table(blocked_on: &BlockedOnData) -> Markup {
    let cell_states = plan_checkpoint_cells(blocked_on);
    html! {
        table {
            thead {
                tr {
                    th { "Activity" }
                    th { "State" }
                    th { "Attempt" }
                    th { "Scheduled" }
                    th { "Last heartbeat" }
                    th { "Checkpoint" }
                }
            }
            tbody {
                @for (item, state) in blocked_on.activities.iter().zip(cell_states) {
                    tr {
                        td { (item.activity_name.as_deref().unwrap_or("—")) }
                        td { code { (&item.state) } }
                        td { (item.attempt) }
                        td { (format_timestamp(Some(item.scheduled_at))) }
                        td { (format_timestamp(item.last_heartbeat_at)) }
                        td { (render_heartbeat_checkpoint_cell(item, state)) }
                    }
                }
            }
        }
    }
}

/// Renders the replay-derived open-awaitables section of the blocked-on panel
/// (issue #615). This surfaces the categories the side-table panels below
/// cannot see: awaited-but-unsent signals, pending child workflows, and
/// `await_condition` parks. Sourced from the SAME report the
/// `GET /workflows/{id}/awaitables` endpoint serves.
fn render_awaitables_table(report: &crate::api::WorkflowAwaitablesResponse) -> Markup {
    html! {
        h3 style="margin-top:8px" { "Waiting on (replay-derived)" }
        @if report.wait_set == "history_only" {
            div.empty {
                "Best-effort view from the event log"
                @if let Some(reason) = report.wait_set_reason.as_deref() {
                    " (" code { (reason) } ")"
                }
                "."
            }
        }
        table {
            thead {
                tr {
                    th { "Kind" }
                    th { "Name" }
                    th { "ID" }
                    th { "Since" }
                    th { "Deadline" }
                }
            }
            tbody {
                @for item in &report.awaitables {
                    tr {
                        td {
                            code { (item.kind.as_str()) }
                            @if item.local { " (local)" }
                            @if item.external { " (external)" }
                        }
                        td { (item.name.as_deref().unwrap_or("—")) }
                        td {
                            @if let Some(id) = item.id.as_deref() {
                                code { (id) }
                            } @else {
                                "—"
                            }
                        }
                        td { (format_timestamp(item.since)) }
                        td { (format_timestamp(item.deadline)) }
                    }
                }
            }
        }
        @if report.truncated {
            div.empty {
                "Truncated to the first " (report.category_cap)
                " per category ("
                @for (i, kind) in report.truncated_kinds.iter().enumerate() {
                    @if i > 0 { ", " }
                    code { (kind.as_str()) }
                }
                ")."
            }
        }
    }
}

fn render_blocked_on_panel(blocked_on: &BlockedOnData) -> Markup {
    let has_awaitables = blocked_on
        .awaitables
        .as_ref()
        .is_some_and(|r| !r.awaitables.is_empty());
    let has_anything = !blocked_on.activities.is_empty()
        || !blocked_on.external_tasks.is_empty()
        || !blocked_on.timers.is_empty()
        || !blocked_on.signals.is_empty()
        || has_awaitables;

    html! {
        div.card {
            h3 { "Blocked on" }
            @if !has_anything {
                div.empty { "No pending work items." }
            } @else {
                @if let Some(report) = blocked_on.awaitables.as_ref() {
                    @if !report.awaitables.is_empty() {
                        (render_awaitables_table(report))
                    }
                }
                @if !blocked_on.activities.is_empty() {
                    h3 style="margin-top:8px" { "Pending activities" }
                    (render_pending_activities_table(blocked_on))
                }
                @if !blocked_on.external_tasks.is_empty() {
                    h3 style="margin-top:8px" { "Pending external activities" }
                    table {
                        thead {
                            tr {
                                th { "Activity" }
                                th { "Deadline" }
                                th { "Scheduled" }
                            }
                        }
                        tbody {
                            @for task in &blocked_on.external_tasks {
                                tr {
                                    td { (&task.name) }
                                    td { (format_timestamp(Some(task.schedule_to_close_at))) }
                                    td { (format_timestamp(Some(task.created_at))) }
                                }
                            }
                        }
                    }
                }
                @if !blocked_on.timers.is_empty() {
                    h3 style="margin-top:8px" { "Pending timers" }
                    table {
                        thead {
                            tr {
                                th { "Timer ID" }
                                th { "Fires at" }
                            }
                        }
                        tbody {
                            @for timer in &blocked_on.timers {
                                tr {
                                    td { code { (&timer.timer_id) } }
                                    td { (format_timestamp(Some(timer.fires_at))) }
                                }
                            }
                        }
                    }
                }
                @if !blocked_on.signals.is_empty() {
                    h3 style="margin-top:8px" { "Pending signals" }
                    table {
                        thead {
                            tr {
                                th { "Signal name" }
                                th { "Received at" }
                            }
                        }
                        tbody {
                            @for sig in &blocked_on.signals {
                                tr {
                                    td { (&sig.signal_name) }
                                    td { (format_timestamp(Some(sig.received_at))) }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// The operator forms that a backend serves on the run page.
///
/// A backend renders a form only when it serves the route of that form.
#[derive(Debug, Clone, Copy)]
#[expect(clippy::struct_excessive_bools, reason = "one flag per form")]
pub struct OperatorForms {
    /// The signal form.
    pub signal: bool,
    /// The agent answer form. Only an admin sees it.
    pub answers: bool,
    /// The reset form.
    pub reset: bool,
    /// The update form.
    pub update: bool,
}

impl OperatorForms {
    /// Every form, as the Postgres page serves them.
    pub(super) const ALL: Self = Self {
        signal: true,
        answers: true,
        reset: true,
        update: true,
    };
}

/// The operator actions of one run: the action forms, the timeline link
/// and the history export link.
///
/// `state` is the state of the run. `admin` says whether the caller is an
/// admin. `action_echo` holds the values of a refused form post.
// The forms stay in one template, so the markup reads in page order.
#[allow(clippy::too_many_lines)]
pub fn render_operator_actions(
    exec_id_str: &str,
    state: &str,
    admin: bool,
    action_echo: &WorkflowActionEcho,
    forms: OperatorForms,
) -> Markup {
    html! {
        // Use the exec_id in action URLs so they resolve whether the router
        // is mounted at "/" or at a subpath like "/api/harvest/ui".
        div."operator-actions" {
            form method="post" action={ (exec_id_str) "/cancel" }
                  onsubmit="return confirm('Cancel this workflow execution?')" {
                button.danger type="submit" { "Cancel" }
            }
            @let terminal = is_terminal_workflow_state(state);
            @if state == "PAUSED" {
                // Paused executions show a Resume action (issue #383).
                form method="post" action={ (exec_id_str) "/resume" } {
                    button type="submit" { "Resume" }
                }
            } @else {
                // Pause is disabled once the workflow is terminal.
                form method="post" action={ (exec_id_str) "/pause" }
                      onsubmit="return confirm('Pause this workflow execution?')" {
                    button type="submit" disabled[terminal]
                        title=[terminal.then_some("Workflow is terminal")] { "Pause" }
                }
            }
            // Forceful sibling of Cancel — seals the run TERMINATED (issue #788).
            // Disabled once the workflow is terminal, exactly like Pause.
            form method="post" action={ (exec_id_str) "/terminate" }
                  onsubmit="return confirm('Force-terminate this workflow execution? This seals it as TERMINATED.')" {
                button.danger type="submit" disabled[terminal]
                    title=[terminal.then_some("Workflow is terminal")] { "Terminate" }
            }
            @if forms.signal {
                details style="display:inline-block" open[action_echo.signal_error.is_some()] {
                    summary style="cursor:pointer;color:#93c5fd;font-size:12px;display:inline-block;padding:6px 12px;border:1px solid #2563eb;border-radius:6px" { "Send signal" }
                    form method="post" action={ (exec_id_str) "/signal" } style="margin-top:8px;background:#1e293b;border:1px solid #334155;border-radius:6px;padding:12px;display:flex;flex-direction:column;gap:8px;min-width:280px" {
                        label style="font-size:12px;color:#94a3b8" {
                            "Signal name"
                            input type="text" name="signal_name" required placeholder="e.g. approve"
                                value=(action_echo.signal_name.as_deref().unwrap_or(""))
                                style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-size:12px";
                        }
                        label style="font-size:12px;color:#94a3b8" {
                            "Payload (JSON)"
                            textarea name="payload" placeholder="{}" rows="3" style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-family:ui-monospace,monospace;font-size:12px" {
                                (action_echo.signal_payload.as_deref().unwrap_or(""))
                            }
                        }
                        @if let Some(error) = action_echo.signal_error.as_deref() {
                            span.field-error role="alert" { (error) }
                        }
                        button type="submit" style="background:#2563eb;color:#fff;border:0;border-radius:6px;padding:6px 12px;font-size:12px;cursor:pointer;align-self:flex-start" { "Send" }
                    }
                }
            }
            // Issue #2972: an agent wait takes its answer here, never on
            // the signal form. Only an admin sees the form, as the route
            // takes the admin gate. Each button posts to the route of its kind.
            @if admin && forms.answers {
                details style="display:inline-block" open[action_echo.answer_error.is_some()] {
                    summary style="cursor:pointer;color:#93c5fd;font-size:12px;display:inline-block;padding:6px 12px;border:1px solid #2563eb;border-radius:6px" { "Answer agent wait" }
                    form method="post" action={ (exec_id_str) "/agent-answers/approval" } style="margin-top:8px;background:#1e293b;border:1px solid #334155;border-radius:6px;padding:12px;display:flex;flex-direction:column;gap:8px;min-width:280px" {
                        label style="font-size:12px;color:#94a3b8" {
                            "Wait signal name"
                            input type="text" name="signal_name" required placeholder="e.g. tool_approval:0:0:c1"
                                value=(action_echo.answer_signal_name.as_deref().unwrap_or(""))
                                style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-size:12px";
                        }
                        label style="font-size:12px;color:#94a3b8" {
                            "Answer (JSON)"
                            textarea name="payload" required placeholder="{\"verdict\":\"approve\"}" rows="3" style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-family:ui-monospace,monospace;font-size:12px" {
                                (action_echo.answer_payload.as_deref().unwrap_or(""))
                            }
                        }
                        label style="font-size:12px;color:#94a3b8" {
                            "Idempotency key (optional)"
                            input type="text" name="idempotency_key"
                                value=(action_echo.answer_key.as_deref().unwrap_or(""))
                                style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-size:12px";
                        }
                        @if let Some(error) = action_echo.answer_error.as_deref() {
                            span.field-error role="alert" { (error) }
                        }
                        div style="display:flex;gap:8px" {
                            button type="submit" style="background:#2563eb;color:#fff;border:0;border-radius:6px;padding:6px 12px;font-size:12px;cursor:pointer" { "Answer approval" }
                            button type="submit" formaction={ (exec_id_str) "/agent-answers/authorization" } style="background:#2563eb;color:#fff;border:0;border-radius:6px;padding:6px 12px;font-size:12px;cursor:pointer" { "Answer authorization" }
                            // Issue #3005: a demotion clear uses the name `tool_demotion:clear`.
                            button type="submit" formaction={ (exec_id_str) "/agent-answers/demotion" } style="background:#2563eb;color:#fff;border:0;border-radius:6px;padding:6px 12px;font-size:12px;cursor:pointer" { "Clear demotion" }
                            // Issue #3029: a reconcile answer uses a `tool_reconcile:` name.
                            button type="submit" formaction={ (exec_id_str) "/agent-answers/reconcile" } style="background:#2563eb;color:#fff;border:0;border-radius:6px;padding:6px 12px;font-size:12px;cursor:pointer" { "Answer reconcile" }
                            // Issue #3045: a live undo uses a `tool_undo:` name.
                            button type="submit" formaction={ (exec_id_str) "/agent-answers/undo" } style="background:#2563eb;color:#fff;border:0;border-radius:6px;padding:6px 12px;font-size:12px;cursor:pointer" { "Undo call" }
                        }
                    }
                }
            }
            @if forms.reset {
                details style="display:inline-block" open[action_echo.reset_error.is_some()] {
                    summary style="cursor:pointer;color:#93c5fd;font-size:12px;display:inline-block;padding:6px 12px;border:1px solid #2563eb;border-radius:6px" { "Reset to event N" }
                    form method="post" action={ (exec_id_str) "/reset" } style="margin-top:8px;background:#1e293b;border:1px solid #334155;border-radius:6px;padding:12px;display:flex;flex-direction:column;gap:8px;min-width:280px" {
                        label style="font-size:12px;color:#94a3b8" {
                            "Event # (1-based, as shown in timeline)"
                            // `type="text"` with `inputmode`/`pattern`, not
                            // `type="number"` (issue #1687). A
                            // browser's number-input value-sanitization
                            // algorithm blanks a non-numeric value from the
                            // visible control. This happens even though the raw
                            // HTML attribute still carries it. On the exact
                            // rejected-input case this field exists to
                            // redisplay, `type="number"` would show an empty
                            // box. The DOM attribute, and this file's own
                            // tests, would say otherwise. `inputmode="numeric"`
                            // still gives mobile browsers a numeric keypad.
                            // `pattern` is a hint; the server-side parser
                            // remains the authority, not a replacement for it.
                            input type="text" inputmode="numeric" pattern="[0-9]*" name="reset_to_event_id" required placeholder="1"
                                value=(action_echo.reset_event.as_deref().unwrap_or(""))
                                style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-size:12px";
                        }
                        label style="font-size:12px;color:#94a3b8" {
                            "Reason"
                            input type="text" name="reason" placeholder="rollback"
                                value=(action_echo.reset_reason.as_deref().unwrap_or(""))
                                style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-size:12px";
                        }
                        @if let Some(error) = action_echo.reset_error.as_deref() {
                            span.field-error role="alert" { (error) }
                        }
                        button type="submit" style="background:#92400e;color:#fff;border:0;border-radius:6px;padding:6px 12px;font-size:12px;cursor:pointer;align-self:flex-start" onclick="return confirm('Reset this workflow execution? This is destructive.')" { "Reset" }
                    }
                }
            }
            @if forms.update {
                details style="display:inline-block" open[action_echo.update_error.is_some()] {
                    summary style="cursor:pointer;color:#93c5fd;font-size:12px;display:inline-block;padding:6px 12px;border:1px solid #2563eb;border-radius:6px" { "Trigger update" }
                    form method="post" action={ (exec_id_str) "/trigger-update" } style="margin-top:8px;background:#1e293b;border:1px solid #334155;border-radius:6px;padding:12px;display:flex;flex-direction:column;gap:8px;min-width:280px" {
                        label style="font-size:12px;color:#94a3b8" {
                            "Update name"
                            input type="text" name="update_name" required placeholder="e.g. set_priority"
                                value=(action_echo.update_name.as_deref().unwrap_or(""))
                                style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-size:12px";
                        }
                        label style="font-size:12px;color:#94a3b8" {
                            "Payload (JSON)"
                            textarea name="payload" placeholder="{}" rows="3" style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-family:ui-monospace,monospace;font-size:12px" {
                                (action_echo.update_payload.as_deref().unwrap_or(""))
                            }
                        }
                        @if let Some(error) = action_echo.update_error.as_deref() {
                            span.field-error role="alert" { (error) }
                        }
                        button type="submit" style="background:#2563eb;color:#fff;border:0;border-radius:6px;padding:6px 12px;font-size:12px;cursor:pointer;align-self:flex-start" { "Submit" }
                    }
                }
            }
            // issue #960: link to the standalone execution timeline (Gantt) —
            // reads as a "Timeline" tab of the execution detail view. The
            // #slowest fragment scroll-focuses the slowest span on load.
            a.btn href={ (exec_id_str) "/timeline#slowest" } {
                "Timeline"
            }
            a.btn href={ "../../workflows/" (exec_id_str) "/history/export" } {
                "Export history"
            }
        }
    }
}
