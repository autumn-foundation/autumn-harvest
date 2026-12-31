//! Rendering of the DAG pages and the DAG run graph.

use super::common::format_timestamp;
use super::common::url_encode;
use super::dag::DagScheduleState;
use super::dag::DagUiSummary;
use super::style::STYLE;
use crate::api::DagRetryFailure;
use crate::api::DagRetryResponse;
use crate::dag_graph::DagNodeStatus;
use crate::dag_graph::DagRunNode;
use autumn_harvest::Schedule;
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::scheduler::RegisteredDag;
use autumn_harvest::types::ShardId;
use jiff::Timestamp;
use maud::Markup;
use maud::PreEscaped;
use maud::html;

pub(super) fn render_dag_list(dags: &[DagUiSummary], shard_errors: &[(ShardId, String)]) -> Markup {
    let body = html! {
        h2 { "DAGs" }
        @for (shard_id, error) in shard_errors {
            div.shard-error {
                strong { "Shard " (shard_id.as_i32()) " unavailable: " }
                (error)
            }
        }
        table {
            thead {
                tr {
                    th { "Name" }
                    th { "Schedule" }
                    th { "Paused" }
                    th { "Next Run" }
                    th { "Max Active" }
                    th { "Catchup" }
                    th { "Task Count" }
                }
            }
            tbody {
                @for dag in dags {
                    tr {
                        td { a href={ "dags/" (&dag.name) } { (&dag.name) } }
                        td { (dag.schedule_expr.clone().unwrap_or_else(|| "—".to_string())) }
                        td { (if dag.is_paused { "Yes" } else { "No" }) }
                        td { (format_timestamp(dag.next_run_at)) }
                        td { (dag.max_active_runs) }
                        td { (if dag.catchup { "Yes" } else { "No" }) }
                        td { (dag.task_count) }
                    }
                }
            }
        }
    };
    layout_dag_detail("DAGs · Vantage", &body, "", None)
}

pub(super) fn dag_summary_from_registered(name: &str, dag: &RegisteredDag) -> DagUiSummary {
    DagUiSummary {
        name: name.to_string(),
        schedule_expr: dag.schedule.as_ref().map(schedule_expr_for_ui_summary),
        task_count: dag.task_count(),
        is_paused: false,
        next_run_at: None,
        max_active_runs: i32::try_from(dag.max_active_runs).unwrap_or(i32::MAX),
        catchup: dag.catchup,
    }
}

pub(super) fn merge_dag_schedule_row(entry: &mut DagUiSummary, row: &HarvestSchedule) {
    if entry.schedule_expr.is_none() {
        entry.schedule_expr.clone_from(&row.schedule_expr);
    }
    entry.is_paused = row.is_paused;
    entry.next_run_at = row.next_run_at;
    entry.max_active_runs = row.max_active_runs;
    entry.catchup = row.catchup;
}

pub(super) fn schedule_expr_for_ui_summary(schedule: &Schedule) -> String {
    match schedule {
        Schedule::Cron(expr) => expr.clone(),
        Schedule::Interval(duration) => {
            if duration.subsec_nanos() == 0 {
                format!("@every {}s", duration.as_secs())
            } else {
                format!(
                    "@every {}.{:09}s",
                    duration.as_secs(),
                    duration.subsec_nanos()
                )
            }
        }
        Schedule::Manual => "@manual".to_string(),
        Schedule::CronInTimezone { expr, tz } => format!("{expr} [{tz}]"),
    }
}

// ── Issue #957 — DAG run graph rendering ─────────────────────────────────────
//
// Node statuses are NOT re-derived here. They come straight from
// `dag_graph::build_run_graph`, the same in-process call the #690 API handler
// makes. So the graph can never disagree with the API or the #366 retry
// resolver. The helpers below turn that `Vec<DagRunNode>` into an inline,
// server-rendered SVG laid out level-by-level, plus a click-through node detail
// panel and a retry action.

/// Node graph state for the DAG detail page, resolved by `dag_detail_ui`.
/// `Copy` (all fields are shared references) so it can be passed by value into
/// `render_dag_detail` without tripping `needless_pass_by_value`.
#[derive(Clone, Copy)]
pub(super) enum DagGraphView<'a> {
    /// A unified DAG with a selected run: annotated node graph.
    Run {
        nodes: &'a [DagRunNode],
        run_state: &'a str,
    },
    /// A classic (non-unified) DAG: #690 rejects these with `400`, so there is
    /// no unified topology to render.
    Classic,
    /// A unified DAG with no run selected.
    NoRun,
}

/// Node counts at or above this threshold render inside a scrollable container
/// with an explicit note rather than being disabled (issue #957 AC).
const DAG_GRAPH_LARGE_THRESHOLD: usize = 200;

/// SVG geometry constants (px).
const DAG_NODE_W: f64 = 160.0;

const DAG_NODE_H: f64 = 40.0;

const DAG_COL_W: f64 = 210.0;

const DAG_ROW_H: f64 = 64.0;

const DAG_PAD: f64 = 20.0;

/// Fill colour keyed to node status. Distinct per status (colour is a secondary
/// cue only; `dag_node_status_icon` carries the accessible, colour-independent
/// distinction).
pub(super) const fn dag_node_status_fill(status: DagNodeStatus) -> &'static str {
    match status {
        DagNodeStatus::Succeeded => "#166534",
        DagNodeStatus::Failed => "#991b1b",
        DagNodeStatus::TimedOut => "#b45309",
        DagNodeStatus::Cancelled => "#6b7280",
        DagNodeStatus::Running => "#1d4ed8",
        DagNodeStatus::Pending => "#334155",
        DagNodeStatus::Skipped => "#475569",
        DagNodeStatus::Waiting => "#7c3aed",
    }
}

/// A distinct glyph per status so the graph is legible without colour (a11y).
pub(super) const fn dag_node_status_icon(status: DagNodeStatus) -> &'static str {
    match status {
        DagNodeStatus::Succeeded => "✓",
        DagNodeStatus::Failed => "✗",
        DagNodeStatus::TimedOut => "⏱",
        DagNodeStatus::Cancelled => "⊘",
        DagNodeStatus::Running => "●",
        DagNodeStatus::Pending => "○",
        DagNodeStatus::Skipped => "↳",
        DagNodeStatus::Waiting => "⧗",
    }
}

/// Human-readable label per status (matches the #690 bounded enum).
pub(super) const fn dag_node_status_label(status: DagNodeStatus) -> &'static str {
    match status {
        DagNodeStatus::Succeeded => "Succeeded",
        DagNodeStatus::Failed => "Failed",
        DagNodeStatus::TimedOut => "Timed out",
        DagNodeStatus::Cancelled => "Cancelled",
        DagNodeStatus::Running => "Running",
        DagNodeStatus::Pending => "Pending",
        DagNodeStatus::Skipped => "Skipped",
        DagNodeStatus::Waiting => "Waiting",
    }
}

/// Whether a "Retry from this node" action should be offered. The run must be
/// terminally retryable (matching #366's accepted source states). The node
/// must be an attempted-but-not-succeeded node, so the #366 resolver will not
/// reject it as never-attempted / already-succeeded.
pub(super) fn node_retry_offered(run_state: &str, status: DagNodeStatus) -> bool {
    matches!(run_state, "FAILED" | "CANCELLED" | "TIMED_OUT")
        && matches!(
            status,
            DagNodeStatus::Failed | DagNodeStatus::TimedOut | DagNodeStatus::Cancelled
        )
}

/// Computed SVG geometry for a run graph: one `(x, y)` per node index, plus the
/// overall canvas size. Deterministic (pure function of the level structure).
#[derive(Debug, Clone, PartialEq)]
pub(super) struct GraphLayout {
    pub(super) pos: Vec<(f64, f64)>,
    pub(super) width: f64,
    pub(super) height: f64,
}

/// Lay nodes out level-by-level: each execution level is a column (x by level
/// index), each node within a level is a row (y by position). Matches the
/// executor's level semantics (#256/#366). Deterministic.
pub(super) fn build_graph_layout(levels: &[Vec<usize>], node_count: usize) -> GraphLayout {
    let mut pos = vec![(0.0_f64, 0.0_f64); node_count];
    let mut max_rows = 0usize;
    for (col, level) in levels.iter().enumerate() {
        for (row, &idx) in level.iter().enumerate() {
            if idx < node_count {
                #[allow(clippy::cast_precision_loss)]
                let x = (col as f64).mul_add(DAG_COL_W, DAG_PAD);
                #[allow(clippy::cast_precision_loss)]
                let y = (row as f64).mul_add(DAG_ROW_H, DAG_PAD);
                pos[idx] = (x, y);
            }
        }
        max_rows = max_rows.max(level.len());
    }
    #[allow(clippy::cast_precision_loss)]
    let width =
        DAG_PAD.mul_add(2.0, levels.len().max(1) as f64 * DAG_COL_W) - (DAG_COL_W - DAG_NODE_W);
    #[allow(clippy::cast_precision_loss)]
    let height =
        DAG_PAD.mul_add(2.0, max_rows.max(1) as f64 * DAG_ROW_H) - (DAG_ROW_H - DAG_NODE_H);
    GraphLayout { pos, width, height }
}

/// Format an SVG coordinate (whole px).
pub(super) fn dag_svg_coord(value: f64) -> String {
    format!("{value:.0}")
}

/// Render the run graph as an inline, server-computed SVG. `upstreams[i]` holds
/// the task-index upstreams of node `i` (used for edges); `selected` highlights
/// the clicked node. Wrapped in a scrollable container so a large DAG stays
/// navigable rather than being disabled. maud auto-escapes every text/attribute
/// interpolation (node names, tooltips), so untrusted node names cannot inject
/// markup.
pub(super) fn render_dag_run_graph_svg(
    nodes: &[DagRunNode],
    levels: &[Vec<usize>],
    upstreams: &[Vec<usize>],
    selected: Option<usize>,
    run_id: uuid::Uuid,
) -> Markup {
    let layout = build_graph_layout(levels, nodes.len());
    // Precompute edge endpoints so the maud macro stays declarative.
    let mut edges: Vec<(f64, f64, f64, f64)> = Vec::new();
    for (idx, ups) in upstreams.iter().enumerate() {
        let Some(&(nx, ny)) = layout.pos.get(idx) else {
            continue;
        };
        for &u in ups {
            if let Some(&(ux, uy)) = layout.pos.get(u) {
                edges.push((
                    ux + DAG_NODE_W,
                    uy + DAG_NODE_H / 2.0,
                    nx,
                    ny + DAG_NODE_H / 2.0,
                ));
            }
        }
    }
    html! {
        div class="dag-graph-scroll" {
            svg xmlns="http://www.w3.org/2000/svg"
                width=(dag_svg_coord(layout.width))
                height=(dag_svg_coord(layout.height))
                role="img"
                aria-label="DAG run graph" {
                @for (x1, y1, x2, y2) in &edges {
                    line x1=(dag_svg_coord(*x1)) y1=(dag_svg_coord(*y1))
                         x2=(dag_svg_coord(*x2)) y2=(dag_svg_coord(*y2))
                         class="dag-edge" {}
                }
                @for (idx, node) in nodes.iter().enumerate() {
                    @let (x, y) = layout.pos.get(idx).copied().unwrap_or((0.0, 0.0));
                    @let selected_class = if selected == Some(idx) { "dag-node selected" } else { "dag-node" };
                    a href=(format!("?run={run_id}&node={idx}")) aria-label=(format!("{} — {}", node.node_name, dag_node_status_label(node.status))) {
                        rect x=(dag_svg_coord(x)) y=(dag_svg_coord(y))
                             width=(dag_svg_coord(DAG_NODE_W)) height=(dag_svg_coord(DAG_NODE_H))
                             rx="6" fill=(dag_node_status_fill(node.status))
                             class=(selected_class) {}
                        text x=(dag_svg_coord(x + 8.0)) y=(dag_svg_coord(y + 25.0)) class="dag-node-label" {
                            (dag_node_status_icon(node.status)) " " (node.node_name)
                        }
                        title { (node.node_name) " — " (dag_node_status_label(node.status)) }
                    }
                }
            }
        }
    }
}

/// Render the shape of a DAG with no run: one box per node and one line per
/// edge. The stored DAG pages show it for a document. `names[i]` is the
/// name of node `i`, and `upstreams[i]` holds its upstream indices.
#[cfg(feature = "stored-dags")]
pub(super) fn render_dag_shape_svg(
    names: &[String],
    levels: &[Vec<usize>],
    upstreams: &[Vec<usize>],
) -> Markup {
    let layout = build_graph_layout(levels, names.len());
    let mut edges: Vec<(f64, f64, f64, f64)> = Vec::new();
    for (idx, ups) in upstreams.iter().enumerate() {
        let Some(&(nx, ny)) = layout.pos.get(idx) else {
            continue;
        };
        for &u in ups {
            if let Some(&(ux, uy)) = layout.pos.get(u) {
                edges.push((
                    ux + DAG_NODE_W,
                    uy + DAG_NODE_H / 2.0,
                    nx,
                    ny + DAG_NODE_H / 2.0,
                ));
            }
        }
    }
    html! {
        div class="dag-graph-scroll" {
            svg xmlns="http://www.w3.org/2000/svg"
                width=(dag_svg_coord(layout.width))
                height=(dag_svg_coord(layout.height))
                role="img"
                aria-label="DAG graph" {
                @for (x1, y1, x2, y2) in &edges {
                    line x1=(dag_svg_coord(*x1)) y1=(dag_svg_coord(*y1))
                         x2=(dag_svg_coord(*x2)) y2=(dag_svg_coord(*y2))
                         class="dag-edge" {}
                }
                @for (idx, name) in names.iter().enumerate() {
                    @let (x, y) = layout.pos.get(idx).copied().unwrap_or((0.0, 0.0));
                    g {
                        rect x=(dag_svg_coord(x)) y=(dag_svg_coord(y))
                             width=(dag_svg_coord(DAG_NODE_W)) height=(dag_svg_coord(DAG_NODE_H))
                             rx="6" fill="#1e293b" class="dag-node" {}
                        text x=(dag_svg_coord(x + 8.0)) y=(dag_svg_coord(y + 25.0)) class="dag-node-label" {
                            (name)
                        }
                        title { (name) }
                    }
                }
            }
        }
    }
}

/// A compact status legend for the graph (colour + icon + label per status).
fn dag_status_legend() -> Markup {
    const LEGEND: [DagNodeStatus; 8] = [
        DagNodeStatus::Succeeded,
        DagNodeStatus::Failed,
        DagNodeStatus::TimedOut,
        DagNodeStatus::Cancelled,
        DagNodeStatus::Running,
        DagNodeStatus::Pending,
        DagNodeStatus::Skipped,
        DagNodeStatus::Waiting,
    ];
    html! {
        div class="dag-legend" {
            @for status in LEGEND {
                span {
                    span class="swatch" style=(format!("background:{}", dag_node_status_fill(status))) {}
                    (dag_node_status_icon(status)) " " (dag_node_status_label(status))
                }
            }
        }
    }
}

/// The click-through detail panel for a selected node.
///
/// It shows status, timing, attempts, dependencies, and the error when failed.
/// For an attempted-but-not-succeeded node on a terminally-failed run, it adds
/// the "Retry from this node" link into the dry-run confirm page.
pub(super) fn render_dag_node_panel(
    node: &DagRunNode,
    idx: usize,
    run_state: &str,
    dag_name: &str,
    run_id: uuid::Uuid,
) -> Markup {
    html! {
        div class="card" {
            h3 { "Node " (idx) " · " code { (node.node_name) } }
            p { "Status: " (dag_node_status_icon(node.status)) " " (dag_node_status_label(node.status)) }
            @if let Some(started) = node.started_at {
                p { "Started: " (format_timestamp(Some(started))) }
            }
            @if let Some(finished) = node.finished_at {
                p { "Finished: " (format_timestamp(Some(finished))) }
            }
            p { "Attempts: " (node.attempts) }
            @if !node.depends_on.is_empty() {
                p { "Depends on: " (node.depends_on.join(", ")) }
            }
            @if let Some(error_type) = &node.error_type {
                p { "Error type: " code { (error_type) } }
            }
            @if let Some(error) = &node.error {
                p { "Error: " (error) }
            }
            @if node_retry_offered(run_state, node.status) {
                p {
                    a class="btn reset"
                      href=(format!(
                          "{}/runs/{}/retry?from_node={}",
                          url_encode(dag_name),
                          run_id,
                          url_encode(&node.node_name)
                      )) {
                        "Retry from this node"
                    }
                }
            }
        }
    }
}

/// Success-flash text naming the new (forked) run id (issue #957).
pub(super) fn dag_retry_success_flash(new_run: &str) -> String {
    format!("Retry started — new run {new_run}")
}

/// Warning-flash text for the audit-write-after-fork case (issue #957).
///
/// The fork **committed** (a new run exists) but the `dag.retry` audit row
/// could not be written. This is a partial success. The operator must be able
/// to find the run that actually started, so the text names it. It flags the
/// missing audit record apart from the hard "Retry failed" message used for
/// real failures (400/404/409).
fn dag_retry_audit_warning_flash(new_run: &str) -> String {
    format!("Retry started — new run {new_run} — but the audit record could not be written")
}

/// Pure decision for the retry-commit redirect: which run to open next and what
/// flash text to show. It takes the shared `retry_dag_run_inner` outcome and the
/// source run id.
///
/// A successful fork opens the new run with the success flash. An
/// [`DagRetryFailure::AuditFailed`] is a **partial success** (the fork
/// committed). It opens the *new* run with a warning flash rather than hiding
/// it behind a failure message. Every other failure opens the source run with
/// the hard "Retry failed" message. Returns unencoded flash text; the caller
/// percent-encodes it once.
pub fn dag_retry_commit_redirect(
    outcome: Result<DagRetryResponse, DagRetryFailure>,
    source_run: &str,
) -> (String, String) {
    match outcome {
        Ok(plan) => {
            let new_run = plan
                .new_run_exec_id
                .unwrap_or_else(|| source_run.to_string());
            let flash = dag_retry_success_flash(&new_run);
            (new_run, flash)
        }
        Err(DagRetryFailure::AuditFailed { new_exec_id, .. }) => {
            let flash = dag_retry_audit_warning_flash(&new_exec_id);
            (new_exec_id, flash)
        }
        Err(failure) => (
            source_run.to_string(),
            format!("Retry failed: {}", failure.human_message()),
        ),
    }
}

/// Default, editable retry reason pre-filled into the confirm-page textarea.
pub fn dag_retry_default_reason(from_node: &str) -> String {
    format!("retry from node {from_node} via Vantage")
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_dag_detail(
    dag_name: &str,
    dag: &RegisteredDag,
    runs: &[WorkflowExecution],
    selected_run: Option<uuid::Uuid>,
    selected_node: Option<usize>,
    refresh: Option<u64>,
    flash: Option<&str>,
    node_error: Option<&str>,
    refresh_error: Option<&str>,
    view: DagGraphView<'_>,
    schedule: &DagScheduleState,
) -> Markup {
    let body = html! {
        @if let Some(message) = flash {
            div class="flash" role="status" tabindex="-1" autofocus { (message) }
        }
        @if let Some(error) = node_error {
            span.field-error role="alert" { (error) }
        }
        @if let Some(error) = refresh_error {
            span.field-error role="alert" { (error) }
        }
        h2 { "DAG " code { (dag_name) } " runs" }
        @if let Some(run_id) = selected_run {
            p { "Selected run: " code { (run_id) } }
        }
        @match view {
            DagGraphView::Classic => {
                div class="banner Warning" {
                    "No topology available for classic DAG runs — classic DAGs are being retired."
                }
            }
            DagGraphView::NoRun => {
                p class="empty" { "Select a run below to view its node graph." }
            }
            DagGraphView::Run { nodes, run_state } => {
                (render_dag_run_graph_section(dag, nodes, run_state, selected_run, selected_node, dag_name))
            }
        }
        table {
            thead {
                tr {
                    th { "Execution" }
                    th { "State" }
                    th { "Started" }
                    th { "Duration" }
                }
            }
            (render_dag_run_rows(runs, selected_run))
        }
        (render_dag_schedule_fields(dag, schedule))
    };
    layout_dag_detail(&format!("DAG {dag_name} · Vantage"), &body, "../", refresh)
}

/// The values of the schedule fields of a DAG, by their API names.
fn dag_schedule_values(dag: &RegisteredDag) -> [String; 6] {
    [
        dag.schedule.as_ref().map_or_else(
            || "none".to_string(),
            autumn_harvest::schedule_override::schedule_to_storage,
        ),
        dag.catchup.to_string(),
        dag.max_active_runs.to_string(),
        dag.jitter.as_secs().to_string(),
        dag.overlap_policy.as_str().to_string(),
        dag.buffer_all_max.to_string(),
    ]
}

/// The override value of each schedule field, or `None` where code applies.
fn dag_override_values(
    fields: &autumn_harvest::schedule_override::ScheduleOverrideFields,
) -> [Option<String>; 6] {
    [
        fields
            .schedule
            .as_ref()
            .map(autumn_harvest::schedule_override::schedule_to_storage),
        fields.catchup.map(|value| value.to_string()),
        fields.max_active_runs.map(|value| value.to_string()),
        fields.jitter.map(|value| value.as_secs().to_string()),
        fields
            .overlap_policy
            .map(|value| value.as_str().to_string()),
        fields.buffer_all_max.map(|value| value.to_string()),
    ]
}

/// Render the schedule fields of a DAG (issue #2388).
///
/// Each row shows the value declared in code, the operator override and the
/// effective value. A row with an override carries the `override` marker. A
/// DAG with no override shows no marker.
fn render_dag_schedule_fields(dag: &RegisteredDag, schedule: &DagScheduleState) -> Markup {
    const LABELS: [&str; 6] = [
        "schedule_expr",
        "catchup",
        "max_active_runs",
        "jitter_secs",
        "overlap_policy",
        "buffer_all_max",
    ];
    let code = dag_schedule_values(dag);
    let (overrides, effective) = match schedule {
        DagScheduleState::Overridden(stored) => (
            dag_override_values(&stored.fields),
            Some(dag_schedule_values(
                &autumn_harvest::schedule_override::effective_dag(dag, &stored.fields),
            )),
        ),
        DagScheduleState::Code => (Default::default(), Some(code.clone())),
        DagScheduleState::Unreadable(_) => (Default::default(), None),
    };
    html! {
        h3 { "Schedule" }
        @match schedule {
            DagScheduleState::Overridden(stored) => {
                p.override-note {
                    "Operator override by " code { (stored.updated_by) }
                    " at " (autumn_harvest::time::rfc3339(stored.updated_at))
                    @if let Some(reason) = &stored.reason { ": " (reason) }
                }
            }
            DagScheduleState::Unreadable(reason) => {
                div class="banner Warning" role="alert" {
                    "The schedule override could not be read, so the effective values are unknown: "
                    (reason)
                }
            }
            DagScheduleState::Code => {}
        }
        table.dag-schedule-fields {
            thead {
                tr {
                    th { "Field" }
                    th { "Declared in code" }
                    th { "Override" }
                    th { "Effective" }
                }
            }
            tbody {
                @for (index, label) in LABELS.iter().enumerate() {
                    @let overridden = overrides[index].as_ref();
                    tr class=[overridden.map(|_| "overridden")] {
                        td {
                            code { (label) }
                            @if overridden.is_some() {
                                " " span.override-marker title="Set by an operator override" { "override" }
                            }
                        }
                        td { code { (code[index]) } }
                        td {
                            @match overridden {
                                Some(value) => code { (value) },
                                None => "—",
                            }
                        }
                        td {
                            @match &effective {
                                Some(values) => code { (values[index]) },
                                None => "unknown",
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Render the `<tbody>` of the DAG run list (issue #957).
///
/// Each run's **primary** affordance re-renders THIS page's node graph for
/// that run via a same-page `?run=` query. That is the selector the graph
/// honors, in the bare-relative form the SVG node links use. Without this,
/// older runs' graphs were only reachable by hand-constructing the query URL.
/// The currently-shown run is marked "(current)" instead of linked, so it is
/// clear which run the graph reflects. A secondary "detail" link still opens
/// each run's workflow-detail page.
pub(super) fn render_dag_run_rows(
    runs: &[WorkflowExecution],
    selected_run: Option<uuid::Uuid>,
) -> Markup {
    html! {
        tbody {
            @for run in runs {
                @let is_current = selected_run == Some(run.id);
                tr {
                    td {
                        @if is_current {
                            code { (run.id) }
                            span class="dag-run-current" { "(current)" }
                        } @else {
                            a href={ "?run=" (url_encode(&run.id.to_string())) } { code { (run.id) } }
                        }
                        a class="dag-run-detail" href={ "../workflows/" (run.id) } { "detail" }
                    }
                    td { span class={ "badge " (run.state.to_uppercase()) } { (run.state.as_str()) } }
                    td { (format_timestamp(Some(run.started_at))) }
                    td { (format_run_duration(run.started_at, run.completed_at)) }
                }
            }
        }
    }
}

/// Render the graph SVG + legend + optional large-DAG note + selected-node
/// panel for a unified DAG run.
fn render_dag_run_graph_section(
    dag: &RegisteredDag,
    nodes: &[DagRunNode],
    run_state: &str,
    selected_run: Option<uuid::Uuid>,
    selected_node: Option<usize>,
    dag_name: &str,
) -> Markup {
    let levels = dag.definition.execution_levels();
    let upstreams: Vec<Vec<usize>> = dag
        .definition
        .tasks()
        .iter()
        .map(|task| task.upstreams.clone())
        .collect();
    let run_id = selected_run.unwrap_or_else(uuid::Uuid::nil);
    let large = nodes.len() >= DAG_GRAPH_LARGE_THRESHOLD;
    html! {
        h3 { "Run graph" }
        (dag_status_legend())
        @if large {
            p class="banner Warning" {
                "Large DAG (" (nodes.len()) " nodes) — scroll to explore the graph below."
            }
        }
        (render_dag_run_graph_svg(nodes, levels, &upstreams, selected_node, run_id))
        @if let Some(idx) = selected_node {
            @if let Some(node) = nodes.get(idx) {
                (render_dag_node_panel(node, idx, run_state, dag_name, run_id))
            }
        }
    }
}

pub(super) fn layout_dag_detail(
    title: &str,
    body: &Markup,
    base_href: &str,
    refresh: Option<u64>,
) -> Markup {
    html! {
        (PreEscaped("<!DOCTYPE html>"))
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width,initial-scale=1";
                title { (title) }
                style { (PreEscaped(STYLE)) }
                @if let Some(secs) = refresh { meta http-equiv="refresh" content=(secs); }
            }
            body {
                header {
                    h1 { a href={ (base_href) "workflows" } { "🔭 Vantage" } span.subtitle { "Harvest dashboard" } }
                    nav {
                        a href={ (base_href) "workflows" } { "Workflows" }
                        a.active href={ (base_href) "dags" } { "DAGs" }
                        a href={ (base_href) "workers" } { "Workers" }
                        a href={ (base_href) "schedules" } { "Schedules" }
                        a href={ (base_href) "dead-letters" } { "Dead Letters" }
                        a href={ (base_href) "build-routing" } { "Build Routing" }
                    }
                }
                main { (body) }
                footer { "Read-only dashboard — autumn-harvest" }
            }
        }
    }
}

pub(super) fn format_run_duration(
    started_at: Timestamp,
    completed_at: Option<Timestamp>,
) -> String {
    let Some(end) = completed_at else {
        return "—".to_string();
    };
    let secs = (end - started_at).as_secs().max(0);
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m {}s", secs / 60, secs % 60)
    } else {
        format!("{}h {}m", secs / 3600, (secs % 3600) / 60)
    }
}
