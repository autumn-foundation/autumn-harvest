//! DAG list and detail handlers, and the DAG run retry flow.

use super::common::url_encode;
use super::dag_render::DagGraphView;
use super::dag_render::dag_retry_commit_redirect;
use super::dag_render::dag_retry_default_reason;
use super::dag_render::dag_summary_from_registered;
use super::dag_render::layout_dag_detail;
use super::dag_render::merge_dag_schedule_row;
use super::dag_render::render_dag_detail;
use super::dag_render::render_dag_list;
use super::schedules::load_schedules_from_shards_ui;
use super::workflow_list::parse_dag_node_query_field;
use super::workflow_list::parse_refresh_query_field;
use crate::api::DagRetryFailure;
use crate::api::DagRetryResponse;
use crate::api::HarvestApiRuntime;
use crate::api::HarvestApiState;
use crate::api::WorkflowFilters;
use crate::api::db_conn_for_execution;
use crate::api::db_conn_for_shard;
use crate::api::load_execution;
use crate::api::load_workflows;
use crate::api::map_error;
use crate::api::retry_dag_run_inner;
use crate::dag_graph::DagRunNode;
use crate::dag_graph::build_run_graph;
use autumn_harvest::ShardRouter;
use autumn_harvest::audit::SOURCE_UI;
use autumn_harvest::error::database_error;
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::scheduler::RegisteredDag;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::extract::Path;
use autumn_web::extract::Query;
use autumn_web::reexports::axum;
use axum::Extension;
use axum::Form;
use axum::response::IntoResponse as _;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use maud::Markup;
use maud::html;
use serde::Deserialize;
use std::collections::HashMap;

#[derive(Clone)]
pub(super) struct DagUiSummary {
    pub(super) name: String,
    pub(super) schedule_expr: Option<String>,
    pub(super) task_count: usize,
    pub(super) is_paused: bool,
    pub(super) next_run_at: Option<Timestamp>,
    pub(super) max_active_runs: i32,
    pub(super) catchup: bool,
}

#[derive(Debug, Deserialize, Default)]
pub struct DagDetailParams {
    #[serde(default)]
    pub run: Option<String>,
    // `node`/`refresh` are `String`, not `usize`/`u64` — same fix as
    // `page`/`limit` on the Workflows, Workers, DLQ and Schedules pages
    // (#1540/#1560/#1588/#1619). A numeric-typed field fails axum's query
    // deserialization on non-numeric text with a bare 400 before this
    // handler ever runs. That discards the selected run and every other
    // query param already on the URL.
    #[serde(default)]
    pub node: Option<String>,
    #[serde(default)]
    pub refresh: Option<String>,
    #[serde(default)]
    pub flash: Option<String>,
}

pub(super) async fn list_dags_ui(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Markup, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let schedules = load_schedules_from_shards_ui(&api_state).await;
    Ok(dag_list_page(runtime.dags().iter(), schedules))
}

/// The DAG list from the registered DAGs and the schedule rows of each
/// shard.
///
/// A DAG with a schedule row shows the row. A schedule row of a DAG that is
/// not registered shows too. Each backend reads its own rows, and the
/// merge stays here.
pub fn dag_list_page<'a>(
    registered: impl Iterator<Item = (&'a String, &'a RegisteredDag)>,
    schedules: Vec<(ShardId, Result<Vec<HarvestSchedule>, String>)>,
) -> Markup {
    let mut dags: HashMap<String, DagUiSummary> = registered
        .map(|(name, dag)| (name.clone(), dag_summary_from_registered(name, dag)))
        .collect();
    let mut shard_errors = Vec::new();

    for (shard_id, shard_result) in schedules {
        match shard_result {
            Ok(rows) => {
                for row in rows {
                    let Some(dag_name) = row.dag_name.clone() else {
                        continue;
                    };
                    let entry = dags
                        .entry(dag_name.clone())
                        .or_insert_with(|| DagUiSummary {
                            name: dag_name.clone(),
                            schedule_expr: row.schedule_expr.clone(),
                            task_count: 0,
                            is_paused: row.is_paused,
                            next_run_at: row.next_run_at,
                            max_active_runs: row.max_active_runs,
                            catchup: row.catchup,
                        });
                    merge_dag_schedule_row(entry, &row);
                }
            }
            Err(error) => shard_errors.push((shard_id, error)),
        }
    }
    let mut dags = dags.into_values().collect::<Vec<_>>();
    dags.sort_by(|a, b| a.name.cmp(&b.name));
    render_dag_list(&dags, &shard_errors)
}

pub(super) async fn dag_detail_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(dag_name): Path<String>,
    Query(params): Query<DagDetailParams>,
) -> Result<Markup, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let dag =
        runtime.dags().get(&dag_name).cloned().ok_or_else(|| {
            AutumnError::not_found_msg(format!("DAG '{dag_name}' is not registered"))
        })?;
    let filters = WorkflowFilters {
        workflow_name: Some(dag_name.clone()),
        limit: 50,
        ..WorkflowFilters::default()
    };
    let runs = load_dag_runs_from_owning_shard(&api_state, &runtime, &dag_name, &filters).await?;
    // Resolve which run to render. A present-but-unknown `?run=` is a 404, NOT
    // a silent fallback to a different run (issue #957 AC7: "unknown run ids
    // render the 404 message"). An omitted `?run=` defaults to the
    // latest run. The DB existence check only runs for a parseable run id that
    // is not already in the displayed page.
    // A parseable run id counts as valid only when it names a run of *this* DAG
    // (in the displayed page, or on the owning shard). An unparseable or unknown
    // run id leaves this `None` — the resolution below maps a present-but-unknown
    // `?run=` to a 404.
    let parsed_run = params
        .run
        .as_deref()
        .and_then(|raw| uuid::Uuid::parse_str(raw).ok());
    let requested_valid_run = match parsed_run {
        Some(run_id)
            if runs.iter().any(|run| run.id == run_id)
                || dag_run_exists_for_dag(&api_state, &dag_name, run_id).await? =>
        {
            Some(run_id)
        }
        _ => None,
    };
    let Ok(selected_run) = resolve_dag_run_selection(
        params.run.is_some(),
        requested_valid_run,
        runs.as_slice().first().map(|r| r.id),
    ) else {
        let raw = params.run.as_deref().unwrap_or_default();
        return Err(AutumnError::not_found_msg(format!(
            "run '{raw}' is not a run of DAG '{dag_name}'"
        )));
    };

    // Issue #957: render the node topology straight from
    // `dag_graph::build_run_graph`, the same in-process derivation the #690 API
    // handler uses, not a UI-side status fork. For a unified DAG with a
    // selected run, this loads the run's timestamped history. It annotates the
    // registered `DagDefinition` with it. Classic (non-unified) DAGs have no
    // unified topology and render the degraded message (matching #690's 400).
    let graph_data: Option<(Vec<DagRunNode>, String)> = if !dag.is_unified {
        None
    } else if let Some(run_uuid) = selected_run {
        let exec_id = autumn_harvest::types::ExecutionId::from_uuid(run_uuid);
        let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
        let execution = load_execution(&mut conn, exec_id)
            .await
            .map_err(map_error)?;
        let timestamped = autumn_harvest::store::load_history_with_timestamps(&mut conn, exec_id)
            .await
            .map_err(map_error)?;
        // No further DB reads: release the pool slot before any payload-store
        // fetch. Then decode, so the issue #780 compensation filter inside
        // `build_run_graph` sees real payloads, not opaque codec / offload
        // envelopes. Shared with the #690 API handler so the two
        // surfaces can never disagree. See `api::decode_graph_history`.
        drop(conn);
        let runtime = api_state.runtime().map_err(map_error)?;
        let codecs = api_state.payload_codecs();
        let offloader = runtime.registry().payload_offloader();
        let timestamped = crate::api::decode_graph_history(
            timestamped,
            exec_id,
            &codecs,
            offloader,
            "dag detail UI",
        )
        .await;
        let nodes = build_run_graph(&dag.definition, &timestamped, &execution.state);
        Some((nodes, execution.state))
    } else {
        None
    };

    let schedule = load_dag_schedule_state(&api_state, &runtime, &dag_name).await;
    let page = DagDetailPage {
        dag_name: &dag_name,
        dag: &dag,
        runs: &runs,
        selected_run,
        schedule: &schedule,
    };
    Ok(dag_detail_page(&page, &params, graph_data.as_ref()))
}

/// The read state of one DAG detail page.
pub struct DagDetailPage<'a> {
    pub dag_name: &'a str,
    pub dag: &'a RegisteredDag,
    /// The recent runs of the DAG, newest first.
    pub runs: &'a [WorkflowExecution],
    pub selected_run: Option<uuid::Uuid>,
    pub schedule: &'a DagScheduleState,
}

/// The DAG detail page from its read state, its query and the run graph of
/// the selected run.
///
/// `graph_data` holds the nodes and the state of the selected run of a
/// unified DAG. Each backend reads them, and the page rules stay here.
pub fn dag_detail_page(
    page: &DagDetailPage<'_>,
    params: &DagDetailParams,
    graph_data: Option<&(Vec<DagRunNode>, String)>,
) -> Markup {
    let dag = page.dag;
    let view = if !dag.is_unified {
        DagGraphView::Classic
    } else if let Some((nodes, run_state)) = graph_data {
        DagGraphView::Run {
            nodes: nodes.as_slice(),
            run_state: run_state.as_str(),
        }
    } else {
        DagGraphView::NoRun
    };

    let (node, node_error) = parse_dag_node_query_field(params.node.as_deref());
    let (mut refresh, refresh_error) = parse_refresh_query_field(params.refresh.as_deref());
    // A valid `refresh` alongside an invalid `node` must not auto-reload.
    // `layout_dag_detail` emits `refresh` as a bare `meta http-equiv`, with
    // no target URL to drop the bad `node` from. Reloading the same URL
    // would repeat the error forever, redoing this page's DB reads on
    // every tick. Suppress refresh instead; the flash still names the bad
    // value so the operator can fix the URL by hand.
    if node_error.is_some() {
        refresh = None;
    }

    render_dag_detail(
        page.dag_name,
        dag,
        page.runs,
        page.selected_run,
        node,
        refresh,
        params.flash.as_deref(),
        node_error.as_deref(),
        refresh_error.as_deref(),
        view,
        page.schedule,
    )
}

/// The operator override state of one DAG schedule (issue #2388).
pub enum DagScheduleState {
    /// No override is stored, so every field takes its code value.
    Code,
    /// An override is stored.
    Overridden(Box<autumn_harvest::schedule_override::DagScheduleOverride>),
    /// The override could not be read, with the reason.
    Unreadable(String),
}

/// Read the override of one DAG from the shard that owns its schedule row.
///
/// A failed read does not fail the page. The page names the failure, because
/// the code values alone could hide an override that is in force.
async fn load_dag_schedule_state(
    api_state: &HarvestApiState,
    runtime: &HarvestApiRuntime,
    dag_name: &str,
) -> DagScheduleState {
    let shard = runtime.router().pick_for_dag(dag_name);
    let mut conn = match db_conn_for_shard(api_state, shard).await {
        Ok(conn) => conn,
        Err(error) => return DagScheduleState::Unreadable(error.to_string()),
    };
    match autumn_harvest::schedule_override::get_dag_override(&mut conn, dag_name).await {
        Ok(None) => DagScheduleState::Code,
        Ok(Some(stored)) => DagScheduleState::Overridden(Box::new(stored)),
        Err(error) => DagScheduleState::Unreadable(error.to_string()),
    }
}

/// Sentinel: a `?run=` param was explicitly provided but names no run of this
/// DAG. The caller renders the 404 message (issue #957 AC7), never a silent
/// substitution of a different run.
#[derive(Debug)]
pub struct DagRunNotFound;

/// Resolve which DAG run to render from the `?run=` param state:
/// - **omitted** (`run_param_present == false`) → default to `fallback_run`
///   (the latest run), or `None` when the DAG has no runs.
/// - **present and valid** (`requested_valid_run == Some`) → that run.
/// - **present but unknown** (`run_param_present && requested_valid_run.is_none()`)
///   → `Err(DagRunNotFound)`, so an explicit unknown run id is never silently
///   swapped for a different run.
pub fn resolve_dag_run_selection(
    run_param_present: bool,
    requested_valid_run: Option<uuid::Uuid>,
    fallback_run: Option<uuid::Uuid>,
) -> Result<Option<uuid::Uuid>, DagRunNotFound> {
    if run_param_present {
        // Present: must resolve to a valid run of this DAG, else render 404.
        requested_valid_run.map_or(Err(DagRunNotFound), |run| Ok(Some(run)))
    } else {
        // Omitted: default to the latest run (or `None` when the DAG has none).
        Ok(fallback_run)
    }
}

pub(super) fn dag_run_shard(router: &ShardRouter, dag_name: &str) -> ShardId {
    router.pick_for_dag(dag_name)
}

async fn load_dag_runs_from_owning_shard(
    api_state: &HarvestApiState,
    runtime: &HarvestApiRuntime,
    dag_name: &str,
    filters: &WorkflowFilters,
) -> Result<Vec<WorkflowExecution>, AutumnError> {
    let shard = dag_run_shard(runtime.router(), dag_name);
    let mut conn = db_conn_for_shard(api_state, shard).await?;
    load_workflows(&mut conn, filters).await.map_err(map_error)
}

async fn dag_run_exists_for_dag(
    api_state: &HarvestApiState,
    dag_name: &str,
    run_id: uuid::Uuid,
) -> Result<bool, AutumnError> {
    let mut conn = db_conn_for_execution(
        api_state,
        autumn_harvest::types::ExecutionId::from_uuid(run_id),
    )
    .await?;
    harvest_workflow_executions::table
        .find(run_id)
        .filter(harvest_workflow_executions::workflow_name.eq(dag_name))
        .select(harvest_workflow_executions::id)
        .first::<uuid::Uuid>(&mut conn)
        .await
        .optional()
        .map(|row| row.is_some())
        .map_err(database_error)
        .map_err(map_error)
}

// ── Issue #957 — DAG retry flow (dry-run confirm → admin commit) ─────────────

#[derive(Debug, Deserialize, Default)]
pub struct DagRetryConfirmParams {
    #[serde(default)]
    pub from_node: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct DagRetryCommitForm {
    #[serde(default)]
    pub from_node: String,
    #[serde(default)]
    pub reason: String,
}

/// The operator's submitted retry `reason` and a genuine commit failure.
/// Echoed back into the confirm page's already-open form, instead of being
/// lost on a redirect (issue #1723).
///
/// Both fields are `None` on the plain `GET`. Nothing has failed yet, so the
/// auto-generated default reason applies. `dag_retry_commit_ui` fills them on
/// a real commit failure. It then renders the confirm page directly, rather
/// than redirecting. A redirect can only carry a flash string. That string
/// has no slot for the reason the operator typed. Redirecting the reason
/// would also put it in the browser's history and any proxy or server
/// access log.
#[derive(Debug, Default)]
struct DagRetryEcho {
    reason: Option<String>,
    error: Option<String>,
}

/// Loads a fresh dry-run outcome and renders the retry confirm page.
///
/// Shared by the `GET` route and, on a genuine commit failure, by
/// `dag_retry_commit_ui` (issue #1723). The dry run is re-run rather than
/// reused, so the redisplayed node list reflects current state. The two-step
/// confirm/commit split exists precisely because that state can change
/// between the two requests.
async fn render_dag_retry_confirm_page(
    api_state: &HarvestApiState,
    headers: &axum::http::HeaderMap,
    dag_name: &str,
    run_exec_id: &str,
    from_node: &str,
    echo: &DagRetryEcho,
    route_or_command: &'static str,
) -> Markup {
    let actor = api_state.extract_actor(headers);
    let default_reason = dag_retry_default_reason(from_node);
    let reason = echo.reason.as_deref().unwrap_or(&default_reason);
    let outcome = retry_dag_run_inner(
        api_state,
        dag_name,
        run_exec_id,
        headers,
        vec![from_node.to_string()],
        reason.to_string(),
        actor,
        true,
        route_or_command,
        Some(SOURCE_UI),
    )
    .await;
    render_dag_retry_confirm(
        dag_name,
        run_exec_id,
        from_node,
        reason,
        echo.error.as_deref(),
        outcome,
    )
}

/// GET the retry confirm page: run a **dry-run** retry through the shared,
/// audited `retry_dag_run_inner`. The operator then sees the authoritative
/// widened node list (`nodes_to_re_execute`) before committing. On any endpoint
/// error (400/404/409) the panel renders a human-readable message rather than
/// raw JSON. Admin-gated at the router.
pub(super) async fn dag_retry_confirm_ui(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path((dag_name, run_exec_id)): Path<(String, String)>,
    Query(params): Query<DagRetryConfirmParams>,
) -> Result<Markup, AutumnError> {
    let from_node = params.from_node.unwrap_or_default();
    let markup = render_dag_retry_confirm_page(
        &api_state,
        &headers,
        &dag_name,
        &run_exec_id,
        &from_node,
        &DagRetryEcho::default(),
        "GET /ui/dags/{dag_name}/runs/{run_exec_id}/retry",
    )
    .await;
    Ok(markup)
}

/// POST the retry commit: run the fork through `retry_dag_run_inner`
/// (`dry_run = false`), which writes the `OP_DAG_RETRY` audit row with
/// `source = ui`. Redirects back to the DAG page with a success flash naming
/// the new run. The fork can commit while the audit row fails to write (a
/// partial success). That redirects to the *new* run with a warning flash,
/// not a failure report. A genuine failure (400/404/409) renders
/// the confirm page in place instead of redirecting. The submitted reason and
/// the failure itself are both preserved (issue #1723; see `DagRetryEcho`).
/// Admin-gated at the router.
pub(super) async fn dag_retry_commit_ui(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path((dag_name, run_exec_id)): Path<(String, String)>,
    Form(form): Form<DagRetryCommitForm>,
) -> Result<axum::response::Response, AutumnError> {
    let actor = api_state.extract_actor(&headers);
    let reason = if form.reason.trim().is_empty() {
        dag_retry_default_reason(&form.from_node)
    } else {
        form.reason.clone()
    };
    let outcome = retry_dag_run_inner(
        &api_state,
        &dag_name,
        &run_exec_id,
        &headers,
        vec![form.from_node.clone()],
        reason,
        actor,
        false,
        "POST /ui/dags/{dag_name}/runs/{run_exec_id}/retry",
        Some(SOURCE_UI),
    )
    .await;

    // A genuine failure is any outcome but a successful fork or the
    // `AuditFailed` partial success. It used to redirect to the unrelated DAG
    // detail page with only a generic "Retry failed" flash. The operator's
    // edited `reason` had no slot to survive that redirect. The two-step
    // confirm/commit split exists so a stale dry run can lose a race against
    // a concurrent change. Issue #1723's repro: a competing retry seals the
    // source run between the confirm page loading and this submit. A real
    // failure here is the *expected* outcome of that race, not a rare edge.
    // So losing the operator's typed input on it was common, not theoretical.
    match &outcome {
        Err(failure) if !matches!(failure, DagRetryFailure::AuditFailed { .. }) => {
            let echo = DagRetryEcho {
                reason: Some(form.reason.clone()),
                error: Some(failure.human_message()),
            };
            let markup = render_dag_retry_confirm_page(
                &api_state,
                &headers,
                &dag_name,
                &run_exec_id,
                &form.from_node,
                &echo,
                "POST /ui/dags/{dag_name}/runs/{run_exec_id}/retry",
            )
            .await;
            return Ok(markup.into_response());
        }
        _ => {}
    }

    let (target_run, flash_text) = dag_retry_commit_redirect(outcome, &run_exec_id);
    let flash = url_encode(&flash_text);
    let redirect_url = dag_detail_relative_url(&dag_name, &target_run, Some(&flash));
    Ok(axum::response::Redirect::to(&redirect_url).into_response())
}

/// Build a relative URL back to the DAG detail page from a retry route
/// (`/dags/{dag}/runs/{run}/retry`): `../../../{dag}?run={run}` (+ an optional
/// pre-encoded flash). Single-sources the relative depth so the confirm
/// back-link and the commit redirect can never drift.
pub fn dag_detail_relative_url(dag_name: &str, run: &str, flash: Option<&str>) -> String {
    let mut url = format!("../../../{}?run={}", url_encode(dag_name), url_encode(run));
    if let Some(flash) = flash {
        url.push_str("&flash=");
        url.push_str(flash);
    }
    url
}

/// Render the retry confirm page from a dry-run outcome.
///
/// On success it shows the widened re-execute list, the carried-over list, an
/// editable required reason and a Confirm form (`POSTing` to the same URL). On
/// failure it shows the human message.
///
/// `reason` pre-fills the textarea: either the auto-generated default (the
/// first-visit `GET`), or the operator's own submission. That submission is
/// echoed back after a genuine commit failure (issue #1723). `commit_error`,
/// when present, is that failure's message, shown inline next to the field
/// rather than lost on a redirect.
pub fn render_dag_retry_confirm(
    dag_name: &str,
    run_exec_id: &str,
    from_node: &str,
    reason: &str,
    commit_error: Option<&str>,
    outcome: Result<DagRetryResponse, DagRetryFailure>,
) -> Markup {
    let body = match outcome {
        Ok(plan) => html! {
            h2 { "Confirm retry of DAG " code { (dag_name) } }
            p { "Source run: " code { (run_exec_id) } }
            p { "Retry from node: " code { (from_node) } }
            div class="card" {
                h3 { "Nodes that will re-execute" }
                p class="detail-row" {
                    "The retry auto-widens to the node's full execution level plus its \
                     downstream closure. These nodes will re-run:"
                }
                ul {
                    @for node in &plan.nodes_to_re_execute {
                        li { code { (node) } }
                    }
                }
                @if !plan.nodes_carried_over.is_empty() {
                    h3 { "Nodes carried over" }
                    ul {
                        @for node in &plan.nodes_carried_over {
                            li { code { (node) } }
                        }
                    }
                }
            }
            form method="post" {
                input type="hidden" name="from_node" value=(from_node);
                p {
                    label {
                        "Reason (required) "
                        textarea name="reason" required[true] rows="2" cols="60" { (reason) }
                    }
                }
                @if let Some(error) = commit_error {
                    span.field-error role="alert" { "Retry failed: " (error) }
                }
                button type="submit" class="btn reset" { "Confirm retry" }
            }
        },
        Err(dry_run_failure) => {
            let dry_run_message = dry_run_failure.human_message();
            html! {
                div class="banner Warning" { (dry_run_message) }
                // Issue #1723: the refreshed dry run this function's caller
                // re-runs for redisplay can itself fail.
                // That is exactly what happens in the race this fix targets,
                // where a competing retry has already sealed the source run.
                // Dropping `reason` here on that second failure would
                // silently repeat the very bug this fix exists to close.
                //
                // Only shown when `commit_error` is `Some`. On the plain
                // first-visit `GET` failure, nothing has been submitted yet,
                // so `reason` is just the auto-generated default, not the
                // operator's own input.
                @if let Some(error) = commit_error {
                    p {
                        "Your submitted reason (preserved, but this run can \
                         no longer be retried from here): "
                        code { (reason) }
                    }
                    // Issue #1723: the banner above is the *refreshed*
                    // dry run's own failure, not necessarily what
                    // the operator's actual commit attempt failed with. Show
                    // the original commit failure too, when it differs, so a
                    // divergent diagnosis is never silently dropped.
                    @if error != dry_run_message {
                        p { "The retry attempt itself failed with: " (error) }
                    }
                }
                p {
                    a class="back" href=(dag_detail_relative_url(dag_name, run_exec_id, None)) {
                        "← Back to run"
                    }
                }
            }
        }
    };
    layout_dag_detail(
        &format!("Retry DAG {dag_name} · Vantage"),
        &body,
        "../../../../",
        None,
    )
}
