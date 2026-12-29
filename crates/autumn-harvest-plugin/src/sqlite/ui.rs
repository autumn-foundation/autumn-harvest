//! Vantage on the SQLite backend (issue #2468).
//!
//! `.api(path)` serves the run pages under `{path}/ui`, as on Postgres. A
//! tenant route serves them under `{path}/tenants/{key}/ui`:
//!
//! - `ui/workflows`: the run list, with the state, name and id filters of
//!   `GET /workflows`, and a cursor for the next page.
//! - `ui/workflows/{id}`: one run with its payloads, its children and a page
//!   of its history.
//! - `ui/workflows/{id}/archived-history`: the archived history of a run that
//!   retention deleted. It is admin only, as on Postgres. When an archiver is
//!   set, the 404 page of a missing run links an admin to it.
//!
//! The pages use the Vantage style and helpers. The run page shows the
//! cancel, terminate, pause, resume and signal forms of the Postgres page.
//! `super::ui_pages` serves those forms and the schedule, DAG, timeline and
//! dead-letter pages. Each route passes the same-origin check, and the API
//! router adds the #1802 mutation gate. `maud` escapes every stored value.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use autumn_harvest::ExecutionId;
use autumn_harvest_sqlite::{ExecutionFilter, ExecutionSummary, HistoryFilter, ListCursor};
use autumn_web::reexports::axum;
use axum::Router;
use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use maud::{Markup, PreEscaped, html};
use serde::Deserialize;
use serde_json::Value;

use super::api::{ApiState, map_error, parse_exec};
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::HarvestApiState;
use crate::shard_fanout::UnavailableShard;
use crate::tenant::VerifiedTenant;
use crate::ui::{STYLE, format_timestamp, json_card, kv, short_id, state_badge, url_encode};
use autumn_harvest::audit::SOURCE_UI;
use autumn_web::session::Session;
use axum::http::HeaderMap;
use axum::{Extension, middleware};

/// The rows of one list page.
const LIST_PAGE: u32 = 50;

/// The events of one history page on the run page.
const EVENT_PAGE: u32 = 100;

/// The route template of the archive page, as on Postgres.
const ARCHIVE_PAGE_ROUTE: &str = "GET /ui/workflows/{id}/archived-history";

/// The Vantage routes, relative to the API mount.
///
/// The archive page takes the admin gate of the archive route. The pages of
/// [`super::ui_pages`] join them.
pub(super) fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/ui", get(index))
        .route("/ui/", get(index))
        .route("/ui/workflows", get(list))
        .route("/ui/workflows/{id}", get(detail))
        .route(
            "/ui/workflows/{id}/archived-history",
            get(archived_history).route_layer(admin),
        )
        .merge(super::ui_pages::routes(flags))
        // A cross-site form post gets `403` before any handler or admin
        // gate, as on Postgres. The API router adds the mutation gate.
        .layer(middleware::from_fn(crate::same_origin::require_same_origin))
}

/// `GET ui` goes to the run list, with the Postgres `Location`.
///
/// The target is `workflows` for both `ui` and `ui/`, as on Postgres. The
/// shared OIDC check asserts it on both backends.
async fn index() -> Redirect {
    Redirect::to("workflows")
}

/// The page shell. `up` leads from the page to the `ui` directory.
fn layout(title: &str, up: &str, body: &Markup) -> Markup {
    layout_based(title, up, body, None)
}

/// [`layout`] with an optional `<base href>`.
///
/// A refused form post renders the run page at its action URL, one segment
/// below the run page. The base gives the links of the page the directory of
/// the run page, as on Postgres.
fn layout_based(title: &str, up: &str, body: &Markup, base: Option<&str>) -> Markup {
    html! {
        (PreEscaped("<!DOCTYPE html>"))
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width,initial-scale=1";
                @if let Some(base) = base {
                    base href=(base);
                }
                title { (title) }
                style { (PreEscaped(STYLE)) }
            }
            body {
                header {
                    h1 {
                        a href={ (up) "workflows" } { "🔭 Vantage" }
                        span.subtitle { "Harvest dashboard · SQLite" }
                    }
                    nav {
                        a.active href={ (up) "workflows" } { "Workflows" }
                        a href={ (up) "dags" } { "DAGs" }
                        a href={ (up) "workers" } { "Workers" }
                        a href={ (up) "schedules" } { "Schedules" }
                        a href={ (up) "dead-letters" } { "Dead Letters" }
                    }
                }
                main { (body) }
                footer { "Harvest dashboard — autumn-harvest on SQLite" }
            }
        }
    }
}

fn page(status: StatusCode, markup: Markup) -> Response {
    (status, markup).into_response()
}

/// An error page in the Vantage shell. The status is the API status.
fn error_page(status: StatusCode, up: &str, message: &str) -> Response {
    let body = html! {
        div.banner.Unhealthy { (message) }
        p { a href={ (up) "workflows" } { "← All workflows" } }
    };
    page(status, layout("Error · Vantage", up, &body))
}

// ── The run list ────────────────────────────────────────────────────────────

/// The filters of the list page. A bad value shows inline and is not
/// applied, as on the Postgres page.
#[derive(Debug, Default)]
struct ListParams {
    state: Option<String>,
    workflow_name: Option<String>,
    workflow_id_prefix: Option<String>,
    /// The raw cursor. One file reads a row position, and a fan-out reads
    /// a position for each file.
    cursor: Option<String>,
    errors: Vec<String>,
}

impl ListParams {
    fn parse(raw: Option<&str>) -> Self {
        let mut params = Self::default();
        let pairs = match crate::strict_query::decode_or_autumn_error(raw) {
            Ok(pairs) => pairs,
            Err(error) => {
                params.errors.push(error.to_string());
                return params;
            }
        };
        let blank = |value: &str| {
            let value = value.trim();
            (!value.is_empty()).then(|| value.to_owned())
        };
        for (key, value) in pairs {
            match key.as_str() {
                "state" => match blank(&value) {
                    Some(state) if crate::api::KNOWN_WORKFLOW_STATES.contains(&state.as_str()) => {
                        params.state = Some(state);
                    }
                    Some(state) => params.errors.push(format!("unknown state '{state}'")),
                    None => {}
                },
                "workflow_name" => params.workflow_name = blank(&value),
                "workflow_id_prefix" => params.workflow_id_prefix = blank(&value),
                "cursor" => params.cursor = blank(&value),
                // Other keys are ignored, as on the Postgres page.
                _ => {}
            }
        }
        params
    }

    /// The filter of the page, with no cursor.
    fn filter(&self) -> ExecutionFilter {
        let mut filter = ExecutionFilter::new().limit(LIST_PAGE);
        filter.workflow_name.clone_from(&self.workflow_name);
        filter
            .workflow_id_prefix
            .clone_from(&self.workflow_id_prefix);
        filter.states.extend(self.state.clone());
        filter
    }

    /// The cursor of one file. A bad cursor shows inline and is not
    /// applied.
    fn file_cursor(&mut self) -> Option<ListCursor> {
        let raw = self.cursor.clone()?;
        let parsed = raw.parse().ok().map(ListCursor::from_raw);
        if parsed.is_none() {
            self.errors.push(format!("invalid cursor '{raw}'"));
        }
        parsed
    }

    /// The cursor of a fan-out: a position for each file. A bad cursor
    /// shows inline and is not applied.
    fn file_positions(&mut self) -> BTreeMap<i32, ListCursor> {
        let Some(raw) = self.cursor.clone() else {
            return BTreeMap::new();
        };
        super::fanout::parse_positions(&raw).unwrap_or_else(|| {
            self.errors.push(format!("invalid cursor '{raw}'"));
            BTreeMap::new()
        })
    }

    /// The query string of the next page.
    fn next(&self, cursor: &str) -> String {
        let mut query = format!("cursor={}", url_encode(cursor));
        for (key, value) in [
            ("state", &self.state),
            ("workflow_name", &self.workflow_name),
            ("workflow_id_prefix", &self.workflow_id_prefix),
        ] {
            if let Some(value) = value {
                let _ = write!(query, "&{key}={}", url_encode(value));
            }
        }
        query
    }
}

fn text(field: &autumn_harvest_sqlite::Stored<String>) -> &str {
    field.value().map_or("", String::as_str)
}

fn filters(params: &ListParams) -> Markup {
    let selected = params.state.as_deref().unwrap_or("");
    html! {
        form.filters method="get" action="workflows" {
            label {
                "State "
                select name="state" {
                    option value="" selected[selected.is_empty()] { "any" }
                    @for state in crate::api::KNOWN_WORKFLOW_STATES {
                        option value=(state) selected[*state == selected] { (state) }
                    }
                }
            }
            label {
                "Workflow "
                input type="text" name="workflow_name"
                    value=(params.workflow_name.as_deref().unwrap_or(""));
            }
            label {
                "Workflow id prefix "
                input type="text" name="workflow_id_prefix"
                    value=(params.workflow_id_prefix.as_deref().unwrap_or(""));
            }
            button type="submit" { "Filter" }
        }
    }
}

fn list_rows(rows: &[ExecutionSummary]) -> Markup {
    html! {
        @if rows.is_empty() {
            div.card.empty { "No workflows match this filter." }
        } @else {
            table {
                thead {
                    tr {
                        th { "ID" }
                        th { "Workflow" }
                        th { "Workflow id" }
                        th { "State" }
                        th { "Started" }
                        th { "Completed" }
                    }
                }
                tbody {
                    @for row in rows {
                        @let id = text(&row.exec_id);
                        tr {
                            td { a href={ "workflows/" (id) } { code { (short_id(id)) } } }
                            td { (text(&row.workflow_name)) }
                            td { code { (text(&row.workflow_id)) } }
                            td { (state_badge(text(&row.state))) }
                            td { (format_timestamp(row.started_at.value().copied())) }
                            td { (format_timestamp(row.closed_at.value().copied())) }
                        }
                    }
                }
            }
        }
    }
}

/// One page of the run list.
struct Listing {
    rows: Vec<ExecutionSummary>,
    /// The cursor of the next page.
    next: Option<String>,
    /// The files that a fan-out could not read.
    unavailable: Vec<UnavailableShard>,
}

/// The page of the one file of the request.
async fn file_listing(
    state: &ApiState,
    params: &mut ListParams,
) -> Result<Listing, autumn_web::error::AutumnError> {
    let mut filter = params.filter();
    filter.before = params.file_cursor();
    let listing = state.handle()?.list(filter).await.map_err(map_error)?;
    Ok(Listing {
        rows: listing.executions,
        next: listing.next.map(|cursor| cursor.raw().to_string()),
        unavailable: Vec::new(),
    })
}

/// The page of every file of a slot fleet, merged as the JSON list merges
/// it. A file that cannot be read makes the page partial, as a Postgres
/// shard does.
async fn fanout_listing(state: &ApiState, params: &mut ListParams) -> Listing {
    let positions = params.file_positions();
    let base = params.filter();
    let order = base.order;
    // A slot of another host answers through its owner.
    let pages = super::fanout::observe_read(state, |shard| {
        let mut filter = base.clone();
        filter.before = positions.get(&shard).copied();
        super::owned_reads::FileRead::List(filter)
    })
    .await;
    let observations = super::fanout::map_rows(pages, |shard, page| (shard, page));
    let collected = crate::shard_fanout::collect_fanout_rows(observations);
    let size = usize::try_from(LIST_PAGE).unwrap_or(usize::MAX);
    let (rows, next) = super::fanout::merge_pages(collected.rows, positions, size, order);
    Listing {
        rows,
        next,
        unavailable: collected.unavailable_shards,
    }
}

/// `GET ui/workflows`. In slot mode it reads each slot file and the
/// control file, as the Postgres page reads each shard.
async fn list(State(state): State<ApiState>, RawQuery(raw): RawQuery) -> Response {
    let mut params = ListParams::parse(raw.as_deref());
    let listing = if super::fanout::expected(&state).len() > 1 {
        fanout_listing(&state, &mut params).await
    } else {
        match file_listing(&state, &mut params).await {
            Ok(listing) => listing,
            Err(error) => return error_page(error.status(), "", &error.to_string()),
        }
    };
    let body = html! {
        h2 { "Workflows" }
        (crate::ui::partial_list_banner(&listing.unavailable))
        @for error in &params.errors {
            div.banner.Warning { "Not applied: " (error) }
        }
        (filters(&params))
        (list_rows(&listing.rows))
        @if let Some(next) = &listing.next {
            nav.pagination {
                a href={ "workflows?" (params.next(next)) } { "Next page →" }
            }
        }
    };
    page(StatusCode::OK, layout("Workflows · Vantage", "", &body))
}

// ── One run ─────────────────────────────────────────────────────────────────

#[derive(Deserialize)]
struct IdParams {
    id: String,
}

/// Everything the run page shows, read in one call.
struct Detail {
    description: autumn_harvest_sqlite::ExecutionDescription,
    parent: Option<ExecutionId>,
    children: Vec<autumn_harvest_sqlite::ChildRun>,
    history: autumn_harvest_sqlite::HistoryPage,
    shown: Shown,
}

/// The payloads that the run page shows, as response copies.
///
/// The decode gate changes these copies only. The stored row stays as it
/// is.
struct Shown {
    /// The run fields that the page shows: `input`, `output` and `error`.
    run: Value,
    /// The value of each event of the history page, in page order.
    events: Vec<Value>,
}

impl Shown {
    fn of(
        description: &autumn_harvest_sqlite::ExecutionDescription,
        history: &autumn_harvest_sqlite::HistoryPage,
    ) -> Self {
        let run = serde_json::json!({
            "input": payload(&description.input_json),
            "output": payload(&description.output_json),
            "error": description.error.value(),
        });
        let events = history
            .events
            .iter()
            .map(|paged| serde_json::to_value(&paged.event).unwrap_or(Value::Null))
            .collect();
        Self { run, events }
    }

    /// Decode each copy with `codecs`, as the Postgres page decodes the
    /// fields that it renders.
    fn decode(
        &mut self,
        codecs: &autumn_harvest::payload_codec::PayloadCodecs,
    ) -> autumn_harvest::payload_codec::LossyDecodeOutcome {
        let mut outcome = super::api::decode_execution_fields(codecs, &mut self.run);
        for event in &mut self.events {
            outcome = outcome.merged(codecs.decode_value_lossy(event));
        }
        outcome
    }

    fn field(&self, name: &str) -> Option<&Value> {
        self.run.get(name).filter(|value| !value.is_null())
    }
}

async fn read_detail(
    handle: &HarvestSqlite,
    exec: ExecutionId,
    after: Option<i64>,
) -> Result<Detail, HarvestSqliteError> {
    handle
        .read(move |reader| {
            let description = reader.describe(exec)?;
            let history =
                reader.history_page(exec, &HistoryFilter::new().after(after).limit(EVENT_PAGE))?;
            Ok(Detail {
                shown: Shown::of(&description, &history),
                description,
                parent: reader.parent(exec)?,
                children: Vec::new(),
                history,
            })
        })
        .await
}

fn payload(text: &autumn_harvest_sqlite::Stored<String>) -> Option<Value> {
    text.value()
        .map(|text| serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.clone())))
}

fn summary_card(exec: ExecutionId, detail: &Detail) -> Markup {
    let row = &detail.description.summary;
    html! {
        div.card {
            (kv("Execution", &exec.to_string(), true))
            (kv("Workflow", text(&row.workflow_name), false))
            (kv("Workflow id", text(&row.workflow_id), true))
            div.kv { div.k { "State" } div.v { (state_badge(text(&row.state))) } }
            (kv("Started", &format_timestamp(row.started_at.value().copied()), false))
            (kv("Completed", &format_timestamp(row.closed_at.value().copied()), false))
            @if let Some(parent) = detail.parent {
                div.kv {
                    div.k { "Parent" }
                    div.v { a href=(parent.to_string()) { code { (parent.to_string()) } } }
                }
            }
        }
    }
}

fn children_table(exec: ExecutionId, children: &[autumn_harvest_sqlite::ChildRun]) -> Markup {
    let capped = children.len() >= usize::try_from(LIST_PAGE).unwrap_or(usize::MAX);
    html! {
        @if !children.is_empty() {
            h3 { "Children" }
            @if capped {
                p {
                    "The first " (LIST_PAGE) " children. "
                    a href={ "../../workflows/" (exec.to_string()) "/children" } { "All children (JSON)" }
                }
            }
            table {
                thead { tr { th { "ID" } th { "Workflow" } th { "Mode" } th { "State" } } }
                tbody {
                    @for child in children {
                        @let id = child.exec_id.to_string();
                        tr {
                            td { a href=(id) { code { (short_id(&id)) } } }
                            td { (child.workflow_name) }
                            td { (if child.detached { "detached" } else { "awaited" }) }
                            td { (state_badge(&child.state)) }
                        }
                    }
                }
            }
        }
    }
}

fn events_table(
    exec: ExecutionId,
    history: &autumn_harvest_sqlite::HistoryPage,
    shown: &Shown,
) -> Markup {
    html! {
        h3 { "History (" (history.total_events) " events)" }
        table {
            thead { tr { th { "#" } th { "Type" } th { "Recorded" } th { "Data" } } }
            tbody {
                @for (paged, event) in history.events.iter().zip(&shown.events) {
                    @let data = event.get("data").cloned().unwrap_or(Value::Null);
                    tr {
                        td { (paged.event_id) }
                        td { code { (paged.event.type_name()) } }
                        td { (format_timestamp(paged.recorded_at)) }
                        td { pre { (serde_json::to_string(&data).unwrap_or_default()) } }
                    }
                }
            }
        }
        @if let Some(next) = history.next {
            nav.pagination {
                a href={ (exec.to_string()) "?after=" (next) } { "Next events →" }
            }
        }
    }
}

/// The body of the run page. `admin` says whether the caller sees the
/// admin forms, as on Postgres.
fn detail_body(
    exec: ExecutionId,
    detail: &Detail,
    actions: &RunActions<'_>,
    admin: bool,
) -> Markup {
    let id = exec.to_string();
    let state = text(&detail.description.summary.state);
    html! {
        p { a href="../workflows" { "← All workflows" } }
        h2 { "Workflow " code { (short_id(&id)) } }
        @if let Some(message) = actions.flash {
            div.flash role="status" tabindex="-1" autofocus { (message) }
        }
        (crate::ui::render_operator_actions(&id, state, admin, actions.echo))
        (summary_card(exec, detail))
        @if let Some(input) = detail.shown.field("input") {
            (json_card("Input", input))
        }
        @if let Some(output) = detail.shown.field("output") {
            (json_card("Output", output))
        }
        @if let Some(error) = detail.shown.field("error").and_then(Value::as_str) {
            div.card { h3 { "Error" } pre { (error) } }
        }
        (children_table(exec, &detail.children))
        (events_table(exec, &detail.history, &detail.shown))
        p {
            "JSON: "
            a href={ "../../workflows/" (id) } { "run" } " · "
            a href={ "../../workflows/" (id) "/history" } { "history" } " · "
            a href={ "../../workflows/" (id) "/stack" } { "stack" } " · "
            a href={ "../../workflows/" (id) "/timeline" } { "timeline" } " · "
            a href={ "../../workflows/" (id) "/history/export" } { "export" }
        }
    }
}

/// The action state of the run page: the flash of the last action and the
/// values of a refused form post.
pub(super) struct RunActions<'a> {
    pub(super) flash: Option<&'a str>,
    pub(super) echo: &'a crate::ui::WorkflowActionEcho,
}

/// The value of the query key `name`, or `None`.
fn query_value(raw: Option<&str>, name: &str) -> Option<String> {
    crate::strict_query::decode_or_autumn_error(raw)
        .ok()?
        .into_iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value)
}

/// `after` of the run page, or `None`. A bad value starts at the first
/// event.
fn parse_after(raw: Option<&str>) -> Option<i64> {
    query_value(raw, "after").and_then(|value| value.trim().parse().ok())
}

/// The route template of the run page, for its audit row, as on Postgres.
const DETAIL_PAGE_ROUTE: &str = "GET /ui/workflows/{id}";

/// `GET ui/workflows/{id}`.
///
/// For an admin with `decode_payloads_on_read`, the page decodes the fields
/// that it shows, as the Postgres page does. A page that decodes an envelope
/// writes one `payload.decode_read` row with the source `ui`.
#[allow(clippy::too_many_arguments)]
async fn detail(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
    session: Option<Extension<Session>>,
    token: Option<Extension<crate::api_token::TokenPrincipal>>,
    role: Option<Extension<crate::roles::RolePrincipal>>,
) -> Response {
    let up = "../";
    let exec = match parse_exec(&id) {
        Ok(exec) => exec,
        Err(error) => return error_page(error.status(), up, &error.to_string()),
    };
    let handle = match state.handle() {
        Ok(handle) => handle,
        Err(error) => return error_page(error.status(), up, &error.to_string()),
    };
    let flash = query_value(raw.as_deref(), "flash");
    let echo = crate::ui::WorkflowActionEcho::default();
    let actions = RunActions {
        flash: flash.as_deref(),
        echo: &echo,
    };
    let shown = RunPage {
        exec,
        after: parse_after(raw.as_deref()),
        route: DETAIL_PAGE_ROUTE,
        up,
        base: None,
    };
    match render_run(&state, &handle, &shown, &actions, &headers, session.clone()).await {
        Ok(markup) => page(StatusCode::OK, markup),
        Err(error) => {
            let error = map_error(error);
            if error.status() != StatusCode::NOT_FOUND {
                return error_page(error.status(), up, &error.to_string());
            }
            let admin = token.is_some()
                || role.is_some()
                || crate::api::has_harvest_admin_access(
                    &state.flags,
                    session.map(|Extension(session)| session),
                )
                .await;
            missing_run_page(&handle, exec, admin, &error.to_string())
        }
    }
}

/// Where and how the run page renders.
pub(super) struct RunPage<'a> {
    pub(super) exec: ExecutionId,
    /// The history cursor of the page.
    pub(super) after: Option<i64>,
    /// The route of the decode audit row.
    pub(super) route: &'static str,
    /// The path from the run page to the `ui` directory.
    pub(super) up: &'a str,
    /// The `<base href>` of a page that renders at an action URL.
    pub(super) base: Option<&'a str>,
}

/// The run page in the Vantage shell.
///
/// For an admin with `decode_payloads_on_read`, the page decodes the fields
/// that it shows. A page that decodes an envelope writes one
/// `payload.decode_read` row with the source `ui` and the route of `shown`.
pub(super) async fn render_run(
    state: &ApiState,
    handle: &HarvestSqlite,
    shown: &RunPage<'_>,
    actions: &RunActions<'_>,
    headers: &HeaderMap,
    session: Option<Extension<Session>>,
) -> Result<Markup, HarvestSqliteError> {
    let exec = shown.exec;
    let mut detail = read_detail(handle, exec, shown.after).await?;
    // A child can live in another slot file, so the read asks each file.
    detail.children = super::lineage_reads::direct_children(state, exec, LIST_PAGE).await;
    let caller = session.as_ref().map(|Extension(session)| session.clone());
    let admin = crate::api::has_harvest_admin_access(&state.flags, caller).await;
    if let Some(codecs) = super::decode::decoder(state, session).await {
        let outcome = detail.shown.decode(&codecs);
        super::decode::audit_decoded_from(
            state,
            headers,
            exec,
            shown.route,
            outcome,
            Some(SOURCE_UI),
        )
        .await;
    }
    Ok(layout_based(
        &format!("{} · Vantage", short_id(&exec.to_string())),
        shown.up,
        &detail_body(exec, &detail, actions, admin),
        shown.base,
    ))
}

/// The 404 page of a missing run.
///
/// Retention deletes a pruned run from the file. When an archiver is set,
/// the page links an admin to the archive, as on Postgres. Other callers
/// get the plain error page, because the archive page is admin only.
fn missing_run_page(
    handle: &HarvestSqlite,
    exec: ExecutionId,
    admin: bool,
    message: &str,
) -> Response {
    let up = "../";
    if !admin || handle.retention().archiver().0.is_none() {
        return error_page(StatusCode::NOT_FOUND, up, message);
    }
    let body = crate::ui::archived_history_hint_card(&exec.to_string(), "the Harvest file");
    page(
        StatusCode::NOT_FOUND,
        layout("Execution not found · Vantage", up, &body),
    )
}

/// `GET ui/workflows/{id}/archived-history`.
///
/// The page reads the archive through the API route code. So it keeps the
/// statuses, the tenant scope and the decode gate of the route.
async fn archived_history(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    session: Option<Extension<Session>>,
    verified: Option<Extension<VerifiedTenant>>,
) -> Response {
    let up = "../../";
    let exec = match parse_exec(&id) {
        Ok(exec) => exec,
        Err(error) => return error_page(error.status(), up, &error.to_string()),
    };
    let decoder = super::decode::decoder(&state, session).await;
    let scope = super::archived_history::read_scope(&state, verified);
    let doc = super::archived_history::fetch(
        &state,
        &headers,
        exec,
        scope.as_deref(),
        decoder,
        ARCHIVE_PAGE_ROUTE,
        Some(SOURCE_UI),
    )
    .await;
    match doc {
        Ok(doc) => {
            let name = doc.workflow_name.clone();
            page(
                StatusCode::OK,
                layout(
                    &format!("Archived history · {name} · Vantage"),
                    up,
                    &crate::ui::render_archived_history_body(&doc, "the Harvest file"),
                ),
            )
        }
        Err(error) => error_page(error.status(), up, &error.to_string()),
    }
}
