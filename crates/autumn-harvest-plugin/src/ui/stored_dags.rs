//! The stored DAG pages of Vantage (issue #3286).
//!
//! An operator puts a new DAG on a running deploy from the browser. The
//! pages call the functions of the `/stored-dags` routes, so a form and the
//! API run one check, one write and one audit row.
//!
//! - `GET ui/stored-dags`: the active version of each name, and the upload
//!   form.
//! - `POST ui/stored-dags/check`: the check of an upload, with its graph.
//!   It writes nothing.
//! - `POST ui/stored-dags/publish`: publish, and activate on request.
//!   Admin only.
//! - `GET ui/stored-dags/dag/{name}`: the versions and the activation log.
//! - `GET ui/stored-dags/dag/{name}/versions/{hash}`: one version, its
//!   graph and its document.
//! - `POST ui/stored-dags/dag/{name}/activate` and `.../rollback`: move the
//!   active pointer. Admin only.
//! - `POST ui/stored-dags/dag/{name}/schedule`: create a schedule of
//!   `harvest_stored_dag@<name>` through the create path of
//!   `POST /admin/schedules/workflow` (issue #3290). Admin only.
//!
//! The pages of a name are below `dag/`. Any text is a valid DAG name, so a
//! name such as `check` must not share a path with a form.
//!
//! A document is JSON or YAML. The publish and activate forms carry the
//! active hash that the page read. A concurrent move then fails with the
//! `409` of the API, and the page says so.

use autumn_harvest::stored_dag::StoredDagDocument;
use autumn_web::AutumnError;
use autumn_web::reexports::axum;
use axum::Router;
use axum::extract::{Extension, Form, Json, Path, Query};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use maud::{Markup, html};
use serde::Deserialize;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use super::common::{layout, pretty_json, url_encode};
use super::dag_render::render_dag_shape_svg;
use crate::api::HarvestApiState;
use crate::stored_dag_api::enabled::{self, UI_ROUTES};
use crate::stored_dag_api::{ActivateRequest, PublishRequest, RollbackRequest};

/// The largest response body that a page reads from a write.
const MAX_WRITE_BODY: usize = 1 << 20;

/// The create path of `POST /admin/schedules/workflow` on one backend. It
/// takes the request headers and the JSON body, and gives the response of
/// the route.
pub type ScheduleCreate =
    Arc<dyn Fn(HeaderMap, Value) -> Pin<Box<dyn Future<Output = Response> + Send>> + Send + Sync>;

/// The stored DAG pages. `prefix` is the mount of Vantage below the router.
/// On Postgres, it is `""`, because the router is the Vantage router. On
/// `SQLite`, it is `"/ui"`, because the router is the API router.
///
/// The writes need an admin. Each route passes the same-origin check.
pub fn routes(flags: &HarvestApiState, prefix: &str, schedule: ScheduleCreate) -> Router<()> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    let at = |path: &str| format!("{prefix}/stored-dags{path}");
    Router::new()
        .route(&at(""), get(list))
        .route(&at("/check"), post(check))
        .route(&at("/publish"), post(publish).route_layer(admin.clone()))
        .route(&at("/dag/{name}"), get(versions))
        .route(&at("/dag/{name}/versions/{hash}"), get(version))
        .route(
            &at("/dag/{name}/activate"),
            post(activate).route_layer(admin.clone()),
        )
        .route(
            &at("/dag/{name}/rollback"),
            post(rollback).route_layer(admin.clone()),
        )
        .route(
            &at("/dag/{name}/schedule"),
            post(create_schedule).route_layer(admin),
        )
        .layer(Extension(schedule))
        .layer(Extension(flags.clone()))
        .layer(middleware::from_fn(crate::same_origin::require_same_origin))
}

/// The one-line message of a page after a write.
#[derive(Debug, Default, Deserialize)]
pub struct FlashQuery {
    flash: Option<String>,
}

/// The upload form: the document text.
#[derive(Debug, Deserialize)]
pub struct UploadForm {
    document: String,
}

/// The publish form of the check page.
#[derive(Debug, Deserialize)]
pub struct PublishForm {
    document: String,
    /// `on` when the box is checked. A browser leaves out a box that is
    /// not checked.
    activate: Option<String>,
    /// The active hash that the check page read. Empty for none.
    #[serde(default)]
    expected: String,
}

/// The activate form of the versions page.
#[derive(Debug, Deserialize)]
pub struct ActivateForm {
    hash: String,
    /// The active hash that the page read. Empty for none.
    #[serde(default)]
    expected: String,
}

/// The schedule form of the versions page.
#[derive(Debug, Deserialize)]
pub struct ScheduleForm {
    /// A cron expression, or `interval:<seconds>`.
    schedule_expr: String,
    /// The IANA timezone of a cron expression.
    #[serde(default)]
    timezone: String,
    /// The run input: JSON or YAML. Empty for `{}`.
    #[serde(default)]
    input: String,
}

/// The name in the path.
#[derive(Debug, Deserialize)]
pub struct NameParams {
    name: String,
}

/// The name and the hash in the path.
#[derive(Debug, Deserialize)]
pub struct VersionParams {
    name: String,
    hash: String,
}

/// Parse an upload. JSON is read first. Any other text is read as YAML.
///
/// # Errors
///
/// A message for text that is neither, or that is not one object.
pub fn parse_upload(text: &str) -> Result<Value, String> {
    let value = match serde_json::from_str::<Value>(text) {
        Ok(value) => value,
        Err(json_error) => serde_saphyr::from_str::<Value>(text).map_err(|yaml_error| {
            format!("the document is neither JSON ({json_error}) nor YAML ({yaml_error})")
        })?,
    };
    if value.is_object() {
        Ok(value)
    } else {
        Err("the document must be one object: a stored DAG document".to_owned())
    }
}

/// The active hash of a form. An empty value is no active version.
fn expected_of(text: &str) -> Option<String> {
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_owned())
}

/// The text of a JSON string field.
fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or_default()
}

/// A page that shows one error, with a link back. `base` leads to the
/// Vantage root.
fn error_page(status: StatusCode, message: &str, base: &str) -> Response {
    let body = html! {
        h2 { "Stored DAGs" }
        div.card.shard-error role="alert" { (message) }
        p { a href={ (base) "stored-dags" } { "Back to stored DAGs" } }
    };
    (status, layout("Stored DAGs · Vantage", &body, base, None)).into_response()
}

/// The page of an error of a read.
fn read_error(error: &AutumnError, base: &str) -> Response {
    error_page(error.status(), &error.to_string(), base)
}

/// The JSON body of a write response, with its status.
async fn write_outcome(response: Response) -> (StatusCode, Value) {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), MAX_WRITE_BODY)
        .await
        .unwrap_or_default();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, body)
}

/// The message of a refused write.
fn refusal(body: &Value) -> String {
    for key in ["error", "detail", "message", "title"] {
        if let Some(text) = body.get(key).and_then(Value::as_str) {
            return text.to_owned();
        }
    }
    match body {
        Value::String(text) if !text.is_empty() => text.clone(),
        other => other.to_string(),
    }
}

/// The node names, the levels and the upstreams of a document.
type Shape = (Vec<String>, Vec<Vec<usize>>, Vec<Vec<usize>>);

/// The shape of a document, for the graph. `None` when the document does
/// not compile.
fn shape(document: &str) -> Option<Shape> {
    let parsed = StoredDagDocument::from_json(document).ok()?;
    let definition = parsed.compile().ok()?;
    let names = definition
        .tasks()
        .iter()
        .enumerate()
        .map(|(index, task)| {
            parsed
                .tasks
                .get(index)
                .and_then(|node| node.node_name().map(str::to_owned))
                .unwrap_or_else(|| task.activity_name.clone())
        })
        .collect();
    let upstreams = definition
        .tasks()
        .iter()
        .map(|task| task.upstreams.clone())
        .collect();
    Some((names, definition.execution_levels().to_vec(), upstreams))
}

/// The graph card of a document.
fn graph_card(document: &str) -> Markup {
    html! {
        div.card {
            h3 { "Graph" }
            @match shape(document) {
                Some((names, levels, upstreams)) => {
                    p.subtle { (names.len()) " nodes in " (levels.len()) " levels" }
                    (render_dag_shape_svg(&names, &levels, &upstreams))
                }
                None => p.subtle { "The document does not compile to a graph." }
            }
        }
    }
}

/// The active hash of `name` in a list of active versions.
fn active_in(active: &Value, name: &str) -> Option<String> {
    active
        .get("dags")?
        .as_array()?
        .iter()
        .find(|dag| text(dag, "name") == name)
        .map(|dag| text(dag, "hash").to_owned())
}

/// `GET ui/stored-dags`.
async fn list(
    Extension(api_state): Extension<HarvestApiState>,
    Query(query): Query<FlashQuery>,
) -> Response {
    match enabled::list_active(&api_state).await {
        Ok(active) => render_list(&active, query.flash.as_deref()).into_response(),
        Err(error) => read_error(&error, ""),
    }
}

/// The list page: the active version of each name, and the upload form.
pub fn render_list(active: &Value, flash: Option<&str>) -> Markup {
    let dags = active
        .get("dags")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let body = html! {
        h2 { "Stored DAGs" }
        @if let Some(flash) = flash {
            div.flash role="status" { (flash) }
        }
        p.subtle {
            "A stored DAG runs on this deploy with no build and no restart. "
            "A run or a schedule of "
            code { "harvest_stored_dag@<name>" }
            " runs the active version."
        }
        @if dags.is_empty() {
            div.card.empty { "No stored DAG has an active version." }
        } @else {
            table {
                thead { tr { th { "Name" } th { "Active version" } th { "Published by" } th { "Published at" } } }
                tbody {
                    @for dag in &dags {
                        @let name = text(dag, "name");
                        tr {
                            td { a href={ "stored-dags/dag/" (url_encode(name)) } { (name) } }
                            td { code { (text(dag, "hash")) } }
                            td { (text(dag, "published_by")) }
                            td { (text(dag, "published_at")) }
                        }
                    }
                }
            }
        }
        div.card {
            h3 { "Upload a document" }
            p.subtle { "Paste a JSON or YAML document. The check shows its graph and writes nothing." }
            form method="POST" action="stored-dags/check" {
                textarea name="document" rows="16" cols="100" required
                    aria-label="Stored DAG document" spellcheck="false" {}
                div.actions { button type="submit" { "Check" } }
            }
        }
    };
    layout("Stored DAGs · Vantage", &body, "", None)
}

/// `POST ui/stored-dags/check`.
async fn check(
    Extension(api_state): Extension<HarvestApiState>,
    Form(form): Form<UploadForm>,
) -> Response {
    let document = match parse_upload(&form.document) {
        Ok(document) => document,
        Err(message) => return error_page(StatusCode::BAD_REQUEST, &message, "../"),
    };
    let checked = match enabled::check(&api_state, &document) {
        Ok(checked) => checked,
        Err(error) => return read_error(&error, "../"),
    };
    let active = match enabled::list_active(&api_state).await {
        Ok(active) => active_in(&active, text(&checked, "name")),
        Err(error) => return read_error(&error, "../"),
    };
    render_check(&checked, active.as_deref()).into_response()
}

/// The check page: the hash, the warnings, the graph and the publish form.
pub fn render_check(checked: &Value, active: Option<&str>) -> Markup {
    let name = text(checked, "name");
    let hash = text(checked, "hash");
    let canonical = checked.get("document").cloned().unwrap_or(Value::Null);
    let canonical_text = canonical.to_string();
    let warnings = checked
        .get("warnings")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let body = html! {
        h2 { "Check: " (name) }
        div.card {
            dl.kv {
                dt { "Name" } dd { code { (name) } }
                dt { "Hash" } dd { code { (hash) } }
                dt { "Active version" } dd { code { (active.unwrap_or("none")) } }
            }
            @if active == Some(hash) {
                p.subtle { "This version is already active." }
            }
        }
        @if !warnings.is_empty() {
            div.card {
                h3 { "Warnings" }
                ul {
                    @for warning in &warnings {
                        li { code { (text(warning, "rule")) } ": " (text(warning, "message")) }
                    }
                }
            }
        }
        (graph_card(&canonical_text))
        div.card {
            h3 { "Publish" }
            p.subtle { "Publishing needs an admin. An activation fails if another operator moves the active version first." }
            form method="POST" action="publish" {
                input type="hidden" name="document" value=(canonical_text);
                input type="hidden" name="expected" value=(active.unwrap_or_default());
                label {
                    input type="checkbox" name="activate" checked;
                    " Make it the active version"
                }
                div.actions { button type="submit" { "Publish" } }
            }
        }
        div.card {
            h3 { "Document" }
            pre { (pretty_json(&canonical)) }
        }
        p { a href="../stored-dags" { "Back to stored DAGs" } }
    };
    layout("Check · Stored DAGs · Vantage", &body, "../", None)
}

/// `POST ui/stored-dags/publish`. Admin only.
async fn publish(
    Extension(api_state): Extension<HarvestApiState>,
    headers: HeaderMap,
    Form(form): Form<PublishForm>,
) -> Response {
    let document = match parse_upload(&form.document) {
        Ok(document) => document,
        Err(message) => return error_page(StatusCode::BAD_REQUEST, &message, "../"),
    };
    let activate = form.activate.is_some();
    let request = PublishRequest {
        document,
        activate,
        expected_active: activate.then(|| expected_of(&form.expected)),
    };
    let response = enabled::publish(api_state, &headers, Ok(Json(request)), UI_ROUTES).await;
    let (status, body) = write_outcome(response).await;
    if !status.is_success() {
        return error_page(status, &refusal(&body), "../");
    }
    let name = text(&body, "name");
    let hash = text(&body, "hash");
    let flash = if activate {
        format!("Published and activated {hash}.")
    } else {
        format!("Published {hash}.")
    };
    Redirect::to(&format!(
        "dag/{}?flash={}",
        url_encode(name),
        url_encode(&flash)
    ))
    .into_response()
}

/// `GET ui/stored-dags/{name}`.
async fn versions(
    Extension(api_state): Extension<HarvestApiState>,
    Path(NameParams { name }): Path<NameParams>,
    Query(query): Query<FlashQuery>,
) -> Response {
    let versions = match enabled::versions(&api_state, &name).await {
        Ok(versions) => versions,
        Err(error) => return read_error(&error, "../../"),
    };
    let activations = match enabled::activations(&api_state, &name).await {
        Ok(activations) => activations,
        Err(error) => return read_error(&error, "../../"),
    };
    render_versions(&versions, &activations, query.flash.as_deref()).into_response()
}

/// The versions page: each version with its activate form, the rollback
/// form and the activation log.
pub fn render_versions(versions: &Value, activations: &Value, flash: Option<&str>) -> Markup {
    let name = text(versions, "name");
    let active = versions.get("active").and_then(Value::as_str);
    let rows = versions
        .get("versions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let moves = activations
        .get("activations")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let base_name = url_encode(name);
    let body = html! {
        h2 { "Stored DAG: " (name) }
        @if let Some(flash) = flash {
            div.flash role="status" { (flash) }
        }
        p.subtle {
            "Runs and schedules of "
            code { "harvest_stored_dag@" (name) }
            " run the active version: "
            code { (active.unwrap_or("none")) }
        }
        table {
            thead { tr { th { "Version" } th { "Published by" } th { "Published at" } th { "State" } th {} } }
            tbody {
                @for row in &rows {
                    @let hash = text(row, "hash");
                    @let is_active = row.get("active").and_then(Value::as_bool).unwrap_or(false);
                    tr {
                        td { a href={ (base_name) "/versions/" (url_encode(hash)) } { code { (hash) } } }
                        td { (text(row, "published_by")) }
                        td { (text(row, "published_at")) }
                        td {
                            @if is_active { span.badge.COMPLETED { "ACTIVE" } }
                        }
                        td {
                            @if !is_active {
                                form method="POST" action={ (base_name) "/activate" } {
                                    input type="hidden" name="hash" value=(hash);
                                    input type="hidden" name="expected" value=(active.unwrap_or_default());
                                    button type="submit" { "Activate" }
                                }
                            }
                        }
                    }
                }
            }
        }
        div.actions {
            form method="POST" action={ (base_name) "/rollback" } {
                button type="submit" { "Roll back to the previous version" }
            }
        }
        (schedule_card(name))
        h3 { "Activation log" }
        @if moves.is_empty() {
            div.card.empty { "No activation yet." }
        } @else {
            table {
                thead { tr { th { "#" } th { "From" } th { "To" } th { "Actor" } th { "At" } } }
                tbody {
                    @for row in moves.iter().rev() {
                        tr {
                            td { (row.get("seq").map(Value::to_string).unwrap_or_default()) }
                            td { code { (row.get("from").and_then(Value::as_str).unwrap_or("none")) } }
                            td { code { (text(row, "to")) } }
                            td { (text(row, "actor")) }
                            td { (text(row, "activated_at")) }
                        }
                    }
                }
            }
        }
        p { a href="../../stored-dags" { "Back to stored DAGs" } }
    };
    layout(
        &format!("{name} · Stored DAGs · Vantage"),
        &body,
        "../../",
        None,
    )
}

/// `GET ui/stored-dags/{name}/versions/{hash}`.
async fn version(
    Extension(api_state): Extension<HarvestApiState>,
    Path(VersionParams { name, hash }): Path<VersionParams>,
) -> Response {
    match enabled::version(&api_state, &name, &hash).await {
        Ok(version) => render_version(&version).into_response(),
        Err(error) => read_error(&error, "../../../../"),
    }
}

/// One version: its graph and its document.
pub fn render_version(version: &Value) -> Markup {
    let name = text(version, "name");
    let hash = text(version, "hash");
    let document = version.get("document").cloned().unwrap_or(Value::Null);
    let is_active = version
        .get("active")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let body = html! {
        h2 { "Stored DAG: " (name) }
        div.card {
            dl.kv {
                dt { "Hash" } dd { code { (hash) } }
                dt { "Published by" } dd { (text(version, "published_by")) }
                dt { "Published at" } dd { (text(version, "published_at")) }
                dt { "State" } dd { @if is_active { "active" } @else { "not active" } }
            }
        }
        (graph_card(&document.to_string()))
        div.card {
            h3 { "Document" }
            pre { (pretty_json(&document)) }
        }
        p { a href={ "../../" (url_encode(name)) } { "All versions of " (name) } }
    };
    layout(
        &format!("{name} · Stored DAGs · Vantage"),
        &body,
        "../../../../",
        None,
    )
}

/// The redirect back to the versions page from a write below it.
fn back_to(name: &str, flash: &str) -> Response {
    Redirect::to(&format!(
        "../{}?flash={}",
        url_encode(name),
        url_encode(flash)
    ))
    .into_response()
}

/// `POST ui/stored-dags/{name}/activate`. Admin only.
async fn activate(
    Extension(api_state): Extension<HarvestApiState>,
    headers: HeaderMap,
    Path(NameParams { name }): Path<NameParams>,
    Form(form): Form<ActivateForm>,
) -> Response {
    let request = ActivateRequest {
        hash: form.hash,
        expected_active: Some(expected_of(&form.expected)),
    };
    let response = enabled::activate(
        api_state,
        &headers,
        name.clone(),
        Ok(Json(request)),
        UI_ROUTES,
    )
    .await;
    let (status, body) = write_outcome(response).await;
    if !status.is_success() {
        return error_page(status, &refusal(&body), "../../../");
    }
    back_to(&name, &format!("Activated {}.", text(&body, "to")))
}

/// `POST ui/stored-dags/{name}/rollback`. Admin only.
async fn rollback(
    Extension(api_state): Extension<HarvestApiState>,
    headers: HeaderMap,
    Path(NameParams { name }): Path<NameParams>,
) -> Response {
    let response = enabled::rollback(
        api_state,
        &headers,
        name.clone(),
        Ok(Json(RollbackRequest {})),
        UI_ROUTES,
    )
    .await;
    let (status, body) = write_outcome(response).await;
    if !status.is_success() {
        return error_page(status, &refusal(&body), "../../../");
    }
    back_to(&name, &format!("Rolled back to {}.", text(&body, "to")))
}

/// The workflow type of the runs of `name`.
fn workflow_type(name: &str) -> String {
    autumn_harvest::stored_dag::stored_dag_workflow_type(name)
}

/// The schedule card of the versions page: the schedule form, and a link
/// to the schedules of the DAG.
fn schedule_card(name: &str) -> Markup {
    let workflow = workflow_type(name);
    html! {
        div.card {
            h3 { "Schedule" }
            p.subtle {
                "A schedule of " code { (workflow) } " runs the active version at each fire. "
                a href={ "../../schedules?target=" (url_encode(&workflow)) } { "See its schedules" }
                " to pause, resume, trigger or delete one."
            }
            form method="POST" action={ (url_encode(name)) "/schedule" } {
                label {
                    "Expression "
                    input type="text" name="schedule_expr" required placeholder="0 3 * * *"
                        aria-label="Cron expression, or interval:<seconds>";
                }
                " "
                label {
                    "Timezone "
                    input type="text" name="timezone" value="UTC" aria-label="IANA timezone";
                }
                label {
                    "Run input (JSON or YAML)"
                    textarea name="input" rows="4" cols="80" spellcheck="false"
                        aria-label="Run input" { "{}" }
                }
                div.actions { button type="submit" { "Create schedule" } }
            }
        }
    }
}

/// Parse the run input of the schedule form. Empty text is `{}`.
fn parse_input(text: &str) -> Result<Value, String> {
    if text.trim().is_empty() {
        return Ok(Value::Object(serde_json::Map::new()));
    }
    serde_json::from_str::<Value>(text).or_else(|json_error| {
        serde_saphyr::from_str::<Value>(text).map_err(|yaml_error| {
            format!("the run input is neither JSON ({json_error}) nor YAML ({yaml_error})")
        })
    })
}

/// `POST ui/stored-dags/dag/{name}/schedule`. Admin only.
///
/// The form sends the create body of `POST /admin/schedules/workflow` to
/// the create path of the backend. The header `X-Harvest-Source: ui` gives
/// the audit row the source `ui`.
async fn create_schedule(
    Extension(schedule): Extension<ScheduleCreate>,
    headers: HeaderMap,
    Path(NameParams { name }): Path<NameParams>,
    Form(form): Form<ScheduleForm>,
) -> Response {
    let input = match parse_input(&form.input) {
        Ok(input) => input,
        Err(message) => return error_page(StatusCode::BAD_REQUEST, &message, "../../../"),
    };
    let timezone = match form.timezone.trim() {
        "" => "UTC",
        zone => zone,
    };
    let expr = form.schedule_expr.trim();
    let body = serde_json::json!({
        "workflow_name": workflow_type(&name),
        "schedule_expr": expr,
        "timezone": timezone,
        "input": input,
    });
    let mut headers = headers;
    headers.insert(
        autumn_harvest::audit::HEADER_SOURCE,
        axum::http::HeaderValue::from_static(autumn_harvest::audit::SOURCE_UI),
    );
    let (status, answer) = write_outcome(schedule(headers, body).await).await;
    if !status.is_success() {
        return error_page(status, &refusal(&answer), "../../../");
    }
    back_to(
        &name,
        &format!("Scheduled {} at {expr}.", workflow_type(&name)),
    )
}
