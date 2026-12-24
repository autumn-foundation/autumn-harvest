//! The gate list page and the gate lift action.

use super::style::STYLE;
use crate::api::HarvestApiState;
use crate::api::acquire_conn;
use crate::api::map_error;
use autumn_harvest::audit::OP_GATE_LIFT;
use autumn_harvest::audit::SOURCE_UI;
use autumn_harvest::audit::STATUS_SUCCEEDED;
use autumn_harvest::audit::TARGET_GATE;
use autumn_harvest::audit::insert_audit;
use autumn_web::error::AutumnError;
use autumn_web::extract::Path;
use autumn_web::reexports::axum;
use axum::Extension;
use axum::response::IntoResponse as _;
use maud::Markup;
use maud::PreEscaped;
use maud::html;

// ── Admission gates UI (issue #377) ──────────────────────────────────────────

/// The route of the lift form, as its audit row names it.
pub const GATE_LIFT_UI_ROUTE: &str = "POST /ui/admin/gates/{id}/lift";

/// The page of the lift form to go back to, relative to the lift URL.
pub const GATE_LIST_FROM_LIFT: &str = "../../gates";

pub(super) async fn list_gates_ui(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Markup, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;

    let rows = autumn_harvest::admission_gate::db::list_gates(&mut conn)
        .await
        .map_err(map_error)?;

    Ok(render_gates_page(&rows))
}

/// `POST /admin/gates/{id}/lift` — Vantage UI lift action (redirects back to gates list).
pub(super) async fn lift_gate_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<uuid::Uuid>,
) -> axum::response::Response {
    let Ok(pool) = api_state.storage_pool() else {
        return axum::response::Redirect::to("../../admin/gates").into_response();
    };
    let Ok(mut conn) = acquire_conn(pool.default_pool()).await else {
        return axum::response::Redirect::to("../../admin/gates").into_response();
    };

    let id_str = id.to_string();
    if let Ok(Some(_gate)) =
        autumn_harvest::admission_gate::db::lift_gate(&mut conn, id, "ui").await
    {
        if let Ok(fresh) = autumn_harvest::admission_gate::db::load_active_gates(&mut conn).await {
            api_state.gate_cache().refresh(fresh);
        }
        let ar = autumn_harvest::models::NewAuditRecord {
            actor: "ui",
            operation: OP_GATE_LIFT,
            target_type: TARGET_GATE,
            target_id: Some(id_str.as_str()),
            route_or_command: GATE_LIFT_UI_ROUTE,
            request_id: None,
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: None,
            source: SOURCE_UI,
        };
        let _ = insert_audit(&mut conn, &ar).await;
    }

    // Correct relative target from /ui/admin/gates/{id}/lift back to the
    // gates list at /ui/admin/gates.  "../../admin/gates" would resolve to
    // /ui/admin/admin/gates (one "admin" too many).
    axum::response::Redirect::to(GATE_LIST_FROM_LIFT).into_response()
}

/// The gates page of the gates that are not lifted. Both backends render
/// it.
pub fn render_gates_page(rows: &[autumn_harvest::models::AdmissionGateRow]) -> Markup {
    let body = html! {
        h2 { "Admission Gates" }
        p.note {
            "Active gates block new workflow starts. In-flight executions are unaffected. "
            "Use the "
            a href="../../admin/gates" { "management API" }
            " ("
            code { "POST /admin/gates" }
            ", "
            code { "DELETE /admin/gates/{id}" }
            ") to create or lift gates."
        }

        @if rows.iter().all(|r| r.lifted_at.is_some()) {
            div.card.empty { "No active admission gates." }
        }

        @for row in rows.iter().filter(|r| r.lifted_at.is_none()) {
            @let id_str = row.id.to_string();
            @let id_short = &id_str[..8];
            @let now = jiff::Timestamp::now();
            @let is_expired = row.expires_at.is_some_and(|exp| exp <= now);
            div.card {
                div style="display:flex;justify-content:space-between;align-items:center" {
                    div {
                        strong { code { (id_short) } }
                        " "
                        @if is_expired {
                            span.badge style="background:#374151;color:#e2e8f0" { "EXPIRED" }
                        } @else {
                            span.badge.FAILED { "ACTIVE" }
                        }
                        " "
                        span { (row.scope_kind) }
                        @if let Some(ref v) = row.scope_value {
                            " = "
                            code { (v) }
                        }
                    }
                    div style="display:flex;gap:16px;align-items:center" {
                        div style="font-size:12px;color:#94a3b8" {
                            "created by " (row.created_by)
                            " at " (row.created_at.strftime("%Y-%m-%d %H:%M:%S UTC"))
                            @if let Some(exp) = row.expires_at {
                                @if is_expired {
                                    " · expired " (exp.strftime("%Y-%m-%d %H:%M:%S UTC"))
                                } @else {
                                    " · expires " (exp.strftime("%Y-%m-%d %H:%M:%S UTC"))
                                }
                            }
                        }
                        @if !is_expired {
                            form method="POST" action={ "gates/" (id_str) "/lift" }
                                onsubmit="return confirm('Lift this gate?')" {
                                button type="submit"
                                    style="background:#15803d;color:#dcfce7;border:none;border-radius:4px;padding:4px 12px;cursor:pointer;font-size:12px" {
                                    "Lift"
                                }
                            }
                        }
                    }
                }
                @if !row.reason.is_empty() {
                    p style="margin:8px 0 0;color:#e2e8f0" { (row.reason) }
                }
                @if let Some(ref msg) = row.message {
                    p style="margin:4px 0 0;color:#94a3b8;font-size:12px" { (msg) }
                }
            }
        }

        @let lifted: Vec<_> = rows.iter().filter(|r| r.lifted_at.is_some()).collect();
        @if !lifted.is_empty() {
            details style="margin-top:20px" {
                summary style="cursor:pointer;color:#94a3b8" {
                    (lifted.len()) " lifted gate(s)"
                }
                @for row in &lifted {
                    @let id_short = &row.id.to_string()[..8];
                    div.card style="opacity:0.8" {
                        code { (id_short) }
                        " "
                        span.badge.COMPLETED { "LIFTED" }
                        " "
                        (row.scope_kind)
                        @if let Some(ref v) = row.scope_value {
                            " = " code { (v) }
                        }
                        " — " (row.reason)
                    }
                }
            }
        }
    };
    layout_gates("Admission Gates · Vantage", &body)
}

fn layout_gates(title: &str, body: &Markup) -> Markup {
    html! {
        (PreEscaped("<!DOCTYPE html>"))
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width,initial-scale=1";
                title { (title) }
                style { (PreEscaped(STYLE)) }
            }
            body {
                header {
                    h1 {
                        a href="../workflows" { "🔭 Vantage" }
                        span.subtitle { "Harvest dashboard" }
                    }
                    nav {
                        a href="../workflows" { "Workflows" }
                        a href="../workers" { "Workers" }
                        a href="../schedules" { "Schedules" }
                        a href="../dead-letters" { "Dead Letters" }
                        a href="../build-routing" { "Build Routing" }
                        a.active href="gates" { "Gates" }
                    }
                }
                main { (body) }
                footer { "Operational dashboard — autumn-harvest" }
            }
        }
    }
}
