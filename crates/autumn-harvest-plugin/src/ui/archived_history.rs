//! The Vantage markup of an archived history, shared by both backends.
//!
//! Each backend wraps this markup in its own page shell. `store` names the
//! store that retention removes a run from, such as `Postgres`.

use autumn_harvest::history_export::HistoryExportDocument;
use maud::{Markup, html};
use serde_json::Value;

use super::common::{format_timestamp, pretty_json};

/// The archived-history page shows at most this many events.
///
/// An archive holds a whole history and has no pagination. The API route
/// returns every event.
pub const ARCHIVED_HISTORY_UI_EVENT_LIMIT: usize = 1000;

/// The card of a run page whose run is not in `store`. It links to the
/// archive of the run.
///
/// The run page is at `ui/workflows/{id}`, so the link resolves to
/// `ui/workflows/{id}/archived-history`.
pub fn archived_history_hint_card(exec_id: &str, store: &str) -> Markup {
    html! {
        div.card {
            h3 { "Execution not found" }
            p {
                (store) " has no row for execution " code { (exec_id) } ". "
                "Retention deletes a finished run after its retention age."
            }
            a href={ (exec_id) "/archived-history" } { "View archived history" }
        }
    }
}

/// Body of the archived-history page: run metadata, then the event table.
pub fn render_archived_history_body(doc: &HistoryExportDocument, store: &str) -> Markup {
    let optional = |value: Option<&str>| value.unwrap_or("—").to_string();
    html! {
        div.card {
            h2 { "Archived history" }
            p {
                "Read from the history archiver. "
                "Retention archives a run before it deletes the run from " (store) "."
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
