//! Small render helpers and the page layouts.

use super::style::STYLE;
use super::workflow_list::LiveView;
use jiff::Timestamp;
use maud::Markup;
use maud::PreEscaped;
use maud::html;
use serde_json::Value;
use std::fmt::Write as _;

pub fn kv(key: &str, value: &str, mono: bool) -> Markup {
    html! {
        div.k { (key) }
        @if mono {
            div.v { code { (value) } }
        } @else {
            div.v { (value) }
        }
    }
}

pub fn json_card(title: &str, value: &Value) -> Markup {
    html! {
        div.card {
            h3 { (title) }
            pre { (pretty_json(value)) }
        }
    }
}

pub fn pretty_json(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}

pub fn format_timestamp(ts: Option<Timestamp>) -> String {
    ts.map_or_else(
        || "—".to_string(),
        |ts| ts.strftime("%Y-%m-%d %H:%M:%S UTC").to_string(),
    )
}

pub fn state_badge(state: &str) -> Markup {
    let class = format!("badge {}", badge_class(state));
    let aria = format!("Status: {state}");
    html! {
        span class=(class) aria-label=(aria) role="status" { (state) }
    }
}

pub(super) fn badge_class(state: &str) -> &'static str {
    match state {
        "RUNNING" => "RUNNING",
        "COMPLETED" => "COMPLETED",
        "FAILED" => "FAILED",
        "CANCELLED" => "CANCELLED",
        "TERMINATED" => "TERMINATED",
        _ => "UNKNOWN",
    }
}

pub fn short_id(id: &str) -> String {
    id.chars().take(8).collect::<String>() + "…"
}

pub fn url_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// Escape a string for safe embedding inside a single-quoted JavaScript string literal.
///
/// The value then cannot break out of the surrounding `confirm('...')` or
/// similar inline handler. This prevents XSS via operator-supplied build IDs
/// or queue names.
pub(super) fn js_escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('\'', "\\'")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

/// `base_href` is a plain string prepended to the header nav's own links
/// (`"../"`, `"../../"`, or `""` -- how many directories up the canonical
/// page sits). `html_base` is a real `<base href>` element. It is `None`
/// on every ordinary `GET` page load.
///
/// The two are unrelated. `base_href` never resolves in the browser on its
/// own. Every nav link that uses it is itself parsed relative to the
/// document's OWN url. `html_base` exists for exactly one caller (issue
/// #1687). `render_workflow_detail_page` renders the workflow
/// detail page directly, as a rejected POST's response body. That happens
/// from a URL one path segment below the canonical detail page, such as
/// `/workflows/{id}/signal`. The page's body has many relative links and
/// form actions -- `{id}/signal`, `../workflows`,
/// `../../workflows/{id}/history/export`, pagination hrefs, all of it.
/// Each one is written assuming the document's own url IS the canonical
/// detail page. Serving that body unchanged from one level deeper
/// resolves every one of those wrong (issue #1687).
/// `<base href="..">` there re-establishes the same directory context the
/// canonical url would give. It fixes all of them at once, rather than
/// rewriting each link to be mount-depth-aware.
pub fn layout(title: &str, body: &Markup, base_href: &str, html_base: Option<&str>) -> Markup {
    layout_live(title, body, base_href, html_base, None)
}

/// [`layout`], plus the live-refresh script and its settings (issue #1982).
///
/// The page loads the script from the same origin, with `defer`. The page
/// holds no inline `<script>` element.
pub(super) fn layout_live(
    title: &str,
    body: &Markup,
    base_href: &str,
    html_base: Option<&str>,
    live: Option<&LiveView>,
) -> Markup {
    html! {
        (PreEscaped("<!DOCTYPE html>"))
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width,initial-scale=1";
                @if let Some(base) = html_base {
                    base href=(base);
                }
                title { (title) }
                style { (PreEscaped(STYLE)) }
                @if let Some(live) = live {
                    script src=(live.script_src) defer {}
                }
            }
            body {
                header {
                    h1 {
                        a href={ (base_href) "workflows" } { "🔭 Vantage" }
                        span.subtitle { "Harvest dashboard" }
                    }
                    nav {
                        a.active href={ (base_href) "workflows" } { "Workflows" }
                        a href={ (base_href) "dags" } { "DAGs" }
                        @if cfg!(feature = "stored-dags") {
                            a href={ (base_href) "stored-dags" } { "Stored DAGs" }
                        }
                        a href={ (base_href) "workers" } { "Workers" }
                        a href={ (base_href) "schedules" } { "Schedules" }
                        a href={ (base_href) "dead-letters" } { "Dead Letters" }
                        a href={ (base_href) "build-routing" } { "Build Routing" }
                    }
                }
                main {
                    @if let Some(live) = live {
                        p #live-status .live-status hidden
                            data-live-stream=(live.stream)
                            data-live-self=[live.self_url.as_deref()]
                            data-live-last-event-id=[live.last_event_id]
                            data-live-gap-ms=(live.gap_ms)
                            data-live-poll-ms=(live.poll_ms) {}
                    }
                    (body)
                }
                footer { "Read-only dashboard — autumn-harvest" }
            }
        }
    }
}
