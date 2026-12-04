//! Worker requests, JSON input and URL path helpers.

use super::PATH_SEGMENT_ENCODE_SET;
use super::args::ApiRequest;
use super::error::CliError;
use super::resource_commands::WorkerCommand;
use percent_encoding::utf8_percent_encode;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::Path;

pub fn worker_request(command: &WorkerCommand) -> ApiRequest {
    match command {
        WorkerCommand::Drain {
            worker_id,
            deadline,
            wait: _,
            wait_timeout_secs: _,
        } => {
            let mut body = Map::new();
            if let Some(d) = deadline {
                body.insert("deadline_at".to_string(), json!(d));
            }
            ApiRequest::post(
                format!("/workers/{}/drain", path_segment(worker_id)),
                Some(Value::Object(body)),
            )
        }
        WorkerCommand::DrainPreview {
            queue,
            shard_id,
            status,
            limit,
        } => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(q) = queue {
                params.push(("queue", q.clone()));
            }
            if let Some(s) = shard_id {
                params.push(("shard_id", s.to_string()));
            }
            if let Some(s) = status {
                params.push(("status", s.clone()));
            }
            if let Some(l) = limit {
                params.push(("limit", l.to_string()));
            }
            if params.is_empty() {
                return ApiRequest::get("/workers/drain-preview");
            }
            let qs = params
                .iter()
                .map(|(k, v)| format!("{k}={}", query_encode(v)))
                .collect::<Vec<_>>()
                .join("&");
            ApiRequest::get(format!("/workers/drain-preview?{qs}"))
        }
        WorkerCommand::List {
            queue,
            shard_id,
            status,
            health,
            limit,
        } => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(q) = queue {
                params.push(("queue", q.clone()));
            }
            if let Some(s) = shard_id {
                params.push(("shard_id", s.to_string()));
            }
            if let Some(s) = status {
                params.push(("status", s.clone()));
            }
            if let Some(h) = health {
                params.push(("health", h.clone()));
            }
            if let Some(l) = limit {
                params.push(("limit", l.to_string()));
            }
            if params.is_empty() {
                return ApiRequest::get("/workers");
            }
            let qs = params
                .iter()
                .map(|(k, v)| format!("{k}={}", query_encode(v)))
                .collect::<Vec<_>>()
                .join("&");
            ApiRequest::get(format!("/workers?{qs}"))
        }
        WorkerCommand::Get { worker_id } => {
            ApiRequest::get(format!("/workers/{}", path_segment(worker_id)))
        }
        WorkerCommand::Health => ApiRequest::get("/workers/health"),
    }
}

pub fn parse_json_source(
    inline: Option<&str>,
    file: Option<&Path>,
    label: &'static str,
) -> Result<Option<Value>, CliError> {
    match (inline, file) {
        (Some(_), Some(_)) => Err(CliError::ConflictingJsonSources { label }),
        (Some(raw), None) => serde_json::from_str(raw)
            .map(Some)
            .map_err(|source| CliError::InvalidJson { label, source }),
        (None, Some(path)) => {
            let raw = read_json_file(path, label)?;
            serde_json::from_str(&raw)
                .map(Some)
                .map_err(|source| CliError::InvalidJson { label, source })
        }
        (None, None) => Ok(None),
    }
}

pub fn read_json_file(path: &Path, label: &'static str) -> Result<String, CliError> {
    if path == Path::new("-") {
        let mut input = String::new();
        std::io::stdin()
            .read_to_string(&mut input)
            .map_err(|source| CliError::ReadJson {
                label,
                path: "-".to_string(),
                source,
            })?;
        return Ok(input);
    }

    fs::read_to_string(path).map_err(|source| CliError::ReadJson {
        label,
        path: path.display().to_string(),
        source,
    })
}

pub fn insert_string(body: &mut Map<String, Value>, key: &str, value: Option<&str>) {
    if let Some(value) = value {
        body.insert(key.to_string(), Value::String(value.to_string()));
    }
}

pub fn insert_json(body: &mut Map<String, Value>, key: &str, value: Option<Value>) {
    if let Some(value) = value {
        body.insert(key.to_string(), value);
    }
}

pub fn path_segment(raw: &str) -> String {
    utf8_percent_encode(raw, PATH_SEGMENT_ENCODE_SET).to_string()
}

pub fn path_with_limit(base: &str, limit: Option<(&str, i64)>) -> String {
    let Some((key, value)) = limit else {
        return base.to_string();
    };

    let mut query = BTreeMap::new();
    query.insert(key, value.to_string());
    let query = query
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&");
    format!("{base}?{query}")
}

#[allow(clippy::too_many_arguments)]
pub fn build_handoff_list_path(
    states: &[String],
    workflow_name: Option<&str>,
    execution_id: Option<&str>,
    activity_name: Option<&str>,
    token: Option<&str>,
    shard_id: Option<i32>,
    due_before: Option<&str>,
    updated_before: Option<&str>,
    limit: Option<i64>,
) -> String {
    let mut params: Vec<(&'static str, String)> = Vec::new();
    if !states.is_empty() {
        params.push(("state", states.join(",")));
    }
    if let Some(value) = workflow_name {
        params.push(("workflow_name", value.to_string()));
    }
    if let Some(value) = execution_id {
        params.push(("execution_id", value.to_string()));
    }
    if let Some(value) = activity_name {
        params.push(("activity_name", value.to_string()));
    }
    if let Some(value) = token {
        params.push(("token", value.to_string()));
    }
    if let Some(value) = shard_id {
        params.push(("shard_id", value.to_string()));
    }
    if let Some(value) = due_before {
        params.push(("due_before", value.to_string()));
    }
    if let Some(value) = updated_before {
        params.push(("updated_before", value.to_string()));
    }
    if let Some(value) = limit {
        params.push(("limit", value.to_string()));
    }

    if params.is_empty() {
        return "/admin/external-handoffs".to_string();
    }
    let query = params
        .iter()
        .map(|(key, value)| format!("{key}={}", query_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    format!("/admin/external-handoffs?{query}")
}

#[allow(clippy::too_many_arguments)]
pub fn build_workflow_list_path(
    limit: Option<i64>,
    states: &[String],
    workflow_name: Option<&str>,
    search_attrs: &[String],
    search_attr_filters: &[String],
    owner: Option<&str>,
    no_progress_minutes: Option<i64>,
    include_sleeping: bool,
    history_bloat_min_events: Option<u64>,
    start_source: Option<&str>,
) -> Result<String, CliError> {
    let mut params: Vec<(&'static str, String)> = Vec::new();
    if let Some(value) = limit {
        params.push(("limit", value.to_string()));
    }
    if !states.is_empty() {
        // Use comma-separated values to match the management API's documented
        // canonical form. The server also accepts repeated `state=` params.
        params.push(("state", states.join(",")));
    }
    if let Some(name) = workflow_name {
        params.push(("workflow_name", name.to_string()));
    }
    for raw in search_attrs {
        let (key, value) = raw
            .split_once('=')
            .ok_or_else(|| CliError::InvalidSearchAttr { value: raw.clone() })?;
        params.push(("search_attr", format!("{key}:{value}")));
    }
    // Issue #506: typed comparison/set predicates forwarded verbatim. The server
    // owns validation (op grammar, numeric coercion, top-level-key rule), so the
    // CLI is a thin passthrough and returns the API's `400` message on error.
    for raw in search_attr_filters {
        params.push(("search_attr_filter", raw.clone()));
    }
    if let Some(o) = owner {
        params.push(("owner", o.to_string()));
    }
    if let Some(minutes) = no_progress_minutes {
        params.push(("no_progress_minutes", minutes.to_string()));
    }
    if include_sleeping {
        params.push(("include_sleeping", "true".to_string()));
    }
    // Issue #704: operator early warning for workflow history bloat. A query
    // param DISTINCT from the general-purpose `min_history_events` filter of
    // the server (issue #493, not exposed via this CLI command). See
    // `WorkflowFilters::history_bloat_min_events` in the plugin for why the two
    // must never share a name. The server owns validation (non-numeric/negative
    // → 400), the non-terminal restriction and the size-descending sort. The
    // CLI is a thin passthrough.
    if let Some(value) = history_bloat_min_events {
        params.push(("history_bloat_min_events", value.to_string()));
    }
    // Issue #740: bounded provenance filter. The server owns validation. A
    // value outside the known `StartSource` set / "unknown" returns a 400. So
    // the CLI is a thin passthrough, as `--state` forwards verbatim.
    if let Some(source) = start_source {
        params.push(("start_source", source.to_string()));
    }

    if params.is_empty() {
        return Ok("/workflows".to_string());
    }
    let encoded = params
        .iter()
        .map(|(key, value)| format!("{key}={}", query_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    Ok(format!("/workflows?{encoded}"))
}

#[allow(clippy::too_many_arguments)]
pub fn build_summary_list_path(
    workflow_name: Option<&str>,
    workflow_id: Option<&str>,
    states: &[String],
    completed_after: Option<&str>,
    completed_before: Option<&str>,
    search_attrs: &[String],
    limit: Option<i64>,
    cursor: Option<&str>,
    order: Option<&str>,
) -> Result<String, CliError> {
    let mut params: Vec<(&'static str, String)> = Vec::new();
    if let Some(name) = workflow_name {
        params.push(("workflow_name", name.to_string()));
    }
    if let Some(wid) = workflow_id {
        params.push(("workflow_id", wid.to_string()));
    }
    if !states.is_empty() {
        params.push(("state", states.join(",")));
    }
    if let Some(after) = completed_after {
        params.push(("completed_after", after.to_string()));
    }
    if let Some(before) = completed_before {
        params.push(("completed_before", before.to_string()));
    }
    for raw in search_attrs {
        let (key, value) = raw
            .split_once('=')
            .ok_or_else(|| CliError::InvalidSearchAttr { value: raw.clone() })?;
        params.push(("search_attr", format!("{key}:{value}")));
    }
    if let Some(value) = limit {
        params.push(("limit", value.to_string()));
    }
    if let Some(value) = cursor {
        params.push(("cursor", value.to_string()));
    }
    if let Some(value) = order {
        params.push(("order", value.to_string()));
    }

    if params.is_empty() {
        return Ok("/workflows/summaries".to_string());
    }
    let encoded = params
        .iter()
        .map(|(key, value)| format!("{key}={}", query_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    Ok(format!("/workflows/summaries?{encoded}"))
}

pub fn build_workflow_children_path(
    execution_id: &str,
    statuses: &[String],
    workflow_name: Option<&str>,
    limit: Option<i64>,
    cursor: Option<&str>,
    depth: Option<u8>,
) -> String {
    let mut params: Vec<(&'static str, String)> = Vec::new();
    for status in statuses {
        params.push(("status", status.clone()));
    }
    if let Some(name) = workflow_name {
        params.push(("workflow_name", name.to_string()));
    }
    if let Some(value) = limit {
        params.push(("limit", value.to_string()));
    }
    if let Some(value) = cursor {
        params.push(("cursor", value.to_string()));
    }
    if let Some(value) = depth {
        params.push(("depth", value.to_string()));
    }

    let base = format!("/workflows/{}/children", path_segment(execution_id));
    if params.is_empty() {
        return base;
    }
    let encoded = params
        .iter()
        .map(|(key, value)| format!("{key}={}", query_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    format!("{base}?{encoded}")
}

pub fn encode_query_params(params: &[(&str, String)]) -> String {
    params
        .iter()
        .map(|(key, value)| format!("{key}={}", query_encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

pub fn query_encode(input: &str) -> String {
    // RFC 3986 query-component encoding. We intentionally leave `:` unencoded
    // so the management API sees `search_attr=key:value` as a stable shape.
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~' | b':' | b',') {
            out.push(byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// Clap value-parser for `--idempotency-key` (issue #753).
///
/// Mirrors the server's `Idempotency-Key` header semantics. A present but
/// empty (or whitespace-only) key is rejected up front, not silently
/// degraded. The management API treats an empty `?idempotency_key=` query
/// param as omitted. An intended exactly-once delivery would silently become
/// at-least-once.
pub fn parse_idempotency_key(value: &str) -> Result<String, String> {
    if value.trim().is_empty() {
        return Err(
            "--idempotency-key must not be empty; omit the flag entirely for legacy \
             at-least-once delivery"
                .to_string(),
        );
    }
    Ok(value.to_string())
}
