//! The management API wire contract that both backends keep (issue #2489).
//!
//! The Postgres integration tests and the SQLite suite call the same checks.
//! Each harness sends its own requests and seeds its own runs. These checks
//! read only the answer. A new difference between the backends then fails
//! CI, not a review.

// Each test binary uses a different subset of the checks.
#![allow(dead_code)]

use serde_json::Value;

/// One HTTP answer, as a harness reads it.
#[derive(Debug, Clone)]
pub struct Reply {
    /// The status code.
    pub status: u16,
    /// The `Retry-After` header, if any.
    pub retry_after: Option<String>,
    /// The `X-Harvest-Execution-Id` header, if any.
    pub execution_id: Option<String>,
    /// The JSON body. An empty body is `Value::Null`.
    pub body: Value,
}

/// The header that a by-id route sets to the run it resolved.
pub const EXECUTION_ID_HEADER: &str = "x-harvest-execution-id";

// ── GET /workflows/{id}/result ───────────────────────────────────────────────

/// A run that is not terminal answers `204` with `Retry-After: 1` and no body.
pub fn result_is_pending(reply: &Reply) {
    assert_eq!(reply.status, 204, "a running run is not a 200: {reply:?}");
    assert_eq!(reply.retry_after.as_deref(), Some("1"), "{reply:?}");
    assert_eq!(reply.body, Value::Null, "a 204 has no body: {reply:?}");
}

/// A terminal run answers `200` with the compact result. The state is lower
/// case. A completed run carries `output`. A failed run carries `error`.
pub fn result_is_terminal<'a>(reply: &'a Reply, state: &str) -> &'a Value {
    assert_eq!(reply.status, 200, "{reply:?}");
    let body = &reply.body;
    assert_eq!(body["state"], state, "the compact state: {body}");
    assert!(
        body["completed_at"].is_string(),
        "an RFC 3339 completion time: {body}"
    );
    let fields: Vec<&str> = body
        .as_object()
        .map(|fields| fields.keys().map(String::as_str).collect())
        .unwrap_or_default();
    for field in &fields {
        assert!(
            ["state", "output", "error", "completed_at"].contains(field),
            "the compact form has no field '{field}': {body}"
        );
    }
    match state {
        "completed" => assert!(body.get("error").is_none(), "{body}"),
        "failed" | "cancelled" | "timed_out" | "terminated" => {
            assert!(body.get("output").is_none(), "{body}");
            // A run with no stored error has no `error` field.
            assert!(body.get("error").is_none_or(Value::is_string), "{body}");
        }
        other => panic!("not a terminal state: {other}"),
    }
    body
}

/// An unknown run is a `404`, and a bad id is a `400`.
pub fn result_of_unknown_run(unknown: &Reply, bad_id: &Reply) {
    assert_eq!(unknown.status, 404, "{unknown:?}");
    assert_eq!(bad_id.status, 400, "{bad_id:?}");
}

/// A query key that the route does not read is a `400`, as is a bad `wait`.
pub fn result_refuses_a_bad_query(reply: &Reply) {
    assert_eq!(reply.status, 400, "{reply:?}");
}

// ── GET /workflows/{id}/history ──────────────────────────────────────────────

/// The page envelope and the fields of each event.
///
/// A SQLite event written before #2489 has no time, so call this on a run
/// that this build wrote.
pub fn history_page_shape(body: &Value) {
    assert!(body["events"].is_array(), "{body}");
    assert!(body["total_events"].is_u64(), "{body}");
    assert!(
        body["last_event_id"].is_i64(),
        "a number, also when empty: {body}"
    );
    assert!(
        body["next_cursor"].is_null() || body["next_cursor"].is_string(),
        "{body}"
    );
    for event in body["events"].as_array().into_iter().flatten() {
        assert!(event["id"].as_i64().is_some_and(|id| id > 0), "{event}");
        assert!(
            event["event_id"].as_i64().is_some_and(|id| id >= 0),
            "{event}"
        );
        assert!(event["timestamp"].is_string(), "{event}");
        assert!(event["type"].is_string(), "{event}");
        assert!(event["data"].is_object(), "{event}");
    }
}

/// The pages of one cursor walk hold every event once, in order. Return the
/// event types in order.
pub fn history_pages_cover(pages: &[Value], limit: usize, total: u64) -> Vec<String> {
    assert!(pages.len() > 1, "the walk needs more than one page");
    let mut ids = Vec::new();
    let mut types = Vec::new();
    for (index, page) in pages.iter().enumerate() {
        history_page_shape(page);
        let events = page["events"].as_array().unwrap();
        assert!(events.len() <= limit, "page {index}: {page}");
        assert_eq!(page["total_events"], total, "page {index}: {page}");
        let last = index + 1 == pages.len();
        assert_eq!(page["next_cursor"].is_null(), last, "page {index}: {page}");
        if let Some(cursor) = page["next_cursor"].as_str() {
            // The cursor points at the last event of its page.
            assert_eq!(
                Some(cursor.to_owned()),
                events.last().map(|event| event["id"].to_string()),
                "page {index}: {page}"
            );
        }
        for event in events {
            ids.push(event["id"].as_i64().unwrap());
            types.push(event["type"].as_str().unwrap().to_owned());
        }
    }
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]), "{ids:?}");
    assert_eq!(ids.len() as u64, total, "no event is dropped");
    let last_event_id = pages[0]["last_event_id"].as_i64().unwrap();
    assert_eq!(ids.last().copied(), Some(last_event_id));
    types
}

/// A filtered page holds only the asked types. Its totals stay unfiltered.
pub fn history_filter_holds_only(body: &Value, types: &[&str], expected: usize, total: u64) {
    history_page_shape(body);
    let events = body["events"].as_array().unwrap();
    assert_eq!(events.len(), expected, "{body}");
    for event in events {
        assert!(types.contains(&event["type"].as_str().unwrap()), "{event}");
    }
    assert_eq!(body["total_events"], total, "{body}");
}

/// A bad `limit` or `after` is a `400`. An unknown run is a `404`.
pub fn history_refuses(reply: &Reply, status: u16) {
    assert_eq!(reply.status, status, "{reply:?}");
}

// ── GET /workflows/by-id/{workflow_name}/{workflow_id} ───────────────────────

/// A by-id read names the run it resolved, in the header and in the body.
pub fn by_id_names_its_run(reply: &Reply, exec: &str) {
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(reply.execution_id.as_deref(), Some(exec), "{reply:?}");
    assert_eq!(reply.body["execution"]["id"], exec, "{reply:?}");
}

// ── GET /workflows/{id} ──────────────────────────────────────────────────────

/// The describe body carries the Postgres top-level fields.
pub fn describe_shape(body: &Value) {
    for field in ["execution", "history", "external_handoffs"] {
        assert!(!body[field].is_null(), "describe has '{field}': {body}");
    }
    assert!(body.get("parent_id").is_some(), "{body}");
    assert!(body["history_truncated"].is_boolean(), "{body}");
    assert!(body["history_endpoint"].is_string(), "{body}");
    assert!(body["legal_hold"].is_boolean(), "{body}");
    assert!(body["history"].as_array().is_some_and(|h| h.len() <= 100));
}

// ── GET /workflows ───────────────────────────────────────────────────────────

/// A state that no run can have is a `400`, never an empty `200`.
pub fn list_refuses_an_unknown_state(reply: &Reply) {
    assert_eq!(reply.status, 400, "{reply:?}");
}

/// The paged envelope.
pub fn list_envelope_shape(body: &Value) {
    assert!(body["workflows"].is_array(), "{body}");
    assert!(
        body["next_cursor"].is_null() || body["next_cursor"].is_string(),
        "{body}"
    );
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(body["unavailable_shards"], serde_json::json!([]), "{body}");
}

// ── GET /workflows/registered ────────────────────────────────────────────────

/// Each record carries the schema fields, `null` when absent.
pub fn registered_shape(body: &Value) {
    for record in body.as_array().expect("an array") {
        assert!(record["name"].is_string(), "{record}");
        for field in ["input_schema", "output_schema", "error_schema"] {
            assert!(record.get(field).is_some(), "'{field}': {record}");
        }
    }
}

// ── GET /health/live and /health/ready ───────────────────────────────────────

/// Liveness does no I/O and says whether the process drains.
pub fn live_shape(reply: &Reply) {
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(reply.body["alive"], true, "{reply:?}");
    assert!(reply.body["draining"].is_boolean(), "{reply:?}");
}

/// A ready replica says so, with no reasons.
pub fn ready_shape(reply: &Reply) {
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(reply.body["ready"], true, "{reply:?}");
    assert_eq!(reply.body["runtime_ready"], true, "{reply:?}");
    assert_eq!(reply.body["database_reachable"], true, "{reply:?}");
    assert_eq!(reply.body["reasons"], serde_json::json!([]), "{reply:?}");
}

// ── Read routes of issue #2468 ───────────────────────────────────────────────

/// The keys of a JSON object.
fn keys(body: &Value) -> Vec<&str> {
    body.as_object()
        .map(|fields| fields.keys().map(String::as_str).collect())
        .unwrap_or_default()
}

/// `body` has each of `fields`.
fn has_fields(body: &Value, fields: &[&str]) {
    for field in fields {
        assert!(body.get(*field).is_some(), "'{field}' is missing: {body}");
    }
}

/// A complete single-backend read names no unavailable shard.
fn is_complete(body: &Value) {
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(body["unavailable_shards"], serde_json::json!([]), "{body}");
}

/// `GET /workflows/count`: the groups sum to `total`.
pub fn count_shape(body: &Value) {
    has_fields(body, &["as_of", "groups", "total", "truncated"]);
    is_complete(body);
    assert!(body["as_of"].is_string(), "{body}");
    assert!(body["truncated"].is_boolean(), "{body}");
    let groups = body["groups"].as_array().expect("groups");
    let sum: i64 = groups
        .iter()
        .map(|group| group["count"].as_i64().expect("a count"))
        .sum();
    assert_eq!(Some(sum), body["total"].as_i64(), "{body}");
}

/// The count of one group, or zero. `state` and `name` select the group.
pub fn count_of(body: &Value, state: Option<&str>, name: Option<&str>) -> i64 {
    body["groups"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|group| group["state"].as_str() == state && group["workflow_name"].as_str() == name)
        .and_then(|group| group["count"].as_i64())
        .unwrap_or(0)
}

/// `GET /workflows/summaries`: the page envelope and the summary flags.
pub fn summaries_shape(body: &Value) {
    assert!(body["summaries"].is_array(), "{body}");
    assert!(
        body["next_cursor"].is_null() || body["next_cursor"].is_string(),
        "{body}"
    );
    for item in body["summaries"].as_array().into_iter().flatten() {
        assert_eq!(item["summarized"], true, "{item}");
        assert_eq!(item["history_available"], false, "{item}");
    }
}

/// `GET /workflows/registered/{name}/schema`: the record of `name`.
pub fn registered_schema_shape(body: &Value, name: &str) {
    assert_eq!(body["name"], name, "{body}");
    has_fields(body, &["input_schema", "output_schema", "error_schema"]);
}

/// `GET /workflows/registered/{name}/interface`: three sorted lists. Return
/// the names of each list.
pub fn interface_shape(body: &Value) -> [Vec<String>; 3] {
    ["signals", "queries", "updates"].map(|list| {
        let names: Vec<String> = body[list]
            .as_array()
            .unwrap_or_else(|| panic!("'{list}' is a list: {body}"))
            .iter()
            .map(|handler| handler["name"].as_str().expect("a name").to_owned())
            .collect();
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted, "'{list}' is sorted: {body}");
        names
    })
}

/// `GET /workflows/{id}/children`: the page and the fields of each child.
pub fn children_shape(body: &Value) {
    has_fields(body, &["items", "next_cursor"]);
    is_complete(body);
    for child in body["items"].as_array().expect("items") {
        has_fields(
            child,
            &[
                "exec_id",
                "workflow_name",
                "status",
                "started_at",
                "completed_at",
                "error_summary",
                "shard_id",
                "depth",
            ],
        );
        let status = child["status"].as_str().expect("a status");
        assert!(
            status.chars().next().is_some_and(char::is_uppercase) && !status.contains('_'),
            "the status is a label such as Running: {child}"
        );
    }
}

/// The nodes of a lineage subtree. Each node has the Postgres fields.
fn count_nodes(node: &Value) -> usize {
    has_fields(
        node,
        &[
            "execution_id",
            "workflow_name",
            "workflow_id",
            "state",
            "started_at",
            "parent_id",
            "depth",
            "await_mode",
            "children",
        ],
    );
    1 + node["children"]
        .as_array()
        .expect("children")
        .iter()
        .map(count_nodes)
        .sum::<usize>()
}

/// `GET /workflows/{id}/tree`: the report and each node.
pub fn tree_shape(body: &Value) {
    has_fields(
        body,
        &[
            "root",
            "node_count",
            "max_depth_reached",
            "truncated",
            "truncated_parent_ids",
            "limits",
            "retained_summary_parent_ids",
        ],
    );
    is_complete(body);
    let counted = count_nodes(&body["root"]);
    assert_eq!(Some(counted as u64), body["node_count"].as_u64(), "{body}");
}

/// `GET /workflows/{id}/run-chain`: the runs in order, linked forward.
pub fn run_chain_shape(body: &Value) {
    has_fields(body, &["head_unknown", "workflow_id", "runs"]);
    let runs = body["runs"].as_array().expect("runs");
    for (index, run) in runs.iter().enumerate() {
        has_fields(
            run,
            &[
                "exec_id",
                "run_id",
                "sequence",
                "state",
                "started_at",
                "completed_at",
                "outcome",
                "continued_to_exec_id",
            ],
        );
        assert_eq!(run["sequence"], index, "{body}");
        let next = runs.get(index + 1).map(|next| next["exec_id"].clone());
        assert_eq!(
            run["continued_to_exec_id"],
            next.unwrap_or(Value::Null),
            "{body}"
        );
    }
}

/// `GET /workflows/{id}/timeline`: the header, the steps and the rollup.
pub fn timeline_shape(body: &Value) {
    has_fields(
        body,
        &[
            "exec_id",
            "workflow_id",
            "workflow_name",
            "state",
            "steps",
            "rollup",
        ],
    );
    assert!(body["steps"].is_array(), "{body}");
    assert!(!keys(&body["rollup"]).is_empty(), "{body}");
}

/// `GET /workflows/{id}/logs`: the page, its lines and its totals.
pub fn logs_shape(body: &Value) {
    has_fields(
        body,
        &[
            "execution_id",
            "lines",
            "next_cursor",
            "total_lines",
            "truncated",
        ],
    );
    for line in body["lines"].as_array().expect("lines") {
        has_fields(line, &["seq", "level", "message", "occurred_at"]);
        let level = line["level"].as_str().expect("a level");
        assert!(["info", "warn", "error"].contains(&level), "{line}");
    }
}

/// `GET /workflows/{id}/awaitables`: the report header and its awaitables.
pub fn awaitables_shape(body: &Value) {
    has_fields(
        body,
        &[
            "execution_id",
            "workflow_id",
            "workflow_name",
            "state",
            "is_terminal",
            "wait_set",
            "awaitables",
            "truncated",
            "truncated_kinds",
            "category_cap",
        ],
    );
    for awaitable in body["awaitables"].as_array().expect("awaitables") {
        has_fields(awaitable, &["kind"]);
    }
}

/// `GET /workflows/{id}/stack`: every list, also when empty.
pub fn stack_shape(body: &Value) {
    has_fields(
        body,
        &[
            "exec_id",
            "workflow_id",
            "workflow_name",
            "state",
            "is_terminal",
            "pending_activities",
            "pending_external_handoffs",
            "pending_local_activities",
            "pending_timers",
            "pending_signals",
            "buffered_signals",
            "pending_child_workflows",
            "checkpoints_truncated_for_budget",
            "last_event_id",
        ],
    );
    for activity in body["pending_activities"].as_array().expect("activities") {
        has_fields(
            activity,
            &[
                "activity_exec_id",
                "activity_name",
                "queue",
                "scheduled_at",
                "attempt",
                "max_attempts",
                "task_status",
                "heartbeat_details_truncated",
            ],
        );
    }
}

/// `GET /workflows/{id}/history/export`: the document header and events.
pub fn history_export_shape(body: &Value, events: usize) {
    has_fields(
        body,
        &[
            "schema",
            "version",
            "workflow_name",
            "execution_id",
            "shard_id",
            "exported_at",
            "event_count",
            "status",
            "payload_policy",
            "size_limit",
            "events",
        ],
    );
    assert_eq!(body["event_count"], events, "{body}");
    assert_eq!(
        body["events"].as_array().map(Vec::len),
        Some(events),
        "{body}"
    );
}

// ── Pause routes ─────────────────────────────────────────────────────────────

/// The keys of `body` are exactly `fields`, in any order.
fn has_exactly(body: &Value, fields: &[&str]) {
    let mut got = keys(body);
    got.sort_unstable();
    let mut want = fields.to_vec();
    want.sort_unstable();
    assert_eq!(got, want, "{body}");
}

/// `POST /workflows/{id}/pause`: the run state and the pause provenance.
pub fn pause_workflow_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "ok",
            "execution_id",
            "state",
            "reason",
            "actor",
            "newly_paused",
            "paused_at",
        ],
    );
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["state"], "PAUSED", "{body}");
    assert!(body["newly_paused"].is_boolean(), "{body}");
    assert!(body["actor"].is_string(), "{body}");
    assert!(body["paused_at"].is_string(), "an RFC 3339 time: {body}");
}

/// `POST /workflows/{id}/resume`: the run state and the paused seconds.
pub fn resume_workflow_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "ok",
            "execution_id",
            "state",
            "actor",
            "pause_duration_secs",
            "newly_resumed",
        ],
    );
    assert_eq!(body["ok"], true, "{body}");
    assert!(body["pause_duration_secs"].is_f64(), "{body}");
    assert!(body["newly_resumed"].is_boolean(), "{body}");
}

/// The fields of one shard of a pause answer.
const PAUSE_SHARD_FIELDS: &[&str] = &[
    "shard_id",
    "newly_paused",
    "reason",
    "paused_by",
    "paused_at",
    "scope_shard_id",
    "held_task_count",
];

/// The fields of one shard of a resume answer.
const RESUME_SHARD_FIELDS: &[&str] = &[
    "shard_id",
    "newly_resumed",
    "released_task_count",
    "paused_duration_secs",
    "released_reason",
    "released_paused_by",
];

/// A complete pause answer of a queue or an activity type. `name` is the
/// key that names the target.
fn hold_pause_shape(body: &Value, name: &str) {
    has_exactly(
        body,
        &[
            "ok",
            "status",
            name,
            "newly_paused",
            "reason",
            "paused_by",
            "paused_at",
            "scope_shard_id",
            "held_task_count",
            "provenance_uniform",
            "shards",
        ],
    );
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["status"], "complete", "{body}");
    assert!(body["held_task_count"].is_i64(), "{body}");
    assert!(body["paused_at"].is_string(), "{body}");
    let shards = body["shards"].as_array().expect("shards");
    assert!(!shards.is_empty(), "{body}");
    for shard in shards {
        has_exactly(shard, PAUSE_SHARD_FIELDS);
    }
}

/// A complete resume answer of a queue or an activity type.
fn hold_resume_shape(body: &Value, name: &str) {
    has_exactly(
        body,
        &[
            "ok",
            "status",
            name,
            "newly_resumed",
            "released_task_count",
            "paused_duration_secs",
            "released_reason",
            "released_paused_by",
            "provenance_uniform",
            "shards",
        ],
    );
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["status"], "complete", "{body}");
    assert!(body["released_task_count"].is_i64(), "{body}");
    assert!(body["paused_duration_secs"].is_i64(), "{body}");
    for shard in body["shards"].as_array().expect("shards") {
        has_exactly(shard, RESUME_SHARD_FIELDS);
    }
}

/// `POST /admin/queues/{queue_name}/pause`.
pub fn queue_pause_shape(body: &Value) {
    hold_pause_shape(body, "queue_name");
}

/// `POST /admin/queues/{queue_name}/resume`.
pub fn queue_resume_shape(body: &Value) {
    hold_resume_shape(body, "queue_name");
}

/// `POST /activities/{activity_name}/pause`.
pub fn activity_pause_shape(body: &Value) {
    hold_pause_shape(body, "activity_name");
}

/// `POST /activities/{activity_name}/resume`.
pub fn activity_resume_shape(body: &Value) {
    hold_resume_shape(body, "activity_name");
}

/// `GET /admin/queues/paused`: one merged entry per held queue.
pub fn paused_queues_shape(body: &Value) {
    has_exactly(body, &["paused_queues", "status", "unavailable_shards"]);
    is_complete(body);
    for entry in body["paused_queues"].as_array().expect("paused_queues") {
        has_exactly(
            entry,
            &[
                "queue_name",
                "reason",
                "paused_by",
                "paused_at",
                "scope_shard_id",
                "effective_scope",
                "held_task_count",
                "provenance_uniform",
                "shards",
            ],
        );
        for shard in entry["shards"].as_array().expect("shards") {
            has_exactly(
                shard,
                &[
                    "shard_id",
                    "reason",
                    "paused_by",
                    "paused_at",
                    "scope_shard_id",
                    "held_task_count",
                ],
            );
        }
    }
}

// ── POST /workflows/{id}/activities/{activity_exec_id}/retry-now ─────────────

/// The retry-now answer. Only an advanced task names its new
/// `next_retry_at`. A no-op answer has no such key.
pub fn retry_now_shape(body: &Value) {
    let mut fields = vec![
        "ok",
        "execution_id",
        "activity_exec_id",
        "queue",
        "advanced",
        "already_eligible",
    ];
    let advanced = body["advanced"].as_bool().expect("advanced is a bool");
    if advanced {
        fields.push("next_retry_at");
        assert!(body["next_retry_at"].is_string(), "{body}");
    }
    has_exactly(body, &fields);
    assert_eq!(body["ok"], true, "{body}");
    assert!(body["already_eligible"].is_boolean(), "{body}");
    assert!(body["queue"].is_string(), "{body}");
}

// ── Reset, batch operations and DAG retry ────────────────────────────────────

/// `POST /workflows/{id}/reset`: the new run and the cleanup counts.
pub fn reset_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "new_exec_id",
            "reset_from_exec_id",
            "reset_to_event_id",
            "events_carried_over",
            "source_tasks_cancelled",
            "source_timers_removed",
            "source_signals_dropped",
            "source_signals_buffered",
        ],
    );
    assert!(body["new_exec_id"].is_string(), "{body}");
    assert!(body["reset_to_event_id"].is_i64(), "{body}");
    assert!(body["events_carried_over"].is_u64(), "{body}");
}

/// `POST /workflows/{id}/reset?dry_run=true`: the plan of a reset.
pub fn reset_plan_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "reset_to_event_id",
            "events_carried_over",
            "unresolved_side_effects",
            "nearest_valid_before",
            "nearest_valid_after",
            "source_tasks_to_cancel",
            "source_timers_to_remove",
            "source_signals_to_drop",
            "source_signals_to_buffer",
        ],
    );
    assert!(body["unresolved_side_effects"].is_array(), "{body}");
}

/// A reset point inside an open side effect: a `400` with the nearest
/// valid points.
pub fn reset_invalid_point_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "message",
            "last_event_id",
            "reset_to_event_id",
            "unresolved_side_effects",
            "nearest_valid_before",
            "nearest_valid_after",
        ],
    );
    let open = body["unresolved_side_effects"].as_array().expect("open");
    assert!(!open.is_empty(), "{body}");
}

/// `POST /workflows/batch_reset`: one item for each run of the cohort.
pub fn batch_reset_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "status",
            "preview",
            "total",
            "reset_count",
            "skipped_count",
            "items",
        ],
    );
    assert_eq!(body["status"], "complete", "{body}");
    let items = body["items"].as_array().expect("items");
    assert_eq!(body["total"], items.len(), "{body}");
    for item in items {
        assert!(item["exec_id"].is_string(), "{item}");
        assert!(item["outcome"].is_string(), "{item}");
    }
}

/// `POST /workflows/batch_start` with `200`: one result for each item, in
/// item order.
pub fn batch_start_shape(body: &Value) {
    has_exactly(body, &["results"]);
    let results = body["results"].as_array().expect("results");
    for (index, result) in results.iter().enumerate() {
        assert_eq!(result["index"], index, "{body}");
        assert!(result["status"].is_string(), "{body}");
    }
}

/// `POST /workflows/batch_start` with `409`: the items that stopped an
/// atomic batch.
pub fn batch_start_rejected_shape(body: &Value) {
    has_exactly(body, &["message", "rejected"]);
    assert!(body["message"].is_string(), "{body}");
    for item in body["rejected"].as_array().expect("rejected") {
        assert_eq!(item["status"], "rejected", "{body}");
    }
}

/// `GET /batch-operations/{id}`: one batch job.
pub fn batch_job_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "id",
            "action",
            "filter",
            "signal_name",
            "status",
            "total",
            "completed",
            "failed",
            "started_at",
            "completed_at",
            "errors",
            "created_at",
            "created_by",
        ],
    );
    assert!(body["errors"].is_array(), "{body}");
    assert!(body["created_at"].is_string(), "{body}");
}

/// `POST /batch-operations` with `dry_run`: the blast radius of a job.
pub fn batch_preview_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "dry_run",
            "action",
            "filter",
            "matched_count",
            "per_shard",
            "sample",
            "sample_cap",
            "sample_truncated",
            "status",
        ],
    );
    assert_eq!(body["dry_run"], true, "{body}");
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(body["sample_cap"], 100, "{body}");
    for sample in body["sample"].as_array().expect("sample") {
        has_exactly(sample, &["execution_id", "workflow_name", "state"]);
    }
}

/// `POST /dags/{dag_name}/runs/{run_exec_id}/retry`. A dry run has no new
/// run and no carried event count.
pub fn dag_retry_shape(body: &Value, dry_run: bool) {
    let mut fields = vec![
        "dry_run",
        "dag_name",
        "source_run_exec_id",
        "reset_to_event_id",
        "nodes_to_re_execute",
        "nodes_carried_over",
    ];
    if !dry_run {
        fields.extend(["new_run_exec_id", "events_carried_over"]);
    }
    has_exactly(body, &fields);
    assert_eq!(body["dry_run"], dry_run, "{body}");
}

// ── TLS key exchange policy ──────────────────────────────────────────────────

/// A policy as its config value.
fn is_kx_policy(value: &Value) {
    assert!(
        value == "prefer-hybrid" || value == "require-pq",
        "not a key exchange policy: {value}"
    );
}

/// `GET /admin/tls/key-exchange-policy`, and the `tls` key of
/// `GET /admin/config`. `stored` is `null` until an operator stores a
/// policy. A reset keeps the row with a `null` policy.
pub fn tls_policy_view_shape(body: &Value) {
    has_exactly(body, &["key_exchange", "config", "stored", "stats"]);
    is_kx_policy(&body["key_exchange"]);
    is_kx_policy(&body["config"]);
    let stored = &body["stored"];
    if !stored.is_null() {
        has_exactly(stored, &["policy", "revision", "updated_by", "updated_at"]);
        if !stored["policy"].is_null() {
            is_kx_policy(&stored["policy"]);
        }
        assert!(
            stored["revision"]
                .as_u64()
                .is_some_and(|revision| revision > 0),
            "{body}"
        );
        assert!(stored["updated_by"].is_string(), "{body}");
        assert!(stored["updated_at"].is_string(), "{body}");
    }
    has_exactly(&body["stats"], &["post_quantum", "classical", "refused"]);
    for counter in ["post_quantum", "classical", "refused"] {
        assert!(body["stats"][counter].is_u64(), "{body}");
    }
}

/// `PUT` and `DELETE /admin/tls/key-exchange-policy`. A reset has a `null`
/// `new`, and a first change has a `null` `old`.
pub fn tls_policy_change_shape(body: &Value) {
    has_exactly(body, &["old", "new", "revision", "key_exchange"]);
    for side in ["old", "new"] {
        if !body[side].is_null() {
            is_kx_policy(&body[side]);
        }
    }
    assert!(
        body["revision"]
            .as_u64()
            .is_some_and(|revision| revision > 0),
        "{body}"
    );
    is_kx_policy(&body["key_exchange"]);
}

// ── POST /admin/workflows/replay-canary ──────────────────────────────────────

/// `POST /admin/workflows/replay-canary`: the verdict, the counts, the
/// failure details and the summary by workflow type.
pub fn replay_canary_report_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "verdict",
            "sampled",
            "replay_succeeded",
            "replay_failed",
            "details",
            "summary_by_type",
            "truncated",
        ],
    );
    assert!(
        body["verdict"] == "pass" || body["verdict"] == "fail",
        "{body}"
    );
    for count in ["sampled", "replay_succeeded", "replay_failed"] {
        assert!(body[count].is_u64(), "{count}: {body}");
    }
    assert_eq!(
        body["sampled"].as_u64(),
        body["replay_succeeded"]
            .as_u64()
            .zip(body["replay_failed"].as_u64())
            .map(|(succeeded, failed)| succeeded + failed),
        "each sample succeeds or fails: {body}"
    );
    assert!(body["truncated"].is_boolean(), "{body}");
    let details = body["details"].as_array().expect("details is an array");
    assert_eq!(
        Some(details.len() as u64),
        body["replay_failed"].as_u64(),
        "one detail per failure: {body}"
    );
    for detail in details {
        has_exactly(
            detail,
            &[
                "execution_id",
                "workflow_name",
                "kind",
                "expected",
                "actual",
                "event_index",
                "error",
            ],
        );
        assert!(detail["execution_id"].is_string(), "{detail}");
        assert!(detail["workflow_name"].is_string(), "{detail}");
        assert!(detail["error"].is_string(), "{detail}");
    }
    let by_type = body["summary_by_type"]
        .as_object()
        .expect("summary_by_type is an object");
    for summary in by_type.values() {
        has_exactly(summary, &["sampled", "replay_succeeded", "replay_failed"]);
    }
}

/// The audit row of one replay canary. A `fail` verdict is a failed row.
/// The summary names the verdict and each count.
pub fn replay_canary_audit_row(row: &Value, report: &Value) {
    assert_eq!(row["operation"], "workflow.replay_canary", "{row}");
    assert_eq!(row["target_type"], "workflow", "{row}");
    assert!(row["target_id"].is_null(), "{row}");
    let status = if report["verdict"] == "fail" {
        "failed"
    } else {
        "succeeded"
    };
    assert_eq!(row["status"], status, "{row}");
    let verdict = if report["verdict"] == "fail" {
        "Fail"
    } else {
        "Pass"
    };
    let summary = format!(
        "verdict={verdict}, sampled={}, succeeded={}, failed={}, truncated={}",
        report["sampled"], report["replay_succeeded"], report["replay_failed"], report["truncated"]
    );
    assert_eq!(row["error_summary"], summary.as_str(), "{row}");
}

// ── GET /admin/canary ────────────────────────────────────────────────────────

/// `GET /admin/canary`: the status, the staleness window and one probe per
/// queue and shard, sorted. A probe with no success has no age and no
/// round trip, and it is stale.
pub fn canary_report_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "status",
            "as_of",
            "staleness_window_secs",
            "probes",
            "unavailable_shards",
        ],
    );
    assert!(
        ["complete", "partial", "unavailable"].contains(&body["status"].as_str().unwrap_or("")),
        "{body}"
    );
    assert!(body["as_of"].is_string(), "{body}");
    assert!(body["staleness_window_secs"].is_i64(), "{body}");
    let probes = body["probes"].as_array().expect("probes is an array");
    for probe in probes {
        has_exactly(
            probe,
            &[
                "queue",
                "shard",
                "last_success_at",
                "age_of_last_success_secs",
                "last_roundtrip_ms",
                "success_count",
                "failure_count",
                "stale",
            ],
        );
        assert!(probe["queue"].is_string(), "{probe}");
        assert!(probe["shard"].is_i64(), "{probe}");
        assert!(probe["success_count"].is_i64(), "{probe}");
        assert!(probe["failure_count"].is_i64(), "{probe}");
        assert!(probe["stale"].is_boolean(), "{probe}");
        if probe["last_success_at"].is_null() {
            assert!(probe["age_of_last_success_secs"].is_null(), "{probe}");
            assert!(probe["last_roundtrip_ms"].is_null(), "{probe}");
            assert_eq!(probe["stale"], true, "{probe}");
        } else {
            assert!(probe["last_success_at"].is_string(), "{probe}");
            assert!(probe["age_of_last_success_secs"].is_i64(), "{probe}");
            assert!(probe["last_roundtrip_ms"].is_i64(), "{probe}");
        }
    }
    let order: Vec<(&str, i64)> = probes
        .iter()
        .map(|probe| {
            (
                probe["queue"].as_str().unwrap_or(""),
                probe["shard"].as_i64().unwrap_or(0),
            )
        })
        .collect();
    let mut sorted = order.clone();
    sorted.sort_unstable();
    assert_eq!(order, sorted, "the probes are sorted: {body}");
    for shard in body["unavailable_shards"]
        .as_array()
        .expect("unavailable_shards is an array")
    {
        has_exactly(shard, &["shard_id", "reason"]);
    }
}

// ── GET /admin/history/exports ───────────────────────────────────────────────

/// `GET /admin/history/exports`: the status, the echoed filters, one export
/// document per run, the failures and the shard coverage. The status reads
/// `partial` exactly when a shard is unavailable or a run failed.
pub fn history_batch_export_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "status",
            "observed_at",
            "payload_policy",
            "filters",
            "exports",
            "failures",
            "shard_coverage",
        ],
    );
    assert!(body["observed_at"].is_string(), "{body}");
    assert!(
        ["full", "redacted"].contains(&body["payload_policy"].as_str().unwrap_or("")),
        "{body}"
    );
    has_exactly(
        &body["filters"],
        &[
            "workflow_name",
            "states",
            "updated_after",
            "updated_before",
            "shard_id",
            "limit",
            "max_bytes",
        ],
    );
    assert!(body["filters"]["states"].is_array(), "{body}");
    assert!(body["filters"]["limit"].is_u64(), "{body}");
    assert!(body["filters"]["max_bytes"].is_u64(), "{body}");
    for export in body["exports"].as_array().expect("exports is an array") {
        let events = export["event_count"]
            .as_u64()
            .and_then(|count| usize::try_from(count).ok())
            .expect("event_count is a count");
        history_export_shape(export, events);
        assert_eq!(export["payload_policy"], body["payload_policy"], "{body}");
    }
    let failures = body["failures"].as_array().expect("failures is an array");
    for failure in failures {
        has_exactly(
            failure,
            &[
                "execution_id",
                "shard_id",
                "reason",
                "actual_bytes",
                "max_bytes",
            ],
        );
        assert!(failure["shard_id"].is_i64(), "{failure}");
        assert!(failure["reason"].is_string(), "{failure}");
    }
    let coverage = &body["shard_coverage"];
    has_exactly(
        coverage,
        &["inspected_shards", "matched_shards", "unavailable_shards"],
    );
    assert!(coverage["inspected_shards"].is_array(), "{body}");
    assert!(coverage["matched_shards"].is_array(), "{body}");
    let unavailable = coverage["unavailable_shards"]
        .as_array()
        .expect("unavailable_shards is an array");
    for shard in unavailable {
        has_exactly(shard, &["shard_id", "reason"]);
    }
    let partial = !unavailable.is_empty() || !failures.is_empty();
    assert_eq!(
        body["status"],
        if partial { "partial" } else { "complete" },
        "{body}"
    );
}

// ── GET /admin/history/export-sample ─────────────────────────────────────────

/// `GET /admin/history/export-sample`: the batch export fields, the echoed
/// sample filters and the coverage manifest of the bundle.
///
/// The manifest counts the exported documents per type, and names each one.
/// Its status reads `complete` exactly when no shard is unavailable.
pub fn sample_manifest_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "status",
            "observed_at",
            "payload_policy",
            "filters",
            "manifest",
            "exports",
            "failures",
            "shard_coverage",
        ],
    );
    has_exactly(
        &body["filters"],
        &[
            "workflow_name",
            "states",
            "per_workflow",
            "order",
            "shard_id",
            "max_bytes",
        ],
    );
    assert!(body["filters"]["per_workflow"].is_u64(), "{body}");
    assert!(
        ["oldest", "newest"].contains(&body["filters"]["order"].as_str().unwrap_or("")),
        "{body}"
    );
    let manifest = &body["manifest"];
    has_exactly(
        manifest,
        &[
            "generated_at",
            "status",
            "states",
            "per_workflow",
            "sampled_total",
            "in_flight_total",
            "unavailable_shards",
            "inspected_shards",
            "truncated_by_size",
            "export_failures",
        ],
    );
    assert_eq!(manifest["states"], body["filters"]["states"], "{body}");
    sample_manifest_counts(body);
    sample_manifest_coverage(body);
    let batch = serde_json::json!({
        "status": body["status"],
        "observed_at": body["observed_at"],
        "payload_policy": body["payload_policy"],
        "filters": {
            "workflow_name": body["filters"]["workflow_name"],
            "states": body["filters"]["states"],
            "updated_after": null,
            "updated_before": null,
            "shard_id": body["filters"]["shard_id"],
            "limit": 0,
            "max_bytes": body["filters"]["max_bytes"],
        },
        "exports": body["exports"],
        "failures": body["failures"],
        "shard_coverage": body["shard_coverage"],
    });
    history_batch_export_shape(&batch);
}

/// The manifest counts each exported document once, under its type, and
/// counts each failure.
fn sample_manifest_counts(body: &Value) {
    let manifest = &body["manifest"];
    let exports = body["exports"].as_array().expect("exports is an array");
    let mut sampled = 0;
    let mut in_flight = 0;
    for entry in manifest["per_workflow"].as_array().expect("per_workflow") {
        has_exactly(
            entry,
            &[
                "workflow_name",
                "sampled",
                "in_flight_total",
                "sampled_execution_ids",
            ],
        );
        let ids = entry["sampled_execution_ids"].as_array().expect("ids");
        assert_eq!(entry["sampled"], ids.len(), "{entry}");
        for id in ids {
            assert!(
                exports.iter().any(|export| export["execution_id"] == *id
                    && export["workflow_name"] == entry["workflow_name"]),
                "a named run has a document: {body}"
            );
        }
        sampled += entry["sampled"].as_u64().expect("sampled");
        in_flight += entry["in_flight_total"].as_u64().expect("in_flight_total");
    }
    assert_eq!(manifest["sampled_total"], sampled, "{body}");
    assert_eq!(manifest["in_flight_total"], in_flight, "{body}");
    assert_eq!(manifest["sampled_total"], exports.len(), "{body}");
    assert_eq!(
        manifest["export_failures"],
        body["failures"].as_array().expect("failures").len(),
        "{body}"
    );
}

/// The manifest names the inspected and the unavailable shards of the body,
/// and its status follows from them.
fn sample_manifest_coverage(body: &Value) {
    let manifest = &body["manifest"];
    let unavailable = body["shard_coverage"]["unavailable_shards"]
        .as_array()
        .expect("unavailable_shards");
    assert_eq!(
        manifest["unavailable_shards"].as_array().map(Vec::len),
        Some(unavailable.len()),
        "{body}"
    );
    assert_eq!(
        manifest["inspected_shards"], body["shard_coverage"]["inspected_shards"],
        "{body}"
    );
    let status = if unavailable.is_empty() {
        "complete"
    } else if manifest["inspected_shards"] == serde_json::json!([]) {
        "unavailable"
    } else {
        "partial"
    };
    assert_eq!(manifest["status"], status, "{body}");
}

// ── GET /workflows/{id}/archived-history ─────────────────────────────────────

/// `GET /workflows/{id}/archived-history`: the export document that
/// retention archived for `exec`, with `events` events.
///
/// The keys are the required keys of an export document. An optional key
/// appears only with a value, and the check allows each one.
pub fn archived_history_shape(body: &Value, exec: &str, events: usize) {
    const REQUIRED: &[&str] = &[
        "schema",
        "version",
        "workflow_name",
        "execution_id",
        "shard_id",
        "exported_at",
        "event_count",
        "status",
        "payload_policy",
        "size_limit",
        "events",
    ];
    const OPTIONAL: &[&str] = &[
        "workflow_id",
        "queue_name",
        "context_headers",
        "execution_timeout",
        "deadline_at",
        "parent_execution_id",
        "start_provenance",
        "tenant",
    ];
    for key in keys(body) {
        assert!(
            REQUIRED.contains(&key) || OPTIONAL.contains(&key),
            "unexpected key {key}: {body}"
        );
    }
    history_export_shape(body, events);
    assert_eq!(body["schema"], "autumn-harvest.history-export", "{body}");
    assert_eq!(body["execution_id"], exec, "{body}");
    assert_eq!(body["payload_policy"], "full", "{body}");
    assert!(body["status"]["state"].is_string(), "{body}");
    assert!(body["status"]["terminal"].is_boolean(), "{body}");
    has_fields(
        &body["size_limit"],
        &[
            "max_bytes",
            "actual_bytes",
            "truncated",
            "truncation_behavior",
        ],
    );
}

// ── GET and PATCH /admin/workflow-types/{workflow_name}/run-defaults ─────────

/// The ten run-default fields. Each one is a number or `null`.
const RUN_DEFAULT_FIELDS: &[&str] = &[
    "sla_secs",
    "execution_timeout_secs",
    "chain_execution_timeout_secs",
    "concurrency_limit",
    "quota_max_active_executions",
    "quota_max_history_bytes",
    "quota_max_dead_letters",
    "retry_max_attempts",
    "retry_initial_interval_ms",
    "retry_max_interval_ms",
];

/// One set of run-default fields, as `code` and `effective` hold them.
fn run_default_fields_shape(fields: &Value) {
    has_exactly(fields, RUN_DEFAULT_FIELDS);
    for field in RUN_DEFAULT_FIELDS {
        let value = &fields[*field];
        assert!(value.is_null() || value.is_u64(), "{field}: {fields}");
    }
}

/// A shard that a pass could not reach.
fn unavailable_shards_shape(shards: &Value) {
    for shard in shards.as_array().expect("unavailable_shards is an array") {
        has_exactly(shard, &["shard_id", "reason"]);
        assert!(shard["shard_id"].is_i64(), "{shard}");
        assert!(shard["reason"].is_string(), "{shard}");
    }
}

/// `GET /admin/workflow-types/{workflow_name}/run-defaults`: the code, the
/// stored override or `null`, and the effective values. A `GET` carries no
/// pass report.
pub fn run_defaults_view_shape(body: &Value, workflow_name: &str) {
    has_exactly(body, &["workflow_name", "code", "override", "effective"]);
    run_defaults_body_shape(body, workflow_name);
}

/// The fields that a `GET` and a `PATCH` share.
fn run_defaults_body_shape(body: &Value, workflow_name: &str) {
    assert_eq!(body["workflow_name"], workflow_name, "{body}");
    run_default_fields_shape(&body["code"]);
    run_default_fields_shape(&body["effective"]);
    let stored = &body["override"];
    if !stored.is_null() {
        let mut keys: Vec<&str> = RUN_DEFAULT_FIELDS.to_vec();
        keys.extend(["reason", "updated_by", "updated_at"]);
        has_exactly(stored, &keys);
        for field in RUN_DEFAULT_FIELDS {
            let value = &stored[*field];
            assert!(value.is_null() || value.is_u64(), "{field}: {stored}");
        }
        assert!(
            stored["reason"].is_null() || stored["reason"].is_string(),
            "{stored}"
        );
        assert!(stored["updated_by"].is_string(), "{stored}");
        assert!(stored["updated_at"].is_string(), "{stored}");
    }
}

/// `PATCH /admin/workflow-types/{workflow_name}/run-defaults`: the view,
/// with `recompute` when the request asked for one and `concurrency_raise`
/// when it can change the limit of a type with a policy.
pub fn run_defaults_patch_shape(body: &Value, workflow_name: &str) {
    for key in keys(body) {
        assert!(
            [
                "workflow_name",
                "code",
                "override",
                "effective",
                "recompute",
                "concurrency_raise",
            ]
            .contains(&key),
            "unexpected key {key}: {body}"
        );
    }
    run_defaults_body_shape(body, workflow_name);
    if let Some(recompute) = body.get("recompute") {
        has_exactly(
            recompute,
            &["moved_runs", "unavailable_shards", "superseded"],
        );
        assert!(recompute["moved_runs"].is_u64(), "{recompute}");
        assert!(recompute["superseded"].is_boolean(), "{recompute}");
        unavailable_shards_shape(&recompute["unavailable_shards"]);
    }
    if let Some(raise) = body.get("concurrency_raise") {
        has_exactly(raise, &["raised_tasks", "unavailable_shards", "superseded"]);
        assert!(raise["raised_tasks"].is_u64(), "{raise}");
        assert!(raise["superseded"].is_boolean(), "{raise}");
        unavailable_shards_shape(&raise["unavailable_shards"]);
    }
}

// ── The run-default overrides in the admin reads ─────────────────────────────

/// One stored run-default override: the ten fields, the reason, the actor
/// and the time of the last change.
fn stored_run_default_shape(stored: &Value, extra: &[&str]) {
    let mut fields: Vec<&str> = RUN_DEFAULT_FIELDS.to_vec();
    fields.extend(["reason", "updated_by", "updated_at"]);
    fields.extend(extra);
    has_exactly(stored, &fields);
    for field in RUN_DEFAULT_FIELDS {
        let value = &stored[*field];
        assert!(value.is_null() || value.is_u64(), "{field}: {stored}");
    }
    assert!(
        stored["reason"].is_null() || stored["reason"].is_string(),
        "{stored}"
    );
    assert!(stored["updated_by"].is_string(), "{stored}");
    assert!(stored["updated_at"].is_string(), "{stored}");
}

/// `GET /admin/overrides`: the schedule, run-default and activity default
/// overrides, and the shards that the route could not read.
pub fn overrides_view_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "schedule_overrides",
            "run_default_overrides",
            "activity_default_overrides",
            "unavailable_shards",
        ],
    );
    for entry in body["schedule_overrides"]
        .as_array()
        .expect("schedule_overrides is an array")
    {
        has_exactly(
            entry,
            &[
                "shard_ids",
                "kind",
                "name",
                "fields",
                "reason",
                "updated_by",
                "created_at",
                "updated_at",
            ],
        );
        assert!(entry["shard_ids"].is_array(), "{entry}");
        assert!(entry["fields"].is_object(), "{entry}");
    }
    let names: Vec<&str> = body["run_default_overrides"]
        .as_array()
        .expect("run_default_overrides is an array")
        .iter()
        .map(|entry| {
            stored_run_default_shape(entry, &["workflow_name"]);
            entry["workflow_name"].as_str().expect("a workflow name")
        })
        .collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(names, sorted, "the list is by workflow name: {body}");
    let names: Vec<&str> = body["activity_default_overrides"]
        .as_array()
        .expect("activity_default_overrides is an array")
        .iter()
        .map(|entry| {
            stored_activity_default_shape(entry, &["activity_name"]);
            entry["activity_name"].as_str().expect("an activity name")
        })
        .collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(names, sorted, "the list is by activity name: {body}");
    unavailable_shards_shape(&body["unavailable_shards"]);
}

/// The `overrides` counts of `GET /admin/config`.
pub fn override_counts_shape(counts: &Value) {
    let fields = [
        "schedule_overrides",
        "run_default_overrides",
        "activity_default_overrides",
        "unavailable_shards",
    ];
    has_exactly(counts, &fields);
    for field in fields {
        assert!(counts[field].is_u64(), "{field}: {counts}");
    }
}

/// The three quota caps. Each one is a number or `null`.
fn quota_caps_shape(caps: &Value, extra: &[&str]) {
    let fields = [
        "max_active_executions",
        "max_history_bytes",
        "max_dead_letters",
    ];
    let mut keys = fields.to_vec();
    keys.extend(extra);
    has_exactly(caps, &keys);
    for field in fields {
        assert!(
            caps[field].is_null() || caps[field].is_u64(),
            "{field}: {caps}"
        );
    }
}

/// The `limits`, `code_limits` and `override` of one quota entry.
fn quota_limit_fields_shape(entry: &Value) {
    quota_caps_shape(&entry["limits"], &[]);
    quota_caps_shape(&entry["code_limits"], &[]);
    let named = &entry["override"];
    if !named.is_null() {
        quota_caps_shape(named, &["applies", "reason", "updated_by", "updated_at"]);
        assert!(named["applies"].is_boolean(), "{named}");
        for field in ["reason", "updated_by", "updated_at"] {
            assert!(
                named[field].is_null() || named[field].is_string(),
                "{field}: {named}"
            );
        }
    }
}

/// `GET /admin/quotas`: the usage of each key, each type with a cap, and
/// where the overrides came from.
pub fn quotas_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "quotas",
            "workflow_types",
            "override_source",
            "status",
            "unavailable_shards",
        ],
    );
    assert!(
        ["table", "cache"].contains(&body["override_source"].as_str().unwrap_or("")),
        "{body}"
    );
    assert!(body["status"].is_string(), "{body}");
    unavailable_shards_shape(&body["unavailable_shards"]);
    for entry in body["quotas"].as_array().expect("quotas is an array") {
        has_exactly(
            entry,
            &[
                "workflow_name",
                "quota_key",
                "usage",
                "limits",
                "code_limits",
                "override",
                "shards",
            ],
        );
        has_exactly(
            &entry["usage"],
            &["active_executions", "history_bytes", "dead_letters"],
        );
        for shard in entry["shards"].as_array().expect("shards is an array") {
            has_exactly(
                shard,
                &[
                    "shard_id",
                    "active_executions",
                    "history_bytes",
                    "dead_letters",
                ],
            );
        }
        quota_limit_fields_shape(entry);
    }
    for entry in body["workflow_types"]
        .as_array()
        .expect("workflow_types is an array")
    {
        has_exactly(
            entry,
            &["workflow_name", "limits", "code_limits", "override"],
        );
        quota_limit_fields_shape(entry);
    }
}

/// `GET /admin/concurrency`: one group per key and task type. A type with
/// a policy on a `workflow` group reports its code, override and effective
/// limits.
pub fn concurrency_shape(body: &Value) {
    for group in body.as_array().expect("an array of groups") {
        has_exactly(
            group,
            &[
                "key",
                "task_type",
                "max_concurrent",
                "in_flight",
                "pending",
                "workflows",
            ],
        );
        for field in ["max_concurrent", "in_flight", "pending"] {
            assert!(group[field].is_i64(), "{field}: {group}");
        }
        for entry in group["workflows"].as_array().expect("workflows") {
            if entry.get("code_limit").is_some() {
                has_exactly(
                    entry,
                    &[
                        "workflow_name",
                        "on_conflict",
                        "code_limit",
                        "override_limit",
                        "effective_limit",
                    ],
                );
                assert!(entry["code_limit"].is_u64(), "{entry}");
                assert!(entry["effective_limit"].is_u64(), "{entry}");
                assert!(
                    entry["override_limit"].is_null() || entry["override_limit"].is_u64(),
                    "{entry}"
                );
            } else {
                has_exactly(entry, &["workflow_name", "on_conflict"]);
            }
        }
    }
}

// ── GET and PATCH /admin/activity-types/{activity_name}/defaults ─────────────

/// The eight activity default fields. Each one is a number or `null`.
const ACTIVITY_DEFAULT_FIELDS: &[&str] = &[
    "retry_max_attempts",
    "retry_initial_interval_ms",
    "retry_max_interval_ms",
    "start_to_close_ms",
    "heartbeat_timeout_ms",
    "schedule_to_start_ms",
    "schedule_to_close_ms",
    "max_concurrent",
];

/// One set of activity default fields, as `code` and `effective` hold them.
fn activity_default_fields_shape(fields: &Value) {
    has_exactly(fields, ACTIVITY_DEFAULT_FIELDS);
    for field in ACTIVITY_DEFAULT_FIELDS {
        let value = &fields[*field];
        assert!(value.is_null() || value.is_u64(), "{field}: {fields}");
    }
}

/// One stored activity default override: the eight fields, the reason, the
/// actor and the time of the last change.
fn stored_activity_default_shape(stored: &Value, extra: &[&str]) {
    let mut fields: Vec<&str> = ACTIVITY_DEFAULT_FIELDS.to_vec();
    fields.extend(["reason", "updated_by", "updated_at"]);
    fields.extend(extra);
    has_exactly(stored, &fields);
    for field in ACTIVITY_DEFAULT_FIELDS {
        let value = &stored[*field];
        assert!(value.is_null() || value.is_u64(), "{field}: {stored}");
    }
    assert!(
        stored["reason"].is_null() || stored["reason"].is_string(),
        "{stored}"
    );
    assert!(stored["updated_by"].is_string(), "{stored}");
    assert!(stored["updated_at"].is_string(), "{stored}");
}

/// The fields that a `GET` and a `PATCH` of the activity defaults share.
fn activity_defaults_body_shape(body: &Value, activity_name: &str) {
    assert_eq!(body["activity_name"], activity_name, "{body}");
    assert!(body["local"].is_boolean(), "{body}");
    activity_default_fields_shape(&body["code"]);
    activity_default_fields_shape(&body["effective"]);
    let stored = &body["override"];
    if !stored.is_null() {
        stored_activity_default_shape(stored, &[]);
    }
}

/// `GET /admin/activity-types/{activity_name}/defaults`: the code values,
/// the stored override or `null`, and the effective values. A `GET` carries
/// no cap rewrite.
pub fn activity_defaults_view_shape(body: &Value, activity_name: &str) {
    has_exactly(
        body,
        &["activity_name", "local", "code", "override", "effective"],
    );
    activity_defaults_body_shape(body, activity_name);
}

/// `PATCH /admin/activity-types/{activity_name}/defaults`: the view, with
/// `cap_rewrite` when the request can change the cap of a remote activity
/// with a code cap.
pub fn activity_defaults_patch_shape(body: &Value, activity_name: &str) {
    for key in keys(body) {
        assert!(
            [
                "activity_name",
                "local",
                "code",
                "override",
                "effective",
                "cap_rewrite",
            ]
            .contains(&key),
            "unexpected key {key}: {body}"
        );
    }
    activity_defaults_body_shape(body, activity_name);
    if let Some(rewrite) = body.get("cap_rewrite") {
        has_exactly(
            rewrite,
            &[
                "rewritten_tasks",
                "unresolved_tasks",
                "unavailable_shards",
                "superseded",
            ],
        );
        assert!(rewrite["rewritten_tasks"].is_u64(), "{rewrite}");
        assert!(rewrite["unresolved_tasks"].is_u64(), "{rewrite}");
        assert!(rewrite["superseded"].is_boolean(), "{rewrite}");
        unavailable_shards_shape(&rewrite["unavailable_shards"]);
    }
}

// ── SSE frames of the stream routes ──────────────────────────────────────────

/// One SSE frame, as a harness reads it from a stream body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseFrame {
    /// The `id:` field, if any.
    pub id: Option<String>,
    /// The `event:` field, if any.
    pub event: Option<String>,
    /// The `data:` lines, joined with a newline.
    pub data: String,
}

/// Read one SSE block. A keepalive comment alone is no frame.
pub fn parse_sse_frame(block: &str) -> Option<SseFrame> {
    let mut frame = SseFrame {
        id: None,
        event: None,
        data: String::new(),
    };
    let mut data_lines = Vec::new();
    let mut has_field = false;
    for line in block.split('\n') {
        let line = line.trim_end_matches('\r');
        if let Some(v) = line.strip_prefix("id:") {
            frame.id = Some(v.trim().to_owned());
            has_field = true;
        } else if let Some(v) = line.strip_prefix("event:") {
            frame.event = Some(v.trim().to_owned());
            has_field = true;
        } else if let Some(v) = line.strip_prefix("data:") {
            data_lines.push(v.strip_prefix(' ').unwrap_or(v).to_owned());
            has_field = true;
        }
    }
    frame.data = data_lines.join("\n");
    has_field.then_some(frame)
}

/// Read every frame of an SSE body.
pub fn sse_frames(body: &str) -> Vec<SseFrame> {
    body.split("\n\n").filter_map(parse_sse_frame).collect()
}

/// The data of a frame, which is one line of JSON.
fn frame_json(frame: &SseFrame) -> Value {
    assert!(!frame.data.contains('\n'), "one data line: {frame:?}");
    serde_json::from_str(&frame.data).unwrap_or_else(|e| panic!("JSON data ({e}): {frame:?}"))
}

/// A `stream-end` or `end` reason: a lower-case state with hyphens.
fn is_end_reason(reason: &str) -> bool {
    !reason.is_empty() && reason.chars().all(|c| c.is_ascii_lowercase() || c == '-')
}

/// A `progress` frame of `GET /workflows/{id}/stream`. Its `id:` is the
/// `seq`, and its data is the chunk as published, with no envelope.
pub fn progress_frame_shape(frame: &SseFrame) -> (u64, Value) {
    assert_eq!(frame.event.as_deref(), Some("progress"), "{frame:?}");
    let seq = frame
        .id
        .as_deref()
        .and_then(|id| id.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("the id is the u64 seq: {frame:?}"));
    (seq, frame_json(frame))
}

/// An `activity` frame of `GET /workflows/{id}/stream`. It has no `id:`, so
/// it never moves the `seq` of the workflow chunks. Its data holds the
/// activity envelope and the chunk under `data`.
pub fn activity_frame_shape(frame: &SseFrame) -> Value {
    assert_eq!(frame.event.as_deref(), Some("activity"), "{frame:?}");
    assert_eq!(frame.id, None, "an activity frame has no id: {frame:?}");
    let data = frame_json(frame);
    has_exactly(&data, &["_harvest_activity", "data"]);
    has_exactly(
        &data["_harvest_activity"],
        &["activity_id", "activity_type", "attempt", "index"],
    );
    let envelope = &data["_harvest_activity"];
    assert!(envelope["activity_id"].is_string(), "{data}");
    assert!(envelope["activity_type"].is_string(), "{data}");
    assert!(envelope["attempt"].is_u64(), "{data}");
    assert!(envelope["index"].is_u64(), "{data}");
    data
}

/// A `progress` frame of `GET /workflows/{id}/stream/durable`. Its `id:` is
/// the stored offset, and its data is the stored chunk.
pub fn durable_progress_frame_shape(frame: &SseFrame) -> (i64, Value) {
    assert_eq!(frame.event.as_deref(), Some("progress"), "{frame:?}");
    let offset = frame
        .id
        .as_deref()
        .and_then(|id| id.parse::<i64>().ok())
        .unwrap_or_else(|| panic!("the id is the i64 offset: {frame:?}"));
    assert!(offset >= 0, "an offset is not negative: {frame:?}");
    (offset, frame_json(frame))
}

/// The `end` frame of a progress stream: no `id:`, and data with the reason
/// only. The reason is the terminal state, or `deleted` for a purged run.
pub fn progress_end_frame_shape(frame: &SseFrame, reason: &str) {
    assert_eq!(frame.event.as_deref(), Some("end"), "{frame:?}");
    assert_eq!(frame.id, None, "an end frame has no id: {frame:?}");
    let data = frame_json(frame);
    has_exactly(&data, &["reason"]);
    assert_eq!(data["reason"], reason, "{frame:?}");
    assert!(is_end_reason(reason), "{reason}");
}

/// The last frame of a progress stream whose wake source closed: a dropped
/// `LISTEN` connection on Postgres, a stopped driver on SQLite. It has no
/// `id:`, and the client connects again.
pub fn listen_closed_frame_shape(frame: &SseFrame) {
    assert_eq!(frame.event.as_deref(), Some("error"), "{frame:?}");
    assert_eq!(frame.id, None, "an error frame has no id: {frame:?}");
    assert_eq!(
        frame_json(frame),
        serde_json::json!({"error": "listen_connection_closed"}),
        "{frame:?}"
    );
}

/// One event frame of `GET /executions/{exec_id}/events/stream`. Its `id:`
/// is the `event_id`, its `event:` is the event type, and its data is the
/// inner payload, never the stored envelope.
pub fn event_frame_shape(frame: &SseFrame) -> (i32, String) {
    let event = frame
        .event
        .clone()
        .unwrap_or_else(|| panic!("an event frame names its type: {frame:?}"));
    assert!(
        event.starts_with(|c: char| c.is_ascii_uppercase())
            && event.chars().all(|c| c.is_ascii_alphanumeric()),
        "the event is a type name: {frame:?}"
    );
    let event_id = frame
        .id
        .as_deref()
        .and_then(|id| id.parse::<i32>().ok())
        .unwrap_or_else(|| panic!("the id is the i32 event_id: {frame:?}"));
    let data = frame_json(frame);
    assert!(
        !(data.get("type") == Some(&Value::String(event.clone())) && data.get("data").is_some()),
        "the data is the inner payload, not the envelope: {frame:?}"
    );
    (event_id, event)
}

/// The `stream-end` frame of the execution event stream. Its `id:` is the
/// last `event_id` the stream knows, or empty. Its data holds the reason,
/// the run and the raw state.
pub fn stream_end_frame_shape(frame: &SseFrame, exec: &str) -> String {
    assert_eq!(frame.event.as_deref(), Some("stream-end"), "{frame:?}");
    let id = frame
        .id
        .as_deref()
        .unwrap_or_else(|| panic!("a stream-end frame has an id line: {frame:?}"));
    assert!(
        id.is_empty() || id.parse::<i32>().is_ok(),
        "the id is an event_id or empty: {frame:?}"
    );
    let data = frame_json(frame);
    has_exactly(&data, &["reason", "execution_id", "state"]);
    assert_eq!(data["execution_id"], exec, "{frame:?}");
    let reason = data["reason"].as_str().unwrap_or_default().to_owned();
    assert!(is_end_reason(&reason), "{frame:?}");
    assert_eq!(
        data["state"],
        reason.to_uppercase().replace('-', "_"),
        "the state is the raw form of the reason: {frame:?}"
    );
    reason
}

/// The `400` body of `GET /executions/{exec_id}/events/stream` for a
/// `Last-Event-ID` that is not an `event_id`: not a number, out of the
/// `i32` range or negative.
pub fn invalid_last_event_id_body_shape(body: &Value) {
    has_exactly(body, &["error", "message"]);
    assert_eq!(body["error"], "invalid_last_event_id", "{body}");
    assert!(body["message"].is_string(), "{body}");
}

/// The `409` body of `GET /executions/{exec_id}/events/stream` for a client
/// more than the buffer depth behind. Returns `drop_after_event_id`, the
/// last row that the backfill read.
pub fn slow_consumer_body_shape(body: &Value) -> i64 {
    has_exactly(body, &["error", "drop_after_event_id"]);
    assert_eq!(body["error"], "slow_consumer", "{body}");
    body["drop_after_event_id"]
        .as_i64()
        .unwrap_or_else(|| panic!("an event_id: {body}"))
}

/// A `changed` frame of `GET /workflows/changes/stream`. It has no `id:`,
/// names no run and holds only the count of notifications.
pub fn changed_frame_shape(frame: &SseFrame) -> u64 {
    assert_eq!(frame.event.as_deref(), Some("changed"), "{frame:?}");
    assert_eq!(frame.id, None, "a changed frame has no id: {frame:?}");
    let data = frame_json(frame);
    has_exactly(&data, &["notifications"]);
    let count = data["notifications"]
        .as_u64()
        .unwrap_or_else(|| panic!("a count: {frame:?}"));
    assert!(count >= 1, "a frame counts at least one change: {frame:?}");
    count
}

/// The last frame of a change stream whose listener closed. The client
/// connects again.
pub fn change_stream_error_shape(frame: &SseFrame) {
    assert_eq!(frame.event.as_deref(), Some("stream-error"), "{frame:?}");
    assert_eq!(
        frame_json(frame),
        serde_json::json!({"error": "listener_closed", "retry": true}),
        "{frame:?}"
    );
}

// ── GET and POST /admin/completion-triggers ──────────────────────────────────

/// One completion trigger, as the list holds it and as a create returns it.
///
/// Each column of the Postgres row is a field. `queue_name` and `condition`
/// are `null` when the trigger has none. Returns the trigger id.
pub fn completion_trigger_view_shape(body: &Value) -> String {
    has_exactly(
        body,
        &[
            "id",
            "source_workflow_name",
            "terminal_states",
            "target_workflow_name",
            "input_mapping",
            "queue_name",
            "is_static",
            "created_at",
            "updated_at",
            "condition",
        ],
    );
    let id = body["id"].as_str().unwrap_or_default();
    assert!(uuid::Uuid::parse_str(id).is_ok(), "a UUID id: {body}");
    assert!(body["source_workflow_name"].is_string(), "{body}");
    assert!(body["target_workflow_name"].is_string(), "{body}");
    let states = body["terminal_states"]
        .as_array()
        .unwrap_or_else(|| panic!("a list of states: {body}"));
    assert!(states.iter().all(Value::is_string), "{body}");
    assert!(body["input_mapping"]["type"].is_string(), "{body}");
    assert!(
        body["queue_name"].is_null() || body["queue_name"].is_string(),
        "{body}"
    );
    assert!(body["is_static"].is_boolean(), "{body}");
    for field in ["created_at", "updated_at"] {
        let time = body[field].as_str().unwrap_or_default();
        assert!(
            time.parse::<jiff::Timestamp>().is_ok(),
            "{field} is an RFC 3339 time: {body}"
        );
    }
    assert!(
        body["condition"].is_null() || body["condition"]["type"].is_string(),
        "{body}"
    );
    id.to_owned()
}

// ── Completion-callback targets ──────────────────────────────────────────────

/// A refused callback target: `422`, with the error, the URL and the
/// reason. A start, a live fork and a rerun answer the same way.
pub fn callback_target_rejected_shape(reply: &Reply, url: &str) {
    assert_eq!(reply.status, 422, "{reply:?}");
    let body = &reply.body;
    has_exactly(body, &["error", "url", "rejection"]);
    assert_eq!(
        body["error"], "completion callback target rejected",
        "{body}"
    );
    assert_eq!(body["url"], url, "{body}");
    assert!(
        body["rejection"]["code"].is_string(),
        "the reason carries a code: {body}"
    );
}

/// A start with a list of targets that does not decode: `400`, with the
/// error and the decode message.
pub fn malformed_callbacks_shape(reply: &Reply) {
    assert_eq!(reply.status, 400, "{reply:?}");
    let body = &reply.body;
    has_exactly(body, &["error", "message"]);
    assert_eq!(body["error"], "malformed completion_callbacks", "{body}");
    assert!(body["message"].is_string(), "{body}");
}

/// A fork or a rerun of a run whose stored targets do not decode: `400`.
/// The message names the column.
pub fn unparseable_stored_callbacks_shape(reply: &Reply) {
    assert_eq!(reply.status, 400, "{reply:?}");
    assert!(
        reply.body.to_string().contains("completion_callbacks"),
        "{reply:?}"
    );
}

// ── GET /workflows/{id}/completion-deliveries and the redrive ────────────────

/// One completion delivery, as the list holds it.
///
/// `last_status`, `last_error` and `delivered_at` are absent, not `null`,
/// when the row has none. Returns the delivery id.
pub fn completion_delivery_shape(body: &Value) -> String {
    let required = [
        "delivery_id",
        "callback_index",
        "target_url",
        "terminal_state",
        "state",
        "attempt",
        "max_attempts",
        "next_attempt_at",
        "created_at",
    ];
    let optional = ["last_status", "last_error", "delivered_at"];
    has_fields(body, &required);
    for key in keys(body) {
        assert!(
            required.contains(&key) || optional.contains(&key),
            "an unknown field {key}: {body}"
        );
    }
    for field in optional {
        assert!(
            body.get(field).is_none_or(|value| !value.is_null()),
            "{field} is absent, not null: {body}"
        );
    }
    let id = body["delivery_id"].as_str().unwrap_or_default();
    assert!(uuid::Uuid::parse_str(id).is_ok(), "a UUID id: {body}");
    for field in ["callback_index", "attempt", "max_attempts"] {
        assert!(body[field].is_i64(), "{field} is an integer: {body}");
    }
    for field in ["target_url", "terminal_state"] {
        assert!(body[field].is_string(), "{field} is a string: {body}");
    }
    let state = body["state"].as_str().unwrap_or_default();
    assert!(
        ["PENDING", "INFLIGHT", "DELIVERED", "FAILED"].contains(&state),
        "a delivery state: {body}"
    );
    for field in ["next_attempt_at", "created_at", "delivered_at"] {
        if let Some(time) = body.get(field) {
            assert!(
                time.as_str()
                    .unwrap_or_default()
                    .parse::<jiff::Timestamp>()
                    .is_ok(),
                "{field} is an RFC 3339 time: {body}"
            );
        }
    }
    if let Some(status) = body.get("last_status") {
        assert!(status.is_i64(), "{body}");
    }
    if let Some(error) = body.get("last_error") {
        assert!(error.is_string(), "{body}");
    }
    id.to_owned()
}

/// A redrive answer. `outcome` is `redriven` with `202`, or `not_failed`
/// with `200` and the current state of the row.
pub fn redrive_response_shape(reply: &Reply, exec: &str, delivery_id: &str, outcome: &str) {
    let body = &reply.body;
    match outcome {
        "redriven" => {
            assert_eq!(reply.status, 202, "{reply:?}");
            has_exactly(body, &["ok", "execution_id", "delivery_id", "outcome"]);
            assert_eq!(body["ok"], true, "{body}");
        }
        "not_failed" => {
            assert_eq!(reply.status, 200, "{reply:?}");
            has_exactly(
                body,
                &[
                    "ok",
                    "execution_id",
                    "delivery_id",
                    "outcome",
                    "current_state",
                ],
            );
            assert_eq!(body["ok"], false, "{body}");
            assert!(body["current_state"].is_string(), "{body}");
        }
        other => panic!("no redrive answer has the outcome {other}"),
    }
    assert_eq!(body["outcome"], outcome, "{body}");
    assert_eq!(body["execution_id"], exec, "{body}");
    assert_eq!(body["delivery_id"], delivery_id, "{body}");
}

/// A redrive of a delivery that the run does not have: `404`, with the
/// Postgres text.
pub fn redrive_unknown_delivery_shape(reply: &Reply, delivery_id: &str) {
    assert_eq!(reply.status, 404, "{reply:?}");
    assert!(
        reply
            .body
            .to_string()
            .contains(&format!("unknown delivery_id: {delivery_id}")),
        "{reply:?}"
    );
}

// ── GET /workflows/{id}/diagnose ─────────────────────────────────────────────

/// A diagnosis answer. A terminal run carries `terminal_outcome` and no
/// `blocked_on`. Any other run carries a typed `blocked_on` and no outcome.
/// Returns the `blocked_on` type, or `terminal`.
pub fn diagnose_response_shape(body: &Value) -> String {
    has_fields(
        body,
        &[
            "execution_id",
            "workflow_id",
            "workflow_name",
            "state",
            "health",
            "summary",
            "last_event_age_seconds",
            "contributing_reason_codes",
            "wait_set",
        ],
    );
    let fields: Vec<&str> = body
        .as_object()
        .map(|fields| fields.keys().map(String::as_str).collect())
        .unwrap_or_default();
    for field in &fields {
        assert!(
            [
                "execution_id",
                "workflow_id",
                "workflow_name",
                "state",
                "health",
                "blocked_on",
                "summary",
                "last_event_age_seconds",
                "last_event_at",
                "terminal_outcome",
                "contributing_reason_codes",
                "wait_set",
                "wait_set_reason",
            ]
            .contains(field),
            "a diagnosis has no field '{field}': {body}"
        );
    }
    let health = body["health"].as_str().expect("health is a string");
    assert!(
        [
            "healthy",
            "degraded",
            "stalled",
            "blocked_external",
            "terminal"
        ]
        .contains(&health),
        "an unknown health '{health}': {body}"
    );
    assert!(
        body["summary"].is_string(),
        "the summary is a string: {body}"
    );
    assert!(
        body["last_event_age_seconds"].is_null() || body["last_event_age_seconds"].is_f64(),
        "the event age is a number or null: {body}"
    );
    if let Some(at) = body.get("last_event_at") {
        assert!(
            at.as_str()
                .unwrap_or_default()
                .parse::<jiff::Timestamp>()
                .is_ok(),
            "last_event_at is an RFC 3339 time: {body}"
        );
    }
    for code in body["contributing_reason_codes"]
        .as_array()
        .expect("contributing_reason_codes is a list")
    {
        assert!(code.is_string(), "a reason code is a string: {body}");
    }
    let wait_set = body["wait_set"].as_str().expect("wait_set is a string");
    assert!(
        ["replayed", "history_only", "not_consulted"].contains(&wait_set),
        "an unknown wait_set '{wait_set}': {body}"
    );
    if let Some(reason) = body.get("wait_set_reason") {
        assert!(reason.is_string(), "{body}");
        assert_eq!(
            wait_set, "history_only",
            "only a degraded wait set has a reason: {body}"
        );
    }
    if health == "terminal" {
        assert!(body.get("blocked_on").is_none(), "{body}");
        let outcome = &body["terminal_outcome"];
        assert_eq!(outcome["state"], body["state"], "{body}");
        return "terminal".to_owned();
    }
    assert!(body.get("terminal_outcome").is_none(), "{body}");
    body["blocked_on"]["type"]
        .as_str()
        .unwrap_or_else(|| panic!("a live run carries a typed blocked_on: {body}"))
        .to_owned()
}

// ── GET /workers and the worker routes ──────────────────────────────────────

/// The fields of one worker row, in name order.
pub const WORKER_ROW_FIELDS: &[&str] = &[
    "active_task_ids",
    "build_id",
    "deployment_name",
    "drain_deadline_at",
    "health",
    "host",
    "in_flight_count",
    "in_use_sessions",
    "labels",
    "last_heartbeat_at",
    "max_concurrency",
    "max_concurrent_sessions",
    "queues",
    "shard_assignments",
    "started_at",
    "status",
    "version",
    "worker_id",
];

/// Whether `value` is an RFC 3339 time.
fn is_time(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|raw| raw.parse::<jiff::Timestamp>().is_ok())
}

/// One row of `GET /workers` or the body of `GET /workers/{id}`.
pub fn worker_row_shape(row: &Value) {
    let object = row.as_object().expect("a worker row is an object");
    let mut fields: Vec<&str> = object.keys().map(String::as_str).collect();
    fields.sort_unstable();
    assert_eq!(fields, WORKER_ROW_FIELDS, "{row}");
    assert!(row["worker_id"].is_string(), "{row}");
    assert!(is_time(&row["started_at"]), "{row}");
    assert!(is_time(&row["last_heartbeat_at"]), "{row}");
    assert!(row["queues"].is_array(), "{row}");
    for shard in row["shard_assignments"]
        .as_array()
        .expect("shard_assignments is a list")
    {
        assert!(shard.is_i64(), "a shard id is a number: {row}");
    }
    for field in [
        "max_concurrency",
        "in_flight_count",
        "max_concurrent_sessions",
        "in_use_sessions",
    ] {
        assert!(row[field].is_i64(), "{field} is a number: {row}");
    }
    assert!(row["host"].is_string(), "{row}");
    assert!(row["build_id"].is_string(), "{row}");
    assert!(row["labels"].is_object(), "{row}");
    assert!(
        ["Active", "Draining", "Stopped"].contains(&row["status"].as_str().unwrap_or_default()),
        "{row}"
    );
    assert!(
        ["healthy", "stale"].contains(&row["health"].as_str().unwrap_or_default()),
        "{row}"
    );
    assert!(
        row["drain_deadline_at"].is_null() || is_time(&row["drain_deadline_at"]),
        "{row}"
    );
    assert!(row["active_task_ids"].is_array(), "{row}");
}

/// The body of `GET /workers/health` on a complete fan-out.
pub fn fleet_health_shape(body: &Value) {
    for field in ["healthy", "stale", "draining"] {
        assert!(body[field].is_u64(), "{field} is a count: {body}");
    }
    assert!(body["by_queue"].is_object(), "{body}");
    assert!(body["by_shard"].is_object(), "{body}");
    assert!(body["status"].is_string(), "{body}");
    assert!(body["unavailable_shards"].is_array(), "{body}");
}

/// The body of `POST /workers/{id}/drain` for a worker that exists.
pub fn drain_response_shape(body: &Value) {
    let object = body.as_object().expect("a drain answer is an object");
    let mut fields: Vec<&str> = object.keys().map(String::as_str).collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "drain_deadline_at",
            "in_flight_count",
            "outcome",
            "shard_ids",
            "unavailable_shards",
            "worker_id",
        ],
        "{body}"
    );
    assert!(
        [
            "accepted",
            "already_draining",
            "already_stopped",
            "stale_worker",
            "not_found"
        ]
        .contains(&body["outcome"].as_str().unwrap_or_default()),
        "{body}"
    );
    assert!(body["in_flight_count"].is_i64(), "{body}");
    assert!(body["shard_ids"].is_array(), "{body}");
    assert!(body["unavailable_shards"].is_array(), "{body}");
}

/// One item of `GET /workers/drain-preview`.
pub fn drain_preview_item_shape(item: &Value) {
    let object = item.as_object().expect("a preview item is an object");
    let mut fields: Vec<&str> = object.keys().map(String::as_str).collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "health",
            "in_flight_count",
            "queues",
            "shard_ids",
            "status",
            "worker_id"
        ],
        "{item}"
    );
    assert!(item["queues"].is_array(), "{item}");
    assert!(item["shard_ids"].is_array(), "{item}");
}

/// One row of `GET /workers/{id}/pinned`.
pub fn pinned_row_shape(row: &Value) {
    let object = row.as_object().expect("a pinned row is an object");
    let mut fields: Vec<&str> = object.keys().map(String::as_str).collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "execution_id",
            "queue_name",
            "started_at",
            "state",
            "sticky_until",
            "workflow_id",
            "workflow_name",
        ],
        "{row}"
    );
    assert!(is_time(&row["started_at"]), "{row}");
    assert!(is_time(&row["sticky_until"]), "{row}");
    for field in [
        "execution_id",
        "workflow_name",
        "workflow_id",
        "state",
        "queue_name",
    ] {
        assert!(row[field].is_string(), "{field} is a string: {row}");
    }
}

// ── GET /admin/shards/health ─────────────────────────────────────────────────

/// The fields of one row of `GET /admin/shards/health`, sorted.
const SHARD_HEALTH_ROW_FIELDS: [&str; 16] = [
    "active_worker_count",
    "blocking_reasons",
    "candidate",
    "dlq",
    "error_summary",
    "last_health_sample_time",
    "queue_depth",
    "reachable",
    "readiness",
    "reason_codes",
    "roles",
    "scheduler",
    "schema",
    "shard_id",
    "stale_worker_count",
    "worker_coverage",
];

/// The body of `GET /admin/shards/health`: the five top-level fields of the
/// Postgres contract, and one row per shard in ascending shard order.
pub fn shard_health_shape(body: &Value) {
    let object = body.as_object().expect("a health report is an object");
    let mut fields: Vec<&str> = object.keys().map(String::as_str).collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "candidate_shard",
            "freshness_window_secs",
            "observed_at",
            "overall_readiness",
            "shards",
        ],
        "{body}"
    );
    assert!(is_time(&body["observed_at"]), "{body}");
    assert!(body["freshness_window_secs"].is_u64(), "{body}");
    let readiness = ["ready", "degraded", "unavailable"];
    assert!(
        readiness.contains(&body["overall_readiness"].as_str().unwrap_or_default()),
        "{body}"
    );
    let rows = body["shards"].as_array().expect("shards is a list");
    let ids: Vec<i64> = rows
        .iter()
        .filter_map(|row| row["shard_id"].as_i64())
        .collect();
    assert_eq!(ids.len(), rows.len(), "each row names its shard: {body}");
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]), "{body}");
    for row in rows {
        let object = row.as_object().expect("a shard row is an object");
        let mut fields: Vec<&str> = object.keys().map(String::as_str).collect();
        fields.sort_unstable();
        assert_eq!(fields, SHARD_HEALTH_ROW_FIELDS, "{row}");
        assert!(
            readiness.contains(&row["readiness"].as_str().unwrap_or_default()),
            "{row}"
        );
        for field in ["schema", "scheduler", "queue_depth", "dlq"] {
            assert!(row[field].is_object(), "{field} is an object: {row}");
        }
        assert!(row["schema"]["ready"].is_boolean(), "{row}");
        assert!(row["scheduler"]["ready"].is_boolean(), "{row}");
        assert!(row["queue_depth"]["total_pending"].is_i64(), "{row}");
        assert!(row["queue_depth"]["by_queue"].is_object(), "{row}");
        for field in [
            "roles",
            "worker_coverage",
            "reason_codes",
            "blocking_reasons",
        ] {
            assert!(row[field].is_array(), "{field} is a list: {row}");
        }
    }
}

// ── GET /admin/status ────────────────────────────────────────────────────────

/// The five subsystem blocks of `GET /admin/status`, in their stable order,
/// each with the fields of its headline numbers.
const STATUS_SUBSYSTEMS: [(&str, &[&str]); 5] = [
    (
        "workers",
        &[
            "active",
            "draining",
            "outliers",
            "outliers_total",
            "total",
            "unhealthy",
        ],
    ),
    ("shards", &["degraded", "ready", "unavailable"]),
    ("dead_letters", &["newest_entry_age_secs", "total"]),
    ("queues", &["max_backlog", "max_backlog_queue"]),
    ("stalled_workflows", &["count"]),
];

/// The body of `GET /admin/status`: the four top-level fields, and the five
/// subsystem blocks in their stable order. A block names a drill-down path
/// only when it is not healthy. The top-level verdict is the worst block.
pub fn admin_status_shape(body: &Value) {
    has_exactly(
        body,
        &["as_of", "status", "subsystems", "unavailable_shards"],
    );
    assert!(is_time(&body["as_of"]), "{body}");
    let rank = |status: &Value| match status.as_str() {
        Some("healthy") => 0,
        Some("degraded") => 1,
        Some("critical") => 2,
        other => panic!("unknown verdict {other:?}: {body}"),
    };
    let blocks = body["subsystems"].as_array().expect("subsystems is a list");
    assert_eq!(blocks.len(), STATUS_SUBSYSTEMS.len(), "{body}");
    for (block, (name, metrics)) in blocks.iter().zip(STATUS_SUBSYSTEMS) {
        let mut fields = vec!["drill_down", "name", "reason_codes", "status"];
        fields.extend_from_slice(metrics);
        has_exactly(block, &fields);
        assert_eq!(block["name"], name, "{body}");
        let healthy = rank(&block["status"]) == 0;
        assert_eq!(block["drill_down"].is_null(), healthy, "{block}");
        assert!(
            block["reason_codes"]
                .as_array()
                .is_some_and(|codes| codes.iter().all(Value::is_string)),
            "{block}"
        );
    }
    let worst = blocks
        .iter()
        .map(|block| rank(&block["status"]))
        .max()
        .unwrap_or(0);
    assert_eq!(rank(&body["status"]), worst, "{body}");
    for shard in body["unavailable_shards"]
        .as_array()
        .expect("unavailable_shards is a list")
    {
        has_exactly(shard, &["reason", "shard_id"]);
        assert!(shard["shard_id"].is_i64(), "{shard}");
    }
}

// ── Activity list ────────────────────────────────────────────────────────────

/// The fields of one entry of the activity list. A held entry and a free
/// entry carry the same keys.
const ACTIVITY_ENTRY_FIELDS: &[&str] = &[
    "activity_name",
    "registered",
    "queue_name",
    "is_local",
    "paused",
    "effective_scope",
    "paused_at",
    "paused_reason",
    "paused_actor",
    "scope_shard_id",
    "held_task_count",
    "provenance_uniform",
    "shards",
];

/// One entry of the activity list. An unregistered entry has no queue and
/// no local flag.
pub fn activity_entry_shape(entry: &Value) {
    has_exactly(entry, ACTIVITY_ENTRY_FIELDS);
    assert!(entry["activity_name"].is_string(), "{entry}");
    assert!(entry["paused"].is_boolean(), "{entry}");
    assert!(entry["held_task_count"].is_i64(), "{entry}");
    assert!(entry["shards"].is_array(), "{entry}");
    if entry["registered"] == true {
        assert!(entry["queue_name"].is_string(), "{entry}");
        assert!(entry["is_local"].is_boolean(), "{entry}");
    } else {
        assert!(entry["queue_name"].is_null(), "{entry}");
        assert!(entry["is_local"].is_null(), "{entry}");
    }
    if entry["paused"] == true {
        assert!(entry["paused_at"].is_string(), "{entry}");
        assert!(entry["effective_scope"].is_string(), "{entry}");
    } else {
        assert!(entry["paused_at"].is_null(), "{entry}");
        assert_eq!(entry["shards"], serde_json::json!([]), "{entry}");
    }
}

/// `GET /activities`: the entries in name order and the read status.
/// Return the names.
pub fn activity_list_shape(body: &Value) -> Vec<String> {
    has_exactly(body, &["activities", "status", "unavailable_shards"]);
    is_complete(body);
    let names: Vec<String> = body["activities"]
        .as_array()
        .expect("activities")
        .iter()
        .map(|entry| {
            activity_entry_shape(entry);
            entry["activity_name"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted, "the list is in name order: {body}");
    names
}

/// `GET /activities/{activity_name}`: one entry and the read status.
pub fn activity_read_shape(body: &Value) {
    has_exactly(body, &["activity", "status", "unavailable_shards"]);
    is_complete(body);
    activity_entry_shape(&body["activity"]);
}

// ── External handoffs ────────────────────────────────────────────────────────

/// One handoff: the token, its run and activity, its paths and the
/// redacted payload summary. No raw payload is in it.
pub fn external_handoff_shape(item: &Value) {
    has_exactly(
        item,
        &[
            "token",
            "workflow",
            "activity",
            "state",
            "created_at",
            "updated_at",
            "deadline_at",
            "complete_path",
            "fail_path",
            "heartbeat_path",
            "payloads",
        ],
    );
    has_exactly(
        &item["workflow"],
        &["execution_id", "workflow_id", "workflow_name", "shard_id"],
    );
    has_exactly(&item["activity"], &["activity_id", "activity_name"]);
    has_exactly(&item["payloads"], &["redacted", "summary"]);
    assert_eq!(item["payloads"]["redacted"], true, "{item}");
    for time in ["created_at", "updated_at", "deadline_at"] {
        assert!(item[time].is_string(), "{time}: {item}");
    }
    let token = item["token"].as_str().expect("token");
    for (path, verb) in [
        ("complete_path", "complete"),
        ("fail_path", "fail"),
        ("heartbeat_path", "heartbeat"),
    ] {
        assert_eq!(
            item[path],
            format!("/activities/external/{token}/{verb}"),
            "{item}"
        );
    }
}

/// The shard coverage of a handoff read.
fn handoff_coverage_shape(body: &Value) {
    has_exactly(
        &body["shard_coverage"],
        &["inspected_shards", "matched_shards", "unavailable_shards"],
    );
}

/// `GET /admin/external-handoffs`: the status, the items and the coverage.
pub fn external_handoff_list_shape(body: &Value) {
    has_exactly(body, &["status", "items", "shard_coverage"]);
    handoff_coverage_shape(body);
    for item in body["items"].as_array().expect("items") {
        external_handoff_shape(item);
    }
}

/// `GET /admin/external-handoffs/{token}`: the status, the item and the
/// coverage.
pub fn external_handoff_detail_shape(body: &Value) {
    has_exactly(body, &["status", "item", "shard_coverage"]);
    handoff_coverage_shape(body);
    external_handoff_shape(&body["item"]);
}

/// The answer of a token route: whether this call settled the handoff, the
/// outcome and the stored state.
pub fn external_ack_shape(body: &Value) {
    has_exactly(body, &["ok", "newly_resolved", "status", "current_state"]);
    assert_eq!(body["ok"], true, "{body}");
    assert!(body["newly_resolved"].is_boolean(), "{body}");
    assert!(body["status"].is_string(), "{body}");
    assert!(body["current_state"].is_string(), "{body}");
}

// ── Circuits and rate limits ─────────────────────────────────────────────────

/// The fields of one circuit breaker snapshot.
const CIRCUIT_FIELDS: &[&str] = &[
    "activity_name",
    "state",
    "forced_open",
    "last_trip",
    "rolling_failure_count",
    "time_until_probe_secs",
    "failure_threshold",
    "window_secs",
    "cooldown_secs",
    "open_mode",
];

/// `GET /admin/circuits/{activity_name}` and the force routes.
pub fn circuit_shape(body: &Value) {
    has_exactly(body, CIRCUIT_FIELDS);
    assert!(body["activity_name"].is_string(), "{body}");
    assert!(body["forced_open"].is_boolean(), "{body}");
    assert!(body["failure_threshold"].is_u64(), "{body}");
}

/// `GET /admin/circuits`: an array of snapshots.
pub fn circuit_list_shape(body: &Value) {
    for row in body.as_array().expect("an array of circuits") {
        circuit_shape(row);
    }
}

/// The fields of a pacing override answer. The rate-limit and the start
/// throttle override routes answer the same fields.
const PACING_OVERRIDE_FIELDS: &[&str] = &[
    "key",
    "declared_refill_rate",
    "declared_burst",
    "override_refill_rate",
    "override_burst",
    "override_active",
    "effective_refill_rate",
    "effective_burst",
    "expires_at",
];

/// The override routes of `/admin/rate-limits` and `/admin/start-throttle`.
pub fn pacing_override_shape(body: &Value) {
    has_exactly(body, PACING_OVERRIDE_FIELDS);
    assert!(body["key"].is_string(), "{body}");
    assert!(body["override_active"].is_boolean(), "{body}");
}

/// `GET /admin/rate-limits`: one entry for each bucket.
pub fn rate_limit_list_shape(body: &Value) {
    for row in body.as_array().expect("an array of buckets") {
        has_exactly(
            row,
            &[
                "baseline_set_at",
                "burst",
                "created_at",
                "effective_burst",
                "effective_refill_rate",
                "key",
                "last_refilled_at",
                "last_registered_at",
                "override_active",
                "override_burst",
                "override_expires_at",
                "override_refill_rate",
                "refill_rate",
                "shard_disagreement",
                "tokens",
                "updated_at",
            ],
        );
    }
}

// ── Admission ────────────────────────────────────────────────────────────────

/// The fields of one admission gate.
const GATE_FIELDS: &[&str] = &[
    "id",
    "scope_kind",
    "scope_value",
    "reason",
    "message",
    "created_by",
    "created_at",
    "expires_at",
    "is_active",
];

/// `POST /admin/gates`: the new gate.
pub fn gate_shape(body: &Value) {
    has_exactly(body, GATE_FIELDS);
    assert!(body["id"].is_string(), "{body}");
    assert!(body["is_active"].is_boolean(), "{body}");
}

/// `GET /admin/gates`: the gates and the producer contract.
pub fn gate_list_shape(body: &Value) {
    has_fields(body, &["gates", "producers"]);
    for gate in body["gates"].as_array().expect("gates") {
        gate_shape(gate);
    }
}

/// `DELETE /admin/gates/{id}`.
pub fn gate_lift_shape(body: &Value) {
    has_exactly(body, &["lifted"]);
    assert!(body["lifted"].is_boolean(), "{body}");
}

/// `GET /admin/debounce`: one entry for each held debounce.
pub fn debounce_list_shape(body: &Value) {
    for row in body.as_array().expect("an array of debounces") {
        has_exactly(
            row,
            &[
                "id",
                "workflow_name",
                "debounce_key",
                "workflow_id",
                "queue_name",
                "effective_fire_at",
                "max_fire_at",
                "pending_count",
                "shard_id",
                "created_at",
                "updated_at",
            ],
        );
    }
}

/// `GET /batches/pending`: one entry for each open batch.
pub fn pending_batch_list_shape(body: &Value) {
    for row in body.as_array().expect("an array of batches") {
        has_fields(
            row,
            &[
                "workflow_name",
                "batch_key",
                "queue_name",
                "current_size",
                "max_size",
                "fire_at",
            ],
        );
        assert!(row["current_size"].is_u64(), "{row}");
    }
}

// ── Queues ───────────────────────────────────────────────────────────────────

/// `GET /admin/queues/scaling`: the counts of each queue.
pub fn scaling_shape(body: &Value) {
    for row in body.as_array().expect("an array of queues") {
        has_exactly(
            row,
            &[
                "queue",
                "backlog",
                "in_flight",
                "scheduled",
                "active_workers",
            ],
        );
        for count in ["backlog", "in_flight", "scheduled", "active_workers"] {
            assert!(row[count].is_u64(), "{count}: {row}");
        }
    }
}

/// `GET /admin/queue-coverage`: the queues that no worker polls.
pub fn queue_coverage_shape(body: &Value) {
    has_fields(
        body,
        &[
            "status",
            "uncovered",
            "total_uncovered_queues",
            "items",
            "shards",
            "unpolled_declared_queues",
            "excluded_paused_queues",
        ],
    );
    assert!(body["uncovered"].is_boolean(), "{body}");
    for item in body["items"].as_array().expect("items") {
        has_fields(
            item,
            &[
                "queue_name",
                "pending_count",
                "sample_task_ids",
                "sample_execution_ids",
                "shard_breakdown",
            ],
        );
    }
    for shard in body["shards"].as_array().expect("shards") {
        has_exactly(shard, &["shard_id", "status", "error"]);
    }
}

/// `GET /admin/queues/{queue_name}/fairness`.
pub fn fairness_view_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "queue_name",
            "weights",
            "weights_uniform",
            "state",
            "status",
            "unavailable_shards",
        ],
    );
}

/// `POST /admin/queues/{queue_name}/fairness/{fairness_key}`. A complete
/// write has no `partial_failures`.
pub fn fairness_set_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "queue_name",
            "fairness_key",
            "weight",
            "updated_by",
            "updated_at",
            "ok",
            "status",
        ],
    );
}

/// `DELETE /admin/queues/{queue_name}/fairness/{fairness_key}`. A complete
/// clear has no `partial_failures`.
pub fn fairness_clear_shape(body: &Value) {
    has_exactly(
        body,
        &["ok", "status", "queue_name", "fairness_key", "cleared"],
    );
}

// ── Admin reads ──────────────────────────────────────────────────────────────

/// `GET /admin/preflight`: the report and each check.
pub fn preflight_shape(body: &Value) {
    has_exactly(
        body,
        &["overall_status", "observed_at", "version", "checks"],
    );
    has_exactly(&body["version"], &["package", "version", "core_version"]);
    for check in body["checks"].as_array().expect("checks") {
        has_exactly(
            check,
            &[
                "name",
                "status",
                "summary",
                "remediation",
                "affected_shards",
                "details",
            ],
        );
        assert!(check["affected_shards"].is_array(), "{check}");
    }
}

/// `GET /admin/usage`.
pub fn usage_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "status",
            "from",
            "to",
            "group_by",
            "groups",
            "unavailable_shards",
        ],
    );
    assert!(body["groups"].is_array(), "{body}");
}

/// `GET /admin/codec/rotation`.
pub fn codec_rotation_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "active_key_id",
            "registered_key_ids",
            "shards",
            "rows_remaining_total",
            "status",
            "unavailable_shards",
        ],
    );
}

/// `GET /admin/metrics` and the Prometheus form of a read: each line is a
/// comment or one `harvest_` sample.
pub fn prometheus_text_shape(text: &str) {
    for line in text.lines().filter(|line| !line.is_empty()) {
        if line.starts_with('#') {
            continue;
        }
        assert!(line.starts_with("harvest_"), "{line}");
        let value = line.rsplit(' ').next().unwrap_or_default();
        assert!(value.parse::<f64>().is_ok(), "{line}");
    }
}

/// `GET /admin/version-gates/usage`.
pub fn version_usage_shape(body: &Value) {
    has_exactly(
        body,
        &["status", "observed_at", "filters", "items", "shards"],
    );
}

/// `GET /admin/version-gates/retirement-check`.
pub fn retirement_check_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "status",
            "safe_to_retire",
            "observed_at",
            "filters",
            "blockers",
            "shards",
        ],
    );
    assert!(body["safe_to_retire"].is_boolean(), "{body}");
}

// ── Build routing ────────────────────────────────────────────────────────────

/// One build routing policy.
pub fn build_policy_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "id",
            "queue_name",
            "build_id",
            "deployment_name",
            "created_at",
            "updated_at",
            "target_build_id",
            "ramp_percent",
        ],
    );
}

/// `GET /admin/build-routing`: the policies and the reachability.
pub fn build_routing_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "policies",
            "reachability",
            "diverged_queues",
            "shard_errors",
        ],
    );
    for policy in body["policies"].as_array().expect("policies") {
        build_policy_shape(policy);
    }
    assert!(body["reachability"].is_array(), "{body}");
}

/// `GET /admin/build-routing/compat`.
pub fn build_compat_shape(body: &Value) {
    has_exactly(body, &["entries", "diverged_pairs", "shard_errors"]);
}

/// `POST /admin/build-routing/retire`.
pub fn build_retire_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "build_id",
            "safe_to_retire",
            "open_executions",
            "pending_tasks",
        ],
    );
}

// ── Dead letters ─────────────────────────────────────────────────────────────

/// `POST /dead-letters/replay` and `/dead-letters/discard`.
pub fn dead_letter_bulk_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "matched", "acted_on", "skipped", "ids", "dry_run", "failures",
        ],
    );
}

/// `POST /dead-letters/{id}/replay`.
pub fn dead_letter_replay_shape(body: &Value) {
    has_exactly(body, &["ok", "dead_letter_id", "task_id"]);
}

/// `POST /dlq/redrive`.
pub fn dlq_redrive_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "matched", "redriven", "skipped", "failed", "ids", "dry_run", "failures",
        ],
    );
}

// ── Calendars ────────────────────────────────────────────────────────────────

/// The fields of a calendar in the list and in the create answer.
const CALENDAR_FIELDS: &[&str] = &[
    "name",
    "description",
    "built_in",
    "created_at",
    "updated_at",
];

/// `GET /calendars` and `POST /calendars`.
pub fn calendar_shape(body: &Value) {
    has_exactly(body, CALENDAR_FIELDS);
}

/// `GET /calendars/{name}`: the calendar and its dates.
pub fn calendar_detail_shape(body: &Value) {
    let mut fields = CALENDAR_FIELDS.to_vec();
    fields.push("exclusion_dates");
    has_exactly(body, &fields);
    assert!(body["exclusion_dates"].is_array(), "{body}");
}

// ── Run operations ───────────────────────────────────────────────────────────

/// `POST /workflows/{id}/fork`.
pub fn fork_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "new_exec_id",
            "workflow_id",
            "forked_from_exec_id",
            "fork_event_id",
            "events_carried_over",
            "effects",
        ],
    );
}

/// `POST /workflows/{id}/rerun`.
pub fn rerun_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "ok",
            "execution_id",
            "workflow_name",
            "workflow_id",
            "state",
            "reran_from",
            "source_prior_state",
        ],
    );
}

/// `body` has each of `required`, and each other field is in `optional`.
/// The answer leaves out an optional field when it is empty or false.
fn has_required_and_known(body: &Value, required: &[&str], optional: &[&str]) {
    has_fields(body, required);
    for key in keys(body) {
        assert!(
            required.contains(&key) || optional.contains(&key),
            "'{key}' is not in the contract: {body}"
        );
    }
}

/// `POST /workflows/{id}/erase-payloads`. The outcome leaves out a list
/// that is empty and a flag that is false.
pub fn erase_shape(body: &Value) {
    has_required_and_known(
        body,
        &[
            "execution_id",
            "events_scrubbed",
            "fields_tombstoned",
            "execution_row_scrubbed",
            "signals_scrubbed",
            "logs_deleted",
            "stream_chunks_deleted",
            "ledger_rows_deleted",
            "entity_states_scrubbed",
            "completion_deliveries_scrubbed",
            "dead_letters_scrubbed",
            "trigger_outbox_rows_deleted",
        ],
        &[
            "summary_scrubbed",
            "children",
            "skipped_children",
            "failures",
            "trigger_targets",
            "skipped_trigger_targets",
            "prior_residences",
            "retired_residences",
        ],
    );
}

/// `POST /workflows/{id}/legal-hold` and its release. The outcome leaves
/// out an unset field and a flag that is false.
pub fn legal_hold_shape(body: &Value) {
    has_required_and_known(
        body,
        &["execution_id", "held"],
        &[
            "legal_hold_reason",
            "legal_hold_actor",
            "legal_hold_set_at",
            "legal_hold_until",
            "newly_held",
            "released",
        ],
    );
    assert!(body["held"].is_boolean(), "{body}");
}

/// `PATCH /workflows/{id}/triage`.
pub fn triage_shape(body: &Value) {
    has_exactly(
        body,
        &[
            "execution_id",
            "owner",
            "severity",
            "note",
            "changed_fields",
        ],
    );
    assert!(body["changed_fields"].is_array(), "{body}");
}

/// `POST /workflows/{workflow_name}/update-with-start`. An answer with no
/// update result yet leaves out `result`.
pub fn update_with_start_shape(body: &Value) {
    has_required_and_known(
        body,
        &[
            "execution_id",
            "workflow_name",
            "workflow_id",
            "state",
            "started_fresh",
            "update_id",
        ],
        &["result"],
    );
    assert!(body["started_fresh"].is_boolean(), "{body}");
}

// ── Handlers ─────────────────────────────────────────────────────────────────

/// `GET /workflows/{id}/queries`: the sorted query names.
pub fn queries_shape(body: &Value) {
    let names: Vec<&str> = body
        .as_array()
        .expect("an array of names")
        .iter()
        .map(|name| name.as_str().expect("a name"))
        .collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(names, sorted, "{body}");
}

/// `GET /workflows/types/{workflow_name}/handlers`.
pub fn handlers_shape(body: &Value) {
    has_exactly(body, &["workflow", "queries", "updates"]);
    for query in body["queries"].as_array().expect("queries") {
        has_exactly(query, &["name", "input_type_hint", "output_type_hint"]);
    }
    for update in body["updates"].as_array().expect("updates") {
        has_exactly(
            update,
            &[
                "name",
                "input_type_hint",
                "output_type_hint",
                "has_validator",
            ],
        );
    }
}

/// `GET /openapi.json`: an `OpenAPI` 3 document with paths.
pub fn openapi_shape(body: &Value) {
    has_fields(body, &["openapi", "info", "paths"]);
    assert!(
        body["openapi"].as_str().is_some_and(|v| v.starts_with('3')),
        "{}",
        body["openapi"]
    );
    assert!(
        body["paths"]
            .as_object()
            .is_some_and(|paths| !paths.is_empty()),
        "the document lists no path"
    );
}
