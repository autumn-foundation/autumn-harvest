//! Request builders for workflow, history and handoff commands.

use super::args::ApiMethod;
use super::args::ApiRequest;
use super::args::VersionUsageStateGroup;
use super::commands::BuildRoutingCommand;
use super::commands::HistoryCommand;
use super::commands::RampCommand;
use super::error::CliError;
use super::paths::build_handoff_list_path;
use super::paths::build_summary_list_path;
use super::paths::build_workflow_children_path;
use super::paths::build_workflow_list_path;
use super::paths::encode_query_params;
use super::paths::insert_json;
use super::paths::insert_string;
use super::paths::parse_json_source;
use super::paths::path_segment;
use super::paths::query_encode;
use super::workflow_commands::HandoffCommand;
use super::workflow_commands::WorkflowCommand;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;
use std::path::Path;

pub fn build_routing_request(command: &BuildRoutingCommand) -> ApiRequest {
    match command {
        BuildRoutingCommand::Ramp { command } => match command {
            RampCommand::Set {
                queue,
                target_build_id,
                percent,
            } => ApiRequest::post(
                "/admin/build-routing/ramp",
                Some(json!({
                    "queue_name": queue,
                    "target_build_id": target_build_id,
                    "ramp_percent": percent,
                })),
            ),
            RampCommand::Show => ApiRequest::get("/admin/build-routing"),
            RampCommand::Clear { queue } => ApiRequest {
                method: ApiMethod::Delete,
                path: format!("/admin/build-routing/ramp/{}", path_segment(queue)),
                body: None,
            },
        },
    }
}

pub fn canary_request(
    sample_size: usize,
    workflow_name: Option<&str>,
    queue: Option<&str>,
) -> ApiRequest {
    ApiRequest::post(
        "/admin/workflows/replay-canary",
        Some(json!({
            "sample_size": sample_size,
            "workflow_name": workflow_name,
            "queue_name": queue,
        })),
    )
}

/// Build `GET /workflows/{id}/logs` (issue #790).
///
/// `--level` is repeatable AND comma-separable. Each value is sent as its own
/// `level=` param (the server accepts both forms). Values pass through
/// verbatim, so the server rejects an invalid level with a clear 400. Nothing
/// is silently dropped here. A typo must never look like "this run logged
/// nothing".
fn workflow_logs_request(
    execution_id: &str,
    levels: &[String],
    limit: Option<i64>,
    cursor: Option<i64>,
    since: Option<&str>,
) -> ApiRequest {
    let mut params: Vec<(&'static str, String)> = Vec::new();
    for raw in levels {
        for part in raw.split(',') {
            let part = part.trim();
            if !part.is_empty() {
                params.push(("level", part.to_string()));
            }
        }
    }
    if let Some(value) = limit {
        params.push(("limit", value.to_string()));
    }
    if let Some(value) = cursor {
        params.push(("cursor", value.to_string()));
    }
    if let Some(value) = since {
        params.push(("since", value.to_string()));
    }
    let path = format!("/workflows/{}/logs", path_segment(execution_id));
    if params.is_empty() {
        return ApiRequest::get(path);
    }
    let encoded = params
        .iter()
        .map(|(key, value)| format!("{key}={}", query_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    ApiRequest::get(format!("{path}?{encoded}"))
}

pub fn usage_request(from: &str, to: &str, group_by: Option<&str>) -> ApiRequest {
    let mut params: Vec<(&'static str, String)> =
        vec![("from", from.to_string()), ("to", to.to_string())];
    if let Some(value) = group_by {
        params.push(("group_by", value.to_string()));
    }
    let encoded = params
        .iter()
        .map(|(key, value)| format!("{key}={}", query_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    ApiRequest::get(format!("/admin/usage?{encoded}"))
}

pub fn version_usage_request(
    workflow_name: Option<&str>,
    change_id: Option<&str>,
    recorded_version: Option<u32>,
    state_group: Option<VersionUsageStateGroup>,
    shard_id: Option<i32>,
    guard: bool,
) -> ApiRequest {
    let state_group = if guard {
        VersionUsageStateGroup::Active
    } else {
        state_group.unwrap_or(VersionUsageStateGroup::All)
    };
    let mut params: Vec<(&'static str, String)> = Vec::new();
    if let Some(value) = workflow_name {
        params.push(("workflow_name", value.to_string()));
    }
    if let Some(value) = change_id {
        params.push(("change_id", value.to_string()));
    }
    if let Some(value) = recorded_version {
        params.push(("recorded_version", value.to_string()));
    }
    if state_group != VersionUsageStateGroup::All {
        params.push(("state_group", state_group.as_wire().to_string()));
    }
    if let Some(value) = shard_id {
        params.push(("shard_id", value.to_string()));
    }

    if params.is_empty() {
        return ApiRequest::get("/admin/version-gates/usage");
    }
    let encoded = params
        .iter()
        .map(|(key, value)| format!("{key}={}", query_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    ApiRequest::get(format!("/admin/version-gates/usage?{encoded}"))
}

#[allow(clippy::too_many_lines)]
pub fn workflow_request(command: &WorkflowCommand) -> Result<ApiRequest, CliError> {
    match command {
        WorkflowCommand::List {
            limit,
            state,
            workflow_name,
            search_attr,
            search_attr_filter,
            owner,
            no_progress_minutes,
            include_sleeping,
            history_bloat_min_events,
            start_source,
        } => Ok(ApiRequest::get(build_workflow_list_path(
            *limit,
            state,
            workflow_name.as_deref(),
            search_attr,
            search_attr_filter,
            owner.as_deref(),
            *no_progress_minutes,
            *include_sleeping,
            *history_bloat_min_events,
            start_source.as_deref(),
        )?)),
        WorkflowCommand::Summaries {
            workflow_name,
            workflow_id,
            state,
            completed_after,
            completed_before,
            search_attr,
            limit,
            cursor,
            order,
            json: _,
        } => Ok(ApiRequest::get(build_summary_list_path(
            workflow_name.as_deref(),
            workflow_id.as_deref(),
            state,
            completed_after.as_deref(),
            completed_before.as_deref(),
            search_attr,
            *limit,
            cursor.as_deref(),
            order.as_deref(),
        )?)),
        WorkflowCommand::Get { execution_id } => Ok(ApiRequest::get(format!(
            "/workflows/{}",
            path_segment(execution_id)
        ))),
        WorkflowCommand::Stack { execution_id } => Ok(ApiRequest::get(format!(
            "/workflows/{}/stack",
            path_segment(execution_id)
        ))),
        WorkflowCommand::Timeline { execution_id } => Ok(ApiRequest::get(format!(
            "/workflows/{}/timeline",
            path_segment(execution_id)
        ))),
        WorkflowCommand::Logs {
            execution_id,
            level,
            limit,
            cursor,
            since,
        } => Ok(workflow_logs_request(
            execution_id,
            level,
            *limit,
            *cursor,
            since.as_deref(),
        )),
        WorkflowCommand::Awaitables { execution_id } => Ok(ApiRequest::get(format!(
            "/workflows/{}/awaitables",
            path_segment(execution_id)
        ))),
        WorkflowCommand::Diagnose {
            execution_id,
            json: _,
        } => Ok(ApiRequest::get(format!(
            "/workflows/{}/diagnose",
            path_segment(execution_id)
        ))),
        WorkflowCommand::Tree {
            execution_id,
            summary,
            max_depth,
            max_nodes,
            json: _,
        } => {
            let mut path = format!("/workflows/{}/tree", path_segment(execution_id));
            let mut params: Vec<String> = Vec::new();
            if *summary {
                params.push("summary=true".to_string());
            }
            if let Some(depth) = max_depth {
                params.push(format!("max_depth={depth}"));
            }
            if let Some(nodes) = max_nodes {
                params.push(format!("max_nodes={nodes}"));
            }
            if !params.is_empty() {
                path.push('?');
                path.push_str(&params.join("&"));
            }
            Ok(ApiRequest::get(path))
        }
        WorkflowCommand::RunChain {
            execution_id,
            json: _,
        } => Ok(ApiRequest::get(format!(
            "/workflows/{}/run-chain",
            path_segment(execution_id)
        ))),
        WorkflowCommand::ReplayDiagnosis { execution_id } => Ok(ApiRequest::post(
            format!("/workflows/{}/replay-diagnosis", path_segment(execution_id)),
            None,
        )),
        WorkflowCommand::Children {
            execution_id,
            status,
            workflow_name,
            limit,
            cursor,
            depth,
            json: _,
        } => Ok(ApiRequest::get(build_workflow_children_path(
            execution_id,
            status,
            workflow_name.as_deref(),
            *limit,
            cursor.as_deref(),
            *depth,
        ))),
        WorkflowCommand::Start {
            workflow_name,
            workflow_id,
            queue,
            input_json,
            input_file,
            memo_json,
            memo_file,
            search_attrs_json,
            search_attrs_file,
            execution_timeout_secs,
            reuse_policy,
            conflict_policy,
            start_at,
            delay,
            shard_id,
            residency_key,
        } => {
            let mut body = Map::new();
            insert_string(&mut body, "workflow_id", workflow_id.as_deref());
            insert_string(&mut body, "queue", queue.as_deref());
            insert_json(
                &mut body,
                "input",
                parse_json_source(
                    input_json.as_deref(),
                    input_file.as_deref(),
                    "workflow input",
                )?,
            );
            insert_json(
                &mut body,
                "memo",
                parse_json_source(memo_json.as_deref(), memo_file.as_deref(), "memo")?,
            );
            insert_json(
                &mut body,
                "search_attrs",
                parse_json_source(
                    search_attrs_json.as_deref(),
                    search_attrs_file.as_deref(),
                    "search attributes",
                )?,
            );
            if let Some(timeout) = execution_timeout_secs {
                body.insert("execution_timeout_secs".to_string(), json!(timeout));
            }
            insert_string(&mut body, "reuse_policy", reuse_policy.as_deref());
            insert_string(&mut body, "conflict_policy", conflict_policy.as_deref());
            insert_string(&mut body, "start_at", start_at.as_deref());
            insert_string(&mut body, "delay", delay.as_deref());
            // issue #697: explicit shard placement. Omitting a flag omits the
            // key entirely, so an unpinned start's body is byte-identical to a
            // pre-#697 CLI. Clap enforces the mutual exclusion.
            if let Some(shard) = shard_id {
                body.insert("shard_id".to_string(), json!(shard));
            }
            insert_string(&mut body, "residency_key", residency_key.as_deref());

            Ok(ApiRequest::post(
                format!("/workflows/{}/start", path_segment(workflow_name)),
                Some(Value::Object(body)),
            ))
        }
        WorkflowCommand::Cancel {
            execution_id,
            reason,
        } => {
            let mut body = Map::new();
            insert_string(&mut body, "reason", reason.as_deref());
            Ok(ApiRequest::post(
                format!("/workflows/{}/cancel", path_segment(execution_id)),
                Some(Value::Object(body)),
            ))
        }
        WorkflowCommand::Pause {
            execution_id,
            reason,
        } => {
            let mut body = Map::new();
            insert_string(&mut body, "reason", reason.as_deref());
            Ok(ApiRequest::post(
                format!("/workflows/{}/pause", path_segment(execution_id)),
                Some(Value::Object(body)),
            ))
        }
        WorkflowCommand::Resume { execution_id } => Ok(ApiRequest::post(
            format!("/workflows/{}/resume", path_segment(execution_id)),
            None,
        )),
        WorkflowCommand::Annotate {
            execution_id,
            owner,
            clear_owner,
            severity,
            clear_severity,
            note,
            clear_note,
        } => {
            let mut body = Map::new();
            // Tri-state nullable fields: --clear-* sends an explicit JSON
            // null; clap's `conflicts_with` prevents setting and clearing
            // the same field in one call.
            if let Some(v) = owner {
                body.insert("owner".to_string(), Value::String(v.clone()));
            } else if *clear_owner {
                body.insert("owner".to_string(), Value::Null);
            }
            if let Some(v) = severity {
                body.insert("severity".to_string(), Value::String(v.clone()));
            } else if *clear_severity {
                body.insert("severity".to_string(), Value::Null);
            }
            if let Some(v) = note {
                body.insert("note".to_string(), Value::String(v.clone()));
            } else if *clear_note {
                body.insert("note".to_string(), Value::Null);
            }
            Ok(ApiRequest::patch(
                format!("/workflows/{}/triage", path_segment(execution_id)),
                Value::Object(body),
            ))
        }
        WorkflowCommand::ErasePayloads {
            execution_id,
            reason,
        } => {
            let mut body = Map::new();
            insert_string(&mut body, "reason", reason.as_deref());
            Ok(ApiRequest::post(
                format!("/workflows/{}/erase-payloads", path_segment(execution_id)),
                Some(Value::Object(body)),
            ))
        }
        WorkflowCommand::RetryActivity {
            workflow_id,
            activity_exec_id,
        } => Ok(ApiRequest::post(
            format!(
                "/workflows/{}/activities/{}/retry-now",
                path_segment(workflow_id),
                path_segment(activity_exec_id)
            ),
            None,
        )),
        WorkflowCommand::FailActivity {
            workflow_id,
            activity_exec_id,
            reason,
        } => {
            let mut body = Map::new();
            insert_string(&mut body, "reason", reason.as_deref());
            Ok(ApiRequest::post(
                format!(
                    "/workflows/{}/activities/{}/fail-now",
                    path_segment(workflow_id),
                    path_segment(activity_exec_id)
                ),
                Some(Value::Object(body)),
            ))
        }
        WorkflowCommand::Reset {
            execution_id,
            reset_to_event_id,
            reason,
            operator_id,
            signal_reapply,
            dry_run,
        } => {
            let mut body = Map::new();
            body.insert("reset_to_event_id".to_string(), json!(reset_to_event_id));
            body.insert("reason".to_string(), Value::String(reason.clone()));
            body.insert(
                "operator_id".to_string(),
                Value::String(operator_id.clone()),
            );
            body.insert(
                "signal_reapply".to_string(),
                Value::String(signal_reapply.as_wire().to_string()),
            );
            let suffix = if *dry_run { "?dry_run=true" } else { "" };
            Ok(ApiRequest::post(
                format!("/workflows/{}/reset{suffix}", path_segment(execution_id)),
                Some(Value::Object(body)),
            ))
        }
        WorkflowCommand::Rerun {
            execution_id,
            input_json,
            input_file,
            workflow_id,
        } => {
            let mut body = Map::new();
            // `input` is TRI-STATE server-side: absent = clone the source's
            // stored input verbatim, explicit JSON null = override with null.
            // So the key is inserted ONLY when the operator actually supplied
            // one — never defaulted to null to mean "unset".
            if let Some(input) =
                parse_json_source(input_json.as_deref(), input_file.as_deref(), "rerun input")?
            {
                body.insert("input".to_string(), input);
            }
            insert_string(&mut body, "workflow_id", workflow_id.as_deref());
            Ok(ApiRequest::post(
                format!("/workflows/{}/rerun", path_segment(execution_id)),
                Some(Value::Object(body)),
            ))
        }
        WorkflowCommand::Signal {
            execution_id,
            signal_name,
            payload_json,
            payload_file,
            idempotency_key,
        } => {
            let payload = parse_json_source(
                payload_json.as_deref(),
                payload_file.as_deref(),
                "signal payload",
            )?
            .unwrap_or_else(|| json!({}));
            // The exactly-once delivery key rides the ?idempotency_key= query
            // param (the out-of-band surface of issue #521). The request body
            // must stay the raw signal payload, so the key never goes into it.
            let suffix = idempotency_key
                .as_deref()
                .map(|key| format!("?idempotency_key={}", query_encode(key)))
                .unwrap_or_default();
            Ok(ApiRequest::post(
                format!(
                    "/workflows/{}/signal/{}{suffix}",
                    path_segment(execution_id),
                    path_segment(signal_name)
                ),
                Some(payload),
            ))
        }
        WorkflowCommand::Query {
            execution_id,
            query_name,
        } => Ok(ApiRequest::get(format!(
            "/workflows/{}/query/{}",
            path_segment(execution_id),
            path_segment(query_name)
        ))),
        WorkflowCommand::Update {
            execution_id,
            update_name,
            input_json,
            input_file,
            wait,
            timeout_secs,
        } => {
            let input =
                parse_json_source(input_json.as_deref(), input_file.as_deref(), "update input")?
                    .unwrap_or(serde_json::Value::Null);
            let path = timeout_secs.map_or_else(
                || {
                    format!(
                        "/workflows/{}/update/{}?wait={}",
                        path_segment(execution_id),
                        path_segment(update_name),
                        wait,
                    )
                },
                |secs| {
                    format!(
                        "/workflows/{}/update/{}?wait={}&timeout_secs={secs}",
                        path_segment(execution_id),
                        path_segment(update_name),
                        wait,
                    )
                },
            );
            Ok(ApiRequest::post(path, Some(json!({ "input": input }))))
        }
        WorkflowCommand::UpdateResult {
            execution_id,
            update_id,
        } => Ok(ApiRequest::get(format!(
            "/workflows/{}/update/{}/result",
            path_segment(execution_id),
            path_segment(update_id),
        ))),
        WorkflowCommand::Handlers { workflow_name } => Ok(ApiRequest::get(format!(
            "/workflows/types/{}/handlers",
            path_segment(workflow_name),
        ))),
        WorkflowCommand::BatchReset {
            filter_json,
            filter_file,
            event_id,
            first_activity,
            last_workflow_task,
            reason,
            operator_id,
            signal_reapply,
            preview,
        } => {
            let filter = parse_json_source(
                filter_json.as_deref(),
                filter_file.as_deref(),
                "batch reset filter",
            )?
            .ok_or_else(|| {
                CliError::InvalidInput(
                    "one of --filter-json or --filter-file is required".to_string(),
                )
            })?;
            let reset_point = if let Some(id) = event_id {
                json!({"type": "event_id", "event_id": id})
            } else if let Some(name) = first_activity {
                json!({"type": "first_activity_run", "activity_name": name})
            } else if *last_workflow_task {
                json!({"type": "last_workflow_task"})
            } else {
                return Err(CliError::InvalidInput(
                    "one of --event-id, --first-activity, or --last-workflow-task is required"
                        .to_string(),
                ));
            };
            let mut body = serde_json::Map::new();
            body.insert("filter".to_string(), filter);
            body.insert("reset_point".to_string(), reset_point);
            body.insert("reason".to_string(), Value::String(reason.clone()));
            body.insert(
                "operator_id".to_string(),
                Value::String(operator_id.clone()),
            );
            body.insert(
                "signal_reapply".to_string(),
                Value::String(signal_reapply.as_wire().to_string()),
            );
            body.insert("preview".to_string(), Value::Bool(*preview));
            Ok(ApiRequest::post(
                "/workflows/batch_reset".to_string(),
                Some(Value::Object(body)),
            ))
        }
    }
}

pub fn history_request(command: &HistoryCommand) -> ApiRequest {
    match command {
        HistoryCommand::Export {
            execution_id,
            payload_policy,
            max_bytes,
            output_file: _,
        } => {
            let mut params = vec![("payload_policy", payload_policy.as_wire().to_string())];
            if let Some(value) = max_bytes {
                params.push(("max_bytes", value.to_string()));
            }
            ApiRequest::get(format!(
                "/workflows/{}/history/export?{}",
                path_segment(execution_id),
                encode_query_params(&params)
            ))
        }
        HistoryCommand::ExportBatch {
            workflow_name,
            state_group,
            updated_after,
            updated_before,
            shard_id,
            limit,
            payload_policy,
            max_bytes,
            output_file: _,
        } => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(value) = workflow_name {
                params.push(("workflow_name", value.clone()));
            }
            if let Some(value) = state_group {
                params.push(("state_group", value.as_wire().to_string()));
            }
            if let Some(value) = updated_after {
                params.push(("updated_after", value.clone()));
            }
            if let Some(value) = updated_before {
                params.push(("updated_before", value.clone()));
            }
            if let Some(value) = shard_id {
                params.push(("shard_id", value.to_string()));
            }
            if let Some(value) = limit {
                params.push(("limit", value.to_string()));
            }
            params.push(("payload_policy", payload_policy.as_wire().to_string()));
            if let Some(value) = max_bytes {
                params.push(("max_bytes", value.to_string()));
            }

            ApiRequest::get(format!(
                "/admin/history/exports?{}",
                encode_query_params(&params)
            ))
        }
        HistoryCommand::ExportSample {
            output_dir: _,
            per_workflow,
            states,
            workflow_name,
            order,
            shard_id,
            payload_policy,
            max_bytes,
        } => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(value) = workflow_name {
                params.push(("workflow_name", value.clone()));
            }
            // Repeatable AND comma-separated: `--states RUNNING --states PAUSED`
            // and `--states RUNNING,PAUSED` must mean the same thing, so a CI
            // recipe copied from either idiom samples the same population.
            let joined = states
                .iter()
                .flat_map(|value| value.split(','))
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .collect::<Vec<_>>()
                .join(",");
            if !joined.is_empty() {
                params.push(("states", joined));
            }
            // Always sent. The effective per-type cap and payload policy decide
            // what the gate actually verified. So they are explicit on the
            // wire, not left to a server-side default that the operator cannot
            // see in the request log.
            params.push(("per_workflow", per_workflow.to_string()));
            params.push(("order", order.as_wire().to_string()));
            if let Some(value) = shard_id {
                params.push(("shard_id", value.to_string()));
            }
            params.push(("payload_policy", payload_policy.as_wire().to_string()));
            if let Some(value) = max_bytes {
                params.push(("max_bytes", value.to_string()));
            }

            ApiRequest::get(format!(
                "/admin/history/export-sample?{}",
                encode_query_params(&params)
            ))
        }
    }
}

pub fn handoff_request(command: &HandoffCommand) -> Result<ApiRequest, CliError> {
    match command {
        HandoffCommand::List {
            state,
            workflow_name,
            execution_id,
            activity_name,
            token,
            shard_id,
            due_before,
            updated_before,
            limit,
            json: _,
        } => Ok(ApiRequest::get(build_handoff_list_path(
            state,
            workflow_name.as_deref(),
            execution_id.as_deref(),
            activity_name.as_deref(),
            token.as_deref(),
            *shard_id,
            due_before.as_deref(),
            updated_before.as_deref(),
            *limit,
        ))),
        HandoffCommand::Inspect { token, json: _ } => Ok(ApiRequest::get(format!(
            "/admin/external-handoffs/{}",
            path_segment(token)
        ))),
        HandoffCommand::Complete {
            token,
            output_json,
            output_file,
            request_json,
            request_file,
        } => complete_handoff_request(
            token,
            output_json.as_deref(),
            output_file.as_deref(),
            request_json.as_deref(),
            request_file.as_deref(),
        ),
        HandoffCommand::Fail {
            token,
            error,
            error_json,
            error_file,
            request_json,
            request_file,
            retryable,
        } => fail_handoff_request(
            token,
            error.as_deref(),
            error_json.as_deref(),
            error_file.as_deref(),
            request_json.as_deref(),
            request_file.as_deref(),
            *retryable,
        ),
        HandoffCommand::Heartbeat {
            token,
            extend_by_secs,
            request_json,
            request_file,
        } => heartbeat_handoff_request(
            token,
            *extend_by_secs,
            request_json.as_deref(),
            request_file.as_deref(),
        ),
    }
}

fn complete_handoff_request(
    token: &str,
    output_json: Option<&str>,
    output_file: Option<&Path>,
    request_json: Option<&str>,
    request_file: Option<&Path>,
) -> Result<ApiRequest, CliError> {
    let request_body = parse_json_source(request_json, request_file, "handoff complete request")?;
    let body = if let Some(request_body) = request_body {
        request_body
    } else {
        let output = parse_json_source(output_json, output_file, "handoff completion output")?
            .unwrap_or(Value::Null);
        json!({ "output": output })
    };
    Ok(ApiRequest::post(
        format!("/activities/external/{}/complete", path_segment(token)),
        Some(body),
    ))
}

fn fail_handoff_request(
    token: &str,
    error: Option<&str>,
    error_json: Option<&str>,
    error_file: Option<&Path>,
    request_json: Option<&str>,
    request_file: Option<&Path>,
    retryable: bool,
) -> Result<ApiRequest, CliError> {
    let request = parse_json_source(request_json, request_file, "handoff fail request")?;
    let body = if let Some(request) = request {
        request
    } else {
        let error_value = parse_json_source(error_json, error_file, "handoff error")?;
        let error = error_value.map_or_else(
            || error.unwrap_or("external handoff failed").to_string(),
            stringify_handoff_error,
        );
        json!({ "error": error, "retryable": retryable })
    };
    Ok(ApiRequest::post(
        format!("/activities/external/{}/fail", path_segment(token)),
        Some(body),
    ))
}

fn stringify_handoff_error(value: Value) -> String {
    match value {
        Value::String(raw) => raw,
        other => serde_json::to_string(&other).unwrap_or_else(|_| other.to_string()),
    }
}

fn heartbeat_handoff_request(
    token: &str,
    extend_by_secs: Option<u64>,
    request_json: Option<&str>,
    request_file: Option<&Path>,
) -> Result<ApiRequest, CliError> {
    let body = parse_json_source(request_json, request_file, "handoff heartbeat request")?
        .unwrap_or_else(|| {
            let mut body = Map::new();
            if let Some(secs) = extend_by_secs {
                body.insert("extend_by_secs".to_string(), json!(secs));
            }
            Value::Object(body)
        });
    Ok(ApiRequest::post(
        format!("/activities/external/{}/heartbeat", path_segment(token)),
        Some(body),
    ))
}
