//! Request builders for DAG, schedule, queue, activity, limit, batch, dead letter and gate commands.

use super::args::ApiMethod;
use super::args::ApiRequest;
use super::args::Cli;
use super::commands::AuditCommand;
use super::commands::Commands;
use super::commands::GateCommand;
use super::error::CliError;
use super::paths::encode_query_params;
use super::paths::insert_json;
use super::paths::insert_string;
use super::paths::parse_json_source;
use super::paths::path_segment;
use super::paths::path_with_limit;
use super::paths::query_encode;
use super::paths::read_json_file;
use super::resource_commands::ActivityCommand;
use super::resource_commands::BatchCommand;
use super::resource_commands::CompletionDeliveryCommand;
use super::resource_commands::ConcurrencyCommand;
use super::resource_commands::DeadLetterCommand;
use super::resource_commands::FairnessCommand;
use super::resource_commands::LegalHoldCommand;
use super::resource_commands::QueueCommand;
use super::resource_commands::RateLimitCommand;
use super::resource_commands::RetentionCommand;
use super::resource_commands::ScheduleCommand;
use super::resource_commands::ThrottleCommand;
use super::workflow_commands::DagCommand;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;
use std::path::Path;

pub fn dag_request(command: &DagCommand, actor: Option<&str>) -> Result<ApiRequest, CliError> {
    match command {
        DagCommand::List => Ok(ApiRequest::get("/dags")),
        DagCommand::Runs { dag_name } => Ok(ApiRequest::get(format!(
            "/dags/{}/runs",
            path_segment(dag_name)
        ))),
        DagCommand::Trigger {
            dag_name,
            conf_json,
            conf_file,
        } => {
            let mut body = Map::new();
            insert_json(
                &mut body,
                "conf",
                parse_json_source(conf_json.as_deref(), conf_file.as_deref(), "DAG run config")?,
            );
            Ok(ApiRequest::post(
                format!("/dags/{}/trigger", path_segment(dag_name)),
                Some(Value::Object(body)),
            ))
        }
        DagCommand::Pause { dag_name } => Ok(ApiRequest::patch(
            format!("/dags/{}", path_segment(dag_name)),
            json!({ "paused": true }),
        )),
        DagCommand::Unpause { dag_name } => Ok(ApiRequest::patch(
            format!("/dags/{}", path_segment(dag_name)),
            json!({ "paused": false }),
        )),
        DagCommand::Retry {
            dag_name,
            run_exec_id,
            from_node,
            reason,
            operator_id,
            dry_run,
        } => {
            let operator = operator_id
                .as_deref()
                .or(actor)
                .unwrap_or("cli")
                .to_string();
            Ok(ApiRequest::post(
                format!(
                    "/dags/{}/runs/{}/retry",
                    path_segment(dag_name),
                    path_segment(run_exec_id)
                ),
                Some(json!({
                    "from_nodes": from_node,
                    "reason": reason,
                    "operator_id": operator,
                    "dry_run": dry_run,
                })),
            ))
        }
        DagCommand::SetSchedule { dag_name, .. } => Ok(ApiRequest::patch(
            format!("/dags/{}", path_segment(dag_name)),
            dag_schedule_override_body(command)?,
        )),
        DagCommand::ClearOverride { dag_name, reason } => {
            let mut body = Map::new();
            body.insert("clear_override".to_string(), Value::Bool(true));
            if let Some(reason) = reason {
                body.insert("reason".to_string(), Value::String(reason.clone()));
            }
            Ok(ApiRequest::patch(
                format!("/dags/{}", path_segment(dag_name)),
                Value::Object(body),
            ))
        }
        DagCommand::Check { .. }
        | DagCommand::Publish(_)
        | DagCommand::Published
        | DagCommand::Versions { .. }
        | DagCommand::Show { .. }
        | DagCommand::Activations { .. }
        | DagCommand::Activate(_)
        | DagCommand::Rollback { .. }
        | DagCommand::Run(_) => super::stored_dag::StoredDagCommand::of(command)
            .map_or(Err(CliError::StoredDagIsMultiStep), |stored| {
                super::stored_dag::request(&stored)
            }),
    }
}

/// The `PATCH /dags/{dag}` body of `dag set-schedule` (issue #2388).
///
/// Each flag that is present sets one override field. An omitted flag is
/// absent from the body, so the stored override of that field stays.
fn dag_schedule_override_body(command: &DagCommand) -> Result<Value, CliError> {
    let DagCommand::SetSchedule {
        interval,
        cron,
        manual,
        timezone,
        catchup,
        max_active_runs,
        jitter_secs,
        overlap_policy,
        buffer_all_max,
        reason,
        ..
    } = command
    else {
        unreachable!("only `dag set-schedule` builds a schedule override body");
    };
    let mut body = Map::new();
    if let Some(secs) = interval {
        body.insert(
            "schedule_expr".to_string(),
            json!(format!("interval:{secs}")),
        );
    } else if let Some(expr) = cron {
        body.insert("schedule_expr".to_string(), json!(format!("cron:{expr}")));
    } else if *manual {
        body.insert("schedule_expr".to_string(), json!("manual"));
    }
    if let Some(timezone) = timezone {
        if cron.is_none() {
            return Err(CliError::InvalidInput(
                "dag set-schedule --timezone needs --cron".to_string(),
            ));
        }
        body.insert("timezone".to_string(), json!(timezone));
    }
    if let Some(catchup) = catchup {
        body.insert("catchup".to_string(), json!(catchup));
    }
    if let Some(max) = max_active_runs {
        body.insert("max_active_runs".to_string(), json!(max));
    }
    if let Some(secs) = jitter_secs {
        body.insert("jitter_secs".to_string(), json!(secs));
    }
    if let Some(policy) = overlap_policy {
        body.insert("overlap_policy".to_string(), json!(policy));
    }
    if let Some(max) = buffer_all_max {
        body.insert("buffer_all_max".to_string(), json!(max));
    }
    if body.is_empty() {
        return Err(CliError::InvalidInput(
            "dag set-schedule needs at least one override flag".to_string(),
        ));
    }
    if let Some(reason) = reason {
        body.insert("reason".to_string(), json!(reason));
    }
    Ok(Value::Object(body))
}

#[allow(clippy::too_many_lines)]
pub fn schedule_request(command: &ScheduleCommand) -> Result<ApiRequest, CliError> {
    match command {
        ScheduleCommand::List => Ok(ApiRequest::get("/admin/schedules")),
        ScheduleCommand::Backfill {
            id,
            from,
            to,
            dry_run,
            max_count,
            include_paused,
        } => {
            let mut body = Map::new();
            body.insert("from".to_string(), Value::String(from.clone()));
            body.insert("to".to_string(), Value::String(to.clone()));
            body.insert("dry_run".to_string(), json!(dry_run));
            body.insert("include_paused".to_string(), json!(include_paused));
            if let Some(count) = max_count {
                body.insert("max_count".to_string(), json!(count));
            }
            Ok(ApiRequest::post(
                format!("/admin/schedules/{}/backfill", path_segment(id)),
                Some(Value::Object(body)),
            ))
        }
        ScheduleCommand::CreateWorkflow {
            name,
            cron,
            input_json,
            input_file,
            max_active_runs,
            catchup,
            paused,
            jitter_secs,
        } => {
            let mut body = Map::new();
            body.insert("workflow_name".to_string(), Value::String(name.clone()));
            body.insert("schedule_expr".to_string(), Value::String(cron.clone()));
            body.insert("max_active_runs".to_string(), json!(max_active_runs));
            body.insert("catchup".to_string(), json!(catchup));
            body.insert("paused".to_string(), json!(paused));
            if let Some(secs) = jitter_secs {
                body.insert("jitter_secs".to_string(), json!(secs));
            }
            if let Some(input) =
                parse_json_source(input_json.as_deref(), input_file.as_deref(), "input")?
            {
                body.insert("input".to_string(), input);
            }
            Ok(ApiRequest::post(
                "/admin/schedules/workflow",
                Some(Value::Object(body)),
            ))
        }
        ScheduleCommand::Update {
            id,
            cron,
            interval_secs,
            manual,
            tz,
            input_json,
            queue,
            overlap_policy,
            buffer_all_max,
            catchup_policy,
            catchup_window_secs,
            jitter_secs,
            max_active_runs,
            calendar,
            clear_calendar,
            end_at,
            clear_end_at,
            max_runs,
            clear_max_runs,
        } => {
            let mut body = Map::new();
            // Exactly one of --cron / --interval-secs / --manual (clap enforces
            // the mutual exclusion); all optional — omitting keeps the cadence.
            if let Some(expr) = cron {
                body.insert("schedule_expr".to_string(), Value::String(expr.clone()));
            } else if let Some(secs) = interval_secs {
                body.insert(
                    "schedule_expr".to_string(),
                    Value::String(format!("interval:{secs}")),
                );
            } else if *manual {
                body.insert("schedule_expr".to_string(), Value::String("manual".into()));
            }
            if let Some(tz) = tz {
                body.insert("timezone".to_string(), Value::String(tz.clone()));
            }
            if let Some(input) = parse_json_source(input_json.as_deref(), None, "input")? {
                body.insert("input".to_string(), input);
            }
            if let Some(queue) = queue {
                body.insert("queue_name".to_string(), Value::String(queue.clone()));
            }
            if let Some(policy) = overlap_policy {
                body.insert("overlap_policy".to_string(), Value::String(policy.clone()));
            }
            if let Some(max) = buffer_all_max {
                body.insert("buffer_all_max".to_string(), json!(max));
            }
            if let Some(policy) = catchup_policy {
                body.insert("catchup_policy".to_string(), Value::String(policy.clone()));
            }
            if let Some(secs) = catchup_window_secs {
                body.insert("catchup_window_secs".to_string(), json!(secs));
            }
            if let Some(secs) = jitter_secs {
                body.insert("jitter_secs".to_string(), json!(secs));
            }
            if let Some(max) = max_active_runs {
                body.insert("max_active_runs".to_string(), json!(max));
            }
            // Tri-state nullable fields: --clear-* sends an explicit JSON null.
            if let Some(name) = calendar {
                body.insert("calendar".to_string(), Value::String(name.clone()));
            } else if *clear_calendar {
                body.insert("calendar".to_string(), Value::Null);
            }
            if let Some(ts) = end_at {
                body.insert("end_at".to_string(), Value::String(ts.clone()));
            } else if *clear_end_at {
                body.insert("end_at".to_string(), Value::Null);
            }
            if let Some(max) = max_runs {
                body.insert("max_runs".to_string(), json!(max));
            } else if *clear_max_runs {
                body.insert("max_runs".to_string(), Value::Null);
            }
            Ok(ApiRequest {
                method: ApiMethod::Patch,
                path: format!("/admin/schedules/{}", path_segment(id)),
                body: Some(Value::Object(body)),
            })
        }
        ScheduleCommand::Pause { id } => Ok(ApiRequest::post(
            format!("/admin/schedules/{}/pause", path_segment(id)),
            None,
        )),
        ScheduleCommand::Resume { id } => Ok(ApiRequest::post(
            format!("/admin/schedules/{}/resume", path_segment(id)),
            None,
        )),
        ScheduleCommand::Delete { id } => {
            // DELETE uses its own `ApiMethod::Delete` variant rather than a
            // POST to a `/delete` path, so the request carries the verb the
            // admin API actually expects.
            Ok(ApiRequest {
                method: ApiMethod::Delete,
                path: format!("/admin/schedules/{}", path_segment(id)),
                body: None,
            })
        }
        ScheduleCommand::TriggerNow { id, reason, force } => {
            let mut body = serde_json::Map::new();
            if let Some(r) = reason {
                body.insert("reason".to_string(), Value::String(r.clone()));
            }
            let mut path = format!("/admin/schedules/{}/trigger", path_segment(id));
            if *force {
                path.push_str("?force=true");
            }
            Ok(ApiRequest::post(path, Some(Value::Object(body))))
        }
        ScheduleCommand::Runs {
            id,
            state,
            origin,
            since,
            until,
            limit,
            cursor,
        } => {
            let mut params: Vec<(&str, String)> = Vec::new();
            for s in state {
                params.push(("state", s.clone()));
            }
            for o in origin {
                params.push(("origin", o.clone()));
            }
            if let Some(v) = since {
                params.push(("since", v.clone()));
            }
            if let Some(v) = until {
                params.push(("until", v.clone()));
            }
            if let Some(v) = limit {
                params.push(("limit", v.to_string()));
            }
            if let Some(v) = cursor {
                params.push(("cursor", v.clone()));
            }
            let mut path = format!("/admin/schedules/{}/runs", path_segment(id));
            if !params.is_empty() {
                path.push('?');
                path.push_str(&encode_query_params(&params));
            }
            Ok(ApiRequest::get(path))
        }
        ScheduleCommand::Herd {
            from,
            hours,
            bucket_secs,
            min_herd,
            limit,
        } => {
            let mut params: Vec<(&str, String)> = Vec::new();
            if let Some(v) = from {
                params.push(("from", v.clone()));
            }
            if let Some(v) = hours {
                params.push(("hours", v.to_string()));
            }
            if let Some(v) = bucket_secs {
                params.push(("bucket_secs", v.to_string()));
            }
            if let Some(v) = min_herd {
                params.push(("min_herd", v.to_string()));
            }
            if let Some(v) = limit {
                params.push(("limit", v.to_string()));
            }
            let mut path = "/admin/schedules/herd".to_string();
            if !params.is_empty() {
                path.push('?');
                path.push_str(&encode_query_params(&params));
            }
            Ok(ApiRequest::get(path))
        }
    }
}

pub fn retention_request(command: &RetentionCommand) -> ApiRequest {
    match command {
        RetentionCommand::Status => ApiRequest::get("/admin/retention"),
        RetentionCommand::RunNow => ApiRequest::post("/admin/retention/run-now", None),
    }
}

pub fn concurrency_request(command: &ConcurrencyCommand) -> ApiRequest {
    match command {
        ConcurrencyCommand::Status => ApiRequest::get("/admin/concurrency"),
    }
}

pub fn legal_hold_request(command: &LegalHoldCommand) -> ApiRequest {
    match command {
        LegalHoldCommand::Set {
            execution_id,
            reason,
            until,
        } => {
            let mut body = Map::new();
            insert_string(&mut body, "reason", Some(reason.as_str()));
            insert_string(&mut body, "hold_until", until.as_deref());
            ApiRequest::post(
                format!("/workflows/{}/legal-hold", path_segment(execution_id)),
                Some(Value::Object(body)),
            )
        }
        LegalHoldCommand::Release { execution_id } => ApiRequest::post(
            format!(
                "/workflows/{}/legal-hold/release",
                path_segment(execution_id)
            ),
            None,
        ),
    }
}

/// True when the command is a queue pause/resume, whose response carries a
/// partial-application contract worth gating the exit code on.
///
/// `list-paused` is a read with no such contract, so it is deliberately excluded.
/// A fairness weight set or clear has the same contract (issue #1976). The
/// fairness `show` read does not.
pub const fn queue_mutation_should_gate(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Queue {
            command: QueueCommand::Pause { .. }
                | QueueCommand::Resume { .. }
                | QueueCommand::Fairness(
                    FairnessCommand::Set { .. } | FairnessCommand::Clear { .. }
                )
        }
    )
}

/// Exit code for a queue pause/resume response.
///
/// A `207` partial fleet-wide hold is NOT in effect on the shards it missed.
/// Those keep dispatching into the outage the operator is riding out. So it
/// must never look like success to a script or a runbook step. `execute` only
/// rejects non-2xx statuses, and `207` IS 2xx. Hence this body-level gate,
/// the same shape as `preflight_exit_code` and friends.
///
/// Fails closed. A body with neither signal is not a verifiable queue-mutation
/// response. It is reported as a failure, not as a hold that may not hold.
pub fn queue_mutation_exit_code(value: &Value) -> i32 {
    let ok = value.get("ok").and_then(Value::as_bool);
    let complete = value.get("status").and_then(Value::as_str) == Some("complete");
    i32::from(!(ok == Some(true) && complete))
}

/// True when `raw` names a WHATWG URL dot-segment.
///
/// The URL parser that reqwest uses strips single-dot (`.`, `%2e`) and
/// double-dot (`..`, `.%2e`, `%2e.`, `%2e%2e`) segments, ASCII-case-insensitively.
/// It does so when it parses the request URL, *after* `ApiRequest.path` is
/// assembled. So `path_segment` cannot encode its way out of the LITERAL forms.
/// `.` on `/admin/queues/{q}/pause` silently resolves to `/admin/queues/pause`
/// and `..` to `/admin/pause`, retargeting the request at a different route.
/// They are therefore rejected up front.
///
/// Today the percent-encoded forms are already neutralized a layer down.
/// `PATH_SEGMENT_ENCODE_SET` encodes `%`, so a queue literally named `%2e`
/// reaches the URL as `%252e` and survives intact. They are matched here
/// anyway. This guard then stays correct on its own terms, and does not
/// depend on that encode set keeping `%`.
fn is_url_dot_segment(raw: &str) -> bool {
    let lower = raw.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "." | "%2e" | ".." | ".%2e" | "%2e." | "%2e%2e"
    )
}

/// Reject a queue name that cannot survive URL path parsing intact.
fn checked_queue_segment(queue_name: &str) -> Result<String, CliError> {
    if is_url_dot_segment(queue_name) {
        return Err(CliError::QueueNameDotSegment {
            value: queue_name.to_string(),
        });
    }
    Ok(path_segment(queue_name))
}

/// Reject a fairness key that cannot survive URL path parsing intact.
///
/// Only the literal `.` and `..` fail. `path_segment` encodes `%`, so a key
/// such as `%2e` reaches the route as `%252e`. The core validator accepts it
/// (issue #2097).
fn checked_fairness_key_segment(fairness_key: &str) -> Result<String, CliError> {
    if matches!(fairness_key, "." | "..") {
        return Err(CliError::FairnessKeyDotSegment {
            value: fairness_key.to_string(),
        });
    }
    Ok(path_segment(fairness_key))
}

/// Map `harvest queue fairness …` onto the three fairness routes (issue #1976).
fn fairness_request(command: &FairnessCommand) -> Result<ApiRequest, CliError> {
    match command {
        FairnessCommand::Show { queue_name } => {
            let queue = checked_queue_segment(queue_name)?;
            Ok(ApiRequest::get(format!("/admin/queues/{queue}/fairness")))
        }
        FairnessCommand::Set {
            queue_name,
            fairness_key,
            weight,
        } => {
            let queue = checked_queue_segment(queue_name)?;
            let key = checked_fairness_key_segment(fairness_key)?;
            let mut body = Map::new();
            body.insert("weight".to_string(), Value::from(*weight));
            Ok(ApiRequest::post(
                format!("/admin/queues/{queue}/fairness/{key}"),
                Some(Value::Object(body)),
            ))
        }
        FairnessCommand::Clear {
            queue_name,
            fairness_key,
        } => {
            let queue = checked_queue_segment(queue_name)?;
            let key = checked_fairness_key_segment(fairness_key)?;
            Ok(ApiRequest {
                method: ApiMethod::Delete,
                path: format!("/admin/queues/{queue}/fairness/{key}"),
                body: None,
            })
        }
    }
}

/// Map `harvest queue …` onto the three management routes (issue #619).
///
/// `--shard-id` is omitted from the body entirely when unset, so the default is
/// a fleet-wide hold rather than a shard-scoped one.
pub fn queue_request(command: &QueueCommand) -> Result<ApiRequest, CliError> {
    match command {
        QueueCommand::Pause {
            queue_name,
            reason,
            shard_id,
        } => {
            let segment = checked_queue_segment(queue_name)?;
            let mut body = Map::new();
            body.insert("reason".to_string(), Value::String(reason.clone()));
            if let Some(shard) = shard_id {
                body.insert("shard_id".to_string(), Value::from(*shard));
            }
            Ok(ApiRequest::post(
                format!("/admin/queues/{segment}/pause"),
                Some(Value::Object(body)),
            ))
        }
        QueueCommand::Resume {
            queue_name,
            shard_id,
        } => {
            let segment = checked_queue_segment(queue_name)?;
            let mut body = Map::new();
            if let Some(shard) = shard_id {
                body.insert("shard_id".to_string(), Value::from(*shard));
            }
            Ok(ApiRequest::post(
                format!("/admin/queues/{segment}/resume"),
                Some(Value::Object(body)),
            ))
        }
        QueueCommand::ListPaused => Ok(ApiRequest::get("/admin/queues/paused")),
        QueueCommand::Fairness(command) => fairness_request(command),
        QueueCommand::Coverage { queue_name, .. } => Ok(queue_name.as_ref().map_or_else(
            || ApiRequest::get("/admin/queue-coverage"),
            |value| {
                ApiRequest::get(format!(
                    "/admin/queue-coverage?queue_name={}",
                    query_encode(value)
                ))
            },
        )),
    }
}

/// True when the command is an activity pause/resume, whose response carries
/// the same partial-application contract as the queue mutations.
///
/// `list`/`get` are reads with no such contract, so they are excluded — the
/// same split `queue_mutation_should_gate` makes for `list-paused`.
pub const fn activity_mutation_should_gate(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Activity {
            command: ActivityCommand::Pause { .. } | ActivityCommand::Resume { .. }
        }
    )
}

/// Map `harvest activity …` onto the four management routes (issue #807).
///
/// The activity name is checked for URL dot-segments, for the reason
/// `checked_queue_segment` documents. The WHATWG URL parser strips `.` and
/// `..` segments AFTER `ApiRequest.path` is assembled. An activity literally
/// named `.` would silently retarget `/activities/./pause` at
/// `/activities/pause`.
///
/// `--reason`/`--actor` are omitted from the body entirely when unset. The
/// server then applies its own defaults, not an empty string. A bare
/// `harvest activity pause charge_card` is a valid, complete containment
/// action. Containment must not wait on paperwork.
pub fn activity_request(command: &ActivityCommand) -> Result<ApiRequest, CliError> {
    match command {
        ActivityCommand::Pause {
            activity_name,
            reason,
            actor,
        } => {
            let segment = checked_activity_segment(activity_name)?;
            let mut body = Map::new();
            if let Some(value) = reason {
                body.insert("reason".to_string(), Value::String(value.clone()));
            }
            if let Some(value) = actor {
                body.insert("actor".to_string(), Value::String(value.clone()));
            }
            Ok(ApiRequest::post(
                format!("/activities/{segment}/pause"),
                Some(Value::Object(body)),
            ))
        }
        ActivityCommand::Resume { activity_name } => {
            let segment = checked_activity_segment(activity_name)?;
            Ok(ApiRequest::post(
                format!("/activities/{segment}/resume"),
                Some(Value::Object(Map::new())),
            ))
        }
        ActivityCommand::List { .. } => Ok(ApiRequest::get("/activities")),
        ActivityCommand::Get { activity_name } => {
            let segment = checked_activity_segment(activity_name)?;
            Ok(ApiRequest::get(format!("/activities/{segment}")))
        }
    }
}

/// Reject an activity name that cannot survive URL path parsing intact.
///
/// Shares `is_url_dot_segment` with the queue path — the hazard is a property
/// of URL parsing, not of what the segment names.
fn checked_activity_segment(activity_name: &str) -> Result<String, CliError> {
    if is_url_dot_segment(activity_name) {
        return Err(CliError::ActivityNameDotSegment {
            value: activity_name.to_string(),
        });
    }
    Ok(path_segment(activity_name))
}

pub fn rate_limit_request(command: &RateLimitCommand) -> ApiRequest {
    match command {
        RateLimitCommand::Status => ApiRequest::get("/admin/rate-limits"),
        RateLimitCommand::Set {
            key,
            refill_rate,
            burst,
        } => ApiRequest::post(
            format!("/admin/rate-limits/{}", path_segment(key)),
            Some(json!({
                "refill_rate": refill_rate,
                "burst": burst,
            })),
        ),
        RateLimitCommand::Override {
            activity_name,
            refill_rate,
            burst,
            ttl_secs,
        } => ApiRequest::post(
            format!(
                "/admin/rate-limits/{}/override",
                path_segment(activity_name)
            ),
            Some(json!({
                "refill_rate": refill_rate,
                "burst": burst,
                "ttl_secs": ttl_secs,
            })),
        ),
        RateLimitCommand::Clear { activity_name } => ApiRequest {
            method: ApiMethod::Delete,
            path: format!(
                "/admin/rate-limits/{}/override",
                path_segment(activity_name)
            ),
            body: None,
        },
    }
}

pub fn throttle_request(command: &ThrottleCommand) -> ApiRequest {
    match command {
        ThrottleCommand::Status => ApiRequest::get("/admin/start-throttle"),
        ThrottleCommand::Override {
            workflow_name,
            refill_per_sec,
            burst,
            ttl_secs,
        } => ApiRequest::post(
            format!(
                "/admin/start-throttle/{}/override",
                path_segment(workflow_name)
            ),
            Some(json!({
                "refill_per_sec": refill_per_sec,
                "burst": burst,
                "ttl_secs": ttl_secs,
            })),
        ),
        ThrottleCommand::Clear { workflow_name } => ApiRequest {
            method: ApiMethod::Delete,
            path: format!(
                "/admin/start-throttle/{}/override",
                path_segment(workflow_name)
            ),
            body: None,
        },
    }
}

pub fn audit_request(command: &AuditCommand) -> ApiRequest {
    match command {
        AuditCommand::List {
            actor,
            operation,
            target_type,
            target_id,
            status,
            since,
            before,
            before_id,
            limit,
        } => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(v) = actor {
                params.push(("actor", v.clone()));
            }
            if let Some(v) = operation {
                params.push(("operation", v.clone()));
            }
            if let Some(v) = target_type {
                params.push(("target_type", v.clone()));
            }
            if let Some(v) = target_id {
                params.push(("target_id", v.clone()));
            }
            if let Some(v) = status {
                params.push(("status", v.clone()));
            }
            if let Some(v) = since {
                params.push(("since", v.clone()));
            }
            if let Some(v) = before {
                params.push(("before", v.clone()));
            }
            if let Some(v) = before_id {
                params.push(("before_id", v.clone()));
            }
            if let Some(v) = limit {
                params.push(("limit", v.to_string()));
            }
            if params.is_empty() {
                return ApiRequest::get("/admin/audit");
            }
            let qs = params
                .iter()
                .map(|(k, v)| format!("{k}={}", query_encode(v)))
                .collect::<Vec<_>>()
                .join("&");
            ApiRequest::get(format!("/admin/audit?{qs}"))
        }
    }
}

pub fn batch_request(command: &BatchCommand) -> Result<ApiRequest, CliError> {
    match command {
        BatchCommand::List { limit } => Ok(ApiRequest::get(path_with_limit(
            "/batch-operations",
            limit.map(|value| ("limit", value)),
        ))),
        BatchCommand::Get { batch_job_id } => Ok(ApiRequest::get(format!(
            "/batch-operations/{}",
            path_segment(batch_job_id)
        ))),
        BatchCommand::Submit {
            action,
            filter_json,
            filter_file,
            signal_name,
            signal_payload_json,
            signal_payload_file,
            dry_run,
            json: _,
        } => {
            // A non-dry-run Signal submit requires signal_name. This check is
            // here, not in clap's `required_if_eq`. A `Signal --dry-run`
            // preview shows blast radius only, not signal validity, so it may
            // omit it.
            if action == "Signal" && signal_name.is_none() && !*dry_run {
                return Err(CliError::InvalidInput(
                    "--signal-name is required for action Signal (unless --dry-run)".to_string(),
                ));
            }
            let filter = parse_json_source(
                filter_json.as_deref(),
                filter_file.as_deref(),
                "filter JSON",
            )?
            .unwrap_or_else(|| json!({}));
            let mut body = Map::new();
            body.insert("action".to_string(), json!(action));
            body.insert("filter".to_string(), filter);
            if let Some(sn) = signal_name {
                body.insert("signal_name".to_string(), json!(sn));
            }
            if let Some(payload) = parse_json_source(
                signal_payload_json.as_deref(),
                signal_payload_file.as_deref(),
                "signal payload JSON",
            )? {
                body.insert("signal_payload".to_string(), payload);
            }
            // Only add the key when set, so a real-submit body stays
            // byte-identical to a pre-#769 client (issue #769).
            if *dry_run {
                body.insert("dry_run".to_string(), json!(true));
            }
            Ok(ApiRequest::post(
                "/batch-operations",
                Some(Value::Object(body)),
            ))
        }
    }
}

/// Build the `POST /workflows/batch_start` request (issue #357).
///
/// Reads NDJSON items from `file` or parses `items_json` as a JSON array,
/// then wraps them in `{ "items": [...], "atomic": <bool> }`.
pub fn start_batch_request(
    file: Option<&Path>,
    items_json: Option<&str>,
    atomic: bool,
) -> Result<ApiRequest, CliError> {
    let items: Value = match (file, items_json) {
        (Some(path), None) => {
            // NDJSON: one JSON object per non-empty line.
            let raw = read_json_file(path, "NDJSON items")?;
            let mut arr = Vec::new();
            for line in raw.lines() {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let item: Value =
                    serde_json::from_str(trimmed).map_err(|source| CliError::InvalidJson {
                        label: "NDJSON items",
                        source,
                    })?;
                arr.push(item);
            }
            Value::Array(arr)
        }
        (None, Some(inline)) => {
            serde_json::from_str(inline).map_err(|source| CliError::InvalidJson {
                label: "items JSON",
                source,
            })?
        }
        (None, None) => {
            return Err(CliError::MissingInput {
                label: "start-batch requires --file or --items-json",
            });
        }
        (Some(_), Some(_)) => unreachable!("clap conflicts_with prevents both being set"),
    };

    let body = json!({
        "items": items,
        "atomic": atomic,
    });
    Ok(ApiRequest::post("/workflows/batch_start", Some(body)))
}

#[allow(clippy::too_many_lines)]
/// Builds the request for `harvest completion-delivery` subcommands (issue
/// #605). `List`'s `--state` filter is applied client-side in
/// `render_response` (the server has no query-param filter for this
/// endpoint), so it never reaches the request path/body here.
pub fn completion_delivery_request(command: &CompletionDeliveryCommand) -> ApiRequest {
    match command {
        CompletionDeliveryCommand::List {
            execution_id,
            state: _,
        } => ApiRequest::get(format!(
            "/workflows/{}/completion-deliveries",
            path_segment(execution_id)
        )),
        CompletionDeliveryCommand::Redrive {
            execution_id,
            delivery_id,
        } => ApiRequest::post(
            format!(
                "/workflows/{}/completion-deliveries/{}/redrive",
                path_segment(execution_id),
                path_segment(delivery_id)
            ),
            None,
        ),
    }
}

/// The `--state` filter for `harvest completion-delivery list`, if the
/// current command is that one and the flag was supplied.
pub const fn completion_delivery_list_state_filter(cli: &Cli) -> Option<&str> {
    match &cli.command {
        Commands::CompletionDelivery {
            command:
                CompletionDeliveryCommand::List {
                    state: Some(state), ..
                },
        } => Some(state.as_str()),
        _ => None,
    }
}

/// Filter a `GET .../completion-deliveries` JSON array response down to rows
/// whose `state` field matches `state` case-insensitively. Passes non-array
/// values through unchanged (defensive; the endpoint always returns an
/// array on success).
pub fn filter_completion_deliveries_by_state(value: &Value, state: &str) -> Value {
    let Some(rows) = value.as_array() else {
        return value.clone();
    };
    Value::Array(
        rows.iter()
            .filter(|row| {
                row.get("state")
                    .and_then(Value::as_str)
                    .is_some_and(|row_state| row_state.eq_ignore_ascii_case(state))
            })
            .cloned()
            .collect(),
    )
}

// Pre-existing clippy::too_many_lines debt (121 lines before issue #605
// touched this file at all; unrelated to completion-callback deliveries).
// Allowed here rather than left broken, matching the precedent already
// established for `DeferredTriggerStart::spawn` in the core crate.
#[allow(clippy::too_many_lines)]
pub fn dead_letter_request(command: &DeadLetterCommand) -> ApiRequest {
    match command {
        DeadLetterCommand::List { limit } => ApiRequest::get(path_with_limit(
            "/dead-letters",
            limit.map(|value| ("limit", value)),
        )),
        DeadLetterCommand::Replay { dead_letter_id } => ApiRequest::post(
            format!("/dead-letters/{}/replay", path_segment(dead_letter_id)),
            None,
        ),
        DeadLetterCommand::BulkReplay {
            activity_name,
            workflow_name,
            queue_name,
            min_attempts,
            failed_after,
            failed_before,
            error_class,
            dlq_reason,
            failure_signature,
            limit,
            dry_run,
            spread_secs,
        } => {
            let mut body = build_bulk_dlq_body(
                activity_name.as_deref(),
                workflow_name.as_deref(),
                queue_name.as_deref(),
                *min_attempts,
                failed_after.as_deref(),
                failed_before.as_deref(),
                error_class.as_deref(),
                dlq_reason.as_deref(),
                failure_signature.as_deref(),
                *limit,
                *dry_run,
            );
            insert_spread_secs(&mut body, *spread_secs);
            ApiRequest::post("/dead-letters/replay", Some(body))
        }
        DeadLetterCommand::BulkDiscard {
            activity_name,
            workflow_name,
            queue_name,
            min_attempts,
            failed_after,
            failed_before,
            error_class,
            dlq_reason,
            failure_signature,
            limit,
            dry_run,
        } => ApiRequest::post(
            "/dead-letters/discard",
            Some(build_bulk_dlq_body(
                activity_name.as_deref(),
                workflow_name.as_deref(),
                queue_name.as_deref(),
                *min_attempts,
                failed_after.as_deref(),
                failed_before.as_deref(),
                error_class.as_deref(),
                dlq_reason.as_deref(),
                failure_signature.as_deref(),
                *limit,
                *dry_run,
            )),
        ),
        DeadLetterCommand::Aggregate {
            group_by,
            time_bucket,
            workflow_name,
            activity_name,
            queue_name,
            since,
            until,
            min_attempts,
            limit_groups,
            samples_per_group,
            json: _,
        } => {
            let mut params: Vec<(&str, String)> = Vec::new();
            for dim in group_by {
                params.push(("group_by", dim.clone()));
            }
            if let Some(tb) = time_bucket {
                params.push(("time_bucket", tb.clone()));
            }
            if let Some(v) = workflow_name {
                params.push(("workflow_name", v.clone()));
            }
            if let Some(v) = activity_name {
                params.push(("activity_name", v.clone()));
            }
            if let Some(v) = queue_name {
                params.push(("queue_name", v.clone()));
            }
            if let Some(v) = since {
                params.push(("since", v.clone()));
            }
            if let Some(v) = until {
                params.push(("until", v.clone()));
            }
            if let Some(v) = min_attempts {
                params.push(("min_attempts", v.to_string()));
            }
            if let Some(v) = limit_groups {
                params.push(("limit_groups", v.to_string()));
            }
            if let Some(v) = samples_per_group {
                params.push(("samples_per_group", v.to_string()));
            }
            ApiRequest::get(format!(
                "/dead-letters/aggregate?{}",
                encode_query_params(&params)
            ))
        }
        DeadLetterCommand::Redrive {
            queue,
            workflow_name,
            dead_lettered_after,
            dead_lettered_before,
            error_contains,
            dead_letter_ids,
            max,
            reason,
            dry_run,
            spread_secs,
        } => {
            let mut body = build_redrive_dlq_body(
                queue.as_deref(),
                workflow_name.as_deref(),
                dead_lettered_after.as_deref(),
                dead_lettered_before.as_deref(),
                error_contains.as_deref(),
                dead_letter_ids,
                *max,
                reason.as_deref(),
                *dry_run,
            );
            insert_spread_secs(&mut body, *spread_secs);
            ApiRequest::post("/dlq/redrive", Some(body))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_redrive_dlq_body(
    queue: Option<&str>,
    workflow_name: Option<&str>,
    dead_lettered_after: Option<&str>,
    dead_lettered_before: Option<&str>,
    error_contains: Option<&str>,
    dead_letter_ids: &[String],
    max: Option<u32>,
    reason: Option<&str>,
    dry_run: bool,
) -> Value {
    let mut body = Map::new();
    insert_string(&mut body, "queue", queue);
    insert_string(&mut body, "workflow_name", workflow_name);
    insert_string(&mut body, "dead_lettered_after", dead_lettered_after);
    insert_string(&mut body, "dead_lettered_before", dead_lettered_before);
    insert_string(&mut body, "error_contains", error_contains);
    insert_string(&mut body, "reason", reason);
    if !dead_letter_ids.is_empty() {
        body.insert("dead_letter_ids".to_string(), json!(dead_letter_ids));
    }
    if let Some(m) = max {
        body.insert("max".to_string(), json!(m));
    }
    if dry_run {
        body.insert("dry_run".to_string(), json!(true));
    }
    Value::Object(body)
}

#[allow(clippy::too_many_arguments)]
fn build_bulk_dlq_body(
    activity_name: Option<&str>,
    workflow_name: Option<&str>,
    queue_name: Option<&str>,
    min_attempts: Option<i32>,
    failed_after: Option<&str>,
    failed_before: Option<&str>,
    error_class: Option<&str>,
    dlq_reason: Option<&str>,
    failure_signature: Option<&str>,
    limit: Option<u32>,
    dry_run: bool,
) -> Value {
    let mut body = Map::new();
    insert_string(&mut body, "activity_name", activity_name);
    insert_string(&mut body, "workflow_name", workflow_name);
    insert_string(&mut body, "queue_name", queue_name);
    if let Some(m) = min_attempts {
        body.insert("min_attempts".to_string(), json!(m));
    }
    insert_string(&mut body, "failed_after", failed_after);
    insert_string(&mut body, "failed_before", failed_before);
    insert_string(&mut body, "error_class", error_class);
    insert_string(&mut body, "dlq_reason", dlq_reason);
    insert_string(&mut body, "failure_signature", failure_signature);
    if let Some(l) = limit {
        body.insert("limit".to_string(), json!(l));
    }
    if dry_run {
        body.insert("dry_run".to_string(), json!(true));
    }
    Value::Object(body)
}

/// Add `--spread-secs` to a redrive or bulk-replay body (issue #1832).
fn insert_spread_secs(body: &mut Value, spread_secs: Option<u64>) {
    if let (Value::Object(map), Some(secs)) = (body, spread_secs) {
        map.insert("spread_secs".to_string(), json!(secs));
    }
}

pub fn gate_request(command: &GateCommand) -> Result<ApiRequest, CliError> {
    match command {
        GateCommand::List => Ok(ApiRequest::get("/admin/gates")),
        GateCommand::Lift { id } => Ok(ApiRequest {
            method: ApiMethod::Delete,
            path: format!("/admin/gates/{}", path_segment(id)),
            body: None,
        }),
        GateCommand::Create {
            scope,
            reason,
            message,
            expires_at,
        } => {
            // Parse scope string: "fleet", "workflow_name=X", "queue=X", "shard_id=N", "owner=X"
            let (scope_kind, scope_value) = if scope == "fleet" {
                ("fleet".to_string(), None::<String>)
            } else if let Some(v) = scope.strip_prefix("workflow_name=") {
                ("workflow_name".to_string(), Some(v.to_string()))
            } else if let Some(v) = scope.strip_prefix("queue=") {
                ("queue".to_string(), Some(v.to_string()))
            } else if let Some(v) = scope.strip_prefix("shard_id=") {
                ("shard_id".to_string(), Some(v.to_string()))
            } else if let Some(v) = scope.strip_prefix("owner=") {
                ("owner".to_string(), Some(v.to_string()))
            } else {
                return Err(CliError::InvalidInput(format!(
                    "unknown scope '{scope}'; expected: fleet, workflow_name=<name>, queue=<name>, shard_id=<N>, or owner=<id>"
                )));
            };
            let mut body = serde_json::json!({
                "scope_kind": scope_kind,
                "reason": reason,
            });
            if let Some(v) = scope_value {
                body["scope_value"] = serde_json::json!(v);
            }
            if let Some(msg) = message {
                body["message"] = serde_json::json!(msg);
            }
            if let Some(exp) = expires_at {
                body["expires_at"] = serde_json::json!(exp);
            }
            Ok(ApiRequest::post("/admin/gates", Some(body)))
        }
    }
}

/// Parse `--weight`. A non-finite number would reach the server as JSON
/// `null`, so the CLI rejects it with a clear message.
pub fn parse_fairness_weight(raw: &str) -> Result<f64, String> {
    let weight: f64 = raw
        .trim()
        .parse()
        .map_err(|e| format!("weight must be a number: {e}"))?;
    if weight.is_finite() {
        Ok(weight)
    } else {
        Err("weight must be a finite number from 0.001 to 1000".to_owned())
    }
}
