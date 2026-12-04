//! Version-gate retirement check helpers.

use super::args::ApiRequest;
use super::args::Cli;
use super::args::OutputFormat;
use super::args::VersionUsageStateGroup;
use super::cells::cell_number;
use super::cells::cell_str;
use super::cells::render_table;
use super::commands::Commands;
use super::paths::query_encode;
use serde_json::Value;

// ─── Version-gate retirement check helpers ────────────────────────────────────

pub const fn retirement_check_should_check(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::VersionGateRetirement { check: true, .. }
    )
}

pub fn retirement_check_wants_table(cli: &Cli) -> bool {
    matches!(&cli.command, Commands::VersionGateRetirement { .. })
        && cli.output == OutputFormat::PrettyJson
}

pub fn retirement_check_exit_code(value: &Value) -> i32 {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unavailable");
    // Non-zero on any non-safe outcome
    i32::from(!matches!(status, "safe"))
}

pub fn retirement_check_request(
    change_id: &str,
    min_safe_version: u32,
    workflow_name: Option<&str>,
    state_group: Option<VersionUsageStateGroup>,
    shard_id: Option<i32>,
) -> ApiRequest {
    let mut params: Vec<(&'static str, String)> = Vec::new();
    params.push(("change_id", change_id.to_string()));
    params.push(("min_safe_version", min_safe_version.to_string()));
    if let Some(name) = workflow_name {
        params.push(("workflow_name", name.to_string()));
    }
    if let Some(sg) = state_group {
        params.push(("state_group", sg.as_wire().to_string()));
    }
    if let Some(sid) = shard_id {
        params.push(("shard_id", sid.to_string()));
    }
    let encoded = params
        .iter()
        .map(|(key, value)| format!("{key}={}", query_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    ApiRequest::get(format!("/admin/version-gates/retirement-check?{encoded}"))
}

pub fn format_retirement_check_table(value: &Value) -> String {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let safe = value
        .get("safe_to_retire")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let observed_at = value
        .get("observed_at")
        .and_then(Value::as_str)
        .unwrap_or("-");
    let change_id = value
        .get("filters")
        .and_then(|f| f.get("change_id"))
        .and_then(Value::as_str)
        .unwrap_or("-");
    let min_safe = value
        .get("filters")
        .and_then(|f| f.get("min_safe_version"))
        .and_then(Value::as_i64)
        .map_or_else(|| "-".to_string(), |v| v.to_string());
    let safe_str = if safe { "yes" } else { "no" };
    let header = format!(
        "status: {status}  safe_to_retire: {safe_str}  change_id: {change_id}  min_safe_version: {min_safe}\nobserved_at: {observed_at}"
    );

    let Some(blockers) = value.get("blockers").and_then(Value::as_array) else {
        return format!("{header}\nNo blockers returned.");
    };
    if blockers.is_empty() {
        return format!("{header}\nNo old-version executions found.");
    }

    let mut rows: Vec<Vec<String>> = Vec::with_capacity(blockers.len() + 1);
    rows.push(vec![
        "WORKFLOW".to_string(),
        "VERSION".to_string(),
        "ACTIVE".to_string(),
        "TERMINAL".to_string(),
        "OLDEST_AGE_S".to_string(),
        "NEWEST_AGE_S".to_string(),
        "SHARDS".to_string(),
        "UNAVAILABLE".to_string(),
    ]);
    for blocker in blockers {
        rows.push(vec![
            cell_str(blocker.get("workflow_name")),
            cell_number(blocker.get("recorded_version")),
            cell_number(blocker.get("active_executions")),
            cell_number(blocker.get("terminal_executions")),
            cell_number(blocker.get("oldest_blocker_age_secs")),
            cell_number(blocker.get("newest_blocker_age_secs")),
            retirement_shard_array_cell(blocker, "matched_shards"),
            retirement_shard_array_cell(blocker, "unavailable_shards"),
        ]);
    }

    let table = render_table(&rows);

    format!("{header}\n\n{table}")
}

fn retirement_shard_array_cell(item: &Value, field: &str) -> String {
    let Some(values) = item
        .get("shard_coverage")
        .and_then(|coverage| coverage.get(field))
        .and_then(Value::as_array)
    else {
        return "-".to_string();
    };
    if values.is_empty() {
        return "-".to_string();
    }
    values
        .iter()
        .filter_map(Value::as_i64)
        .map(|value| value.to_string())
        .collect::<Vec<_>>()
        .join(",")
}
