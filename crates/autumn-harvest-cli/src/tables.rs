//! Table renderers for diagnose, usage, DLQ, canary, preflight and shard health.

use super::args::Cli;
use super::args::OutputFormat;
use super::cells::blockers_cell;
use super::cells::bool_cell;
use super::cells::cell_number;
use super::cells::cell_optional_number;
use super::cells::cell_str;
use super::cells::render_table;
use super::cells::roles_cell;
use super::cells::scheduler_cell;
use super::cells::shard_array_cell;
use super::cells::worker_coverage_cell;
use super::commands::Commands;
use super::commands::ShardCommand;
use super::resource_commands::DeadLetterCommand;
use super::resource_commands::RateLimitCommand;
use super::resource_commands::ScheduleCommand;
use super::workflow_commands::WorkflowCommand;
use serde_json::Value;
use std::fmt::Write as _;

pub fn diagnose_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::Diagnose { json: false, .. }
        }
    ) && cli.output == OutputFormat::PrettyJson
}

pub const fn diagnose_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::Diagnose { json: true, .. }
        }
    )
}

/// Render `GET /workflows/{id}/diagnose` as a human-readable verdict
/// (issue #809).
///
/// Leads with the two things an operator reads first: the one-word `health`
/// and the one-sentence `summary`. Then come the discriminated `blocked_on`
/// members. So the actionable field is on screen without a `jq` pipeline. It
/// is the uncovered queue, the open circuit's cooldown, or the awaited
/// signal's name.
pub fn format_diagnose_verdict(value: &Value) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "execution: {}  workflow: {}  state: {}",
        cell_str(value.get("execution_id")),
        cell_str(value.get("workflow_name")),
        cell_str(value.get("state")),
    );
    let _ = writeln!(out, "health:    {}", cell_str(value.get("health")));
    let _ = writeln!(out, "summary:   {}", cell_str(value.get("summary")));

    if let Some(blocked) = value.get("blocked_on").and_then(Value::as_object) {
        let _ = writeln!(
            out,
            "blocked on: {}",
            blocked
                .get("type")
                .map_or("-", |v| v.as_str().unwrap_or("-"))
        );
        // Every member except the discriminator, in the response's own order.
        for (key, member) in blocked.iter().filter(|(k, _)| k.as_str() != "type") {
            let _ = writeln!(out, "  {key}: {}", cell_str(Some(member)));
        }
    }

    if let Some(outcome) = value.get("terminal_outcome").and_then(Value::as_object) {
        let _ = writeln!(out, "terminal outcome:");
        for (key, member) in outcome {
            let _ = writeln!(out, "  {key}: {}", cell_str(Some(member)));
        }
    }

    let reasons = value
        .get("contributing_reason_codes")
        .and_then(Value::as_array)
        .map(|codes| {
            codes
                .iter()
                .map(|c| cell_str(Some(c)))
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default();
    if !reasons.is_empty() {
        let _ = writeln!(out, "contributing reasons: {reasons}");
    }

    let _ = writeln!(
        out,
        "last event: {} ({}s ago)",
        cell_str(value.get("last_event_at")),
        format_f64(value.get("last_event_age_seconds")),
    );
    let wait_set = cell_str(value.get("wait_set"));
    match value.get("wait_set_reason").and_then(Value::as_str) {
        Some(reason) => {
            let _ = writeln!(out, "wait set:   {wait_set} ({reason})");
        }
        None => {
            let _ = writeln!(out, "wait set:   {wait_set}");
        }
    }
    out
}

pub fn usage_wants_table(cli: &Cli) -> bool {
    matches!(&cli.command, Commands::Usage { json: false, .. })
        && cli.output == OutputFormat::PrettyJson
}

pub const fn usage_wants_raw_json(cli: &Cli) -> bool {
    matches!(&cli.command, Commands::Usage { json: true, .. })
}

/// Render the `GET /admin/usage` response as a human-readable table
/// (issue #596). One row per group, plus a header line naming the window,
/// grouping dimension, and status.
pub fn format_usage_table(value: &Value) -> String {
    let status = cell_str(value.get("status"));
    let from = cell_str(value.get("from"));
    let to = cell_str(value.get("to"));
    let group_by = cell_str(value.get("group_by"));
    let mut summary = format!("status: {status}  window: {from} .. {to}  group_by: {group_by}");

    if let Some(unavailable) = value.get("unavailable_shards").and_then(Value::as_array)
        && !unavailable.is_empty()
    {
        let shard_ids: Vec<String> = unavailable
            .iter()
            .map(|s| cell_number(s.get("shard_id")))
            .collect();
        let _ = write!(summary, "  (unavailable shards: {})", shard_ids.join(","));
    }

    let Some(groups) = value.get("groups").and_then(Value::as_array) else {
        return format!("{summary}\nNo usage groups found.");
    };
    if groups.is_empty() {
        return format!("{summary}\nNo usage groups found.");
    }

    let header: Vec<String> = [
        "GROUP",
        "STARTS",
        "COMPLETED",
        "FAILED",
        "CANCELLED",
        "TIMED_OUT",
        "ACT_EXEC",
        "ACT_FAILED",
        "COMPUTE_S",
        "LLM_CALLS",
        "LLM_IN",
        "LLM_OUT",
        "LLM_COST_USD",
        "LLM_UNPRICED",
    ]
    .iter()
    .map(ToString::to_string)
    .collect();

    let mut rows = vec![header];
    for group in groups {
        rows.push(vec![
            cell_str(group.get("group")),
            cell_number(group.get("workflow_starts")),
            cell_number(group.get("completed")),
            cell_number(group.get("failed")),
            cell_number(group.get("cancelled")),
            cell_number(group.get("timed_out")),
            cell_number(group.get("activity_executions")),
            cell_number(group.get("activity_executions_failed")),
            format_f64(group.get("activity_compute_seconds")),
            cell_number(group.get("llm_calls")),
            cell_number(group.get("llm_input_tokens")),
            cell_number(group.get("llm_output_tokens")),
            format_usd_micros(group.get("llm_cost_usd_micros")),
            cell_number(group.get("llm_unpriced_calls")),
        ]);
    }

    let table = render_table(&rows);

    format!("{summary}\n\n{table}")
}

pub fn dlq_aggregate_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Dlq {
            command: DeadLetterCommand::Aggregate { json: false, .. }
        }
    ) && cli.output == OutputFormat::PrettyJson
}

pub const fn dlq_aggregate_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Dlq {
            command: DeadLetterCommand::Aggregate { json: true, .. }
        }
    )
}

/// Render the DLQ aggregation response as a human-readable table.
///
/// One row per group: the hierarchical key columns, the count, the time window,
/// and a comma-joined preview of sample dead-letter IDs.
pub fn format_dlq_aggregate_table(value: &Value) -> String {
    let total = value.get("total").and_then(Value::as_i64).unwrap_or(0);
    let filtered = value
        .get("filtered_total")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let truncated = value
        .get("truncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let Some(groups) = value.get("groups").and_then(Value::as_array) else {
        return format!("total: {total}  filtered: {filtered}\nNo DLQ groups found.");
    };
    if groups.is_empty() {
        return format!("total: {total}  filtered: {filtered}\nNo DLQ groups found.");
    }

    // Collect the union of key field names (in first-seen order), skipping the
    // `_other` rollup marker so it does not create a phantom column.
    let mut key_cols: Vec<String> = Vec::new();
    for group in groups {
        if let Some(obj) = group.get("key").and_then(Value::as_object) {
            for name in obj.keys() {
                if name != "_other" && !key_cols.iter().any(|c| c == name) {
                    key_cols.push(name.clone());
                }
            }
        }
    }

    let mut header: Vec<String> = key_cols.iter().map(|c| c.to_uppercase()).collect();
    header.push("COUNT".to_string());
    header.push("FIRST_SEEN".to_string());
    header.push("LAST_SEEN".to_string());
    header.push("SAMPLES".to_string());

    let mut rows = vec![header];
    for group in groups {
        let key = group.get("key");
        let is_other = key
            .and_then(|k| k.get("_other"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let mut row: Vec<String> = Vec::new();
        for (idx, col) in key_cols.iter().enumerate() {
            if is_other {
                // The `_other` rollup has no per-dimension key; label the first
                // column and leave the rest blank.
                row.push(if idx == 0 {
                    "(other)".to_string()
                } else {
                    String::new()
                });
            } else {
                row.push(cell_str(key.and_then(|k| k.get(col))));
            }
        }
        row.push(cell_number(group.get("count")));
        row.push(cell_str(group.get("first_seen")));
        row.push(cell_str(group.get("last_seen")));
        let samples = group
            .get("sample_dead_letter_ids")
            .and_then(Value::as_array)
            .map(|ids| {
                ids.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .unwrap_or_default();
        row.push(samples);
        rows.push(row);
    }

    let table = render_table(&rows);

    let mut summary = format!("total: {total}  filtered: {filtered}");
    if truncated {
        summary.push_str("  (long tail rolled into _other)");
    }
    format!("{summary}\n\n{table}")
}

pub fn backfill_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Schedule {
            command: ScheduleCommand::Backfill { .. }
        }
    ) && cli.output == OutputFormat::PrettyJson
}

pub fn rate_limit_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::RateLimit {
            command: RateLimitCommand::Status
        }
    ) && cli.output == OutputFormat::PrettyJson
}

pub fn format_rate_limit_table(value: &Value) -> String {
    let Some(items) = value.as_array().filter(|v| !v.is_empty()) else {
        return "No rate limit buckets found.".to_string();
    };

    let mut rows: Vec<Vec<String>> = Vec::with_capacity(items.len() + 1);
    rows.push(vec![
        "KEY".to_string(),
        "REFILL_RATE".to_string(),
        "BURST_CAPACITY".to_string(),
        "CURRENT_TOKENS".to_string(),
        "LAST_REFILLED_AT".to_string(),
    ]);

    for item in items {
        rows.push(vec![
            cell_str(item.get("key")),
            format_f64(item.get("refill_rate")),
            format_f64(item.get("burst")),
            format_f64(item.get("tokens")),
            cell_str(item.get("last_refilled_at")),
        ]);
    }

    render_table(&rows)
}

/// Millionths of a US dollar as dollars with six decimals (issue #1996).
///
/// An absent field, as from an older server, stays blank.
pub fn format_usd_micros(value: Option<&Value>) -> String {
    value
        .and_then(Value::as_i64)
        .map_or_else(String::new, |micros| {
            let sign = if micros < 0 { "-" } else { "" };
            let abs = micros.unsigned_abs();
            format!("{sign}{}.{:06}", abs / 1_000_000, abs % 1_000_000)
        })
}

fn format_f64(value: Option<&Value>) -> String {
    value
        .and_then(Value::as_f64)
        .map_or_else(String::new, |number| format!("{number:.2}"))
}

pub fn format_backfill_table(value: &Value) -> String {
    let status = value.get("status").and_then(Value::as_str).unwrap_or("-");
    let name = value.get("name").and_then(Value::as_str).unwrap_or("-");
    let kind = value.get("kind").and_then(Value::as_str).unwrap_or("-");
    let from = value.get("from").and_then(Value::as_str).unwrap_or("-");
    let to = value.get("to").and_then(Value::as_str).unwrap_or("-");
    let total = value.get("total").and_then(Value::as_u64).unwrap_or(0);
    let dispatched = value.get("dispatched").and_then(Value::as_u64).unwrap_or(0);
    let skipped = value.get("skipped").and_then(Value::as_u64).unwrap_or(0);
    let failed = value.get("failed").and_then(Value::as_u64).unwrap_or(0);

    let mut out = String::new();
    let _ = writeln!(out, "status: {status}  kind: {kind}  name: {name}");
    let _ = writeln!(out, "window: {from} \u{2192} {to}");
    let _ = writeln!(
        out,
        "total: {total}  dispatched: {dispatched}  skipped: {skipped}  failed: {failed}"
    );

    // Skipped reasons
    if let Some(reasons) = value
        .get("skipped_reasons")
        .and_then(Value::as_object)
        .filter(|r| !r.is_empty())
    {
        let parts: Vec<String> = reasons
            .iter()
            .map(|(k, v)| format!("{k}={}", v.as_u64().unwrap_or(0)))
            .collect();
        let _ = writeln!(out, "skipped reasons: {}", parts.join(", "));
    }

    // Planned timestamps
    if let Some(timestamps) = value.get("planned_timestamps").and_then(Value::as_array) {
        if timestamps.is_empty() {
            out.push_str("\nNo timestamps planned.\n");
        } else {
            let _ = writeln!(out, "\nPlanned timestamps ({}):", timestamps.len());
            for ts in timestamps {
                let ts_str = ts.as_str().unwrap_or("-");
                let _ = writeln!(out, "  {ts_str}");
            }
        }
    }

    // Partial shard failures
    if let Some(failures) = value
        .get("partial_shard_failures")
        .and_then(Value::as_array)
        .filter(|f| !f.is_empty())
    {
        out.push_str("\nShard failures:\n");
        for f in failures {
            let shard_id = f.get("shard_id").and_then(Value::as_i64).unwrap_or(-1);
            let reason = f.get("reason").and_then(Value::as_str).unwrap_or("-");
            let _ = writeln!(out, "  shard {shard_id}: {reason}");
        }
    }

    // Paused schedule warning (DAG backfill with include_paused=true)
    if let Some(warning) = value.get("paused_schedule_warning").and_then(Value::as_str) {
        let _ = writeln!(out, "\nWARNING: {warning}");
    }

    out
}

pub fn herd_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Schedule {
            command: ScheduleCommand::Herd { .. }
        }
    ) && cli.output == OutputFormat::PrettyJson
}

/// The names of the schedules in `value`, an array of `{id, name}` objects.
fn herd_names(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|refs| {
            refs.iter()
                .map(|r| {
                    let name = r.get("name").and_then(Value::as_str).unwrap_or("");
                    if name.is_empty() {
                        r.get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("-")
                            .to_string()
                    } else {
                        name.to_string()
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Render a `GET /admin/schedules/herd` report as text.
pub fn format_herd_table(value: &Value) -> String {
    let text = |key: &str| value.get(key).and_then(Value::as_str).unwrap_or("-");
    let number = |key: &str| value.get(key).and_then(Value::as_u64).unwrap_or(0);

    let mut out = String::new();
    let _ = writeln!(out, "window: {} \u{2192} {}", text("from"), text("until"));
    let _ = writeln!(
        out,
        "bucket: {}s  min herd: {}  fires: {}  herds: {}",
        number("bucket_secs"),
        number("min_herd"),
        number("fires"),
        number("spot_count"),
    );
    if text("status") == "partial" {
        let _ = writeln!(
            out,
            "WARNING: a shard did not answer, so the report is partial."
        );
    }

    let spots = value.get("spots").and_then(Value::as_array);
    match spots {
        Some(spots) if !spots.is_empty() => {
            let _ = writeln!(out, "\nHerds, largest first:");
            let mut rows = vec![vec![
                "AT".to_string(),
                "SIZE".to_string(),
                "SCHEDULES".to_string(),
            ]];
            for spot in spots {
                let size = spot.get("size").and_then(Value::as_u64).unwrap_or(0);
                rows.push(vec![
                    cell_str(spot.get("at")),
                    size.to_string(),
                    herd_names(spot.get("schedules")).join(", "),
                ]);
            }
            let _ = writeln!(out, "{}", render_table(&rows));
            let shown = spots.len() as u64;
            if number("spot_count") > shown {
                let _ = writeln!(
                    out,
                    "({} more not shown; raise --limit)",
                    number("spot_count") - shown
                );
            }
        }
        _ => out.push_str("\nNo herds in the window.\n"),
    }

    if let Some(offenders) = value
        .get("offenders")
        .and_then(Value::as_array)
        .filter(|o| !o.is_empty())
    {
        let _ = writeln!(out, "\nMove these schedules first:");
        let mut rows = vec![vec![
            "SCHEDULE".to_string(),
            "HERDS".to_string(),
            "JITTER".to_string(),
        ]];
        for offender in offenders {
            let herds = offender.get("spots").and_then(Value::as_u64).unwrap_or(0);
            let jitter = offender
                .get("jitter_secs")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            rows.push(vec![
                cell_str(offender.get("name")),
                herds.to_string(),
                format!("{jitter}s"),
            ]);
        }
        let _ = writeln!(out, "{}", render_table(&rows));
    }

    for (key, label) in [
        ("unanchored", "Not forecast (interval schedules)"),
        ("inactive", "Not forecast (paused, exhausted or unparsable)"),
        ("truncated", "Cut short (too many fires to forecast)"),
    ] {
        let names = herd_names(value.get(key));
        if !names.is_empty() {
            let _ = writeln!(out, "\n{label}: {}", names.join(", "));
        }
    }
    out
}

pub fn preflight_wants_table(cli: &Cli) -> bool {
    matches!(&cli.command, Commands::Preflight) && cli.output == OutputFormat::PrettyJson
}

pub fn canary_wants_table(cli: &Cli) -> bool {
    matches!(&cli.command, Commands::Canary { json: false, .. })
        && cli.output == OutputFormat::PrettyJson
}

pub const fn canary_should_gate(cli: &Cli) -> bool {
    matches!(&cli.command, Commands::Canary { .. })
}

pub const fn canary_wants_raw_json(cli: &Cli) -> bool {
    matches!(&cli.command, Commands::Canary { json: true, .. })
}

pub fn canary_exit_code(value: &Value) -> i32 {
    match value.get("verdict").and_then(Value::as_str) {
        Some("pass") => 0,
        _ => 1,
    }
}

#[allow(clippy::too_many_lines)]
pub fn format_canary_table(value: &Value) -> String {
    let verdict = value
        .get("verdict")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_uppercase();
    let sampled = value.get("sampled").and_then(Value::as_u64).unwrap_or(0);
    let succeeded = value
        .get("replay_succeeded")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let failed = value
        .get("replay_failed")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let truncated = value
        .get("truncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut out = String::new();
    let _ = writeln!(
        out,
        "Canary Verdict: {verdict}\nSampled: {sampled} (succeeded: {succeeded}, failed: {failed}, truncated: {truncated})"
    );

    // Summary by type
    if let Some(summary_map) = value
        .get("summary_by_type")
        .and_then(Value::as_object)
        .filter(|m| !m.is_empty())
    {
        let mut rows = Vec::with_capacity(summary_map.len() + 1);
        rows.push(vec![
            "WORKFLOW TYPE".to_string(),
            "SAMPLED".to_string(),
            "SUCCEEDED".to_string(),
            "FAILED".to_string(),
        ]);

        // Sort keys for deterministic output
        let mut keys: Vec<&String> = summary_map.keys().collect();
        keys.sort();

        for name in keys {
            let summary = &summary_map[name];
            let s_sampled = summary.get("sampled").and_then(Value::as_u64).unwrap_or(0);
            let s_succeeded = summary
                .get("replay_succeeded")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let s_failed = summary
                .get("replay_failed")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            rows.push(vec![
                name.clone(),
                s_sampled.to_string(),
                s_succeeded.to_string(),
                s_failed.to_string(),
            ]);
        }

        let table = render_table(&rows);

        let _ = writeln!(out, "\nSummary by Workflow Type:\n{table}");
    }

    // Failure details
    if let Some(details) = value
        .get("details")
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
    {
        let mut rows = Vec::with_capacity(details.len() + 1);
        rows.push(vec![
            "EXECUTION ID".to_string(),
            "WORKFLOW TYPE".to_string(),
            "KIND".to_string(),
            "EVENT IDX".to_string(),
            "ERROR".to_string(),
        ]);

        for failure in details {
            let execution_id = failure
                .get("execution_id")
                .and_then(Value::as_str)
                .unwrap_or("-");
            let w_name = failure
                .get("workflow_name")
                .and_then(Value::as_str)
                .unwrap_or("-");
            let kind = failure.get("kind").and_then(Value::as_str).unwrap_or("-");
            let event_idx = failure
                .get("event_index")
                .and_then(Value::as_u64)
                .map_or_else(|| "-".to_string(), |idx| idx.to_string());
            let error = failure.get("error").and_then(Value::as_str).unwrap_or("-");

            rows.push(vec![
                execution_id.to_string(),
                w_name.to_string(),
                kind.to_string(),
                event_idx,
                error.to_string(),
            ]);
        }

        let table = render_table(&rows);

        let _ = writeln!(out, "\nReplay Failures:\n{table}");

        // Additional diagnostic details (expected vs actual) if present
        for failure in details {
            let expected = failure.get("expected").and_then(Value::as_str);
            let actual = failure.get("actual").and_then(Value::as_str);
            if expected.is_some() || actual.is_some() {
                let exec_id = failure
                    .get("execution_id")
                    .and_then(Value::as_str)
                    .unwrap_or("-");
                let _ = writeln!(out, "\nDiagnostic details for execution {exec_id}:");
                if let Some(exp) = expected {
                    let _ = writeln!(out, "  Expected: {exp}");
                }
                if let Some(act) = actual {
                    let _ = writeln!(out, "  Actual:   {act}");
                }
            }
        }
    }

    out
}

pub fn shard_health_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Shard {
            command: ShardCommand::Health { .. }
        }
    ) && cli.output == OutputFormat::PrettyJson
}

pub const fn shard_health_should_gate(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Shard {
            command: ShardCommand::Health { .. }
        }
    )
}

pub fn preflight_exit_code(value: &Value) -> i32 {
    match value.get("overall_status").and_then(Value::as_str) {
        Some("pass") => 0,
        Some("warn") => 2,
        _ => 1,
    }
}

pub fn shard_health_exit_code(value: &Value) -> i32 {
    let Some(shards) = value.get("shards").and_then(Value::as_array) else {
        return 1;
    };
    let has_non_ready_gate_target = shards.iter().any(|shard| {
        let readiness = shard.get("readiness").and_then(Value::as_str);
        if readiness == Some("ready") {
            return false;
        }
        let candidate = shard
            .get("candidate")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let writable = shard
            .get("roles")
            .and_then(Value::as_array)
            .is_some_and(|roles| roles.iter().any(|role| role.as_str() == Some("writable")));
        candidate || writable
    });
    i32::from(has_non_ready_gate_target)
}

pub const fn version_usage_should_guard(cli: &Cli) -> bool {
    matches!(&cli.command, Commands::VersionUsage { guard: true, .. })
}

pub fn version_usage_wants_table(cli: &Cli) -> bool {
    matches!(&cli.command, Commands::VersionUsage { .. }) && cli.output == OutputFormat::PrettyJson
}

pub fn version_usage_guard_exit_code(value: &Value) -> i32 {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unavailable");
    if matches!(status, "partial" | "unavailable") {
        return 1;
    }
    let active = value
        .get("items")
        .and_then(Value::as_array)
        .map_or(0, |items| {
            items
                .iter()
                .filter_map(|item| item.get("active_executions").and_then(Value::as_i64))
                .sum::<i64>()
        });
    i32::from(active > 0)
}

pub fn format_preflight_table(value: &Value) -> String {
    let overall = value
        .get("overall_status")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let observed_at = value
        .get("observed_at")
        .and_then(Value::as_str)
        .unwrap_or("-");
    let Some(checks) = value.get("checks").and_then(Value::as_array) else {
        return format!(
            "overall_status: {overall}\nobserved_at: {observed_at}\nNo checks returned."
        );
    };

    let mut rows = Vec::with_capacity(checks.len() + 1);
    rows.push(vec![
        "STATUS".to_string(),
        "CHECK".to_string(),
        "SCOPE".to_string(),
        "SUMMARY".to_string(),
    ]);
    for check in checks {
        let shards = check
            .get("affected_shards")
            .and_then(Value::as_array)
            .filter(|values| !values.is_empty())
            .map_or_else(
                || "-".to_string(),
                |values| {
                    let ids = values
                        .iter()
                        .filter_map(Value::as_i64)
                        .map(|id| id.to_string())
                        .collect::<Vec<_>>()
                        .join(",");
                    format!("shards={ids}")
                },
            );
        rows.push(vec![
            cell_str(check.get("status")),
            cell_str(check.get("name")),
            shards,
            cell_str(check.get("summary")),
        ]);
    }

    let table = render_table(&rows);

    let findings = format_preflight_findings(checks);
    if findings.is_empty() {
        format!("overall_status: {overall}\nobserved_at: {observed_at}\n\n{table}")
    } else {
        format!("overall_status: {overall}\nobserved_at: {observed_at}\n\n{table}\n\n{findings}")
    }
}

/// Render the per-check detail block the summary table cannot show.
///
/// The table's `SUMMARY` column carries only a check's one-line verdict. Table
/// mode hides what an operator needs to act: the unresolved references in
/// `details.failures`, and the check's `remediation`. Shown beneath the table,
/// they make a failing `harvest preflight` (and its non-zero exit in CI)
/// actionable without `--output json | jq`.
///
/// Only non-`pass` checks contribute, and only when they carry at least one
/// failure or a remediation. So the output of a healthy fleet is unchanged.
pub fn format_preflight_findings(checks: &[Value]) -> String {
    let mut blocks = Vec::new();
    for check in checks {
        let status = check.get("status").and_then(Value::as_str).unwrap_or("");
        if status == "pass" {
            continue;
        }
        let name = check
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("(unnamed)");
        let mut lines = vec![format!("{name} ({status})")];
        if let Some(failures) = check
            .get("details")
            .and_then(|details| details.get("failures"))
            .and_then(Value::as_array)
        {
            for failure in failures {
                lines.push(format!("  - {}", preflight_failure_text(failure)));
            }
        }
        if let Some(remediation) = check.get("remediation").and_then(Value::as_str) {
            lines.push(format!("  remediation: {remediation}"));
        }
        if lines.len() > 1 {
            blocks.push(lines.join("\n"));
        }
    }
    blocks.join("\n\n")
}

/// A `details.failures` entry is a plain string for some checks (catalog
/// consistency, worker coverage). It is a structured object for others
/// (schedule resolvability). Render both without dropping information.
fn preflight_failure_text(failure: &Value) -> String {
    failure
        .as_str()
        .map_or_else(|| failure.to_string(), ToString::to_string)
}

pub fn format_shard_health_table(value: &Value) -> String {
    let overall = value
        .get("overall_readiness")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let observed_at = value
        .get("observed_at")
        .and_then(Value::as_str)
        .unwrap_or("-");
    let Some(shards) = value.get("shards").and_then(Value::as_array) else {
        return format!(
            "overall_readiness: {overall}\nobserved_at: {observed_at}\nNo shard rows returned."
        );
    };

    let mut rows = Vec::with_capacity(shards.len() + 1);
    rows.push(vec![
        "SHARD".to_string(),
        "ROLES".to_string(),
        "READY".to_string(),
        "REACH".to_string(),
        "SCHEMA".to_string(),
        "WORKERS".to_string(),
        "SCHED".to_string(),
        "QUEUE".to_string(),
        "DLQ".to_string(),
        "BLOCKERS".to_string(),
    ]);
    for shard in shards {
        rows.push(vec![
            cell_number(shard.get("shard_id")),
            roles_cell(shard),
            cell_str(shard.get("readiness")),
            bool_cell(shard.get("reachable")),
            bool_cell(shard.get("schema").and_then(|schema| schema.get("ready"))),
            worker_coverage_cell(shard),
            scheduler_cell(shard),
            cell_number(
                shard
                    .get("queue_depth")
                    .and_then(|summary| summary.get("total_pending")),
            ),
            cell_optional_number(shard.get("dlq").and_then(|summary| summary.get("count"))),
            blockers_cell(shard),
        ]);
    }

    let table = render_table(&rows);

    format!("overall_readiness: {overall}\nobserved_at: {observed_at}\n\n{table}")
}

pub fn format_version_usage_table(value: &Value) -> String {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let observed_at = value
        .get("observed_at")
        .and_then(Value::as_str)
        .unwrap_or("-");
    let Some(items) = value.get("items").and_then(Value::as_array) else {
        return format!(
            "status: {status}\nobserved_at: {observed_at}\nNo version usage rows returned."
        );
    };
    if items.is_empty() {
        return format!(
            "status: {status}\nobserved_at: {observed_at}\nNo version usage rows found."
        );
    }

    let mut rows = Vec::with_capacity(items.len() + 1);
    rows.push(vec![
        "WORKFLOW".to_string(),
        "CHANGE ID".to_string(),
        "VERSION".to_string(),
        "ACTIVE".to_string(),
        "TERMINAL".to_string(),
        "OLDEST_AGE_S".to_string(),
        "NEWEST_AGE_S".to_string(),
        "SHARDS".to_string(),
        "UNAVAILABLE".to_string(),
    ]);
    for item in items {
        rows.push(vec![
            cell_str(item.get("workflow_name")),
            cell_str(item.get("change_id")),
            cell_number(item.get("recorded_version")),
            cell_number(item.get("active_executions")),
            cell_number(item.get("terminal_executions")),
            cell_number(item.get("oldest_matching_execution_age_secs")),
            cell_number(item.get("newest_matching_execution_age_secs")),
            shard_array_cell(item, "matched_shards"),
            shard_array_cell(item, "unavailable_shards"),
        ]);
    }

    let table = render_table(&rows);

    format!("status: {status}\nobserved_at: {observed_at}\n\n{table}")
}
