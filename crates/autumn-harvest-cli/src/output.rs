//! Response rendering for every output format.

use super::admin_requests::completion_delivery_list_state_filter;
use super::admin_requests::filter_completion_deliveries_by_state;
use super::args::Cli;
use super::args::OutputFormat;
use super::cells::cell_number;
use super::cells::cell_str;
use super::error::CliError;
use super::lineage::format_audit_table;
use super::lineage::format_lineage_summary;
use super::lineage::format_lineage_tree;
use super::lineage::format_run_chain_table;
use super::retirement::format_retirement_check_table;
use super::retirement::retirement_check_wants_table;
use super::tables::backfill_wants_table;
use super::tables::canary_wants_raw_json;
use super::tables::canary_wants_table;
use super::tables::diagnose_wants_raw_json;
use super::tables::diagnose_wants_table;
use super::tables::dlq_aggregate_wants_raw_json;
use super::tables::dlq_aggregate_wants_table;
use super::tables::format_backfill_table;
use super::tables::format_canary_table;
use super::tables::format_diagnose_verdict;
use super::tables::format_dlq_aggregate_table;
use super::tables::format_herd_table;
use super::tables::format_preflight_table;
use super::tables::format_rate_limit_table;
use super::tables::format_shard_health_table;
use super::tables::format_usage_table;
use super::tables::format_version_usage_table;
use super::tables::herd_wants_table;
use super::tables::preflight_wants_table;
use super::tables::rate_limit_wants_table;
use super::tables::shard_health_wants_table;
use super::tables::usage_wants_raw_json;
use super::tables::usage_wants_table;
use super::tables::version_usage_wants_table;
use super::workflow_tables::activity_list_wants_raw_json;
use super::workflow_tables::activity_list_wants_table;
use super::workflow_tables::audit_list_wants_table;
use super::workflow_tables::batch_preview_wants_raw_json;
use super::workflow_tables::batch_preview_wants_table;
use super::workflow_tables::format_activity_list_table;
use super::workflow_tables::format_batch_preview_table;
use super::workflow_tables::format_handoff_table;
use super::workflow_tables::format_queue_coverage_table;
use super::workflow_tables::format_workflow_children_table;
use super::workflow_tables::format_workflow_reachability_table;
use super::workflow_tables::format_workflow_summaries_table;
use super::workflow_tables::handoff_wants_raw_json;
use super::workflow_tables::handoff_wants_table;
use super::workflow_tables::lineage_tree_wants_raw_json;
use super::workflow_tables::lineage_tree_wants_render;
use super::workflow_tables::lineage_tree_wants_summary;
use super::workflow_tables::queue_coverage_wants_raw_json;
use super::workflow_tables::queue_coverage_wants_table;
use super::workflow_tables::run_chain_wants_raw_json;
use super::workflow_tables::run_chain_wants_table;
use super::workflow_tables::workflow_children_wants_raw_json;
use super::workflow_tables::workflow_children_wants_table;
use super::workflow_tables::workflow_reachability_wants_raw_json;
use super::workflow_tables::workflow_reachability_wants_table;
use super::workflow_tables::workflow_summaries_wants_raw_json;
use super::workflow_tables::workflow_summaries_wants_table;
use serde_json::Value;

/// Render a successful response.
///
/// # Errors
///
/// Returns an error if the JSON value cannot be serialized.
pub fn format_output(value: &Value, output: OutputFormat) -> Result<String, CliError> {
    match output {
        OutputFormat::PrettyJson => {
            serde_json::to_string_pretty(value).map_err(CliError::SerializeResponse)
        }
        OutputFormat::Json => serde_json::to_string(value).map_err(CliError::SerializeResponse),
    }
}

pub fn render_response(cli: &Cli, value: &Value) -> Result<String, CliError> {
    let state_filtered = completion_delivery_list_state_filter(cli)
        .map(|state| filter_completion_deliveries_by_state(value, state));
    let value = state_filtered.as_ref().unwrap_or(value);

    if preflight_wants_table(cli) {
        return Ok(format_preflight_table(value));
    }
    if shard_health_wants_table(cli) {
        return Ok(format_shard_health_table(value));
    }
    if canary_wants_table(cli) {
        return Ok(format_canary_table(value));
    }
    if workflow_children_wants_table(cli) {
        return Ok(format_workflow_children_table(value));
    }
    if workflow_summaries_wants_table(cli) {
        return Ok(format_workflow_summaries_table(value));
    }
    if lineage_tree_wants_render(cli) {
        return Ok(if lineage_tree_wants_summary(cli) {
            format_lineage_summary(value)
        } else {
            format_lineage_tree(value)
        });
    }
    if run_chain_wants_table(cli) {
        return Ok(format_run_chain_table(value));
    }
    if batch_preview_wants_table(cli) {
        return Ok(format_batch_preview_table(value));
    }
    if handoff_wants_table(cli) {
        return Ok(format_handoff_table(value));
    }
    if dlq_aggregate_wants_table(cli) {
        return Ok(format_dlq_aggregate_table(value));
    }
    if audit_list_wants_table(cli) {
        return Ok(format_audit_table(value));
    }
    if version_usage_wants_table(cli) {
        return Ok(format_version_usage_table(value));
    }
    if retirement_check_wants_table(cli) {
        return Ok(format_retirement_check_table(value));
    }
    if workflow_reachability_wants_table(cli) {
        return Ok(format_workflow_reachability_table(value));
    }
    if queue_coverage_wants_table(cli) {
        return Ok(format_queue_coverage_table(value));
    }
    if activity_list_wants_table(cli) {
        return Ok(format_activity_list_table(value));
    }
    if backfill_wants_table(cli) {
        return Ok(format_backfill_table(value));
    }
    if herd_wants_table(cli) {
        return Ok(format_herd_table(value));
    }
    if rate_limit_wants_table(cli) {
        return Ok(format_rate_limit_table(value));
    }
    if usage_wants_table(cli) {
        return Ok(format_usage_table(value));
    }
    if diagnose_wants_table(cli) {
        return Ok(format_diagnose_verdict(value));
    }

    let output = if workflow_children_wants_raw_json(cli)
        || workflow_summaries_wants_raw_json(cli)
        || run_chain_wants_raw_json(cli)
        || lineage_tree_wants_raw_json(cli)
        || batch_preview_wants_raw_json(cli)
        || handoff_wants_raw_json(cli)
        || dlq_aggregate_wants_raw_json(cli)
        || canary_wants_raw_json(cli)
        || workflow_reachability_wants_raw_json(cli)
        || queue_coverage_wants_raw_json(cli)
        || activity_list_wants_raw_json(cli)
        || usage_wants_raw_json(cli)
        || diagnose_wants_raw_json(cli)
    {
        OutputFormat::Json
    } else {
        cli.output
    };
    // Issue #756: `render_response` returns ONLY the body. When a list read
    // degraded (a shard was unreachable), the caller emits the partial-
    // availability notice on STDERR via `fanout_partial_notice`. STDOUT stays
    // a clean, parseable body on both paths. No prepended warning line
    // corrupts `workflow list -o json | jq`. (The special table formatters
    // above, usage/dlq_aggregate, render their own unavailable-shard block
    // inline.)
    format_output(value, output)
}

/// Build a human-readable "shard(s) unavailable" notice line from a degraded
/// cross-shard fan-out envelope (issue #756).
///
/// Returns `None` when the body is not a degraded envelope: a bare array on the
/// happy path, or an object with an empty/absent `unavailable_shards`.
pub fn fanout_partial_notice(value: &Value) -> Option<String> {
    let obj = value.as_object()?;
    let unavailable = obj.get("unavailable_shards")?.as_array()?;
    if unavailable.is_empty() {
        return None;
    }
    let status = obj
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("partial");
    let detail: Vec<String> = unavailable
        .iter()
        .map(|shard| {
            let id = cell_number(shard.get("shard_id"));
            let reason = cell_str(shard.get("reason"));
            if reason.is_empty() {
                id
            } else {
                format!("{id}: {reason}")
            }
        })
        .collect();
    Some(format!(
        "WARNING: cross-shard read is {status}; {} shard(s) unavailable: {}",
        unavailable.len(),
        detail.join(", ")
    ))
}
