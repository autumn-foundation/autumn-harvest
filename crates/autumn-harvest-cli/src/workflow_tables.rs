//! Table renderers for reachability, activities, queue coverage, handoffs and workflow lists.

use super::args::ApiRequest;
use super::args::Cli;
use super::args::OutputFormat;
use super::cells::bool_cell;
use super::cells::cell_number;
use super::cells::cell_optional_number;
use super::cells::cell_optional_str;
use super::cells::cell_str;
use super::cells::render_table;
use super::cells::shard_array_cell;
use super::commands::AuditCommand;
use super::commands::Commands;
use super::commands::WorkflowTypesCommand;
use super::paths::query_encode;
use super::resource_commands::ActivityCommand;
use super::resource_commands::BatchCommand;
use super::resource_commands::QueueCommand;
use super::workflow_commands::HandoffCommand;
use super::workflow_commands::WorkflowCommand;
use serde_json::Value;

// ─── Workflow-type reachability helpers (issue #520) ──────────────────────────

pub fn workflow_reachability_request(command: &WorkflowTypesCommand) -> ApiRequest {
    let WorkflowTypesCommand::Reachability { workflow_type, .. } = command;
    workflow_type.as_ref().map_or_else(
        || ApiRequest::get("/admin/workflow-types/reachability"),
        |value| {
            ApiRequest::get(format!(
                "/admin/workflow-types/reachability?workflow_type={}",
                query_encode(value)
            ))
        },
    )
}

pub const fn workflow_reachability_should_gate(cli: &Cli) -> bool {
    matches!(&cli.command, Commands::WorkflowTypes { .. })
}

/// `batch submit --dry-run` renders the preview as a table by default (#769).
///
/// Pass `--json` for the raw preview body. A real submit (no `--dry-run`) falls
/// through to the default JSON renderer, so its `{batch_job_id}` output is
/// unchanged.
pub fn batch_preview_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Batch {
            command: BatchCommand::Submit {
                dry_run: true,
                json: false,
                ..
            }
        }
    ) && cli.output == OutputFormat::PrettyJson
}

pub const fn batch_preview_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Batch {
            command: BatchCommand::Submit {
                dry_run: true,
                json: true,
                ..
            }
        }
    )
}

/// Render a #769 dry-run batch preview as a human-readable table.
pub fn format_batch_preview_table(value: &Value) -> String {
    use std::fmt::Write as _;

    let action = cell_str(value.get("action"));
    let matched = cell_number(value.get("matched_count"));
    let truncated = value
        .get("sample_truncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut out = String::new();
    out.push_str("DRY RUN — no changes made\n");
    let _ = writeln!(out, "action:        {action}");
    let _ = writeln!(out, "matched_count: {matched}");

    if let Some(per_shard) = value.get("per_shard").and_then(Value::as_array)
        && !per_shard.is_empty()
    {
        out.push_str("per_shard:\n");
        for s in per_shard {
            let _ = writeln!(
                out,
                "  shard {:<4} {}",
                cell_number(s.get("shard_id")),
                cell_number(s.get("matched_count"))
            );
        }
    }

    let sample = value
        .get("sample")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let _ = writeln!(out, "sample ({} shown):", sample.len());
    let _ = writeln!(
        out,
        "  {:<38} {:<24} STATE",
        "EXECUTION_ID", "WORKFLOW_NAME"
    );
    for row in &sample {
        let _ = writeln!(
            out,
            "  {:<38} {:<24} {}",
            cell_str(row.get("execution_id")),
            cell_str(row.get("workflow_name")),
            cell_str(row.get("state")),
        );
    }
    if truncated {
        let _ = writeln!(
            out,
            "(sample truncated: {} of {matched} shown)",
            sample.len()
        );
    }
    out
}

pub fn workflow_reachability_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::WorkflowTypes {
            command: WorkflowTypesCommand::Reachability { json: false, .. }
        }
    ) && cli.output == OutputFormat::PrettyJson
}

pub const fn workflow_reachability_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::WorkflowTypes {
            command: WorkflowTypesCommand::Reachability { json: true, .. }
        }
    )
}

/// Exit `2` when the report is unsafe to deploy against:
///
/// - `partial`/`unavailable` cross-shard status: an incomplete answer must never
///   be mistaken for "safe to remove".
/// - Any `orphaned` verdict: a handler was already removed but runs are still live.
/// - When a `--type` filter is active: also block on `in_use`. Without a filter
///   the command is a fleet-wide monitor. There `in_use` is the normal state for
///   any type with running workflows and should not block. With a filter the
///   operator asks "can I delete this specific handler?". `in_use` means "no":
///   live runs would become orphaned the moment the handler is removed.
///
/// Exit `0` otherwise.
pub fn workflow_reachability_exit_code(value: &Value) -> i32 {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unavailable");
    if matches!(status, "partial" | "unavailable") {
        return 2;
    }
    // `filter` is the echo of the `--type` query param: present → single-type check.
    let type_filter_active = value.get("filter").and_then(Value::as_str).is_some();
    let blocking_verdict = if type_filter_active {
        // Pre-removal check: any non-safe verdict blocks.
        |v: &str| matches!(v, "orphaned" | "in_use")
    } else {
        // Fleet monitor: only already-broken (orphaned) types block.
        |v: &str| v == "orphaned"
    };
    let any_blocking = value
        .get("items")
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items.iter().any(|item| {
                item.get("verdict")
                    .and_then(Value::as_str)
                    .is_some_and(blocking_verdict)
            })
        });
    if any_blocking { 2 } else { 0 }
}

pub fn format_workflow_reachability_table(value: &Value) -> String {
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
            "status: {status}\nobserved_at: {observed_at}\nNo workflow types returned."
        );
    };

    let mut rows = Vec::with_capacity(items.len() + 1);
    rows.push(vec![
        "WORKFLOW_TYPE".to_string(),
        "REGISTERED".to_string(),
        "NON_TERMINAL".to_string(),
        "OLDEST_AGE_S".to_string(),
        "VERDICT".to_string(),
    ]);
    for item in items {
        rows.push(vec![
            cell_str(item.get("workflow_type")),
            bool_cell(item.get("registered")),
            cell_number(item.get("non_terminal_count")),
            cell_number(item.get("oldest_non_terminal_age_secs")),
            cell_str(item.get("verdict")),
        ]);
    }

    let table = render_table(&rows);

    let unavailable = value
        .get("shards")
        .and_then(Value::as_array)
        .map(|shards| {
            shards
                .iter()
                .filter(|shard| shard.get("status").and_then(Value::as_str) == Some("unavailable"))
                .filter_map(|shard| shard.get("shard_id").and_then(Value::as_i64))
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let footer = if unavailable.is_empty() {
        String::new()
    } else {
        format!(
            "\n\nWARNING: unavailable shards [{}] — verdicts are provisional, not safe-to-remove.",
            unavailable.join(", ")
        )
    };

    format!("status: {status}\nobserved_at: {observed_at}\n\n{table}{footer}")
}

// ─── Per-activity-type pause helpers (issue #807) ─────────────────────────────

/// `harvest activity list` renders the table by default; `--json` opts out.
///
/// Mirrors the `--json`-flag idiom of the other list reads (dlq aggregate,
/// workflow-types reachability, queue coverage). The queue-pause sibling ships
/// no renderer at all, but `queue list-paused` returns only held queues. This
/// read returns the whole registered catalogue. That is long enough that raw
/// JSON is unreadable mid-incident.
pub fn activity_list_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Activity {
            command: ActivityCommand::List { json: false }
        }
    ) && cli.output == OutputFormat::PrettyJson
}

pub const fn activity_list_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Activity {
            command: ActivityCommand::List { json: true }
        }
    )
}

/// Render `GET /activities` (issue #807) as an operator-readable table.
///
/// `status` is a header line, not a column, because it qualifies every row at
/// once. On a partial read `PAUSED: no` means only "not held on the shards
/// that answered". An operator who reads a negative during an incident must
/// see the degradation before trusting it. The per-shard detail is not
/// repeated here. `run_cli` already emits it on STDERR via
/// `fanout_partial_notice`, keeping STDOUT a single clean table.
///
/// `LOCAL` earns a column despite being niche. A local activity runs inline on
/// the workflow worker and never takes a task-queue row, so a hold on one holds
/// nothing. A `PAUSED: yes` / `LOCAL: yes` row is a no-op hold, and that is
/// invisible without the column. `REGISTERED` is the mistyped-hold signal. A
/// held name this process has no catalogue entry for is still listed, flagged
/// `no`.
///
/// `SCOPE` earns one for the same reason (issue #807 review). It is the second
/// way `PAUSED: yes` can be a lie. A fleet-wide pause that only reached some
/// shards writes rows byte-identical to a complete hold. It writes *no* row on
/// the shards it missed. So `partial_fleet` is the only signal that part of
/// the fleet is still dispatching. Under `--json` only, the one field that
/// contradicts the headline answer would hide behind a flag nobody uses
/// mid-incident. The remaining fields (`scope_shard_id`, `provenance_uniform`,
/// the per-shard `shards` array) stay `--json` territory. They matter when
/// reconciling a disagreeing hold, not when answering "is this held?".
pub fn format_activity_list_table(value: &Value) -> String {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let Some(items) = value.get("activities").and_then(Value::as_array) else {
        return format!("status: {status}\nNo activities returned.");
    };
    if items.is_empty() {
        return format!("status: {status}\nNo activities found.");
    }

    let mut rows = Vec::with_capacity(items.len() + 1);
    rows.push(vec![
        "ACTIVITY".to_string(),
        "QUEUE".to_string(),
        "REGISTERED".to_string(),
        "LOCAL".to_string(),
        "PAUSED".to_string(),
        "SCOPE".to_string(),
        "HELD".to_string(),
        "REASON".to_string(),
        "PAUSED_BY".to_string(),
    ]);
    for item in items {
        rows.push(vec![
            cell_str(item.get("activity_name")),
            cell_str(item.get("queue_name")),
            bool_cell(item.get("registered")),
            bool_cell(item.get("is_local")),
            bool_cell(item.get("paused")),
            cell_str(item.get("effective_scope")),
            cell_number(item.get("held_task_count")),
            cell_str(item.get("paused_reason")),
            cell_str(item.get("paused_actor")),
        ]);
    }

    let table = render_table(&rows);

    format!("status: {status}\n\n{table}")
}

// ─── Queue coverage helpers (issue #774) ───────────────────────────────────

pub fn queue_coverage_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Queue {
            command: QueueCommand::Coverage { json: false, .. }
        }
    ) && cli.output == OutputFormat::PrettyJson
}

pub const fn queue_coverage_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Queue {
            command: QueueCommand::Coverage { json: true, .. }
        }
    )
}

pub const fn queue_coverage_should_gate(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Queue {
            command: QueueCommand::Coverage { .. }
        }
    )
}

/// Exit `2` when the report is unsafe to deploy against:
///
/// - `partial`/`unavailable` cross-shard status: an incomplete answer must
///   never be mistaken for "fully covered".
/// - Any queue reported `uncovered: true`: pending work with zero live
///   pollers, the exact deploy hazard this gate exists to catch.
///
/// Exit `0` otherwise.
pub fn queue_coverage_exit_code(value: &Value) -> i32 {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unavailable");
    if matches!(status, "partial" | "unavailable") {
        return 2;
    }
    let uncovered = value
        .get("uncovered")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if uncovered { 2 } else { 0 }
}

/// True for `queue coverage --strict` (issue #2479).
pub const fn queue_coverage_is_strict(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Queue {
            command: QueueCommand::Coverage { strict: true, .. }
        }
    )
}

/// Why `queue coverage --strict` fails, or `None` when it passes (issue
/// #2479).
///
/// A missing or `null` list fails. An older server omits the field, and a
/// server with no runtime reports `null`. A gate must not pass on an
/// answer that it cannot check.
pub fn queue_coverage_strict_failure(value: &Value) -> Option<String> {
    if !value
        .get("unpolled_declared_queues")
        .is_some_and(Value::is_array)
    {
        return Some(
            "the server does not report unpolled_declared_queues: upgrade it, or retry once \
             its runtime has started"
                .to_string(),
        );
    }
    let unpolled = queue_coverage_unpolled(value);
    (!unpolled.is_empty()).then(|| {
        format!(
            "declared queues with no live poller: {}",
            unpolled.join(", ")
        )
    })
}

/// The declared queues with no live poller (issue #2479).
pub fn queue_coverage_unpolled(value: &Value) -> Vec<&str> {
    value
        .get("unpolled_declared_queues")
        .and_then(Value::as_array)
        .map(|names| names.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

/// "NOTE: declared queues .." footer, or empty when each declared queue has
/// a live poller (issue #2479).
pub fn queue_coverage_unpolled_note(value: &Value) -> String {
    let unpolled = queue_coverage_unpolled(value);
    if unpolled.is_empty() {
        String::new()
    } else {
        format!(
            "\n\nNOTE: declared queues with no live poller (a run on them waits; --strict exits 2): {}",
            unpolled.join(", ")
        )
    }
}

/// "WARNING: unavailable shards [..]" footer, or empty when every shard was
/// reached. Extracted so [`format_queue_coverage_table`] stays under the
/// line-count lint.
fn queue_coverage_unavailable_footer(value: &Value) -> String {
    let unavailable = value
        .get("shards")
        .and_then(Value::as_array)
        .map(|shards| {
            shards
                .iter()
                .filter(|shard| shard.get("status").and_then(Value::as_str) == Some("unavailable"))
                .filter_map(|shard| shard.get("shard_id").and_then(Value::as_i64))
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if unavailable.is_empty() {
        String::new()
    } else {
        format!(
            "\n\nWARNING: unavailable shards [{}] — coverage is provisional, not fully verified.",
            unavailable.join(", ")
        )
    }
}

/// "NOTE: paused queues .." footer, or empty when nothing was excluded.
/// Extracted so [`format_queue_coverage_table`] stays under the line-count
/// lint.
fn queue_coverage_paused_note(value: &Value) -> String {
    let paused_uncovered = value
        .get("excluded_paused_queues")
        .and_then(Value::as_array)
        .map(|names| names.iter().filter_map(Value::as_str).collect::<Vec<_>>())
        .unwrap_or_default();
    if paused_uncovered.is_empty() {
        String::new()
    } else {
        format!(
            "\n\nNOTE: paused queues with pending work and no live poller (excluded from the count above; unpausing without adding a worker would make them uncovered immediately): {}",
            paused_uncovered.join(", ")
        )
    }
}

pub fn format_queue_coverage_table(value: &Value) -> String {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let observed_at = value
        .get("observed_at")
        .and_then(Value::as_str)
        .unwrap_or("-");
    let total_uncovered = value
        .get("total_uncovered_queues")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    // Computed up front so an unavailable shard is warned about on EVERY
    // return path below, even the friendly "fully covered" shortcuts. A
    // partial/unavailable report claims "nothing uncovered" without checking
    // the shards it never reached. That must never read as clean.
    let footer = queue_coverage_unavailable_footer(value);

    // A paused, pollerless queue with real pending work is deliberately
    // excluded from `items`/`uncovered` (see the endpoint's docs). It must
    // still surface here. Unpausing it without a worker would make it
    // uncovered at once. `--json` is the only other way to see this list.
    let paused_note =
        queue_coverage_paused_note(value) + queue_coverage_unpolled_note(value).as_str();

    let Some(items) = value.get("items").and_then(Value::as_array) else {
        return format!(
            "status: {status}\nobserved_at: {observed_at}\ntotal_uncovered_queues: {total_uncovered}\nNo uncovered queues.{footer}{paused_note}"
        );
    };
    if items.is_empty() {
        return format!(
            "status: {status}\nobserved_at: {observed_at}\ntotal_uncovered_queues: 0\nAll queues with pending work are covered.{footer}{paused_note}"
        );
    }

    let mut rows = Vec::with_capacity(items.len() + 1);
    rows.push(vec![
        "QUEUE_NAME".to_string(),
        "PENDING".to_string(),
        "SAMPLE_TASK_IDS".to_string(),
        "SAMPLE_EXECUTION_IDS".to_string(),
    ]);
    for item in items {
        let sample_tasks = item
            .get("sample_task_ids")
            .and_then(Value::as_array)
            .map(|ids| {
                ids.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .unwrap_or_default();
        let sample_execs = item
            .get("sample_execution_ids")
            .and_then(Value::as_array)
            .map(|ids| {
                ids.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .unwrap_or_default();
        rows.push(vec![
            cell_str(item.get("queue_name")),
            cell_number(item.get("pending_count")),
            sample_tasks,
            sample_execs,
        ]);
    }

    let table = render_table(&rows);

    format!(
        "status: {status}\nobserved_at: {observed_at}\ntotal_uncovered_queues: {total_uncovered}\n\n{table}{footer}{paused_note}"
    )
}

pub fn audit_list_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Audit {
            command: AuditCommand::List { .. }
        }
    ) && cli.output == OutputFormat::PrettyJson
}

pub fn workflow_children_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::Children { json: false, .. }
        } if cli.output == OutputFormat::PrettyJson
    )
}

pub const fn workflow_children_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::Children { json: true, .. }
        }
    )
}

pub fn workflow_summaries_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::Summaries { json: false, .. }
        } if cli.output == OutputFormat::PrettyJson
    )
}

pub const fn workflow_summaries_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::Summaries { json: true, .. }
        }
    )
}

/// `workflow tree` renders an indented outline by default; `--json` opts out.
pub fn lineage_tree_wants_render(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::Tree { json: false, .. }
        } if cli.output == OutputFormat::PrettyJson
    )
}

pub const fn lineage_tree_wants_summary(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::Tree { summary: true, .. }
        }
    )
}

pub const fn lineage_tree_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::Tree { json: true, .. }
        }
    )
}

pub fn run_chain_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::RunChain { json: false, .. }
        } if cli.output == OutputFormat::PrettyJson
    )
}

pub const fn run_chain_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Workflow {
            command: WorkflowCommand::RunChain { json: true, .. }
        }
    )
}

pub fn handoff_wants_table(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Handoff {
            command:
                HandoffCommand::List { json: false, .. }
                    | HandoffCommand::Inspect { json: false, .. }
        } if cli.output == OutputFormat::PrettyJson
    )
}

pub const fn handoff_wants_raw_json(cli: &Cli) -> bool {
    matches!(
        &cli.command,
        Commands::Handoff {
            command: HandoffCommand::List { json: true, .. }
                | HandoffCommand::Inspect { json: true, .. }
        }
    )
}

pub fn format_handoff_table(value: &Value) -> String {
    let (status, items, coverage) =
        if let Some(items) = value.get("items").and_then(Value::as_array) {
            (
                value
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown"),
                items.clone(),
                value.get("shard_coverage"),
            )
        } else if let Some(item) = value.get("item") {
            (
                value
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown"),
                vec![item.clone()],
                value.get("shard_coverage"),
            )
        } else {
            return "No external handoffs found.".to_string();
        };

    if items.is_empty() {
        return format!("status: {status}\nNo external handoffs found.");
    }

    let mut rows = Vec::with_capacity(items.len() + 1);
    rows.push(vec![
        "STATE".to_string(),
        "DEADLINE".to_string(),
        "UPDATED".to_string(),
        "WORKFLOW".to_string(),
        "EXEC ID".to_string(),
        "ACTIVITY".to_string(),
        "SHARD".to_string(),
        "TOKEN".to_string(),
    ]);
    for item in items {
        rows.push(vec![
            cell_str(item.get("state")),
            cell_str(item.get("deadline_at")),
            cell_str(item.get("updated_at")),
            cell_str(
                item.get("workflow")
                    .and_then(|workflow| workflow.get("workflow_name")),
            ),
            cell_str(
                item.get("workflow")
                    .and_then(|workflow| workflow.get("execution_id")),
            ),
            cell_str(
                item.get("activity")
                    .and_then(|activity| activity.get("activity_name")),
            ),
            cell_number(
                item.get("workflow")
                    .and_then(|workflow| workflow.get("shard_id")),
            ),
            cell_str(item.get("token")),
        ]);
    }

    let table = render_table(&rows);

    let coverage = coverage.map_or_else(String::new, handoff_coverage_summary);
    if coverage.is_empty() {
        format!("status: {status}\n\n{table}")
    } else {
        format!("status: {status}\n{coverage}\n\n{table}")
    }
}

fn handoff_coverage_summary(value: &Value) -> String {
    let unavailable = value
        .get("unavailable_shards")
        .and_then(Value::as_array)
        .map_or_else(String::new, |shards| {
            if shards.is_empty() {
                return String::new();
            }
            let cells = shards
                .iter()
                .map(|shard| {
                    let id = cell_number(shard.get("shard_id"));
                    let reason = cell_str(shard.get("reason"));
                    format!("{id}:{reason}")
                })
                .collect::<Vec<_>>()
                .join(",");
            format!("unavailable_shards: {cells}")
        });
    let inspected = shard_array_cell(value, "inspected_shards");
    if unavailable.is_empty() {
        format!("inspected_shards: {inspected}")
    } else {
        format!("inspected_shards: {inspected}\n{unavailable}")
    }
}

pub fn format_workflow_children_table(value: &Value) -> String {
    let Some(items) = value.get("items").and_then(Value::as_array) else {
        return "No child workflows found.".to_string();
    };
    if items.is_empty() {
        return "No child workflows found.".to_string();
    }

    let mut rows = Vec::with_capacity(items.len() + 1);
    rows.push(vec![
        "DEPTH".to_string(),
        "EXEC ID".to_string(),
        "WORKFLOW".to_string(),
        "STATUS".to_string(),
        "STARTED".to_string(),
        "COMPLETED".to_string(),
        "SHARD".to_string(),
        "ERROR".to_string(),
    ]);
    for item in items {
        rows.push(vec![
            cell_number(item.get("depth")),
            cell_str(item.get("exec_id")),
            cell_str(item.get("workflow_name")),
            cell_str(item.get("status")),
            cell_str(item.get("started_at")),
            cell_optional_str(item.get("completed_at")),
            cell_number(item.get("shard_id")),
            cell_optional_str(item.get("error_summary")),
        ]);
    }

    let mut rendered = render_table(&rows);

    if let Some(cursor) = value.get("next_cursor").and_then(Value::as_str) {
        rendered.push_str("\nnext_cursor: ");
        rendered.push_str(cursor);
    }
    rendered
}

pub fn format_workflow_summaries_table(value: &Value) -> String {
    let Some(items) = value.get("summaries").and_then(Value::as_array) else {
        return "No execution summaries found.".to_string();
    };
    if items.is_empty() {
        return "No execution summaries found.".to_string();
    }

    let mut rows = Vec::with_capacity(items.len() + 1);
    rows.push(vec![
        "EXEC ID".to_string(),
        "WORKFLOW".to_string(),
        "WORKFLOW ID".to_string(),
        "STATE".to_string(),
        "COMPLETED".to_string(),
        "DURATION_MS".to_string(),
        "SHARD".to_string(),
    ]);
    for item in items {
        rows.push(vec![
            cell_str(item.get("execution_id")),
            cell_str(item.get("workflow_name")),
            cell_str(item.get("workflow_id")),
            cell_str(item.get("state")),
            cell_str(item.get("completed_at")),
            cell_optional_number(item.get("duration_ms")),
            cell_number(item.get("shard_id")),
        ]);
    }

    let mut rendered = render_table(&rows);

    if let Some(cursor) = value.get("next_cursor").and_then(Value::as_str) {
        rendered.push_str("\nnext_cursor: ");
        rendered.push_str(cursor);
    }
    rendered
}
