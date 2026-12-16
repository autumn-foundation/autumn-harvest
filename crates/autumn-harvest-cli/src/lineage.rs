//! Lineage tree, run chain and audit renderers (issue #621).

use super::cells::cell_number;
use super::cells::cell_optional_str;
use super::cells::cell_str;
use super::cells::render_table;
use serde_json::Value;
use std::fmt::Write as _;

// ── Lineage tree rendering (issue #621) ──────────────────────────────────────

/// Render the recursive lineage tree as an indented outline.
///
/// Indentation *is* the topology here. A flat table would lose the parent →
/// child relationship, which is the whole point of the endpoint. So each node
/// is printed one level deeper than its parent, with state and identity inline.
pub fn format_lineage_tree(value: &Value) -> String {
    let Some(root) = value.get("root") else {
        return "No lineage tree found.".to_string();
    };

    let mut out = String::new();
    render_lineage_node(root, 0, &mut out);

    let _ = write!(
        out,
        "\n{} node(s), max depth {}\n",
        cell_number(value.get("node_count")),
        cell_number(value.get("max_depth_reached"))
    );
    out.push_str(&format_lineage_footer(value));
    out.trim_end().to_string()
}

/// One node line plus its subtree. Depth is bounded by the server's
/// `max_depth` ceiling, so this recursion cannot blow the stack.
fn render_lineage_node(node: &Value, indent: usize, out: &mut String) {
    let pad = "  ".repeat(indent);
    let branch = if indent == 0 { "" } else { "└─ " };
    let detached = if node.get("await_mode").and_then(Value::as_str) == Some("detached") {
        let policy = node
            .get("parent_close_policy")
            .and_then(Value::as_str)
            .unwrap_or("?");
        format!(" [detached:{policy}]")
    } else {
        String::new()
    };
    let _ = writeln!(
        out,
        "{pad}{branch}{state:<12} {exec}  {name} ({wf_id}){detached}",
        state = cell_str(node.get("state")),
        exec = cell_str(node.get("execution_id")),
        name = cell_str(node.get("workflow_name")),
        wf_id = cell_str(node.get("workflow_id")),
    );

    if let Some(children) = node.get("children").and_then(Value::as_array) {
        for child in children {
            render_lineage_node(child, indent + 1, out);
        }
    }
}

/// Render the `?summary=true` per-state descendant roll-up.
pub fn format_lineage_summary(value: &Value) -> String {
    let mut out = String::new();
    if let Some(root) = value.get("root") {
        let _ = write!(
            out,
            "root {} {} ({}) state={}\n\n",
            cell_str(root.get("execution_id")),
            cell_str(root.get("workflow_name")),
            cell_str(root.get("workflow_id")),
            cell_str(root.get("state")),
        );
    }

    match value.get("counts").and_then(Value::as_object) {
        Some(counts) if !counts.is_empty() => {
            let width = counts.keys().map(String::len).max().unwrap_or(0);
            for (state, count) in counts {
                let _ = writeln!(
                    out,
                    "{state:<width$}  {}",
                    cell_number(Some(count)),
                    width = width
                );
            }
        }
        _ => out.push_str("(no descendant counts)\n"),
    }

    let _ = write!(
        out,
        "\n{} descendant(s), max depth {}\n",
        cell_number(value.get("total_descendants")),
        cell_number(value.get("max_depth_reached"))
    );
    out.push_str(&format_lineage_footer(value));
    out.trim_end().to_string()
}

/// Shared truncation / partial-shard footer.
///
/// A truncated or partial tree must never look complete on the terminal. So
/// both conditions are called out explicitly. The operator need not notice a
/// missing subtree.
fn format_lineage_footer(value: &Value) -> String {
    let mut out = String::new();

    if value.get("truncated").and_then(Value::as_bool) == Some(true) {
        let reason = value
            .get("truncation_reason")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let _ = write!(out, "\nTRUNCATED ({reason}) — the tree is incomplete.");
        if let Some(parents) = value
            .get("truncated_parent_ids")
            .and_then(Value::as_array)
            .filter(|p| !p.is_empty())
        {
            out.push_str("\n  dropped subtrees under (re-root the call here to continue):");
            for parent in parents {
                let _ = write!(out, "\n    {}", cell_str(Some(parent)));
            }
            if value
                .get("truncated_parents_capped")
                .and_then(Value::as_bool)
                == Some(true)
            {
                out.push_str("\n    ... (list capped)");
            }
        }
        out.push('\n');
    }

    if value
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|s| s != "complete")
    {
        let _ = write!(
            out,
            "\nPARTIAL ({}) — some shards could not be read:",
            cell_str(value.get("status"))
        );
        if let Some(shards) = value.get("unavailable_shards").and_then(Value::as_array) {
            for shard in shards {
                let _ = write!(
                    out,
                    "\n  shard {}: {}",
                    cell_number(shard.get("shard_id")),
                    cell_str(shard.get("reason"))
                );
            }
        }
        out.push('\n');
    }

    // The third incompleteness signal (issue #752). Unlike the other two, it
    // can fire on a tree that is otherwise clean (`truncated: false`,
    // `status: complete`, `failed: 0`). Here retention collected a terminal
    // descendant; no bound or unreachable shard dropped it. Without this, the
    // documented `harvest workflow tree [--summary]` triage flow shows an
    // apparently-healthy family that is missing a failed child.
    //
    // It is deliberately NOT phrased as a truncation. Re-rooting here would
    // not surface the omitted rows, because they are no longer in
    // `harvest_workflow_executions` at all.
    if let Some(parents) = value
        .get("retained_summary_parent_ids")
        .and_then(Value::as_array)
        .filter(|p| !p.is_empty())
    {
        out.push_str(
            "\nRETENTION — descendants were collected by retention and are absent from this tree.",
        );
        out.push_str("\n  omitted under (read them with `harvest workflow summaries`):");
        for parent in parents {
            let _ = write!(out, "\n    {}", cell_str(Some(parent)));
        }
        out.push('\n');
    }

    out
}

pub fn format_run_chain_table(value: &Value) -> String {
    let Some(runs) = value.get("runs").and_then(Value::as_array) else {
        return "No run chain found.".to_string();
    };
    if runs.is_empty() {
        return "No run chain found.".to_string();
    }

    let mut rows = Vec::with_capacity(runs.len() + 1);
    rows.push(vec![
        "SEQ".to_string(),
        "EXEC ID".to_string(),
        "RUN ID".to_string(),
        "STATE".to_string(),
        "OUTCOME".to_string(),
        "STARTED".to_string(),
        "COMPLETED".to_string(),
        "CONTINUED TO".to_string(),
    ]);
    for run in runs {
        rows.push(vec![
            cell_number(run.get("sequence")),
            cell_str(run.get("exec_id")),
            cell_str(run.get("run_id")),
            cell_str(run.get("state")),
            cell_str(run.get("outcome")),
            cell_str(run.get("started_at")),
            cell_optional_str(run.get("completed_at")),
            cell_optional_str(run.get("continued_to_exec_id")),
        ]);
    }

    let mut rendered = render_table(&rows);

    if let Some(workflow_id) = value.get("workflow_id").and_then(Value::as_str) {
        rendered = format!("workflow_id: {workflow_id}\n{rendered}");
    }
    if value
        .get("head_unknown")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        rendered.push_str(
            "\nnote: head_unknown — the chain participates in continue-as-new but its \
             true origin could not be proven (legacy rows lacking back-links); the first \
             run shown is a best-effort head.",
        );
    }
    rendered
}

pub fn format_audit_table(value: &Value) -> String {
    let Some(items) = value.as_array().filter(|v| !v.is_empty()) else {
        return "No audit records found.".to_string();
    };

    let mut rows: Vec<Vec<String>> = Vec::with_capacity(items.len() + 1);
    rows.push(vec![
        "OCCURRED_AT".to_string(),
        "ACTOR".to_string(),
        "OPERATION".to_string(),
        "TARGET".to_string(),
        "STATUS".to_string(),
        "SRC".to_string(),
        "ERROR".to_string(),
    ]);
    for item in items {
        let target = match (
            item.get("target_type").and_then(Value::as_str),
            item.get("target_id").and_then(Value::as_str),
        ) {
            (Some(tt), Some(tid)) => format!("{tt}:{tid}"),
            (Some(tt), None) => tt.to_string(),
            _ => String::new(),
        };
        rows.push(vec![
            cell_str(item.get("occurred_at")),
            cell_str(item.get("actor")),
            cell_str(item.get("operation")),
            target,
            cell_str(item.get("status")),
            cell_str(item.get("source")),
            cell_optional_str(item.get("error_summary")),
        ]);
    }

    render_table(&rows)
}
