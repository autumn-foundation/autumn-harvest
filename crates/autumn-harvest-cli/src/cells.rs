//! The column-aligned table renderer and its cell helpers.

use serde_json::Value;

/// Render rows as a column-aligned table. Each column takes the width of its
/// widest cell. Two spaces separate columns, and trailing padding on each
/// line is trimmed. Callers must pass at least one row (the header).
pub fn render_table(rows: &[Vec<String>]) -> String {
    let widths = (0..rows[0].len())
        .map(|col| rows.iter().map(|row| row[col].len()).max().unwrap_or(0))
        .collect::<Vec<_>>();
    rows.iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(col, cell)| format!("{cell:<width$}", width = widths[col]))
                .collect::<Vec<_>>()
                .join("  ")
                .trim_end()
                .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn cell_str(value: Option<&Value>) -> String {
    value.and_then(Value::as_str).unwrap_or("").to_string()
}

pub fn cell_optional_str(value: Option<&Value>) -> String {
    value.and_then(Value::as_str).unwrap_or("-").to_string()
}

pub fn cell_number(value: Option<&Value>) -> String {
    value
        .and_then(Value::as_i64)
        .map_or_else(String::new, |number| number.to_string())
}

pub fn cell_optional_number(value: Option<&Value>) -> String {
    value
        .and_then(Value::as_i64)
        .map_or_else(|| "-".to_string(), |number| number.to_string())
}

pub fn shard_array_cell(item: &Value, field: &str) -> String {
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

pub fn bool_cell(value: Option<&Value>) -> String {
    match value.and_then(Value::as_bool) {
        Some(true) => "yes".to_string(),
        Some(false) => "no".to_string(),
        None => "-".to_string(),
    }
}

pub fn roles_cell(shard: &Value) -> String {
    let mut roles = shard
        .get("roles")
        .and_then(Value::as_array)
        .map_or_else(Vec::new, |roles| {
            roles
                .iter()
                .filter_map(Value::as_str)
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>()
        });
    if shard
        .get("candidate")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        roles.push("candidate".to_string());
    }
    if roles.is_empty() {
        "-".to_string()
    } else {
        roles.join(",")
    }
}

pub fn worker_coverage_cell(shard: &Value) -> String {
    let worker_counts = shard_worker_counts_cell(shard);
    let Some(coverage) = shard.get("worker_coverage").and_then(Value::as_array) else {
        return worker_counts.unwrap_or_else(|| "-".to_string());
    };
    if coverage.is_empty() {
        return worker_counts.unwrap_or_else(|| "-".to_string());
    }
    let queue_coverage = coverage
        .iter()
        .map(|queue| {
            let name = queue.get("queue").and_then(Value::as_str).unwrap_or("?");
            let healthy = queue
                .get("healthy_active")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let ready = queue.get("ready").and_then(Value::as_bool).unwrap_or(false);
            let mark = if ready { "ok" } else { "miss" };
            format!("{name}:{healthy}/{mark}")
        })
        .collect::<Vec<_>>()
        .join(",");
    if let Some(counts) = worker_counts {
        format!("{counts} {queue_coverage}")
    } else {
        queue_coverage
    }
}

fn shard_worker_counts_cell(shard: &Value) -> Option<String> {
    let active = shard.get("active_worker_count").and_then(Value::as_i64)?;
    let stale = shard.get("stale_worker_count").and_then(Value::as_i64)?;
    Some(format!("active={active} stale={stale}"))
}

pub fn scheduler_cell(shard: &Value) -> String {
    let Some(scheduler) = shard.get("scheduler") else {
        return "-".to_string();
    };
    if !scheduler
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return "off".to_string();
    }
    if scheduler
        .get("ready")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        "ok".to_string()
    } else {
        "stale".to_string()
    }
}

pub fn blockers_cell(shard: &Value) -> String {
    let Some(reasons) = shard.get("blocking_reasons").and_then(Value::as_array) else {
        return "-".to_string();
    };
    if reasons.is_empty() {
        return "-".to_string();
    }
    reasons
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join("; ")
}
