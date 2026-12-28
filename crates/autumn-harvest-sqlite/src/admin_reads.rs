//! The admin read models of the management API.
//!
//! The SQLite plugin serves `GET /admin/overrides`, `GET /admin/preflight`
//! and `GET /admin/usage` from these reads. Each read is a few queries on
//! the file. The plugin then calls the same pure step as the Postgres route,
//! so both backends answer with one shape.
//!
//! These reads expect the current schema. The plugin opens the file with a
//! runtime first, and the runtime migrates it.

use std::collections::BTreeMap;

use jiff::Timestamp;
use rusqlite::{Connection, params};
use serde_json::Value;

use crate::error::SqliteResult;

/// The group of a run that no `search_attr` key names, as on Postgres.
pub const UNATTRIBUTED_GROUP: &str = "(unattributed)";

/// One stored schedule override, as an operator sees it.
///
/// The row is not decoded, so an unreadable row is listed too. An operator
/// can then find it and clear it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ScheduleOverrideRow {
    /// The workflow name of the schedule.
    pub workflow_name: String,
    /// The DAG of the schedule, for a DAG schedule.
    pub dag_name: Option<String>,
    /// The stored fields as JSON. A row that does not parse gives its text.
    pub fields: Value,
    /// The operator's stated reason, if any.
    pub reason: Option<String>,
    /// The actor that last changed the override.
    pub updated_by: String,
    /// When the override was first stored.
    pub created_at: Timestamp,
    /// When the override last changed.
    pub updated_at: Timestamp,
}

/// The window and the grouping of one usage report.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UsageQuery {
    /// The `search_attrs` key that groups the runs. `None` groups them by
    /// workflow name.
    pub search_attr_key: Option<String>,
    /// The inclusive start of the window.
    pub from: Timestamp,
    /// The inclusive end of the window.
    pub to: Timestamp,
    /// The most groups that the read returns, by group name.
    pub row_limit: usize,
}

/// One usage group, with the metrics of the Postgres `UsageShardRow`.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct UsageRow {
    /// The group name.
    pub group: String,
    /// The runs that started in the window.
    pub workflow_starts: i64,
    /// The `WorkflowCompleted` events in the window.
    pub completed: i64,
    /// The `WorkflowFailed` events in the window.
    pub failed: i64,
    /// The `WorkflowCancelled` events in the window, without a terminate.
    pub cancelled: i64,
    /// The `WorkflowExecutionTimedOut` events in the window.
    pub timed_out: i64,
    /// The `ActivityStarted` events in the window.
    pub activity_executions: i64,
    /// The terminal activity failures in the window with a matching start.
    pub activity_executions_failed: i64,
    /// The time from the last start to the terminal event of each activity.
    pub activity_compute_seconds: f64,
    /// The agent cost ledger rows in the window.
    pub llm_calls: i64,
    /// The sum of the ledger input tokens.
    pub llm_input_tokens: i64,
    /// The sum of the ledger output tokens.
    pub llm_output_tokens: i64,
    /// The sum of the priced ledger costs, in millionths of a US dollar.
    pub llm_cost_usd_micros: i64,
    /// The ledger rows with no cost.
    pub llm_unpriced_calls: i64,
    /// The sum of the ledger latencies, in milliseconds.
    pub llm_latency_ms: i64,
}

/// See [`SqliteReader::schedule_overrides`](crate::SqliteReader::schedule_overrides).
pub fn schedule_overrides(conn: &Connection) -> SqliteResult<Vec<ScheduleOverrideRow>> {
    let mut statement = conn.prepare_cached(
        "SELECT o.workflow_name, \
                json_extract(CASE WHEN json_valid(s.code_json) THEN s.code_json END, \
                             '$.dag_name'), \
                o.fields_json, o.reason, o.updated_by, o.created_at, o.updated_at \
           FROM harvest_schedule_overrides o \
           LEFT JOIN harvest_schedules s ON s.workflow_name = o.workflow_name \
          ORDER BY o.workflow_name",
    )?;
    let rows = statement.query_map([], |row| {
        let fields: String = row.get(2)?;
        Ok(ScheduleOverrideRow {
            workflow_name: row.get(0)?,
            dag_name: row.get(1)?,
            fields: serde_json::from_str(&fields).unwrap_or(Value::String(fields)),
            reason: row.get(3)?,
            updated_by: row.get(4)?,
            created_at: autumn_harvest::time::from_millisecond_clamped(row.get(5)?),
            updated_at: autumn_harvest::time::from_millisecond_clamped(row.get(6)?),
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// See [`SqliteReader::missing_schema_tables`](crate::SqliteReader::missing_schema_tables).
pub fn missing_schema_tables(conn: &Connection) -> SqliteResult<Vec<String>> {
    let mut statement =
        conn.prepare_cached("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1")?;
    let mut missing = Vec::new();
    for table in schema_tables() {
        if !statement.exists([table])? {
            missing.push(table.to_owned());
        }
    }
    Ok(missing)
}

/// Prove that `conn` can write the Harvest file.
///
/// The probe creates a table inside a savepoint, then rolls it back. So it
/// takes the write lock of the file and changes nothing. A read-only file,
/// a read-only mount or a read-only connection refuses it. It is the SQLite
/// twin of the Postgres write privilege probe of the preflight.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// file refuses the write.
pub fn probe_write(conn: &Connection) -> SqliteResult<()> {
    conn.execute_batch("SAVEPOINT harvest_write_probe")?;
    let wrote = conn.execute_batch("CREATE TABLE harvest_write_probe (probe INTEGER)");
    // Roll back on each path, so a failed probe leaves no open savepoint.
    let undone = conn.execute_batch(
        "ROLLBACK TO SAVEPOINT harvest_write_probe; RELEASE SAVEPOINT harvest_write_probe",
    );
    wrote?;
    undone?;
    Ok(())
}

/// The name of each table that the schema creates, in schema order.
#[must_use]
pub fn schema_tables() -> Vec<&'static str> {
    const CREATE: &str = "CREATE TABLE IF NOT EXISTS ";
    crate::schema::SCHEMA
        .match_indices(CREATE)
        .filter_map(|(at, _)| {
            let rest = &crate::schema::SCHEMA[at + CREATE.len()..];
            rest.split(|c: char| c.is_whitespace() || c == '(')
                .next()
                .filter(|name| !name.is_empty())
        })
        .collect()
}

/// The group key of the run row `x`: its workflow name when `?1` is NULL,
/// else the text of its search attribute `?1`.
///
/// A missing key, a JSON null and a row whose attributes do not parse give
/// [`UNATTRIBUTED_GROUP`]. A boolean gives `true` or `false`, and another
/// value gives its JSON text, as the Postgres `->>` does.
fn group_key() -> String {
    format!(
        "CASE WHEN ?1 IS NULL THEN x.workflow_name ELSE COALESCE(( \
           SELECT CASE type WHEN 'true' THEN 'true' WHEN 'false' THEN 'false' \
                  WHEN 'null' THEN NULL ELSE CAST(value AS TEXT) END \
             FROM json_each(CASE WHEN typeof(x.search_attrs) = 'text' \
                  AND json_valid(x.search_attrs) AND json_type(x.search_attrs) = 'object' \
                  THEN x.search_attrs END) \
            WHERE key = ?1), '{UNATTRIBUTED_GROUP}') END"
    )
}

/// One run of the synthetic liveness canary, as `GET /admin/canary` reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanaryRun {
    /// The workflow name. It names the probe queue.
    pub workflow_name: String,
    /// The state, such as `COMPLETED` or `TIMED_OUT`.
    pub state: String,
    /// The `WorkflowStarted` time.
    pub started_at: Option<Timestamp>,
    /// The time of the terminal write. An open run has none.
    pub closed_at: Option<Timestamp>,
}

/// The newest canary runs, closed runs first, newest close first.
///
/// `?1` caps the rows. The prefix is a literal, not a bind, so the read
/// can use the partial index `idx_harvest_executions_canary`. The literal is
/// the 22 characters of `CANARY_WORKFLOW_NAME_PREFIX`, and a test holds them
/// equal.
const CANARY_ROWS_SQL: &str = "\
    SELECT workflow_name, state, started_at, closed_at \
      FROM harvest_executions \
     WHERE substr(workflow_name, 1, 22) = '__harvest_canary_probe' \
     ORDER BY closed_at DESC NULLS LAST \
     LIMIT ?1";

/// See [`SqliteReader::canary_rows`](crate::SqliteReader::canary_rows).
pub fn canary_rows(conn: &Connection, limit: u32) -> SqliteResult<Vec<CanaryRun>> {
    let mut statement = conn.prepare_cached(CANARY_ROWS_SQL)?;
    let rows = statement.query_map([limit], |row| {
        let started: Option<i64> = row.get(2)?;
        let closed: Option<i64> = row.get(3)?;
        Ok(CanaryRun {
            workflow_name: row.get(0)?,
            state: row.get(1)?,
            started_at: started.map(autumn_harvest::time::from_microsecond_clamped),
            closed_at: closed.map(autumn_harvest::time::from_microsecond_clamped),
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// See [`SqliteReader::usage`](crate::SqliteReader::usage).
///
/// Four reads give the four metric families. Each reads the window, and the
/// merge sums them by group. Event times are the append times of the events.
/// A row from before issue #2489 has no append time, so no window holds it.
pub fn usage(conn: &Connection, query: &UsageQuery) -> SqliteResult<Vec<UsageRow>> {
    let mut groups: BTreeMap<String, UsageRow> = BTreeMap::new();
    let key = query.search_attr_key.as_deref();
    let from = query.from.as_microsecond();
    let to = query.to.as_microsecond();
    let group = group_key();

    let starts = format!(
        "SELECT {group}, COUNT(*) FROM harvest_executions x \
          WHERE typeof(x.started_at) = 'integer' AND x.started_at BETWEEN ?2 AND ?3 \
          GROUP BY 1"
    );
    for row in conn
        .prepare_cached(&starts)?
        .query_map(params![key, from, to], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
    {
        let (name, count) = row?;
        entry(&mut groups, name).workflow_starts = count;
    }

    // A reset seal appends `WorkflowResetTerminated` to its source. A
    // terminate never does. So a cancel that a reset sealed still counts,
    // and a cancel that a terminate sealed does not, as on Postgres.
    let terminal = format!(
        "SELECT {group}, \
                COUNT(*) FILTER (WHERE e.kind = 'WorkflowCompleted'), \
                COUNT(*) FILTER (WHERE e.kind = 'WorkflowFailed'), \
                COUNT(*) FILTER (WHERE e.kind = 'WorkflowCancelled' AND NOT ( \
                    x.state = 'TERMINATED' AND NOT EXISTS ( \
                        SELECT 1 FROM harvest_events r WHERE r.exec_id = x.exec_id \
                           AND json_extract(r.event_json, '$.type') = 'WorkflowResetTerminated'))), \
                COUNT(*) FILTER (WHERE e.kind = 'WorkflowExecutionTimedOut') \
           FROM (SELECT exec_id, json_extract(event_json, '$.type') AS kind \
                   FROM harvest_events WHERE recorded_at BETWEEN ?2 AND ?3) e \
           JOIN harvest_executions x ON x.exec_id = e.exec_id \
          WHERE e.kind IN ('WorkflowCompleted', 'WorkflowFailed', 'WorkflowCancelled', \
                           'WorkflowExecutionTimedOut') \
          GROUP BY 1"
    );
    for row in conn
        .prepare_cached(&terminal)?
        .query_map(params![key, from, to], |row| {
            Ok((
                row.get::<_, String>(0)?,
                [row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?],
            ))
        })?
    {
        let (name, [completed, failed, cancelled, timed_out]) = row?;
        let entry = entry(&mut groups, name);
        entry.completed = completed;
        entry.failed = failed;
        entry.cancelled = cancelled;
        entry.timed_out = timed_out;
    }

    // The span of an activity runs from its last `ActivityStarted`, at or
    // before the terminal event, to that event. A failure counts only with a
    // matching start, so an external activity that timed out is left out.
    // The worker appends one start before each body, as Postgres does, so
    // each attempt counts as one execution.
    let activity = format!(
        "SELECT a.grp, \
                COUNT(*) FILTER (WHERE a.kind = 'ActivityStarted'), \
                COUNT(*) FILTER (WHERE a.kind IN ('ActivityFailed', 'ActivityTimedOut') \
                                 AND a.last_started_at IS NOT NULL), \
                COALESCE(SUM((a.recorded_at - a.last_started_at) / 1000000.0) FILTER ( \
                    WHERE a.kind IN ('ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut')), \
                    0.0) \
           FROM (SELECT e.kind, e.recorded_at, {group} AS grp, \
                        (SELECT MAX(s.recorded_at) FROM harvest_events s \
                          WHERE s.exec_id = e.exec_id \
                            AND json_extract(s.event_json, '$.type') = 'ActivityStarted' \
                            AND json_extract(s.event_json, '$.data.activity_id') = e.activity_id \
                            AND s.recorded_at <= e.recorded_at) AS last_started_at \
                   FROM (SELECT exec_id, recorded_at, \
                                json_extract(event_json, '$.type') AS kind, \
                                json_extract(event_json, '$.data.activity_id') AS activity_id \
                           FROM harvest_events WHERE recorded_at BETWEEN ?2 AND ?3) e \
                   JOIN harvest_executions x ON x.exec_id = e.exec_id \
                  WHERE e.kind IN ('ActivityStarted', 'ActivityCompleted', 'ActivityFailed', \
                                   'ActivityTimedOut')) a \
          GROUP BY 1"
    );
    for row in conn
        .prepare_cached(&activity)?
        .query_map(params![key, from, to], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, f64>(3)?,
            ))
        })?
    {
        let (name, started, failed, seconds) = row?;
        let entry = entry(&mut groups, name);
        entry.activity_executions = started;
        entry.activity_executions_failed = failed;
        entry.activity_compute_seconds = seconds;
    }

    llm_usage(conn, query, &group, &mut groups)?;
    Ok(groups.into_values().take(query.row_limit).collect())
}

/// Add the agent cost ledger sums of the window to `groups`.
///
/// `SUM` raises an error when an integer total overflows, so each sum is
/// split into two halves, as the ledger spend read does. The total then
/// saturates at `i64::MAX`, as the Postgres `LEAST` does.
fn llm_usage(
    conn: &Connection,
    query: &UsageQuery,
    group: &str,
    groups: &mut BTreeMap<String, UsageRow>,
) -> SqliteResult<()> {
    let sql = format!(
        "SELECT {group}, COUNT(*), \
                COALESCE(SUM(l.input_tokens >> 32), 0), \
                COALESCE(SUM(l.input_tokens & 4294967295), 0), \
                COALESCE(SUM(l.output_tokens >> 32), 0), \
                COALESCE(SUM(l.output_tokens & 4294967295), 0), \
                COALESCE(SUM(l.cost_usd_micros >> 32), 0), \
                COALESCE(SUM(l.cost_usd_micros & 4294967295), 0), \
                COUNT(*) FILTER (WHERE l.cost_usd_micros IS NULL), \
                COALESCE(SUM(l.latency_ms >> 32), 0), \
                COALESCE(SUM(l.latency_ms & 4294967295), 0) \
           FROM harvest_llm_ledger l \
           JOIN harvest_executions x ON x.exec_id = l.exec_id \
          WHERE l.recorded_at BETWEEN ?2 AND ?3 \
          GROUP BY 1"
    );
    let mut statement = conn.prepare_cached(&sql)?;
    let rows = statement.query_map(
        params![
            query.search_attr_key.as_deref(),
            query.from.as_millisecond(),
            query.to.as_millisecond()
        ],
        |row| {
            let mut sums = [0_i64; 10];
            for (index, sum) in sums.iter_mut().enumerate() {
                *sum = row.get(index + 1)?;
            }
            Ok((row.get::<_, String>(0)?, sums))
        },
    )?;
    for row in rows {
        let (
            name,
            [
                calls,
                input_hi,
                input_lo,
                output_hi,
                output_lo,
                cost_hi,
                cost_lo,
                unpriced,
                latency_hi,
                latency_lo,
            ],
        ) = row?;
        let entry = entry(groups, name);
        entry.llm_calls = calls;
        entry.llm_input_tokens = crate::llm_ledger::saturated_total(input_hi, input_lo);
        entry.llm_output_tokens = crate::llm_ledger::saturated_total(output_hi, output_lo);
        entry.llm_cost_usd_micros = crate::llm_ledger::saturated_total(cost_hi, cost_lo);
        entry.llm_unpriced_calls = unpriced;
        entry.llm_latency_ms = crate::llm_ledger::saturated_total(latency_hi, latency_lo);
    }
    Ok(())
}

/// The row of `name` in `groups`, added empty on first use.
fn entry(groups: &mut BTreeMap<String, UsageRow>, name: String) -> &mut UsageRow {
    groups.entry(name).or_insert_with_key(|name| UsageRow {
        group: name.clone(),
        ..UsageRow::default()
    })
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use super::CANARY_ROWS_SQL;
    use crate::schema;

    /// The write probe passes on a writable file and leaves no trace.
    #[test]
    fn the_write_probe_passes_and_changes_nothing() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        super::probe_write(&conn).unwrap();
        let probe: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name = 'harvest_write_probe')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!probe, "the probe table must roll back");
        assert!(conn.is_autocommit(), "the probe must close its savepoint");
        super::probe_write(&conn).unwrap();
    }

    /// A connection that cannot write fails the probe and keeps no open
    /// savepoint. A file mode does not stop root, so the test opens the
    /// file read-only.
    #[test]
    fn the_write_probe_fails_on_a_read_only_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("probe.db");
        Connection::open(&path)
            .unwrap()
            .execute_batch(schema::SCHEMA)
            .unwrap();
        let conn =
            Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let error = super::probe_write(&conn).expect_err("a read-only file refuses the probe");
        assert!(error.to_string().contains("readonly"), "{error}");
        assert!(
            conn.is_autocommit(),
            "a failed probe must close its savepoint"
        );
    }

    /// The read names the core prefix as a literal, so a renamed prefix
    /// fails here and not on a silent empty report.
    #[test]
    fn the_canary_read_names_the_core_prefix() {
        let prefix = autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX;
        let term = format!("substr(workflow_name, 1, {}) = '{prefix}'", prefix.len());
        assert!(CANARY_ROWS_SQL.contains(&term), "{CANARY_ROWS_SQL}");
    }

    /// The canary read seeks on its partial index and never sorts, so it
    /// reads no user run.
    #[test]
    fn the_canary_read_uses_the_partial_index() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        schema::migrate(&conn).unwrap();
        let mut statement = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {CANARY_ROWS_SQL}"))
            .unwrap();
        let plan: Vec<String> = statement
            .query_map([10], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let plan = plan.join("\n");
        assert!(plan.contains("idx_harvest_executions_canary"), "{plan}");
        assert!(!plan.contains("TEMP B-TREE"), "{plan}");
    }
}
