//! The version gate and reachability reads of the management API.
//!
//! The SQLite plugin serves `GET /admin/version-gates/usage`,
//! `GET /admin/version-gates/retirement-check` and
//! `GET /admin/workflow-types/reachability` from these reads. Each read
//! returns rows by run. The plugin groups them, then calls the pure step of
//! the Postgres route, so both backends answer with one shape.
//!
//! A run is terminal in the states of the Postgres reads. `MIGRATED` is not
//! in that list, so a sealed run counts as active, as on Postgres.
//!
//! A run from before the start time column has no start time. These reads
//! give it the Unix epoch, so it reads as the oldest run.

use jiff::Timestamp;
use rusqlite::{Connection, params};

use crate::error::SqliteResult;

/// The terminal states of the Postgres version and reachability reads.
const TERMINAL_STATES: &str =
    "'COMPLETED', 'FAILED', 'CANCELLED', 'TIMED_OUT', 'CONTINUED_AS_NEW', 'TERMINATED'";

/// The prefix of the marker name of a version gate.
const VERSION_PREFIX: &str = "version:";

/// The version that one `version:` marker records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MarkerVersion {
    /// A version number. Postgres reads the decimal text of the details, of
    /// at most 19 digits, up to `u32::MAX`. This read does the same.
    Plain(u32),
    /// Details that hold a codec envelope. The version is opaque.
    Encoded,
    /// Details that hold no version, such as a negative number.
    Unreadable,
}

/// One `version:` marker of one run.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VersionMarkerRow {
    /// The run.
    pub exec_id: String,
    /// The workflow name of the run.
    pub workflow_name: String,
    /// Whether the run is in a terminal state.
    pub terminal: bool,
    /// When the run started.
    pub started_at: Timestamp,
    /// The change id: the marker name after `version:`.
    pub change_id: String,
    /// The recorded version.
    pub version: MarkerVersion,
}

/// One run, with its state and its start.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunStartRow {
    /// The run.
    pub exec_id: String,
    /// Whether the run is in a terminal state.
    pub terminal: bool,
    /// When the run started.
    pub started_at: Timestamp,
}

/// The open runs of one workflow type.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OpenRunCount {
    /// The workflow name.
    pub workflow_name: String,
    /// The runs that are not terminal.
    pub count: i64,
    /// The start of the oldest open run.
    pub oldest_started_at: Timestamp,
    /// The first open runs, oldest first, then by id.
    pub sample_exec_ids: Vec<String>,
}

/// One running run that the replay canary can sample, with no history.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CanaryCandidate {
    /// The run.
    pub exec_id: autumn_harvest::ExecutionId,
    /// The workflow name of the run.
    pub workflow_name: String,
    /// When the run started. A run from before the start time column reads
    /// as the Unix epoch.
    pub started_at: Timestamp,
}

/// One running run of the replay canary sample.
pub struct CanarySample {
    /// The run.
    pub exec_id: autumn_harvest::ExecutionId,
    /// The workflow name of the run.
    pub workflow_name: String,
    /// When the run started. A run from before the start time column reads
    /// as the Unix epoch.
    pub started_at: Timestamp,
    /// The rows that a replay of the run reads, or the error of their read.
    /// One run that cannot load fails its own sample only, as on Postgres.
    pub replay: SqliteResult<crate::ReplayInput>,
}

/// See [`SqliteReader::canary_candidates`](crate::SqliteReader::canary_candidates).
///
/// The order is that of the Postgres sample: newest first, then by id. The
/// replay input of each run decodes with the codec function of `conn`.
///
/// The read takes the running runs through the state index. The index holds
/// `cast(state as blob)`, so the filter uses the same form.
pub fn canary_candidates(
    conn: &Connection,
    workflow_name: Option<&str>,
    queue_name: Option<&str>,
    skipped: &[String],
    limit: usize,
) -> SqliteResult<Vec<CanaryCandidate>> {
    let skipped = serde_json::Value::from(skipped.to_vec()).to_string();
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut statement = conn.prepare_cached(
        "SELECT exec_id, workflow_name, COALESCE(started_at, 0) \
           FROM harvest_executions \
          WHERE cast(state as blob) = cast('RUNNING' as blob) \
            AND (?1 IS NULL OR workflow_name = ?1) \
            AND workflow_name NOT IN (SELECT value FROM json_each(?2)) \
            AND (?4 IS NULL OR queue_name = ?4) \
          ORDER BY COALESCE(started_at, 0) DESC, exec_id DESC \
          LIMIT ?3",
    )?;
    let rows = statement
        .query_map(params![workflow_name, skipped, limit, queue_name], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(exec_id, workflow_name, started_at)| {
            let exec_id = exec_id
                .parse::<autumn_harvest::ExecutionId>()
                .map_err(|_| crate::error::SqliteError::corrupt("exec_id"))?;
            Ok(CanaryCandidate {
                exec_id,
                workflow_name,
                started_at: autumn_harvest::time::from_microsecond_clamped(started_at),
            })
        })
        .collect()
}

/// See [`SqliteReader::canary_sample`](crate::SqliteReader::canary_sample).
///
/// It reads the candidates of [`canary_candidates`], then the replay input
/// of each one.
pub fn canary_sample(
    conn: &Connection,
    workflow_name: Option<&str>,
    queue_name: Option<&str>,
    skipped: &[String],
    limit: usize,
) -> SqliteResult<Vec<CanarySample>> {
    let candidates = canary_candidates(conn, workflow_name, queue_name, skipped, limit)?;
    Ok(candidates
        .into_iter()
        .map(|candidate| CanarySample {
            exec_id: candidate.exec_id,
            workflow_name: candidate.workflow_name,
            started_at: candidate.started_at,
            replay: crate::query::ReplayInput::load_installed(conn, candidate.exec_id),
        })
        .collect())
}

/// See [`SqliteReader::version_markers`](crate::SqliteReader::version_markers).
pub fn version_markers(
    conn: &Connection,
    workflow_name: Option<&str>,
    change_id: Option<&str>,
) -> SqliteResult<Vec<VersionMarkerRow>> {
    let sql = format!(
        "SELECT x.exec_id, x.workflow_name, x.state IN ({TERMINAL_STATES}), \
                COALESCE(x.started_at, 0), \
                substr(json_extract(e.event_json, '$.data.name'), 9), \
                json_type(e.event_json, '$.data.details'), \
                json_extract(e.event_json, '$.data.details'), \
                json_type(e.event_json, '$.data.details._harvest_codec_envelope') \
           FROM harvest_events e \
           JOIN harvest_executions x ON x.exec_id = e.exec_id \
          WHERE json_extract(e.event_json, '$.type') = 'MarkerRecorded' \
            AND substr(json_extract(e.event_json, '$.data.name'), 1, 8) = '{VERSION_PREFIX}' \
            AND (?1 IS NULL OR x.workflow_name = ?1) \
            AND (?2 IS NULL OR substr(json_extract(e.event_json, '$.data.name'), 9) = ?2) \
          ORDER BY COALESCE(x.started_at, 0), x.exec_id, e.seq"
    );
    let mut statement = conn.prepare_cached(&sql)?;
    let rows = statement.query_map(params![workflow_name, change_id], |row| {
        let kind: Option<String> = row.get(5)?;
        let details: rusqlite::types::Value = row.get(6)?;
        let envelope: Option<String> = row.get(7)?;
        Ok(VersionMarkerRow {
            exec_id: row.get(0)?,
            workflow_name: row.get(1)?,
            terminal: row.get(2)?,
            started_at: autumn_harvest::time::from_microsecond_clamped(row.get(3)?),
            change_id: row.get(4)?,
            version: marker_version(kind.as_deref(), &details, envelope.as_deref()),
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The version of marker details of JSON type `kind`.
///
/// A codec envelope counts only when its key holds a value that is not
/// JSON `null`, as the Postgres `#>>` read does.
fn marker_version(
    kind: Option<&str>,
    details: &rusqlite::types::Value,
    envelope: Option<&str>,
) -> MarkerVersion {
    use rusqlite::types::Value;
    let text = match (kind, details) {
        (Some("integer"), Value::Integer(number)) => number.to_string(),
        (Some("text"), Value::Text(text)) => text.clone(),
        (Some("object"), _) if envelope.is_some_and(|kind| kind != "null") => {
            return MarkerVersion::Encoded;
        }
        _ => return MarkerVersion::Unreadable,
    };
    let digits = !text.is_empty() && text.len() <= 19 && text.bytes().all(|b| b.is_ascii_digit());
    if !digits {
        return MarkerVersion::Unreadable;
    }
    text.parse::<u64>()
        .ok()
        .and_then(|version| u32::try_from(version).ok())
        .map_or(MarkerVersion::Unreadable, MarkerVersion::Plain)
}

/// See [`SqliteReader::runs_without_marker`](crate::SqliteReader::runs_without_marker).
pub fn runs_without_marker(
    conn: &Connection,
    workflow_name: &str,
    change_id: &str,
) -> SqliteResult<Vec<RunStartRow>> {
    let sql = format!(
        "SELECT x.exec_id, x.state IN ({TERMINAL_STATES}), COALESCE(x.started_at, 0) \
           FROM harvest_executions x \
          WHERE x.workflow_name = ?1 \
            AND NOT EXISTS ( \
                SELECT 1 FROM harvest_events e \
                 WHERE e.exec_id = x.exec_id \
                   AND json_extract(e.event_json, '$.type') = 'MarkerRecorded' \
                   AND json_extract(e.event_json, '$.data.name') = ?2) \
          ORDER BY COALESCE(x.started_at, 0), x.exec_id"
    );
    let marker = format!("{VERSION_PREFIX}{change_id}");
    let mut statement = conn.prepare_cached(&sql)?;
    let rows = statement.query_map(params![workflow_name, marker], |row| {
        Ok(RunStartRow {
            exec_id: row.get(0)?,
            terminal: row.get(1)?,
            started_at: autumn_harvest::time::from_microsecond_clamped(row.get(2)?),
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// See [`SqliteReader::open_runs_by_workflow`](crate::SqliteReader::open_runs_by_workflow).
pub fn open_runs_by_workflow(
    conn: &Connection,
    workflow_name: Option<&str>,
    sample: usize,
) -> SqliteResult<Vec<OpenRunCount>> {
    let sql = format!(
        "SELECT x.workflow_name, COUNT(*), MIN(COALESCE(x.started_at, 0)), \
                (SELECT json_group_array(s.exec_id) FROM ( \
                    SELECT exec_id FROM harvest_executions \
                     WHERE workflow_name = x.workflow_name \
                       AND state NOT IN ({TERMINAL_STATES}) \
                     ORDER BY COALESCE(started_at, 0), exec_id \
                     LIMIT ?2) s) \
           FROM harvest_executions x \
          WHERE x.state NOT IN ({TERMINAL_STATES}) \
            AND (?1 IS NULL OR x.workflow_name = ?1) \
          GROUP BY x.workflow_name \
          ORDER BY x.workflow_name"
    );
    let limit = i64::try_from(sample).unwrap_or(i64::MAX);
    let mut statement = conn.prepare_cached(&sql)?;
    let rows = statement.query_map(params![workflow_name, limit], |row| {
        let sample: String = row.get(3)?;
        Ok(OpenRunCount {
            workflow_name: row.get(0)?,
            count: row.get(1)?,
            oldest_started_at: autumn_harvest::time::from_microsecond_clamped(row.get(2)?),
            sample_exec_ids: serde_json::from_str(&sample).unwrap_or_default(),
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::types::Value;

    #[test]
    fn a_marker_version_follows_the_postgres_text_rules() {
        let plain = |kind, value| marker_version(Some(kind), &value, None);
        assert_eq!(plain("integer", Value::Integer(2)), MarkerVersion::Plain(2));
        assert_eq!(
            plain("text", Value::Text("007".into())),
            MarkerVersion::Plain(7)
        );
        assert_eq!(
            plain("integer", Value::Integer(-1)),
            MarkerVersion::Unreadable
        );
        assert_eq!(
            plain("integer", Value::Integer(4_294_967_296)),
            MarkerVersion::Unreadable
        );
        assert_eq!(
            plain("text", Value::Text(String::new())),
            MarkerVersion::Unreadable
        );
        assert_eq!(plain("real", Value::Real(2.0)), MarkerVersion::Unreadable);
        let object = Value::Text("{}".into());
        assert_eq!(
            marker_version(Some("object"), &object, Some("object")),
            MarkerVersion::Encoded
        );
        assert_eq!(
            marker_version(Some("object"), &object, Some("null")),
            MarkerVersion::Unreadable
        );
        assert_eq!(
            marker_version(Some("object"), &object, None),
            MarkerVersion::Unreadable
        );
    }
}
