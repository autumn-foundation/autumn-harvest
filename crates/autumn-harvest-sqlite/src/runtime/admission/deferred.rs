//! The held debounce and batch rows, and the list of held starts.

use autumn_harvest::WorkflowIdReusePolicy;
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::error::SqliteResult;

use super::{DebounceAdmission, PendingKind, PendingStart};

/// The most debounce or batch rows that one fire pass starts.
const FIRE_BATCH_SIZE: i64 = autumn_harvest::debounce::DEBOUNCE_FIRE_BATCH_SIZE;

/// The start options that a held row keeps for its fire.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct StoredOptions {
    /// The reuse policy of the start.
    #[serde(default)]
    pub(super) reuse_policy: WorkflowIdReusePolicy,
    /// The memo of the start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) memo: Option<Value>,
    /// The search attributes of the start.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub(super) search_attributes: serde_json::Map<String, Value>,
    /// The schedule of a held slot start. The fire marks its run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) schedule: Option<String>,
    /// True for an item of a batch start. The fire marks its run with the
    /// `batch` source, as the Postgres plugin does.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) batch: bool,
    /// The retry policy of the schedule of a held slot start. It wins over
    /// the type policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) retry_policy: Option<autumn_harvest::policy::RetryPolicy>,
    /// How the schedule started a held slot start. The fire marks its run.
    /// A row held before this field has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) schedule_origin: Option<String>,
    /// The slot of a held slot start, in epoch microseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) scheduled_for: Option<i64>,
    /// The per-run completion-callback targets. A debounce and a batch
    /// keep the targets of each admission. See [`merge_callbacks`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) completion_callbacks: Option<Value>,
    /// The ambient context headers of the start. A debounce keeps those of
    /// the last admission, and a batch those of the first, as on Postgres.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) context_headers: Option<std::collections::HashMap<String, String>>,
    /// The task queue of the start. A row held before this field runs on
    /// `default`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) queue: Option<String>,
    /// The start source of the admission. The fire records it. A row held
    /// before this field records none, or the `batch` source of a batch
    /// start item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) start_source: Option<autumn_harvest::types::StartSource>,
    /// The start source reference of the admission. The fire records it.
    /// A row held before this field records none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) start_source_ref: Option<String>,
    /// The claim priority of the start. A row held before this field runs
    /// at the default priority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) priority: Option<autumn_harvest::types::Priority>,
    /// The fairness key of the start. A row held before this field reads
    /// the quota key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) fairness_key: Option<String>,
}

/// The callback targets of two admissions of one held start: the targets
/// of `held`, then the targets of `new`.
///
/// Postgres concatenates the two arrays in the same order, for a debounce
/// and for a batch. Each other option of a held start keeps one value. So
/// a caller that asked for a callback gets it, whichever admission fires.
/// The start dedups a repeated `(url, filter)` pair.
pub(super) fn merge_callbacks(held: Option<Value>, new: Option<Value>) -> Option<Value> {
    fn items(value: Value) -> Vec<Value> {
        match value {
            Value::Array(items) => items,
            other => vec![other],
        }
    }
    match (held, new) {
        (None, new) => new,
        (held, None) => held,
        (Some(held), Some(new)) => {
            let mut merged = items(held);
            merged.extend(items(new));
            Some(Value::Array(merged))
        }
    }
}

/// The stored text of `options`. The memo and the headers take the column
/// form, as the Postgres buffered starts store them.
pub(super) fn seal_options(conn: &Connection, options: &StoredOptions) -> SqliteResult<String> {
    crate::codec::encode_start_options(conn, serde_json::to_value(options)?)
}

/// The options that [`seal_options`] stored as `text`, decoded.
pub(super) fn open_options(conn: &Connection, text: &str) -> SqliteResult<StoredOptions> {
    Ok(serde_json::from_value(crate::codec::decode_start_options(
        conn, text,
    )?)?)
}

/// The callback targets of the stored options `text`. They hold no payload,
/// so the read needs no key.
pub(super) fn stored_callbacks(text: &str) -> SqliteResult<Option<Value>> {
    let mut stored: Value = serde_json::from_str(text)?;
    Ok(stored
        .get_mut("completion_callbacks")
        .map(Value::take)
        .filter(|callbacks| !callbacks.is_null()))
}

/// The stored options `text` with the callback targets `callbacks`. Each
/// other key keeps its stored form.
pub(super) fn with_callbacks(text: &str, callbacks: Option<Value>) -> SqliteResult<String> {
    let mut stored: Value = serde_json::from_str(text)?;
    if let Some(map) = stored.as_object_mut() {
        match callbacks {
            Some(callbacks) => {
                map.insert("completion_callbacks".to_owned(), callbacks);
            }
            None => {
                map.remove("completion_callbacks");
            }
        }
    }
    Ok(stored.to_string())
}

/// The timestamp of `ms` epoch milliseconds, clamped to the `jiff` range.
pub(super) fn millis(ms: i64) -> Timestamp {
    autumn_harvest::time::from_millisecond_clamped(ms)
}

/// Add one admission of `input` to the debounce row of `(workflow_name,
/// key)` at `now`.
///
/// A new row takes `workflow_id`. Its fire is `now + window_ms`, capped at
/// `now + max_wait_ms`. A later admission keeps the id and the cap. It
/// stores its own input and options, and moves the fire to
/// `now + window_ms`, under the cap.
#[allow(clippy::too_many_arguments)]
pub(super) fn debounce(
    conn: &Connection,
    workflow_name: &str,
    key: &str,
    workflow_id: &str,
    input: &Value,
    options: &StoredOptions,
    now: i64,
    (window_ms, max_wait_ms): (i64, i64),
) -> SqliteResult<DebounceAdmission> {
    let held: Option<(String, i64, i64, String)> = conn
        .prepare_cached(
            "SELECT workflow_id, max_fire_at, pending_count, start_options FROM harvest_debounce \
              WHERE workflow_name = ?1 AND debounce_key = ?2",
        )?
        .query_row(params![workflow_name, key], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .optional()?;
    // The row stores the input and the payload options in the column form,
    // as on Postgres. The fire decodes them.
    let input_json = crate::codec::encode_value(conn, input)?.to_string();
    let trailing = now.saturating_add(window_ms);
    let (workflow_id, fire_at, pending_count) = if let Some((id, max_fire_at, count, stored)) = held
    {
        // The last admission wins each option but the callback targets.
        let mut options = options.clone();
        options.completion_callbacks = merge_callbacks(
            stored_callbacks(&stored)?,
            options.completion_callbacks.take(),
        );
        let options_json = seal_options(conn, &options)?;
        let fire_at = trailing.min(max_fire_at);
        let count = count.saturating_add(1);
        conn.prepare_cached(
            "UPDATE harvest_debounce SET last_input = ?3, start_options = ?4, \
               effective_fire_at = ?5, pending_count = ?6, updated_at = ?7 \
             WHERE workflow_name = ?1 AND debounce_key = ?2",
        )?
        .execute(params![
            workflow_name,
            key,
            input_json,
            options_json,
            fire_at,
            count,
            now
        ])?;
        (id, fire_at, count)
    } else {
        let options_json = seal_options(conn, options)?;
        let max_fire_at = now.saturating_add(max_wait_ms);
        let fire_at = trailing.min(max_fire_at);
        conn.prepare_cached(
            "INSERT INTO harvest_debounce (workflow_name, debounce_key, workflow_id, \
               last_input, start_options, effective_fire_at, max_fire_at, pending_count, \
               created_at, updated_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1, ?8, ?8)",
        )?
        .execute(params![
            workflow_name,
            key,
            workflow_id,
            input_json,
            options_json,
            fire_at,
            max_fire_at,
            now
        ])?;
        (workflow_id.to_string(), fire_at, 1)
    };
    Ok(DebounceAdmission {
        workflow_id,
        debounce_key: key.to_string(),
        fire_at: millis(fire_at),
        pending_count: u64::try_from(pending_count).unwrap_or(0),
    })
}

/// The open batch of `(workflow_name, key)`: its workflow id, payloads,
/// options and fire time. The payloads and the options keep their stored
/// form.
pub(super) struct OpenBatch {
    pub(super) workflow_id: String,
    pub(super) payloads: Vec<Value>,
    pub(super) options: String,
    pub(super) fire_at: i64,
}

/// The open batch of `(workflow_name, key)`, if any.
pub(super) fn open_batch(
    conn: &Connection,
    workflow_name: &str,
    key: &str,
) -> SqliteResult<Option<OpenBatch>> {
    let row: Option<(String, String, String, i64)> = conn
        .prepare_cached(
            "SELECT workflow_id, buffered_payloads, start_options, fire_at \
               FROM harvest_event_batches WHERE workflow_name = ?1 AND batch_key = ?2",
        )?
        .query_row(params![workflow_name, key], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .optional()?;
    row.map(|(workflow_id, payloads, options, fire_at)| {
        Ok(OpenBatch {
            workflow_id,
            payloads: serde_json::from_str(&payloads)?,
            options,
            fire_at,
        })
    })
    .transpose()
}

/// Write the open batch of `(workflow_name, key)`.
pub(super) fn put_batch(
    conn: &Connection,
    workflow_name: &str,
    key: &str,
    batch: &OpenBatch,
    max_size: usize,
    now: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_event_batches (workflow_name, batch_key, workflow_id, \
           buffered_payloads, start_options, fire_at, max_size, created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8) \
         ON CONFLICT (workflow_name, batch_key) DO UPDATE SET \
           buffered_payloads = excluded.buffered_payloads, \
           start_options = excluded.start_options, updated_at = excluded.updated_at",
    )?
    .execute(params![
        workflow_name,
        key,
        batch.workflow_id,
        serde_json::to_string(&batch.payloads)?,
        batch.options,
        batch.fire_at,
        i64::try_from(max_size).unwrap_or(i64::MAX),
        now
    ])?;
    Ok(())
}

/// Move the fire of the open batch of `(workflow_name, key)` in to
/// `latest`, and never out. A full batch that does not decode stays
/// buffered, and this gives the fire pass a short deadline to try it again.
pub(super) fn pull_in_batch(
    conn: &Connection,
    workflow_name: &str,
    key: &str,
    latest: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_event_batches SET fire_at = MIN(fire_at, ?3) \
         WHERE workflow_name = ?1 AND batch_key = ?2",
    )?
    .execute(params![workflow_name, key, latest])?;
    Ok(())
}

/// Delete the open batch of `(workflow_name, key)`.
pub(super) fn delete_batch(conn: &Connection, workflow_name: &str, key: &str) -> SqliteResult<()> {
    conn.prepare_cached(
        "DELETE FROM harvest_event_batches WHERE workflow_name = ?1 AND batch_key = ?2",
    )?
    .execute(params![workflow_name, key])?;
    Ok(())
}

/// Delete the debounce row of `(workflow_name, key)`.
pub(super) fn delete_debounce(
    conn: &Connection,
    workflow_name: &str,
    key: &str,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "DELETE FROM harvest_debounce WHERE workflow_name = ?1 AND debounce_key = ?2",
    )?
    .execute(params![workflow_name, key])?;
    Ok(())
}

/// The kind of a row that [`due_starts`] reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HeldKind {
    Debounce,
    Batch,
}

/// Move the fire of a held debounce or batch row of `kind` to `at`.
pub(super) fn hold_until(
    conn: &Connection,
    kind: HeldKind,
    workflow_name: &str,
    key: &str,
    at: i64,
) -> SqliteResult<()> {
    let sql = match kind {
        HeldKind::Batch => {
            "UPDATE harvest_event_batches SET fire_at = ?3 \
              WHERE workflow_name = ?1 AND batch_key = ?2"
        }
        HeldKind::Debounce => {
            "UPDATE harvest_debounce SET effective_fire_at = ?3 \
              WHERE workflow_name = ?1 AND debounce_key = ?2"
        }
    };
    conn.prepare_cached(sql)?
        .execute(params![workflow_name, key, at])?;
    Ok(())
}

/// One debounce or batch row that is due.
pub(super) struct DueStart {
    pub(super) kind: HeldKind,
    pub(super) workflow_name: String,
    pub(super) key: String,
    pub(super) workflow_id: String,
    /// The input of the run: the last input of a debounce, or the JSON array
    /// of the payloads of a batch.
    pub(super) input: String,
    pub(super) options: String,
}

/// The debounce and batch rows due at `now`, the earliest fire first. `?3`
/// is a JSON array of the registered types. A row of another type stays
/// held, and it never takes the place of a row that can fire.
const DUE_STARTS_SQL: &str = "\
SELECT kind, workflow_name, k, workflow_id, input, start_options FROM ( \
    SELECT 0 AS kind, workflow_name, debounce_key AS k, workflow_id, last_input AS input, \
           start_options, effective_fire_at AS fire_at \
      FROM harvest_debounce \
     WHERE effective_fire_at <= ?1 AND workflow_name IN (SELECT value FROM json_each(?3)) \
    UNION ALL \
    SELECT 1, workflow_name, batch_key, workflow_id, buffered_payloads, start_options, fire_at \
      FROM harvest_event_batches \
     WHERE fire_at <= ?1 AND workflow_name IN (SELECT value FROM json_each(?3)) \
) ORDER BY fire_at LIMIT ?2";

/// See [`DUE_STARTS_SQL`].
pub(super) fn due_starts(
    conn: &Connection,
    now: i64,
    registered: &str,
) -> SqliteResult<Vec<DueStart>> {
    conn.prepare_cached(DUE_STARTS_SQL)?
        .query_map(params![now, FIRE_BATCH_SIZE, registered], |row| {
            Ok(DueStart {
                kind: if row.get::<_, i64>(0)? == 0 {
                    HeldKind::Debounce
                } else {
                    HeldKind::Batch
                },
                workflow_name: row.get(1)?,
                key: row.get(2)?,
                workflow_id: row.get(3)?,
                input: row.get(4)?,
                options: row.get(5)?,
            })
        })?
        .collect::<Result<_, _>>()
        .map_err(Into::into)
}

/// Every held start, by kind, then by workflow type and key.
const PENDING_STARTS_SQL: &str = "\
SELECT 0, workflow_name, debounce_key, workflow_id, pending_count, effective_fire_at, NULL \
  FROM harvest_debounce \
UNION ALL \
SELECT 1, workflow_name, batch_key, workflow_id, json_array_length(buffered_payloads), \
       fire_at, NULL \
  FROM harvest_event_batches \
UNION ALL \
SELECT 2, workflow_name, throttle_key, workflow_id, 1, NULL, expires_at \
  FROM harvest_start_throttle \
ORDER BY 1, 2, 3";

/// See [`PENDING_STARTS_SQL`].
pub(super) fn pending_starts(conn: &Connection) -> SqliteResult<Vec<PendingStart>> {
    conn.prepare_cached(PENDING_STARTS_SQL)?
        .query_map([], |row| {
            Ok(PendingStart {
                kind: match row.get::<_, i64>(0)? {
                    0 => PendingKind::Debounce,
                    1 => PendingKind::Batch,
                    _ => PendingKind::Throttle,
                },
                workflow_name: row.get(1)?,
                key: row.get(2)?,
                workflow_id: row.get(3)?,
                pending_count: u64::try_from(row.get::<_, i64>(4)?).unwrap_or(0),
                fire_at: row.get::<_, Option<i64>>(5)?.map(millis),
                expires_at: row.get::<_, Option<i64>>(6)?.map(millis),
            })
        })?
        .collect::<Result<_, _>>()
        .map_err(Into::into)
}
