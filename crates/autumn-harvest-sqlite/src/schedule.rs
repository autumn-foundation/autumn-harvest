//! Cron and interval schedules (issue #2031).
//!
//! A schedule is one row of `harvest_schedules`, keyed by its workflow name,
//! as on Postgres. Each `poll_once` pass fires the rows whose slot is due.
//! [`SqliteRuntime`](crate::SqliteRuntime) starts the run. This module owns
//! the rows and the slot rules.
//!
//! The slot arithmetic is the core [`schedule_plan`], which the Postgres
//! scheduler also calls. So both backends compute the same slots.
//!
//! Catch-up is off: a due row fires one run for its oldest slot. The next
//! slot then counts from that slot, or from now after a long gap.
//!
//! The backend accepts the core [`WorkflowSchedule`]. It rejects, by name,
//! each field it cannot honor. It ignores `jitter`. Postgres spreads the
//! fires with it, so the parity guard lists it as a gap. Retry jitter is
//! ignored too.

use autumn_harvest::policy::{
    CatchupPolicy, OverlapPolicy, RetryPolicy, Schedule, SkipPolicy, WorkflowSchedule,
};
use autumn_harvest::schedule_patch::{
    WorkflowSchedulePatch, merge_workflow_fields, validate_effective_workflow,
    workflow_fields_are_empty,
};
use autumn_harvest::schedule_plan;
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::refusal::{Refusal, first};

/// One stored schedule, as [`SqliteRuntime::list_schedules`](crate::SqliteRuntime::list_schedules)
/// returns it.
///
/// It is `non_exhaustive`, so a later field is not a breaking change. It has
/// no `PartialEq`, because [`Schedule`] has none.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ScheduleSummary {
    /// The workflow that each fire starts. It is also the schedule key.
    pub workflow_name: String,
    /// The cron or interval spec.
    pub schedule: Schedule,
    /// The run limit of `skip` (issue #2390).
    pub max_active_runs: u32,
    /// The input of each run (issue #2471).
    pub input: Value,
    /// The overlap policy: `Skip` or `AllowAll` (issue #2471).
    pub overlap_policy: OverlapPolicy,
    /// `true` while the schedule is paused.
    pub paused: bool,
    /// The reason of the pause, while paused (issue #2471).
    pub pause_reason: Option<String>,
    /// The next slot. `None` never fires.
    pub next_run_at: Option<Timestamp>,
    /// The slot of the last started run.
    pub last_run_at: Option<Timestamp>,
    /// The DAG that gates the fires, if any. A fire of an unregistered DAG
    /// parks the schedule, as on Postgres.
    pub dag_name: Option<String>,
    /// The resolved catch-up policy.
    pub catchup_policy: CatchupPolicy,
    /// The jitter window of each fire.
    pub jitter: std::time::Duration,
    /// The buffer cap of `BufferAll`.
    pub buffer_all_max: u32,
    /// The buffered fire times, oldest first.
    pub buffered_runs: Vec<Timestamp>,
    /// The calendar that filters the fire dates, if any.
    pub calendar: Option<String>,
    /// What a fire on an excluded date does.
    pub skip_policy: SkipPolicy,
    /// The hard end of the schedule, if any.
    pub end_at: Option<Timestamp>,
    /// The most runs that the schedule starts, if bounded.
    pub max_runs: Option<u32>,
    /// The runs that the schedule has started.
    pub runs_started: u32,
    /// When a bound ended the schedule.
    pub exhausted_at: Option<Timestamp>,
    /// The bound that ended the schedule: `end_at_reached` or
    /// `max_runs_exhausted`.
    pub exhausted_reason: Option<String>,
    /// The failures in a row that pause the schedule, if set.
    pub consecutive_failure_limit: Option<u32>,
    /// The failures in a row of the scheduled runs.
    pub consecutive_failure_count: u32,
    /// When the failure limit paused the schedule.
    pub auto_paused_at: Option<Timestamp>,
    /// The retry policy of each run. It wins over the type policy.
    pub retry_policy: Option<RetryPolicy>,
    /// The missed slots that the last catch-up dropped.
    pub last_catchup_dropped: u64,
    /// When a catch-up last dropped a slot.
    pub last_catchup_at: Option<Timestamp>,
}

/// One decision of the schedule tick, as
/// [`SqliteRuntime::schedule_decisions`](crate::SqliteRuntime::schedule_decisions)
/// returns it.
///
/// The fields and the reason codes are those of the Postgres decision log.
/// It is `non_exhaustive`, so a later field is not a breaking change.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ScheduleDecision {
    /// The row id. A later decision has a higher id.
    pub id: i64,
    /// The schedule, or the DAG for a `dag` target.
    pub schedule_name: String,
    /// `workflow` or `dag`.
    pub target_kind: String,
    /// `fired` or `skipped`.
    pub decision: String,
    /// The reason code, such as `fired_ok` or `max_active_runs_reached`.
    pub reason_code: String,
    /// The context of the decision.
    pub detail: Option<Value>,
    /// When the tick decided.
    pub occurred_at: Timestamp,
    /// The next fire time after the decision.
    pub next_fire_at: Timestamp,
}

/// The namespace of the schedule ids. A fixed value keeps each id stable
/// across restarts and copies of the file.
const SCHEDULE_ID_NAMESPACE: uuid::Uuid =
    uuid::Uuid::from_u128(0x7c1d_4a52_9b0e_4f3a_8d61_2471_5c4e_a9b3);

/// The id of the schedule of `workflow_name`.
///
/// It seeds the jitter of each fire, as the row id does on Postgres. So the
/// offsets are stable across restarts, but differ from the Postgres ones.
#[must_use]
pub fn schedule_id(workflow_name: &str) -> uuid::Uuid {
    uuid::Uuid::new_v5(&SCHEDULE_ID_NAMESPACE, workflow_name.as_bytes())
}

/// A due schedule, read inside its fire transaction.
pub struct Due {
    /// The schedule key and the workflow to start.
    pub workflow_name: String,
    /// The input of the run.
    pub input: Value,
    /// `true` for `allow_all`. Then the run limit does not apply.
    pub allow_all: bool,
    /// The run limit of `skip`.
    pub max_active_runs: i64,
    /// The due slot in epoch milliseconds.
    pub slot: i64,
    schedule: Schedule,
}

/// Insert or update the code value `schedule` at `now`, in epoch
/// milliseconds.
///
/// A stored operator override wins over `schedule` (issue #2390). So the row
/// holds the merged value, and an app that upserts on every open keeps the
/// override.
///
/// A new row takes its first slot after `now`, and its `paused` flag from
/// `schedule`. An update keeps the stored pause, so an app can upsert on
/// every open. An update with the same effective spec also keeps the next
/// slot, so a reopen never moves a slot. A changed spec counts its next slot
/// from `now`.
pub fn upsert(conn: &Connection, schedule: &WorkflowSchedule, now: i64) -> SqliteResult<()> {
    // After this check the overlap policy is `skip` or `allow_all`.
    check_supported(schedule)?;
    autumn_harvest::policy::validate_schedule(&schedule.schedule)
        .map_err(SqliteError::InvalidSchedule)?;
    let tx = conn.unchecked_transaction()?;
    let effective = match load_override(&tx, &schedule.workflow_name)? {
        Some(stored) => effective_under(schedule, &stored.fields)?,
        None => schedule.clone(),
    };
    write_row(&tx, &effective, schedule, now)?;
    tx.commit()?;
    Ok(())
}

/// Write the effective value of a schedule, and its code value.
fn write_row(
    conn: &Connection,
    effective: &WorkflowSchedule,
    code: &WorkflowSchedule,
    now: i64,
) -> SqliteResult<()> {
    let spec = serde_json::to_string(&effective.schedule)?;
    let stored: Option<(String, Option<i64>)> = conn
        .prepare_cached(
            "SELECT schedule_json, next_run_at FROM harvest_schedules WHERE workflow_name = ?1",
        )?
        .query_row([&effective.workflow_name], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?;
    let next_run_at = match stored {
        Some((old_spec, next)) if old_spec == spec => next,
        _ => first_slot(&effective.schedule, now),
    };
    conn.prepare_cached(
        "INSERT INTO harvest_schedules (workflow_name, schedule_json, input_json, \
           overlap_policy, max_active_runs, paused, next_run_at, code_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
         ON CONFLICT (workflow_name) DO UPDATE SET \
           schedule_json = excluded.schedule_json, input_json = excluded.input_json, \
           overlap_policy = excluded.overlap_policy, \
           max_active_runs = excluded.max_active_runs, next_run_at = excluded.next_run_at, \
           code_json = excluded.code_json",
    )?
    .execute(params![
        effective.workflow_name,
        spec,
        serde_json::to_string(&effective.input)?,
        effective.overlap_policy.as_str(),
        i64::from(effective.max_active_runs),
        effective.paused,
        next_run_at,
        serde_json::to_string(code)?,
    ])?;
    Ok(())
}

/// One stored operator override of a schedule (issue #2390), as
/// [`SqliteRuntime::schedule_override`](crate::SqliteRuntime::schedule_override)
/// returns it.
///
/// It is `non_exhaustive`, so a later field is not a breaking change.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ScheduleOverride {
    /// The workflow name of the schedule.
    pub workflow_name: String,
    /// The fields that the override sets. A field that is `None` takes the
    /// code value.
    pub fields: WorkflowSchedulePatch,
    /// The operator's stated reason, if any.
    pub reason: Option<String>,
    /// The actor that last changed the override.
    pub updated_by: String,
    /// When the override was first stored.
    pub created_at: Timestamp,
    /// When the override last changed.
    pub updated_at: Timestamp,
}

/// The stored form of the override fields that this backend honors.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OverrideFieldsJson {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    schedule: Option<Schedule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_active_runs: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    overlap_policy: Option<String>,
}

impl OverrideFieldsJson {
    fn from_fields(fields: &WorkflowSchedulePatch) -> Self {
        Self {
            schedule: fields.schedule.clone(),
            max_active_runs: fields.max_active_runs,
            overlap_policy: fields.overlap_policy.map(|p| p.as_str().to_string()),
        }
    }

    fn into_fields(self) -> WorkflowSchedulePatch {
        WorkflowSchedulePatch {
            schedule: self.schedule,
            max_active_runs: self.max_active_runs,
            overlap_policy: self.overlap_policy.as_deref().map(OverlapPolicy::from_db),
            ..WorkflowSchedulePatch::default()
        }
    }
}

/// The override of `workflow_name`, if one is stored.
pub fn load_override(
    conn: &Connection,
    workflow_name: &str,
) -> SqliteResult<Option<ScheduleOverride>> {
    let row = conn
        .prepare_cached(
            "SELECT fields_json, reason, updated_by, created_at, updated_at \
             FROM harvest_schedule_overrides WHERE workflow_name = ?1",
        )?
        .query_row([workflow_name], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .optional()?;
    let Some((fields, reason, updated_by, created_at, updated_at)) = row else {
        return Ok(None);
    };
    let fields: OverrideFieldsJson = serde_json::from_str(&fields)
        .map_err(|_| SqliteError::corrupt("harvest_schedule_overrides.fields_json"))?;
    Ok(Some(ScheduleOverride {
        workflow_name: workflow_name.to_string(),
        fields: fields.into_fields(),
        reason,
        updated_by,
        created_at: to_time(created_at),
        updated_at: to_time(updated_at),
    }))
}

/// Merge `patch` over the stored override of `workflow_name` at `now`
/// (issue #2390), and return the effective schedule.
///
/// The merge and its checks are the Postgres rules of issue #2386. A field
/// that this backend cannot honor is refused by name before any write, so a
/// refused patch writes nothing. A merge that sets no field deletes the
/// override, so the schedule takes its code value again.
pub fn set_override(
    conn: &Connection,
    workflow_name: &str,
    patch: &WorkflowSchedulePatch,
    actor: &str,
    reason: Option<&str>,
    now: i64,
) -> SqliteResult<WorkflowSchedule> {
    refuse_unsupported_override(patch)?;
    let tx = conn.unchecked_transaction()?;
    let code = load_code(&tx, workflow_name)?;
    let stored = load_override(&tx, workflow_name)?
        .map(|stored| stored.fields)
        .unwrap_or_default();
    let merged = merge_workflow_fields(patch, &stored);
    let effective = effective_under(&code, &merged)?;
    if workflow_fields_are_empty(&merged) {
        tx.prepare_cached("DELETE FROM harvest_schedule_overrides WHERE workflow_name = ?1")?
            .execute([workflow_name])?;
    } else {
        tx.prepare_cached(
            "INSERT INTO harvest_schedule_overrides \
               (workflow_name, fields_json, reason, updated_by, created_at, updated_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?5) \
             ON CONFLICT (workflow_name) DO UPDATE SET \
               fields_json = excluded.fields_json, reason = excluded.reason, \
               updated_by = excluded.updated_by, updated_at = excluded.updated_at",
        )?
        .execute(params![
            workflow_name,
            serde_json::to_string(&OverrideFieldsJson::from_fields(&merged))?,
            reason,
            actor,
            now,
        ])?;
    }
    write_row(&tx, &effective, &code, now)?;
    // `write_row` keeps the stored pause. Return that pause, not the code one.
    let mut effective = effective;
    effective.paused = tx
        .prepare_cached("SELECT paused FROM harvest_schedules WHERE workflow_name = ?1")?
        .query_row([workflow_name], |row| row.get(0))?;
    tx.commit()?;
    Ok(effective)
}

/// Delete the override of `workflow_name` at `now` (issue #2390), so the
/// schedule takes its code value again. Returns whether an override existed.
pub fn clear_override(conn: &Connection, workflow_name: &str, now: i64) -> SqliteResult<bool> {
    let tx = conn.unchecked_transaction()?;
    let code = load_code(&tx, workflow_name)?;
    let removed = tx
        .prepare_cached("DELETE FROM harvest_schedule_overrides WHERE workflow_name = ?1")?
        .execute([workflow_name])?;
    write_row(&tx, &code, &code, now)?;
    tx.commit()?;
    Ok(removed > 0)
}

/// The stored code value of a schedule, as [`stored_code`] reads it.
#[derive(Debug)]
pub enum StoredCode {
    /// No row has the workflow name.
    Missing,
    /// A row from before issue #2390. It has no code value until its next
    /// upsert.
    Legacy,
    /// The code value of the row.
    Code(Box<WorkflowSchedule>),
}

/// The stored code value of a schedule.
pub fn stored_code(conn: &Connection, workflow_name: &str) -> SqliteResult<StoredCode> {
    let code: Option<Option<String>> = conn
        .prepare_cached("SELECT code_json FROM harvest_schedules WHERE workflow_name = ?1")?
        .query_row([workflow_name], |row| row.get(0))
        .optional()?;
    match code {
        None => Ok(StoredCode::Missing),
        Some(None) => Ok(StoredCode::Legacy),
        Some(Some(json)) => serde_json::from_str(&json)
            .map(|code| StoredCode::Code(Box::new(code)))
            .map_err(|_| SqliteError::corrupt("harvest_schedules.code_json")),
    }
}

/// The code value of a stored schedule.
fn load_code(conn: &Connection, workflow_name: &str) -> SqliteResult<WorkflowSchedule> {
    let code: Option<Option<String>> = conn
        .prepare_cached("SELECT code_json FROM harvest_schedules WHERE workflow_name = ?1")?
        .query_row([workflow_name], |row| row.get(0))
        .optional()?;
    match code {
        None => Err(SqliteError::ScheduleNotFound(workflow_name.to_string())),
        // A row from before issue #2390 has no code value until its next upsert.
        Some(None) => Err(SqliteError::InvalidSchedule(format!(
            "schedule '{workflow_name}' has no stored code value; upsert it again first"
        ))),
        Some(Some(json)) => serde_json::from_str(&json)
            .map_err(|_| SqliteError::corrupt("harvest_schedules.code_json")),
    }
}

/// The code value `code` with `fields` applied, under the Postgres checks
/// and this backend's limits.
fn effective_under(
    code: &WorkflowSchedule,
    fields: &WorkflowSchedulePatch,
) -> SqliteResult<WorkflowSchedule> {
    // This backend ignores jitter, so a default cron jitter must not limit the cadence.
    let mut code = code.clone();
    code.jitter = std::time::Duration::ZERO;
    let effective = validate_effective_workflow(&code, fields).map_err(|error| match error {
        autumn_harvest::HarvestError::Config(message) => SqliteError::InvalidSchedule(message),
        other => SqliteError::InvalidSchedule(other.to_string()),
    })?;
    check_supported(&effective)?;
    Ok(effective)
}

/// Refuse each override field that this backend cannot honor, by name
/// (issue #2390).
///
/// The backend honors the cadence, `max_active_runs`, and the `skip` and
/// `allow_all` overlap policies. Catch-up is always off and jitter is
/// ignored here, so an override of either would change nothing. It is
/// refused, not dropped, so an operator never sees a silent no-op.
fn refuse_unsupported_override(patch: &WorkflowSchedulePatch) -> SqliteResult<()> {
    first(OVERRIDE_REFUSALS, patch).map_or(Ok(()), |refusal| {
        Err(SqliteError::Unsupported(format!(
            "WorkflowSchedulePatch.{} — the sqlite backend cannot override it (issue #2390)",
            refusal.feature
        )))
    })
}

/// The override fields that this backend refuses, in report order.
pub const OVERRIDE_REFUSALS: &[Refusal<WorkflowSchedulePatch>] = &[
    Refusal::new("input", |p| p.input.is_some()),
    Refusal::new("queue_name", |p| p.queue_name.is_some()),
    Refusal::new("catchup", |p| p.catchup.is_some()),
    Refusal::new("jitter", |p| p.jitter.is_some()),
    Refusal::new("overlap_policy", |p| {
        p.overlap_policy
            .is_some_and(|o| !matches!(o, OverlapPolicy::Skip | OverlapPolicy::AllowAll))
    }),
    Refusal::new("buffer_all_max", |p| p.buffer_all_max.is_some()),
    Refusal::new("calendar", |p| p.calendar.is_some()),
    Refusal::new("skip_policy", |p| p.skip_policy.is_some()),
    Refusal::new("consecutive_failure_limit", |p| {
        p.consecutive_failure_limit.is_some()
    }),
    Refusal::new("end_at", |p| p.end_at.is_some()),
    Refusal::new("max_runs", |p| p.max_runs.is_some()),
    Refusal::new("catchup_policy", |p| p.catchup_policy.is_some()),
    Refusal::new("retry_policy", |p| p.retry_policy.is_some()),
];

/// Remove the schedule of `workflow_name`. Its runs keep running.
pub fn delete(conn: &Connection, workflow_name: &str) -> SqliteResult<()> {
    let tx = conn.unchecked_transaction()?;
    let removed = tx
        .prepare_cached("DELETE FROM harvest_schedules WHERE workflow_name = ?1")?
        .execute([workflow_name])?;
    // An override outlives no schedule, so a new schedule of the name starts
    // from its code value (issue #2390).
    tx.prepare_cached("DELETE FROM harvest_schedule_overrides WHERE workflow_name = ?1")?
        .execute([workflow_name])?;
    tx.commit()?;
    if removed == 0 {
        return Err(SqliteError::ScheduleNotFound(workflow_name.to_string()));
    }
    Ok(())
}

/// Pause or resume the schedule of `workflow_name`.
///
/// A resume counts the next slot from `now`, so the slots missed while
/// paused do not fire. A resume of a running schedule changes nothing. A
/// pause stores `reason`, and a resume clears it (issue #2471).
pub fn set_paused(
    conn: &Connection,
    workflow_name: &str,
    paused: bool,
    reason: Option<&str>,
    now: i64,
) -> SqliteResult<()> {
    let tx = conn.unchecked_transaction()?;
    let Some((spec, was_paused)) = tx
        .prepare_cached(
            "SELECT schedule_json, paused FROM harvest_schedules WHERE workflow_name = ?1",
        )?
        .query_row([workflow_name], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
        })
        .optional()?
    else {
        return Err(SqliteError::ScheduleNotFound(workflow_name.to_string()));
    };
    if paused {
        tx.prepare_cached(
            "UPDATE harvest_schedules SET paused = 1, pause_reason = ?2 WHERE workflow_name = ?1",
        )?
        .execute(params![workflow_name, reason])?;
    } else if was_paused {
        let next = first_slot(&parse_spec(&spec)?, now);
        tx.prepare_cached(
            "UPDATE harvest_schedules SET paused = 0, next_run_at = ?2, pause_reason = NULL \
             WHERE workflow_name = ?1",
        )?
        .execute(params![workflow_name, next])?;
    }
    tx.commit()?;
    Ok(())
}

/// Every stored schedule, by workflow name.
pub fn list(conn: &Connection) -> SqliteResult<Vec<ScheduleSummary>> {
    let mut stmt = conn.prepare_cached(
        "SELECT workflow_name, schedule_json, paused, next_run_at, last_run_at, \
           max_active_runs, input_json, overlap_policy, pause_reason \
         FROM harvest_schedules ORDER BY workflow_name",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            (
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, bool>(2)?,
                row.get::<_, Option<i64>>(3)?,
            ),
            (
                row.get::<_, Option<i64>>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, String>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, Option<String>>(8)?,
            ),
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let ((workflow_name, spec, paused, next), (last, max_active_runs, input, overlap, reason)) =
            row?;
        out.push(ScheduleSummary {
            workflow_name,
            schedule: parse_spec(&spec)?,
            max_active_runs: u32::try_from(max_active_runs)
                .map_err(|_| SqliteError::corrupt("harvest_schedules.max_active_runs"))?,
            input: serde_json::from_str(&input)
                .map_err(|_| SqliteError::corrupt("harvest_schedules.input_json"))?,
            overlap_policy: OverlapPolicy::from_db(&overlap),
            paused,
            pause_reason: reason.filter(|_| paused),
            next_run_at: next.map(autumn_harvest::time::from_millisecond_clamped),
            last_run_at: last.map(autumn_harvest::time::from_millisecond_clamped),
            dag_name: None,
            catchup_policy: CatchupPolicy::SkipAll,
            jitter: std::time::Duration::ZERO,
            buffer_all_max: 0,
            buffered_runs: Vec::new(),
            calendar: None,
            skip_policy: SkipPolicy::Skip,
            end_at: None,
            max_runs: None,
            runs_started: 0,
            exhausted_at: None,
            exhausted_reason: None,
            consecutive_failure_limit: None,
            consecutive_failure_count: 0,
            auto_paused_at: None,
            retry_policy: None,
            last_catchup_dropped: 0,
            last_catchup_at: None,
        });
    }
    Ok(out)
}

/// The decisions of `schedule_name`, or of every schedule, newest first.
pub fn decisions(
    conn: &Connection,
    schedule_name: Option<&str>,
) -> SqliteResult<Vec<ScheduleDecision>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, schedule_name, target_kind, decision, reason_code, detail_json, \
           occurred_at, next_fire_at \
         FROM harvest_schedule_decisions \
         WHERE ?1 IS NULL OR schedule_name = ?1 ORDER BY id DESC",
    )?;
    let rows = stmt.query_map([schedule_name], |row| {
        Ok((
            (
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ),
            (
                row.get::<_, String>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, i64>(6)?,
                row.get::<_, i64>(7)?,
            ),
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let ((id, schedule_name, target_kind, decision), (reason_code, detail, at, next)) = row?;
        let detail = detail
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .map_err(|_| SqliteError::corrupt("harvest_schedule_decisions.detail_json"))?;
        out.push(ScheduleDecision {
            id,
            schedule_name,
            target_kind,
            decision,
            reason_code,
            detail,
            occurred_at: to_time(at),
            next_fire_at: to_time(next),
        });
    }
    Ok(out)
}

/// The names of the schedules due at `now`, oldest slot first.
pub fn due_names(conn: &Connection, now: i64) -> SqliteResult<Vec<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT workflow_name FROM harvest_schedules \
         WHERE paused = 0 AND next_run_at <= ?1 ORDER BY next_run_at, workflow_name",
    )?;
    let names = stmt
        .query_map([now], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    Ok(names)
}

/// The schedule `workflow_name`, if it is still due at `now`. The caller
/// reads it inside the fire transaction, so the slot cannot fire twice.
pub fn load_due(conn: &Connection, workflow_name: &str, now: i64) -> SqliteResult<Option<Due>> {
    let row = conn
        .prepare_cached(
            "SELECT schedule_json, input_json, overlap_policy, max_active_runs, next_run_at \
             FROM harvest_schedules \
             WHERE workflow_name = ?1 AND paused = 0 AND next_run_at <= ?2",
        )?
        .query_row(params![workflow_name, now], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .optional()?;
    let Some((spec, input, overlap, max_active_runs, slot)) = row else {
        return Ok(None);
    };
    Ok(Some(Due {
        workflow_name: workflow_name.to_string(),
        input: serde_json::from_str(&input)?,
        allow_all: OverlapPolicy::from_db(&overlap) == OverlapPolicy::AllowAll,
        max_active_runs,
        slot,
        schedule: parse_spec(&spec)?,
    }))
}

/// The active runs of the schedule `workflow_name` at `now`, successors
/// included.
///
/// A run counts when its type or its schedule is `workflow_name`, as in the
/// Postgres `schedule_running_basis` (issue #2951). So a run that
/// `start_workflow` started counts. One `COUNT(*)` reads each row once, so
/// a scheduled run that matches both terms counts once. A cross-type
/// successor keeps the schedule name, so it counts. A `PAUSED` run counts
/// too, as on Postgres.
///
/// A `RUNNING` run past its deadline or with a pending cancel does not
/// count. Its next drive ends it, and Postgres has already ended it. A
/// paused run never times out, and a pause refuses a pending cancel, so a
/// paused run always counts.
///
/// A start that the throttle holds counts too, as on Postgres. It is a run
/// that has not started yet. Without it, each slot of a fast schedule adds
/// one more held start past the run limit. A held start past its
/// `schedule_to_start` does not count, because it never starts.
pub fn active_runs(conn: &Connection, workflow_name: &str, now: i64) -> SqliteResult<i64> {
    Ok(conn
        .prepare_cached(ACTIVE_RUNS_SQL)?
        .query_row(params![workflow_name, now], |row| row.get(0))?)
}

/// The count of [`active_runs`]. `?1` is the schedule name and `?2` is now.
///
/// The parentheses keep the state, cancel and deadline filters on both
/// sides of the `OR`. Each side seeks on its own index. The second subquery
/// counts the held throttled starts.
const ACTIVE_RUNS_SQL: &str = "SELECT (SELECT COUNT(*) FROM harvest_executions \
      WHERE (workflow_name = ?1 OR schedule_name = ?1) \
        AND state IN ('RUNNING', 'PAUSED') AND cancel_reason IS NULL \
        AND (state = 'PAUSED' OR deadline_at IS NULL OR deadline_at > ?2)) \
    + (SELECT COUNT(*) FROM harvest_start_throttle \
      WHERE workflow_name = ?1 AND (expires_at IS NULL OR expires_at > ?2))";

/// Move `due` to its next slot after a fire at `now`. `dispatched` is `true`
/// when the slot has its run, so the slot becomes `last_run_at`.
pub fn advance(conn: &Connection, due: &Due, now: i64, dispatched: bool) -> SqliteResult<()> {
    let slot = to_time(due.slot);
    let next = schedule_plan::next_slot_after_fire(&due.schedule, slot, to_time(now))
        .map(jiff::Timestamp::as_millisecond);
    conn.prepare_cached(
        "UPDATE harvest_schedules SET next_run_at = ?2, \
           last_run_at = CASE WHEN ?3 THEN ?4 ELSE last_run_at END \
         WHERE workflow_name = ?1",
    )?
    .execute(params![due.workflow_name, next, dispatched, due.slot])?;
    Ok(())
}

/// What a trigger of a schedule did (issue #2471).
///
/// It is `non_exhaustive`, so a later outcome is not a breaking change.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ScheduleTrigger {
    /// The trigger started a run.
    Fired {
        /// The new run.
        exec_id: autumn_harvest::ExecutionId,
        /// Its business id: `manual-<workflow>-<millis>-<nonce>`.
        workflow_id: String,
    },
    /// The schedule is at its run limit under `skip`. No run started.
    SkippedOverlap {
        /// The business id that the run would have had, as on Postgres.
        workflow_id: String,
    },
    /// The schedule is paused and the call did not force it. No run started.
    Paused,
    /// The start throttle holds the run, as on Postgres. A fire starts it
    /// with this id when a token is free.
    Deferred {
        /// The business id of the held run.
        workflow_id: String,
    },
}

/// A schedule as a trigger reads it.
pub struct Manual {
    /// The input of the run.
    pub input: Value,
    /// The stored overlap policy.
    pub overlap_policy: OverlapPolicy,
    /// The run limit of `skip`.
    pub max_active_runs: i64,
    /// `true` while the schedule is paused.
    pub paused: bool,
}

/// The schedule `workflow_name` for a trigger, whatever its slot.
pub fn load_manual(conn: &Connection, workflow_name: &str) -> SqliteResult<Option<Manual>> {
    let row = conn
        .prepare_cached(
            "SELECT input_json, overlap_policy, max_active_runs, paused \
             FROM harvest_schedules WHERE workflow_name = ?1",
        )?
        .query_row([workflow_name], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })
        .optional()?;
    let Some((input, overlap, max_active_runs, paused)) = row else {
        return Ok(None);
    };
    Ok(Some(Manual {
        input: serde_json::from_str(&input)
            .map_err(|_| SqliteError::corrupt("harvest_schedules.input_json"))?,
        overlap_policy: OverlapPolicy::from_db(&overlap),
        max_active_runs,
        paused,
    }))
}

/// The `workflow_id` of a triggered run. It mirrors the Postgres form
/// `manual-<schedule id>-<millis>-<nonce>`. The workflow name stands for the
/// schedule id. The nonce keeps two triggers in one millisecond apart.
pub fn manual_workflow_id(workflow_name: &str, now: i64) -> String {
    format!(
        "manual-{workflow_name}-{now}-{}",
        uuid::Uuid::new_v4().simple()
    )
}

/// Refuse a trigger overlap policy that this backend cannot honor.
pub fn check_trigger_policy(policy: OverlapPolicy) -> SqliteResult<()> {
    if matches!(policy, OverlapPolicy::Skip | OverlapPolicy::AllowAll) {
        return Ok(());
    }
    Err(SqliteError::Unsupported(format!(
        "overlap_policy {} — the sqlite backend supports skip and allow_all (issue #2466)",
        policy.as_str()
    )))
}

/// The `workflow_id` of the run of one slot. It mirrors the Postgres form
/// `sched:<schedule id>:<workflow>:<seconds>`. The workflow name is the key
/// here, so it stands for the schedule id.
pub fn slot_workflow_id(workflow_name: &str, slot: i64) -> String {
    let secs = slot.div_euclid(1000);
    match slot.rem_euclid(1000) {
        0 => format!("sched:{workflow_name}:{secs}"),
        millis => format!("sched:{workflow_name}:{secs}.{:06}", millis * 1000),
    }
}

/// Refuse each field this backend cannot honor, by name. The message starts
/// with the field token, as other unsupported features do.
fn check_supported(schedule: &WorkflowSchedule) -> SqliteResult<()> {
    first(SCHEDULE_REFUSALS, schedule).map_or(Ok(()), |refusal| {
        Err(SqliteError::Unsupported(format!(
            "WorkflowSchedule.{} — the sqlite backend does not support it (issue #2031)",
            refusal.feature
        )))
    })
}

/// The catch-up policy that `schedule` resolves to.
fn catchup_of(schedule: &WorkflowSchedule) -> CatchupPolicy {
    schedule.catchup_policy.unwrap_or(if schedule.catchup {
        CatchupPolicy::Unbounded
    } else {
        CatchupPolicy::SkipAll
    })
}

/// The `WorkflowSchedule` fields that this backend refuses, in report order.
pub const SCHEDULE_REFUSALS: &[Refusal<WorkflowSchedule>] = &[
    // A DAG schedule fires the shadow workflow of its DAG.
    // So its `workflow_name` is the DAG name, as on Postgres.
    Refusal::new("dag_name", |s| {
        s.dag_name
            .as_ref()
            .is_some_and(|dag| *dag != s.workflow_name)
    }),
    Refusal::new("catchup_policy", |s| {
        s.catchup_policy.is_some() && catchup_of(s) != CatchupPolicy::SkipAll
    }),
    Refusal::new("catchup", |s| catchup_of(s) != CatchupPolicy::SkipAll),
    Refusal::new("overlap_policy", |s| {
        !matches!(
            s.overlap_policy,
            OverlapPolicy::Skip | OverlapPolicy::AllowAll
        )
    }),
    Refusal::new("calendar", |s| s.calendar.is_some()),
    Refusal::new("end_at", |s| s.end_at.is_some()),
    Refusal::new("max_runs", |s| s.max_runs.is_some()),
    Refusal::new("consecutive_failure_limit", |s| {
        s.consecutive_failure_limit.is_some()
    }),
    Refusal::new("retry_policy", |s| s.retry_policy.is_some()),
    Refusal::new("execution_timeout", |s| s.execution_timeout.is_some()),
    Refusal::new("chain_execution_timeout", |s| {
        s.chain_execution_timeout.is_some()
    }),
    Refusal::new("all_writable_shards", |s| s.all_writable_shards),
    Refusal::new("queue_name", |s| s.queue_name != "default"),
];

/// The first slot of `schedule` after `now`, in epoch milliseconds.
fn first_slot(schedule: &Schedule, now: i64) -> Option<i64> {
    schedule_plan::next_fire_after(schedule, to_time(now)).map(jiff::Timestamp::as_millisecond)
}

fn parse_spec(spec: &str) -> SqliteResult<Schedule> {
    serde_json::from_str(spec).map_err(|_| SqliteError::corrupt("schedule_json"))
}

/// An epoch-millisecond time. A value out of range reads as the epoch.
fn to_time(millis: i64) -> Timestamp {
    autumn_harvest::time::from_millisecond_clamped(millis)
}

#[cfg(test)]
mod tests {
    use autumn_harvest::ExecutionId;
    use rusqlite::Connection;
    use serde_json::json;

    use super::{ACTIVE_RUNS_SQL, active_runs, slot_workflow_id};
    use crate::{schema, store};

    #[test]
    fn a_slot_id_matches_the_postgres_form() {
        assert_eq!(slot_workflow_id("tick", 60_000), "sched:tick:60");
        assert_eq!(slot_workflow_id("tick", 60_250), "sched:tick:60.250000");
    }

    /// A migrated in-memory database.
    fn conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        schema::migrate(&conn).unwrap();
        conn
    }

    /// Insert a `RUNNING` run of `workflow_name`. `schedule` names the
    /// schedule that started it.
    fn run(conn: &Connection, workflow_name: &str, schedule: Option<&str>) -> ExecutionId {
        let exec = ExecutionId::new();
        store::insert_execution(conn, exec, workflow_name, &exec.to_string(), &json!(null))
            .unwrap();
        if let Some(schedule) = schedule {
            store::set_schedule_name(conn, exec, schedule).unwrap();
        }
        exec
    }

    // Issue #2951: a cross-type successor of the schedule counts. Its type
    // differs, but it keeps the schedule name. The test writes its row
    // directly. A run of another type with no schedule name does not count.
    #[test]
    fn a_cross_type_successor_of_the_schedule_counts() {
        let conn = conn();
        run(&conn, "next_phase", Some("nightly"));
        run(&conn, "next_phase", None);
        assert_eq!(active_runs(&conn, "nightly", 0).unwrap(), 1);
    }

    // Issue #2951: a scheduled run matches the type and the schedule name.
    // It counts once.
    #[test]
    fn a_scheduled_run_of_the_type_counts_once() {
        let conn = conn();
        run(&conn, "nightly", Some("nightly"));
        run(&conn, "nightly", None);
        assert_eq!(active_runs(&conn, "nightly", 0).unwrap(), 2);
    }

    // Issue #2951: a closed run of the type does not count.
    #[test]
    fn a_closed_run_of_the_type_does_not_count() {
        let conn = conn();
        let exec = run(&conn, "nightly", None);
        conn.execute(
            "UPDATE harvest_executions SET state = 'COMPLETED' WHERE exec_id = ?1",
            [exec.to_string()],
        )
        .unwrap();
        assert_eq!(active_runs(&conn, "nightly", 0).unwrap(), 0);
    }

    // Issue #2951: each side of the count seeks on an index with the state.
    // So a tick does not read the closed history of the type.
    #[test]
    fn the_count_seeks_on_the_type_and_the_schedule_indexes() {
        let conn = conn();
        let sql = format!("EXPLAIN QUERY PLAN {ACTIVE_RUNS_SQL}");
        let mut stmt = conn.prepare(&sql).unwrap();
        let plan: Vec<String> = stmt
            .query_map(rusqlite::params!["nightly", 0], |row| row.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let seeks = |index: &str| {
            plan.iter()
                .any(|step| step.contains(index) && step.contains("state=?"))
        };
        assert!(seeks("idx_harvest_executions_type_state"), "{plan:?}");
        assert!(seeks("idx_harvest_executions_schedule"), "{plan:?}");
    }
}
