//! Cron and interval schedules (issue #2031).
//!
//! A schedule is one row of `harvest_schedules`, keyed by its workflow name,
//! as on Postgres. Each `poll_once` pass fires the rows whose slot is due.
//! [`SqliteRuntime`](crate::SqliteRuntime) starts the run. This module owns
//! the rows and the slot rules.
//!
//! The slot arithmetic is the core [`schedule_plan`], which the Postgres
//! scheduler also calls. So both backends compute the same slots. The tick
//! decisions are in [`crate::schedule_tick`], in the Postgres order.
//!
//! The backend honors each field of the core [`WorkflowSchedule`] that
//! Postgres honors. These include catch-up, every overlap policy, jitter,
//! calendars, the run bounds, the failure limit, the retry policy and the
//! queue. A run of the schedule stores its queue. One file is one
//! writable shard, so it stores one row of an `all_writable_shards`
//! schedule. In slot mode, the plugin upserts that row on each slot file.
//! `execution_timeout` and `chain_execution_timeout` are inert, as on
//! Postgres: a run takes the deadlines of its type.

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
use crate::schedule_tick::catchup_of;

/// The origin of a run that a fire starts, as on Postgres.
pub const ORIGIN_SCHEDULED: &str = "scheduled";
/// The origin of a run that a manual trigger starts, as on Postgres.
pub const ORIGIN_MANUAL_TRIGGER: &str = "manual_trigger";

/// One stored schedule, as [`SqliteRuntime::list_schedules`](crate::SqliteRuntime::list_schedules)
/// returns it.
///
/// It is `non_exhaustive`, so a later field is not a breaking change. It has
/// no `PartialEq`, because [`Schedule`] has none.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct ScheduleSummary {
    /// The workflow that each fire starts. It is also the schedule key.
    pub workflow_name: String,
    /// The cron or interval spec.
    pub schedule: Schedule,
    /// The run limit of `skip` (issue #2390).
    pub max_active_runs: u32,
    /// The input of each run (issue #2471), in its stored column form. An
    /// operator read returns it as the Postgres `workflow_input` does. A
    /// start decodes it.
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
    /// The legacy catch-up flag, as stored.
    pub catchup: bool,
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
    /// The stored spec, after any operator override. An unset catch-up
    /// policy stays unset here, so an edit can keep the legacy flag.
    pub config: WorkflowSchedule,
}

/// One decision of the schedule tick, as
/// [`SqliteRuntime::schedule_decisions`](crate::SqliteRuntime::schedule_decisions)
/// returns it.
///
/// The fields and the reason codes are those of the Postgres decision log.
/// It is `non_exhaustive`, so a later field is not a breaking change.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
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

/// The key of the schedule of `workflow_name` on a slot file.
///
/// `slot` is `None` on the default slot and on a file with no slot. The key
/// is then the workflow name. Each other slot of an `all_writable_shards`
/// schedule holds its own row. Its key names the slot, as `name@slot`. So
/// each slot row has its own schedule id and its own fire workflow ids. Each
/// Postgres shard row also has its own id.
#[must_use]
pub fn schedule_key(
    workflow_name: &str,
    slot: Option<autumn_harvest::types::ShardId>,
) -> std::borrow::Cow<'_, str> {
    slot.map_or(std::borrow::Cow::Borrowed(workflow_name), |slot| {
        std::borrow::Cow::Owned(format!("{workflow_name}@{}", slot.as_i32()))
    })
}

/// The id of the schedule of `workflow_name` on the slot `slot`. See
/// [`schedule_key`]. With no slot it is [`schedule_id`].
///
/// The jitter of a fire takes [`schedule_id`] on each slot file. So each
/// slot file fires a due time at the same offset.
#[must_use]
pub fn schedule_id_on(
    workflow_name: &str,
    slot: Option<autumn_harvest::types::ShardId>,
) -> uuid::Uuid {
    uuid::Uuid::new_v5(
        &SCHEDULE_ID_NAMESPACE,
        schedule_key(workflow_name, slot).as_bytes(),
    )
}

/// A due schedule, read inside its fire transaction.
pub struct Due {
    /// The schedule key and the workflow to start.
    pub workflow_name: String,
    /// The effective schedule.
    pub cfg: WorkflowSchedule,
    /// The due slot in epoch milliseconds. A drain reads the next slot, or
    /// zero when the row has none.
    pub slot: i64,
    /// The next slot in epoch milliseconds, if any.
    pub next_run_at: Option<i64>,
    /// The runs that the schedule has started.
    pub runs_started: u32,
    /// The failures in a row of the scheduled runs.
    pub failure_count: u32,
    /// The buffered fire times, oldest first.
    pub buffered: Vec<Timestamp>,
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
///
/// A stored input cell that already holds its input keeps its bytes, as on
/// Postgres. So an upsert that changes nothing writes nothing, and it needs
/// no encoder.
///
/// An override input that the codecs of `conn` cannot decode holds back
/// this schedule only, as on Postgres. The upsert then writes nothing and
/// returns `Ok`, so a loop over the schedules of an app goes on.
pub fn upsert(conn: &Connection, schedule: &WorkflowSchedule, now: i64) -> SqliteResult<()> {
    check_supported(schedule)?;
    autumn_harvest::policy::validate_schedule(&schedule.schedule)
        .map_err(SqliteError::InvalidSchedule)?;
    let tx = conn.unchecked_transaction()?;
    let effective = match load_override_fields(&tx, &schedule.workflow_name)? {
        Some(Readable::Fields(fields)) => effective_under(schedule, &fields)?,
        Some(Readable::UnreadableInput { .. }) => {
            // Postgres holds back this schedule only, so the other schedules
            // of the file still converge. The effective row keeps its last
            // value. The code value still moves, as the code registry of a
            // Postgres process does, so a later patch reads the new one.
            tracing::warn!(
                schedule = %schedule.workflow_name,
                "the schedule override input does not decode; the schedule keeps its row"
            );
            write_code_only(&tx, schedule)?;
            tx.commit()?;
            return Ok(());
        }
        None => schedule.clone(),
    };
    write_row(&tx, &effective, schedule, now)?;
    tx.commit()?;
    Ok(())
}

/// Write the effective value of a schedule, and its code value.
///
/// A row that a bound ended opens again when its new bounds leave room. A
/// row whose new bounds are already met ends now. Both rules are those of a
/// Postgres update. A failure limit that is off clears an auto pause.
fn write_row(
    conn: &Connection,
    effective: &WorkflowSchedule,
    code: &WorkflowSchedule,
    now: i64,
) -> SqliteResult<()> {
    let spec = serde_json::to_string(&effective.schedule)?;
    let stored = conn
        .prepare_cached(
            "SELECT schedule_json, next_run_at, runs_started, exhausted_at, buffered_runs_json, \
               input_json, code_json \
             FROM harvest_schedules WHERE workflow_name = ?1",
        )?
        .query_row([&effective.workflow_name], |row| {
            Ok(PriorRow {
                spec: row.get(0)?,
                next_run_at: row.get(1)?,
                runs_started: row.get(2)?,
                exhausted: row.get::<_, Option<i64>>(3)?.is_some(),
                buffered: row.get(4)?,
                input: row.get(5)?,
                code: row.get(6)?,
            })
        })
        .optional()?;
    // A changed spec counts from now. A row with no next slot takes a fresh
    // one, as the Postgres update does.
    let old_next = stored.as_ref().and_then(|row| row.next_run_at);
    let next_run_at = match &stored {
        Some(row) if row.spec == spec => row
            .next_run_at
            .or_else(|| first_slot(&effective.schedule, now)),
        _ => first_slot(&effective.schedule, now),
    };
    // The input takes the column form in each of the three cells, as the
    // Postgres `workflow_input` does. The effective cells share one
    // envelope. A cell that already holds its input keeps its bytes, so a
    // converged row needs no encode.
    let name = effective.workflow_name.as_str();
    let stored_input = stored.as_ref().and_then(PriorRow::input_cell);
    let stored_code = stored.as_ref().and_then(PriorRow::code_input_cell);
    let input = kept_or_encoded(conn, name, stored_input.as_ref(), &effective.input)?;
    let code_input = kept_or_encoded(conn, name, stored_code.as_ref(), &code.input)?;
    // The update writes only a changed row. So a second registration of the
    // same schedule commits no write, as on Postgres.
    conn.prepare_cached(
        "INSERT INTO harvest_schedules (workflow_name, schedule_json, input_json, \
           overlap_policy, max_active_runs, paused, next_run_at, code_json, effective_json, \
           due_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) \
         ON CONFLICT (workflow_name) DO UPDATE SET \
           schedule_json = excluded.schedule_json, input_json = excluded.input_json, \
           overlap_policy = excluded.overlap_policy, \
           max_active_runs = excluded.max_active_runs, next_run_at = excluded.next_run_at, \
           code_json = excluded.code_json, effective_json = excluded.effective_json, \
           due_at = excluded.due_at \
         WHERE schedule_json IS NOT excluded.schedule_json \
            OR input_json IS NOT excluded.input_json \
            OR overlap_policy IS NOT excluded.overlap_policy \
            OR max_active_runs IS NOT excluded.max_active_runs \
            OR next_run_at IS NOT excluded.next_run_at \
            OR code_json IS NOT excluded.code_json \
            OR effective_json IS NOT excluded.effective_json \
            OR due_at IS NOT excluded.due_at",
    )?
    .execute(params![
        name,
        spec,
        input.to_string(),
        effective.overlap_policy.as_str(),
        i64::from(effective.max_active_runs),
        effective.paused,
        next_run_at,
        sealed_schedule(code, code_input)?,
        sealed_schedule(effective, input)?,
        next_run_at.map(|slot| due_at(name, effective, slot)),
    ])?;
    if let Some(row) = &stored {
        let kept = kept_buffer(effective, row.spec == spec, &buffered_of(&row.buffered)?);
        let kept = schedule_plan::overlap::buffered_runs_to_json(&kept).to_string();
        if kept != row.buffered {
            conn.prepare_cached(
                "UPDATE harvest_schedules SET buffered_runs_json = ?2 WHERE workflow_name = ?1",
            )?
            .execute(params![effective.workflow_name, kept])?;
        }
    }
    let (runs_started, exhausted) = stored
        .as_ref()
        .map_or((0, false), |row| (row.runs_started, row.exhausted));
    let runs_started = u32::try_from(runs_started).unwrap_or(u32::MAX);
    match bounds_verdict(effective, exhausted, runs_started, old_next, now) {
        Some(Bounds::Reopen) => {
            conn.prepare_cached(
                "UPDATE harvest_schedules SET exhausted_at = NULL, exhausted_reason = NULL \
                 WHERE workflow_name = ?1",
            )?
            .execute([&effective.workflow_name])?;
        }
        Some(Bounds::Exhaust(reason)) => exhaust(conn, &effective.workflow_name, reason, now)?,
        None => {}
    }
    if effective.consecutive_failure_limit.is_none_or(|n| n == 0) {
        conn.prepare_cached(
            "UPDATE harvest_schedules SET auto_paused_at = NULL \
             WHERE workflow_name = ?1 AND auto_paused_at IS NOT NULL",
        )?
        .execute([&effective.workflow_name])?;
    }
    Ok(())
}

/// Store the code value `code` of a row whose effective value is held back.
/// The effective columns keep their bytes. With no row, nothing changes.
fn write_code_only(conn: &Connection, code: &WorkflowSchedule) -> SqliteResult<()> {
    let name = code.workflow_name.as_str();
    let stored: Option<Option<String>> = conn
        .prepare_cached("SELECT code_json FROM harvest_schedules WHERE workflow_name = ?1")?
        .query_row([name], |row| row.get(0))
        .optional()?;
    let Some(stored) = stored else {
        return Ok(());
    };
    let prior = PriorRow {
        code: stored,
        ..PriorRow::default()
    };
    let code_input = kept_or_encoded(conn, name, prior.code_input_cell().as_ref(), &code.input)?;
    conn.prepare_cached(
        "UPDATE harvest_schedules SET code_json = ?2 \
         WHERE workflow_name = ?1 AND code_json IS NOT ?2",
    )?
    .execute(params![name, sealed_schedule(code, code_input)?])?;
    Ok(())
}

/// The cell to store for the input `value` of the schedule `name`.
///
/// The stored cell `stored` stays when it already holds `value`, under the
/// shared rule of Postgres registration. Else `value` takes a new encode. A
/// cell that does not decode reads as drift, so the write replaces it. The
/// warning holds no payload text.
fn kept_or_encoded(
    conn: &Connection,
    name: &str,
    stored: Option<&Value>,
    value: &Value,
) -> SqliteResult<Value> {
    if let Some(stored) = stored {
        match crate::codec::stored_cell_holds(conn, stored, value)? {
            Ok(true) => return Ok(stored.clone()),
            Ok(false) => {}
            Err(error) => tracing::warn!(
                schedule = %name,
                error = %error,
                "schedule input could not be decoded; registration replaces it"
            ),
        }
    }
    crate::codec::encode_value(conn, value)
}

/// The columns of a stored row that an upsert reads before it writes.
#[derive(Default)]
struct PriorRow {
    spec: String,
    next_run_at: Option<i64>,
    runs_started: i64,
    exhausted: bool,
    buffered: String,
    input: String,
    code: Option<String>,
}

impl PriorRow {
    /// The stored effective input cell. A cell that does not parse reads as
    /// drift, so the write replaces it.
    fn input_cell(&self) -> Option<Value> {
        serde_json::from_str(&self.input).ok()
    }

    /// The stored code input cell. A row from before issue #2390 has none.
    fn code_input_cell(&self) -> Option<Value> {
        let mut code: Value = serde_json::from_str(self.code.as_deref()?).ok()?;
        code.get_mut("input").map(Value::take)
    }
}

/// The buffered fire times that an update keeps, as in the Postgres update.
///
/// A buffering policy keeps the oldest times up to its new cap, so a lower
/// cap never drains more slots than it permits. Another policy, or a changed
/// spec, keeps none.
fn kept_buffer(cfg: &WorkflowSchedule, same_spec: bool, buffered: &[Timestamp]) -> Vec<Timestamp> {
    let cap = match cfg.overlap_policy {
        OverlapPolicy::BufferOne => 1,
        OverlapPolicy::BufferAll => {
            usize::try_from(cfg.buffer_all_max.max(1)).unwrap_or(usize::MAX)
        }
        _ => 0,
    };
    if !same_spec {
        return Vec::new();
    }
    buffered.iter().copied().take(cap).collect()
}

/// What an upsert does with the bounds of a row.
#[derive(Debug, PartialEq, Eq)]
enum Bounds {
    /// The new bounds leave room: the row opens again.
    Reopen,
    /// The new bounds are already met: the row ends now.
    Exhaust(&'static str),
}

/// The bounds verdict of an upsert, as in the Postgres update.
///
/// `old_next` is the next slot before the write. A due slot inside a new
/// `end_at` must fire before the row can end.
fn bounds_verdict(
    cfg: &WorkflowSchedule,
    exhausted: bool,
    runs_started: u32,
    old_next: Option<i64>,
    now: i64,
) -> Option<Bounds> {
    let now = to_time(now);
    let manual = matches!(cfg.schedule, Schedule::Manual);
    let next = schedule_plan::next_fire_after(&cfg.schedule, now);
    if exhausted {
        let end_ok = cfg.end_at.is_none_or(|end| {
            if manual {
                return now < end;
            }
            next.is_some_and(|at| at < end)
        });
        let runs_ok = cfg.max_runs.is_none_or(|max| runs_started < max);
        return (end_ok && runs_ok).then_some(Bounds::Reopen);
    }
    let runs_met = cfg
        .max_runs
        .is_some_and(|max| max > 0 && runs_started >= max);
    let end_met = cfg.end_at.is_some_and(|end| {
        if manual {
            return now >= end;
        }
        if old_next.is_some_and(|at| to_time(at) < end) {
            return false;
        }
        next.is_none_or(|at| at >= end)
    });
    if runs_met {
        Some(Bounds::Exhaust("max_runs_exhausted"))
    } else if end_met {
        Some(Bounds::Exhaust("end_at_reached"))
    } else {
        None
    }
}

/// The jittered fire time of the slot `slot`, in epoch milliseconds, rounded
/// up. The wake time reads it.
fn due_at(workflow_name: &str, cfg: &WorkflowSchedule, slot: i64) -> i64 {
    let at = crate::schedule_tick::fire_time(schedule_id(workflow_name), to_time(slot), cfg.jitter);
    ceil_millis(at)
}

/// `at` in epoch milliseconds, rounded up.
pub fn ceil_millis(at: Timestamp) -> i64 {
    let millis = at.as_millisecond();
    if to_time(millis) < at {
        millis.saturating_add(1)
    } else {
        millis
    }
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
///
/// An absent key inherits the code value. A JSON `null` on a nullable field
/// clears it, as the Postgres `workflow_fields` column does. Each key is
/// optional, so a row from before a key existed still parses.
#[expect(
    clippy::option_option,
    reason = "the stored form keeps an absent key apart from a JSON null"
)]
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OverrideFieldsJson {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    schedule: Option<Schedule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_active_runs: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    overlap_policy: Option<String>,
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    input: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    catchup: Option<bool>,
    // Whole seconds, as the Postgres `jitter_secs` column of an override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    jitter_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    buffer_all_max: Option<u32>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    calendar: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    skip_policy: Option<SkipPolicy>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    consecutive_failure_limit: Option<Option<u32>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    end_at: Option<Option<Timestamp>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    max_runs: Option<Option<u32>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    catchup_policy: Option<Option<CatchupPolicy>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    retry_policy: Option<Option<RetryPolicy>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    queue_name: Option<String>,
}

/// Read a present key as `Some`, so that a JSON `null` is `Some(None)` and
/// an absent key stays `None`.
#[expect(
    clippy::option_option,
    reason = "a present key with a JSON null is Some(None)"
)]
fn present<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

/// Read a present input key as `Some`, so that a JSON `null` input is kept.
fn present_value<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

impl OverrideFieldsJson {
    fn from_fields(fields: &WorkflowSchedulePatch) -> Self {
        Self {
            schedule: fields.schedule.clone(),
            max_active_runs: fields.max_active_runs,
            overlap_policy: fields.overlap_policy.map(|p| p.as_str().to_string()),
            input: fields.input.clone(),
            catchup: fields.catchup,
            jitter_secs: fields.jitter.map(|jitter| jitter.as_secs()),
            buffer_all_max: fields.buffer_all_max,
            calendar: fields.calendar.clone(),
            skip_policy: fields.skip_policy,
            consecutive_failure_limit: fields.consecutive_failure_limit,
            end_at: fields.end_at,
            max_runs: fields.max_runs,
            catchup_policy: fields.catchup_policy,
            retry_policy: fields.retry_policy.clone(),
            queue_name: fields.queue_name.clone(),
        }
    }

    fn into_fields(self) -> WorkflowSchedulePatch {
        WorkflowSchedulePatch {
            schedule: self.schedule,
            input: self.input,
            queue_name: self.queue_name,
            catchup: self.catchup,
            max_active_runs: self.max_active_runs,
            jitter: self.jitter_secs.map(std::time::Duration::from_secs),
            overlap_policy: self.overlap_policy.as_deref().map(OverlapPolicy::from_db),
            buffer_all_max: self.buffer_all_max,
            calendar: self.calendar,
            skip_policy: self.skip_policy,
            consecutive_failure_limit: self.consecutive_failure_limit,
            end_at: self.end_at,
            max_runs: self.max_runs,
            catchup_policy: self.catchup_policy,
            retry_policy: self.retry_policy,
        }
    }

    /// `fields` as a read of its stored form gives it back. The jitter
    /// loses its fraction of a second, as on Postgres.
    fn stored_form(fields: &WorkflowSchedulePatch) -> WorkflowSchedulePatch {
        Self::from_fields(fields).into_fields()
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
    let fields = override_fields(conn, &fields, "harvest_schedule_overrides.fields_json")?;
    Ok(Some(ScheduleOverride {
        workflow_name: workflow_name.to_string(),
        fields,
        reason,
        updated_by,
        created_at: to_time(created_at),
        updated_at: to_time(updated_at),
    }))
}

/// The stored override fields of a schedule, read for a write.
enum Readable {
    /// The fields, with the decoded input.
    Fields(WorkflowSchedulePatch),
    /// The fields without the input. The codecs of the connection cannot
    /// decode the stored input.
    UnreadableInput {
        /// Every field but the input.
        fields: WorkflowSchedulePatch,
    },
}

/// The override fields of `workflow_name`, if a row is stored. An input
/// that does not decode gives [`Readable::UnreadableInput`], not an error.
fn load_override_fields(conn: &Connection, workflow_name: &str) -> SqliteResult<Option<Readable>> {
    let json: Option<String> = conn
        .prepare_cached(
            "SELECT fields_json FROM harvest_schedule_overrides WHERE workflow_name = ?1",
        )?
        .query_row([workflow_name], |row| row.get(0))
        .optional()?;
    let Some(json) = json else {
        return Ok(None);
    };
    let mut fields = serde_json::from_str::<OverrideFieldsJson>(&json)
        .map(OverrideFieldsJson::into_fields)
        .map_err(|_| SqliteError::corrupt("harvest_schedule_overrides.fields_json"))?;
    let Some(input) = fields.input.take() else {
        return Ok(Some(Readable::Fields(fields)));
    };
    Ok(Some(match crate::codec::try_decode_value(conn, &input)? {
        Ok(plain) => {
            fields.input = Some(plain);
            Readable::Fields(fields)
        }
        Err(_) => Readable::UnreadableInput { fields },
    }))
}

/// The refusal of a write that keeps an override input that does not
/// decode. The text is the Postgres text. It never holds the payload.
fn unreadable_override_input(workflow_name: &str) -> SqliteError {
    SqliteError::InvalidSchedule(format!(
        "schedule override for workflow schedule '{workflow_name}' holds a workflow_input that \
         the registered payload codecs cannot decode; clear it through PATCH /schedules/{{id}}"
    ))
}

/// The override fields that the column `column` stores as `json`. The input
/// is decoded by the codec function of `conn`, as the Postgres override
/// read decodes `workflow_input`.
///
/// # Errors
///
/// Returns [`SqliteError::Corrupt`] for fields that do not parse, and the
/// codec error for an input that does not decode.
pub fn override_fields(
    conn: &Connection,
    json: &str,
    column: &str,
) -> SqliteResult<WorkflowSchedulePatch> {
    let mut fields = serde_json::from_str::<OverrideFieldsJson>(json)
        .map(OverrideFieldsJson::into_fields)
        .map_err(|_| SqliteError::corrupt(column))?;
    if let Some(input) = &fields.input {
        fields.input = Some(crate::codec::decode_value(conn, input)?);
    }
    Ok(fields)
}

/// The stored text of the override `fields`. The input takes the column
/// form, as the Postgres `workflow_input` does.
fn sealed_override(conn: &Connection, fields: &WorkflowSchedulePatch) -> SqliteResult<String> {
    let mut stored = OverrideFieldsJson::from_fields(fields);
    if let Some(input) = &stored.input {
        stored.input = Some(crate::codec::encode_value(conn, input)?);
    }
    Ok(serde_json::to_string(&stored)?)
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
    let tx = conn.unchecked_transaction()?;
    let effective = set_override_in(&tx, workflow_name, patch, (actor, reason), now)?;
    tx.commit()?;
    Ok(effective)
}

/// [`set_override`] inside the open transaction of `conn`. The caller
/// commits, so the override can share its transaction with other writes.
pub fn set_override_in(
    conn: &Connection,
    workflow_name: &str,
    patch: &WorkflowSchedulePatch,
    (actor, reason): (&str, Option<&str>),
    now: i64,
) -> SqliteResult<WorkflowSchedule> {
    refuse_unsupported_override(patch)?;
    let edit = |stored: WorkflowSchedulePatch| merge_workflow_fields(patch, &stored);
    replace_override_in(conn, workflow_name, edit, (actor, reason), now)
}

/// Replace the stored override of `workflow_name` with `edit` of it at
/// `now`, and return the effective schedule.
///
/// `edit` takes the stored fields and returns the new ones. So it can clear
/// one field, which a merge cannot. A DAG override clears a field this way.
/// The checks and the write are those of [`set_override`]. A result with no
/// field deletes the override.
pub fn replace_override(
    conn: &Connection,
    workflow_name: &str,
    edit: impl FnOnce(WorkflowSchedulePatch) -> WorkflowSchedulePatch,
    (actor, reason): (&str, Option<&str>),
    now: i64,
) -> SqliteResult<WorkflowSchedule> {
    let tx = conn.unchecked_transaction()?;
    let effective = replace_override_in(&tx, workflow_name, edit, (actor, reason), now)?;
    tx.commit()?;
    Ok(effective)
}

/// [`replace_override`] inside the open transaction `tx`. The caller
/// commits.
fn replace_override_in(
    tx: &Connection,
    workflow_name: &str,
    edit: impl FnOnce(WorkflowSchedulePatch) -> WorkflowSchedulePatch,
    (actor, reason): (&str, Option<&str>),
    now: i64,
) -> SqliteResult<WorkflowSchedule> {
    let code = load_code(tx, workflow_name)?;
    let (stored, unreadable) = match load_override_fields(tx, workflow_name)? {
        Some(Readable::Fields(fields)) => (fields, false),
        Some(Readable::UnreadableInput { fields }) => (fields, true),
        None => (WorkflowSchedulePatch::default(), false),
    };
    let merged = edit(stored);
    // A patch that sets a new input does not need the old one. Any other
    // patch keeps the stored input, so it fails as on Postgres.
    if unreadable && merged.input.is_none() {
        return Err(unreadable_override_input(workflow_name));
    }
    refuse_unsupported_override(&merged)?;
    // Postgres checks the merged value, then stores and applies its stored
    // form. Only the jitter differs between the two.
    effective_under(&code, &merged)?;
    let merged = OverrideFieldsJson::stored_form(&merged);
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
            sealed_override(tx, &merged)?,
            reason,
            actor,
            now,
        ])?;
    }
    write_row(tx, &effective, &code, now)?;
    // `write_row` keeps the stored pause. Return that pause, not the code one.
    let mut effective = effective;
    effective.paused = tx
        .prepare_cached("SELECT paused FROM harvest_schedules WHERE workflow_name = ?1")?
        .query_row([workflow_name], |row| row.get(0))?;
    Ok(effective)
}

/// Delete the override of `workflow_name` at `now` (issue #2390), so the
/// schedule takes its code value again. Returns whether an override existed.
///
/// The clear needs no key. When the codecs of `conn` cannot decode the
/// stored code input, the row keeps its value until the next upsert.
pub fn clear_override(conn: &Connection, workflow_name: &str, now: i64) -> SqliteResult<bool> {
    let tx = conn.unchecked_transaction()?;
    let mut code = load_stored_code(&tx, workflow_name)?;
    let removed = tx
        .prepare_cached("DELETE FROM harvest_schedule_overrides WHERE workflow_name = ?1")?
        .execute([workflow_name])?;
    // A clear never needs a key, as on Postgres. A code input that does not
    // decode leaves the row to the next registration, which converges it.
    if let Ok(plain) = crate::codec::try_decode_value(&tx, &code.input)? {
        code.input = plain;
        write_row(&tx, &code, &code, now)?;
    } else {
        tracing::warn!(
            schedule = %workflow_name,
            "the schedule code input does not decode; the next registration converges the row"
        );
    }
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
        Some(Some(json)) => {
            let code = serde_json::from_str(&json)
                .map_err(|_| SqliteError::corrupt("harvest_schedules.code_json"))?;
            Ok(StoredCode::Code(Box::new(opened(conn, code)?)))
        }
    }
}

/// The code value of a stored schedule.
fn load_code(conn: &Connection, workflow_name: &str) -> SqliteResult<WorkflowSchedule> {
    opened(conn, load_stored_code(conn, workflow_name)?)
}

/// The stored code value of a schedule, with its input in the column form.
fn load_stored_code(conn: &Connection, workflow_name: &str) -> SqliteResult<WorkflowSchedule> {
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
    let effective = validate_effective_workflow(code, fields).map_err(|error| match error {
        autumn_harvest::HarvestError::Config(message) => SqliteError::InvalidSchedule(message),
        other => SqliteError::InvalidSchedule(other.to_string()),
    })?;
    check_supported(&effective)?;
    Ok(effective)
}

/// Refuse each override field that this backend cannot honor, by name
/// (issue #2390).
///
/// The backend honors each field that Postgres honors, so the table is
/// empty. A field that the backend cannot honor goes in the table. It is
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
pub const OVERRIDE_REFUSALS: &[Refusal<WorkflowSchedulePatch>] = &[];

/// Remove the schedule of `workflow_name`. Its runs keep running.
pub fn delete(conn: &Connection, workflow_name: &str) -> SqliteResult<()> {
    let tx = conn.unchecked_transaction()?;
    let removed = delete_in(&tx, workflow_name)?;
    tx.commit()?;
    if !removed {
        return Err(SqliteError::ScheduleNotFound(workflow_name.to_string()));
    }
    Ok(())
}

/// [`delete`] inside the open transaction `tx`. Returns whether a schedule
/// row existed. The caller commits, so the delete can share its
/// transaction with other writes.
pub fn delete_in(tx: &Connection, workflow_name: &str) -> SqliteResult<bool> {
    let removed = tx
        .prepare_cached("DELETE FROM harvest_schedules WHERE workflow_name = ?1")?
        .execute([workflow_name])?;
    // An override outlives no schedule, so a new schedule of the name starts
    // from its code value (issue #2390).
    tx.prepare_cached("DELETE FROM harvest_schedule_overrides WHERE workflow_name = ?1")?
        .execute([workflow_name])?;
    // A new schedule of the name has the same id. On Postgres a new
    // schedule has a new id, so it shows no backfill.
    tx.prepare_cached("DELETE FROM harvest_backfill_log WHERE schedule_name = ?1")?
        .execute([workflow_name])?;
    Ok(removed > 0)
}

/// Pause or resume the schedule of `workflow_name`.
///
/// A resume counts the next slot from `now`, so the slots missed while
/// paused do not fire. A resume of a running schedule keeps its slot. A
/// pause stores `reason`, and a resume clears it (issue #2471). A resume
/// also clears an auto pause and the failure count, as on Postgres.
pub fn set_paused(
    conn: &Connection,
    workflow_name: &str,
    paused: bool,
    reason: Option<&str>,
    now: i64,
) -> SqliteResult<()> {
    let tx = conn.unchecked_transaction()?;
    set_paused_in(&tx, workflow_name, paused, reason, now)?;
    tx.commit()?;
    Ok(())
}

/// [`set_paused`] inside the open transaction `tx`. The caller commits.
pub fn set_paused_in(
    tx: &Connection,
    workflow_name: &str,
    paused: bool,
    reason: Option<&str>,
    now: i64,
) -> SqliteResult<()> {
    let Some((spec, was_paused, effective)) = tx
        .prepare_cached(
            "SELECT schedule_json, paused, effective_json FROM harvest_schedules \
             WHERE workflow_name = ?1",
        )?
        .query_row([workflow_name], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, bool>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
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
    } else {
        tx.prepare_cached(
            "UPDATE harvest_schedules SET auto_paused_at = NULL, consecutive_failure_count = 0 \
             WHERE workflow_name = ?1",
        )?
        .execute([workflow_name])?;
        if was_paused {
            let spec = parse_spec(&spec)?;
            let cfg = effective_of(workflow_name, effective.as_deref(), &spec)?;
            let next = first_slot(&spec, now);
            tx.prepare_cached(
                "UPDATE harvest_schedules SET paused = 0, next_run_at = ?2, due_at = ?3, \
                   pause_reason = NULL \
                 WHERE workflow_name = ?1",
            )?
            .execute(params![
                workflow_name,
                next,
                next.map(|slot| due_at(workflow_name, &cfg, slot))
            ])?;
        }
    }
    Ok(())
}

/// The stored text of `schedule` with the column form `input` as its input.
fn sealed_schedule(schedule: &WorkflowSchedule, input: Value) -> SqliteResult<String> {
    let mut stored = serde_json::to_value(schedule)?;
    if let Some(map) = stored.as_object_mut() {
        map.insert("input".to_owned(), input);
    }
    Ok(stored.to_string())
}

/// `schedule` with its stored input decoded by the codec function of
/// `conn`. A fire, a merge and a code read need the plain input.
fn opened(conn: &Connection, mut schedule: WorkflowSchedule) -> SqliteResult<WorkflowSchedule> {
    schedule.input = crate::codec::decode_value(conn, &schedule.input)?;
    Ok(schedule)
}

/// The effective schedule of a row. Its input keeps the stored column form,
/// so a read that needs no input needs no key. A row from before the
/// schedule fields has no stored value. It ran with every field at its default and no
/// jitter, so that is its value until its next upsert.
fn effective_of(
    workflow_name: &str,
    effective: Option<&str>,
    spec: &Schedule,
) -> SqliteResult<WorkflowSchedule> {
    effective.map_or_else(
        || {
            Ok(WorkflowSchedule::new(workflow_name, spec.clone())
                .with_jitter(std::time::Duration::ZERO))
        },
        |json| {
            serde_json::from_str(json)
                .map_err(|_| SqliteError::corrupt("harvest_schedules.effective_json"))
        },
    )
}

/// The buffered fire times of a row.
fn buffered_of(json: &str) -> SqliteResult<Vec<Timestamp>> {
    let value: Value = serde_json::from_str(json)
        .map_err(|_| SqliteError::corrupt("harvest_schedules.buffered_runs_json"))?;
    Ok(schedule_plan::overlap::parse_buffered_runs(&value))
}

/// A count column as `u32`. A negative or huge value is damage.
fn count_of(value: i64, column: &'static str) -> SqliteResult<u32> {
    u32::try_from(value).map_err(|_| SqliteError::corrupt(column))
}

/// Every stored schedule, by workflow name.
pub fn list(conn: &Connection) -> SqliteResult<Vec<ScheduleSummary>> {
    let mut stmt = conn.prepare_cached(
        "SELECT workflow_name, schedule_json, paused, next_run_at, last_run_at, \
           max_active_runs, input_json, overlap_policy, pause_reason, effective_json, \
           buffered_runs_json, runs_started, exhausted_at, exhausted_reason, \
           consecutive_failure_count, auto_paused_at, last_catchup_dropped, last_catchup_at \
         FROM harvest_schedules ORDER BY workflow_name",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            (
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, bool>(2)?,
                row.get::<_, Option<i64>>(3)?,
                row.get::<_, Option<i64>>(4)?,
                row.get::<_, i64>(5)?,
            ),
            (
                row.get::<_, String>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, Option<String>>(8)?,
                row.get::<_, Option<String>>(9)?,
                row.get::<_, String>(10)?,
                row.get::<_, i64>(11)?,
            ),
            (
                row.get::<_, Option<i64>>(12)?,
                row.get::<_, Option<String>>(13)?,
                row.get::<_, i64>(14)?,
                row.get::<_, Option<i64>>(15)?,
                row.get::<_, i64>(16)?,
                row.get::<_, Option<i64>>(17)?,
            ),
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (
            (workflow_name, spec, paused, next, last, max_active_runs),
            (input, overlap, reason, effective, buffered, runs_started),
            (exhausted_at, exhausted_reason, failures, auto_paused_at, dropped, catchup_at),
        ) = row?;
        let schedule = parse_spec(&spec)?;
        let cfg = effective_of(&workflow_name, effective.as_deref(), &schedule)?;
        out.push(ScheduleSummary {
            schedule,
            max_active_runs: u32::try_from(max_active_runs)
                .map_err(|_| SqliteError::corrupt("harvest_schedules.max_active_runs"))?,
            input: serde_json::from_str(&input)
                .map_err(|_| SqliteError::corrupt("harvest_schedules.input_json"))?,
            overlap_policy: OverlapPolicy::from_db(&overlap),
            paused,
            pause_reason: reason.filter(|_| paused),
            next_run_at: next.map(to_time),
            last_run_at: last.map(to_time),
            dag_name: cfg.dag_name.clone(),
            // The flag mirrors the policy, as the Postgres `catchup` column does.
            catchup: cfg
                .catchup_policy
                .map_or(cfg.catchup, CatchupPolicy::is_catchup_enabled),
            catchup_policy: catchup_of(&cfg),
            jitter: cfg.jitter,
            buffer_all_max: cfg.buffer_all_max,
            buffered_runs: buffered_of(&buffered)?,
            calendar: cfg.calendar.clone(),
            skip_policy: cfg.skip_policy,
            end_at: cfg.end_at,
            max_runs: cfg.max_runs,
            runs_started: count_of(runs_started, "harvest_schedules.runs_started")?,
            exhausted_at: exhausted_at.map(to_time),
            exhausted_reason,
            consecutive_failure_limit: cfg.consecutive_failure_limit,
            consecutive_failure_count: count_of(
                failures,
                "harvest_schedules.consecutive_failure_count",
            )?,
            auto_paused_at: auto_paused_at.map(to_time),
            retry_policy: cfg.retry_policy.clone(),
            last_catchup_dropped: u64::try_from(dropped)
                .map_err(|_| SqliteError::corrupt("harvest_schedules.last_catchup_dropped"))?,
            last_catchup_at: catchup_at.map(to_time),
            workflow_name,
            config: cfg,
        });
    }
    Ok(out)
}

/// A filter of the schedule decision log, as the Postgres decision routes
/// take it. An unset field keeps every row.
///
/// It is `non_exhaustive`: build it with [`DecisionFilter::new`] and the
/// setters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct DecisionFilter {
    /// Keep the decisions of this schedule, or of this DAG.
    pub schedule_name: Option<String>,
    /// Keep the decisions at or after this time.
    pub since: Option<Timestamp>,
    /// Keep the decisions with this outcome: `fired` or `skipped`.
    pub decision: Option<String>,
    /// Keep the decisions with this reason code.
    pub reason: Option<String>,
    /// The most rows to return. `None` returns every row.
    pub limit: Option<u32>,
}

impl DecisionFilter {
    /// A filter that keeps every decision.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Keep the decisions of `name`.
    #[must_use]
    pub fn schedule_name(mut self, name: impl Into<String>) -> Self {
        self.schedule_name = Some(name.into());
        self
    }

    /// Keep the decisions at or after `since`.
    #[must_use]
    pub const fn since(mut self, since: Timestamp) -> Self {
        self.since = Some(since);
        self
    }

    /// Keep the decisions with the outcome `decision`.
    #[must_use]
    pub fn decision(mut self, decision: impl Into<String>) -> Self {
        self.decision = Some(decision.into());
        self
    }

    /// Keep the decisions with the reason code `reason`.
    #[must_use]
    pub fn reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }

    /// Return at most `limit` rows.
    #[must_use]
    pub const fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }
}

/// The decisions that `filter` keeps, newest first.
///
/// The order is that of the Postgres routes: the time of the decision,
/// then the row id.
pub fn decisions(
    conn: &Connection,
    filter: &DecisionFilter,
) -> SqliteResult<Vec<ScheduleDecision>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, schedule_name, target_kind, decision, reason_code, detail_json, \
           occurred_at, next_fire_at \
         FROM harvest_schedule_decisions \
         WHERE (?1 IS NULL OR schedule_name = ?1) AND (?2 IS NULL OR occurred_at >= ?2) \
           AND (?3 IS NULL OR decision = ?3) AND (?4 IS NULL OR reason_code = ?4) \
         ORDER BY occurred_at DESC, id DESC LIMIT ?5",
    )?;
    let limit = filter.limit.map_or(-1, i64::from);
    let rows = stmt.query_map(
        params![
            filter.schedule_name,
            filter.since.map(Timestamp::as_millisecond),
            filter.decision,
            filter.reason,
            limit
        ],
        |row| {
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
        },
    )?;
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

/// One decision of the tick, as the Postgres decision log records it.
pub struct Decision<'a> {
    /// The schedule, or the DAG for a `dag` target.
    pub schedule_name: &'a str,
    /// `workflow` or `dag`.
    pub target_kind: &'static str,
    /// `fired` or `skipped`.
    pub outcome: &'static str,
    /// The reason code.
    pub reason_code: &'static str,
    /// The context of the decision.
    pub detail: Option<Value>,
    /// When the tick decided, in epoch milliseconds.
    pub occurred_at: i64,
    /// The next fire time, in epoch milliseconds.
    pub next_fire_at: i64,
}

/// Record `decision` inside the fire transaction.
///
/// The log never fails the tick, as on Postgres. A failed write only logs a
/// warning. A failed statement does not end the `SQLite` transaction, so
/// the fire still commits.
pub fn record_decision(conn: &Connection, decision: &Decision<'_>) {
    let written = conn
        .prepare_cached(
            "INSERT INTO harvest_schedule_decisions (schedule_name, target_kind, decision, \
               reason_code, detail_json, occurred_at, next_fire_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .and_then(|mut stmt| {
            stmt.execute(params![
                decision.schedule_name,
                decision.target_kind,
                decision.outcome,
                decision.reason_code,
                decision.detail.as_ref().map(Value::to_string),
                decision.occurred_at,
                decision.next_fire_at,
            ])
        });
    if let Err(error) = written {
        tracing::warn!(
            schedule = %decision.schedule_name,
            reason = %decision.reason_code,
            %error,
            "a schedule decision was not recorded"
        );
    }
}

/// The names of the schedules due at `now`, oldest slot first.
///
/// A paused, auto-paused or exhausted row is never due, as on Postgres.
pub fn due_names(conn: &Connection, now: i64) -> SqliteResult<Vec<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT workflow_name FROM harvest_schedules \
         WHERE paused = 0 AND auto_paused_at IS NULL AND exhausted_at IS NULL \
           AND next_run_at <= ?1 \
         ORDER BY next_run_at, workflow_name",
    )?;
    let names = stmt
        .query_map([now], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    Ok(names)
}

/// The names of the schedules with a buffered fire time that can drain.
pub fn buffered_names(conn: &Connection) -> SqliteResult<Vec<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT workflow_name FROM harvest_schedules \
         WHERE paused = 0 AND auto_paused_at IS NULL AND exhausted_at IS NULL \
           AND buffered_runs_json <> '[]' \
         ORDER BY workflow_name",
    )?;
    let names = stmt
        .query_map([], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    Ok(names)
}

/// The columns of a [`Due`] row.
const DUE_COLUMNS: &str = "schedule_json, effective_json, next_run_at, runs_started, \
    consecutive_failure_count, buffered_runs_json";

/// Read the [`Due`] row of `workflow_name` with the filter `filter`.
fn load_row(
    conn: &Connection,
    sql: &str,
    workflow_name: &str,
    now: i64,
) -> SqliteResult<Option<Due>> {
    let row = conn
        .prepare_cached(sql)?
        .query_row(params![workflow_name, now], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, String>(5)?,
            ))
        })
        .optional()?;
    let Some((spec, effective, next, runs_started, failures, buffered)) = row else {
        return Ok(None);
    };
    let spec = parse_spec(&spec)?;
    Ok(Some(Due {
        workflow_name: workflow_name.to_string(),
        cfg: opened(
            conn,
            effective_of(workflow_name, effective.as_deref(), &spec)?,
        )?,
        slot: next.unwrap_or_default(),
        next_run_at: next,
        runs_started: count_of(runs_started, "harvest_schedules.runs_started")?,
        failure_count: count_of(failures, "harvest_schedules.consecutive_failure_count")?,
        buffered: buffered_of(&buffered)?,
    }))
}

/// The stored input cell of the schedule `workflow_name`, as the file holds
/// it. A codec envelope stays an envelope. `None` for an unknown schedule.
///
/// # Errors
///
/// Returns a corrupt-row error for a cell that is not JSON.
pub fn stored_input(conn: &Connection, workflow_name: &str) -> SqliteResult<Option<Value>> {
    let text: Option<String> = conn
        .prepare_cached("SELECT input_json FROM harvest_schedules WHERE workflow_name = ?1")?
        .query_row([workflow_name], |row| row.get(0))
        .optional()?;
    text.map(|text| {
        serde_json::from_str(&text)
            .map_err(|_| SqliteError::corrupt("harvest_schedules.input_json"))
    })
    .transpose()
}

/// The schedule `workflow_name`, if it is still due at `now`. The caller
/// reads it inside the fire transaction, so the slot cannot fire twice.
pub fn load_due(conn: &Connection, workflow_name: &str, now: i64) -> SqliteResult<Option<Due>> {
    let sql = format!(
        "SELECT {DUE_COLUMNS} FROM harvest_schedules \
         WHERE workflow_name = ?1 AND paused = 0 AND auto_paused_at IS NULL \
           AND exhausted_at IS NULL AND next_run_at <= ?2"
    );
    load_row(conn, &sql, workflow_name, now)
}

/// The schedule `workflow_name`, if a buffered fire time of it can drain.
pub fn load_buffered(conn: &Connection, workflow_name: &str) -> SqliteResult<Option<Due>> {
    let sql = format!(
        "SELECT {DUE_COLUMNS} FROM harvest_schedules \
         WHERE workflow_name = ?1 AND paused = 0 AND auto_paused_at IS NULL \
           AND exhausted_at IS NULL AND buffered_runs_json <> '[]' AND ?2 = ?2"
    );
    load_row(conn, &sql, workflow_name, 0)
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
/// A `RUNNING` run past its deadline or its chain deadline, or with a
/// pending cancel, does not count. Its next drive ends it, and Postgres has
/// already ended it. A paused run never times out, and a pause refuses a
/// pending cancel, so a paused run always counts.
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
        AND (state = 'PAUSED' OR ((deadline_at IS NULL OR deadline_at > ?2) \
          AND (chain_deadline_at IS NULL OR chain_deadline_at > ?2)))) \
    + (SELECT COUNT(*) FROM harvest_start_throttle \
      WHERE workflow_name = ?1 AND (expires_at IS NULL OR expires_at > ?2))";

/// Move the schedule `workflow_name` to the slot `next`, with the jittered
/// fire time of that slot.
pub fn set_next(
    conn: &Connection,
    workflow_name: &str,
    cfg: &WorkflowSchedule,
    next: Option<i64>,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_schedules SET next_run_at = ?2, due_at = ?3 WHERE workflow_name = ?1",
    )?
    .execute(params![
        workflow_name,
        next,
        next.map(|slot| due_at(workflow_name, cfg, slot))
    ])?;
    Ok(())
}

/// Store `until` as the fire time of a slot that waits for its jitter.
pub fn set_due_at(conn: &Connection, workflow_name: &str, until: i64) -> SqliteResult<()> {
    conn.prepare_cached("UPDATE harvest_schedules SET due_at = ?2 WHERE workflow_name = ?1")?
        .execute(params![workflow_name, until])?;
    Ok(())
}

/// Pause the schedule at its failure limit.
pub fn set_auto_paused(conn: &Connection, workflow_name: &str, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_schedules SET auto_paused_at = ?2 \
         WHERE workflow_name = ?1 AND auto_paused_at IS NULL",
    )?
    .execute(params![workflow_name, now])?;
    Ok(())
}

/// End the schedule `workflow_name` at a bound.
pub fn exhaust(conn: &Connection, workflow_name: &str, reason: &str, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_schedules SET exhausted_at = ?2, exhausted_reason = ?3, \
           next_run_at = NULL, due_at = NULL \
         WHERE workflow_name = ?1 AND exhausted_at IS NULL",
    )?
    .execute(params![workflow_name, now, reason])?;
    Ok(())
}

/// Store the buffer of a schedule and move it to the slot `next`.
pub fn set_buffer(
    conn: &Connection,
    due: &Due,
    buffered: &[Timestamp],
    next: Option<i64>,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_schedules SET buffered_runs_json = ?2, next_run_at = ?3, due_at = ?4 \
         WHERE workflow_name = ?1",
    )?
    .execute(params![
        due.workflow_name,
        schedule_plan::overlap::buffered_runs_to_json(buffered).to_string(),
        next,
        next.map(|slot| due_at(&due.workflow_name, &due.cfg, slot)),
    ])?;
    Ok(())
}

/// The row values that a fire writes.
pub struct Fired<'a> {
    /// The next slot, in epoch milliseconds.
    pub next: Option<i64>,
    /// The jittered fire time of a slot that waits for its jitter.
    pub wait_until: Option<i64>,
    /// The runs that the schedule has started.
    pub runs_started: u32,
    /// The bound that ends the schedule now.
    pub exhausted: Option<&'a str>,
    /// The slot of the last dispatched run, after the calendar.
    pub last_run_at: Option<i64>,
}

/// Write the finish of a fire.
pub fn finish_fire(conn: &Connection, due: &Due, fired: &Fired<'_>, now: i64) -> SqliteResult<()> {
    let due_at = fired.wait_until.or_else(|| {
        fired
            .next
            .map(|slot| due_at(&due.workflow_name, &due.cfg, slot))
    });
    conn.prepare_cached(
        "UPDATE harvest_schedules SET next_run_at = ?2, due_at = ?3, runs_started = ?4, \
           exhausted_at = CASE WHEN ?5 IS NULL THEN NULL ELSE ?6 END, exhausted_reason = ?5, \
           last_run_at = COALESCE(?7, last_run_at) \
         WHERE workflow_name = ?1",
    )?
    .execute(params![
        due.workflow_name,
        fired.next,
        due_at,
        i64::from(fired.runs_started),
        fired.exhausted,
        now,
        fired.last_run_at,
    ])?;
    Ok(())
}

/// Write the finish of a buffered drain.
pub fn finish_drain(
    conn: &Connection,
    due: &Due,
    buffered: &[Timestamp],
    runs_started: u32,
    exhausted: Option<&str>,
    now: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_schedules SET buffered_runs_json = ?2, runs_started = ?3 \
         WHERE workflow_name = ?1",
    )?
    .execute(params![
        due.workflow_name,
        schedule_plan::overlap::buffered_runs_to_json(buffered).to_string(),
        i64::from(runs_started),
    ])?;
    if let Some(reason) = exhausted {
        exhaust(conn, &due.workflow_name, reason, now)?;
    }
    Ok(())
}

/// Record the slots that a catch-up plan dropped, as on Postgres.
pub fn record_catchup_drops(
    conn: &Connection,
    due: &Due,
    dropped: u64,
    now: i64,
) -> SqliteResult<()> {
    if dropped == 0 {
        return Ok(());
    }
    record_decision(
        conn,
        &Decision {
            schedule_name: &due.workflow_name,
            target_kind: "workflow",
            outcome: "skipped",
            reason_code: "catchup_window_exceeded",
            detail: Some(serde_json::json!({
                "catchup_policy": catchup_of(&due.cfg).as_str(),
                "catchup_window_secs": match catchup_of(&due.cfg) {
                    CatchupPolicy::Window(window) => Some(window.as_secs()),
                    _ => None,
                },
                "dropped": dropped,
            })),
            occurred_at: now,
            next_fire_at: now,
        },
    );
    conn.prepare_cached(
        "UPDATE harvest_schedules SET last_catchup_dropped = ?2, last_catchup_at = ?3 \
         WHERE workflow_name = ?1",
    )?
    .execute(params![
        due.workflow_name,
        i64::try_from(dropped).unwrap_or(i64::MAX),
        now
    ])?;
    Ok(())
}

/// The exclusions of the calendar `name`. An unknown calendar excludes
/// nothing, as on Postgres.
pub fn calendar(conn: &Connection, name: &str) -> SqliteResult<crate::schedule_tick::Calendar> {
    Ok(crate::schedule_tick::Calendar {
        name: name.to_string(),
        excluded: crate::calendar::load_exclusions_for_calendar(conn, name)?,
        weekends: autumn_harvest::calendar::calendar_excludes_weekends(name),
    })
}

/// The runs that an overlap cleanup of `workflow_name` targets: the oldest
/// active runs that its fires started, at most `limit`.
///
/// A manual trigger run is never a target, as on Postgres. Its business id
/// starts with `manual-`. A run with a pending cancel is ending already.
pub fn cleanup_targets(
    conn: &Connection,
    workflow_name: &str,
    limit: u32,
) -> SqliteResult<Vec<(autumn_harvest::ExecutionId, String)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id, state FROM harvest_executions \
         WHERE schedule_name = ?1 AND state IN ('RUNNING', 'PAUSED') \
           AND cancel_reason IS NULL AND workflow_id NOT LIKE 'manual-%' \
         ORDER BY started_at, exec_id LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![workflow_name, i64::from(limit)], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (exec, state) = row?;
        let exec = exec
            .parse()
            .map_err(|_| SqliteError::corrupt("harvest_executions.exec_id"))?;
        out.push((exec, state));
    }
    Ok(out)
}

/// Count the close of `exec` against the failure limit of its schedule.
///
/// Only a run that a fire started counts, as on Postgres. A manual trigger
/// run and a backfill run do not. A failed or timed-out run adds one
/// failure, and pauses the schedule at its limit. A completed run clears the count and the auto
/// pause. A failure that schedules a workflow retry never closes the run,
/// so it never counts.
pub fn on_run_closed(
    conn: &Connection,
    exec: autumn_harvest::ExecutionId,
    now: i64,
) -> SqliteResult<()> {
    let row: Option<(Option<String>, String, String, Option<String>)> = conn
        .prepare_cached(
            "SELECT schedule_name, workflow_id, state, schedule_origin FROM harvest_executions \
             WHERE exec_id = ?1",
        )?
        .query_row([exec.to_string()], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .optional()?;
    let Some((Some(schedule), workflow_id, state, origin)) = row else {
        return Ok(());
    };
    // A run with no origin predates the column. Its business id still tells
    // a manual trigger apart.
    if workflow_id.starts_with("manual-") || origin.is_some_and(|origin| origin != ORIGIN_SCHEDULED)
    {
        return Ok(());
    }
    match state.as_str() {
        "COMPLETED" => {
            conn.prepare_cached(
                "UPDATE harvest_schedules SET consecutive_failure_count = 0, \
                   auto_paused_at = NULL \
                 WHERE workflow_name = ?1 \
                   AND (consecutive_failure_count > 0 OR auto_paused_at IS NOT NULL)",
            )?
            .execute([&schedule])?;
        }
        "FAILED" | "TIMED_OUT" => {
            let row: Option<(Option<String>, String, i64)> = conn
                .prepare_cached(
                    "SELECT effective_json, schedule_json, consecutive_failure_count \
                     FROM harvest_schedules \
                     WHERE workflow_name = ?1 AND auto_paused_at IS NULL",
                )?
                .query_row([&schedule], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .optional()?;
            let Some((effective, spec, count)) = row else {
                return Ok(());
            };
            let cfg = effective_of(&schedule, effective.as_deref(), &parse_spec(&spec)?)?;
            let Some(limit) = cfg.consecutive_failure_limit.filter(|&n| n > 0) else {
                return Ok(());
            };
            let count = count.saturating_add(1);
            let paused = (count >= i64::from(limit)).then_some(now);
            conn.prepare_cached(
                "UPDATE harvest_schedules SET consecutive_failure_count = ?2, \
                   auto_paused_at = ?3 \
                 WHERE workflow_name = ?1",
            )?
            .execute(params![schedule, count, paused])?;
        }
        _ => {}
    }
    Ok(())
}

/// What a trigger of a schedule did (issue #2471).
///
/// It is `non_exhaustive`, so a later outcome is not a breaking change.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
    /// The schedule reached its `end_at` or its `max_runs`. No run started,
    /// as on Postgres.
    Exhausted,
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
    /// The retry policy of the schedule. It wins over the type policy.
    pub retry_policy: Option<RetryPolicy>,
    /// The end of the schedule window, if any.
    pub end_at: Option<Timestamp>,
    /// The run budget of the schedule, if any.
    pub max_runs: Option<u32>,
    /// The runs that the schedule has started, manual runs included.
    pub runs_started: u32,
    /// `true` once a tick has marked the schedule exhausted.
    pub exhausted: bool,
    /// The queue of each run of the schedule.
    pub queue_name: String,
}

impl Manual {
    /// `true` when the schedule can start no run at `now`, in epoch
    /// milliseconds.
    ///
    /// The check reads the live bounds as well as the mark. A tick can be
    /// late, so the mark can be absent while a bound is already met. This
    /// is the Postgres rule.
    pub fn is_exhausted(&self, now: i64) -> bool {
        let past_end = self.end_at.is_some_and(|end| now >= end.as_millisecond());
        let budget_spent = self
            .max_runs
            .is_some_and(|max| max > 0 && self.runs_started >= max);
        self.exhausted || past_end || budget_spent
    }
}

/// The schedule `workflow_name` for a trigger, whatever its slot.
pub fn load_manual(conn: &Connection, workflow_name: &str) -> SqliteResult<Option<Manual>> {
    let row = conn
        .prepare_cached(
            "SELECT harvest_decode_column(input_json), overlap_policy, max_active_runs, \
               paused, schedule_json, effective_json, runs_started, exhausted_at \
             FROM harvest_schedules WHERE workflow_name = ?1",
        )?
        .query_row([workflow_name], |row| {
            Ok((
                (
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, bool>(3)?,
                ),
                (
                    row.get::<_, String>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, Option<i64>>(7)?,
                ),
            ))
        })
        .optional()?;
    let Some(((input, overlap, max_active_runs, paused), (spec, effective, runs, exhausted))) = row
    else {
        return Ok(None);
    };
    let cfg = effective_of(workflow_name, effective.as_deref(), &parse_spec(&spec)?)?;
    Ok(Some(Manual {
        input: serde_json::from_str(&input)
            .map_err(|_| SqliteError::corrupt("harvest_schedules.input_json"))?,
        overlap_policy: OverlapPolicy::from_db(&overlap),
        max_active_runs,
        paused,
        retry_policy: cfg.retry_policy,
        end_at: cfg.end_at,
        max_runs: cfg.max_runs,
        runs_started: count_of(runs, "harvest_schedules.runs_started")?,
        exhausted: exhausted.is_some(),
        queue_name: cfg.queue_name,
    }))
}

/// The task queue of the schedule `workflow_name`, or `None` when the file
/// holds no such row.
///
/// The read takes the effective value of the row and no payload column. So
/// a read only connection with no codec can run it. A completion trigger
/// reads it in its own file and in the file of the default slot.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt row error for a value that
/// does not parse.
pub fn stored_queue(conn: &Connection, workflow_name: &str) -> SqliteResult<Option<String>> {
    let row = conn
        .prepare_cached(
            "SELECT schedule_json, effective_json FROM harvest_schedules \
             WHERE workflow_name = ?1",
        )?
        .query_row([workflow_name], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })
        .optional()?;
    row.map(|(spec, effective)| {
        effective_of(workflow_name, effective.as_deref(), &parse_spec(&spec)?)
            .map(|cfg| cfg.queue_name)
    })
    .transpose()
}

/// Count one more run of the schedule `workflow_name`, for a manual
/// trigger.
///
/// The caller checks the bounds in the same transaction. `SQLite` has one
/// writer, so no other trigger or tick spends the slot between the check
/// and this write.
pub fn reserve_manual_run(conn: &Connection, workflow_name: &str) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_schedules SET runs_started = runs_started + 1 WHERE workflow_name = ?1",
    )?
    .execute([workflow_name])?;
    Ok(())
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

/// The `workflow_id` of the run of one slot. It mirrors the Postgres form
/// `sched:<schedule id>:<workflow>:<seconds>`. The schedule key stands for
/// the schedule id. See [`schedule_key`].
pub fn slot_workflow_id(key: &str, slot: i64) -> String {
    let secs = slot.div_euclid(1000);
    match slot.rem_euclid(1000) {
        0 => format!("sched:{key}:{secs}"),
        millis => format!("sched:{key}:{secs}.{:06}", millis * 1000),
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

/// The `WorkflowSchedule` fields that this backend refuses, in report order.
pub const SCHEDULE_REFUSALS: &[Refusal<WorkflowSchedule>] = &[];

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

    use autumn_harvest::schedule_patch::WorkflowSchedulePatch;

    use super::{ACTIVE_RUNS_SQL, OverrideFieldsJson, active_runs, slot_workflow_id};
    use crate::{schema, store};

    /// A row from before the new keys still parses, a queue reads back, and
    /// an unknown key is damage.
    #[test]
    fn an_old_override_row_still_parses() {
        let old: OverrideFieldsJson =
            serde_json::from_str(r#"{"max_active_runs":2,"overlap_policy":"allow_all"}"#).unwrap();
        let fields = old.into_fields();
        assert_eq!(fields.max_active_runs, Some(2));
        assert!(fields.input.is_none() && fields.calendar.is_none());
        let queued: OverrideFieldsJson = serde_json::from_str(r#"{"queue_name":"q"}"#).unwrap();
        assert_eq!(queued.into_fields().queue_name.as_deref(), Some("q"));
        assert!(serde_json::from_str::<OverrideFieldsJson>(r#"{"queue":"q"}"#).is_err());
    }

    /// An absent key, a JSON null and a value read back apart. A null input
    /// is an input.
    #[test]
    fn the_stored_form_keeps_a_null_apart_from_an_absent_key() {
        let fields = WorkflowSchedulePatch {
            input: Some(json!(null)),
            calendar: Some(None),
            max_runs: Some(Some(3)),
            ..WorkflowSchedulePatch::default()
        };
        let json = serde_json::to_string(&OverrideFieldsJson::from_fields(&fields)).unwrap();
        let back = serde_json::from_str::<OverrideFieldsJson>(&json)
            .unwrap()
            .into_fields();
        assert_eq!(back.input, Some(json!(null)));
        assert_eq!(back.calendar, Some(None));
        assert_eq!(back.max_runs, Some(Some(3)));
        assert_eq!(back.end_at, None);
    }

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
        crate::codec::install_identity(&conn).unwrap();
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

    // A run past its chain deadline does not count. Its next drive ends it,
    // and the Postgres scan has already ended it. A paused run still counts.
    #[test]
    fn a_run_past_its_chain_deadline_does_not_count() {
        let conn = conn();
        let exec = run(&conn, "nightly", None);
        let paused = run(&conn, "nightly", None);
        conn.execute(
            "UPDATE harvest_executions SET chain_deadline_at = 1000 WHERE exec_id IN (?1, ?2)",
            [exec.to_string(), paused.to_string()],
        )
        .unwrap();
        conn.execute(
            "UPDATE harvest_executions SET state = 'PAUSED' WHERE exec_id = ?1",
            [paused.to_string()],
        )
        .unwrap();
        assert_eq!(active_runs(&conn, "nightly", 999).unwrap(), 2);
        assert_eq!(active_runs(&conn, "nightly", 1000).unwrap(), 1);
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
