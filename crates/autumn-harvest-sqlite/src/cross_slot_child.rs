//! Children placed on another slot file, the twin of the Postgres
//! `cross_shard_child` module.
//!
//! A `Distributed`, `Shard` or `ResidencyKey` placement can resolve to the
//! slot of another file. The parent cycle then writes one row of
//! `harvest_cross_shard_children` in its own file, with its
//! `ChildWorkflowStarted` or `ChildWorkflowSpawnedDetached` event. It
//! writes nothing to the target file. So a target that no host serves never
//! holds back the parent, and the child never falls back to the parent
//! file.
//!
//! The relay of the plugin reads the rows after each pass of the parent
//! file. The core `next_cross_shard_child_action` decides from observed
//! facts only. The relay then runs one op in the target file, through its
//! driver or through the inbox of the control database:
//!
//! - a start creates the child once. Its id is the key, so a retry after a
//!   crash finds the child and changes nothing;
//! - an observe reads the child, and maps its terminal to the event of its
//!   parent, as the same-file close does;
//! - a cancel and a parent-close cascade end the child in its own file.
//!
//! The parent file then records the result in one transaction. A delivery
//! claims the row by delete, so a second relay never writes a second event.
//! A child that ends while no relay runs leaves the row in place. The next
//! relay pulls the terminal from the child file, so no wake is lost.
//!
//! The spec holds the run config that the parent resolves at spawn. It
//! holds the keys and the caps of the admission too, so the target never
//! reads its own policy of the type. The target anchors each deadline when
//! it creates the child, as on Postgres.

use std::collections::HashMap;

use autumn_harvest::shard::{
    CrossShardChildObservation, CrossShardChildStatus, next_cross_shard_child_action,
};
use autumn_harvest::types::ParentClosePolicy;
use autumn_harvest::{ExecutionId, WorkflowEvent};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::composition;
use crate::error::{SqliteError, SqliteResult};
use crate::outbox::ChildAnswer;
use crate::runtime::{Fire, TerminalEffects};
use crate::store;

pub use autumn_harvest::shard::CrossShardChildAction;

/// The cancel reason of a parent-side cancel with no stored reason. It
/// matches Postgres.
pub const CANCEL_REASON: &str = "parent requested cancellation";

/// The cancel reason of a child that the parent cancelled before the relay
/// created it. It matches Postgres.
pub const BORN_CANCELLED_REASON: &str =
    "parent requested cancellation before the relay created this child";

/// The longest stored relay error, in characters, as on Postgres.
const ERROR_CAP: usize = 500;

/// One step of the retry backoff of a failed row, in milliseconds.
const BACKOFF_STEP_MS: i64 = 5_000;

/// The most backoff steps of a failed row.
const BACKOFF_STEPS: i64 = 6;

/// The run config of a child that its parent resolves at spawn.
///
/// The target file creates the child with it. It holds each timeout as a
/// budget, so the target anchors each deadline at the creation. The input
/// and the headers are payload, so an erasure tombstones them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrossSlotChildSpec {
    /// The input of the child.
    pub input: Value,
    /// The tenant of the parent.
    #[serde(default)]
    pub tenant: Option<String>,
    /// The queue of the parent.
    #[serde(default)]
    pub queue_name: Option<String>,
    /// The worker build of the parent. `None` is any build.
    #[serde(default)]
    pub assigned_build_id: Option<String>,
    /// The context headers of the parent.
    #[serde(default)]
    pub context_headers: Option<HashMap<String, String>>,
    /// The run timeout in milliseconds.
    #[serde(default)]
    pub execution_timeout_ms: Option<i64>,
    /// The SLA budget in milliseconds.
    #[serde(default)]
    pub sla_ms: Option<i64>,
    /// The chain cap in milliseconds.
    #[serde(default)]
    pub chain_execution_timeout_ms: Option<i64>,
    /// The frozen retry policy, as JSON. Only a detached child has one.
    #[serde(default)]
    pub retry_policy_json: Option<String>,
    /// The 1-based workflow attempt.
    pub attempt: u32,
    /// The admission of the child: the keys, the quota caps and the
    /// concurrency limit. A remote verdict freezes it, or else the file of
    /// the parent resolves it. The target file reads it first, see
    /// `frozen_or`. `None` only in a row of an older build.
    #[serde(default)]
    pub frozen: Option<crate::remote_decision::FrozenAdmission>,
    /// The fairness key that the parent resolves. `None` lets the child
    /// read its own quota key. A row of an older build has none.
    #[serde(default)]
    pub fairness_key: Option<String>,
}

impl CrossSlotChildSpec {
    /// The spec of a child with the input `input` and the resolved config
    /// `config`.
    #[must_use]
    pub(crate) fn of(
        input: &Value,
        config: &store::RunConfig,
        context_headers: Option<HashMap<String, String>>,
    ) -> Self {
        Self {
            input: input.clone(),
            tenant: config.tenant.clone(),
            queue_name: config.queue_name.clone(),
            assigned_build_id: config.assigned_build().map(str::to_owned),
            context_headers,
            execution_timeout_ms: config.execution_timeout_ms,
            sla_ms: config.sla_ms,
            chain_execution_timeout_ms: config.chain_execution_timeout_ms,
            retry_policy_json: config.retry_policy_json.clone(),
            attempt: config.attempt,
            frozen: None,
            fairness_key: config.fairness_key.clone(),
        }
    }

    /// The run config of the child, with each deadline anchored at `now`
    /// epoch milliseconds.
    fn config_at(&self, now: i64) -> store::RunConfig {
        store::RunConfig {
            execution_timeout_ms: self.execution_timeout_ms,
            deadline_at: self.execution_timeout_ms.map(|ms| now.saturating_add(ms)),
            attempt: self.attempt,
            retry_policy_json: self.retry_policy_json.clone(),
            sla_ms: self.sla_ms,
            sla_deadline_at: self.sla_ms.map(|ms| now.saturating_add(ms)),
            tenant: self.tenant.clone(),
            chain_execution_timeout_ms: self.chain_execution_timeout_ms,
            chain_deadline_at: self
                .chain_execution_timeout_ms
                .and_then(|ms| crate::runtime::chain_deadline_at(now, ms)),
            queue_name: self.queue_name.clone(),
            build: store::RunBuild::Kept(self.assigned_build_id.clone()),
            fairness_key: self.fairness_key.clone(),
            ..store::RunConfig::default()
        }
    }
}

/// One row of a child in another slot file, as the relay reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrossSlotChild {
    /// The child run.
    pub child: ExecutionId,
    /// The parent run, in this file.
    pub parent: ExecutionId,
    /// The workflow type of the child.
    pub workflow_name: String,
    /// Where the row is in its lifecycle.
    pub status: CrossShardChildStatus,
    /// A parent-side cancel that the child file has not seen yet.
    pub cancel_requested: bool,
    /// The stored reason of that cancel.
    pub cancel_reason: Option<String>,
    /// `None` for an awaited child, the policy of a detached one.
    pub parent_close_policy: Option<ParentClosePolicy>,
    /// The parent is terminal, or this file no longer holds it.
    pub parent_terminal: bool,
    /// The spec of a row that waits for its start. `None` for a started
    /// row, and for a spec that does not decode.
    pub spec: Option<CrossSlotChildSpec>,
}

impl CrossSlotChild {
    /// The action that the row needs, when the child file reads
    /// `child_state`. `None` is a child that the relay could not read.
    #[must_use]
    pub fn action(&self, child_state: Option<&str>) -> CrossShardChildAction {
        next_cross_shard_child_action(&CrossShardChildObservation {
            status: self.status,
            cancel_requested: self.cancel_requested,
            parent_close_policy: self.parent_close_policy,
            parent_terminal: Some(self.parent_terminal),
            child_state,
        })
    }

    /// The reason that a cancel of the child gives.
    #[must_use]
    pub fn cancel_reason(&self) -> &str {
        self.cancel_reason.as_deref().unwrap_or(CANCEL_REASON)
    }
}

/// Record a child of `parent` in the file of the slot `target`.
///
/// The parent cycle calls it in its transaction. A second call for the same
/// child changes nothing.
pub(crate) fn record(
    conn: &Connection,
    parent: ExecutionId,
    child: ExecutionId,
    workflow_name: &str,
    policy: Option<ParentClosePolicy>,
    spec: &CrossSlotChildSpec,
    now: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT OR IGNORE INTO harvest_cross_shard_children \
         (child_exec_id, parent_exec_id, target_shard, parent_close_policy, workflow_name, \
          child_spec, created_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, harvest_encode_column(?6), ?7)",
    )?
    .execute(params![
        child.to_string(),
        parent.to_string(),
        child.shard().as_i32(),
        policy.map(ParentClosePolicy::as_str),
        workflow_name,
        serde_json::to_string(spec)?,
        now,
    ])?;
    Ok(())
}

/// Ask for a cancel of the child `child` in its own file. Returns `true`
/// when this file holds a row of the child.
///
/// The first stored reason wins. A blank reason stores none, and the relay
/// then gives [`CANCEL_REASON`]. The retry backoff resets, so the relay
/// sends the cancel at its next pass.
pub(crate) fn request_cancel(
    conn: &Connection,
    child: ExecutionId,
    reason: Option<&str>,
) -> SqliteResult<bool> {
    let reason = reason.map(str::trim).filter(|reason| !reason.is_empty());
    let changed = conn
        .prepare_cached(
            "UPDATE harvest_cross_shard_children \
             SET cancel_requested = 1, cancel_reason = COALESCE(cancel_reason, ?2), \
                 attempts = 0, last_attempt_at = NULL \
             WHERE child_exec_id = ?1",
        )?
        .execute(params![child.to_string(), reason])?;
    Ok(changed > 0)
}

/// Whether this file holds a row of a child in another file.
pub(crate) fn any(conn: &Connection) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS (SELECT 1 FROM harvest_cross_shard_children)")?
        .query_row([], |row| row.get(0))?)
}

/// Whether this file holds a row of a child of `parent` in another file.
pub(crate) fn has_parent(conn: &Connection, parent: ExecutionId) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM harvest_cross_shard_children WHERE parent_exec_id = ?1)",
        )?
        .query_row(params![parent.to_string()], |row| row.get(0))?)
}

/// The child id and the target slot of each row of `parent`, in child id
/// order.
pub(crate) fn of_parent(
    conn: &Connection,
    parent: ExecutionId,
) -> SqliteResult<Vec<(String, i32)>> {
    Ok(conn
        .prepare_cached(
            "SELECT child_exec_id, target_shard FROM harvest_cross_shard_children \
             WHERE parent_exec_id = ?1 ORDER BY child_exec_id",
        )?
        .query_map(params![parent.to_string()], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .collect::<Result<_, _>>()?)
}

/// One due row as the query reads it. It holds the child, the parent and the
/// type. Then come the status, the cancel flag, the reason, the policy and
/// the parent state.
type DueRow = (
    String,
    String,
    String,
    String,
    bool,
    Option<String>,
    Option<String>,
    Option<String>,
);

/// The rows that are due at `now`, after the child id `after`, in child id
/// order. A row that failed waits five seconds for each failure, up to
/// thirty seconds, as on Postgres.
pub(crate) fn due(
    conn: &Connection,
    after: Option<&str>,
    now: i64,
    limit: usize,
) -> SqliteResult<Vec<CrossSlotChild>> {
    let rows: Vec<DueRow> = conn
        .prepare_cached(
            "SELECT x.child_exec_id, x.parent_exec_id, x.workflow_name, x.status, \
                    x.cancel_requested, x.cancel_reason, x.parent_close_policy, e.state \
             FROM harvest_cross_shard_children x \
             LEFT JOIN harvest_executions e ON e.exec_id = x.parent_exec_id \
             WHERE x.child_exec_id > ?1 \
               AND (x.attempts = 0 OR x.last_attempt_at IS NULL \
                    OR x.last_attempt_at <= ?2 - min(x.attempts, ?3) * ?4) \
             ORDER BY x.child_exec_id LIMIT ?5",
        )?
        .query_map(
            params![
                after.unwrap_or(""),
                now,
                BACKOFF_STEPS,
                BACKOFF_STEP_MS,
                i64::try_from(limit).unwrap_or(i64::MAX),
            ],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                ))
            },
        )?
        .collect::<Result<_, _>>()?;
    let mut due = Vec::with_capacity(rows.len());
    for (child, parent, workflow_name, status, cancel, reason, policy, parent_state) in rows {
        let child: ExecutionId = child
            .parse()
            .map_err(|_| SqliteError::corrupt("harvest_cross_shard_children.child_exec_id"))?;
        let status = CrossShardChildStatus::from_db(&status)
            .ok_or_else(|| SqliteError::corrupt("harvest_cross_shard_children.status"))?;
        let parent_close_policy = policy
            .map(|policy| policy.parse::<ParentClosePolicy>())
            .transpose()
            .map_err(|_| {
                SqliteError::corrupt("harvest_cross_shard_children.parent_close_policy")
            })?;
        // A spec that does not decode never starts a child. The row stays,
        // so a restored key lets it start, as on Postgres.
        let spec = if status == CrossShardChildStatus::PendingStart {
            spec_of(conn, child).ok().flatten()
        } else {
            None
        };
        due.push(CrossSlotChild {
            child,
            parent: parent
                .parse()
                .map_err(|_| SqliteError::corrupt("harvest_cross_shard_children.parent_exec_id"))?,
            workflow_name,
            status,
            cancel_requested: cancel,
            cancel_reason: reason,
            parent_close_policy,
            // A parent that retention removed has nobody left to wake.
            parent_terminal: parent_state
                .as_deref()
                .is_none_or(autumn_harvest::erase::is_terminal_state),
            spec,
        });
    }
    Ok(due)
}

/// The decoded spec of the row of `child`.
fn spec_of(conn: &Connection, child: ExecutionId) -> SqliteResult<Option<CrossSlotChildSpec>> {
    let raw: Option<String> = conn
        .prepare_cached(
            "SELECT harvest_decode_column(child_spec) FROM harvest_cross_shard_children \
             WHERE child_exec_id = ?1",
        )?
        .query_row(params![child.to_string()], |row| row.get(0))
        .optional()?;
    Ok(raw.map(|raw| serde_json::from_str(&raw)).transpose()?)
}

/// Mark the row of `child` started. The retry backoff resets.
pub(crate) fn mark_started(conn: &Connection, child: ExecutionId) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_cross_shard_children \
         SET status = 'STARTED', attempts = 0, last_error = NULL, last_attempt_at = NULL \
         WHERE child_exec_id = ?1 AND status = 'PENDING_START'",
    )?
    .execute(params![child.to_string()])?;
    Ok(())
}

/// Clear the cancel flag of `child`. The child file ended the child.
pub(crate) fn clear_cancel(conn: &Connection, child: ExecutionId) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_cross_shard_children \
         SET cancel_requested = 0, attempts = 0, last_error = NULL, last_attempt_at = NULL \
         WHERE child_exec_id = ?1",
    )?
    .execute(params![child.to_string()])?;
    Ok(())
}

/// Drop the row of `child`, unless a cancel waits on it. A cancel that came
/// after the read keeps the row, as on Postgres.
pub(crate) fn retire(conn: &Connection, child: ExecutionId) -> SqliteResult<()> {
    conn.prepare_cached(
        "DELETE FROM harvest_cross_shard_children \
         WHERE child_exec_id = ?1 AND cancel_requested = 0",
    )?
    .execute(params![child.to_string()])?;
    Ok(())
}

/// Delete the row of `child`. Returns `true` when this call deleted it, so
/// only one delivery writes the result.
fn claim(conn: &Connection, child: ExecutionId) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached("DELETE FROM harvest_cross_shard_children WHERE child_exec_id = ?1")?
        .execute(params![child.to_string()])?
        > 0)
}

/// Delete the row of `child`, a child that its file refuses for good.
pub(crate) fn drop_row(conn: &Connection, child: ExecutionId) -> SqliteResult<()> {
    claim(conn, child).map(drop)
}

/// Count one failed relay step of `child`, at `now` epoch milliseconds.
pub(crate) fn attempt_failed(
    conn: &Connection,
    child: ExecutionId,
    error: &str,
    now: i64,
) -> SqliteResult<()> {
    let error: String = error.chars().take(ERROR_CAP).collect();
    conn.prepare_cached(
        "UPDATE harvest_cross_shard_children \
         SET attempts = attempts + 1, last_error = ?2, last_attempt_at = ?3 \
         WHERE child_exec_id = ?1",
    )?
    .execute(params![child.to_string(), error, now])?;
    Ok(())
}

/// Write the result `event` of the awaited `child` to its parent, and drop
/// the row. Returns `true` when the parent got the event.
///
/// The claim comes first. A parent that ended gets no event, and the row
/// still goes. A due child deadline of the parent fires before the result,
/// as the same-file close does. The deadline then wins over a child that
/// ended too late.
pub(crate) fn deliver(
    conn: &Connection,
    child: ExecutionId,
    parent: ExecutionId,
    event: &WorkflowEvent,
    now: i64,
) -> SqliteResult<bool> {
    if !claim(conn, child)? {
        return Ok(false);
    }
    if !composition::state_of(conn, parent)?
        .as_deref()
        .is_some_and(crate::pause::is_live)
    {
        return Ok(false);
    }
    composition::fire_due_child_timeouts(conn, parent, now)?;
    store::append_event(conn, parent, event)?;
    Ok(true)
}

/// Record the parent-close cascade of `child`, and drop the row.
///
/// The parent gets `ChildWorkflowCascadeApplied` when this file still holds
/// it, as the same-file cascade writes it.
pub(crate) fn cascaded(
    conn: &Connection,
    child: ExecutionId,
    parent: ExecutionId,
    policy: ParentClosePolicy,
) -> SqliteResult<()> {
    if !claim(conn, child)? || composition::state_of(conn, parent)?.is_none() {
        return Ok(());
    }
    store::append_event(
        conn,
        parent,
        &WorkflowEvent::ChildWorkflowCascadeApplied {
            child_id: child,
            policy,
            action: composition::cascade_action(policy).to_string(),
        },
    )
}

/// The fields of a child start in its target file.
pub struct ChildStart<'a> {
    /// The child run.
    pub child: ExecutionId,
    /// The parent run, in another file.
    pub parent: ExecutionId,
    /// The workflow type of the child.
    pub workflow_name: &'a str,
    /// `None` for an awaited child, the policy of a detached one.
    pub parent_close_policy: Option<ParentClosePolicy>,
    /// The resolved run config.
    pub spec: &'a CrossSlotChildSpec,
    /// The reason of a cancel that came before the start.
    pub cancel_reason: Option<&'a str>,
}

/// Create the child of `start` in this file, at `now` epoch milliseconds.
///
/// A child that this file holds already changes nothing. A child that its
/// parent cancelled first gets its start and its cancel, and no task, as on
/// Postgres. Any other child goes through the admission of its type.
///
/// A refusal writes nothing. A full quota gives [`ChildAnswer::Deferred`],
/// and the relay tries again after its backoff. A quota key over its cap
/// gives [`ChildAnswer::Refused`]. This file resolves the key with its own
/// policy of the type, so it can refuse a key that the parent file passed.
/// Each later start gives the same refusal, so the relay fails the parent.
/// Any other error returns, and the relay tries again.
pub(crate) fn start_on_target(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    start: &ChildStart<'_>,
    now: i64,
) -> SqliteResult<ChildAnswer> {
    if store::execution_exists(conn, start.child)? {
        return Ok(ChildAnswer::Started);
    }
    conn.execute_batch("SAVEPOINT harvest_cross_slot_start")?;
    match create(conn, effects, start, now) {
        Ok(()) => {
            conn.execute_batch("RELEASE harvest_cross_slot_start")?;
            Ok(ChildAnswer::Started)
        }
        Err(error) => {
            conn.execute_batch(
                "ROLLBACK TO harvest_cross_slot_start; RELEASE harvest_cross_slot_start",
            )?;
            match error {
                SqliteError::QuotaExceeded { .. } => Ok(ChildAnswer::Deferred(error.to_string())),
                SqliteError::QuotaKeyRefused { .. } => Ok(ChildAnswer::Refused(error.to_string())),
                other => Err(other),
            }
        }
    }
}

/// The body of [`start_on_target`], inside its savepoint.
fn create(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    start: &ChildStart<'_>,
    now: i64,
) -> SqliteResult<()> {
    let config = start.spec.config_at(now);
    store::insert_child_execution(
        conn,
        start.child,
        start.workflow_name,
        &start.spec.input,
        (
            start.parent,
            start.parent_close_policy.map(ParentClosePolicy::as_str),
        ),
        &config,
    )?;
    store::stamp_start_source(
        conn,
        start.child,
        autumn_harvest::types::StartSource::Child.as_str(),
        Some(&start.parent.to_string()),
    )?;
    let started_at = autumn_harvest::time::from_millisecond_clamped(now);
    store::set_start_fields(
        conn,
        start.child,
        started_at.as_microsecond(),
        store::StartFields {
            context_headers: start.spec.context_headers.as_ref(),
            ..store::StartFields::default()
        },
    )?;
    store::append_event(
        conn,
        start.child,
        &WorkflowEvent::workflow_started(start.spec.input.clone(), started_at),
    )?;
    if let Some(reason) = start.cancel_reason {
        let reason = if reason.trim().is_empty() {
            BORN_CANCELLED_REASON
        } else {
            reason
        };
        return composition::cancel_execution(conn, start.child, reason, now, Fire::All(effects));
    }
    let frozen = start.spec.frozen.as_ref();
    let policy = frozen.map_or_else(
        || effects.policies.get(start.workflow_name),
        |admission| Some(crate::runtime::WorkflowPolicy::admitting(admission)),
    );
    crate::runtime::admit_child(
        conn,
        effects.metrics,
        policy.as_ref(),
        frozen,
        start.child,
        start.workflow_name,
        &start.spec.input,
    )
}

/// What this file knows of the child `child`.
///
/// A terminal child gives the event that its parent records, as the
/// same-file close writes it. So a parent cannot tell where its child
/// lived from the event.
///
/// It reads the terminal event, not the last row. A close appends
/// `ChildWorkflowCascadeApplied` after the terminal, one for each live
/// detached child of the run.
pub(crate) fn observe(conn: &Connection, child: ExecutionId) -> SqliteResult<ChildAnswer> {
    let Some(state) = composition::state_of(conn, child)? else {
        return Ok(ChildAnswer::NotFound);
    };
    if !autumn_harvest::erase::is_terminal_state(&state) {
        return Ok(ChildAnswer::Live);
    }
    let event = if state == "TIMED_OUT" {
        store::execution_error(conn, child)?
            .map(|error| WorkflowEvent::child_workflow_failed(child, error))
    } else {
        store::terminal_event(conn, child)?.and_then(|terminal| {
            composition::child_result_event(child, &terminal, state == "TERMINATED")
        })
    };
    let event = match event {
        Some(event) => event,
        None => missing_terminal(child, &state, store::execution_error(conn, child)?),
    };
    Ok(ChildAnswer::Settled { state, event })
}

/// The parent event of a terminal child with no terminal event to map,
/// such as a run that continued as new. It decodes the stored `error`, or
/// else names the state, as Postgres does.
fn missing_terminal(child: ExecutionId, state: &str, error: Option<String>) -> WorkflowEvent {
    let raw = error.unwrap_or_else(|| format!("child workflow {}", state.to_lowercase()));
    WorkflowEvent::child_workflow_failed_typed(
        child,
        &autumn_harvest::failure::decode_workflow_failure(&raw),
    )
}

/// Cancel the live `child` of this file with `reason`, then observe it. A
/// child that ended already is a success, as on Postgres.
pub(crate) fn cancel_on_target(
    conn: &Connection,
    child: ExecutionId,
    reason: &str,
    now: i64,
    fire: Fire<'_>,
) -> SqliteResult<ChildAnswer> {
    if composition::state_of(conn, child)?
        .as_deref()
        .is_some_and(crate::pause::is_live)
    {
        composition::cancel_execution(conn, child, reason, now, fire)?;
    }
    observe(conn, child)
}

/// Apply the parent-close `policy` to the live detached `child` of this
/// file, then observe it. A child that ended already is a success.
pub(crate) fn cascade_on_target(
    conn: &Connection,
    child: ExecutionId,
    policy: ParentClosePolicy,
    now: i64,
    fire: Fire<'_>,
) -> SqliteResult<ChildAnswer> {
    if composition::state_of(conn, child)?
        .as_deref()
        .is_some_and(crate::pause::is_live)
    {
        composition::close_by_parent(conn, child, policy, now, fire)?;
    }
    observe(conn, child)
}
