//! `SQLite` event store + execution / signal / attempt persistence.
//!
//! This reimplements the *behavior* of the Postgres `store` module (append event
//! JSON ordered by a per-execution sequence; load ordered by that sequence) on
//! `rusqlite`. The `harvest_events` table is the append-only
//! [`WorkflowEvent`] log and the *canonical, replayable* history. Every row is
//! `serde_json::to_string` of a `WorkflowEvent` in the shared adjacently-tagged
//! form (`#[serde(tag = "type", content = "data")]`). So each event is
//! byte-identical to the one the Postgres backend would write.
//!
//! Every helper takes `conn: &Connection`. A `rusqlite::Transaction` derefs to
//! `Connection`, so callers that need decision-cycle atomicity pass `&tx` (the
//! [`runtime`](crate::runtime) module does exactly this — see the atomicity
//! discussion there).

use std::collections::HashMap;

use autumn_harvest::timeout_rules::{TimeoutKind, classify_workflow_timeout};
use autumn_harvest::{ExecutionId, WorkflowEvent};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};

/// One recorded activity attempt from the per-attempt audit log.
///
/// Retryable failures are recorded here (and on the task-queue row), never in the
/// replayable event log — mirroring the Postgres engine's `requeue_for_retry`.
#[derive(Debug, Clone)]
pub struct ActivityAttempt {
    /// 1-based attempt number.
    pub attempt: u32,
    /// `Ok(output)` on success, `Err(error)` on a (retryable or final) failure.
    pub result: Result<Value, String>,
}

// ── Executions ───────────────────────────────────────────────────────────────

/// The task queue of a run with no queue, the Postgres column default.
pub const DEFAULT_QUEUE: &str = "default";

/// The timeout and retry settings of one run (issue #2029).
///
/// The start freezes them on the row. A successor gets them from its
/// predecessor, not from the current registration.
#[derive(Debug, Clone, Default)]
pub struct RunConfig {
    /// The declared `execution_timeout` in milliseconds. `None` = no timeout.
    pub execution_timeout_ms: Option<i64>,
    /// The epoch-millisecond deadline. `None` = no deadline.
    pub deadline_at: Option<i64>,
    /// The earliest epoch-millisecond a drive may run the run.
    pub start_at: Option<i64>,
    /// The 1-based workflow retry attempt.
    pub attempt: u32,
    /// The frozen workflow-level retry policy, as JSON.
    pub retry_policy_json: Option<String>,
    /// The failed run that this run retries.
    pub retry_of: Option<ExecutionId>,
    /// The epoch-millisecond end of a local-activity retry backoff. A drive
    /// before it waits. A new run has none.
    pub local_retry_at: Option<i64>,
    /// The soft SLA budget in milliseconds, clamped to the execution
    /// timeout. `None` = no SLA.
    pub sla_ms: Option<i64>,
    /// The epoch-millisecond SLA deadline. `None` = no SLA.
    pub sla_deadline_at: Option<i64>,
    /// The verified tenant of the run (issue #1977). `None` = no tenant.
    /// A successor, a child, a reset, a fork and a rerun copy it.
    pub tenant: Option<String>,
    /// The chain lifetime cap in milliseconds. `None` = no chain cap.
    pub chain_execution_timeout_ms: Option<i64>,
    /// The epoch-millisecond chain deadline. It is anchored at the start of
    /// the first run of the chain. `None` = no chain deadline.
    pub chain_deadline_at: Option<i64>,
    /// The task queue of the run. `None` stores `default`, the Postgres
    /// column default. A successor, a retry and a child copy it.
    pub queue_name: Option<String>,
    /// The worker build of the run.
    pub build: RunBuild,
    /// The claim priority of the run, as `Priority::as_i32` gives it. A
    /// fresh start sets it. A successor and a child start at `0`, as on
    /// Postgres.
    pub priority: i32,
    /// The fairness key of the run. `None` stores no key, and the run then
    /// reads its quota key. A config read from a row holds the key that the
    /// row resolves, so a successor and a child copy it, as on Postgres.
    pub fairness_key: Option<String>,
}

/// The worker build of a new run, as the Postgres start paths pick it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum RunBuild {
    /// The build of a fresh start: the build policy of the queue of the
    /// run picks it, by the new execution id. A queue with no policy gives
    /// no build.
    #[default]
    Policy,
    /// The build of the source run. A successor, a reset and a child keep
    /// it. `None` = any build.
    Kept(Option<String>),
}

/// Insert a `RUNNING` row with no timeout and no retry. The unit tests use it.
#[cfg(test)]
pub fn insert_execution(
    conn: &Connection,
    exec_id: ExecutionId,
    workflow_name: &str,
    workflow_id: &str,
    input: &Value,
) -> SqliteResult<()> {
    let config = RunConfig::default();
    insert_execution_with_config(conn, exec_id, workflow_name, workflow_id, input, &config)
}

/// Insert a `RUNNING` row with the timeout and retry settings and the
/// tenant of `config` (issues #2029 and #1977).
///
/// Each start path of a run reaches this insert, so it sets the start
/// marker that [`take_start_pending`] reads.
pub fn insert_execution_with_config(
    conn: &Connection,
    exec_id: ExecutionId,
    workflow_name: &str,
    workflow_id: &str,
    input: &Value,
    config: &RunConfig,
) -> SqliteResult<()> {
    let build = match &config.build {
        RunBuild::Policy => crate::build_routing::assigned_build(conn, config.queue(), exec_id)?,
        RunBuild::Kept(build) => build.clone(),
    };
    conn.prepare_cached(
        "INSERT INTO harvest_executions (exec_id, workflow_name, workflow_id, input_json, state, \
           execution_timeout_ms, deadline_at, start_at, workflow_attempt, retry_policy_json, \
           retry_of_exec_id, sla_ms, sla_deadline_at, tenant, start_pending, \
           chain_execution_timeout_ms, chain_deadline_at, queue_name, assigned_build_id, \
           priority, fairness_key) \
         VALUES (?1, ?2, ?3, harvest_encode_column(?4), 'RUNNING', ?5, ?6, ?7, ?8, ?9, ?10, ?11, \
           ?12, ?13, 1, ?14, ?15, COALESCE(?16, 'default'), ?17, ?18, ?19)",
    )?
    .execute(params![
        exec_id.to_string(),
        workflow_name,
        workflow_id,
        serde_json::to_string(input)?,
        config.execution_timeout_ms,
        config.deadline_at,
        config.start_at,
        config.attempt.max(1),
        config.retry_policy_json,
        config.retry_of.map(|e| e.to_string()),
        config.sla_ms,
        config.sla_deadline_at,
        config.tenant,
        config.chain_execution_timeout_ms,
        config.chain_deadline_at,
        config.queue_name,
        build,
        config.priority,
        config.fairness_key,
    ])?;
    Ok(())
}

/// Insert a child run with its parent link (issue #2026).
///
/// `parent` is the parent run and the close policy. The policy is `None` for
/// an awaited child. A detached child stores its policy, as the Postgres
/// `parent_close_policy` column does. `config` holds the timeout and retry
/// settings of the child's type (issue #2029).
pub fn insert_child_execution(
    conn: &Connection,
    exec_id: ExecutionId,
    workflow_name: &str,
    input: &Value,
    parent: (ExecutionId, Option<&str>),
    config: &RunConfig,
) -> SqliteResult<()> {
    // A child's business id is its own execution id, as on Postgres.
    let workflow_id = exec_id.to_string();
    insert_execution_with_config(conn, exec_id, workflow_name, &workflow_id, input, config)?;
    conn.prepare_cached(
        "UPDATE harvest_executions SET parent_exec_id = ?2, parent_close_policy = ?3 \
         WHERE exec_id = ?1",
    )?
    .execute(params![exec_id.to_string(), parent.0.to_string(), parent.1])?;
    Ok(())
}

impl RunConfig {
    /// This config with the verified tenant and the queue of a caller
    /// start. The run stores both.
    #[must_use]
    pub fn of_caller(self, tenant: Option<&str>, queue: Option<&str>) -> Self {
        Self {
            tenant: tenant.map(str::to_owned),
            queue_name: queue.map(str::to_owned),
            ..self
        }
    }

    /// This config with the claim priority and the fairness key of a caller
    /// start. The run stores both.
    #[must_use]
    pub fn with_claim_order(self, priority: i32, fairness_key: Option<&str>) -> Self {
        Self {
            priority,
            fairness_key: fairness_key.map(str::to_owned),
            ..self
        }
    }

    /// The queue of the run. A config with no queue runs on
    /// [`DEFAULT_QUEUE`], the Postgres column default.
    pub fn queue(&self) -> &str {
        self.queue_name.as_deref().unwrap_or(DEFAULT_QUEUE)
    }

    /// The stored build of the run. `None` for a run that any build runs,
    /// and for a config whose build the insert picks.
    pub fn assigned_build(&self) -> Option<&str> {
        match &self.build {
            RunBuild::Kept(build) => build.as_deref(),
            RunBuild::Policy => None,
        }
    }

    /// The timeout and the deadline that a workflow context gets, so
    /// `ctx.deadline()` reads the same values on a drive, an update and a
    /// query.
    pub fn context_deadline(&self) -> (Option<jiff::SignedDuration>, Option<jiff::Timestamp>) {
        (
            self.execution_timeout_ms
                .map(jiff::SignedDuration::from_millis),
            self.deadline_at
                .map(autumn_harvest::time::from_millisecond_clamped),
        )
    }

    /// The deadline that has fired at the epoch-millisecond `now`, and its
    /// kind. `None` when neither deadline has fired.
    ///
    /// The shared rule decides, so the chain deadline wins when both have
    /// fired, as in the Postgres timeout scan. A run with a chain cap and no
    /// run timeout has only the chain deadline.
    ///
    /// A deadline fires at its own millisecond, as the run deadline always
    /// did on this backend. The wake read reports a deadline as the time of
    /// its drive, so that drive must end the run. The shared rule fires
    /// strictly after a deadline, so the rule reads the next millisecond.
    pub fn fired_timeout(&self, now: i64) -> Option<(i64, TimeoutKind)> {
        let at = autumn_harvest::time::from_millisecond_clamped;
        classify_workflow_timeout(
            self.deadline_at.map(at),
            self.chain_deadline_at.map(at),
            at(now.saturating_add(1)),
        )
        .map(|(deadline, kind)| (deadline.as_millisecond(), kind))
    }

    /// The first deadline of the run in epoch milliseconds, and its kind.
    /// `None` when the run has neither a run deadline nor a chain deadline.
    ///
    /// A drive bounds its work by this deadline. A drive awaits its work
    /// serially, so no later pass can end the run while that work runs.
    /// The Postgres scan ends the run at either deadline, so this bound
    /// takes the earlier one. The chain wins a tie, as in [`Self::fired_timeout`].
    pub const fn earliest_deadline(&self) -> Option<(i64, TimeoutKind)> {
        match (self.deadline_at, self.chain_deadline_at) {
            (Some(run), Some(chain)) if run < chain => Some((run, TimeoutKind::Run)),
            (_, Some(chain)) => Some((chain, TimeoutKind::Chain)),
            (Some(run), None) => Some((run, TimeoutKind::Run)),
            (None, None) => None,
        }
    }
}

/// The columns of one run that each decision cycle reads.
///
/// One read replaces a lookup of each column. Nothing writes the run row
/// between the start of a cycle and its replay, so the values are those that
/// the separate lookups returned.
#[derive(Debug)]
pub struct CycleRow {
    /// The stored state, such as `RUNNING`.
    pub state: String,
    /// The timeout and retry settings (issue #2029).
    pub config: RunConfig,
    /// The cooperative cancel request, as [`cancel_request`] returns it.
    pub cancel: Option<(String, usize)>,
    /// The stored input, not parsed yet. A terminal run never parses it.
    pub input_json: String,
    /// The workflow type.
    pub workflow_name: String,
    /// The business `workflow_id` recorded at start (issue #698).
    pub workflow_id: String,
    /// The parent run, if this run is a child (issue #2026).
    pub parent: Option<ExecutionId>,
    /// Whether the start metric of the run is not recorded yet.
    pub start_pending: bool,
    /// The `WorkflowStarted` time in epoch microseconds. A canary probe
    /// measures its round trip from it. An old row has none.
    pub started_at: Option<i64>,
    /// The ambient context headers of the run. `None` = the run has none.
    pub context_headers: Option<HashMap<String, String>>,
}

/// Read the [`CycleRow`] of `exec_id`.
///
/// An unknown id is [`SqliteError::ExecutionNotFound`].
pub fn cycle_row(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<CycleRow> {
    let row = conn
        .prepare_cached(
            "SELECT state, execution_timeout_ms, deadline_at, start_at, workflow_attempt, \
             retry_policy_json, retry_of_exec_id, local_retry_at, cancel_reason, \
             cancel_from_seq, harvest_decode_column(input_json), workflow_name, workflow_id, \
             parent_exec_id, sla_ms, sla_deadline_at, start_pending, tenant, \
             chain_execution_timeout_ms, \
             chain_deadline_at, started_at, harvest_decode_column(context_headers), queue_name, \
             assigned_build_id, priority, fairness_key, quota_key \
             FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                (
                    r.get::<_, Option<i64>>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, Option<i64>>(7)?,
                    r.get::<_, Option<i64>>(14)?,
                    r.get::<_, Option<i64>>(15)?,
                    r.get::<_, Option<String>>(17)?,
                    r.get::<_, Option<i64>>(18)?,
                    r.get::<_, Option<i64>>(19)?,
                    r.get::<_, String>(22)?,
                    r.get::<_, Option<String>>(23)?,
                    r.get::<_, i32>(24)?,
                    r.get::<_, Option<String>>(25)?,
                    r.get::<_, Option<String>>(26)?,
                ),
                r.get::<_, Option<String>>(8)?,
                r.get::<_, Option<i64>>(9)?,
                r.get::<_, String>(10)?,
                r.get::<_, String>(11)?,
                r.get::<_, String>(12)?,
                r.get::<_, Option<String>>(13)?,
                r.get::<_, bool>(16)?,
                r.get::<_, Option<i64>>(20)?,
                r.get::<_, Option<String>>(21)?,
            ))
        })
        .optional()?
        .ok_or(SqliteError::ExecutionNotFound(exec_id))?;
    let (
        state,
        config,
        cancel_reason,
        cancel_from,
        input_json,
        workflow_name,
        workflow_id,
        parent,
        start_pending,
        started_at,
        context_headers,
    ) = row;
    let parent = parent
        .map(|id| {
            id.parse()
                .map_err(|_| SqliteError::corrupt("parent_exec_id"))
        })
        .transpose()?;
    Ok(CycleRow {
        state,
        config: run_config_of(config)?,
        cancel: cancel_reason.map(|reason| (reason, cancel_from_seq(cancel_from))),
        input_json,
        workflow_name,
        workflow_id,
        parent,
        start_pending,
        started_at,
        context_headers: parse_context_headers(context_headers.as_deref())?,
    })
}

/// The header map of the stored cell `text`. `None` = the run has none.
///
/// # Errors
///
/// Returns a corrupt-row error when the cell is not a JSON object of
/// strings.
pub fn parse_context_headers(text: Option<&str>) -> SqliteResult<Option<HashMap<String, String>>> {
    text.map(|text| serde_json::from_str(text).map_err(|_| SqliteError::corrupt("context_headers")))
        .transpose()
}

/// The ambient context headers of `exec_id`, decoded by the codec function
/// of `conn`. `None` = the run has none.
///
/// An unknown id is [`SqliteError::ExecutionNotFound`].
///
/// # Errors
///
/// Returns a corrupt-row error for a cell that does not parse, and the codec
/// error for a cell that does not decode.
pub fn context_headers(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<Option<HashMap<String, String>>> {
    let text: Option<String> = conn
        .prepare_cached(
            "SELECT harvest_decode_column(context_headers) FROM harvest_executions \
             WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |r| r.get(0))
        .optional()?
        .ok_or(SqliteError::ExecutionNotFound(exec_id))?;
    parse_context_headers(text.as_deref())
}

/// The stored header cell of `exec_id`, as the file holds it. A codec
/// envelope stays an envelope. `None` = the run has none.
///
/// An unknown id is [`SqliteError::ExecutionNotFound`].
///
/// # Errors
///
/// Returns a corrupt-row error for a cell that is not JSON.
pub fn stored_context_headers(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<Option<Value>> {
    let text: Option<String> = conn
        .prepare_cached("SELECT context_headers FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec_id.to_string()], |r| r.get(0))
        .optional()?
        .ok_or(SqliteError::ExecutionNotFound(exec_id))?;
    parse_stored_headers(text.as_deref())
}

/// The stored header cell `text` as JSON. `None` = the run has none.
///
/// # Errors
///
/// Returns a corrupt-row error for a cell that is not JSON.
pub fn parse_stored_headers(text: Option<&str>) -> SqliteResult<Option<Value>> {
    text.map(|text| serde_json::from_str(text).map_err(|_| SqliteError::corrupt("context_headers")))
        .transpose()
}

/// The header map of a stored cell in clear. An envelope is `None`, so a
/// reader with no key never takes it for headers.
#[must_use]
pub fn clear_headers(stored: Option<&Value>) -> Option<HashMap<String, String>> {
    stored
        .filter(|cell| !autumn_harvest::payload_codec::is_codec_envelope(cell))
        .and_then(|cell| serde_json::from_value(cell.clone()).ok())
}

/// Copy the ambient context headers of `from` to `to`. A child inherits the
/// headers of its parent this way, as on Postgres.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if the update fails.
pub fn copy_context_headers(
    conn: &Connection,
    from: ExecutionId,
    to: ExecutionId,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET context_headers = \
           (SELECT context_headers FROM harvest_executions WHERE exec_id = ?1) \
         WHERE exec_id = ?2",
    )?
    .execute(params![from.to_string(), to.to_string()])?;
    Ok(())
}

/// Clear the start marker of `exec_id`. Returns the queue of the run when
/// this call cleared the marker.
///
/// Only one call clears the marker of a run, so the start metric of the run
/// is recorded once. The metric names the queue of the run, so the call
/// that cleared the marker reads it. A run of an older file has no marker
/// and returns `None`.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if the update or the read fails.
pub fn take_start_pending(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<Option<String>> {
    let exec_id = exec_id.to_string();
    let cleared = conn
        .prepare_cached(CLEAR_START_PENDING_SQL)?
        .execute(params![exec_id])?;
    if cleared == 0 {
        return Ok(None);
    }
    Ok(conn
        .prepare_cached("SELECT queue_name FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec_id], |r| r.get(0))
        .optional()?)
}

/// The write of [`take_start_pending`]. It has no `RETURNING`, because
/// `SQLite` keeps the returned rows in a temporary B-tree.
const CLEAR_START_PENDING_SQL: &str = "UPDATE harvest_executions SET start_pending = 0 \
     WHERE exec_id = ?1 AND start_pending = 1";

/// The history length that a stored `cancel_from_seq` names.
fn cancel_from_seq(from: Option<i64>) -> usize {
    from.and_then(|seq| usize::try_from(seq).ok()).unwrap_or(0)
}

/// The stored columns of a [`RunConfig`], in the order of its fields.
type RunConfigColumns = (
    Option<i64>,
    Option<i64>,
    Option<i64>,
    i64,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<String>,
    Option<i64>,
    Option<i64>,
    String,
    Option<String>,
    i32,
    Option<String>,
    Option<String>,
);

/// Build a [`RunConfig`] from its stored columns.
fn run_config_of(columns: RunConfigColumns) -> SqliteResult<RunConfig> {
    let (
        execution_timeout_ms,
        deadline_at,
        start_at,
        attempt,
        retry_policy_json,
        retry_of,
        local_retry_at,
        sla_ms,
        sla_deadline_at,
        tenant,
        chain_execution_timeout_ms,
        chain_deadline_at,
        queue_name,
        assigned_build_id,
        priority,
        fairness_key,
        quota_key,
    ) = columns;
    let retry_of = retry_of
        .map(|id| {
            id.parse()
                .map_err(|_| SqliteError::corrupt("retry_of_exec_id"))
        })
        .transpose()?;
    Ok(RunConfig {
        execution_timeout_ms,
        deadline_at,
        start_at,
        attempt: u32::try_from(attempt).unwrap_or(1).max(1),
        retry_policy_json,
        retry_of,
        local_retry_at,
        sla_ms,
        sla_deadline_at,
        tenant,
        chain_execution_timeout_ms,
        chain_deadline_at,
        queue_name: Some(queue_name),
        build: RunBuild::Kept(assigned_build_id),
        priority,
        fairness_key: autumn_harvest::queue_fairness::fairness_key_for(
            fairness_key.as_deref(),
            quota_key.as_deref(),
        ),
    })
}

/// The stored [`RunConfig`] of `exec_id` (issue #2029).
pub fn run_config(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<RunConfig> {
    let row = conn
        .prepare_cached(
            "SELECT execution_timeout_ms, deadline_at, start_at, workflow_attempt, \
             retry_policy_json, retry_of_exec_id, local_retry_at, sla_ms, sla_deadline_at, \
             tenant, chain_execution_timeout_ms, chain_deadline_at, queue_name, \
             assigned_build_id, priority, fairness_key, quota_key \
             FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |r| {
            Ok((
                r.get::<_, Option<i64>>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, Option<i64>>(7)?,
                r.get::<_, Option<i64>>(8)?,
                r.get::<_, Option<String>>(9)?,
                r.get::<_, Option<i64>>(10)?,
                r.get::<_, Option<i64>>(11)?,
                r.get::<_, String>(12)?,
                r.get::<_, Option<String>>(13)?,
                r.get::<_, i32>(14)?,
                r.get::<_, Option<String>>(15)?,
                r.get::<_, Option<String>>(16)?,
            ))
        })
        .optional()?
        .ok_or(SqliteError::ExecutionNotFound(exec_id))?;
    run_config_of(row)
}

/// The verified tenant of `exec_id` (issue #1977). `None` = no tenant.
///
/// An unknown id is [`SqliteError::ExecutionNotFound`].
pub fn run_tenant(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<Option<String>> {
    conn.prepare_cached("SELECT tenant FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec_id.to_string()], |r| {
            r.get::<_, Option<String>>(0)
        })
        .optional()?
        .ok_or(SqliteError::ExecutionNotFound(exec_id))
}

/// Whether a live or terminal run of the key `(workflow_name, workflow_id)`
/// has a tenant other than `tenant` (issue #1977).
///
/// A sealed run is out of the reuse set, so it never counts. A run with no
/// tenant counts as another tenant, as on Postgres.
pub fn other_tenant_holds_key(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
    tenant: &str,
) -> SqliteResult<bool> {
    let found = conn
        .prepare_cached(
            "SELECT 1 FROM harvest_executions \
             WHERE workflow_name = ?1 AND workflow_id = ?2 \
               AND state NOT IN ('CONTINUED_AS_NEW','TERMINATED') \
               AND (tenant IS NULL OR tenant <> ?3) \
             LIMIT 1",
        )?
        .query_row(params![workflow_name, workflow_id, tenant], |_| Ok(()))
        .optional()?;
    Ok(found.is_some())
}

/// Park `exec_id` until the local-activity backoff ends at `at` (issue
/// #2029).
pub fn set_local_retry_at(conn: &Connection, exec_id: ExecutionId, at: i64) -> SqliteResult<()> {
    conn.prepare_cached("UPDATE harvest_executions SET local_retry_at = ?2 WHERE exec_id = ?1")?
        .execute(params![exec_id.to_string(), at])?;
    Ok(())
}

/// One replay divergence that blocks a run, as the Postgres worker records it.
#[derive(Debug, Clone, Copy)]
pub struct NdBlock<'a> {
    /// The divergence error of the cycle. The row stores it as the reason.
    pub reason: &'a str,
    /// The diagnostic that the search attributes get.
    pub details: &'a autumn_harvest::error::NonDeterministicDetails,
    /// The end of the cycle in epoch milliseconds.
    pub at_ms: i64,
}

/// Block the `RUNNING` run `exec_id` on a replay divergence.
///
/// One write stamps `nd_blocked_at`, stores the reason and adds one to
/// `nd_block_count`. It sets `local_retry_at` to the end of the backoff, so
/// no cycle runs before it. The shared backoff rule reads the count before
/// this block. The search attributes get the diagnostic. The state and the
/// history do not change.
///
/// Returns the backoff, or `None` when the run is not `RUNNING`.
///
/// # Errors
///
/// Returns a persistence error.
pub fn block_for_non_determinism(
    conn: &Connection,
    exec_id: ExecutionId,
    block: NdBlock<'_>,
) -> SqliteResult<Option<std::time::Duration>> {
    let count: Option<i32> = conn
        .prepare_cached(
            "SELECT nd_block_count FROM harvest_executions \
             WHERE exec_id = ?1 AND state = 'RUNNING'",
        )?
        .query_row(params![exec_id.to_string()], |row| row.get(0))
        .optional()?;
    let Some(count) = count else {
        return Ok(None);
    };
    let backoff = autumn_harvest::nd_block::backoff_jittered(
        count,
        autumn_harvest::nd_block::execution_stream_seed(exec_id.as_uuid()),
    );
    let backoff_ms = i64::try_from(backoff.as_millis()).unwrap_or(i64::MAX);
    conn.prepare_cached(
        "UPDATE harvest_executions SET nd_blocked_at = ?2, nd_block_reason = ?3, \
           nd_block_count = nd_block_count + 1, local_retry_at = ?4 \
         WHERE exec_id = ?1 AND state = 'RUNNING'",
    )?
    .execute(params![
        exec_id.to_string(),
        block.at_ms.saturating_mul(1_000),
        block.reason,
        block.at_ms.saturating_add(backoff_ms)
    ])?;
    upsert_search_attrs(
        conn,
        exec_id,
        &autumn_harvest::nd_block::search_attrs_patch(block.details),
    )?;
    Ok(Some(backoff))
}

/// Clear the block of `exec_id` and its search-attrs diagnostic.
///
/// A row that is not blocked keeps its search attributes. An old row can
/// hold a business attribute under a key that the diagnostic now uses.
///
/// # Errors
///
/// Returns a persistence error.
pub fn clear_nd_block(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<()> {
    let cleared = conn
        .prepare_cached(
            "UPDATE harvest_executions SET nd_blocked_at = NULL, nd_block_reason = NULL, \
               nd_block_count = 0 \
             WHERE exec_id = ?1 AND nd_blocked_at IS NOT NULL",
        )?
        .execute(params![exec_id.to_string()])?;
    if cleared > 0 {
        upsert_search_attrs(
            conn,
            exec_id,
            &autumn_harvest::nd_block::search_attrs_clear_patch(),
        )?;
    }
    Ok(())
}

/// The parent of `exec_id` and the stored close policy, if `exec_id` is a child.
pub fn parent_link(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<Option<(ExecutionId, Option<String>)>> {
    let row: Option<(Option<String>, Option<String>)> = conn
        .prepare_cached(
            "SELECT parent_exec_id, parent_close_policy FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?;
    match row {
        Some((Some(parent), policy)) => {
            let parent = parent
                .parse()
                .map_err(|_| SqliteError::corrupt("parent_exec_id"))?;
            Ok(Some((parent, policy)))
        }
        _ => Ok(None),
    }
}

/// The live detached children of `parent` with their close policies. A
/// `PAUSED` child is live, as on Postgres.
pub fn running_detached_children(
    conn: &Connection,
    parent: ExecutionId,
) -> SqliteResult<Vec<(ExecutionId, String)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id, parent_close_policy FROM harvest_executions \
         WHERE parent_exec_id = ?1 AND parent_close_policy IS NOT NULL \
           AND state IN ('RUNNING', 'PAUSED') \
         ORDER BY rowid",
    )?;
    let rows = stmt.query_map(params![parent.to_string()], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?;
    let mut out = Vec::new();
    for r in rows {
        let (exec, policy) = r?;
        let exec = exec.parse().map_err(|_| SqliteError::corrupt("exec_id"))?;
        out.push((exec, policy));
    }
    Ok(out)
}

pub fn execution_exists(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<bool> {
    let found: Option<i64> = conn
        .prepare_cached("SELECT 1 FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec_id.to_string()], |row| row.get(0))
        .optional()?;
    Ok(found.is_some())
}

pub fn execution_input(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<Value> {
    let raw: String = conn
        .prepare_cached(
            "SELECT harvest_decode_column(input_json) FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?;
    Ok(serde_json::from_str(&raw)?)
}

/// The stored text of the input cell of `exec_id`, as the file holds it.
///
/// A codec envelope stays an envelope. A caller with no codec function
/// decodes it with `codec::decode_stored_column`.
pub fn stored_execution_input(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<String> {
    Ok(conn
        .prepare_cached("SELECT input_json FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?)
}

/// The stored state of `exec_id`.
///
/// An unknown id is [`SqliteError::ExecutionNotFound`], not a bare
/// `QueryReturnedNoRows` (issue #1735). One query does the lookup and the
/// existence check.
pub fn execution_state(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<String> {
    conn.prepare_cached("SELECT state FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec_id.to_string()], |row| row.get(0))
        .optional()?
        .ok_or(SqliteError::ExecutionNotFound(exec_id))
}

pub fn execution_output(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<Option<Value>> {
    let raw: Option<String> = conn
        .prepare_cached(
            "SELECT harvest_decode_column(output_json) FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?;
    match raw {
        Some(s) => Ok(Some(serde_json::from_str(&s)?)),
        None => Ok(None),
    }
}

pub fn execution_error(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<Option<String>> {
    Ok(conn
        .prepare_cached("SELECT error FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?)
}

pub fn workflow_name_of(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<String> {
    Ok(conn
        .prepare_cached("SELECT workflow_name FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?)
}

/// The workflow type and the queue of `exec_id`. A workflow metric names
/// both, as on Postgres.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if the read fails, or for an unknown id.
pub fn name_and_queue_of(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<(String, String)> {
    Ok(conn
        .prepare_cached(
            "SELECT workflow_name, queue_name FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?)
}

/// The run-scoped business `workflow_id` recorded at start (issue #698).
///
/// Each drive cycle reads it again and passes it into the [`WorkflowContext`]. So
/// `ctx.info().workflow_id` is stable across replays and never empty. Without a
/// business id from the caller, it is the `exec_id` string form.
pub fn workflow_id_of(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<String> {
    Ok(conn
        .prepare_cached("SELECT workflow_id FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?)
}

/// One running run, as a driver pass orders it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DriveRow {
    /// The run.
    pub exec_id: ExecutionId,
    /// The claim priority: the highest priority of a `PENDING` task of the
    /// run, else the start priority of the run.
    pub priority: i32,
    /// The queue of the next `PENDING` task of the run, else the queue of
    /// the run.
    pub queue_name: String,
    /// The resolved fairness key of the run. The default key is empty.
    pub fairness_key: String,
}

/// Every non-terminal (`RUNNING`) execution, in start order.
///
/// The priority and the queue of a run come from its next due task at
/// `now_ms`, the one that its claim takes first. A task that waits for its
/// `run_at` does not count. A run with no due task has its own priority
/// and queue.
///
/// The row order is the start order, so it breaks each tie of the claim
/// order. [`crate::drive_order::DriveOrder`] orders the rows for a pass.
pub fn drive_rows(conn: &Connection, now_ms: i64) -> SqliteResult<Vec<DriveRow>> {
    let mut stmt = conn.prepare_cached(
        "SELECT e.exec_id, COALESCE(n.priority, e.priority), COALESCE(n.queue, e.queue_name), \
                e.fairness_key, e.quota_key \
         FROM harvest_executions e \
         LEFT JOIN harvest_tasks n ON n.task_id = ( \
             SELECT t.task_id FROM harvest_tasks t \
              WHERE t.exec_id = e.exec_id AND t.state = 'PENDING' AND t.run_at <= ?1 \
              ORDER BY t.seq LIMIT 1) \
         WHERE e.state = 'RUNNING' ORDER BY e.rowid",
    )?;
    let rows = stmt.query_map([now_ms], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i32>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, Option<String>>(4)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (exec, priority, queue_name, key, quota) = row?;
        out.push(DriveRow {
            exec_id: exec.parse().map_err(|_| SqliteError::corrupt("exec_id"))?,
            priority,
            queue_name,
            fairness_key: autumn_harvest::queue_fairness::fairness_key_for(
                key.as_deref(),
                quota.as_deref(),
            )
            .unwrap_or_default(),
        });
    }
    Ok(out)
}

/// The single ACTIVE (non-sealed, non-terminal-sealed) execution for a
/// `(workflow_name, workflow_id)` key, if one exists — the reuse-policy lookup
/// (issue #1068). Returns `(exec_id, state)` where `state` is `RUNNING`,
/// `COMPLETED`, or `FAILED`.
///
/// A prior in a SEALED state (`CONTINUED_AS_NEW`/`TERMINATED`) is EXCLUDED from
/// the reuse decision. A replaced run leaves the active set, and a new start can
/// take the key. This mirrors the Postgres core's uniqueness index, which excludes
/// those sealed states. The single-writer contract guarantees at most one active row
/// per key. `ORDER BY rowid DESC LIMIT 1` is a defensive tie-break for older data.
/// It prefers the newest active row when a pre-#1068 database holds duplicates.
///
/// **Legacy-duplicate reconciliation (pre-#1068 data only).** Since the reuse
/// matrix, at most one active row per key is ever created. So the newest-only
/// lookup is exact for every start. The pre-#1068 always-fresh behavior could
/// leave MULTIPLE active rows for a reused id. The four policies reconcile that
/// legacy state differently:
/// - **`TerminateIfRunning`** is the ONLY policy that fully reconciles it. It
///   seals EVERY active row for the key through [`find_active_executions_by_key`],
///   so no legacy duplicate survives (issue #1080). It does NOT use this
///   newest-only accessor.
/// - **`AllowDuplicateFailedOnly`** deliberately does not disturb a running run, so
///   a legacy RUNNING duplicate persists under it. That fits its "replace a
///   FAILED or `CANCELLED` run" contract.
/// - **`AllowDuplicate` / `RejectDuplicate`** never replace, so any legacy
///   duplicates simply persist (they attach to / reject against the newest active
///   row this returns).
pub fn find_active_execution_by_key(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
) -> SqliteResult<Option<(ExecutionId, String)>> {
    let row = conn
        .prepare_cached(
            "SELECT exec_id, state FROM harvest_executions \
             WHERE workflow_name = ?1 AND workflow_id = ?2 \
               AND state NOT IN ('CONTINUED_AS_NEW','TERMINATED') \
             ORDER BY rowid DESC LIMIT 1",
        )?
        .query_row(params![workflow_name, workflow_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .optional()?;
    match row {
        None => Ok(None),
        Some((exec_str, state)) => {
            let exec = exec_str
                .parse()
                .map_err(|_| SqliteError::corrupt("exec_id"))?;
            Ok(Some((exec, state)))
        }
    }
}

/// The newest execution of a `(workflow_name, workflow_id)` key, in any state
/// (issue #2470).
///
/// A sealed run counts too. The outbox relay of `autumn-harvest-plugin` uses
/// it to start a key at most once. The plain compare lets
/// `idx_harvest_executions_key` answer it.
pub fn newest_execution_by_key(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
) -> SqliteResult<Option<ExecutionId>> {
    conn.prepare_cached(
        "SELECT exec_id FROM harvest_executions \
         WHERE workflow_name = ?1 AND workflow_id = ?2 \
         ORDER BY rowid DESC LIMIT 1",
    )?
    .query_row(params![workflow_name, workflow_id], |r| {
        r.get::<_, String>(0)
    })
    .optional()?
    .map(|exec| exec.parse().map_err(|_| SqliteError::corrupt("exec_id")))
    .transpose()
}

/// EVERY ACTIVE (non-sealed) execution for a `(workflow_name, workflow_id)` key,
/// newest-first: the `TerminateIfRunning` reconciliation lookup (issue #1080).
///
/// The single-row [`find_active_execution_by_key`] returns only the NEWEST active
/// row. That is exact for every start since the reuse matrix, which creates at
/// most one active row per key. A database written by the pre-#1068 always-fresh
/// `start_workflow_with_id` can hold MULTIPLE `RUNNING` rows for one key.
/// `TerminateIfRunning` must seal or cancel EVERY one. Otherwise an older
/// duplicate stays `RUNNING`, and `run_until_idle` keeps driving it after the
/// restart. That defeats the guarantee for upgraded databases. This returns the
/// full active set, with the same sealed-state exclusion, for that arm to iterate.
///
/// `ORDER BY rowid DESC` gives a stable order. The caller seals every row
/// regardless, so the order is not load-bearing.
pub fn find_active_executions_by_key(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
) -> SqliteResult<Vec<(ExecutionId, String)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id, state FROM harvest_executions \
         WHERE workflow_name = ?1 AND workflow_id = ?2 \
           AND state NOT IN ('CONTINUED_AS_NEW','TERMINATED') \
         ORDER BY rowid DESC",
    )?;
    let rows = stmt.query_map(params![workflow_name, workflow_id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?;
    let mut out = Vec::new();
    for r in rows {
        let (exec_str, state) = r?;
        let exec = exec_str
            .parse()
            .map_err(|_| SqliteError::corrupt("exec_id"))?;
        out.push((exec, state));
    }
    Ok(out)
}

/// Transition an execution to a SEALED terminal state (issue #1068). The
/// reuse-policy "replace" cases use it: `AllowDuplicateFailedOnly` over a FAILED
/// or `CANCELLED` prior, and `TerminateIfRunning` over any prior. The seal moves
/// the superseded run out of the active set, so the fresh run gets the
/// `(workflow_name, workflow_id)` slot. `sealed_state` is `CONTINUED_AS_NEW` (mirroring core's `replace_execution`,
/// which seals to `CONTINUED_AS_NEW`).
///
/// Sealing a *terminal* prior, such as a `COMPLETED` run replaced by
/// `TerminateIfRunning`, moves it into a SEALED state. `erase::is_terminal_state`
/// treats that state as terminal. So
/// [`run_until_blocked`](crate::SqliteRuntime::run_until_blocked) no longer resumes
/// the prior's `exec_id`. It short-circuits to a non-resumable terminal outcome.
/// Core's `replace_execution` also seals the superseded run out of the resumable
/// set. The pure [`outcome`](crate::SqliteRuntime::outcome) accessor reports a
/// sealed run as [`ExecutionOutcome::Terminated`](crate::ExecutionOutcome::Terminated),
/// never `Running` (issue #1080). So a client polling a superseded prior sees it
/// end rather than spin forever.
pub fn seal_execution(
    conn: &Connection,
    exec_id: ExecutionId,
    sealed_state: &str,
) -> SqliteResult<()> {
    conn.prepare_cached(
        // A reuse-policy seal can close a run that already ended. The first
        // close time stands (issue #2027).
        "UPDATE harvest_executions SET state = ?2, closed_at = coalesce(closed_at, ?3) \
         WHERE exec_id = ?1",
    )?
    .execute(params![exec_id.to_string(), sealed_state, now_micros()])?;
    release_run(conn, exec_id)
}

/// Record how the run `exec` started, as Postgres records `start_source`
/// and `start_source_ref`. `source_ref` names the run that `exec` started
/// from, if any.
///
/// # Errors
///
/// Returns a persistence error.
pub fn stamp_start_source(
    conn: &Connection,
    exec: ExecutionId,
    source: &str,
    source_ref: Option<&str>,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET start_source = ?2, start_source_ref = ?3 \
         WHERE exec_id = ?1",
    )?
    .execute(params![exec.to_string(), source, source_ref])?;
    Ok(())
}

/// Copy the start source and its reference of `from` to `to`. A retry
/// keeps both, as the Postgres retry does.
///
/// # Errors
///
/// Returns a persistence error.
pub fn copy_start_source(
    conn: &Connection,
    from: ExecutionId,
    to: ExecutionId,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET (start_source, start_source_ref) = \
           (SELECT start_source, start_source_ref FROM harvest_executions WHERE exec_id = ?1) \
         WHERE exec_id = ?2",
    )?
    .execute(params![from.to_string(), to.to_string()])?;
    Ok(())
}

/// Store a cooperative cancel request on a `RUNNING` row (issue #2021).
///
/// The first request wins. A repeat call changes nothing. The row also keeps
/// the history length at the request, which bounds the cleanup.
pub fn request_cancel(conn: &Connection, exec_id: ExecutionId, reason: &str) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET cancel_reason = ?2, cancel_from_seq = \
           (SELECT COALESCE(MAX(seq) + 1, 0) FROM harvest_events WHERE exec_id = ?1) \
         WHERE exec_id = ?1 AND state = 'RUNNING' AND cancel_reason IS NULL",
    )?
    .execute(params![exec_id.to_string(), reason])?;
    Ok(())
}

/// The stored cooperative cancel request of `exec_id`, if any (issue #2021):
/// the reason and the history length at the request. It is pending only while
/// the row is `RUNNING`.
pub fn cancel_request(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<Option<(String, usize)>> {
    let (reason, from): (Option<String>, Option<i64>) = conn
        .prepare_cached(
            "SELECT cancel_reason, cancel_from_seq FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    Ok(reason.map(|reason| (reason, cancel_from_seq(from))))
}

/// Put `exec_id` in a terminal `state` with `reason` as its error (issue
/// #2021). The cancel and terminate paths use it.
pub fn set_terminal_with_reason(
    conn: &Connection,
    exec_id: ExecutionId,
    state: &str,
    reason: &str,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET state = ?2, error = ?3, closed_at = ?4 \
         WHERE exec_id = ?1",
    )?
    .execute(params![exec_id.to_string(), state, reason, now_micros()])?;
    release_run(conn, exec_id)
}

pub fn set_completed(conn: &Connection, exec_id: ExecutionId, output: &Value) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET state = 'COMPLETED', \
           output_json = harvest_encode_column(?2), closed_at = ?3 \
         WHERE exec_id = ?1",
    )?
    .execute(params![
        exec_id.to_string(),
        serde_json::to_string(output)?,
        now_micros()
    ])?;
    // A completed or failed run keeps no block, as on Postgres.
    clear_nd_block(conn, exec_id)?;
    release_run(conn, exec_id)
}

/// Move a run to `CANCELLED` and store the reason in `error` (issue #2026).
///
/// It records the close time and releases the run's mutex locks and waits,
/// as every terminal setter does (issues #2027 and #2029).
pub fn set_cancelled(conn: &Connection, exec_id: ExecutionId, reason: &str) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET state = 'CANCELLED', output_json = NULL, error = ?2, \
           closed_at = ?3 \
         WHERE exec_id = ?1",
    )?
    .execute(params![exec_id.to_string(), reason, now_micros()])?;
    release_run(conn, exec_id)
}

pub fn set_failed(conn: &Connection, exec_id: ExecutionId, error: &str) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET state = 'FAILED', error = ?2, closed_at = ?3 \
         WHERE exec_id = ?1",
    )?
    .execute(params![exec_id.to_string(), error, now_micros()])?;
    clear_nd_block(conn, exec_id)?;
    release_run(conn, exec_id)
}

/// Release what a run holds once it ends, in the caller's transaction. Each
/// terminal setter calls it. A paused run loses its pause record, as on
/// Postgres. The run gives up its mutex locks and waits, and
/// each `PENDING` external activity token of the run becomes `CANCELLED`.
/// Each `ACTIVE` session of the run breaks.
///
/// The break time is the wall clock, as the terminal timestamps of this
/// module are. It is audit data only. No gate and no slot count reads it.
pub fn release_run(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<()> {
    crate::pause::clear(conn, exec_id)?;
    crate::mutex::release_all(conn, exec_id)?;
    crate::external_task::cancel_pending(conn, exec_id)?;
    crate::session::end_run(conn, exec_id, jiff::Timestamp::now().as_millisecond())
}

/// The wall clock in epoch microseconds. A terminal write stores it as
/// `closed_at` (issue #2027).
fn now_micros() -> i64 {
    jiff::Timestamp::now().as_microsecond()
}

/// The caller fields that a new run stores beside its start time.
#[derive(Debug, Clone, Copy, Default)]
pub struct StartFields<'a> {
    /// The memo (issue #2027).
    pub memo: Option<&'a Value>,
    /// The search attributes (issue #2027).
    pub search_attrs: Option<&'a serde_json::Map<String, Value>>,
    /// The per-run completion-callback targets, as the start request gave
    /// them.
    pub completion_callbacks: Option<&'a Value>,
    /// The ambient context headers. `None` stores no headers.
    pub context_headers: Option<&'a HashMap<String, String>>,
}

/// Store the start time and the caller fields of a new run.
pub fn set_start_fields(
    conn: &Connection,
    exec_id: ExecutionId,
    started_at: i64,
    fields: StartFields<'_>,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET started_at = ?2, memo = harvest_encode_column(?3), \
         search_attrs = ?4, completion_callbacks = ?5, \
         context_headers = harvest_encode_column(?6) WHERE exec_id = ?1",
    )?
    .execute(params![
        exec_id.to_string(),
        started_at,
        fields.memo.map(serde_json::to_string).transpose()?,
        fields.search_attrs.map(serde_json::to_string).transpose()?,
        fields
            .completion_callbacks
            .map(serde_json::to_string)
            .transpose()?,
        fields
            .context_headers
            .map(serde_json::to_string)
            .transpose()?
    ])?;
    Ok(())
}

/// Copy the fields a successor inherits from `from` to `to`.
///
/// They are the memo and the search attributes (issue #2027), and the
/// schedule (issue #2031) with its origin and slot. They are also the
/// concurrency and quota keys, the completion-callback targets and the
/// context headers. A continue-as-new and a workflow
/// retry are the same logical run, as on Postgres.
///
/// The successor is a new write, so the memo takes the shared copy rule of
/// Postgres. A clear legacy memo is encoded, and an encoded memo is wrapped
/// once.
pub fn copy_inherited_fields(
    conn: &Connection,
    from: ExecutionId,
    to: ExecutionId,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET \
           (memo, search_attrs, schedule_name, concurrency_key, quota_key, \
            schedule_origin, scheduled_for, completion_callbacks, context_headers) = \
           (SELECT harvest_recode_column(memo), search_attrs, schedule_name, concurrency_key, \
                   quota_key, schedule_origin, scheduled_for, completion_callbacks, \
                   context_headers \
              FROM harvest_executions WHERE exec_id = ?1) \
         WHERE exec_id = ?2",
    )?
    .execute(params![from.to_string(), to.to_string()])?;
    Ok(())
}

/// Mark `exec_id` as a run of the schedule `schedule`, started by `origin`
/// for the slot `scheduled_for`, in epoch microseconds.
///
/// The origin is `scheduled`, `backfill` or `manual_trigger`, as on
/// Postgres. A manual trigger has no slot.
pub fn set_schedule_run(
    conn: &Connection,
    exec_id: ExecutionId,
    schedule: &str,
    origin: &str,
    scheduled_for: Option<i64>,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET schedule_name = ?2, schedule_origin = ?3, \
           scheduled_for = ?4 WHERE exec_id = ?1",
    )?
    .execute(params![
        exec_id.to_string(),
        schedule,
        origin,
        scheduled_for
    ])?;
    Ok(())
}

/// Mark `exec_id` as a run of the schedule `workflow_name` (issue #2031).
pub fn set_schedule_name(
    conn: &Connection,
    exec_id: ExecutionId,
    workflow_name: &str,
) -> SqliteResult<()> {
    conn.prepare_cached("UPDATE harvest_executions SET schedule_name = ?2 WHERE exec_id = ?1")?
        .execute(params![exec_id.to_string(), workflow_name])?;
    Ok(())
}

/// Merge one `UpsertSearchAttributes` patch into the stored object (issue
/// #2027). `Some` sets a key and `None` removes it, as on Postgres.
///
/// A stored value that is not a readable JSON object is replaced, as the
/// Postgres merge replaces a base that is not an object. The result is always
/// an object, never NULL.
pub fn upsert_search_attrs(
    conn: &Connection,
    exec_id: ExecutionId,
    patch: &std::collections::HashMap<String, Option<Value>>,
) -> SqliteResult<()> {
    let stored: Option<Vec<u8>> = conn
        .prepare_cached(
            "SELECT CASE WHEN typeof(search_attrs) = 'text' \
                    THEN cast(search_attrs as blob) END \
             FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |row| row.get(0))
        .optional()?
        .ok_or(SqliteError::ExecutionNotFound(exec_id))?;
    let mut merged = match stored.and_then(|bytes| serde_json::from_slice(&bytes).ok()) {
        Some(Value::Object(map)) => map,
        _ => serde_json::Map::new(),
    };
    // The patch is a map, so its order is arbitrary. Each key appears once,
    // so the order does not change the result.
    for (key, value) in patch {
        match value {
            Some(value) => {
                merged.insert(key.clone(), value.clone());
            }
            None => {
                merged.remove(key);
            }
        }
    }
    conn.prepare_cached("UPDATE harvest_executions SET search_attrs = ?2 WHERE exec_id = ?1")?
        .execute(params![
            exec_id.to_string(),
            serde_json::to_string(&merged)?
        ])?;
    Ok(())
}

// ── Event log ────────────────────────────────────────────────────────────────

/// The stored size in bytes of one `harvest_events` row.
///
/// The column holds the text that the codec function wrote, so the size is
/// the size of the encoded event. With no argument the expression names
/// `event_json`. With an alias `$t` it names `$t.event_json`.
///
/// The history cache, the history caps, the quota and the usage report all
/// sum this one expression. So they cannot disagree about the size of a run.
macro_rules! stored_bytes_sql {
    () => {
        "length(CAST(event_json AS BLOB))"
    };
    ($t:literal) => {
        concat!("length(CAST(", $t, ".event_json AS BLOB))")
    };
}
pub(crate) use stored_bytes_sql;

/// The stored size of a history up to one row.
///
/// `next_seq` is one past the last stored `seq`, or zero for an empty
/// history. `bytes` is the sum of [`stored_bytes_sql`] over the rows below
/// `next_seq`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoredMark {
    /// One past the last stored `seq`.
    pub next_seq: i64,
    /// The stored bytes of the rows below `next_seq`.
    pub bytes: u64,
}

/// The stored rows of `exec_id` from `from_seq` on.
///
/// It returns one past the last `seq` at or after `from_seq`, or `from_seq`
/// when there is no such row. It also returns the stored bytes of the rows
/// in `from_seq..below_seq`. Call it in a transaction to see the rows that
/// the transaction appended.
///
/// The statement reads only the rows at or after `from_seq`, through the
/// primary key. So a check after a decision reads the new rows, not the
/// whole history.
pub fn stored_tail(
    conn: &Connection,
    exec_id: ExecutionId,
    from_seq: i64,
    below_seq: i64,
) -> SqliteResult<(i64, u64)> {
    let (max, bytes): (Option<i64>, i64) = conn
        .prepare_cached(concat!(
            "SELECT MAX(seq), COALESCE(SUM(CASE WHEN seq < ?3 THEN ",
            stored_bytes_sql!(),
            " END), 0) FROM harvest_events WHERE exec_id = ?1 AND seq >= ?2"
        ))?
        .query_row(params![exec_id.to_string(), from_seq, below_seq], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    let next_seq = max.map_or(from_seq, |m| m.saturating_add(1));
    Ok((next_seq, u64::try_from(bytes).unwrap_or_default()))
}

/// The [`StoredMark`] of the whole stored history of `exec_id`.
///
/// It reads no event as a value, so it costs no decode.
pub fn stored_mark(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<StoredMark> {
    let (next_seq, bytes) = stored_tail(conn, exec_id, 0, i64::MAX)?;
    Ok(StoredMark { next_seq, bytes })
}

pub fn next_seq(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<i64> {
    let max: Option<i64> = conn
        .prepare_cached("SELECT MAX(seq) FROM harvest_events WHERE exec_id = ?1")?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?;
    Ok(max.map_or(0, |m| m + 1))
}

/// Append one event to the canonical, replayable history.
pub fn append_event(
    conn: &Connection,
    exec_id: ExecutionId,
    event: &WorkflowEvent,
) -> SqliteResult<()> {
    append_event_seq(conn, exec_id, event).map(|_| ())
}

/// [`append_event`], and return the `seq` of the new event. The LLM ledger
/// keys its rows by it (issue #2275).
pub fn append_event_seq(
    conn: &Connection,
    exec_id: ExecutionId,
    event: &WorkflowEvent,
) -> SqliteResult<i64> {
    let seq = next_seq(conn, exec_id)?;
    // The codec function encodes each payload field, then moves each field
    // over the offload threshold to the payload store.
    conn.prepare_cached(
        "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
         VALUES (?1, ?2, harvest_encode_event(?3), ?4)",
    )?
    .execute(params![
        exec_id.to_string(),
        seq,
        serde_json::to_string(event)?,
        now_micros()
    ])?;
    Ok(seq)
}

/// [`append_event_seq`], but each payload field stays inline at any size.
///
/// The result writer records a reference that is already out of line. The
/// Postgres worker skips the offload of that event in the same way.
pub fn append_event_seq_inline(
    conn: &Connection,
    exec_id: ExecutionId,
    event: &WorkflowEvent,
) -> SqliteResult<i64> {
    let seq = next_seq(conn, exec_id)?;
    conn.prepare_cached(
        "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
         VALUES (?1, ?2, harvest_encode_event_inline(?3), ?4)",
    )?
    .execute(params![
        exec_id.to_string(),
        seq,
        serde_json::to_string(event)?,
        now_micros()
    ])?;
    Ok(seq)
}

/// Load the full ordered history — the exact `Vec<WorkflowEvent>` handed to
/// [`run_workflow`](autumn_harvest::run_workflow).
pub fn load_history(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<Vec<WorkflowEvent>> {
    Ok(load_history_sized(conn, exec_id)?.0)
}

/// Load the full ordered history and its [`StoredMark`].
///
/// The mark sums [`stored_bytes_sql`] over the rows that the load reads.
/// The byte cap reads it, so the load costs no second scan.
///
/// The codec function decodes each payload field. The mark still counts
/// the stored, encoded text.
pub fn load_history_sized(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<(Vec<WorkflowEvent>, StoredMark)> {
    let mut stmt = conn.prepare_cached(concat!(
        "SELECT seq, harvest_decode_event(event_json), ",
        stored_bytes_sql!(),
        " FROM harvest_events WHERE exec_id = ?1 ORDER BY seq"
    ))?;
    let rows = stmt.query_map(params![exec_id.to_string()], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
        ))
    })?;
    let mut out = Vec::new();
    let mut mark = StoredMark::default();
    for r in rows {
        let (seq, json, stored) = r?;
        mark.bytes = mark
            .bytes
            .saturating_add(u64::try_from(stored).unwrap_or_default());
        mark.next_seq = seq.saturating_add(1);
        out.push(serde_json::from_str(&json)?);
    }
    Ok((out, mark))
}

/// Load the full ordered history, decoded under `codecs`.
///
/// The decode runs here, not in a codec function. So the load also serves
/// a connection that an embedder opens.
pub fn load_history_with_codecs(
    conn: &Connection,
    exec_id: ExecutionId,
    codecs: &autumn_harvest::payload_codec::PayloadCodecs,
) -> SqliteResult<Vec<WorkflowEvent>> {
    let mut stmt = conn
        .prepare_cached("SELECT event_json FROM harvest_events WHERE exec_id = ?1 ORDER BY seq")?;
    let rows = stmt.query_map(params![exec_id.to_string()], |row| row.get::<_, String>(0))?;
    rows.map(|row| crate::codec::decode_stored(codecs, &row?))
        .collect()
}

/// The successor that `exec_id` continued as, if any (issue #2023).
///
/// Only a run that ends with `WorkflowContinuedAsNew` has one. A reuse-policy
/// seal shares the `CONTINUED_AS_NEW` state but writes no such event.
pub fn successor_of(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<Option<ExecutionId>> {
    Ok(match terminal_event(conn, exec_id)? {
        Some(WorkflowEvent::WorkflowContinuedAsNew { new_exec_id, .. }) => Some(new_exec_id),
        _ => None,
    })
}

/// The run that `exec_id` continued as, or the retry that it started, if any
/// (issues #2023 and #2029).
///
/// A run sealed `CONTINUED_AS_NEW` names its successor. A `FAILED` run names
/// its retry. Every other state has none.
pub fn successor(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<Option<ExecutionId>> {
    match execution_state(conn, exec_id)?.as_str() {
        "CONTINUED_AS_NEW" => successor_of(conn, exec_id),
        "FAILED" => retry_of(conn, exec_id),
        _ => Ok(None),
    }
}

/// The retry that the failed `exec_id` started, if any (issue #2029). Only a
/// run that ends with `WorkflowRetryScheduled` has one.
pub fn retry_of(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<Option<ExecutionId>> {
    Ok(match terminal_event(conn, exec_id)? {
        Some(WorkflowEvent::WorkflowRetryScheduled { retry_exec_id, .. }) => Some(retry_exec_id),
        _ => None,
    })
}

/// The read of [`terminal_event`]. Its type list is
/// [`RUN_END_EVENT_TYPES`](autumn_harvest::event::RUN_END_EVENT_TYPES), and a
/// unit test holds the two equal.
const TERMINAL_EVENT_SQL: &str = "SELECT harvest_decode_event(event_json) FROM harvest_events \
     WHERE exec_id = ?1 AND json_extract(event_json, '$.type') IN \
     ('WorkflowCompleted', 'WorkflowFailed', 'WorkflowCancelled', 'WorkflowContinuedAsNew', \
     'WorkflowResetTerminated', 'WorkflowExecutionTimedOut', 'WorkflowRetryScheduled') \
     ORDER BY seq DESC LIMIT 1";

/// The last event of `exec_id` that ends the run, decoded. See
/// [`WorkflowEvent::ends_run`].
///
/// A close appends `ChildWorkflowCascadeApplied` after the terminal, one for
/// each live detached child. So the last row is not always the terminal.
/// The filter reads the `type` key, which the codec and an erasure leave in
/// clear. The scan walks the primary key back from the newest row, and stops
/// at the first match.
pub fn terminal_event(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<Option<WorkflowEvent>> {
    let event: Option<String> = conn
        .prepare_cached(TERMINAL_EVENT_SQL)?
        .query_row(params![exec_id.to_string()], |row| row.get(0))
        .optional()?;
    Ok(event.map(|json| serde_json::from_str(&json)).transpose()?)
}

/// True if history already holds an `ActivityScheduled` for `activity_id`.
///
/// It keeps command application idempotent. A fresh `ScheduleActivity` mints a new
/// id, so this matches only on a defensive re-application of the same cycle.
///
/// The ids are compared as values. A text form of each recorded id would
/// cost one allocation for each event of the history, on each schedule.
pub fn history_has_activity_scheduled(
    events: &[WorkflowEvent],
    activity_id: autumn_harvest::ActivityExecId,
) -> bool {
    events.iter().any(|e| {
        matches!(e, WorkflowEvent::ActivityScheduled { activity_id: id, .. }
            if *id == activity_id)
    })
}

/// The number of currently-*pending* arms of `timer_id` — recorded
/// `TimerStarted(timer_id)` events not yet ended by a `TimerFired` or a
/// `TimerCancelled`.
///
/// A timer id may be RE-ARMED under the same name, as in the poll-loop idiom
/// `loop { ctx.timer("tick", 1).await?; … }`. The core pairs arms per id in FIFO
/// order with a cursor. So arm idempotency must key on OCCURRENCE, not the bare id.
/// A plain "history has a `TimerStarted` for this id" guard matches a PRIOR *fired*
/// arm. It then skips a real re-arm and wedges the run. `> 0` means an unfired arm
/// is already recorded: a replay-cycle re-emit to skip. `== 0` means every prior
/// arm has fired. A `StartTimer` for this id is then a new arm to persist.
///
/// A `TimerCancelled` ends an arm too (issue #2029). A cancellable timer can
/// then release its id to `ctx.timer`. The walk follows history order, and an
/// end with no live arm, such as a cancel after a fire, ends nothing. So the
/// value is never below zero.
pub fn pending_timer_arms(events: &[WorkflowEvent], timer_id: &str) -> i64 {
    let mut pending: i64 = 0;
    for event in events {
        match event {
            WorkflowEvent::TimerStarted { timer_id: id, .. } if id.as_str() == timer_id => {
                pending = pending.saturating_add(1);
            }
            WorkflowEvent::TimerFired { timer_id: id }
            | WorkflowEvent::TimerCancelled { timer_id: id }
                if id.as_str() == timer_id =>
            {
                pending = (pending - 1).max(0);
            }
            _ => {}
        }
    }
    pending
}

// ── Activity attempt audit log ───────────────────────────────────────────────

/// Record one attempt of `name` in the attempt log.
///
/// A success stores its output in the column form of the codecs of `conn`,
/// as the Postgres task row stores an activity result. A failure keeps its
/// error text in clear, as Postgres keeps failure text (issue #1920).
pub fn record_attempt(
    conn: &Connection,
    exec_id: ExecutionId,
    name: &str,
    attempt: u32,
    result: &Result<Value, String>,
) -> SqliteResult<()> {
    let (ok, detail) = match result {
        Ok(v) => (true, serde_json::to_string(v)?),
        Err(e) => (false, e.clone()),
    };
    insert_attempt(conn, exec_id, name, attempt, ok, &detail, ok)
}

/// Record the success of a result writer. Its output is a stored-result
/// reference, which holds no payload. So the row keeps it as it is, as the
/// Postgres finalize keeps the reference.
pub fn record_reference_attempt(
    conn: &Connection,
    exec_id: ExecutionId,
    name: &str,
    attempt: u32,
    reference: &Value,
) -> SqliteResult<()> {
    let detail = serde_json::to_string(reference)?;
    insert_attempt(conn, exec_id, name, attempt, true, &detail, false)
}

/// Insert one attempt row. `encode` wraps `detail` in the column codec.
fn insert_attempt(
    conn: &Connection,
    exec_id: ExecutionId,
    name: &str,
    attempt: u32,
    ok: bool,
    detail: &str,
    encode: bool,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_activity_attempts (exec_id, name, attempt, ok, detail) \
         VALUES (?1, ?2, ?3, ?4, CASE WHEN ?6 THEN harvest_encode_column(?5) ELSE ?5 END)",
    )?
    .execute(params![
        exec_id.to_string(),
        name,
        i64::from(attempt),
        i64::from(ok),
        detail,
        encode
    ])?;
    Ok(())
}

/// The attempts of `name` in `exec`, in record order. Each output is
/// decoded with the codecs of `conn`. A row written in clear reads as it is.
pub fn load_attempts(
    conn: &Connection,
    exec_id: ExecutionId,
    name: &str,
) -> SqliteResult<Vec<ActivityAttempt>> {
    let mut stmt = conn.prepare_cached(
        "SELECT attempt, ok, CASE WHEN ok = 1 THEN harvest_decode_column(detail) ELSE detail END \
         FROM harvest_activity_attempts \
         WHERE exec_id = ?1 AND name = ?2 ORDER BY attempt_seq",
    )?;
    let rows = stmt.query_map(params![exec_id.to_string(), name], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;
    let mut out = Vec::new();
    for r in rows {
        let (attempt, ok, detail) = r?;
        let result = if ok == 1 {
            Ok(serde_json::from_str(&detail)?)
        } else {
            Err(detail)
        };
        out.push(ActivityAttempt {
            attempt: u32::try_from(attempt).unwrap_or(0),
            result,
        });
    }
    Ok(out)
}

// ── Inbound signals ──────────────────────────────────────────────────────────

/// Stage an inbound signal, recording the absolute epoch-millisecond it arrived
/// (`received_at`).
///
/// The cycle-start ingest ([`crate::worker::SignalIngest`]) compares
/// `received_at` with the `fire_at` of a `wait_for_signal_timeout` deadline.
/// So both must use the **same clock**. The public
/// [`send_signal`](crate::SqliteRuntime::send_signal) uses the wall clock, as
/// the wall-clock drivers do. The `*_as_of` seam injects a test epoch, as the
/// `*_as_of` drivers do. Mirrors the Postgres `harvest_signals.received_at`.
///
/// `idempotency_key` is stored as given (issue #2028). The unique index rejects
/// a second row with the same key for `exec_id`.
pub fn stage_signal(
    conn: &Connection,
    exec_id: ExecutionId,
    name: &str,
    payload: &Value,
    received_at: i64,
    idempotency_key: Option<&str>,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_signals \
         (exec_id, name, payload_json, delivered, received_at, idempotency_key) \
         VALUES (?1, ?2, harvest_encode_column(?3), 0, ?4, ?5)",
    )?
    .execute(params![
        exec_id.to_string(),
        name,
        serde_json::to_string(payload)?,
        received_at,
        idempotency_key
    ])?;
    Ok(())
}

/// Whether `exec_id` has a signal row with this key, delivered or not (issue
/// #2028). The unique index serves the probe.
///
/// # Errors
///
/// Returns a persistence error if the query fails.
pub fn has_signal_key(conn: &Connection, exec_id: ExecutionId, key: &str) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM harvest_signals \
         WHERE exec_id = ?1 AND idempotency_key = ?2)",
        )?
        .query_row(params![exec_id.to_string(), key], |r| r.get(0))?)
}

/// The newest run of a `(workflow_name, workflow_id)` chain that holds a
/// signal with this key, in any state (issue #2028).
///
/// A continue-as-new successor and a reuse-policy replacement share the
/// `workflow_id`. So the probe finds a key that an earlier run of the chain
/// holds. It mirrors the Postgres `lookup_idempotent_signal_dedupe`.
///
/// # Errors
///
/// Returns a persistence error if the query fails, or
/// [`SqliteError::Corrupt`] for a bad stored id.
pub fn find_signal_key_in_chain(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
    key: &str,
) -> SqliteResult<Option<ExecutionId>> {
    conn.prepare_cached(
        "SELECT s.exec_id FROM harvest_executions AS e \
         JOIN harvest_signals AS s ON s.exec_id = e.exec_id \
         WHERE e.workflow_name = ?1 AND e.workflow_id = ?2 AND s.idempotency_key = ?3 \
         ORDER BY s.signal_seq DESC LIMIT 1",
    )?
    .query_row(params![workflow_name, workflow_id, key], |r| {
        r.get::<_, String>(0)
    })
    .optional()?
    .map(|id| id.parse().map_err(|_| SqliteError::corrupt("exec_id")))
    .transpose()
}

/// The run that a `(workflow_name, workflow_id)` key names, with its state
/// (issue #2028). A live run, `RUNNING` or `PAUSED`, wins. Otherwise the
/// newest run wins.
///
/// It mirrors the Postgres `resolve_execution_id_by_workflow_id`: active
/// first, else the newest terminal run.
///
/// # Errors
///
/// Returns a persistence error if the query fails, or
/// [`SqliteError::Corrupt`] for a bad stored id.
pub fn resolve_run_by_key(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
) -> SqliteResult<Option<(ExecutionId, String)>> {
    let row = conn
        .prepare_cached(
            "SELECT exec_id, state FROM harvest_executions \
             WHERE workflow_name = ?1 AND workflow_id = ?2 \
             ORDER BY state IN ('RUNNING', 'PAUSED') DESC, rowid DESC LIMIT 1",
        )?
        .query_row(params![workflow_name, workflow_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .optional()?;
    row.map(|(id, state)| {
        id.parse()
            .map(|exec| (exec, state))
            .map_err(|_| SqliteError::corrupt("exec_id"))
    })
    .transpose()
}

/// The run of a `(workflow_name, workflow_id)` key whose history admits
/// `update_id`, and its state.
///
/// A keyed update-with-start reads it before any write. A retry then finds
/// the first admission, as the Postgres dedupe does. The read is cold: only
/// a keyed call runs it.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt-row error for a bad id.
pub fn find_admitted_update(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
    update_id: autumn_harvest::UpdateId,
) -> SqliteResult<Option<(ExecutionId, String)>> {
    let row = conn
        .prepare_cached(
            "SELECT x.exec_id, x.state FROM harvest_events e \
             JOIN harvest_executions x ON x.exec_id = e.exec_id \
             WHERE x.workflow_name = ?1 AND x.workflow_id = ?2 \
               AND json_extract(e.event_json, '$.type') = 'UpdateAdmitted' \
               AND json_extract(e.event_json, '$.data.update_id') = ?3 \
             ORDER BY e.seq DESC LIMIT 1",
        )?
        .query_row(
            params![workflow_name, workflow_id, update_id.to_string()],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    row.map(|(id, state)| {
        id.parse()
            .map(|exec| (exec, state))
            .map_err(|_| SqliteError::corrupt("exec_id"))
    })
    .transpose()
}

/// The deliveries that the history of one run holds from one `seq` on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Deliveries {
    /// The `SignalReceived` events.
    pub signals: u64,
    /// The `UpdateCompleted` and `UpdateFailed` events.
    pub update_results: u64,
}

/// Count the deliveries in the stored history of `exec_id` from `from_seq`
/// on.
///
/// A drive reads it once its cycle ends. The rows from the mark of the
/// cycle on are the rows that the cycle committed. A cycle that rolled back
/// left none. The statement reads only those rows, through the primary key.
///
/// # Errors
///
/// Returns a persistence error.
pub fn deliveries_since(
    conn: &Connection,
    exec_id: ExecutionId,
    from_seq: i64,
) -> SqliteResult<Deliveries> {
    let (signals, update_results) = conn
        .prepare_cached(DELIVERIES_SINCE_SQL)?
        .query_row(params![exec_id.to_string(), from_seq], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
        })?;
    Ok(Deliveries {
        signals: u64::try_from(signals).unwrap_or(0),
        update_results: u64::try_from(update_results).unwrap_or(0),
    })
}

/// The statement of [`deliveries_since`].
const DELIVERIES_SINCE_SQL: &str = "SELECT \
     COALESCE(SUM(json_extract(event_json, '$.type') = 'SignalReceived'), 0), \
     COALESCE(SUM(json_extract(event_json, '$.type') IN ('UpdateCompleted', 'UpdateFailed')), 0) \
     FROM harvest_events WHERE exec_id = ?1 AND seq >= ?2";

/// A staged signal awaiting delivery.
pub struct PendingSignal {
    /// `harvest_signals.signal_seq`. Pass it to [`mark_signal_delivered`].
    pub seq: i64,
    /// The signal name.
    pub name: String,
    /// Absolute epoch-millisecond the signal arrived (`received_at`).
    pub received_at: i64,
    /// Deserialized payload.
    pub payload: Value,
}

/// The arrival-ordered read of [`for_each_pending_signal`]. An index serves the
/// order, so the first row needs no sort of the whole backlog (issue #2020).
pub const PENDING_SIGNALS_SQL: &str = "SELECT signal_seq, name, received_at, \
     harvest_decode_column(payload_json) \
     FROM harvest_signals WHERE exec_id = ?1 AND delivered = 0 \
     ORDER BY received_at, signal_seq";

/// Read the undelivered signals of `exec_id` one at a time, in arrival order.
///
/// The order is `received_at`, then `signal_seq` (issue #1069 P2). Insertion
/// order can differ from arrival order, because `send_signal_as_of` can stage a
/// later arrival first. The signal-or-deadline race (issue #476) must compare
/// the real arrival times. `signal_seq` breaks ties, as on Postgres.
///
/// Each payload is deserialized here. A corrupt row is an error before the
/// caller writes anything, so the row stays staged. The error names the row,
/// so an operator can find it.
///
/// `visit` returns `false` to stop. No row after the stop is read, so a large
/// backlog is never loaded whole.
pub fn for_each_pending_signal(
    conn: &Connection,
    exec_id: ExecutionId,
    mut visit: impl FnMut(PendingSignal) -> SqliteResult<bool>,
) -> SqliteResult<()> {
    let mut stmt = conn.prepare_cached(PENDING_SIGNALS_SQL)?;
    let rows = stmt.query_map(params![exec_id.to_string()], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    for row in rows {
        let (seq, name, received_at, payload) = row?;
        let payload = serde_json::from_str(&payload).map_err(|e| {
            SqliteError::Corrupt(format!(
                "harvest_signals row {seq} ('{name}') of execution {exec_id}: {e}"
            ))
        })?;
        let signal = PendingSignal {
            seq,
            name,
            received_at,
            payload,
        };
        if !visit(signal)? {
            break;
        }
    }
    Ok(())
}

/// Mark a staged signal delivered (consumed). Call only after the matching
/// `SignalReceived` has been appended in the same transaction.
pub fn mark_signal_delivered(conn: &Connection, seq: i64) -> SqliteResult<()> {
    conn.prepare_cached("UPDATE harvest_signals SET delivered = 1 WHERE signal_seq = ?1")?
        .execute(params![seq])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use autumn_harvest::{TimerId, WorkflowEvent};

    /// The drive priority of a run comes from its next due task, the one
    /// that its claim takes. A task that waits for its `run_at` does not
    /// raise the run.
    #[test]
    fn a_task_that_is_not_due_does_not_raise_the_drive_priority() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        crate::schema::migrate(&conn).unwrap();
        let run = |n: u128, priority: i32| {
            let exec = autumn_harvest::ExecutionId::from_uuid(uuid::Uuid::from_u128(n));
            conn.execute(
                "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state, priority) \
                 VALUES (?1, 'w', 'null', 'RUNNING', ?2)",
                rusqlite::params![exec.to_string(), priority],
            )
            .unwrap();
            exec
        };
        let task = |exec: autumn_harvest::ExecutionId,
                    seq: i64,
                    priority: i32,
                    queue: &str,
                    run_at: i64| {
            conn.execute(
                "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
                 state, attempt, run_at, seq, scheduled_at, priority) \
                 VALUES (?1, ?2, ?1, 'a', 'null', ?3, 'PENDING', 0, ?4, ?5, 0, ?6)",
                rusqlite::params![format!("{exec}-{seq}"), exec.to_string(), queue, run_at, seq, priority],
            )
            .unwrap();
        };
        let a = run(1, 0);
        task(a, 1, 10, "high", 5_000);
        task(a, 2, -10, "low", 0);
        let b = run(2, 0);
        task(b, 3, 0, "mid", 0);
        let c = run(3, 7);

        let rows = super::drive_rows(&conn, 1_000).unwrap();
        let seen: Vec<_> = rows
            .iter()
            .map(|row| (row.exec_id, row.priority, row.queue_name.as_str()))
            .collect();
        assert_eq!(seen, [(a, -10, "low"), (b, 0, "mid"), (c, 7, "default")]);

        let later = super::drive_rows(&conn, 5_000).unwrap();
        assert_eq!(
            (later[0].priority, later[0].queue_name.as_str()),
            (10, "high")
        );
    }

    use super::pending_timer_arms;

    fn started() -> WorkflowEvent {
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("x".to_string()),
            duration_secs: 5,
        }
    }

    fn fired() -> WorkflowEvent {
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("x".to_string()),
        }
    }

    fn cancelled() -> WorkflowEvent {
        WorkflowEvent::TimerCancelled {
            timer_id: TimerId::new("x".to_string()),
        }
    }

    // Issue #2029: a cancel after a fire ends no arm, so a later arm stays
    // pending and a replay does not arm it again.
    #[test]
    fn a_cancel_after_a_fire_ends_no_arm() {
        let history = [started(), fired(), cancelled(), started()];
        assert_eq!(pending_timer_arms(&history, "x"), 1);
    }

    #[test]
    fn a_cancel_ends_a_live_arm_and_never_goes_below_zero() {
        assert_eq!(pending_timer_arms(&[started(), cancelled()], "x"), 0);
        assert_eq!(pending_timer_arms(&[cancelled(), cancelled()], "x"), 0);
        assert_eq!(
            pending_timer_arms(&[started(), cancelled(), started()], "x"),
            1
        );
    }

    /// The terminal read skips the cascade records that a close appends
    /// after the terminal, and its type list is the core list.
    #[test]
    fn terminal_event_skips_trailing_cascade_events() {
        use autumn_harvest::ExecutionId;
        use autumn_harvest::event::RUN_END_EVENT_TYPES;
        use autumn_harvest::types::ParentClosePolicy;
        use serde_json::json;

        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        crate::codec::install_identity(&conn).unwrap();
        let exec = ExecutionId::new();
        super::insert_execution(&conn, exec, "wf", "order-1", &json!(1)).unwrap();
        assert!(super::terminal_event(&conn, exec).unwrap().is_none());

        super::append_event(&conn, exec, &started()).unwrap();
        assert!(
            super::terminal_event(&conn, exec).unwrap().is_none(),
            "a live run has no terminal"
        );
        let completed = WorkflowEvent::WorkflowCompleted {
            output: json!({ "done": 1 }),
        };
        super::append_event(&conn, exec, &completed).unwrap();
        for policy in [
            ParentClosePolicy::RequestCancel,
            ParentClosePolicy::Terminate,
        ] {
            super::append_event(
                &conn,
                exec,
                &WorkflowEvent::ChildWorkflowCascadeApplied {
                    child_id: ExecutionId::new(),
                    policy,
                    action: "request_cancel".to_string(),
                },
            )
            .unwrap();
        }
        let terminal = super::terminal_event(&conn, exec).unwrap();
        assert!(
            matches!(
                &terminal,
                Some(WorkflowEvent::WorkflowCompleted { output }) if *output == json!({ "done": 1 })
            ),
            "{terminal:?}"
        );

        let listed = RUN_END_EVENT_TYPES
            .iter()
            .map(|name| format!("'{name}'"))
            .collect::<Vec<_>>()
            .join(", ");
        assert!(
            super::TERMINAL_EVENT_SQL.contains(&format!("IN ({listed})")),
            "the SQL list matches the core list: {}",
            super::TERMINAL_EVENT_SQL
        );

        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {}", super::TERMINAL_EVENT_SQL))
            .unwrap()
            .query_map([exec.to_string()], |row| row.get::<_, String>(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            plan,
            ["SEARCH harvest_events USING INDEX sqlite_autoindex_harvest_events_1 (exec_id=?)"],
            "the read walks the key of the run, with no sort"
        );
    }

    /// The one cycle read returns what the separate lookups return.
    #[test]
    fn the_cycle_row_matches_the_separate_lookups() {
        use autumn_harvest::ExecutionId;
        use serde_json::json;

        use super::RunConfig;
        use crate::error::SqliteError;

        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        crate::codec::install_identity(&conn).unwrap();
        let parent = ExecutionId::new();
        let child = ExecutionId::new();
        let config = RunConfig {
            execution_timeout_ms: Some(5_000),
            deadline_at: Some(9_000),
            start_at: Some(4_000),
            attempt: 2,
            retry_policy_json: Some("{}".to_string()),
            retry_of: Some(parent),
            local_retry_at: None,
            sla_ms: Some(3_000),
            sla_deadline_at: Some(7_000),
            tenant: Some("acme".to_string()),
            chain_execution_timeout_ms: Some(60_000),
            chain_deadline_at: Some(61_000),
            queue_name: Some("bulk".to_string()),
            build: super::RunBuild::Kept(Some("v7".to_string())),
            priority: 0,
            fairness_key: Some("tenant-a".to_string()),
        };
        super::insert_execution(&conn, parent, "wf", "order-1", &json!({"n": 1})).unwrap();
        super::insert_child_execution(&conn, child, "kid", &json!([2]), (parent, None), &config)
            .unwrap();
        super::append_event(&conn, child, &started()).unwrap();
        super::request_cancel(&conn, child, "stop").unwrap();
        super::set_local_retry_at(&conn, child, 7_000).unwrap();

        for exec in [parent, child] {
            let row = super::cycle_row(&conn, exec).unwrap();
            assert_eq!(row.state, super::execution_state(&conn, exec).unwrap());
            assert_eq!(
                format!("{:?}", row.config),
                format!("{:?}", super::run_config(&conn, exec).unwrap()),
            );
            assert_eq!(row.cancel, super::cancel_request(&conn, exec).unwrap());
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&row.input_json).unwrap(),
                super::execution_input(&conn, exec).unwrap(),
            );
            assert_eq!(
                row.workflow_name,
                super::workflow_name_of(&conn, exec).unwrap()
            );
            assert_eq!(row.workflow_id, super::workflow_id_of(&conn, exec).unwrap());
            assert_eq!(
                row.parent,
                super::parent_link(&conn, exec).unwrap().map(|(id, _)| id),
            );
        }
        let child_row = super::cycle_row(&conn, child).unwrap();
        assert_eq!(child_row.cancel, Some(("stop".to_string(), 1)));
        assert_eq!(child_row.parent, Some(parent));
        assert_eq!(child_row.config.local_retry_at, Some(7_000));
        assert_eq!(child_row.config.chain_execution_timeout_ms, Some(60_000));
        assert_eq!(child_row.config.chain_deadline_at, Some(61_000));

        let unknown = ExecutionId::new();
        assert!(matches!(
            super::cycle_row(&conn, unknown),
            Err(SqliteError::ExecutionNotFound(id)) if id == unknown
        ));
    }

    /// The stored tail sums the encoded rows of its range. It does not sum
    /// the plain JSON, and its `next_seq` is the one of the whole history.
    #[test]
    fn stored_tail_sums_only_the_encoded_rows_in_its_range() {
        use autumn_harvest::ExecutionId;
        use serde_json::json;

        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        crate::codec::install(&conn, crate::codec::PadCodec::codecs()).unwrap();
        let exec = ExecutionId::new();
        super::insert_execution(&conn, exec, "wf", "k", &json!(null)).unwrap();
        let signal = |n: i64| WorkflowEvent::SignalReceived {
            signal_name: "go".to_string(),
            payload: json!({ "n": n }),
        };
        for n in 0..4 {
            super::append_event(&conn, exec, &signal(n)).unwrap();
        }
        let stored = |from: i64, below: i64| -> u64 {
            conn.query_row(
                "SELECT COALESCE(SUM(length(CAST(event_json AS BLOB))), 0) \
                   FROM harvest_events WHERE exec_id = ?1 AND seq >= ?2 AND seq < ?3",
                rusqlite::params![exec.to_string(), from, below],
                |row| row.get::<_, i64>(0),
            )
            .map(|bytes| u64::try_from(bytes).unwrap())
            .unwrap()
        };
        let plain = serde_json::to_string(&signal(1)).unwrap().len() as u64;
        let next = super::next_seq(&conn, exec).unwrap();
        assert_eq!(next, 4);

        let (tail_next, bytes) = super::stored_tail(&conn, exec, 1, 3).unwrap();
        assert_eq!(tail_next, next);
        assert_eq!(bytes, stored(1, 3));
        let pad = crate::codec::PadCodec::PAD as u64;
        assert!(bytes > 2 * (plain + pad), "the rows hold the pad");

        let mark = super::stored_mark(&conn, exec).unwrap();
        assert_eq!(mark.next_seq, next);
        assert_eq!(mark.bytes, stored(0, i64::MAX));
        assert_eq!(super::load_history_sized(&conn, exec).unwrap().1, mark);

        let (empty_next, none) = super::stored_tail(&conn, exec, 9, i64::MAX).unwrap();
        assert_eq!((empty_next, none), (9, 0), "no row at or after the start");
    }

    /// The first cycle of each run clears its marker. The write must build
    /// no temporary B-tree, as a `RETURNING` clause does.
    #[test]
    fn the_start_marker_write_builds_no_temp_b_tree() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        crate::schema::migrate(&conn).unwrap();
        let builds = conn
            .prepare(&format!("EXPLAIN {}", super::CLEAR_START_PENDING_SQL))
            .unwrap()
            .query_map(["run"], |row| row.get::<_, String>(1))
            .unwrap()
            .any(|op| op.unwrap() == "OpenEphemeral");
        assert!(!builds);
    }

    /// Only the first call for a run clears its marker and names its queue.
    #[test]
    fn the_start_marker_is_taken_once_with_its_queue() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_executions \
             (exec_id TEXT PRIMARY KEY, queue_name TEXT NOT NULL, start_pending INTEGER NOT NULL);",
        )
        .unwrap();
        let (run, other) = (super::ExecutionId::new(), super::ExecutionId::new());
        for (exec, queue) in [(run, "billing"), (other, "mail")] {
            conn.execute(
                "INSERT INTO harvest_executions VALUES (?1, ?2, 1)",
                [exec.to_string().as_str(), queue],
            )
            .unwrap();
        }
        let take = |exec| super::take_start_pending(&conn, exec).unwrap();
        assert_eq!(take(run).as_deref(), Some("billing"));
        assert_eq!(take(run), None);
        assert_eq!(take(super::ExecutionId::new()), None);
        assert_eq!(take(other).as_deref(), Some("mail"));
    }

    /// The earliest deadline takes the earlier one, and its kind. The chain
    /// wins a tie, as the timeout scan does.
    #[test]
    fn earliest_deadline_takes_the_first_deadline_and_its_kind() {
        use autumn_harvest::timeout_rules::TimeoutKind;

        use super::RunConfig;

        let config = |run: Option<i64>, chain: Option<i64>| RunConfig {
            deadline_at: run,
            chain_deadline_at: chain,
            ..RunConfig::default()
        };
        assert_eq!(config(None, None).earliest_deadline(), None);
        assert_eq!(
            config(Some(5), None).earliest_deadline(),
            Some((5, TimeoutKind::Run))
        );
        assert_eq!(
            config(None, Some(7)).earliest_deadline(),
            Some((7, TimeoutKind::Chain))
        );
        assert_eq!(
            config(Some(5), Some(7)).earliest_deadline(),
            Some((5, TimeoutKind::Run))
        );
        assert_eq!(
            config(Some(9), Some(7)).earliest_deadline(),
            Some((7, TimeoutKind::Chain))
        );
        assert_eq!(
            config(Some(7), Some(7)).earliest_deadline(),
            Some((7, TimeoutKind::Chain))
        );
    }
}
