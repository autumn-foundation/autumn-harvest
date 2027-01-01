//! Activity tasks that run on another process of a fleet.
//!
//! A Postgres worker claims only the tasks of the queues that it polls. A
//! `SQLite` runtime with a served queue list runs only those tasks inline.
//! See [`SqliteRuntime::set_served_queues`](crate::SqliteRuntime::set_served_queues).
//! Each other task goes to the task market of the fleet:
//!
//! 1. [`publish_remote_tasks`](crate::SqliteRuntime::publish_remote_tasks)
//!    takes the ready tasks of the other queues. It freezes their defaults,
//!    marks them `RUNNING` with a set `remote_at`, and returns them.
//! 2. A serving process runs the body with [`run_remote_task`](crate::run_remote_task)
//!    and posts a [`RemoteResult`].
//! 3. [`apply_remote_result`](crate::SqliteRuntime::apply_remote_result)
//!    finalizes the result in one fenced finalize, as the Postgres worker
//!    finalizes its claim.
//!
//! A [`RemoteKey`] fences each step. It holds the task, the attempt and the
//! reclaim count. A return adds one reclaim, so the result of a returned
//! claim no longer matches, and it changes nothing.
//!
//! A session task never goes to the market. Its session lives on the worker
//! of this runtime, as a Postgres session member is pinned to its worker.

use autumn_harvest::llm_budget::{LlmBudgetSnapshot, LlmSpend};
use autumn_harvest::llm_ledger::LlmCall;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::quota::QuotaPolicy;
use autumn_harvest::{ActivityExecId, ExecutionId};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

use crate::error::{SqliteError, SqliteResult};
use crate::queue::{ClaimRow, ClaimedTask, claimed_task, read_claim_row};

/// How long a published task of a concurrency key holds the place of its
/// key against a task of another shape, in milliseconds.
///
/// The shape of a task is its queue, its activity, its `requires` and the
/// build of its run. A publication always holds its place against a task
/// of its own shape. A process that can take one task of a shape can take
/// each one. So an unclaimed task of the shape shows busy or absent
/// processes, and one more task of the shape only waits too.
///
/// Against a task of another shape, a publication holds its place only for
/// this long. Its processes can be busy, or no process can take it. The
/// publish cannot tell the two apart. So after the hold, a task of another
/// shape goes to the market too. Each shape puts at most the cap of a key
/// in the market. The admission still binds the cap across all shapes.
pub const REMOTE_PUBLISH_HOLD_MS: i64 = 10_000;

/// The fence of one remote claim.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RemoteKey {
    /// The id of the task row.
    pub task_id: String,
    /// The attempts that the task consumed before this claim.
    pub attempt: u32,
    /// The reclaims of the task before this claim.
    pub reclaims: u32,
}

/// One activity task that the market hands to a serving process.
///
/// It holds what the body, its `ActivityContext` and the breaker of the
/// serving process need. The serving process does not read the file of
/// the run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RemoteTask {
    /// The id of the task row.
    pub task_id: String,
    /// The run of the task.
    pub exec_id: ExecutionId,
    /// The activity id of the task in the history of its run.
    pub activity_id: ActivityExecId,
    /// The activity name.
    pub name: String,
    /// The queue of the task.
    pub queue: String,
    /// The input of the body.
    pub input: Value,
    /// The attempts that the task consumed before this claim.
    pub attempt: u32,
    /// The reclaims of the task before this claim.
    pub reclaims: u32,
    /// The resolved retry cap.
    pub max_attempts: u32,
    /// The frozen retry policy of the task, if any. The breaker outcome of
    /// the serving process reads its non-retryable list, with the rule of
    /// the inline drain. A publish from an older process has none.
    #[serde(default)]
    pub retry_policy: Option<RetryPolicy>,
    /// The start-to-close budget in milliseconds, if any.
    pub start_to_close_ms: Option<i64>,
    /// The total deadline in epoch milliseconds, if any.
    pub schedule_to_close_at: Option<i64>,
    /// The start deadline in epoch milliseconds, if any. A publish from an
    /// older process has none.
    #[serde(default)]
    pub schedule_to_start_at: Option<i64>,
    /// The heartbeat timeout in milliseconds, if any.
    pub heartbeat_timeout_ms: Option<i64>,
    /// The last stored heartbeat of the task.
    pub heartbeat_details: Option<Value>,
    /// The error of the previous attempt.
    pub last_error: Option<String>,
    /// The business workflow id of the run.
    pub workflow_id: String,
    /// The workflow type of the run.
    pub workflow_type: String,
    /// The verified tenant of the run, if any.
    pub tenant: Option<String>,
    /// The stored cell of the ambient context headers of the run, as the
    /// file holds it. The serving process decodes it before the body runs.
    #[serde(default)]
    pub context_headers: Option<Value>,
    /// When the publish marked the task, in epoch milliseconds.
    pub published_at: i64,
    /// The worker builds that may run the task: the build of its run and
    /// each build that a compat pair names for it. `None` for a task that
    /// any build runs. A publish from an older process has none.
    #[serde(default)]
    pub builds: Option<Vec<String>>,
    /// The frozen `requires` expression of the task, if any. A serving
    /// process claims the task only when its labels meet it, with the rule
    /// of the inline claim. A publish from an older process has none.
    #[serde(default)]
    pub required_capabilities: Option<String>,
    /// The size in bytes past which the driver takes a successful result
    /// out of line, so that its result cap does not apply. `Some(0)` for a
    /// writer task that the driver stores. `None` keeps each result inline.
    /// The serving process counts a refused result as a failure in its
    /// outlier window with it. A publish from an older process has none.
    #[serde(default)]
    pub result_offload_bytes: Option<u64>,
    /// The priority, the fairness key and its weight, from the file of the
    /// task. The market claims by them. A publish from an older process has
    /// the default order.
    #[serde(default)]
    pub claim_order: crate::fairness::ClaimOrder,
}

impl RemoteTask {
    /// The claimed task that the body of a serving process sees.
    pub(crate) fn to_claimed(&self) -> ClaimedTask {
        ClaimedTask {
            task_id: self.task_id.clone(),
            activity_id: self.activity_id,
            name: self.name.clone(),
            input: self.input.clone(),
            attempt: self.attempt,
            max_attempts: Some(self.max_attempts),
            retry_policy: self.retry_policy.clone(),
            start_to_close_ms: self.start_to_close_ms,
            scheduled_at: self.published_at,
            schedule_to_close_at: self.schedule_to_close_at,
            defaults_frozen: true,
            queue: self.queue.clone(),
            heartbeat_details: self.heartbeat_details.clone(),
            last_error: self.last_error.clone(),
            session_id: None,
            session_worker_id: None,
            schedule_to_start_at: self.schedule_to_start_at,
            reclaims: self.reclaims,
            start_credit_ms: 0,
            close_credit_ms: 0,
            dispatch: crate::dispatch::TaskDispatch {
                heartbeat_timeout_ms: self.heartbeat_timeout_ms,
                required_capabilities: self.required_capabilities.clone(),
                ..crate::dispatch::TaskDispatch::default()
            },
            held: false,
            result_writer: false,
        }
    }

    /// The fence of this claim.
    #[must_use]
    pub fn key(&self) -> RemoteKey {
        RemoteKey {
            task_id: self.task_id.clone(),
            attempt: self.attempt,
            reclaims: self.reclaims,
        }
    }
}

/// The outcome of one remote attempt.
///
/// On the market, the outcome and the heartbeat are sealed, as
/// [`remote_wire`](crate::remote_wire) describes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteResult {
    /// The id of the task row.
    pub task_id: String,
    /// The attempts that the task consumed before this claim.
    pub attempt: u32,
    /// The reclaims of the task before this claim.
    pub reclaims: u32,
    /// The worker that ran the body. Its `ActivityStarted` names it.
    pub worker_id: String,
    /// The result of the body, or its encoded failure.
    pub outcome: Result<Value, String>,
    /// The last heartbeat of the attempt, if any.
    pub heartbeat: Option<Value>,
    /// The real runtime of the body in milliseconds.
    pub elapsed_ms: u64,
    /// `true` when the attempt broke its heartbeat timeout.
    pub silent: bool,
    /// The LLM calls that the body recorded. The finalize of a completion
    /// writes one ledger row for each, as an inline attempt does. A result
    /// of an older process has none.
    #[serde(default)]
    pub llm_calls: Vec<RemoteLlmCall>,
    /// `true` when an open breaker of the serving process stopped the call
    /// before its body. The rate token of the start then goes back.
    #[serde(default)]
    pub short_circuit: bool,
    /// The epoch millisecond of a `Defer` short circuit. The task waits in
    /// its file until then and spends no attempt. `None` for each other
    /// result.
    #[serde(default)]
    pub deferred_until: Option<i64>,
    /// The write ledger entries that a completed body staged. The driver
    /// stores them with the completion, as an inline attempt does. A result
    /// of an older process has none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub staged_writes: Vec<autumn_harvest::write_ledger::WireStagedWrite>,
    /// The result cap of the activity in the registry of the serving
    /// process. It wins over the cap of the task row, see
    /// [`TaskDispatch::with_remote_cap`](crate::dispatch::TaskDispatch::with_remote_cap).
    /// A result of an older process has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_cap: Option<ServedResultCap>,
    /// `true` when the serving process read the total deadline of the
    /// publish as passed at the end of the body. A pause can move that
    /// deadline, and the serving process cannot see it. So its breaker
    /// heard nothing, and it recorded no attempt metric. The driver counts
    /// the attempt and records its metrics by the deadline in force. A
    /// result of an older process has `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub past_publish_close: bool,
    /// The build of the serving process that ran the body. The driver
    /// records an attempt past the total deadline of the publish with this
    /// build label, see
    /// [`past_publish_close`](Self::past_publish_close). A result with no
    /// body, or of an older process, has none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub served_build: String,
}

/// The result cap that the process that ran a body registers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServedResultCap {
    /// The declared cap of the activity. `None` declares no cap, so the
    /// default cap applies.
    pub max_result_bytes: Option<u64>,
}

impl RemoteResult {
    /// A result of `task` with `outcome` that ran no body.
    pub(crate) fn without_body(
        task: &RemoteTask,
        worker_id: &str,
        outcome: Result<Value, String>,
    ) -> Self {
        Self {
            task_id: task.task_id.clone(),
            attempt: task.attempt,
            reclaims: task.reclaims,
            worker_id: worker_id.to_owned(),
            outcome,
            heartbeat: None,
            elapsed_ms: 0,
            silent: false,
            llm_calls: Vec::new(),
            short_circuit: false,
            deferred_until: None,
            staged_writes: Vec::new(),
            result_cap: None,
            past_publish_close: false,
            served_build: String::new(),
        }
    }

    /// The fence of the claim that produced this result.
    #[must_use]
    pub fn key(&self) -> RemoteKey {
        RemoteKey {
            task_id: self.task_id.clone(),
            attempt: self.attempt,
            reclaims: self.reclaims,
        }
    }
}

/// One LLM call of a remote attempt, in its wire form.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteLlmCall {
    /// The model id.
    pub model: String,
    /// The tokens that the call read.
    pub input_tokens: u64,
    /// The tokens that the call wrote.
    pub output_tokens: u64,
    /// The cost in millionths of a US dollar, if known.
    pub cost_usd_micros: Option<u64>,
    /// The latency of the call in milliseconds, if known.
    pub latency_ms: Option<u64>,
}

impl From<&LlmCall> for RemoteLlmCall {
    fn from(call: &LlmCall) -> Self {
        Self {
            model: call.model().to_owned(),
            input_tokens: call.input_tokens(),
            output_tokens: call.output_tokens(),
            cost_usd_micros: call.cost_usd_micros(),
            latency_ms: call
                .latency()
                .map(|latency| u64::try_from(latency.as_millis()).unwrap_or(u64::MAX)),
        }
    }
}

impl From<&RemoteLlmCall> for LlmCall {
    fn from(call: &RemoteLlmCall) -> Self {
        let mut out = Self::new(call.model.clone(), call.input_tokens, call.output_tokens);
        if let Some(cost) = call.cost_usd_micros {
            out = out.with_cost_usd_micros(cost);
        }
        if let Some(ms) = call.latency_ms {
            out = out.with_latency(std::time::Duration::from_millis(ms));
        }
        out
    }
}

/// The LLM budget of a run at the start of a remote attempt, in its wire
/// form. It holds the LLM caps of the quota of the workflow type and the
/// spend that the file of the run read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteLlmBudget {
    pub max_run_llm_tokens: Option<u64>,
    pub max_run_llm_cost_usd_micros: Option<u64>,
    pub max_tenant_llm_tokens: Option<u64>,
    pub max_tenant_llm_cost_usd_micros: Option<u64>,
    pub tenant_llm_window_secs: u32,
    pub run_tokens: i64,
    pub run_cost_usd_micros: i64,
    pub tenant_tokens: i64,
    pub tenant_cost_usd_micros: i64,
}

impl From<LlmBudgetSnapshot> for RemoteLlmBudget {
    fn from(snapshot: LlmBudgetSnapshot) -> Self {
        let policy = snapshot.policy;
        Self {
            max_run_llm_tokens: policy.max_run_llm_tokens,
            max_run_llm_cost_usd_micros: policy.max_run_llm_cost_usd_micros,
            max_tenant_llm_tokens: policy.max_tenant_llm_tokens,
            max_tenant_llm_cost_usd_micros: policy.max_tenant_llm_cost_usd_micros,
            tenant_llm_window_secs: policy.tenant_llm_window_secs,
            run_tokens: snapshot.spend.run_tokens,
            run_cost_usd_micros: snapshot.spend.run_cost_usd_micros,
            tenant_tokens: snapshot.spend.tenant_tokens,
            tenant_cost_usd_micros: snapshot.spend.tenant_cost_usd_micros,
        }
    }
}

impl From<RemoteLlmBudget> for LlmBudgetSnapshot {
    /// The key expression of the policy stays empty. The budget check reads
    /// only the LLM caps.
    fn from(budget: RemoteLlmBudget) -> Self {
        let mut policy = QuotaPolicy::new("");
        policy.max_run_llm_tokens = budget.max_run_llm_tokens;
        policy.max_run_llm_cost_usd_micros = budget.max_run_llm_cost_usd_micros;
        policy.max_tenant_llm_tokens = budget.max_tenant_llm_tokens;
        policy.max_tenant_llm_cost_usd_micros = budget.max_tenant_llm_cost_usd_micros;
        policy.tenant_llm_window_secs = budget.tenant_llm_window_secs;
        Self {
            policy,
            spend: LlmSpend {
                run_tokens: budget.run_tokens,
                run_cost_usd_micros: budget.run_cost_usd_micros,
                tenant_tokens: budget.tenant_tokens,
                tenant_cost_usd_micros: budget.tenant_cost_usd_micros,
            },
        }
    }
}

/// The start of a remote attempt, as the file of its run admitted it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteAdmission {
    /// When the file admitted the start, in epoch milliseconds.
    pub started_at: i64,
    /// The LLM budget of the run at the start. `None` when the workflow
    /// type has no LLM cap.
    pub llm_budget: Option<RemoteLlmBudget>,
}

/// What the file of a run does with a claimed remote task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteAdmit {
    /// The task starts. The serving process runs its body.
    Admitted(RemoteAdmission),
    /// A gate holds the task. It goes back to `PENDING` in its file and
    /// spends no attempt. The market row goes, and the next publish hands
    /// it out again.
    Withdrawn,
    /// The task left the claim: a deadline passed, or the claim is no
    /// longer current. The market row goes.
    Settled,
}

/// One remote task that is `RUNNING`, with its publish time and its
/// deadlines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteRunning {
    /// The fence of the claim.
    pub key: RemoteKey,
    /// When the publish marked the task, in epoch milliseconds.
    pub published_at: i64,
    /// The start deadline in epoch milliseconds, if any.
    pub schedule_to_start_at: Option<i64>,
    /// The total deadline in epoch milliseconds, if any.
    pub schedule_to_close_at: Option<i64>,
    /// The worker builds that may claim the task now, with the compat pairs
    /// that the file holds now. `None` lets each build claim it. The market
    /// sync writes it over the snapshot of a row that waits for a claim, so
    /// a compat change after the publish applies.
    pub builds: Option<Vec<String>>,
    /// Whether this file admitted the start of the task. The market sync
    /// takes back an admission whose row went back to `PENDING`. A remote
    /// decision reads `false`.
    pub admitted: bool,
    /// Whether an operator hold of its queue holds the decision now. The
    /// market sync withdraws a pending row of such a decision, see
    /// [`withdraw_held_decision`](crate::SqliteRuntime::withdraw_held_decision).
    /// A remote task reads `false`. A hold puts each unadmitted task back
    /// to `PENDING` in its file at once.
    pub held: bool,
    /// The priority of the task row now. The market sync writes it over a
    /// waiting row. Then a priority update that races the publish still
    /// applies. A remote decision reads `None`.
    pub priority: Option<i32>,
}

impl RemoteRunning {
    /// Whether a deadline of the task passed at `now`. A `claimed` task
    /// started, so only its total deadline applies.
    ///
    /// The market reads it to pick the tasks that it hands to
    /// [`expire_remote_task`](crate::SqliteRuntime::expire_remote_task),
    /// which applies the timeout rule of the inline claim.
    #[must_use]
    pub const fn past_deadline(&self, now: i64, claimed: bool) -> bool {
        crate::worker::schedule_to_close_exceeded(now, self.schedule_to_close_at)
            || (!claimed
                && crate::worker::schedule_to_close_exceeded(now, self.schedule_to_start_at))
    }
}

/// The ready tasks of the unserved queues of the running runs, oldest
/// first.
///
/// `?1` is the clock, `?2` the served queue list as a JSON array and `?3`
/// the limit. `?4` is the worker build, and `?5` the last `seq` that the
/// publish read. The readiness rules are those of the inline claim. A
/// session task and a reserved session step never match.
const CANDIDATES_SQL: &str = concat!(
    "SELECT ",
    crate::queue::claim_columns_sql!(),
    ", exec_id FROM harvest_tasks \
     WHERE state = 'PENDING' AND seq > ?5 AND run_at <= ?1 \
     AND (parked = 0 OR schedule_to_start_at <= ?1 OR schedule_to_close_at <= ?1) \
     AND (schedule_to_close_at <= ?1 OR NOT ",
    crate::dispatch_pause::held_task_sql!("harvest_tasks"),
    ") AND session_id IS NULL \
     AND name NOT IN ('__harvest_session_acquire', '__harvest_session_release', \
                      '__harvest_session_drop_release') \
     AND exec_id IN (SELECT exec_id FROM harvest_executions \
                     WHERE cast(state as blob) = cast('RUNNING' as blob)) \
     AND (queue NOT IN (SELECT value FROM json_each(?2)) \
          OR exec_id IN (SELECT e.exec_id FROM harvest_executions e \
                         WHERE cast(e.state as blob) = cast('RUNNING' as blob) AND NOT ",
    crate::build_routing::eligible_build_sql!("?4", "e.assigned_build_id"),
    ")) ORDER BY seq LIMIT ?3"
);

/// The task row of a remote claim, read by its fence. The run must be
/// live. A closed or erased run takes no late result and no late
/// heartbeat. A Postgres claim of a terminated run fails its fence too.
const FENCED_SQL: &str = concat!(
    "SELECT ",
    crate::queue::claim_columns_sql!(),
    ", exec_id FROM harvest_tasks \
     WHERE task_id = ?1 AND state = 'RUNNING' AND remote_at IS NOT NULL \
     AND attempt = ?2 AND reclaims = ?3 \
     AND EXISTS (SELECT 1 FROM harvest_executions e \
                 WHERE e.exec_id = harvest_tasks.exec_id \
                 AND e.state IN ('RUNNING', 'PAUSED'))"
);

/// The error text of a remote task whose run closed while it ran.
pub(crate) const CLOSED_RUN_ERROR: &str = "the run closed while its remote attempt ran";

/// One page of candidates of a publish.
pub(crate) struct Page<'a> {
    /// The served queue list as a JSON array.
    pub served: &'a str,
    /// The worker build of this runtime.
    pub build: &'a str,
    /// The clock.
    pub now: i64,
    /// The last `seq` that the publish read. The page starts after it.
    pub after: i64,
    /// The most rows of the page.
    pub limit: usize,
}

/// Read one page of the ready tasks of the unserved queues, with their
/// runs and their `seq`. A task of a run that the worker build may not
/// run is a candidate too.
///
/// A publish reads page after page, so a task that a gate skips never
/// hides a later task. The inline claim reads after a `seq` the same way.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt row.
pub(crate) fn candidates(
    conn: &Connection,
    page: &Page<'_>,
) -> SqliteResult<Vec<(ExecutionId, i64, ClaimedTask)>> {
    let limit = i64::try_from(page.limit).unwrap_or(i64::MAX);
    let mut stmt = conn.prepare_cached(CANDIDATES_SQL)?;
    let rows = stmt
        .query_map(
            params![page.now, page.served, limit, page.build, page.after],
            read_row,
        )?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|row| {
            let (exec, seq, task) = parse_seq_row(row)?;
            Ok((exec, seq, task))
        })
        .collect()
}

/// Read the task row of the remote claim `key`, if the claim is current.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt row.
pub(crate) fn fenced(
    conn: &Connection,
    key: &RemoteKey,
) -> SqliteResult<Option<(ExecutionId, ClaimedTask)>> {
    let row = conn
        .prepare_cached(FENCED_SQL)?
        .query_row(params![key.task_id, key.attempt, key.reclaims], read_row)
        .optional()?;
    row.map(parse_row).transpose()
}

/// Read a claim row and its run id.
fn read_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<(ClaimRow, String)> {
    Ok((read_claim_row(row)?, row.get(crate::queue::CLAIM_COLUMNS)?))
}

/// Parse a claim row and its run id.
fn parse_row(row: (ClaimRow, String)) -> SqliteResult<(ExecutionId, ClaimedTask)> {
    let (exec, _, task) = parse_seq_row(row)?;
    Ok((exec, task))
}

/// Parse a claim row and its run id, with its `seq`.
fn parse_seq_row((row, exec): (ClaimRow, String)) -> SqliteResult<(ExecutionId, i64, ClaimedTask)> {
    let exec = exec.parse().map_err(|_| SqliteError::corrupt("exec_id"))?;
    let (seq, task) = claimed_task(row)?;
    Ok((exec, seq, task))
}

/// Mark the task `task_id` `RUNNING` as a remote task published at `now`.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn mark_remote(conn: &Connection, task_id: &str, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET state = 'RUNNING', rate_deferred = 0, remote_at = ?2, \
         remote_started_at = NULL WHERE task_id = ?1",
    )?
    .execute(params![task_id, now])?;
    Ok(())
}

/// The start time of the remote task `task_id`, if its file admitted it.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn started_at(conn: &Connection, task_id: &str) -> SqliteResult<Option<i64>> {
    Ok(conn
        .prepare_cached("SELECT remote_started_at FROM harvest_tasks WHERE task_id = ?1")?
        .query_row(params![task_id], |row| row.get(0))
        .optional()?
        .flatten())
}

/// Record that the file admitted the start of the remote task `task_id`
/// at `now`. A short circuit of the task then gives back its rate token.
/// The new claim has no recorded attempt yet, see [`take_unrecorded_attempt`].
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn mark_started(conn: &Connection, task_id: &str, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET remote_started_at = ?2, remote_attempt_recorded = 0 \
         WHERE task_id = ?1",
    )?
    .execute(params![task_id, now])?;
    Ok(())
}

/// Mark that a driver records the attempt metrics of the current remote
/// claim of `task_id`, inside the transaction that takes the claim.
///
/// The finalize of a result past the total deadline of its publish calls
/// it, and so does a market expiry of a started claim. A later settle of
/// the same result then finds the mark, and records nothing.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn mark_attempt_recorded(conn: &Connection, task_id: &str) -> SqliteResult<()> {
    conn.prepare_cached("UPDATE harvest_tasks SET remote_attempt_recorded = 1 WHERE task_id = ?1")?
        .execute(params![task_id])?;
    Ok(())
}

/// Mark that a reclaim records the attempt metrics of the current remote
/// claim of `task_id`, inside the transaction that gives the claim back.
/// Returns `false` when another path recorded them already, see
/// [`mark_attempt_recorded`].
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn mark_unrecorded_attempt(conn: &Connection, task_id: &str) -> SqliteResult<bool> {
    let changed = conn
        .prepare_cached(
            "UPDATE harvest_tasks SET remote_attempt_recorded = 1 \
             WHERE task_id = ?1 AND remote_attempt_recorded = 0",
        )?
        .execute(params![task_id])?;
    Ok(changed > 0)
}

/// Take the attempt of the remote claim `key` that another path took, if no
/// driver recorded it yet. Returns the activity name and the queue of the
/// task. The caller then records the attempt.
///
/// A cancel, a reset, an operator fail-now or a close of the run takes a
/// claim and records no attempt. The claim had started, and its row is no
/// longer `RUNNING`. The statement marks the claim, so a second settle of
/// the same result takes nothing. A claim that the market gave back has a
/// new reclaim count, so its late result takes nothing. A Postgres orphan
/// reclaim counts no attempt either. The mark commits before the caller
/// records. A crash between the two loses the attempt, and never records it
/// twice.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn take_unrecorded_attempt(
    conn: &Connection,
    key: &RemoteKey,
) -> SqliteResult<Option<(String, String)>> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_tasks SET remote_attempt_recorded = 1 \
             WHERE task_id = ?1 AND attempt = ?2 AND reclaims = ?3 \
             AND remote_started_at IS NOT NULL AND remote_attempt_recorded = 0 \
             AND state <> 'RUNNING' \
             RETURNING name, queue",
        )?
        .query_row(params![key.task_id, key.attempt, key.reclaims], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?)
}

/// Put the remote task `task_id` back to `PENDING` in its file, with no
/// reclaim and no spent attempt. A gate at the start holds it. The next
/// publish hands it out again.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn withdraw(conn: &Connection, task_id: &str) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET state = 'PENDING', remote_at = NULL, \
         remote_started_at = NULL WHERE task_id = ?1",
    )?
    .execute(params![task_id])?;
    Ok(())
}

/// The scope of a new operator pause.
#[derive(Debug, Clone, Copy)]
pub(crate) enum PauseScope<'a> {
    /// A hold on one activity type.
    Activity(&'a str),
    /// A hold on one queue.
    Queue(&'a str),
    /// A pause of one run.
    Run(ExecutionId),
}

/// The update of [`withdraw_unadmitted`] without its scope filter. The
/// partial index `idx_harvest_tasks_remote_running` holds its rows.
macro_rules! withdraw_unadmitted_sql {
    () => {
        "UPDATE harvest_tasks SET state = 'PENDING', remote_at = NULL \
         WHERE state = 'RUNNING' AND remote_at IS NOT NULL AND remote_started_at IS NULL"
    };
}

/// Put each published task in `scope` that no file admitted back to
/// `PENDING`, with no reclaim and no spent attempt. Returns the count.
///
/// A pause calls it in its own transaction. On Postgres such a task is a
/// `PENDING` row that no worker claimed, so the pause holds it. Here the
/// task then waits in its file as an inline task does. Thus the rules of
/// a held `PENDING` task apply to it:
///
/// - Its start budget does not apply in the pause.
/// - The resume credits the held time to that budget.
/// - An activity or a queue hold keeps its total deadline. The publish
///   times it out at that deadline.
///
/// A claim of the market row that comes later fails its fence, so it runs
/// no body. An admitted task started, so it stays `RUNNING`.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn withdraw_unadmitted(conn: &Connection, scope: PauseScope<'_>) -> SqliteResult<usize> {
    let (sql, key) = match scope {
        PauseScope::Activity(name) => (
            concat!(withdraw_unadmitted_sql!(), " AND name = ?1"),
            name.to_owned(),
        ),
        PauseScope::Queue(name) => (
            concat!(withdraw_unadmitted_sql!(), " AND queue = ?1"),
            name.to_owned(),
        ),
        PauseScope::Run(exec) => (
            concat!(withdraw_unadmitted_sql!(), " AND exec_id = ?1"),
            exec.to_string(),
        ),
    };
    Ok(conn.prepare_cached(sql)?.execute(params![key])?)
}

/// Whether an operator pause holds the task `task_id` now: a pause of its
/// queue, of its activity or of its run. The rule is that of the publish,
/// which reads only the tasks of a `RUNNING` run.
const HELD_SQL: &str = concat!(
    "SELECT EXISTS (SELECT 1 FROM harvest_tasks WHERE task_id = ?1 AND (",
    crate::dispatch_pause::held_task_sql!("harvest_tasks"),
    " OR exec_id NOT IN (SELECT exec_id FROM harvest_executions \
       WHERE cast(state as blob) = cast('RUNNING' as blob))))"
);

/// Whether an operator pause holds the task `task_id` now: a pause of its
/// queue, of its activity or of its run.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn held(conn: &Connection, task_id: &str) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(HELD_SQL)?
        .query_row(params![task_id], |row| row.get(0))?)
}

/// Whether the worker build `?2` may run the run `?1` now, with the compat
/// pairs that the file holds now. It is the rule of the inline claim.
const ELIGIBLE_SQL: &str = concat!(
    "SELECT EXISTS (SELECT 1 FROM harvest_executions e WHERE e.exec_id = ?1 AND ",
    crate::build_routing::eligible_build_sql!("?2", "e.assigned_build_id"),
    ")"
);

/// Whether the worker build `build` may run the run `exec_id` now.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn build_eligible(
    conn: &Connection,
    exec_id: ExecutionId,
    build: &str,
) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(ELIGIBLE_SQL)?
        .query_row(params![exec_id.to_string(), build], |row| row.get(0))?)
}

/// The remote tasks of live runs that are `RUNNING`, with their publish
/// times. A task of a closed run is not listed, so the market sync deletes
/// its row.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn running(conn: &Connection) -> SqliteResult<Vec<RemoteRunning>> {
    let mut stmt = conn.prepare_cached(
        "SELECT task_id, attempt, reclaims, remote_at, schedule_to_start_at, \
         schedule_to_close_at, exec_id, remote_started_at IS NOT NULL, priority FROM harvest_tasks \
         WHERE state = 'RUNNING' AND remote_at IS NOT NULL \
         AND EXISTS (SELECT 1 FROM harvest_executions e \
                     WHERE e.exec_id = harvest_tasks.exec_id \
                     AND e.state IN ('RUNNING', 'PAUSED')) \
         ORDER BY seq",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, Option<i64>>(4)?,
            row.get::<_, Option<i64>>(5)?,
            row.get::<_, String>(6)?,
            row.get::<_, bool>(7)?,
            row.get::<_, i32>(8)?,
        ))
    })?;
    let mut running = Vec::new();
    // Many tasks of one run share its builds.
    let mut builds_of: HashMap<String, Option<Vec<String>>> = HashMap::new();
    for row in rows {
        let (
            task_id,
            attempt,
            reclaims,
            published_at,
            start_at,
            close_at,
            exec,
            admitted,
            priority,
        ) = row?;
        let builds = if let Some(builds) = builds_of.get(&exec) {
            builds.clone()
        } else {
            let id = exec
                .parse::<ExecutionId>()
                .map_err(|_| SqliteError::corrupt("exec_id"))?;
            let builds = crate::build_routing::allowed_builds_of_run(conn, id)?;
            builds_of.insert(exec, builds.clone());
            builds
        };
        running.push(RemoteRunning {
            key: RemoteKey {
                task_id,
                attempt: u32::try_from(attempt).map_err(|_| SqliteError::corrupt("attempt"))?,
                reclaims: u32::try_from(reclaims).map_err(|_| SqliteError::corrupt("reclaims"))?,
            },
            published_at,
            schedule_to_start_at: start_at,
            schedule_to_close_at: close_at,
            builds,
            admitted,
            held: false,
            priority: Some(priority),
        });
    }
    Ok(running)
}

/// Whether `exec_id` has a remote task that is `RUNNING`.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn has_running(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(HAS_RUNNING_SQL)?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?)
}

/// The read of [`has_running`]. `?1` is the run.
const HAS_RUNNING_SQL: &str = "SELECT EXISTS (SELECT 1 FROM harvest_tasks \
     WHERE exec_id = ?1 AND state = 'RUNNING' AND remote_at IS NOT NULL)";

/// The write of [`close_running`]. `?1` is the run and `?2` the error.
const CLOSE_RUNNING_SQL: &str = "UPDATE harvest_tasks SET state = 'FAILED', last_error = ?2, \
     heartbeat_details = NULL, remote_at = NULL \
     WHERE exec_id = ?1 AND state = 'RUNNING' AND remote_at IS NOT NULL";

/// Fail each remote task of `exec_id` that is `RUNNING`, inside the
/// transaction of a close. Returns the count of tasks that it failed.
///
/// Each close of a run calls it, as each Postgres close calls
/// `fail_open_tasks_for_execution`. The task leaves the market, so the
/// next sync deletes its row. The checkpoint goes too, so no late write
/// restores a payload.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn close_running(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<usize> {
    // Almost every close finds no remote task. The `UPDATE` changes a column
    // of the index that it searches, so it opens a temporary B-tree first.
    // The probe seeks an index and opens none.
    if !has_running(conn, exec_id)? {
        return Ok(0);
    }
    Ok(conn
        .prepare_cached(CLOSE_RUNNING_SQL)?
        .execute(params![exec_id.to_string(), CLOSED_RUN_ERROR])?)
}

/// Put the remote task of `key` back to `PENDING` with one more reclaim.
/// Returns `false` when the claim is no longer current, or the run is no
/// longer live.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn give_back(conn: &Connection, key: &RemoteKey) -> SqliteResult<bool> {
    let changed = conn
        .prepare_cached(
            "UPDATE harvest_tasks SET state = 'PENDING', reclaims = reclaims + 1, \
             remote_at = NULL \
             WHERE task_id = ?1 AND state = 'RUNNING' AND remote_at IS NOT NULL \
             AND attempt = ?2 AND reclaims = ?3 \
             AND EXISTS (SELECT 1 FROM harvest_executions e \
                         WHERE e.exec_id = harvest_tasks.exec_id \
                         AND e.state IN ('RUNNING', 'PAUSED'))",
        )?
        .execute(params![key.task_id, key.attempt, key.reclaims])?;
    Ok(changed > 0)
}

/// Clear the start deadline of the task `task_id`. Its file admitted the
/// task, so the task started, and only its total deadline applies to it.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn clear_start_deadline(conn: &Connection, task_id: &str) -> SqliteResult<()> {
    conn.prepare_cached("UPDATE harvest_tasks SET schedule_to_start_at = NULL WHERE task_id = ?1")?
        .execute(params![task_id])?;
    Ok(())
}

/// Write the activity dead letter of the task `task_id`, with `error` at
/// `failed_at` epoch microseconds. The row copies the triage tags, the type
/// and the quota key of the run, as a run dead letter does. The input keeps
/// one envelope layer under the shared `dead_letter_input` rule, as the
/// Postgres `dead_letter_with_codecs` keeps it. An input that does not
/// decode stays as it is.
///
/// # Errors
///
/// Returns a persistence error, or the codec error when the input cannot be
/// encoded.
pub(crate) fn dead_letter(
    conn: &Connection,
    codecs: &autumn_harvest::payload_codec::PayloadCodecs,
    task_id: &str,
    error: &str,
    failed_at: i64,
) -> SqliteResult<()> {
    let stored: String = conn
        .prepare_cached("SELECT input_json FROM harvest_tasks WHERE task_id = ?1")?
        .query_row(params![task_id], |row| row.get(0))?;
    let stored: serde_json::Value = serde_json::from_str(&stored)?;
    let input = autumn_harvest::dlq_model::dead_letter_input(codecs, &stored)
        .map_err(crate::codec::user_error)?;
    conn.prepare_cached(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
            input_json, error, attempts, failed_at, owner, severity, workflow_name, \
            quota_key) \
         SELECT ?2, t.task_id, t.queue, 'activity', t.exec_id, t.name, ?5, ?3, \
                t.attempt + 1, ?4, e.owner, e.severity, e.workflow_name, e.quota_key \
           FROM harvest_tasks t JOIN harvest_executions e ON e.exec_id = t.exec_id \
          WHERE t.task_id = ?1",
    )?
    .execute(params![
        task_id,
        uuid::Uuid::new_v4().to_string(),
        error,
        failed_at,
        input.to_string()
    ])?;
    Ok(())
}

/// The business id, the type, the tenant and the stored context header cell
/// of a run.
pub(crate) type RunFacts = (String, String, Option<String>, Option<Value>);

/// The run facts that a remote task carries: the business id, the type,
/// the tenant and the context header cell as stored.
///
/// The cell stays in its column form, and the task carries it so. The
/// publish checks that it decodes for each task, so a cell that does not
/// decode fails only the attempt of its own task.
///
/// # Errors
///
/// Returns [`SqliteError::ExecutionNotFound`] for an unknown run, or a
/// persistence error.
pub(crate) fn run_facts(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<RunFacts> {
    let (workflow_id, workflow_type, tenant): (String, String, Option<String>) = conn
        .prepare_cached(
            "SELECT workflow_id, workflow_name, tenant FROM harvest_executions \
             WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()?
        .ok_or(SqliteError::ExecutionNotFound(exec_id))?;
    let headers = crate::store::stored_context_headers(conn, exec_id)?;
    Ok((workflow_id, workflow_type, tenant, headers))
}

/// Store the quota of the type of `exec`, as the decider of a remote batch
/// registers it. `None` clears the stored quota.
///
/// A remote start of the run then reads its LLM caps from it, see
/// [`frozen_run_quota`]. With no stored quota it reads the registry of the
/// driver. A row that already holds the same value is not written again.
///
/// # Errors
///
/// Returns a persistence or a serialization error.
pub(crate) fn freeze_run_quota(
    conn: &Connection,
    exec_id: ExecutionId,
    quota: Option<&crate::remote_decision::FrozenRunQuota>,
) -> SqliteResult<()> {
    let json = quota.map(serde_json::to_string).transpose()?;
    conn.prepare_cached(
        "UPDATE harvest_executions SET frozen_quota_json = ?2 \
         WHERE exec_id = ?1 AND frozen_quota_json IS NOT ?2",
    )?
    .execute(params![exec_id.to_string(), json])?;
    Ok(())
}

/// The quota that a remote batch froze on `exec`. `None` when no remote
/// batch froze one, or for an unknown run.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt error for a stored value that
/// does not parse.
pub(crate) fn frozen_run_quota(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<Option<crate::remote_decision::FrozenRunQuota>> {
    let json: Option<String> = conn
        .prepare_cached("SELECT frozen_quota_json FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec_id.to_string()], |row| row.get(0))
        .optional()?
        .flatten();
    json.map(|json| {
        serde_json::from_str(&json).map_err(|_| SqliteError::corrupt("frozen_quota_json"))
    })
    .transpose()
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    /// The query plan of `sql` with `params`, one step per line.
    fn plan_of(conn: &Connection, sql: &str, params: impl rusqlite::Params) -> String {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let steps: Vec<String> = stmt
            .query_map(params, |row| row.get(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        steps.join(" | ")
    }

    /// A fresh file with the full schema.
    fn open() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        crate::schema::migrate(&conn).unwrap();
        conn
    }

    /// The publish seeks the pending tasks of each running run, and the
    /// in-flight read seeks the partial index. Neither scans the task table.
    #[test]
    fn the_market_reads_seek_their_indexes() {
        let conn = open();
        let plan = plan_of(
            &conn,
            super::CANDIDATES_SQL,
            rusqlite::params![0, r#"["default"]"#, 8, "v1", -1],
        );
        assert!(
            plan.contains("USING INDEX idx_harvest_tasks_exec_state_seq (exec_id=? AND state=?"),
            "expected a seek on the run and the state: {plan}"
        );
        assert!(
            !plan.contains("SCAN harvest_tasks"),
            "expected no scan: {plan}"
        );
        let plan = plan_of(
            &conn,
            "SELECT task_id, attempt, reclaims, remote_at FROM harvest_tasks \
             WHERE state = 'RUNNING' AND remote_at IS NOT NULL ORDER BY seq",
            [],
        );
        assert!(
            plan.contains("idx_harvest_tasks_remote_running"),
            "expected the partial index: {plan}"
        );
    }

    /// Almost every close finds no remote task. The probe must seek an index
    /// and build no temporary B-tree. The `UPDATE` builds one.
    #[test]
    fn the_close_probe_seeks_an_index_and_builds_no_temp_b_tree() {
        let conn = open();
        let run = "run";
        let plan = plan_of(&conn, super::HAS_RUNNING_SQL, [run]);
        assert!(
            plan.contains("SEARCH harvest_tasks USING"),
            "expected a seek: {plan}"
        );
        let builds = |sql: &str, params: &[&str]| {
            conn.prepare(&format!("EXPLAIN {sql}"))
                .unwrap()
                .query_map(rusqlite::params_from_iter(params), |row| {
                    row.get::<_, String>(1)
                })
                .unwrap()
                .any(|op| op.unwrap() == "OpenEphemeral")
        };
        assert!(!builds(super::HAS_RUNNING_SQL, &[run]));
        assert!(
            builds(super::CLOSE_RUNNING_SQL, &[run, "error"]),
            "the UPDATE no longer builds a temp B-tree, so the probe may be unneeded"
        );
    }

    /// A close fails each remote task that runs, and no task of another run.
    #[test]
    fn a_close_fails_only_the_running_remote_tasks_of_its_run() {
        let conn = open();
        crate::codec::install_identity(&conn).unwrap();
        let (run, other) = (super::ExecutionId::new(), super::ExecutionId::new());
        for (task, exec, state, remote_at) in [
            ("remote", run, "RUNNING", Some(1)),
            ("local", run, "RUNNING", None),
            ("pending", run, "PENDING", None),
            ("foreign", other, "RUNNING", Some(1)),
        ] {
            let id = autumn_harvest::ActivityExecId::new();
            crate::queue::enqueue_activity(
                &conn,
                exec,
                id,
                task,
                &serde_json::Value::Null,
                "default",
                0,
                None,
                None,
                None,
                None,
                true,
            )
            .unwrap();
            conn.execute(
                "UPDATE harvest_tasks SET state = ?2, remote_at = ?3 WHERE name = ?1",
                rusqlite::params![task, state, remote_at],
            )
            .unwrap();
        }
        assert_eq!(super::close_running(&conn, run).unwrap(), 1);
        assert_eq!(super::close_running(&conn, run).unwrap(), 0);
        let states: Vec<(String, String)> = conn
            .prepare("SELECT name, state FROM harvest_tasks ORDER BY name")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let expected = [
            ("foreign", "RUNNING"),
            ("local", "RUNNING"),
            ("pending", "PENDING"),
            ("remote", "FAILED"),
        ]
        .map(|(name, state)| (name.to_owned(), state.to_owned()));
        assert_eq!(states, expected);
    }

    /// The served filter and the publish name the reserved session steps
    /// by literal. They must match the core constants.
    #[test]
    fn the_reserved_names_match_the_core() {
        for name in [
            autumn_harvest::context::SESSION_ACQUIRE_ACTIVITY_NAME,
            autumn_harvest::context::SESSION_RELEASE_ACTIVITY_NAME,
            autumn_harvest::context::SESSION_DROP_RELEASE_ACTIVITY_NAME,
        ] {
            assert!(
                super::CANDIDATES_SQL.contains(&format!("'{name}'")),
                "{name}"
            );
            assert!(
                crate::queue::served_task_sql!().contains(&format!("'{name}'")),
                "{name}"
            );
        }
    }
}
