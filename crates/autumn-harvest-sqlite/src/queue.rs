//! Activity task queue and durable timers.
//!
//! # Single-writer is load-bearing (replaces `FOR UPDATE SKIP LOCKED`)
//!
//! The Postgres backend claims work with `SELECT ... FOR UPDATE SKIP LOCKED` so
//! many concurrent worker processes can pull disjoint rows without blocking each
//! other. `SQLite` has no row-level locking and no `SKIP LOCKED`; instead this
//! backend assumes a **single writer process**. A claim is a `BEGIN IMMEDIATE`
//! transaction, which takes the database-level write lock up front. It `SELECT`s
//! the oldest ready `PENDING` row, flips it to `RUNNING`, then `COMMIT`s. Under
//! the single-writer assumption this is exactly-once by construction: no two
//! claimers ever race. **Multi-writer `SQLite` is explicitly out of scope.** It
//! needs an external lease or a `busy_timeout`/retry protocol on the
//! `BEGIN IMMEDIATE` claim. The edge/local-first use case avoids that complexity.
//!
//! # Polling replaces `LISTEN`/`NOTIFY`
//!
//! The Postgres backend wakes idle workers with `LISTEN`/`NOTIFY`. `SQLite` has no
//! push notification, so the driver ([`SqliteRuntime`](crate::SqliteRuntime))
//! **polls**. It drains all ready tasks and due timers and re-runs the workflow.
//! It repeats until the run reaches a terminal state or blocks on an external
//! input. A production edge runtime would wrap this in a sleep-and-repoll loop.
//! The tests drive the poll explicitly and advance a virtual clock, so they never
//! sleep.
//!
//! # Orphan reclaim (single-server crash recovery)
//!
//! There is one server, so any task left `RUNNING` at process start is an orphan
//! from a crash. The previous process claimed it and may have run the body. It
//! did not commit the terminal finalize (see the atomicity discussion in
//! [`worker`](crate::worker)). [`reclaim_orphaned_running`] flips every such row
//! back to `PENDING` on [`SqliteRuntime::open`](crate::SqliteRuntime::open). The
//! body then re-runs, so activity execution is **at-least-once**.
//!
//! # Served queues and remote tasks
//!
//! A runtime with a served queue list claims inline only the tasks of those
//! queues, as a Postgres worker polls only its own queues. A session task
//! always runs inline, because its session lives on this worker. The other
//! tasks go to the task market of a fleet. See
//! [`remote_task`](crate::remote_task). A remote task is `RUNNING` with a
//! set `remote_at`. Its process is not this one, so the open reclaim and the
//! drop reclaim leave it alone. The market returns it.

use std::collections::HashSet;

use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::{ActivityExecId, ExecutionId};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::Value;

use crate::dispatch::TaskDispatch;
use crate::error::{SqliteError, SqliteResult};

/// A claimed activity task ready to run.
#[derive(Clone)]
pub struct ClaimedTask {
    pub task_id: String,
    pub activity_id: ActivityExecId,
    pub name: String,
    pub input: Value,
    /// Attempts already consumed (0 before the first run).
    pub attempt: u32,
    /// Per-call retry cap from the scheduling command's `retry_policy_override`
    /// (issue #1069). `Some` on the typed `execute_activity` /
    /// `execute_activity_with_opts` path, which resolves the declared or per-call
    /// `RetryPolicy`. `None` on the raw `execute_activity_raw` path. The worker then
    /// uses the registered [`ActivitySpec`](crate::runtime::ActivitySpec)'s default.
    pub max_attempts: Option<u32>,
    /// The workflow's declared or per-call [`RetryPolicy`], from the scheduling
    /// command's `retry_policy_override` (issue #1069). `Some` on the typed
    /// `execute_activity` / `execute_activity_with_opts` path. `None` on the raw
    /// `execute_activity_raw` path. The worker honors the WHOLE policy, not just
    /// `max_attempts`. That covers back-off timing (`compute_retry_delay`) and
    /// non-retryable classification (`is_non_retryable`, `non_retryable_errors`).
    /// `None` means an immediate requeue with no policy non-retryable list. A
    /// typed-payload `non_retryable: true` still applies.
    pub retry_policy: Option<RetryPolicy>,
    /// Per-activity start-to-close budget in milliseconds, from the scheduling
    /// command's `start_to_close_override` (issue #1069). `Some(ms)` when the
    /// declared or per-call activity has a start-to-close timeout, through
    /// `#[activity(start_to_close = "…")]` or `execute_activity_with_opts`. `None`
    /// means no budget. The worker enforces it as a **post-execution outcome**. A
    /// single-writer runtime cannot cancel a synchronous body mid-flight. A body
    /// whose wall-clock runtime exceeds the budget fails its attempt. The
    /// attempt retries per the retry policy, as on Postgres (ADR 0005). The
    /// last attempt records `ActivityTimedOut { StartToClose }` instead of
    /// `ActivityCompleted`. That event is byte-equivalent to the one the
    /// Postgres timeout scanner (`enforce_activity_timeout`) records.
    pub start_to_close_ms: Option<i64>,
    /// The ABSOLUTE epoch-millisecond at which the `ScheduleActivity` command was
    /// first persisted (its initial `run_at`). A retry requeue never changes it.
    /// The worker resolves the total (cross-retry) `schedule_to_close` deadline from
    /// this anchor at CLAIM time (issues #378, #1069):
    /// `scheduled_at + spec.default_schedule_to_close`. Retries move `run_at`, but
    /// this field always marks the first schedule. So a wait for LATE registration
    /// cannot extend the budget.
    pub scheduled_at: i64,
    /// The activity's ABSOLUTE total (cross-retry) deadline as an epoch-millisecond,
    /// **read from the frozen `schedule_to_close_at` column** (issue #1068). On a
    /// FROZEN task (`defaults_frozen == true`) it is the immutable value resolved
    /// once at schedule or claim time. On an UNFROZEN task it is whatever the row
    /// holds. That is `None` until the worker resolves it from the registered spec,
    /// anchored to [`Self::scheduled_at`], and freezes it. This mirrors the Postgres
    /// worker, which resolves `ActivityInfo` from its `HandlerRegistry`.
    ///
    /// `Some(at)` means the whole activity, all attempts and back-off sleeps
    /// included, must finish before `at`. `None` means no total deadline: the
    /// activity has no declared `schedule_to_close`, or was raw-registered. A task
    /// drained at or after `at` records a terminal `ActivityTimedOut { ScheduleToClose }`
    /// instead of running. So does a retry whose next attempt lands at or after
    /// `at`. This matches the Postgres `schedule_to_close_deadline_exceeded` path
    /// byte for byte.
    pub schedule_to_close_at: Option<i64>,
    /// Whether this task's four resolved-default scalars are FROZEN on the row
    /// (issue #1068): `retry_policy`, `max_attempts`, `start_to_close_ms` and
    /// `schedule_to_close_at`.
    ///
    /// `true` means they were resolved once and persisted. That happens at schedule
    /// time for a registered activity, or at first claim for a late-registered one.
    /// The worker reads them VERBATIM and never re-consults the mutable registry.
    /// So an in-flight activity keeps its retry and deadline contract across a
    /// crash, a reopen, or a re-registration under a changed spec.
    ///
    /// `false` means not yet resolved: the activity was scheduled before its body
    /// or `ActivityInfo` was registered. The worker then resolves the four fields
    /// from the spec, persists them with [`freeze_task_defaults`], and sets this to
    /// `true`. The activity BODY always comes from the registry. Only the policy and
    /// deadline scalars are frozen.
    pub defaults_frozen: bool,
    /// The task's queue (issue #2024). `ActivityContext::info().queue_name`
    /// reports it.
    pub queue: String,
    /// The latest persisted heartbeat payload (issue #2024). It is the
    /// checkpoint that `ActivityContext::heartbeat_details` returns.
    pub heartbeat_details: Option<Value>,
    /// The previous attempt's error message (issue #2024). `None` on the
    /// first attempt.
    pub last_error: Option<String>,
    /// The worker session of a session task. `None` for an ordinary task and
    /// for a session acquire.
    pub session_id: Option<autumn_harvest::SessionId>,
    /// The host worker that holds the pin of a session task.
    pub session_worker_id: Option<String>,
    /// The epoch millisecond after which a task that never started times out
    /// with `ActivityTimedOut { ScheduleToStart }`. A session acquire sets it
    /// from its acquisition timeout.
    pub schedule_to_start_at: Option<i64>,
    /// How many times a reclaim put this task back from `RUNNING` (issue
    /// #3016). A reclaim consumes no attempt, but the body may have run. So
    /// the worker reports `attempt + reclaims` as
    /// `ActivityContext::earlier_starts`.
    pub reclaims: u32,
    /// The hold time that a resume credited before the start deadline was
    /// set. The first claim adds it to that deadline.
    pub start_credit_ms: i64,
    /// The pause span that a workflow resume credited before the total
    /// deadline was set. The first claim adds it to that deadline.
    pub close_credit_ms: i64,
    /// The dispatch options of the task. See [`dispatch`](crate::dispatch).
    pub dispatch: TaskDispatch,
    /// Whether an operator hold covers the task. The claim takes a held task
    /// only at its close deadline. See [`dispatch_pause`](crate::dispatch_pause).
    pub held: bool,
    /// Whether a fan-out with the result writer scheduled the task. The
    /// worker then stores the result in the `PayloadStore`.
    pub result_writer: bool,
}

fn next_task_seq(conn: &Connection) -> SqliteResult<i64> {
    let max: Option<i64> = conn
        .prepare_cached("SELECT MAX(seq) FROM harvest_tasks")?
        .query_row([], |row| row.get(0))?;
    Ok(max.map_or(0, |m| m + 1))
}

/// The next monotonic timer arm sequence, the deterministic same-`fire_at`
/// tie-breaker (issue #1069).
///
/// It is `MAX(arm_seq) + 1` over ALL timer rows, so it is globally monotonic in
/// the database. Two timers armed in one [`apply_commands`](crate::runtime)
/// transaction get consecutive values in command order. An example is
/// `tokio::join!(ctx.timer("a", 1), ctx.timer("b", 1))`. The first
/// `enqueue_timer` writes its row before the second reads `MAX`. Unlike an
/// implicit `rowid`, it survives `VACUUM`, which may renumber `rowid`.
fn next_timer_arm_seq(conn: &Connection) -> SqliteResult<i64> {
    let max: Option<i64> = conn
        .prepare_cached(NEXT_TIMER_ARM_SEQ_SQL)?
        .query_row([], |row| row.get(0))?;
    Ok(max.map_or(0, |m| m + 1))
}

const NEXT_TIMER_ARM_SEQ_SQL: &str = "SELECT MAX(arm_seq) FROM harvest_timers";

/// Reclaim the tasks of `exec_id` that a dropped drive left `RUNNING` (issue
/// #2024).
///
/// The drain awaits an `#[activity]` body after its claim commits. A caller can
/// drop the drive future during that await, for example with a timeout. The row
/// then stays `RUNNING`, and no later drive in this process claims it. Drives
/// are serialised by `&mut SqliteRuntime`, so a `RUNNING` row at the start of a
/// drive has no live owner. The body re-runs, as after a crash. Returns the
/// number of rows reclaimed.
///
/// A read probe runs first, and the `UPDATE` runs only when the probe finds a
/// row. Almost every drive finds none. The `UPDATE` changes `state`, a column
/// of the index that its search uses. So SQLite first copies the matching
/// row ids into a temporary b-tree, even when no row matches. That b-tree
/// allocates about 95 KB per call. The probe reads the same index and opens
/// no temporary b-tree. See `docs/performance-sqlite-reclaim-probe.md`.
///
/// Each flip adds 1 to `reclaims` (issue #3016). The dropped body may have
/// run, so the next claim counts it in `ActivityContext::earlier_starts`.
pub fn reclaim_running_for_execution(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<usize> {
    let exec = exec_id.to_string();
    let running: bool = conn
        .prepare_cached(HAS_RUNNING_FOR_EXECUTION_SQL)?
        .query_row(params![exec], |row| row.get(0))?;
    if !running {
        return Ok(0);
    }
    let n = conn
        .prepare_cached(RECLAIM_RUNNING_FOR_EXECUTION_SQL)?
        .execute(params![exec])?;
    Ok(n)
}

/// The `IN` term repeats the condition of `idx_harvest_tasks_live_queue`.
/// `SQLite` uses that partial index only for a statement that does. Without
/// it, each open reads every finished task with its input.
const RECLAIM_ORPHANED_RUNNING_SQL: &str = "UPDATE harvest_tasks \
     SET state = 'PENDING', reclaims = reclaims + 1 \
     WHERE state = 'RUNNING' AND state IN ('PENDING', 'RUNNING') AND remote_at IS NULL";

/// The probe also sees a remote task, so that it reads the index alone. The
/// `UPDATE` then skips that task. A run with a remote task waits for its
/// delivery, so a drive of it is rare.
const HAS_RUNNING_FOR_EXECUTION_SQL: &str = "SELECT EXISTS (SELECT 1 FROM harvest_tasks \
     WHERE exec_id = ?1 AND state = 'RUNNING')";

const RECLAIM_RUNNING_FOR_EXECUTION_SQL: &str = "UPDATE harvest_tasks \
     SET state = 'PENDING', reclaims = reclaims + 1 \
     WHERE state = 'RUNNING' AND exec_id = ?1 AND remote_at IS NULL";

/// Reclaim tasks stranded `RUNNING` by a crash, flipping them back to `PENDING`.
///
/// Safe because this backend is single-server: any `RUNNING` row observed at
/// startup was claimed by a process that has since exited without finalizing.
/// Returns the number of rows reclaimed.
///
/// Each flip adds 1 to `reclaims` (issue #3016), as
/// [`reclaim_running_for_execution`] does. The crashed body may have run,
/// and the flip consumes no attempt. So the next claim reports the reclaim
/// through `ActivityContext::earlier_starts`.
///
/// A remote task stays `RUNNING`. Another process runs its body, and the
/// task market returns the task when that process dies.
pub fn reclaim_orphaned_running(conn: &Connection) -> SqliteResult<usize> {
    let n = conn
        .prepare_cached(RECLAIM_ORPHANED_RUNNING_SQL)?
        .execute([])?;
    Ok(n)
}

/// Enqueue a fresh activity task in the `PENDING` state.
///
/// `max_attempts` is the per-call retry cap from the command's
/// `retry_policy_override` (issue #1069). `Some(n)` honors the declared or
/// per-call [`RetryPolicy`](autumn_harvest::policy::RetryPolicy). `None` makes the
/// worker use the registered `ActivitySpec` default.
///
/// `start_to_close_ms` is the start-to-close budget in milliseconds, from the
/// command's `start_to_close_override` (issue #1069). `None` means no budget.
///
/// `retry_policy_json` is the WHOLE serialized [`RetryPolicy`] from the command's
/// `retry_policy_override` (issue #1069). The worker uses it for back-off timing
/// and non-retryable classification. `None` on the raw path means an immediate
/// requeue with no policy list.
///
/// `schedule_to_close_at` is the FROZEN absolute total (cross-retry) deadline in
/// epoch milliseconds (issue #1068). It is `scheduled_at + default_schedule_to_close`
/// when the activity is registered at schedule time and declares a
/// `schedule_to_close`. Otherwise it is `None`.
///
/// `defaults_frozen` records whether the four resolved-default scalars are frozen
/// on this row. It is `true` when the caller resolved them from the registered
/// spec at schedule time. It is `false` when the activity is not yet registered.
/// The worker then resolves and freezes them at first claim.
///
/// The initial `run_at` is also the stable `scheduled_at` anchor. So the frozen
/// deadline always counts from the first schedule, and a retry requeue never moves
/// it.
///
/// The row stores `input` in the column form of the codecs of `conn`, as the
/// Postgres task row does. The worker decodes it before the body runs.
#[allow(clippy::too_many_arguments)]
pub fn enqueue_activity(
    conn: &Connection,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    name: &str,
    input: &Value,
    queue: &str,
    run_at: i64,
    max_attempts: Option<u32>,
    retry_policy_json: Option<&str>,
    start_to_close_ms: Option<i64>,
    schedule_to_close_at: Option<i64>,
    defaults_frozen: bool,
) -> SqliteResult<String> {
    insert_activity(
        conn,
        &ActivityRow {
            exec_id,
            activity_id,
            name,
            input,
            input_is_stored: false,
            queue,
            run_at,
            max_attempts,
            retry_policy_json,
            start_to_close_ms,
            schedule_to_close_at,
            defaults_frozen,
        },
    )
}

/// Enqueue an activity task whose input `cell` is already in the stored
/// column form, as [`enqueue_activity`] does otherwise.
///
/// A dead letter replay calls it for an input that its codecs cannot
/// decode. The row keeps the bytes as they are. The codecs never see the
/// cell, so a codec that fails cannot refuse the replay. The Postgres
/// `seal_requeued_input` also skips the encode of such an input.
#[allow(clippy::too_many_arguments)]
pub fn enqueue_activity_stored(
    conn: &Connection,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    name: &str,
    cell: &Value,
    queue: &str,
    run_at: i64,
    max_attempts: Option<u32>,
) -> SqliteResult<String> {
    insert_activity(
        conn,
        &ActivityRow {
            exec_id,
            activity_id,
            name,
            input: cell,
            input_is_stored: true,
            queue,
            run_at,
            max_attempts,
            retry_policy_json: None,
            start_to_close_ms: None,
            schedule_to_close_at: None,
            defaults_frozen: false,
        },
    )
}

/// The fields of a new activity task row.
struct ActivityRow<'a> {
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    name: &'a str,
    input: &'a Value,
    /// True when `input` is already in the stored column form. The insert
    /// then stores it as it is and calls no codec.
    input_is_stored: bool,
    queue: &'a str,
    run_at: i64,
    max_attempts: Option<u32>,
    retry_policy_json: Option<&'a str>,
    start_to_close_ms: Option<i64>,
    schedule_to_close_at: Option<i64>,
    defaults_frozen: bool,
}

/// Insert the activity task `row`. Returns the id of the task.
///
/// The task copies the priority of its run, as a Postgres activity task
/// copies the priority of its workflow task.
///
/// `CASE` evaluates only the branch that it takes. So a stored input never
/// reaches the encode function.
fn insert_activity(conn: &Connection, row: &ActivityRow<'_>) -> SqliteResult<String> {
    let seq = next_task_seq(conn)?;
    let task_id = uuid::Uuid::new_v4().to_string();
    conn.prepare_cached(
        "INSERT INTO harvest_tasks \
         (task_id, exec_id, activity_id, name, input_json, queue, state, attempt, run_at, seq, \
          max_attempts, retry_policy_json, start_to_close_ms, scheduled_at, \
          schedule_to_close_at, defaults_frozen, priority) \
         VALUES (?1, ?2, ?3, ?4, \
                 CASE WHEN ?14 THEN ?5 ELSE harvest_encode_column(?5) END, \
                 ?6, 'PENDING', 0, ?7, ?8, ?9, ?10, ?11, ?7, ?12, ?13, \
                 COALESCE((SELECT priority FROM harvest_executions WHERE exec_id = ?2), 0))",
    )?
    .execute(params![
        task_id,
        row.exec_id.to_string(),
        row.activity_id.to_string(),
        row.name,
        serde_json::to_string(row.input)?,
        row.queue,
        row.run_at,
        seq,
        row.max_attempts.map(i64::from),
        row.retry_policy_json,
        row.start_to_close_ms,
        row.schedule_to_close_at,
        i64::from(row.defaults_frozen),
        row.input_is_stored,
    ])?;
    Ok(task_id)
}

/// Store the session fields of a task that [`enqueue_activity`] just added.
///
/// Only a session task calls it, so an ordinary enqueue stays one statement.
pub fn set_session_fields(
    conn: &Connection,
    task_id: &str,
    session_id: Option<autumn_harvest::SessionId>,
    session_worker_id: Option<&str>,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET session_id = ?2, session_worker_id = ?3 WHERE task_id = ?1",
    )?
    .execute(params![
        task_id,
        session_id.map(|id| id.to_string()),
        session_worker_id,
    ])?;
    Ok(())
}

/// Mark the task `task_id` as a task of a fan-out with the result writer.
/// The worker then stores its result in the `PayloadStore`.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the update fails.
pub fn set_result_writer(conn: &Connection, task_id: &str) -> SqliteResult<()> {
    conn.prepare_cached("UPDATE harvest_tasks SET result_writer = 1 WHERE task_id = ?1")?
        .execute(params![task_id])?;
    Ok(())
}

/// Store the dispatch fields and the start deadline of a task.
///
/// A schedule calls it after [`enqueue_activity`] only for a task with a
/// dispatch option or a start deadline. So an ordinary enqueue stays one
/// statement. A late-registered task stores them at its first claim.
pub fn set_dispatch_fields(
    conn: &Connection,
    task_id: &str,
    dispatch: &TaskDispatch,
    schedule_to_start_at: Option<i64>,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET heartbeat_timeout_ms = ?2, schedule_to_start_ms = ?3, \
         schedule_to_start_at = ?4, concurrency_key = ?5, concurrency_cap = ?6, \
         rate_limit_key = ?7, required_capabilities = ?8, max_result_bytes = ?9 \
         WHERE task_id = ?1",
    )?
    .execute(params![
        task_id,
        dispatch.heartbeat_timeout_ms,
        dispatch.schedule_to_start_ms,
        schedule_to_start_at,
        dispatch.concurrency_key,
        dispatch.concurrency_cap.map(i64::from),
        dispatch.rate_limit_key,
        dispatch.required_capabilities,
        dispatch
            .max_result_bytes
            .map(|cap| i64::try_from(cap).unwrap_or(i64::MAX)),
    ])?;
    Ok(())
}

/// Park a ready task whose requirements the labels of this worker do not
/// meet. A claim skips it until its start or close deadline.
pub fn park_task(conn: &Connection, task_id: &str) -> SqliteResult<()> {
    conn.prepare_cached("UPDATE harvest_tasks SET parked = 1 WHERE task_id = ?1")?
        .execute(params![task_id])?;
    Ok(())
}

/// Clear the park of every task. A change of labels calls it, so the next
/// claim checks each parked task again.
pub fn unpark_all(conn: &Connection) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("UPDATE harvest_tasks SET parked = 0 WHERE parked = 1")?
        .execute([])?)
}

/// Move a task with no rate limit token to `run_at`, its next token, and
/// spend no attempt.
///
/// The claim gate and the breaker admission call it. The start deadline does
/// not move, as on Postgres, where a claim-time wait keeps `scheduled_at`.
/// The task becomes `PENDING`, so a task that the admission claimed goes
/// back.
///
/// It marks the row `rate_deferred`. The gate only meets a due row, so the
/// row has no backoff left. A pacing change then wakes it, as a Postgres
/// claim checks the bucket again at each poll. See
/// [`wake_waiting`](crate::rate_limit_admin::wake_waiting).
pub fn postpone_task(conn: &Connection, task_id: &str, run_at: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET state = 'PENDING', run_at = ?2, rate_deferred = 1 \
         WHERE task_id = ?1",
    )?
    .execute(params![task_id, run_at])?;
    Ok(())
}

/// Put a claimed task back at `run_at`, spend no attempt, and set its new
/// start deadline.
///
/// A short-circuit of a `Defer` breaker calls it. Postgres requeues such a
/// task with a new `scheduled_at`, so its start deadline moves too. See
/// [`TaskDispatch::restarted_start`].
pub fn defer_task_to_new_start(
    conn: &Connection,
    task_id: &str,
    run_at: i64,
    schedule_to_start_at: Option<i64>,
) -> SqliteResult<()> {
    conn.prepare_cached(&format!(
        "UPDATE harvest_tasks SET state = 'PENDING', run_at = ?2, rate_deferred = 0, \
         {RESTART_START_BUDGET} WHERE task_id = ?1"
    ))?
    .execute(params![task_id, run_at, schedule_to_start_at])?;
    Ok(())
}

/// The assignment of a new start deadline in `?3`. A `NULL` keeps the stored
/// deadline, so a task with no start budget keeps its own.
const RESTART_START_BUDGET: &str = "schedule_to_start_at = COALESCE(?3, schedule_to_start_at)";

/// Defer a claimed task to `run_at` and spend no attempt.
///
/// A session acquire with no free slot and a drop release with a live
/// member wait this way. The task keeps its `seq`.
pub fn defer_task(conn: &Connection, task_id: &str, run_at: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET state = 'PENDING', run_at = ?2, rate_deferred = 0 \
         WHERE task_id = ?1",
    )?
    .execute(params![task_id, run_at])?;
    Ok(())
}

/// Freeze the four resolved-default scalars onto a task row and set
/// `defaults_frozen = 1` (issue #1068).
///
/// [`drain_runs`](crate::worker::drain_runs) calls it at CLAIM time for a task
/// scheduled before its activity was registered (`defaults_frozen == 0`). The
/// worker resolves `retry_policy_json`, `max_attempts`, `start_to_close_ms` and the
/// absolute `schedule_to_close_at` from the registered spec. It persists them here
/// and reads them verbatim from then on. So a later claim sees the SAME values
/// after a crash, a reopen, or a re-registration under a changed spec.
///
/// The `UPDATE` runs **inside the caller's open claim transaction** (issues #1068,
/// #1080). `conn` is the open `BEGIN IMMEDIATE` claim transaction, not a fresh
/// autocommit connection. A `&Transaction` deref-coerces to `&Connection`. So this
/// freeze and the claim's `RUNNING` flip commit or roll back together. A `None`
/// argument is stored as SQL `NULL` ("resolved to no value"). The frozen claim path
/// reads it back as `None`.
pub fn freeze_task_defaults(
    conn: &Connection,
    task_id: &str,
    retry_policy_json: Option<&str>,
    max_attempts: Option<u32>,
    start_to_close_ms: Option<i64>,
    schedule_to_close_at: Option<i64>,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET retry_policy_json = ?2, max_attempts = ?3, \
         start_to_close_ms = ?4, schedule_to_close_at = ?5, defaults_frozen = 1 \
         WHERE task_id = ?1",
    )?
    .execute(params![
        task_id,
        retry_policy_json,
        max_attempts.map(i64::from),
        start_to_close_ms,
        schedule_to_close_at,
    ])?;
    Ok(())
}

/// The columns of a claim row, in the order of [`read_claim_row`].
macro_rules! claim_columns_sql {
    () => {
        concat!(
            "task_id, activity_id, name, input_json, attempt, \
             max_attempts, retry_policy_json, start_to_close_ms, scheduled_at, \
             schedule_to_close_at, defaults_frozen, queue, heartbeat_details, last_error, \
             session_id, session_worker_id, schedule_to_start_at, reclaims, seq, \
             heartbeat_timeout_ms, schedule_to_start_ms, concurrency_key, concurrency_cap, \
             rate_limit_key, required_capabilities, ",
            crate::dispatch_pause::held_task_sql!("harvest_tasks"),
            ", start_credit_ms, close_credit_ms, result_writer, max_result_bytes"
        )
    };
}
pub(crate) use claim_columns_sql;

/// The count of the columns of [`claim_columns_sql`]. A query that selects
/// a column after them reads it at this index.
pub const CLAIM_COLUMNS: usize = 30;

/// The filter that keeps a claim to the runs that the worker build `?5`
/// may run. It reads the build of the run `?1` once.
///
/// A session task and a reserved session step always pass, as they pass
/// [`served_task_sql`]. Their session lives on this worker, and the task
/// market never takes them. A Postgres activity claim reads no build. So
/// a run of a build that this worker may not decide still gets its
/// session, or its `SessionAcquireTimeout`.
///
/// The names are `=` tests, not an `IN` list. `SQLite` fills a temporary
/// B-tree for an `IN` list of more than two constants, once per claim.
macro_rules! built_run_sql {
    () => {
        concat!(
            "(session_id IS NOT NULL \
             OR name = '__harvest_session_acquire' OR name = '__harvest_session_release' \
             OR name = '__harvest_session_drop_release' \
             OR NOT EXISTS (SELECT 1 FROM harvest_executions e WHERE e.exec_id = ?1 AND NOT ",
            crate::build_routing::eligible_build_sql!("?5", "e.assigned_build_id"),
            "))"
        )
    };
}

/// The filter that keeps a claim to the served queues.
///
/// `?4` is the served queue list as a JSON array, or `NULL` to serve each
/// queue. A session task and a reserved session step always pass. Their
/// session lives on this worker. `remote_task` tests that the three names
/// match the core constants. They are `=` tests, as in [`built_run_sql`].
macro_rules! served_task_sql {
    () => {
        "(?4 IS NULL OR session_id IS NOT NULL \
         OR name = '__harvest_session_acquire' OR name = '__harvest_session_release' \
         OR name = '__harvest_session_drop_release' \
         OR queue IN (SELECT value FROM json_each(?4)))"
    };
}
#[cfg(test)]
pub(crate) use served_task_sql;

/// The first ready task of one run after `seq` `?3`.
///
/// `idx_harvest_tasks_exec_state_seq` holds the `PENDING` tasks of a run in
/// `seq` order. So the statement seeks past `?3` and sorts nothing. It reads
/// past a task only when that task waits for a backoff, is parked or is
/// held.
///
/// A parked task is ready again at its start or close deadline. The claim
/// then takes it, and the drain times it out.
///
/// A task that an operator hold covers is ready only at its close deadline.
/// Its start budget does not apply while it is held, as on Postgres. The
/// last column reports the hold, so the drain times such a task out on its
/// close deadline. See [`dispatch_pause`](crate::dispatch_pause).
const CLAIM_NEXT_READY_TASK_SQL: &str = concat!(
    "SELECT ",
    claim_columns_sql!(),
    " FROM harvest_tasks WHERE state = 'PENDING' AND exec_id = ?1 AND seq > ?3 \
     AND run_at <= ?2 \
     AND (parked = 0 OR schedule_to_start_at <= ?2 OR schedule_to_close_at <= ?2) \
     AND (?6 IS NULL OR concurrency_key IS NULL OR concurrency_cap IS NULL \
       OR schedule_to_start_at <= ?7 OR schedule_to_close_at <= ?7 \
       OR concurrency_cap || ':' || concurrency_key NOT IN (SELECT value FROM json_each(?6))) \
     AND (schedule_to_close_at <= ?2 OR NOT ",
    crate::dispatch_pause::held_task_sql!("harvest_tasks"),
    ") AND ",
    served_task_sql!(),
    " AND ",
    built_run_sql!(),
    " ORDER BY seq LIMIT 1"
);

/// Open the `BEGIN IMMEDIATE` transaction of one claim.
///
/// The caller reads ready tasks with [`next_ready_task`], gates them, and
/// takes one with [`mark_running`] in this transaction. See the module docs
/// for why this replaces `SKIP LOCKED`.
pub fn begin_claim(conn: &mut Connection) -> SqliteResult<Transaction<'_>> {
    Ok(conn.transaction_with_behavior(TransactionBehavior::Immediate)?)
}

/// Parse a nullable JSON column of a task row.
fn parse_json_column<T: serde::de::DeserializeOwned>(
    text: Option<&str>,
) -> SqliteResult<Option<T>> {
    Ok(text.map(serde_json::from_str).transpose()?)
}

/// The concurrency keys that a claim scan found full.
///
/// Two tasks can give one key two caps. So an entry is a key with a cap, and
/// a full entry says nothing of another cap.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FullKeys {
    keys: Vec<(String, u32)>,
    /// The entries as `cap:key` in a JSON array, for the claim query.
    json: Option<String>,
}

impl FullKeys {
    /// Add `key`, which is full at `cap`.
    ///
    /// # Errors
    ///
    /// Returns an error when the key does not encode.
    pub fn add(&mut self, key: &str, cap: u32) -> SqliteResult<()> {
        self.keys.push((key.to_owned(), cap));
        let names = self.keys.iter().map(|(key, cap)| format!("{cap}:{key}"));
        self.json = Some(serde_json::to_string(&names.collect::<Vec<_>>())?);
        Ok(())
    }

    /// Whether no key is full.
    pub const fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    fn json(&self) -> Option<&str> {
        self.json.as_deref()
    }

    /// Whether one of the keys has room now.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn have_room(&self, conn: &Connection) -> SqliteResult<bool> {
        for (key, cap) in &self.keys {
            if crate::dispatch::running_with_key(conn, key)? < i64::from(*cap) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Read the first ready task of `exec_id` after `after_seq`, with its `seq`.
///
/// A ready task is `PENDING`, due at `now`, and not parked. A parked task
/// at or past a deadline is ready too. The read writes nothing.
///
/// `served` is the served queue list as a JSON array. `None` serves each
/// queue. See [`served_task_sql`]. `build` is the build id of the worker.
/// A run that it may not run has no ready task.
///
/// `full` names the concurrency keys that the scan found full. The read
/// passes over their tasks. So one wide fan-out on a full key does not parse
/// each of its rows.
pub fn next_ready_task(
    tx: &Connection,
    exec_id: ExecutionId,
    now: i64,
    after_seq: i64,
    served: Option<&str>,
    build: &str,
    full: Option<(&FullKeys, i64)>,
) -> SqliteResult<Option<(i64, ClaimedTask)>> {
    let (full, claim_now) = full.map_or((None, now), |(keys, at)| (keys.json(), at));
    let row = tx
        .prepare_cached(CLAIM_NEXT_READY_TASK_SQL)?
        .query_row(
            params![
                exec_id.to_string(),
                now,
                after_seq,
                served,
                build,
                full,
                claim_now
            ],
            read_claim_row,
        )
        .optional()?;
    row.map(claimed_task).transpose()
}

/// The columns of a claim row, in `SELECT` order, before they parse.
pub type ClaimRow = (
    (
        String,
        String,
        String,
        String,
        i64,
        Option<i64>,
        Option<String>,
        Option<i64>,
        i64,
        Option<i64>,
        i64,
    ),
    (String, Option<String>, Option<String>, i64, i64),
    (Option<String>, Option<String>, Option<i64>),
    DispatchColumns,
    (bool, i64, i64, bool),
);

/// Read the columns of a claim row. [`claim_columns_sql`] lists them.
pub fn read_claim_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ClaimRow> {
    Ok((
        (
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, i64>(4)?,
            row.get::<_, Option<i64>>(5)?,
            row.get::<_, Option<String>>(6)?,
            row.get::<_, Option<i64>>(7)?,
            row.get::<_, i64>(8)?,
            row.get::<_, Option<i64>>(9)?,
            row.get::<_, i64>(10)?,
        ),
        (
            row.get::<_, String>(11)?,
            row.get::<_, Option<String>>(12)?,
            row.get::<_, Option<String>>(13)?,
            row.get::<_, i64>(17)?,
            row.get::<_, i64>(18)?,
        ),
        (
            row.get::<_, Option<String>>(14)?,
            row.get::<_, Option<String>>(15)?,
            row.get::<_, Option<i64>>(16)?,
        ),
        dispatch_columns(row)?,
        (
            row.get::<_, bool>(25)?,
            row.get::<_, i64>(26)?,
            row.get::<_, i64>(27)?,
            row.get::<_, bool>(28)?,
        ),
    ))
}

/// Parse a claim row into its `seq` and its task.
pub fn claimed_task(row: ClaimRow) -> SqliteResult<(i64, ClaimedTask)> {
    let (
        (
            task_id,
            act_s,
            name,
            input_s,
            attempt,
            max_attempts,
            retry_policy_json,
            start_to_close_ms,
            scheduled_at,
            schedule_to_close_at,
            defaults_frozen,
        ),
        (queue, heartbeat_json, last_error, reclaims, seq),
        (session_s, session_worker_id, schedule_to_start_at),
        dispatch,
        (held, start_credit_ms, close_credit_ms, result_writer),
    ) = row;

    // A parse error returns before the caller writes. Its transaction then
    // rolls back, and the task stays `PENDING` and claimable.
    let activity_id = act_s
        .parse()
        .map_err(|_| SqliteError::corrupt("activity_id"))?;
    let input: Value = serde_json::from_str(&input_s)?;
    let retry_policy = parse_json_column::<RetryPolicy>(retry_policy_json.as_deref())?;
    let heartbeat_details = parse_json_column::<Value>(heartbeat_json.as_deref())?;
    let session_id = session_s
        .map(|s| s.parse().map_err(|_| SqliteError::corrupt("session_id")))
        .transpose()?;

    let task = ClaimedTask {
        task_id,
        activity_id,
        name,
        input,
        attempt: u32::try_from(attempt).unwrap_or(0),
        max_attempts: max_attempts.and_then(|m| u32::try_from(m).ok()),
        retry_policy,
        start_to_close_ms,
        scheduled_at,
        // Read straight from the row (issue #1068). An unfrozen task has `None`
        // until the worker resolves and freezes it from the registered spec.
        schedule_to_close_at,
        defaults_frozen: defaults_frozen != 0,
        queue,
        heartbeat_details,
        last_error,
        session_id,
        session_worker_id,
        schedule_to_start_at,
        reclaims: u32::try_from(reclaims).map_err(|_| SqliteError::corrupt("reclaims"))?,
        dispatch: task_dispatch(dispatch)?,
        held,
        start_credit_ms,
        close_credit_ms,
        result_writer,
    };
    Ok((seq, task))
}

/// The dispatch columns of a claim row, in `SELECT` order.
type DispatchColumns = (
    Option<i64>,
    Option<i64>,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<i64>,
);

/// Read the dispatch columns of a claim row. The result cap comes last.
fn dispatch_columns(row: &rusqlite::Row<'_>) -> rusqlite::Result<DispatchColumns> {
    Ok((
        row.get(19)?,
        row.get(20)?,
        row.get(21)?,
        row.get(22)?,
        row.get(23)?,
        row.get(24)?,
        row.get(29)?,
    ))
}

/// Build the dispatch snapshot of a claimed task from its columns.
fn task_dispatch(columns: DispatchColumns) -> SqliteResult<TaskDispatch> {
    let (
        heartbeat_timeout_ms,
        schedule_to_start_ms,
        concurrency_key,
        concurrency_cap,
        rate_limit_key,
        required_capabilities,
        max_result_bytes,
    ) = columns;
    let concurrency_cap = concurrency_cap
        .map(|cap| u32::try_from(cap).map_err(|_| SqliteError::corrupt("concurrency_cap")))
        .transpose()?;
    Ok(TaskDispatch {
        heartbeat_timeout_ms,
        schedule_to_start_ms,
        concurrency_key,
        concurrency_cap,
        rate_limit_key,
        required_capabilities,
        max_result_bytes: max_result_bytes
            .map(|cap| u64::try_from(cap).map_err(|_| SqliteError::corrupt("max_result_bytes")))
            .transpose()?,
    })
}

/// Flip a task that [`next_ready_task`] read to `RUNNING`, in the claim
/// transaction. The caller commits. The task runs inline, so its remote mark
/// clears.
pub fn mark_running(tx: &Connection, task_id: &str) -> SqliteResult<()> {
    tx.prepare_cached(
        "UPDATE harvest_tasks SET state = 'RUNNING', rate_deferred = 0, remote_at = NULL \
         WHERE task_id = ?1",
    )?
    .execute(params![task_id])?;
    Ok(())
}

/// Claim the oldest ready task of `exec_id` and flip it to `RUNNING` in a
/// `BEGIN IMMEDIATE` transaction. No dispatch gate runs.
///
/// It returns the STILL-OPEN transaction (issues #1068, #1080). The caller can
/// freeze defaults in it before it commits, or drop it to roll the claim
/// back. The drain gates each ready task, so it uses [`begin_claim`],
/// [`next_ready_task`] and [`mark_running`] in place of this function. Only
/// the tests take a task with no gate.
#[cfg(test)]
pub fn claim_next_ready_task_tx(
    conn: &mut Connection,
    exec_id: ExecutionId,
    now: i64,
) -> SqliteResult<Option<(Transaction<'_>, ClaimedTask)>> {
    let tx = begin_claim(conn)?;
    let Some((_, task)) = next_ready_task(&tx, exec_id, now, -1, None, "", None)? else {
        // No ready task — commit the empty read tx to release the lock cleanly.
        tx.commit()?;
        return Ok(None);
    };
    mark_running(&tx, &task.task_id)?;
    Ok(Some((tx, task)))
}

/// Mark the remote task `task_id` `FAILED` with the stored `envelope`, and
/// clear its remote mark. A quarantine calls it.
pub fn fail_remote(conn: &Connection, task_id: &str, envelope: &str) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET state = 'FAILED', last_error = ?2, remote_at = NULL \
         WHERE task_id = ?1",
    )?
    .execute(params![task_id, envelope])?;
    Ok(())
}

/// Mark a task terminally done (success or exhausted retries).
pub fn finish_task(conn: &Connection, task_id: &str) -> SqliteResult<()> {
    conn.prepare_cached("UPDATE harvest_tasks SET state = 'DONE' WHERE task_id = ?1")?
        .execute(params![task_id])?;
    Ok(())
}

/// Whether `task_id` is still `RUNNING` at the claimed `attempt`.
///
/// A finalize reads it first. An operator fail-now moves a running task to
/// `FAILED` while its body runs. The late result of that body then writes
/// nothing, as a late result on Postgres finds its claim lost.
pub fn claim_is_current(conn: &Connection, task_id: &str, attempt: u32) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM harvest_tasks \
             WHERE task_id = ?1 AND state = 'RUNNING' AND attempt = ?2)",
        )?
        .query_row(params![task_id, attempt], |row| row.get(0))?)
}

/// The stored `state` of a task by id (used by the atomicity tests).
#[cfg(test)]
pub fn task_state(conn: &Connection, task_id: &str) -> SqliteResult<Option<String>> {
    Ok(conn
        .prepare_cached("SELECT state FROM harvest_tasks WHERE task_id = ?1")?
        .query_row(params![task_id], |row| row.get(0))
        .optional()?)
}

/// True iff `exec_id` has any `PENDING` activity task.
///
/// The driver's [`classify_block`](crate::SqliteRuntime) calls it when the
/// workflow suspended and no command or drain made progress this cycle. Any
/// `PENDING` task is then one BACKING OFF with a future `run_at`. This cycle's
/// `drain_runs` pass already offered each task with `run_at <= now` to the
/// claim scan. A task that a dispatch gate holds back stays `PENDING` too.
///
/// A delayed retry (`run_at = now + backoff`, issue #1069) is therefore a real
/// time-based block. The driver returns [`RunState::WaitingTimer`](crate::RunState),
/// a no-progress state. A poll before the deadline neither re-runs the body nor
/// spins to `Stuck`. The caller advances the clock and drives again.
pub fn has_pending_activity(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<bool> {
    let exists: bool = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM harvest_tasks WHERE exec_id = ?1 AND state = 'PENDING')",
        )?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?;
    Ok(exists)
}

/// One `PENDING` task of a run, as [`pending_tasks`] lists it.
pub struct PendingTask {
    /// The activity id of the task.
    pub activity_id: ActivityExecId,
    /// The activity name.
    pub name: String,
    /// The count of the attempts that the task consumed.
    pub attempt: u32,
    /// `true` when the row froze its defaults. A remote verdict freezes
    /// the defaults of the deciding process, so the activity is known.
    pub defaults_frozen: bool,
}

/// List the PENDING tasks of `exec_id` in queue order (issue #2021).
pub fn pending_tasks(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<Vec<PendingTask>> {
    let mut stmt = conn.prepare_cached(
        "SELECT activity_id, name, attempt, defaults_frozen FROM harvest_tasks \
         WHERE exec_id = ?1 AND state = 'PENDING' ORDER BY seq",
    )?;
    let rows = stmt.query_map(params![exec_id.to_string()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, bool>(3)?,
        ))
    })?;
    let mut tasks = Vec::new();
    for row in rows {
        let (activity_id, name, attempt, defaults_frozen) = row?;
        let activity_id = activity_id
            .parse()
            .map_err(|_| SqliteError::corrupt("activity_id"))?;
        let attempt = u32::try_from(attempt).map_err(|_| SqliteError::corrupt("attempt"))?;
        tasks.push(PendingTask {
            activity_id,
            name,
            attempt,
            defaults_frozen,
        });
    }
    Ok(tasks)
}

/// Requeue a task for another attempt at `run_at`, recording the consumed
/// attempt.
///
/// The task keeps its `seq`, the ready-queue ordering key. Use this for a
/// FUTURE-`run_at` back-off retry. Its future `run_at` keeps it out of the
/// `run_at <= now` window of [`next_ready_task`], so it yields to siblings.
/// Its low `seq` then leaves the existing order undisturbed. For an IMMEDIATE
/// (zero-delay) retry, use [`requeue_task_to_back`] instead.
///
/// `last_error` is the failed attempt's message. The next attempt reads it as
/// `ActivityContext::previous_failure` (issue #2024).
///
/// `schedule_to_start_at` is the new start deadline of a task with a start
/// budget, as on Postgres, where a retry gets a new `scheduled_at`. `None`
/// keeps the stored deadline.
pub fn requeue_task(
    conn: &Connection,
    task_id: &str,
    attempt: u32,
    run_at: i64,
    schedule_to_start_at: Option<i64>,
    last_error: &str,
) -> SqliteResult<()> {
    conn.prepare_cached(&format!(
        "UPDATE harvest_tasks SET state = 'PENDING', attempt = ?4, run_at = ?2, last_error = ?5, \
         rate_deferred = 0, {RESTART_START_BUDGET} WHERE task_id = ?1"
    ))?
    .execute(params![
        task_id,
        run_at,
        schedule_to_start_at,
        i64::from(attempt),
        last_error
    ])?;
    Ok(())
}

/// Requeue a task for another attempt at `run_at` at the **BACK** of the ready
/// queue, with a fresh, highest `seq` (issue #1068).
///
/// This is the fairness variant of [`requeue_task`], for an IMMEDIATE (zero-delay)
/// retry. Its `run_at <= now`, so the failed task is claimable again in the SAME
/// drain pass. [`next_ready_task`] selects the oldest ready task
/// (`ORDER BY seq LIMIT 1`). With its ORIGINAL lower `seq`, the task would select
/// itself again before any ready SIBLING. A low-index `ctx.race()` branch that
/// retries with zero delay could then monopolize the drain. It could settle the
/// race before a faster sibling ever runs.
///
/// A fresh `MAX(seq) + 1` from [`next_task_seq`], the allocator that
/// [`enqueue_activity`] uses, sorts the task AFTER every queued task. So the claim
/// loop gives every other ready sibling a turn first: round-robin fairness.
/// Outside a race the activity has no siblings, so the bump is harmless. It is
/// claimed again at once.
///
/// `last_error` and the start deadline have the same role as in
/// [`requeue_task`].
pub fn requeue_task_to_back(
    conn: &Connection,
    task_id: &str,
    attempt: u32,
    run_at: i64,
    schedule_to_start_at: Option<i64>,
    last_error: &str,
) -> SqliteResult<()> {
    let seq = next_task_seq(conn)?;
    conn.prepare_cached(&format!(
        "UPDATE harvest_tasks SET state = 'PENDING', attempt = ?4, run_at = ?2, seq = ?5, \
         last_error = ?6, rate_deferred = 0, {RESTART_START_BUDGET} WHERE task_id = ?1"
    ))?
    .execute(params![
        task_id,
        run_at,
        schedule_to_start_at,
        i64::from(attempt),
        seq,
        last_error
    ])?;
    Ok(())
}

/// Persist `details` as the task's latest heartbeat checkpoint (issue #2024).
///
/// Last write wins. The write is one autocommit `UPDATE`, because the body
/// runs outside any transaction. The row stores the column form of the
/// codecs of `conn`, as the Postgres heartbeat flusher does. The next
/// attempt decodes it.
pub fn record_heartbeat(conn: &Connection, task_id: &str, details: &Value) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET heartbeat_details = harvest_encode_column(?2) \
         WHERE task_id = ?1",
    )?
    .execute(params![task_id, serde_json::to_string(details)?])?;
    Ok(())
}

/// Cancel a still-open (`PENDING`/`RUNNING`) activity task of run `exec_id` by
/// its `activity_id`, flipping it to `CANCELLED`. Returns the activity name and
/// the queue of the cancelled row, or `None` when no row was cancelled. The
/// race-loser metrics read both, as the Postgres cancel returns them.
///
/// The loser-cancellation primitive for a losing activity branch of a resolved
/// `ctx.race()` (issue #600). It mirrors the Postgres `queue::cancel_activity_task`.
/// An activity whose real completion beat the cancellation is already `DONE`. It
/// matches nothing and returns `None`, so no synthetic event shadows its real
/// terminal event. A `CANCELLED` row is terminal for this queue:
/// [`next_ready_task`] only selects `state = 'PENDING'`, so a cancelled
/// loser never runs again.
///
/// A race loser that a recorded fork holds is `CANCELLED` with the mark
/// [`FORK_HOLD_ERROR`](autumn_harvest::fork_plan::FORK_HOLD_ERROR). The
/// cancel matches it too, so the fork gets the loser terminal of its race.
/// The row then stores `reason` as its error, as on Postgres. That clears the
/// mark, so a second cancel of the same loser matches nothing.
pub fn cancel_activity_task(
    conn: &Connection,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    reason: &str,
) -> SqliteResult<Option<(String, String)>> {
    Ok(conn
        .prepare_cached(CANCEL_ACTIVITY_TASK_SQL)?
        .query_row(
            params![
                exec_id.to_string(),
                activity_id.to_string(),
                autumn_harvest::fork_plan::FORK_HOLD_ERROR,
                reason
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

/// The run's own id lets `idx_harvest_tasks_exec_state_seq` find the task (issue
/// #2429).
/// The task table keeps finished rows, so an `activity_id` match alone scans it.
const CANCEL_ACTIVITY_TASK_SQL: &str = "UPDATE harvest_tasks SET state = 'CANCELLED', \
       last_error = ?4 \
     WHERE exec_id = ?1 AND activity_id = ?2 \
       AND (state IN ('PENDING', 'RUNNING') OR (state = 'CANCELLED' AND last_error = ?3)) \
     RETURNING name, queue";

/// Cancel the open task of an activity that the fork record settles, and
/// store `mark` as its error. Returns `true` iff a row was cancelled.
///
/// A served activity gets its outcome from the record, so no worker runs
/// it. A held race loser keeps the mark, so its race still finds it. This
/// mirrors the cancel in the Postgres `serve_recorded_activities`.
///
/// # Errors
///
/// Returns a persistence error.
pub fn settle_fork_task(
    conn: &Connection,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    mark: &str,
) -> SqliteResult<bool> {
    let n = conn
        .prepare_cached(
            "UPDATE harvest_tasks SET state = 'CANCELLED', last_error = ?3 \
             WHERE exec_id = ?1 AND activity_id = ?2 AND state IN ('PENDING', 'RUNNING')",
        )?
        .execute(params![exec_id.to_string(), activity_id.to_string(), mark])?;
    Ok(n > 0)
}

// ── Durable timers ───────────────────────────────────────────────────────────

pub fn enqueue_timer(
    conn: &Connection,
    exec_id: ExecutionId,
    timer_id: &str,
    fire_at: i64,
) -> SqliteResult<()> {
    // `INSERT OR REPLACE`, not `OR IGNORE`, so a timer id can be RE-ARMED under the
    // same name after a prior fire (the poll-loop idiom). The caller
    // (`apply_commands`) only reaches this for a new arm. Occurrence idempotency
    // (`store::pending_timer_arms == 0`) guarantees no *pending* arm of this id.
    // So a conflicting `(exec_id, timer_id)` row is a spent (`fired = 1`) row of a
    // previous arm, and the fresh arm can supersede it. `OR IGNORE` would keep the
    // spent row and wedge the re-arm at `Stuck`.
    // A fresh monotonic `arm_seq` sorts this arm AFTER every earlier timer (issue
    // #1069). The replace deletes the spent row and inserts a new one. So a re-arm
    // gets a NEW, higher `arm_seq` and sorts after any sibling armed with it.
    let arm_seq = next_timer_arm_seq(conn)?;
    conn.prepare_cached(
        "INSERT OR REPLACE INTO harvest_timers (timer_id, exec_id, fire_at, fired, arm_seq) \
         VALUES (?1, ?2, ?3, 0, ?4)",
    )?
    .execute(params![timer_id, exec_id.to_string(), fire_at, arm_seq])?;
    Ok(())
}

/// Arm the durable row of an awaited cancellable timer (issue #2029). Returns
/// `true` if it inserted a row.
///
/// A parked `TimerHandle::await_fire` pushes its arm again on every replay.
/// An unfired row keeps its `fire_at`, so the deadline runs from the first
/// await, as on Postgres. A spent row of an earlier arm is replaced.
pub fn arm_awaited_timer(
    conn: &Connection,
    exec_id: ExecutionId,
    timer_id: &str,
    fire_at: i64,
) -> SqliteResult<bool> {
    let unfired: Option<i64> = conn
        .prepare_cached(
            "SELECT 1 FROM harvest_timers WHERE exec_id = ?1 AND timer_id = ?2 AND fired = 0",
        )?
        .query_row(params![exec_id.to_string(), timer_id], |row| row.get(0))
        .optional()?;
    if unfired.is_some() {
        return Ok(false);
    }
    enqueue_timer(conn, exec_id, timer_id, fire_at)?;
    Ok(true)
}

/// How many lanes of a drain the ready tasks of `exec_id` can fill, at most
/// `cap`. `None` when any session task is ready, because the session orders
/// its members.
///
/// The count reads no gate. A lane that finds no task to claim ends.
pub fn ready_lanes(
    conn: &Connection,
    exec_id: ExecutionId,
    now: i64,
    cap: usize,
) -> SqliteResult<Option<usize>> {
    let (ready, session): (i64, bool) = conn
        .prepare_cached(
            "SELECT (SELECT COUNT(*) FROM (SELECT 1 FROM harvest_tasks \
               WHERE state = 'PENDING' AND exec_id = ?1 AND run_at <= ?2 LIMIT ?3)), \
             EXISTS (SELECT 1 FROM harvest_tasks \
               WHERE state = 'PENDING' AND exec_id = ?1 AND run_at <= ?2 \
                 AND (session_id IS NOT NULL OR name = '__harvest_session_acquire' \
                   OR name = '__harvest_session_release' \
                   OR name = '__harvest_session_drop_release'))",
        )?
        .query_row(
            params![
                exec_id.to_string(),
                now,
                i64::try_from(cap).unwrap_or(i64::MAX)
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
    Ok((!session).then(|| usize::try_from(ready).unwrap_or(0)))
}

/// Return the ids of all unfired timers for `exec_id` whose deadline has passed.
pub fn due_timers(conn: &Connection, exec_id: ExecutionId, now: i64) -> SqliteResult<Vec<String>> {
    // The secondary `arm_seq` key fires equal-deadline timers in `TimerStarted`
    // append order. The core matcher requires that order (issue #1069).
    let mut stmt = conn.prepare_cached(
        "SELECT timer_id FROM harvest_timers \
         WHERE exec_id = ?1 AND fired = 0 AND fire_at <= ?2 ORDER BY fire_at, arm_seq",
    )?;
    let rows = stmt.query_map(params![exec_id.to_string(), now], |row| {
        row.get::<_, String>(0)
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

/// Return every unfired timer of `exec_id` that is due (`fire_at <= now`), with
/// its `fire_at`, oldest deadline first.
///
/// The signal ingest ([`SignalIngest`](crate::worker::SignalIngest)) reads this
/// once per plan (issue #2020). Take a `wait_for_signal_timeout` deadline at or
/// before a signal arrival (`fire_at <= received_at`). Its `TimerFired` goes
/// ahead of the `SignalReceived`, so a late signal cannot flip the race (issue
/// #476). Ties go to the timer, as in the Postgres `merge_wake_events` rule. A due
/// deadline after the signal arrival fires after it, in
/// [`fire_due_timers`](crate::worker::fire_due_timers).
pub fn due_timers_with_deadlines(
    conn: &Connection,
    exec_id: ExecutionId,
    now: i64,
) -> SqliteResult<Vec<(String, i64)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT timer_id, fire_at FROM harvest_timers \
         WHERE exec_id = ?1 AND fired = 0 AND fire_at <= ?2 \
         ORDER BY fire_at, arm_seq",
    )?;
    let rows = stmt.query_map(params![exec_id.to_string(), now], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

/// True if `exec_id` has any armed (unfired) durable timer — the ground-truth
/// signal a no-progress cycle is genuinely waiting on a not-yet-due timer.
pub fn has_unfired_timer(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<bool> {
    let count: i64 = conn
        .prepare_cached("SELECT COUNT(*) FROM harvest_timers WHERE exec_id = ?1 AND fired = 0")?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?;
    Ok(count > 0)
}

pub fn mark_timer_fired(
    conn: &Connection,
    exec_id: ExecutionId,
    timer_id: &str,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_timers SET fired = 1 WHERE exec_id = ?1 AND timer_id = ?2",
    )?
    .execute(params![exec_id.to_string(), timer_id])?;
    Ok(())
}

/// Delete a single still-pending (`fired = 0`) durable timer row by its
/// `timer_id`. A no-op if the timer already fired or does not exist.
///
/// The loser-cancellation primitive for a losing timer branch of a resolved
/// `ctx.race()` (issue #600). It also removes the deadline timer of a
/// `wait_for_signal_timeout` / `receive_signal_timeout` whose **signal wins**
/// (issue #476). It mirrors the Postgres `queue::delete_pending_timer`. The delete
/// keeps a stray armed timer from pinning the completed workflow. It also prevents
/// a stray later `TimerFired`.
///
/// Returns `true` iff a row was actually removed. Each later replay cycle pushes
/// the same idempotent teardown again. Once the row is gone, that reports *no*
/// progress, so the decision loop converges instead of spinning on a no-op delete.
pub fn delete_pending_timer(
    conn: &Connection,
    exec_id: ExecutionId,
    timer_id: &str,
) -> SqliteResult<bool> {
    let n = conn
        .prepare_cached(
            "DELETE FROM harvest_timers WHERE exec_id = ?1 AND timer_id = ?2 AND fired = 0",
        )?
        .execute(params![exec_id.to_string(), timer_id])?;
    Ok(n > 0)
}

/// The timer ids of a run, fired or not, or `None` when it has more than `max`.
///
/// The primary key index alone answers this read. A race teardown uses it to
/// skip the delete of each timer that has no row.
pub fn timer_ids_up_to(
    conn: &Connection,
    exec_id: ExecutionId,
    max: usize,
) -> SqliteResult<Option<HashSet<String>>> {
    let limit = i64::try_from(max).unwrap_or(i64::MAX).saturating_add(1);
    let ids = conn
        .prepare_cached("SELECT timer_id FROM harvest_timers WHERE exec_id = ?1 LIMIT ?2")?
        .query_map(params![exec_id.to_string(), limit], |row| row.get(0))?
        .collect::<Result<HashSet<String>, _>>()?;
    Ok((ids.len() <= max).then_some(ids))
}

/// Delete every PENDING task row for an execution (issue #1068).
///
/// The reuse-policy `TerminateIfRunning` case calls it when it seals a
/// still-RUNNING prior. So no orphan task is claimed for a run that is never
/// driven again. Returns the number of rows deleted. DONE and RUNNING rows stay.
/// In the single-writer runtime no drive is in flight during a start call. The
/// orphan reclaim on open resets a crashed mid-claim RUNNING row to PENDING. So
/// PENDING is exactly the set of claimable orphans.
pub fn delete_pending_tasks_for_execution(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("DELETE FROM harvest_tasks WHERE exec_id = ?1 AND state = 'PENDING'")?
        .execute(params![exec_id.to_string()])?)
}

/// Mark each `PENDING` task of `exec_id` `FAILED`, for the seal of a run that
/// a redrive can reopen (issue #3095). `last_error` stays, because a retry
/// reads the error of its previous attempt.
pub fn close_pending_tasks(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_tasks SET state = 'FAILED' WHERE exec_id = ?1 AND state = 'PENDING'",
        )?
        .execute(params![exec_id.to_string()])?)
}

/// Hold each open timer of `exec_id`: `fired` goes from 0 to 2. No timer
/// scan reads a held row. [`release_held_timers`] opens it again.
pub fn hold_open_timers(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("UPDATE harvest_timers SET fired = 2 WHERE exec_id = ?1 AND fired = 0")?
        .execute(params![exec_id.to_string()])?)
}

/// Open each timer of `exec_id` that [`hold_open_timers`] held. A timer keeps
/// its `fire_at`, as on Postgres, so a passed one fires at the next drive.
pub fn release_held_timers(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("UPDATE harvest_timers SET fired = 0 WHERE exec_id = ?1 AND fired = 2")?
        .execute(params![exec_id.to_string()])?)
}

/// The `FAILED` task rows of `exec_id`, newest first.
pub fn closed_tasks(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<Vec<autumn_harvest::dlq_model::ClosedActivityTask>> {
    let mut stmt = conn.prepare_cached(
        "SELECT task_id, activity_id, name FROM harvest_tasks \
         WHERE exec_id = ?1 AND state = 'FAILED' ORDER BY seq DESC",
    )?;
    let rows = stmt
        .query_map(params![exec_id.to_string()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(task_id, activity_id, activity_name)| {
            Ok(autumn_harvest::dlq_model::ClosedActivityTask {
                task_id: task_id
                    .parse()
                    .map_err(|_| SqliteError::corrupt("task_id"))?,
                activity_id: Some(
                    activity_id
                        .parse()
                        .map_err(|_| SqliteError::corrupt("activity_id"))?,
                ),
                activity_name,
            })
        })
        .collect()
}

/// Put the closed task `task_id` back to `PENDING`, due at `due`.
///
/// `shift` is the time that the run was closed, up to `due`. No worker could
/// run the task in that time, so its deadlines move by it.
///
/// A task that ran remotely when the seal closed it gets one more reclaim.
/// Its body may have run, and a late result of that claim must not match.
pub fn reopen_closed_task(
    conn: &Connection,
    task_id: uuid::Uuid,
    due: i64,
    shift: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET state = 'PENDING', run_at = ?2, rate_deferred = 0, \
         reclaims = reclaims + (last_error IS ?4), \
         last_error = CASE WHEN last_error IS ?4 THEN NULL ELSE last_error END, \
         schedule_to_close_at = schedule_to_close_at + ?3, \
         schedule_to_start_at = schedule_to_start_at + ?3 \
         WHERE task_id = ?1 AND state = 'FAILED'",
    )?
    .execute(params![
        task_id.to_string(),
        due,
        shift,
        crate::remote_task::CLOSED_RUN_ERROR
    ])?;
    Ok(())
}

/// Count the starts of the dead-lettered row `original` in the new row
/// `task_id` of its activity.
///
/// The worker reports `attempt + reclaims` as
/// `ActivityContext::earlier_starts`. A new row starts at 0, and a guarded
/// write would then run twice. The dead claim itself is one more start. The
/// count goes to `reclaims`, so the retry budget of the row stays fresh.
pub fn carry_starts(
    conn: &Connection,
    task_id: uuid::Uuid,
    original: uuid::Uuid,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET reclaims = reclaims + COALESCE( \
           (SELECT o.attempt + o.reclaims + 1 FROM harvest_tasks o WHERE o.task_id = ?2), 0) \
         WHERE task_id = ?1",
    )?
    .execute(params![task_id.to_string(), original.to_string()])?;
    Ok(())
}

/// Delete every unfired timer row for an execution (issue #1068).
///
/// It is the companion of [`delete_pending_tasks_for_execution`] for the
/// `TerminateIfRunning` seal. A timer armed by the sealed prior then cannot fire
/// for a run that is never driven again. Returns the number of rows deleted. Fired
/// rows stay as inert audit history.
pub fn delete_unfired_timers_for_execution(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("DELETE FROM harvest_timers WHERE exec_id = ?1 AND fired = 0")?
        .execute(params![exec_id.to_string()])?)
}

/// Delete every unkeyed, undelivered staged signal row for an execution — companion to
/// [`delete_pending_tasks_for_execution`] / [`delete_unfired_timers_for_execution`]
/// for the `TerminateIfRunning` seal. A signal staged against a sealed prior can
/// never be delivered, because the prior is never driven again. Retention removes
/// it only with the whole run (issue #2031). Returns the number of rows deleted.
/// Delivered rows are left untouched (inert audit history).
///
/// A row with an idempotency key stays (issues #2026 and #2028). It is the
/// dedup record of its key, so a retry of the key after the seal still reports
/// delivered, as on Postgres. No pull primitive consumes it again.
pub fn delete_undelivered_signals_for_execution(
    conn: &Connection,
    exec_id: ExecutionId,
) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(DELETE_UNDELIVERED_SIGNALS_SQL)?
        .execute(params![exec_id.to_string()])?)
}

/// The statement of [`delete_undelivered_signals_for_execution`].
const DELETE_UNDELIVERED_SIGNALS_SQL: &str = "DELETE FROM harvest_signals \
     WHERE exec_id = ?1 AND delivered = 0 AND idempotency_key IS NULL";

/// Move every undelivered signal of `from` to `to` (issue #2023).
///
/// A continue-as-new calls it in the seal transaction, so a signal staged
/// before the hand-off reaches the successor. Delivered rows stay with `from`
/// as audit history, as on Postgres. Returns the number of rows moved.
pub fn move_undelivered_signals(
    conn: &Connection,
    from: ExecutionId,
    to: ExecutionId,
) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_signals SET exec_id = ?2 WHERE exec_id = ?1 AND delivered = 0",
        )?
        .execute(params![from.to_string(), to.to_string()])?)
}

/// Move every signal of `from` to the retry run `to`, as undelivered (issue
/// #2029).
///
/// Postgres moves the whole mailbox to a workflow retry and marks it
/// unconsumed. The retry replays from a new history, so it reads each signal
/// again. Returns the number of rows moved.
pub fn move_all_signals_to_retry(
    conn: &Connection,
    from: ExecutionId,
    to: ExecutionId,
) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_signals SET exec_id = ?2, delivered = 0 WHERE exec_id = ?1",
        )?
        .execute(params![from.to_string(), to.to_string()])?)
}

#[cfg(test)]
mod tests {
    use rusqlite::{Connection, params};

    use autumn_harvest::ExecutionId;

    use super::{
        CANCEL_ACTIVITY_TASK_SQL, DELETE_UNDELIVERED_SIGNALS_SQL, NEXT_TIMER_ARM_SEQ_SQL,
        RECLAIM_ORPHANED_RUNNING_SQL, cancel_activity_task, claim_next_ready_task_tx,
        delete_undelivered_signals_for_execution, due_timers, due_timers_with_deadlines,
        enqueue_activity, enqueue_timer, reclaim_orphaned_running, reclaim_running_for_execution,
        requeue_task, requeue_task_to_back,
    };
    use crate::schema;

    // A query that selects a column after the claim columns reads it at
    // `CLAIM_COLUMNS`. So the count must match the list.
    #[test]
    fn the_claim_column_count_matches_the_list() {
        let conn = open();
        let sql = concat!("SELECT ", claim_columns_sql!(), " FROM harvest_tasks");
        let stmt = conn.prepare(sql).unwrap();
        assert_eq!(stmt.column_count(), super::CLAIM_COLUMNS);
    }

    // harvest_signals has no index beyond signal_seq, so this exec-scoped delete
    // would be a full table SCAN without idx_harvest_signals_exec_arrival.
    #[test]
    fn signal_cleanup_delete_uses_an_index_not_a_full_scan() {
        let conn = open();
        let exec = ExecutionId::new();
        delete_undelivered_signals_for_execution(&conn, exec).unwrap();

        let plan: String = conn
            .query_row(
                &format!("EXPLAIN QUERY PLAN {DELETE_UNDELIVERED_SIGNALS_SQL}"),
                params![exec.to_string()],
                |row| row.get::<_, String>(3),
            )
            .unwrap();
        assert!(
            plan.contains("USING INDEX idx_harvest_signals_exec_arrival"),
            "expected an index search, got plan: {plan}"
        );
        assert!(
            !plan.contains("SCAN"),
            "expected no full-table scan, got plan: {plan}"
        );
    }

    // Issue #2429: a resolved race cancels each losing activity. The task
    // table keeps the rows of finished runs, so a scan grows with history.
    #[test]
    fn race_loser_cancel_uses_an_index_not_a_full_scan() {
        let conn = open();
        let exec = ExecutionId::new();
        let activity = autumn_harvest::ActivityExecId::new();
        cancel_activity_task(&conn, exec, activity, "lost").unwrap();

        let plan: String = conn
            .query_row(
                &format!("EXPLAIN QUERY PLAN {CANCEL_ACTIVITY_TASK_SQL}"),
                params![
                    exec.to_string(),
                    activity.to_string(),
                    autumn_harvest::fork_plan::FORK_HOLD_ERROR,
                    "lost"
                ],
                |row| row.get::<_, String>(3),
            )
            .unwrap();
        assert!(
            plan.contains("USING INDEX idx_harvest_tasks_exec_state_seq"),
            "expected an index search, got plan: {plan}"
        );
        assert!(
            !plan.contains("SCAN"),
            "expected no full-table scan, got plan: {plan}"
        );
    }

    /// Every step of the query plan of `sql`, with `params` bound.
    fn plan_of(conn: &Connection, sql: &str, params: impl rusqlite::Params) -> String {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let steps: Vec<String> = stmt
            .query_map(params, |row| row.get(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        steps.join(" | ")
    }

    // Each open runs the reclaim. A finished task keeps its input until
    // retention removes it, so a scan makes each open read the whole history.
    #[test]
    fn the_reclaim_at_an_open_reads_only_the_live_tasks() {
        let conn = open();

        let plan = plan_of(&conn, RECLAIM_ORPHANED_RUNNING_SQL, []);

        assert!(
            plan.contains("USING INDEX idx_harvest_tasks_live_queue"),
            "expected the index of the live tasks, got plan: {plan}"
        );
    }

    // A run keeps its finished task rows. A claim that reads each of them, or
    // sorts the ready ones, grows with the activities of the run.
    #[test]
    fn the_claim_seeks_the_first_pending_task_and_sorts_nothing() {
        let conn = open();
        let exec = ExecutionId::new().to_string();

        for served in [None, Some(r#"["default"]"#)] {
            let plan = plan_of(
                &conn,
                super::CLAIM_NEXT_READY_TASK_SQL,
                params![exec, 0, -1, served, "v1", None::<String>, 0],
            );

            assert!(
                plan.contains(
                    "USING INDEX idx_harvest_tasks_exec_state_seq (exec_id=? AND state=? AND seq>?)"
                ),
                "expected a seek on the run and the state, got plan: {plan}"
            );
            assert!(!plan.contains("TEMP B-TREE"), "expected no sort: {plan}");
            assert!(
                !plan.contains("SCAN harvest_tasks"),
                "expected no scan: {plan}"
            );
        }
    }

    /// The reclaim flips the `RUNNING` rows of its own run back to `PENDING`
    /// (issue #2024). It leaves a finished row and a row of another run alone.
    /// A run with no `RUNNING` row reclaims nothing.
    #[test]
    fn the_reclaim_flips_only_the_running_rows_of_its_run() {
        let conn = open();
        let exec = ExecutionId::new();
        let other = ExecutionId::new();
        enqueue(&conn, exec, "stranded", 0);
        enqueue(&conn, exec, "done", 0);
        enqueue(&conn, other, "foreign", 0);
        conn.execute_batch(
            "UPDATE harvest_tasks SET state = 'RUNNING' WHERE name IN ('stranded', 'foreign'); \
             UPDATE harvest_tasks SET state = 'DONE' WHERE name = 'done';",
        )
        .unwrap();

        assert_eq!(reclaim_running_for_execution(&conn, exec).unwrap(), 1);
        assert_eq!(reclaim_running_for_execution(&conn, exec).unwrap(), 0);
        assert_eq!(
            reclaim_running_for_execution(&conn, ExecutionId::new()).unwrap(),
            0
        );

        let state = |name: &str| -> String {
            conn.query_row(
                "SELECT state FROM harvest_tasks WHERE name = ?1",
                params![name],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(state("stranded"), "PENDING");
        assert_eq!(state("done"), "DONE");
        assert_eq!(state("foreign"), "RUNNING");
    }

    /// The `reclaims` count of the task named `name`.
    fn reclaims(conn: &Connection, name: &str) -> i64 {
        conn.query_row(
            "SELECT reclaims FROM harvest_tasks WHERE name = ?1",
            params![name],
            |row| row.get(0),
        )
        .unwrap()
    }

    /// Each reclaim counts on the rows that it flips (issue #3016). A row that
    /// it does not flip keeps its count. A requeue and a finish keep it too.
    #[test]
    fn each_reclaim_counts_on_the_rows_that_it_flips() {
        let conn = open();
        let exec = ExecutionId::new();
        let other = ExecutionId::new();
        enqueue(&conn, exec, "stranded", 0);
        enqueue(&conn, exec, "waiting", 0);
        enqueue(&conn, other, "foreign", 0);
        conn.execute(
            "UPDATE harvest_tasks SET state = 'RUNNING' WHERE name IN ('stranded', 'foreign')",
            [],
        )
        .unwrap();

        assert_eq!(reclaim_running_for_execution(&conn, exec).unwrap(), 1);
        assert_eq!(reclaims(&conn, "stranded"), 1);
        assert_eq!(
            reclaims(&conn, "waiting"),
            0,
            "a PENDING row was not reclaimed"
        );
        assert_eq!(
            reclaims(&conn, "foreign"),
            0,
            "a row of another run keeps its count"
        );

        // The open-time reclaim takes every RUNNING row.
        conn.execute(
            "UPDATE harvest_tasks SET state = 'RUNNING' WHERE name = 'stranded'",
            [],
        )
        .unwrap();
        assert_eq!(reclaim_orphaned_running(&conn).unwrap(), 2);
        assert_eq!(reclaims(&conn, "stranded"), 2);
        assert_eq!(reclaims(&conn, "foreign"), 1);
        assert_eq!(reclaims(&conn, "waiting"), 0);

        // A requeue for a retry keeps the count, so it never goes back.
        let task_id: String = conn
            .query_row(
                "SELECT task_id FROM harvest_tasks WHERE name = 'stranded'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        requeue_task(&conn, &task_id, 1, 0, None, "boom").unwrap();
        assert_eq!(reclaims(&conn, "stranded"), 2);
    }

    /// The claim reads the count of its row (issue #3016).
    #[test]
    fn the_claim_reads_the_reclaim_count() {
        let mut conn = open();
        let exec = ExecutionId::new();
        enqueue(&conn, exec, "first", 0);
        let (tx, task) = claim_next_ready_task_tx(&mut conn, exec, 0)
            .unwrap()
            .unwrap();
        tx.commit().unwrap();
        assert_eq!((task.attempt, task.reclaims), (0, 0));

        assert_eq!(reclaim_running_for_execution(&conn, exec).unwrap(), 1);
        let (tx, task) = claim_next_ready_task_tx(&mut conn, exec, 0)
            .unwrap()
            .unwrap();
        tx.commit().unwrap();
        assert_eq!((task.attempt, task.reclaims), (0, 1));
    }

    // Every drive runs the reclaim, and almost every drive finds no row. The
    // probe must seek the index and build no temporary b-tree. The `UPDATE`
    // builds one, because it changes a column of the index that it searches.
    #[test]
    fn the_reclaim_probe_seeks_the_index_and_builds_no_temp_b_tree() {
        let conn = open();
        let exec = ExecutionId::new().to_string();

        let plan = plan_of(&conn, super::HAS_RUNNING_FOR_EXECUTION_SQL, params![exec]);
        assert!(
            plan.contains(
                "USING COVERING INDEX idx_harvest_tasks_exec_state_seq (exec_id=? AND state=?)"
            ),
            "expected a covering seek on the run and the state, got plan: {plan}"
        );
        assert!(
            !plan.contains("SCAN harvest_tasks"),
            "expected no scan of the table: {plan}"
        );

        let opcodes = |sql: &str| -> Vec<String> {
            let mut stmt = conn.prepare(&format!("EXPLAIN {sql}")).unwrap();
            stmt.query_map(params![exec], |row| row.get(1))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        };
        let ephemeral = |ops: &[String]| ops.iter().any(|op| op == "OpenEphemeral");
        assert!(!ephemeral(&opcodes(super::HAS_RUNNING_FOR_EXECUTION_SQL)));
        assert!(
            ephemeral(&opcodes(super::RECLAIM_RUNNING_FOR_EXECUTION_SQL)),
            "the UPDATE no longer builds a temp b-tree, so the probe may be unneeded"
        );
    }

    /// An `IN` list of more than two constants fills a temporary B-tree on
    /// each claim. Only the served queue list and the list of the full keys
    /// need one. A worker that serves each queue never opens the first one,
    /// and a claim that met no full key never opens the second one.
    #[test]
    fn the_claim_builds_a_temp_b_tree_only_for_its_two_lists() {
        let conn = open();
        let opens = conn
            .prepare(&format!("EXPLAIN {}", super::CLAIM_NEXT_READY_TASK_SQL))
            .unwrap()
            .query_map(
                params![
                    ExecutionId::new().to_string(),
                    0,
                    -1,
                    None::<String>,
                    "",
                    None::<String>,
                    0
                ],
                |row| row.get::<_, String>(1),
            )
            .unwrap()
            .filter(|op| op.as_deref() == Ok("OpenEphemeral"))
            .count();
        assert_eq!(opens, 2);
    }

    fn enqueue(conn: &Connection, exec: ExecutionId, name: &str, run_at: i64) {
        let id = autumn_harvest::ActivityExecId::new();
        let input = serde_json::json!(null);
        enqueue_activity(
            conn, exec, id, name, &input, "default", run_at, None, None, None, None, true,
        )
        .unwrap();
    }

    fn claim_name(conn: &mut Connection, exec: ExecutionId, now: i64) -> Option<String> {
        let (tx, task) = claim_next_ready_task_tx(conn, exec, now).unwrap()?;
        tx.commit().unwrap();
        Some(task.name)
    }

    /// The claim takes the lowest `seq` among the ready `PENDING` tasks of its
    /// own run. It passes a finished task, a task in backoff and a task of
    /// another run.
    #[test]
    fn the_claim_takes_the_oldest_ready_task_of_its_run() {
        let mut conn = open();
        let exec = ExecutionId::new();
        let other = ExecutionId::new();
        enqueue(&conn, exec, "done", 0);
        enqueue(&conn, other, "foreign", 0);
        enqueue(&conn, exec, "backoff", 50);
        enqueue(&conn, exec, "first", 0);
        enqueue(&conn, exec, "second", 0);
        conn.execute(
            "UPDATE harvest_tasks SET state = 'DONE' WHERE name = 'done'",
            [],
        )
        .unwrap();

        assert_eq!(claim_name(&mut conn, exec, 10).as_deref(), Some("first"));
        assert_eq!(claim_name(&mut conn, exec, 10).as_deref(), Some("second"));
        assert_eq!(claim_name(&mut conn, exec, 10), None, "backoff is not due");
        assert_eq!(claim_name(&mut conn, exec, 50).as_deref(), Some("backoff"));
        assert_eq!(claim_name(&mut conn, other, 10).as_deref(), Some("foreign"));
    }

    /// A zero-delay retry moves its task behind each ready sibling (issue
    /// #1068). The claim reads the new `seq` through the index.
    #[test]
    fn the_claim_follows_a_requeue_to_the_back() {
        let mut conn = open();
        let exec = ExecutionId::new();
        enqueue(&conn, exec, "retried", 0);
        enqueue(&conn, exec, "sibling", 0);
        let (tx, task) = claim_next_ready_task_tx(&mut conn, exec, 0)
            .unwrap()
            .unwrap();
        tx.commit().unwrap();
        assert_eq!(task.name, "retried");

        requeue_task_to_back(&conn, &task.task_id, 1, 0, None, "boom").unwrap();

        assert_eq!(claim_name(&mut conn, exec, 0).as_deref(), Some("sibling"));
        assert_eq!(claim_name(&mut conn, exec, 0).as_deref(), Some("retried"));
    }

    // Issue #2429: each timer arm reads the largest arm_seq. Fired timers stay
    // in the table, so without an index the read grows with history.
    #[test]
    fn next_timer_arm_seq_reads_an_index_not_every_timer() {
        let conn = open();
        let plan: String = conn
            .query_row(
                &format!("EXPLAIN QUERY PLAN {NEXT_TIMER_ARM_SEQ_SQL}"),
                [],
                |row| row.get::<_, String>(3),
            )
            .unwrap();
        assert!(
            plan.contains("USING COVERING INDEX idx_harvest_timers_arm_seq"),
            "expected an index search, got plan: {plan}"
        );
    }

    // Issue #2429: the cancel touches the open task of its own run only.
    #[test]
    fn race_loser_cancel_touches_only_its_open_task() {
        let conn = open();
        let (exec, other) = (ExecutionId::new(), ExecutionId::new());
        let activity = autumn_harvest::ActivityExecId::new();
        for (task, run, state) in [
            ("open", exec, "RUNNING"),
            ("done", exec, "DONE"),
            ("other", other, "PENDING"),
        ] {
            conn.execute(
                "INSERT INTO harvest_tasks \
                 (task_id, exec_id, activity_id, name, input_json, queue, state, attempt, run_at, \
                  seq, scheduled_at) \
                 VALUES (?1, ?2, ?3, 'a', '1', 'default', ?4, 1, 0, 0, 0)",
                params![task, run.to_string(), activity.to_string(), state],
            )
            .unwrap();
        }

        assert_eq!(
            cancel_activity_task(&conn, exec, activity, "lost").unwrap(),
            Some(("a".to_owned(), "default".to_owned()))
        );
        assert_eq!(
            super::task_state(&conn, "open").unwrap().as_deref(),
            Some("CANCELLED")
        );
        assert_eq!(
            super::task_state(&conn, "done").unwrap().as_deref(),
            Some("DONE")
        );
        assert_eq!(
            super::task_state(&conn, "other").unwrap().as_deref(),
            Some("PENDING")
        );
        assert_eq!(
            cancel_activity_task(&conn, exec, activity, "lost").unwrap(),
            None
        );
    }

    // Issue #2028: a seal deletes the unkeyed undelivered rows. A keyed row
    // stays, so a retry of its key still dedupes. Delivered rows stay too.
    #[test]
    fn a_seal_keeps_keyed_and_delivered_signal_rows() {
        let conn = open();
        schema::migrate(&conn).unwrap();
        let exec = ExecutionId::new();
        conn.execute(
            "INSERT INTO harvest_signals (exec_id, name, payload_json, delivered, idempotency_key) \
             VALUES (?1, 'a', '1', 0, NULL), (?1, 'b', '1', 0, 'k'), (?1, 'c', '1', 1, NULL)",
            params![exec.to_string()],
        )
        .unwrap();

        assert_eq!(
            delete_undelivered_signals_for_execution(&conn, exec).unwrap(),
            1
        );
        let mut stmt = conn
            .prepare("SELECT name FROM harvest_signals ORDER BY name")
            .unwrap();
        let names: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(names, ["b", "c"]);
    }

    // Issue #2020: the bounded signal read must stream rows in arrival order.
    // A temporary sort would first load every staged row, payload and all.
    #[test]
    fn the_pending_signal_read_uses_an_index_for_its_order() {
        let conn = open();
        let exec = ExecutionId::new();
        let mut stmt = conn
            .prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                crate::store::PENDING_SIGNALS_SQL
            ))
            .unwrap();
        let plan: Vec<String> = stmt
            .query_map(params![exec.to_string()], |row| row.get::<_, String>(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let plan = plan.join(" | ");
        assert!(
            plan.contains("USING INDEX"),
            "expected an index search: {plan}"
        );
        assert!(!plan.contains("TEMP B-TREE"), "expected no sort: {plan}");
    }

    fn open() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        crate::codec::install_identity(&conn).unwrap();
        conn
    }

    // Issue #1069: the `arm_seq` tie-break fires equal-`fire_at` timers in arm
    // order. The tie order of `ORDER BY fire_at` alone is *unspecified*. It may
    // match arm order by chance. So the falsifiable proof lives in the reversed-history
    // control in `tests/timer_arm_order.rs`. This test pins the guarantee. Arm
    // order (a, z) is the reverse of insertion (rowid) order (z, a).
    #[test]
    fn due_timers_break_equal_deadlines_by_arm_seq() {
        let conn = open();
        let exec = ExecutionId::new();
        conn.execute(
            "INSERT INTO harvest_timers (timer_id, exec_id, fire_at, fired, arm_seq) \
             VALUES ('z', ?1, 100, 0, 1)",
            params![exec.to_string()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO harvest_timers (timer_id, exec_id, fire_at, fired, arm_seq) \
             VALUES ('a', ?1, 100, 0, 0)",
            params![exec.to_string()],
        )
        .unwrap();

        assert_eq!(
            due_timers(&conn, exec, 200).unwrap(),
            vec!["a".to_string(), "z".to_string()],
            "equal-deadline timers must fire in arm_seq order"
        );
        // The signal-interleave query carries the same tie-break.
        assert_eq!(
            due_timers_with_deadlines(&conn, exec, 200).unwrap(),
            vec![("a".to_string(), 100), ("z".to_string(), 100)],
            "due_timers_with_deadlines must apply the same arm_seq tie-break"
        );
    }

    // `enqueue_timer` assigns a strictly increasing `arm_seq` in call order. So two
    // timers armed in one batch (the `join!` case) fire in `TimerStarted` order. A
    // re-arm of the same id gets a fresh, higher `arm_seq`, not the spent value.
    /// A session orders its members. So one ready session task keeps the run
    /// on one lane, also behind more other tasks than there are lanes.
    #[test]
    fn a_session_task_behind_the_cap_still_counts() {
        let conn = open();
        let exec = ExecutionId::new();
        for name in ["a", "b", "member"] {
            enqueue(&conn, exec, name, 0);
        }
        assert_eq!(super::ready_lanes(&conn, exec, 0, 2).unwrap(), Some(2));
        assert_eq!(super::ready_lanes(&conn, exec, 0, 9).unwrap(), Some(3));
        conn.execute(
            "UPDATE harvest_tasks SET session_id = 's' WHERE name = 'member'",
            [],
        )
        .unwrap();
        assert_eq!(super::ready_lanes(&conn, exec, 0, 2).unwrap(), None);
    }

    #[test]
    fn enqueue_timer_assigns_monotonic_arm_seq_including_on_rearm() {
        let conn = open();
        let exec = ExecutionId::new();
        enqueue_timer(&conn, exec, "a", 100).unwrap();
        enqueue_timer(&conn, exec, "b", 100).unwrap();
        let seq = |id: &str| -> i64 {
            conn.query_row(
                "SELECT arm_seq FROM harvest_timers WHERE exec_id = ?1 AND timer_id = ?2",
                params![exec.to_string(), id],
                |r| r.get(0),
            )
            .unwrap()
        };
        assert!(seq("a") < seq("b"), "a armed before b sorts first");
        // Both share fire_at=100, so due order follows arm order.
        assert_eq!(
            due_timers(&conn, exec, 200).unwrap(),
            vec!["a".to_string(), "b".to_string()],
        );

        // Re-arm "a" (the poll-loop idiom) — it must get a fresh arm_seq ABOVE b's.
        enqueue_timer(&conn, exec, "a", 100).unwrap();
        assert!(
            seq("a") > seq("b"),
            "a re-armed after b must get a fresh higher arm_seq, not keep its stale one"
        );
    }
}
