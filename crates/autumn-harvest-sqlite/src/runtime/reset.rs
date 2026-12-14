//! Reset of a workflow run.
//!
//! The rules follow the Postgres `reset_workflow_execution`:
//!
//! - A reset makes a new run with the same workflow id. It copies the source
//!   events up to the reset point with the same `seq` values and the same
//!   bytes, then appends `WorkflowResetFork`.
//! - The source gets `WorkflowResetTerminated` as one more event and ends
//!   `TERMINATED`. Its open tasks are cancelled, its unfired timers are
//!   removed, and its undelivered signals are dropped or copied to the new
//!   run. The parent-close policy of each detached child applies.
//! - A reset of a fork stays a fork. The new run gets the effects mode and
//!   the overrides of that fork again.
//!
//! The planners in [`autumn_harvest::reset_plan`] choose and check the reset
//! point, so both backends accept the same points.

use autumn_harvest::event::ForkEffects;
use autumn_harvest::reset_plan::{
    ResetPlan, ResetPoint, ResetResult, ResetSignalReapplyPolicy, ResetSkipReason,
    WorkflowResetError, WorkflowResetRequest, batch_skip_reason, resolve_reset_point,
    skip_reason_to_error, validate_reset_point,
};
use autumn_harvest::types::StartSource;
use autumn_harvest::{ExecutionId, WorkflowEvent};

use crate::error::{SqliteError, SqliteResult};
use crate::reset::{self as stored, ResetSource};
use crate::{composition, history_cap, queue, store};

use super::SqliteRuntime;
use super::run_rows::successor_config;

/// The most fork ancestors that a reset reads, as on Postgres.
const MAX_FORK_LINEAGE: usize = 64;

/// The states that a reset seals without the terminal opt-in.
const LIVE_STATES: &[&str] = &["RUNNING", "PAUSED"];

/// The states that a reset seals with the terminal opt-in of batch reset and
/// DAG retry.
const RETRYABLE_STATES: &[&str] = &["RUNNING", "PAUSED", "FAILED", "CANCELLED", "TIMED_OUT"];

/// A reset point that passed every check, with the source rows it read.
struct CheckedReset {
    /// The source row.
    source: ResetSource,
    /// The stored source events as `(seq, event_json)`.
    rows: Vec<(i64, String)>,
    /// The decoded source events.
    events: Vec<WorkflowEvent>,
    /// The request with a resolved event id.
    request: WorkflowResetRequest,
    /// The plan of the resolved point.
    plan: ResetPlan,
}

/// Refuse a source in a state that the request cannot seal, or a child run.
fn gate_source(
    exec: ExecutionId,
    source: &ResetSource,
    allow_terminal_source: bool,
) -> Result<(), WorkflowResetError> {
    let sealable = if allow_terminal_source {
        RETRYABLE_STATES
    } else {
        LIVE_STATES
    };
    if !sealable.contains(&source.state.as_str()) {
        return Err(WorkflowResetError::TerminalSource {
            exec_id: exec,
            state: source.state.clone(),
        });
    }
    if let Some(parent) = source.parent {
        return Err(WorkflowResetError::ChildWorkflow {
            exec_id: exec,
            parent_id: parent.as_uuid(),
        });
    }
    Ok(())
}

/// Whether a row with `start_source` is a fork. A reset of a fork keeps the
/// `fork` provenance, so it stays a fork.
fn is_fork(start_source: Option<&str>) -> bool {
    start_source == Some(StartSource::Fork.as_str())
}

/// Refuse a fork whose lineage reaches an erased run, or cannot be walked.
///
/// The walk follows `start_source_ref` while the row is a fork. A missing or
/// malformed link, or a lineage past [`MAX_FORK_LINEAGE`] links, cannot
/// prove the lineage clean. So the walk fails closed, as on Postgres. The
/// texts of the refusals are the Postgres texts.
fn check_fork_lineage(
    conn: &rusqlite::Connection,
    exec: ExecutionId,
    source: &ResetSource,
) -> SqliteResult<()> {
    let lineage = |reason: String| {
        SqliteError::Reset(WorkflowResetError::ForkLineage {
            exec_id: exec,
            reason,
        })
    };
    let malformed = |child: ExecutionId| {
        lineage(format!(
            "the fork lineage of workflow execution {child} has a malformed source reference, \
             so its erasure cannot be ruled out"
        ))
    };
    let mut current = (
        is_fork(source.start_source.as_deref()),
        source.start_source_ref.clone(),
    );
    let mut child = exec;
    for _ in 0..MAX_FORK_LINEAGE {
        let (true, reference) = current else {
            return Ok(());
        };
        let Some(parent) = reference.and_then(|r| r.parse::<ExecutionId>().ok()) else {
            return Err(malformed(child));
        };
        let Some((input, start_source, start_source_ref)) =
            stored::lineage_link(conn, &parent.to_string())?
        else {
            return Err(lineage(format!(
                "fork lineage ancestor {parent} no longer exists on this shard, so its erasure \
                 cannot be ruled out"
            )));
        };
        if autumn_harvest::erase::execution_input_is_erased(&input) {
            return Err(SqliteError::Reset(WorkflowResetError::ErasedSource {
                exec_id: parent,
            }));
        }
        child = parent;
        current = (is_fork(start_source.as_deref()), start_source_ref);
    }
    match current {
        (true, Some(_)) => Err(lineage(format!(
            "the fork lineage is deeper than {MAX_FORK_LINEAGE} links, so no erased ancestor \
             can be ruled out"
        ))),
        (true, None) => Err(malformed(child)),
        (false, _) => Ok(()),
    }
}

/// The history cap that a new run with `events` events and `bytes` stored
/// bytes reaches, as a reset refusal.
fn cap_refusal(
    policy: autumn_harvest::WorkflowHistoryPolicy,
    events: u64,
    bytes: u64,
    workflow_type: &str,
) -> Option<WorkflowResetError> {
    history_cap::breach(policy, events, bytes, workflow_type).map(|reason| match reason {
        history_cap::HistoryCapReason::HistoryCapExceeded { count, cap, .. } => {
            WorkflowResetError::HistoryCapReached {
                measure: "events",
                observed: count,
                cap,
            }
        }
        history_cap::HistoryCapReason::HistoryBytesCapExceeded { bytes, cap, .. } => {
            WorkflowResetError::HistoryCapReached {
                measure: "bytes",
                observed: bytes,
                cap,
            }
        }
    })
}

impl SqliteRuntime {
    /// Plan a reset of `exec` and write nothing.
    ///
    /// The checks are those of [`reset`](Self::reset). The plan also counts
    /// the open work of the source. That is the tasks to cancel, the timers
    /// to remove, and the signals to drop or to copy.
    ///
    /// # Errors
    ///
    /// The errors of [`reset`](Self::reset).
    pub fn preview_reset(
        &mut self,
        exec: ExecutionId,
        request: WorkflowResetRequest,
    ) -> SqliteResult<ResetPlan> {
        self.seal_if_overdue(exec)?;
        let checked = check_reset(&self.conn, exec, request, MutexCheck::BeforePoint)?;
        let mut plan = checked.plan;
        count_open_work(&self.conn, exec, checked.request.signal_reapply, &mut plan)?;
        Ok(plan)
    }

    /// Reset `exec` to an event and return the new run.
    ///
    /// One transaction does each step, so a failed step changes nothing:
    ///
    /// 1. It checks the source and the reset point. A run past its deadline
    ///    ends `TIMED_OUT` first.
    /// 2. It appends `WorkflowResetTerminated` to the source and seals it
    ///    `TERMINATED` with the error `workflow reset to {new}: {reason}`.
    ///    The seal releases what the source holds and applies the
    ///    parent-close policy of each detached child.
    /// 3. It inserts the new run with the same workflow id, input, memo,
    ///    search attributes and keys. The run starts at attempt 1, with no
    ///    retry policy and no schedule. Its deadline counts from now.
    /// 4. It copies the source events up to the point and appends
    ///    `WorkflowResetFork`. A reset of a fork also appends
    ///    `WorkflowForked` and the overrides of that fork.
    /// 5. It cancels the open tasks of the source, removes its unfired
    ///    timers, and drops its undelivered signals or copies them to the new
    ///    run.
    ///
    /// The new run is `RUNNING`, so the next drive runs it.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::ExecutionNotFound`] for an unknown id.
    /// - [`SqliteError::Reset`] for a refusal. A run that is not `RUNNING` or
    ///   `PAUSED` is a `TerminalSource`, unless the opt-in admits it. A
    ///   child, an erased source, an unclean fork lineage, a held mutex, an
    ///   invalid point and a history cap each have their own refusal.
    /// - A persistence error if a step fails.
    pub fn reset(
        &mut self,
        exec: ExecutionId,
        request: WorkflowResetRequest,
    ) -> SqliteResult<ResetResult> {
        self.seal_if_overdue(exec)?;
        let now = (self.now_fn)();
        let new_exec = ExecutionId::new();
        let tx = self.conn.transaction()?;
        let CheckedReset {
            source,
            rows,
            events,
            request,
            plan,
        } = check_reset(&tx, exec, request, MutexCheck::AfterPoint)?;
        let reset_to = request.reset_to_event_id.unwrap_or(0);
        let open = stored::open_work(&tx, exec)?;

        // Seal the source first. A start on the same key then sees one live
        // run, the new one.
        seal(&tx, exec, new_exec, &request, now)?;

        // The new run.
        let config = store::run_config(&tx, exec)?;
        let mut config = successor_config(config, now.as_millisecond(), None, 1, None);
        config.retry_policy_json = None;
        store::insert_execution_with_config(
            &tx,
            new_exec,
            &source.workflow_name,
            &source.workflow_id,
            &source.input,
            &config,
        )?;
        let fork = is_fork(source.start_source.as_deref());
        let start_source = if fork {
            StartSource::Fork
        } else {
            StartSource::Reset
        };
        stored::stamp_fork_row(
            &tx,
            exec,
            new_exec,
            start_source.as_str(),
            now.as_microsecond(),
        )?;
        let recorded_at = jiff::Timestamp::now().as_microsecond();
        stored::copy_prefix(&tx, exec, new_exec, reset_to, recorded_at)?;
        store::append_event(
            &tx,
            new_exec,
            &WorkflowEvent::WorkflowResetFork {
                reset_from_exec_id: exec,
                reset_to_event_id: reset_to,
                reason: request.reason.clone(),
                operator_id: request.operator_id.clone(),
            },
        )?;
        if fork {
            append_fork_tail(&tx, exec, new_exec, &request, &rows, &events)?;
            let (_, bytes) = store::load_history_sized(&tx, new_exec)?;
            let count = u64::try_from(store::next_seq(&tx, new_exec)?).unwrap_or(u64::MAX);
            if let Some(refusal) =
                cap_refusal(self.history_policy, count, bytes, &source.workflow_name)
            {
                return Err(SqliteError::Reset(refusal));
            }
        }

        let tasks = stored::cancel_open_tasks(&tx, exec)?;
        let timers = queue::delete_unfired_timers_for_execution(&tx, exec)?;
        if request.signal_reapply == ResetSignalReapplyPolicy::Buffer {
            stored::buffer_signals(&tx, exec, new_exec)?;
        }
        let signals = stored::consume_signals(&tx, exec)?;
        tx.commit()?;
        self.history_cache.forget(exec);
        self.forget_sealed_strikes()?;
        let (dropped, buffered) = match request.signal_reapply {
            ResetSignalReapplyPolicy::Drop => (signals, 0),
            ResetSignalReapplyPolicy::Buffer => (0, signals),
        };
        Ok(ResetResult {
            new_exec_id: new_exec,
            reset_from_exec_id: exec,
            reset_to_event_id: reset_to,
            events_carried_over: plan.events_carried_over,
            source_tasks_cancelled: tasks.saturating_add(open.external),
            source_timers_removed: timers,
            source_signals_dropped: dropped,
            source_signals_buffered: buffered,
        })
    }
}

/// Append the fork marker and the overrides of a fork source to its
/// reset `new_exec`.
///
/// The carried prefix can hold an ancestor marker with another mode, so
/// the reset appends its own marker last. A source with no marker reads
/// as recorded, which fails safe. The overrides of the source count only
/// after its last marker, so the reset copies them after the new marker,
/// byte for byte.
fn append_fork_tail(
    tx: &rusqlite::Connection,
    exec: ExecutionId,
    new_exec: ExecutionId,
    request: &WorkflowResetRequest,
    rows: &[(i64, String)],
    events: &[WorkflowEvent],
) -> SqliteResult<()> {
    let (forked_from_exec_id, effects) =
        autumn_harvest::fork_plan::fork_marker(events).unwrap_or((exec, ForkEffects::Recorded));
    store::append_event(
        tx,
        new_exec,
        &WorkflowEvent::WorkflowForked {
            forked_from_exec_id,
            fork_event_id: request.reset_to_event_id.unwrap_or(0),
            effects,
            reason: request.reason.clone(),
            operator_id: request.operator_id.clone(),
        },
    )?;
    let overrides: Vec<&str> = autumn_harvest::fork_plan::own_override_indices(events)
        .into_iter()
        .map(|index| rows[index].1.as_str())
        .collect();
    let first = store::next_seq(tx, new_exec)?;
    stored::append_raw_events(
        tx,
        new_exec,
        first,
        &overrides,
        jiff::Timestamp::now().as_microsecond(),
    )
}

/// Run the checks of a reset of `exec` in `conn`: the source gates, the
/// point resolution and the boundary rules.
/// When a reset check refuses a held mutex.
///
/// The order follows Postgres. A preview refuses the mutex before it reads
/// the point. A reset refuses it after it validates the point.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MutexCheck {
    BeforePoint,
    AfterPoint,
}

fn check_reset(
    conn: &rusqlite::Connection,
    exec: ExecutionId,
    request: WorkflowResetRequest,
    mutex: MutexCheck,
) -> SqliteResult<CheckedReset> {
    let mut request = request.normalized();
    let source = stored::source_row(conn, exec)?.ok_or(SqliteError::ExecutionNotFound(exec))?;
    gate_source(exec, &source, request.allow_terminal_source)?;
    if autumn_harvest::erase::execution_input_is_erased(&source.input) {
        return Err(SqliteError::Reset(WorkflowResetError::ErasedSource {
            exec_id: exec,
        }));
    }
    check_fork_lineage(conn, exec, &source)?;
    if mutex == MutexCheck::BeforePoint {
        refuse_held_mutex(conn, exec)?;
    }
    let rows = stored::event_rows(conn, exec)?;
    let events = rows
        .iter()
        .map(|(_, json)| serde_json::from_str(json))
        .collect::<Result<Vec<WorkflowEvent>, _>>()?;
    if let Some(point) = request.reset_point.clone() {
        let resolved = resolve_reset_point(&events, &point)
            .map_err(|reason| SqliteError::Reset(skip_reason_to_error(exec, reason)))?;
        request.reset_to_event_id = Some(resolved);
    }
    let plan = validate_reset_point(&events, request.reset_to_event_id.unwrap_or(0))
        .map_err(|invalid| SqliteError::Reset(invalid.into()))?;
    if mutex == MutexCheck::AfterPoint {
        refuse_held_mutex(conn, exec)?;
    }
    Ok(CheckedReset {
        source,
        rows,
        events,
        request,
        plan,
    })
}

/// Refuses a reset of a run that holds a durable mutex.
fn refuse_held_mutex(conn: &rusqlite::Connection, exec: ExecutionId) -> SqliteResult<()> {
    stored::held_mutex(conn, exec)?.map_or(Ok(()), |key| {
        Err(SqliteError::Reset(WorkflowResetError::HolderHoldsMutex {
            exec_id: exec,
            key,
        }))
    })
}

/// Seals the source of a reset. It appends `WorkflowResetTerminated`, sets
/// the row `TERMINATED` and closes the run.
fn seal(
    tx: &rusqlite::Connection,
    exec: ExecutionId,
    new_exec: ExecutionId,
    request: &WorkflowResetRequest,
    now: jiff::Timestamp,
) -> SqliteResult<()> {
    let terminal = WorkflowEvent::WorkflowResetTerminated {
        reset_to_exec_id: new_exec,
        reason: request.reason.clone(),
        operator_id: request.operator_id.clone(),
    };
    store::append_event(tx, exec, &terminal)?;
    let sealable = if request.allow_terminal_source {
        RETRYABLE_STATES
    } else {
        LIVE_STATES
    };
    stored::seal_source(
        tx,
        exec,
        &format!("workflow reset to {new_exec}: {}", request.reason),
        sealable,
        jiff::Timestamp::now().as_microsecond(),
    )?;
    store::release_run(tx, exec)?;
    composition::close_execution(tx, exec, &terminal, now.as_millisecond())?;
    Ok(())
}

/// Resolve the reset of one run of a batch, and write nothing.
///
/// It mirrors the Postgres `resolve_batch_reset_one`. A run that the batch
/// cannot reset is a skip with a typed reason, not an error. The reset
/// itself runs every check again in its own transaction.
///
/// # Errors
///
/// Returns a persistence error only.
pub(super) fn resolve_batch_one(
    conn: &rusqlite::Connection,
    exec: ExecutionId,
    point: &ResetPoint,
    signal_reapply: ResetSignalReapplyPolicy,
) -> SqliteResult<Result<(i64, ResetPlan), ResetSkipReason>> {
    let Some(source) = stored::source_row(conn, exec)? else {
        return Ok(Err(ResetSkipReason::TerminalSource {
            state: "NOT_FOUND".to_string(),
        }));
    };
    if !RETRYABLE_STATES.contains(&source.state.as_str()) {
        return Ok(Err(ResetSkipReason::TerminalSource {
            state: source.state,
        }));
    }
    if source.parent.is_some() {
        return Ok(Err(ResetSkipReason::ChildWorkflow));
    }
    if autumn_harvest::erase::execution_input_is_erased(&source.input) {
        return Ok(Err(ResetSkipReason::ErasedSource));
    }
    match check_fork_lineage(conn, exec, &source) {
        Ok(()) => {}
        Err(SqliteError::Reset(refusal)) => return Ok(Err(batch_skip_reason(&refusal))),
        Err(error) => return Err(error),
    }
    let events = stored::event_rows(conn, exec)?
        .iter()
        .map(|(_, json)| serde_json::from_str(json))
        .collect::<Result<Vec<WorkflowEvent>, _>>()?;
    let resolved = match resolve_reset_point(&events, point) {
        Ok(resolved) => resolved,
        Err(reason) => return Ok(Err(reason)),
    };
    let mut plan = match validate_reset_point(&events, resolved) {
        Ok(plan) => plan,
        Err(invalid) => {
            return Ok(Err(ResetSkipReason::InvalidBoundary {
                resolved_event_id: resolved,
                nearest_valid_before: invalid.nearest_valid_before,
                nearest_valid_after: invalid.nearest_valid_after,
            }));
        }
    };
    count_open_work(conn, exec, signal_reapply, &mut plan)?;
    Ok(Ok((resolved, plan)))
}

/// Add the open work of `exec` to `plan`: the tasks to cancel, the timers
/// to remove, and the signals to drop or to copy.
fn count_open_work(
    conn: &rusqlite::Connection,
    exec: ExecutionId,
    signal_reapply: ResetSignalReapplyPolicy,
    plan: &mut ResetPlan,
) -> SqliteResult<()> {
    let open = stored::open_work(conn, exec)?;
    plan.source_tasks_to_cancel = open.tasks.saturating_add(open.external);
    plan.source_timers_to_remove = open.timers;
    match signal_reapply {
        ResetSignalReapplyPolicy::Drop => plan.source_signals_to_drop = open.signals,
        ResetSignalReapplyPolicy::Buffer => plan.source_signals_to_buffer = open.signals,
    }
    Ok(())
}
