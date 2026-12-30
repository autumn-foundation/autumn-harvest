//! Row locks, claim epochs and the start events of activity tasks.

use super::attempt_support::FINALIZE_ACQUIRE_ATTEMPTS;
use super::config::DbPool;
use super::execution_state::load_workflow_execution;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::{TaskQueueItem, WorkflowExecution};
use crate::schema::harvest_workflow_executions;
use crate::types::{ActivityExecId, ExecutionId, WorkerId};
use crate::{queue, store};
use diesel::{OptionalExtension, QueryDsl, SelectableHelper};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use std::collections::HashSet;

/// Returns the one `ActivityScheduled` id named `activity_name` that has no
/// terminal event yet.
///
/// Two such ids are ambiguous and give a non-determinism error. No such id
/// gives [`HarvestError::NotFound`].
fn find_pending_scheduled_activity(
    history: &[WorkflowEvent],
    activity_name: &str,
) -> HarvestResult<ActivityExecId> {
    let terminal_ids = history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityCompleted { activity_id, .. }
            | WorkflowEvent::ActivityFailed { activity_id, .. }
            | WorkflowEvent::ActivityTimedOut { activity_id, .. } => Some(*activity_id),
            _ => None,
        })
        .collect::<HashSet<_>>();

    let mut pending = None;
    for event in history {
        if let WorkflowEvent::ActivityScheduled {
            activity_id, name, ..
        } = event
            && name == activity_name
            && !terminal_ids.contains(activity_id)
        {
            if pending.is_some() {
                return Err(HarvestError::non_deterministic_simple(format!(
                    "multiple pending scheduled activities named '{activity_name}' found in history"
                )));
            }
            pending = Some(*activity_id);
        }
    }

    pending.ok_or_else(|| {
        HarvestError::NotFound(format!(
            "no pending scheduled activity '{activity_name}' in workflow history"
        ))
    })
}

/// Returns `requested_activity_id` when history schedules it as
/// `activity_name` and records no terminal event for it.
///
/// A schedule under another name gives a non-determinism error. A terminal
/// event, or no schedule at all, gives [`HarvestError::NotFound`].
fn find_pending_scheduled_activity_by_id(
    history: &[WorkflowEvent],
    requested_activity_id: ActivityExecId,
    activity_name: &str,
) -> HarvestResult<ActivityExecId> {
    let mut scheduled = false;
    let mut terminal = false;

    for event in history {
        match event {
            WorkflowEvent::ActivityScheduled {
                activity_id, name, ..
            } if *activity_id == requested_activity_id => {
                if name != activity_name {
                    return Err(HarvestError::non_deterministic_simple(format!(
                        "activity task id '{}' was scheduled for '{name}', not '{activity_name}'",
                        requested_activity_id.as_uuid()
                    )));
                }
                scheduled = true;
            }
            WorkflowEvent::ActivityCompleted { activity_id, .. }
            | WorkflowEvent::ActivityFailed { activity_id, .. }
            | WorkflowEvent::ActivityTimedOut { activity_id, .. }
                if *activity_id == requested_activity_id =>
            {
                terminal = true;
            }
            _ => {}
        }
    }

    if scheduled && !terminal {
        Ok(requested_activity_id)
    } else if terminal {
        Err(HarvestError::NotFound(format!(
            "activity '{activity_name}' with id '{}' already has a terminal event",
            requested_activity_id.as_uuid()
        )))
    } else {
        Err(HarvestError::NotFound(format!(
            "no scheduled activity '{activity_name}' with id '{}' in workflow history",
            requested_activity_id.as_uuid()
        )))
    }
}

fn has_activity_terminal_event(history: &[WorkflowEvent], activity_id: ActivityExecId) -> bool {
    history.iter().any(|event| {
        matches!(
            event,
            WorkflowEvent::ActivityCompleted { activity_id: id, .. }
                | WorkflowEvent::ActivityFailed { activity_id: id, .. }
                | WorkflowEvent::ActivityTimedOut { activity_id: id, .. }
                if *id == activity_id
        )
    })
}

/// `true` if any id in `activity_waits` already has a terminal event in
/// `history`.
///
/// Shared by both post-park re-checks: issue #950 mixed suspension batches
/// (`suspension.rs`), and the cancel-race-loser check (`park.rs`). Each
/// asks whether anything in a just-parked `join!`/`race()` fan-out resolved
/// in the window between the history load and the park's own atomic write.
///
/// A per-id call to [`has_activity_terminal_event`] would rescan the full
/// history once per id in `activity_waits`. That is O(`activity_waits.len()`
/// * `history.len()`). It has no short circuit in the common case: nothing
/// resolved yet, which is exactly the case this check exists to rule out. A
/// wide `join!`/`race()` fan-out can put dozens of ids in `activity_waits`
/// at once. This instead makes one pass over `history`, and only pays an
/// `activity_waits.len()`-sized membership check on the events that are
/// actually terminal. That is O(`history.len()` + `terminal_event_count` *
/// `activity_waits.len()`).
///
/// `activity_waits.contains` (a linear scan) rather than a `HashSet`,
/// deliberately. `activity_waits` is small (a `join!`/`race()` fan-out, not
/// the full history). A first pass building a hash set of every terminal id
/// in `history` measurably *lost* to this shape. See the "Rejected
/// alternative" section of `benches/activity_wait_resolution_profile.rs`'s
/// own doc comment for the measured numbers. A linear scan over a small
/// slice costs nothing this history-dominated function's profile can see.
/// It also allocates zero bytes doing it.
///
/// `#[doc(hidden)]`: exposed for the Bolt performance harness
/// (`benches/activity_wait_resolution_profile.rs`); not a stable API -- same
/// convention as `WorkflowTaskPersistence::new_for_test`.
#[doc(hidden)]
#[must_use]
pub fn any_activity_wait_already_resolved(
    history: &[WorkflowEvent],
    activity_waits: &[ActivityExecId],
) -> bool {
    if activity_waits.is_empty() {
        return false;
    }
    history.iter().any(|event| {
        matches!(
            event,
            WorkflowEvent::ActivityCompleted { activity_id, .. }
                | WorkflowEvent::ActivityFailed { activity_id, .. }
                | WorkflowEvent::ActivityTimedOut { activity_id, .. }
                if activity_waits.contains(activity_id)
        )
    })
}

/// Locks the execution row `FOR UPDATE` and loads its decoded history.
///
/// The caller must run inside a transaction, so the lock outlives this call.
///
/// # Errors
///
/// The errors of [`lock_workflow_execution_row_and_load_history`].
pub(super) async fn lock_workflow_execution_and_load_history(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<store::EventHistory> {
    Ok(
        lock_workflow_execution_row_and_load_history(conn, exec_id, codecs)
            .await?
            .1,
    )
}

/// Like [`lock_workflow_execution_and_load_history`], but also returns the
/// locked execution row.
///
/// The `SELECT ... FOR UPDATE` loads the full row anyway. So a caller that
/// needs row-current execution metadata under the lock gets it without a
/// second query. An example is the PAUSED re-check of the retry path (issue
/// #609).
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution row is gone, and a
/// database or codec error when the lock or the history read fails.
pub(super) async fn lock_workflow_execution_row_and_load_history(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(WorkflowExecution, store::EventHistory)> {
    let execution = lock_workflow_execution_row(conn, exec_id).await?;

    // Codec-aware, NOT `store::load_history`. The worker writes encode through
    // the configured registry. So an identity read here raises
    // `UnknownCodecKey` on the first keyed envelope. On the activity start
    // path, that means no activity can start at all under a keyed codec.
    let history = store::load_history_with_codecs(conn, exec_id, codecs).await?;
    Ok((execution, history))
}

/// Locks the execution row `FOR UPDATE` and returns it.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution row is gone, and a
/// database error when the lock fails.
async fn lock_workflow_execution_row(
    conn: &AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<WorkflowExecution> {
    let mut shared = conn;
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .for_update()
        .select(WorkflowExecution::as_select())
        // A load by primary key has one plan. `first` adds this limit.
        .limit(1)
        .cache_prepared()
        .get_result(&mut shared)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}

crate::const_sql! {
    /// The `activity_id` of a stored event, as text (issue #2784).
    ///
    /// No payload codec encodes this field, so it is readable without a
    /// decode. The usage report reads the same path, and
    /// `idx_harvest_events_activity_started_lookup` indexes it.
    EventActivityId: diesel::sql_types::Nullable<diesel::sql_types::Text> =
        "event_data #>> '{data,activity_id}'"
}

crate::const_sql! {
    /// The `name` of a stored `ActivityScheduled` event, as text (issue #2784).
    EventActivityName: diesel::sql_types::Nullable<diesel::sql_types::Text> =
        "event_data #>> '{data,name}'"
}

crate::const_sql! {
    /// Keeps the event types that decide whether an activity id is pending
    /// (issue #2784).
    ///
    /// The list is literal text, not a bind. So a generic plan can still use
    /// a partial index on these types.
    pub(super) EventIsActivityPendingType: diesel::sql_types::Bool = "event_type IN \
        ('ActivityScheduled', 'ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut')"
}

/// The stored event types that decide whether an activity id is pending.
///
/// They are the variants that [`pending_activity_id_for_task`] matches on an
/// activity id. [`EventIsActivityPendingType`] holds the same list as SQL.
#[cfg(test)]
pub(super) const ACTIVITY_PENDING_EVENT_TYPES: [&str; 4] = [
    "ActivityScheduled",
    "ActivityCompleted",
    "ActivityFailed",
    "ActivityTimedOut",
];

/// One stored event of an activity id: its type, and its `name` field.
pub(super) type ActivityEventRow = (String, Option<String>);

/// Reads the stored events of one activity id, in event order (issue #2784).
///
/// It reads two fields of each event and decodes no payload. A full history
/// load reads and decodes every event of the run. Each activity start and
/// each completion ran that load under the execution row lock. So a run of
/// `n` sequential activities read about `3n²` rows.
///
/// # Errors
///
/// Returns a database error when the read fails.
async fn load_activity_events(
    conn: &AsyncPgConnection,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
) -> HarvestResult<Vec<ActivityEventRow>> {
    let mut shared = conn;
    activity_events_query(exec_id.as_uuid(), activity_id.as_uuid().to_string())
        .cache_prepared()
        .load(&mut shared)
        .await
        .map_err(crate::error::database_error)
}

/// The statement of [`load_activity_events`].
///
/// `idx_harvest_events_activity_pending` keys on its first two filters. Its
/// predicate is the type filter, so the type list must stay literal SQL.
#[diesel::dsl::auto_type(no_type_alias)]
fn activity_events_query(exec_id: uuid::Uuid, activity_id: String) -> _ {
    use diesel::{ExpressionMethods as _, QueryDsl as _};

    let pending_type: crate::cached_stmt::ConstSql<EventIsActivityPendingType> =
        crate::cached_stmt::ConstSql::new();
    let event_activity_id: crate::cached_stmt::ConstSql<EventActivityId> =
        crate::cached_stmt::ConstSql::new();
    let event_name: crate::cached_stmt::ConstSql<EventActivityName> =
        crate::cached_stmt::ConstSql::new();
    crate::schema::harvest_events::table
        .filter(crate::schema::harvest_events::workflow_exec_id.eq(exec_id))
        .filter(pending_type)
        .filter(event_activity_id.eq(activity_id))
        .order(crate::schema::harvest_events::event_id.asc())
        .select((crate::schema::harvest_events::event_type, event_name))
}

/// The SQL text of [`load_activity_events`], with `$1` for the run id and
/// `$2` for the activity id (issue #2784).
///
/// `#[doc(hidden)]`: a test seam for the plan check of
/// `idx_harvest_events_activity_pending`. Not a stable API.
#[doc(hidden)]
#[must_use]
pub fn activity_events_sql_for_test() -> String {
    let query = activity_events_query(uuid::Uuid::nil(), String::new());
    let rendered = diesel::debug_query::<diesel::pg::Pg, _>(&query).to_string();
    rendered
        .split(" -- binds:")
        .next()
        .unwrap_or_default()
        .to_string()
}

/// Returns the next event id of the run: one past its largest event id.
///
/// The unique `(workflow_exec_id, event_id)` index answers it with one index
/// descent, whatever the length of the history.
///
/// # Errors
///
/// Returns a database error when the read fails.
pub(super) async fn load_next_event_id(
    conn: &AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<i32> {
    use crate::schema::harvest_events;
    use diesel::{ExpressionMethods as _, QueryDsl as _};
    let mut shared = conn;

    let max_id: Option<i32> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(diesel::dsl::max(harvest_events::event_id))
        .cache_prepared()
        .get_result(&mut shared)
        .await
        .map_err(crate::error::database_error)?;
    Ok(max_id.map_or(0, |id| id.saturating_add(1)))
}

/// [`pending_activity_id_for_task`] for a task row with an activity id, over
/// the rows of [`load_activity_events`] (issue #2784).
///
/// It gives the same answer and the same errors as the full history scan.
///
/// # Errors
///
/// Returns a non-determinism error when a schedule of `activity_id` names
/// another activity. Returns [`HarvestError::NotFound`] when no event
/// schedules `activity_id`.
pub(super) fn pending_activity_from_events(
    events: &[ActivityEventRow],
    activity_id: ActivityExecId,
    activity_name: &str,
) -> HarvestResult<Option<ActivityExecId>> {
    if events
        .iter()
        .any(|(event_type, _)| event_type != "ActivityScheduled")
    {
        return Ok(None);
    }
    for (_, name) in events {
        let name = name.as_deref().unwrap_or_default();
        if name != activity_name {
            return Err(HarvestError::non_deterministic_simple(format!(
                "activity task id '{}' was scheduled for '{name}', not '{activity_name}'",
                activity_id.as_uuid()
            )));
        }
    }
    if events.is_empty() {
        return Err(HarvestError::NotFound(format!(
            "no scheduled activity '{activity_name}' with id '{}' in workflow history",
            activity_id.as_uuid()
        )));
    }
    Ok(Some(activity_id))
}

/// The activity that a task starts or finishes, read under the execution row
/// lock (issue #2784).
pub(super) struct PendingActivity {
    /// The locked execution row.
    pub(super) execution: WorkflowExecution,
    /// The pending activity id of the task.
    pub(super) activity_id: ActivityExecId,
    /// The event id of the next append.
    pub(super) next_event_id: i32,
    /// The `ActivityStarted` events of `activity_id` before this claim
    /// (issue #3015). Only the full-history branch counts them, so a task
    /// row with an activity id gives `0`.
    pub(super) earlier_starts: u32,
}

/// Locks the execution row `FOR UPDATE`, then finds the pending activity of
/// `task` (issue #2784).
///
/// Returns `None` when the activity already has a terminal event.
///
/// A task row with an activity id reads only the events of that id, and the
/// largest event id. No payload is decoded. A task row without one is older
/// than activity ids on task rows, or a dead-letter redrive. It matches by
/// name, so it still loads the full history.
///
/// The full-history branch also counts the earlier `ActivityStarted` events of
/// the activity (issue #3015). A redrive row starts again at attempt 1, so
/// that count is the only trace of the starts before the quarantine. The count
/// reads the loaded history, so it sends no query.
///
/// The caller must run inside a transaction, so the lock outlives this call.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution row is gone or no
/// pending schedule matches. Returns a non-determinism error when the name
/// does not match the recorded schedule, or the name alone is ambiguous.
/// Returns a database or codec error when a read fails.
pub(super) async fn lock_workflow_execution_and_find_pending_activity(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    task: &TaskQueueItem,
    activity_name: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<PendingActivity>> {
    let Some(activity_id) = task.activity_id.map(ActivityExecId::from_uuid) else {
        let (execution, history) =
            lock_workflow_execution_row_and_load_history(conn, exec_id, codecs).await?;
        return Ok(
            pending_activity_id_for_task(&history.events, task, activity_name)?.map(
                |activity_id| PendingActivity {
                    execution,
                    activity_id,
                    next_event_id: history.next_event_id,
                    earlier_starts: count_activity_starts(&history.events, activity_id),
                },
            ),
        );
    };
    send_pending_reads(conn, exec_id, activity_id)
        .await
        .judge(activity_id, activity_name)
}

/// The replies of [`send_pending_reads`].
struct PendingReads {
    execution: HarvestResult<WorkflowExecution>,
    events: HarvestResult<Vec<ActivityEventRow>>,
    next_event_id: HarvestResult<i32>,
}

/// Lock the execution row, read the events of `activity_id` and read the next
/// event id, in one pipeline.
///
/// The server runs them in this order. Each takes its own `READ COMMITTED`
/// snapshot, so both reads see every write that committed before the lock.
/// One statement for all three would read a snapshot from before the lock.
async fn send_pending_reads(
    shared: &AsyncPgConnection,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
) -> PendingReads {
    let (execution, events, next_event_id) = futures::future::join3(
        lock_workflow_execution_row(shared, exec_id),
        load_activity_events(shared, exec_id, activity_id),
        load_next_event_id(shared, exec_id),
    )
    .await;
    PendingReads {
        execution,
        events,
        next_event_id,
    }
}

impl PendingReads {
    /// The pending activity, or `None` when it already has a terminal event.
    ///
    /// It reads the replies in the order of the statements. After a server
    /// error, each later reply is only the aborted-transaction error. So the
    /// first error is the cause.
    fn judge(
        self,
        activity_id: ActivityExecId,
        activity_name: &str,
    ) -> HarvestResult<Option<PendingActivity>> {
        let execution = self.execution?;
        let Some(activity_id) =
            pending_activity_from_events(&self.events?, activity_id, activity_name)?
        else {
            return Ok(None);
        };
        Ok(Some(PendingActivity {
            execution,
            activity_id,
            next_event_id: self.next_event_id?,
            earlier_starts: 0,
        }))
    }
}

/// Open a transaction on `conn` and run
/// [`lock_workflow_execution_and_find_pending_activity`] in it.
///
/// A task row with an activity id sends the `BEGIN` and the reads in one
/// pipeline. End the transaction with [`crate::tx_pipeline::finish`] or
/// [`crate::tx_pipeline::discard`].
///
/// The outer error means that no transaction is open. The inner result is
/// the result of the reads.
///
/// # Errors
///
/// Returns the error of the `BEGIN`.
pub(super) async fn begin_and_find_pending_activity(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    task: &TaskQueueItem,
    activity_name: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<HarvestResult<Option<PendingActivity>>> {
    let start = crate::tx_pipeline::TxStart::open(conn)?;
    let Some(activity_id) = task.activity_id.map(ActivityExecId::from_uuid) else {
        let begin = start.send(conn).await;
        start.check(conn, begin).await?;
        return Ok(lock_workflow_execution_and_find_pending_activity(
            conn,
            exec_id,
            task,
            activity_name,
            codecs,
        )
        .await);
    };
    let shared: &AsyncPgConnection = conn;
    let (begin, reads) = futures::future::join(
        start.send(shared),
        send_pending_reads(shared, exec_id, activity_id),
    )
    .await;
    start.check(conn, begin).await?;
    Ok(reads.judge(activity_id, activity_name))
}

/// The `ActivityStarted` events of `activity_id` in `history` (issue #3015).
///
/// The count saturates at `u32::MAX`. An event id is an `i32`, so no stored
/// history reaches that bound.
pub(super) fn count_activity_starts(history: &[WorkflowEvent], activity_id: ActivityExecId) -> u32 {
    let starts = history
        .iter()
        .filter(|event| {
            matches!(
                event,
                WorkflowEvent::ActivityStarted { activity_id: id, .. } if *id == activity_id
            )
        })
        .count();
    u32::try_from(starts).unwrap_or(u32::MAX)
}

/// Take the execution row's `FOR UPDATE` lock **without** loading history.
///
/// [`lock_workflow_execution_row_and_load_history`] pays a `load_history` the
/// capability-miss escalation has already preloaded (issue #804). Re-using it
/// there would put the awaited read back inside the locked commit window, which
/// the preload keeps it out of. This takes the lock alone.
///
/// The lock is taken for its **ordering**, not its row. The documented lock
/// order of `harvest_task_queue` is **execution row → task row** (see
/// `timeout.rs`). A caller that must hold the task row across a terminal write
/// takes this first. It then does not invert against
/// `enforce_activity_timeout` / `finalize_activity_completion`.
///
/// Returns `false` when the execution row is gone, which the caller treats as
/// "nothing to serialize against" rather than an error.
///
/// # Errors
///
/// Returns a database error when the lock query fails.
pub(super) async fn lock_workflow_execution_row_only(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<bool> {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .for_update()
        .select(harvest_workflow_executions::id)
        .first::<uuid::Uuid>(conn)
        .await
        .optional()
        .map(|row| row.is_some())
        .map_err(crate::error::database_error)
}

/// Lock an activity row under the claim that the `task` snapshot carries.
///
/// For an owner write that is not itself a fenced write of the row. A
/// snapshot with no `worker_id` holds no claim, so it reads as lost.
///
/// # Errors
///
/// Returns a database error when the lock query fails.
pub(super) async fn lock_activity_claim(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
) -> HarvestResult<queue::ClaimLock> {
    let Some(claim) = queue::TaskClaim::of(task) else {
        return Ok(queue::ClaimLock::Lost { state: None });
    };
    queue::lock_claim_for_update(conn, &claim).await
}

/// Check the claim epoch of an activity row under its lock (issue #1789).
///
/// The guards in [`fail_task_and_execution_with_history`] key on
/// `(worker_id, crash_strikes)`, and on `attempt` for workflow rows.
/// A clean release resets `crash_strikes` to 0,
/// so a later claim by the same worker can pass them. This check locks the
/// row with the epoch in the same statement. The later guards then read a row
/// that this transaction holds, so the epoch cannot move under them.
///
/// `SKIP LOCKED`, as in [`queue::claim_still_held_for_update`], keeps this
/// transaction out of a lock cycle.
///
/// # Errors
///
/// Returns a database error when a claim query fails.
///
/// [`fail_task_and_execution_with_history`]: super::finalize::fail_task_and_execution_with_history
pub(super) async fn activity_epoch_check(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
) -> HarvestResult<ActivityEpoch> {
    let Some(claim) = queue::TaskClaim::of(task) else {
        return Ok(ActivityEpoch::Unconfirmed);
    };
    if queue::claim_held_for_update_skip_locked(conn, &claim).await? {
        return Ok(ActivityEpoch::Held);
    }
    if queue::later_claim_shares_strikes(conn, &claim, task.crash_strikes).await? {
        return Ok(ActivityEpoch::Reused);
    }
    Ok(ActivityEpoch::Unconfirmed)
}

/// The result of [`activity_epoch_check`].
pub(super) enum ActivityEpoch {
    /// The claim is current, and this transaction holds the row lock.
    Held,
    /// A later claim of the same worker passes the `crash_strikes` guards.
    Reused,
    /// The claim is lost, or another transaction holds the row lock.
    Unconfirmed,
}

/// Log a write that a lost claim turned into a no-op (issue #1789).
pub(super) fn log_lease_lost(task: &TaskQueueItem, write: &str) {
    tracing::debug!(
        task_id = %task.id,
        worker_id = task.worker_id.as_deref().unwrap_or_default(),
        attempt = task.attempt,
        write,
        "activity claim lost; the write is a no-op"
    );
}

/// Return the claim that the `task` snapshot carries.
///
/// A claimed snapshot always has a `worker_id`, so a missing one is a bug and
/// returns an error.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the snapshot has no `worker_id`.
pub(super) fn claim_of_task(task: &TaskQueueItem) -> HarvestResult<queue::TaskClaim> {
    queue::TaskClaim::of(task).ok_or_else(|| {
        HarvestError::NotFound(format!("task queue item {} holds no claim", task.id))
    })
}

/// Returns the scheduled activity id that `task` starts, or `None` when the
/// row names an activity id that already has a terminal event.
///
/// A task row with an `activity_id` matches by id. A row without one matches
/// the one pending schedule named `activity_name`.
///
/// # Errors
///
/// Returns a non-determinism error when the name does not match the recorded
/// schedule, or the name alone is ambiguous. Returns
/// [`HarvestError::NotFound`] when history has no pending schedule to match.
pub(super) fn pending_activity_id_for_task(
    history: &[WorkflowEvent],
    task: &TaskQueueItem,
    activity_name: &str,
) -> HarvestResult<Option<ActivityExecId>> {
    if let Some(activity_id) = task.activity_id {
        let activity_id = ActivityExecId::from_uuid(activity_id);
        if has_activity_terminal_event(history, activity_id) {
            return Ok(None);
        }
        return find_pending_scheduled_activity_by_id(history, activity_id, activity_name)
            .map(Some);
    }

    find_pending_scheduled_activity(history, activity_name).map(Some)
}

/// The activity id claimed by [`append_activity_started_if_pending`], plus the
/// owning workflow's identity read off the row that call already locks.
///
/// The `SELECT ... FOR UPDATE` behind the append loads the full
/// [`WorkflowExecution`] row regardless. So `workflow_id` / `workflow_name`
/// here cost no extra query. With them, `ActivityContext::info()` (issue #783)
/// reports the identity of the owning workflow without a new dispatch lookup.
pub(super) struct StartedActivity {
    pub(super) activity_id: ActivityExecId,
    pub(super) workflow_id: String,
    pub(super) workflow_name: String,
    /// The `ActivityStarted` events of the activity before this claim, as
    /// counted on the full-history branch (issue #3015). `0` on the by-id
    /// branch, where `attempt` already counts the earlier claims.
    pub(super) earlier_starts: u32,
}

/// Whether this claim's `ActivityStarted` committed (issue #1788).
///
/// # Errors
///
/// A database error from the reads.
#[doc(hidden)]
pub async fn lost_start_committed(
    pool: &DbPool,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_name: &str,
    worker_id: &str,
) -> HarvestResult<bool> {
    reconcile_lost_start(pool, task, exec_id, activity_name, worker_id)
        .await
        .map(|started| started.is_some())
}

/// Find the start that a lost connection hid (issue #1788).
///
/// The server can commit `ActivityStarted` after the client loses the
/// connection. A release would then let the next claim append a second start.
/// So read the history again on a new connection.
///
/// A read that fails on a transient error runs again, up to
/// `FINALIZE_ACQUIRE_ATTEMPTS` times. The tries start one pool bound apart, so
/// they ride out a short outage. After the last try the claim is released. An
/// outage that long would otherwise leave an activity with no deadline
/// `RUNNING` for good.
async fn reconcile_lost_start(
    pool: &DbPool,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_name: &str,
    worker_id: &str,
) -> HarvestResult<Option<StartedActivity>> {
    let spacing = crate::pool::retry_spacing(pool);
    let mut attempt = 1;
    loop {
        let started = tokio::time::Instant::now();
        match read_lost_start(pool, task, exec_id, activity_name, worker_id).await {
            Err(error)
                if attempt < FINALIZE_ACQUIRE_ATTEMPTS
                    && crate::pool::is_transient_db_error(&error) =>
            {
                tracing::warn!(
                    task_id = %task.id,
                    attempt,
                    error = %error,
                    "could not read a lost activity start; trying again"
                );
                tokio::time::sleep_until(started + spacing).await;
                attempt += 1;
            }
            outcome => return outcome,
        }
    }
}

/// The earlier starts that [`reconcile_lost_start`] reports for this claim's
/// start, or `None` when it finds no start. Tests use it (issue #3015).
///
/// # Errors
///
/// The reconcile error.
#[doc(hidden)]
pub async fn reconcile_lost_start_earlier_starts_for_test(
    pool: &DbPool,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_name: &str,
    worker_id: &str,
) -> HarvestResult<Option<u32>> {
    reconcile_lost_start(pool, task, exec_id, activity_name, worker_id)
        .await
        .map(|started| started.map(|started| started.earlier_starts))
}

/// Whether a WASM start marker whose connection was lost committed (issue
/// #1809).
///
/// The commit can land before the connection drops. The marker then says
/// that the handler started, so the guest must run. Otherwise a later
/// timeout would count a guest that never ran. The read repeats on a
/// transient error, as [`reconcile_lost_start`] does.
///
/// `Ok(true)` means the claim is current and its start is recorded.
async fn reconcile_lost_marker(pool: &DbPool, claim: &queue::TaskClaim) -> HarvestResult<bool> {
    let spacing = crate::pool::retry_spacing(pool);
    let mut attempt = 1;
    loop {
        let started = tokio::time::Instant::now();
        let read = async {
            let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
            queue::claim_handler_started(&mut conn, claim).await
        }
        .await;
        match read {
            Err(error)
                if attempt < FINALIZE_ACQUIRE_ATTEMPTS
                    && crate::pool::is_transient_db_error(&error) =>
            {
                tracing::warn!(
                    task_id = %claim.task_id,
                    attempt,
                    error = %error,
                    "could not read a lost wasm start marker; trying again"
                );
                tokio::time::sleep_until(started + spacing).await;
                attempt += 1;
            }
            outcome => return outcome,
        }
    }
}

/// Whether a WASM start marker that lost its connection committed (issue
/// #1809). A failed read answers `false`, so the guest does not start. The
/// marker then may stay. A later timeout of this claim then counts as
/// started, which needs both a lost commit and a failed read.
#[cfg(feature = "wasm-activities")]
pub(super) async fn lost_marker_committed(pool: &DbPool, claim: &queue::TaskClaim) -> bool {
    match reconcile_lost_marker(pool, claim).await {
        Ok(committed) => committed,
        Err(error) => {
            tracing::warn!(
                task_id = %claim.task_id,
                error = %error,
                "could not check whether a lost wasm start marker committed"
            );
            false
        }
    }
}

/// Test entry point for [`reconcile_lost_marker`].
///
/// # Errors
///
/// The read error.
#[doc(hidden)]
pub async fn reconcile_lost_marker_for_test(
    pool: &DbPool,
    task: &TaskQueueItem,
) -> HarvestResult<bool> {
    let claim = claim_of_task(task)?;
    reconcile_lost_marker(pool, &claim).await
}

/// One read for [`reconcile_lost_start`].
///
/// This claim wrote the start only if an `ActivityStarted` from this worker
/// has a time at or after the claim's `started_at`. An earlier attempt of the
/// same worker wrote its start before this claim. The database clock sets both
/// times: the event row's `DEFAULT NOW()` and the claim's `started_at = NOW()`.
///
/// A later claim by the same worker also matches that test. So the task row
/// must still be `RUNNING` under this claim's `attempt` and `worker_id`. The
/// row is read after the history. A newer start in that history needs a newer
/// claim first, and a newer claim has a larger `attempt`.
///
/// The read first waits for any transaction that holds the task row lock. A
/// start whose connection dropped can still be committing, and a plain read
/// would miss it.
async fn read_lost_start(
    pool: &DbPool,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_name: &str,
    worker_id: &str,
) -> HarvestResult<Option<StartedActivity>> {
    let Some(claimed_at) = task.started_at else {
        return Ok(None);
    };
    let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
    // The lost start can still be committing, holding the task row lock. Wait
    // for it so the history read below sees the outcome. A start with a
    // handler holds only `FOR NO KEY UPDATE`, which `FOR KEY SHARE` would not
    // wait for.
    {
        use crate::schema::harvest_task_queue::dsl;
        dsl::harvest_task_queue
            .find(task.id)
            .select(dsl::id)
            .for_share()
            .first::<uuid::Uuid>(&mut conn)
            .await
            .optional()
            .map_err(crate::error::database_error)?;
    }
    let history = store::load_history_with_timestamps(&mut conn, exec_id).await?;
    let events: Vec<WorkflowEvent> = history.iter().map(|(_, event)| event.clone()).collect();
    let Some(activity_id) = pending_activity_id_for_task(&events, task, activity_name)? else {
        return Ok(None);
    };
    let ours = history.iter().any(|(at, event)| {
        *at >= claimed_at
            && matches!(
                event,
                WorkflowEvent::ActivityStarted { activity_id: id, worker_id: by }
                    if *id == activity_id && by.as_str() == worker_id
            )
    });
    if !ours {
        return Ok(None);
    }
    let claim = queue::TaskClaim::new(task.id, worker_id, task.attempt);
    if !queue::claim_is_current(&mut conn, &claim).await? {
        return Ok(None);
    }
    let execution = load_workflow_execution(&conn, exec_id).await?;
    // The history holds the start of this claim too, so it does not count.
    // A row with an activity id counts none, as the start transaction does.
    let earlier_starts = if task.activity_id.is_none() {
        count_activity_starts(&events, activity_id).saturating_sub(1)
    } else {
        0
    };
    Ok(Some(StartedActivity {
        activity_id,
        workflow_id: execution.workflow_id,
        workflow_name: execution.workflow_name,
        earlier_starts,
    }))
}

/// Append `ActivityStarted`, and find a start that a lost connection hid
/// (issue #1788).
///
/// A lost connection hides whether the start committed. If it did, the
/// handler must run. A release would add a second start. Returns the
/// connection when it is still usable.
///
/// `handler_runs` is passed to `append_activity_started_if_pending`. The start
/// marker commits in the same transaction as the start, so a reconciled start
/// also has its marker (issue #1809).
///
/// A lost connection gives back `None` for the connection. Its result is the
/// reconciled start, or the original error when no committed start is found.
#[allow(clippy::too_many_arguments)]
pub(super) async fn append_start_or_reconcile(
    pool: &DbPool,
    mut conn: crate::pool::PooledConn,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_name: &str,
    worker_id: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
    handler_runs: bool,
) -> (
    HarvestResult<Option<StartedActivity>>,
    Option<crate::pool::PooledConn>,
) {
    let started = append_activity_started_if_pending(
        &mut conn,
        task,
        exec_id,
        activity_name,
        worker_id,
        codecs,
        handler_runs,
    )
    .await;
    match started {
        Err(error) if crate::pool::is_connection_lost(&error) => {
            // Return the dead connection first. It holds a pool slot, and the
            // reconcile read needs one.
            drop(conn);
            let found = reconcile_lost_start(pool, task, exec_id, activity_name, worker_id).await;
            let outcome = match found {
                Ok(Some(started)) => Ok(Some(started)),
                Ok(None) => Err(error),
                Err(reconcile_error) => {
                    tracing::warn!(
                        task_id = %task.id,
                        error = %reconcile_error,
                        "could not check whether a lost activity start committed"
                    );
                    Err(error)
                }
            };
            (outcome, None)
        }
        other => (other, Some(conn)),
    }
}

/// Whether [`append_start_or_reconcile`] reports this claim's start on `conn`.
/// Tests use it (issue #1788).
///
/// # Errors
///
/// The start or reconcile error.
#[doc(hidden)]
pub async fn append_start_for_test(
    pool: &DbPool,
    conn: crate::pool::PooledConn,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_name: &str,
    worker_id: &str,
) -> HarvestResult<bool> {
    let (started, _) = append_start_or_reconcile(
        pool,
        conn,
        task,
        exec_id,
        activity_name,
        worker_id,
        &crate::payload_codec::PayloadCodecs::default(),
        true,
    )
    .await;
    started.map(|started| started.is_some())
}

/// Whether [`reconcile_lost_start`] finds this claim's start. Tests use it
/// (issue #1788).
///
/// # Errors
///
/// The reconcile error.
#[doc(hidden)]
pub async fn reconcile_lost_start_for_test(
    pool: &DbPool,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_name: &str,
    worker_id: &str,
) -> HarvestResult<bool> {
    reconcile_lost_start(pool, task, exec_id, activity_name, worker_id)
        .await
        .map(|started| started.is_some())
}

/// Appends `ActivityStarted` for the pending activity of `task`, under the
/// execution row lock and the task claim.
///
/// Returns `None`, with nothing written, when the activity is no longer
/// pending or the claim is lost.
async fn append_activity_started_if_pending(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_name: &str,
    worker_id: &str,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
    // Whether the handler runs after this start (issue #1809). A fail-fast
    // short circuit appends `ActivityStarted` but calls no handler.
    handler_runs: bool,
) -> HarvestResult<Option<StartedActivity>> {
    let pending = Box::pin(begin_and_find_pending_activity(
        conn,
        exec_id,
        task,
        activity_name,
        codecs,
    ))
    .await?;
    let body = match pending {
        Ok(Some(pending)) => {
            write_activity_started(
                conn,
                task,
                exec_id,
                worker_id,
                codecs,
                handler_runs,
                pending,
            )
            .await
        }
        Ok(None) => Ok(None),
        Err(error) => Err(error),
    };
    // A lost claim can have sent its event insert already. So a start that
    // does not apply rolls back.
    if matches!(body, Ok(None)) {
        crate::tx_pipeline::discard(conn).await?;
        return Ok(None);
    }
    crate::tx_pipeline::finish(conn, body).await
}

/// The writes of [`append_activity_started_if_pending`]: the claim check and
/// the `ActivityStarted` event.
///
/// `None` means that the claim is lost. The caller must then roll back.
///
/// # Errors
///
/// Returns a codec error or a database error.
async fn write_activity_started(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    worker_id: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
    handler_runs: bool,
    pending: PendingActivity,
) -> HarvestResult<Option<StartedActivity>> {
    let PendingActivity {
        execution,
        activity_id,
        next_event_id,
        earlier_starts,
    } = pending;
    let Some(claim) = queue::TaskClaim::of(task) else {
        return Ok(None);
    };
    let started_event = [WorkflowEvent::ActivityStarted {
        activity_id,
        worker_id: WorkerId::new(worker_id),
    }];
    // A fail-fast short circuit runs no handler, so it sets no marker.
    // Only a marked attempt's timeout feeds the circuit breaker.
    let append = if handler_runs {
        store::PreparedAppend::new(conn, exec_id, &started_event, next_event_id, codecs)?
    } else {
        None
    };
    if let Some(append) = append {
        let shared: &AsyncPgConnection = conn;
        let (marked, inserted) = futures::future::join(
            queue::mark_claim_handler_started(shared, &claim),
            append.send(shared),
        )
        .await;
        if marked? == queue::ClaimWrite::LeaseLost {
            return Ok(None);
        }
        append.notify(conn, inserted?).await?;
    } else {
        let held = if handler_runs {
            queue::mark_claim_handler_started(conn, &claim).await? == queue::ClaimWrite::Applied
        } else {
            lock_activity_claim(conn, task).await? == queue::ClaimLock::Held
        };
        if !held {
            return Ok(None);
        }
        store::append_events_with_codecs(conn, exec_id, &started_event, next_event_id, codecs)
            .await?;
    }
    Ok(Some(StartedActivity {
        activity_id,
        workflow_id: execution.workflow_id,
        workflow_name: execution.workflow_name,
        earlier_starts,
    }))
}

/// Test seam for the activity start fence (issue #1789).
///
/// Returns the started activity id, or `None` when the start is a no-op.
///
/// # Errors
///
/// Returns the error of the start transaction.
#[doc(hidden)]
pub async fn append_activity_started_for_test(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_name: &str,
    worker_id: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<ActivityExecId>> {
    append_activity_started_if_pending(conn, task, exec_id, activity_name, worker_id, codecs, true)
        .await
        .map(|started| started.map(|s| s.activity_id))
}

/// [`append_activity_started_for_test`] for a start that runs no handler.
///
/// # Errors
///
/// Returns the error of the start transaction.
#[doc(hidden)]
pub async fn append_activity_started_without_handler_for_test(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_name: &str,
    worker_id: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<ActivityExecId>> {
    append_activity_started_if_pending(conn, task, exec_id, activity_name, worker_id, codecs, false)
        .await
        .map(|started| started.map(|s| s.activity_id))
}
