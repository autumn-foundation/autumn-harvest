//! Resume of a paused workflow execution, by an operator or on expiry.

use crate::schema::harvest_workflow_executions_ext;
use crate::table_split::SetExt;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::SignedDuration;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

use super::pause::ResumedWorkflowExecution;
#[cfg(test)]
use super::pause::pause_timeout_exceeded;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::event::WorkflowEvent;
use crate::models::WorkflowExecution;
use crate::queue;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::types::ExecutionId;

/// SQL to shift still-open task rows' cross-retry wall-clock deadline
/// (`schedule_to_close_at`, issue #378) forward by the pause span on resume
/// (issue #609, AC5).
///
/// Binds: `$1` = pause span in microseconds (`BIGINT`), `$2` = the resumed
/// execution's UUID. Only `PENDING`/`RUNNING` rows that actually carry a
/// deadline are touched, mirroring the scanner's enforcement scope.
///
/// **Frozen rows also get their `scheduled_at` shifted** (issue #609). A
/// `PENDING` row whose pre-shift `schedule_to_close_at` has already elapsed was
/// *frozen* for the rest of the pause. It was unclaimable throughout, since the
/// claim query requires `schedule_to_close_at > NOW()`. Both the pause-aware
/// `ScheduleToClose` scanner and the frozen-row-aware `ScheduleToStart` scanner
/// spared it.
///
/// Shifting its `scheduled_at` forward by the same span is harmless. Nothing
/// could have claimed it while frozen. Claim ordering by `scheduled_at` is only
/// perturbed for rows that were out of the running anyway. The shift restores
/// both its `schedule_to_start` budget and its retry-backoff position relative
/// to the resume instant. Without it, the next `ScheduleToStart` scan would
/// instantly kill the row post-resume. The pause consumed its entire
/// `scheduled_at + schedule_to_start` window.
///
/// The shift deliberately does NOT apply to unfrozen `PENDING` rows. They stayed
/// claimable during the pause, because activities are not pause-gated. So their
/// queue position and genuine worker-capacity signal must stay untouched. Nor
/// does it apply to `RUNNING` rows, where `scheduled_at` is meaningless
/// in-flight. The `CASE` reads the pre-update `schedule_to_close_at`, since
/// every `SET` expression of an SQL `UPDATE` sees the old row. So the frozen
/// test is evaluated against the pre-shift deadline.
#[must_use]
pub const fn shift_schedule_to_close_on_resume_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue \
         SET schedule_to_close_at = schedule_to_close_at + ($1::bigint * INTERVAL '1 microsecond'), \
             scheduled_at = CASE \
                 WHEN state = 'PENDING' AND schedule_to_close_at <= NOW() \
                 THEN scheduled_at + ($1::bigint * INTERVAL '1 microsecond') \
                 ELSE scheduled_at END \
         WHERE workflow_exec_id = $2 AND ",
        crate::row_guard::row_guard_sql!("state IN ('PENDING', 'RUNNING')"),
        " AND schedule_to_close_at IS NOT NULL"
    )
}

/// SQL to shift still-open **external** tasks' wall-clock deadline
/// (`harvest_external_tasks.schedule_to_close_at`) forward by the pause span
/// on resume (issue #609).
///
/// Binds: `$1` = pause span in microseconds (`BIGINT`), `$2` = the resumed
/// execution's UUID. Mirrors [`shift_schedule_to_close_on_resume_query`] for
/// the external-task table. Only `PENDING` rows are open; every other external
/// state (`COMPLETED`/`FAILED`/`TIMED_OUT`/`CANCELLED`) is terminal.
/// `schedule_to_close_at` is `NOT NULL` there, so no null guard is needed.
///
/// **Lock ordering (issue #609):** the `harvest_external_tasks` convention is
/// *task row → execution row*. The completion paths in `external_task.rs` set
/// it, and `timeout::enforce_external_task_timeouts` follows it. But this query
/// runs inside the resume transaction, which already holds the execution row
/// lock: the inverted (execution-first) order. Waiting on a task row from here
/// would therefore be an ABBA deadlock. A concurrent completion/scanner could
/// hold that task row and wait on this transaction's execution lock. The
/// `FOR UPDATE SKIP LOCKED` subselect makes this shift *never wait* on a task
/// row, so it cannot participate in a lock cycle.
///
/// Skipping a locked row is semantically safe in every case:
///
/// - A row locked by `complete_externally`/`fail_externally` becomes terminal
///   once this transaction commits (no shift needed).
/// - A row locked by `extend_deadline` gets a fresh `NOW()`-anchored deadline
///   (no paused time charged).
/// - A row locked by the timeout scanner was already expired *before* the pause
///   began, because the scan excludes PAUSED executions. So the shift would not
///   have rescued it anyway. A deadline elapsed before the pause is still
///   elapsed after shifting by exactly the pause span.
#[must_use]
pub const fn shift_external_schedule_to_close_on_resume_query() -> &'static str {
    "UPDATE harvest_external_tasks \
     SET schedule_to_close_at = schedule_to_close_at + ($1::bigint * INTERVAL '1 microsecond'), \
         updated_at = NOW() \
     WHERE id IN (\
         SELECT id FROM harvest_external_tasks \
         WHERE workflow_exec_id = $2 \
         AND state = 'PENDING' \
         FOR UPDATE SKIP LOCKED\
     )"
}

/// Resume-time pause-span and deadline arithmetic, extracted from
/// [`resume_workflow_execution`].
struct ResumeDeadlineShifts {
    pause_span: jiff::SignedDuration,
    pause_duration_secs: f64,
    new_deadline_at: Option<jiff::Timestamp>,
    new_sla_deadline_at: Option<jiff::Timestamp>,
}

/// Returns the latest `paused_at` that the auto-resume scan resumes.
///
/// A ceiling past the `chrono` duration range gives `None`, as `from_std`
/// did. A cutoff before the jiff range also gives `None`. No stored
/// `paused_at` is that early, so the scan resumes nothing and never panics.
fn auto_resume_cutoff(
    now: jiff::Timestamp,
    max_pause_duration: std::time::Duration,
) -> Option<jiff::Timestamp> {
    crate::time::from_std_bounded(max_pause_duration).and_then(|max| now.checked_sub(max).ok())
}

/// Pure resume-time deadline arithmetic (issues #243/#487 × #383).
fn resume_deadline_shifts(
    execution: &WorkflowExecution,
    resumed_at: jiff::Timestamp,
) -> ResumeDeadlineShifts {
    // Clamp the pause span to a non-negative duration. A clock skew can put
    // `paused_at` ahead of `resumed_at`. The clamp then neither reports a
    // negative pause nor rewinds the deadline.
    let pause_span = execution
        .paused_at
        .map(|p| resumed_at - p)
        .filter(|span| *span > SignedDuration::ZERO)
        .unwrap_or(SignedDuration::ZERO);
    let pause_duration_secs =
        std::time::Duration::try_from(pause_span).map_or(0.0, |d| d.as_secs_f64());

    // Pause suspends the SLA clock (issue #383 × #243). Push the absolute
    // execution deadline forward by the time spent paused, so paused
    // wall-clock does not count against the workflow's `execution_timeout`.
    // `None` (no deadline) stays `None`.
    // A shift past the jiff range saturates, so the deadline stays "not due".
    let new_deadline_at = execution
        .deadline_at
        .map(|d| d.checked_add(pause_span).unwrap_or(jiff::Timestamp::MAX));
    // Also push the soft SLA deadline forward (issue #487). A workflow paused
    // mid-flight should not breach its SLA while paused. BUT only suspend a
    // deadline that was still ahead when the pause began. A deadline already
    // passed before the pause stays in the past. The scanner then still
    // observes the breach (which occurred while RUNNING) on the next tick
    // after resume. It is not silently pushed into the future.
    let new_sla_deadline_at = execution
        .sla_deadline_at
        .map(|d| shift_sla_for_pause(d, execution.paused_at, resumed_at));

    ResumeDeadlineShifts {
        pause_span,
        pause_duration_secs,
        new_deadline_at,
        new_sla_deadline_at,
    }
}

/// Pushes a soft SLA deadline forward by the time a run spent paused.
///
/// Resume, cancel and terminate share this rule (issues #383 and #487). Only
/// a deadline that was still ahead at `paused_at` moves. A clock skew can
/// put `paused_at` after `at`, so the pause span is never negative. A stored
/// deadline can read back as [`jiff::Timestamp::MAX`]. A shift past the jiff
/// range saturates to that value, so the deadline stays "not due".
pub(super) fn shift_sla_for_pause(
    sla_deadline_at: jiff::Timestamp,
    paused_at: Option<jiff::Timestamp>,
    at: jiff::Timestamp,
) -> jiff::Timestamp {
    match paused_at {
        Some(p) if sla_deadline_at > p => {
            let pause_span = (at - p).max(SignedDuration::ZERO);
            sla_deadline_at
                .checked_add(pause_span)
                .unwrap_or(jiff::Timestamp::MAX)
        }
        _ => sla_deadline_at,
    }
}

/// Upper bound for the resume-time pause-span shift, in microseconds:
/// 100 years (~3.15e15 µs).
///
/// `crate::time::num_microseconds` returns `None` for a span too long to
/// represent in `i64` microseconds (> ~292,471 years). An `i64::MAX` fallback
/// bound into the `... * INTERVAL '1 microsecond'` shift SQL would raise a
/// Postgres "timestamp/interval out of range" error. That rolls back the whole
/// resume transaction. An unrepresentable (or merely astronomically long) span
/// instead clamps to this finite bound. The bound sits far below Postgres's
/// interval/timestamp range (timestamps top out at year 294276). So the shift
/// SQL can never raise "out of range", and the resume always commits.
const MAX_PAUSE_SHIFT_MICROS: i64 = 100 * 365 * 24 * 3600 * 1_000_000;

/// Pure clamp for the pause-span → microseconds conversion used by
/// [`shift_schedule_to_close_for_resume`]. Non-positive spans pass through,
/// because the caller skips the shift entirely for them. The upper end is
/// bounded by [`MAX_PAUSE_SHIFT_MICROS`], so the bound value is always safe to
/// add to a real timestamp in SQL.
fn clamped_pause_shift_micros(pause_span: jiff::SignedDuration) -> i64 {
    crate::time::num_microseconds(pause_span)
        .unwrap_or(i64::MAX)
        .min(MAX_PAUSE_SHIFT_MICROS)
}

/// AC5 (issue #609) × #378: pause also suspends the per-activity cross-retry
/// wall-clock deadline. Shifts `schedule_to_close_at` of each still-open task
/// row forward by the clamped pause span. For pause-frozen `PENDING` rows it
/// also shifts `scheduled_at` (see [`shift_schedule_to_close_on_resume_query`]).
/// It also shifts `schedule_to_close_at` of each still-`PENDING` external task
/// (see [`shift_external_schedule_to_close_on_resume_query`]; issue #609
/// post-review hardening, finding 2). Runs on the caller's connection so it
/// joins the resume transaction.
///
/// This mirrors the unconditional shift of `deadline_at`, not the
/// elapsed-deadline carve-out of `sla_deadline_at`. A shift by exactly the
/// pause span never grants extra budget. A deadline that elapsed before the
/// pause (`deadline < paused_at`) is still in the past after the shift
/// (`deadline + span < paused_at + span = resumed_at`). So the scanner times it
/// out on its next tick after resume. A deadline still ahead keeps exactly its
/// remaining budget.
async fn shift_schedule_to_close_for_resume(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    pause_span: jiff::SignedDuration,
) -> HarvestResult<()> {
    let pause_span_micros = clamped_pause_shift_micros(pause_span);
    if pause_span_micros > 0 {
        diesel::sql_query(shift_schedule_to_close_on_resume_query())
            .bind::<diesel::sql_types::BigInt, _>(pause_span_micros)
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(conn)
            .await
            .map_err(database_error)?;
        diesel::sql_query(shift_external_schedule_to_close_on_resume_query())
            .bind::<diesel::sql_types::BigInt, _>(pause_span_micros)
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(conn)
            .await
            .map_err(database_error)?;
    }
    Ok(())
}

/// Resume a paused workflow execution (issue #383).
///
/// Appends a [`WorkflowEvent::WorkflowExecutionResumed`] event and moves the
/// execution back to `RUNNING`. It clears the pause audit metadata and wakes
/// the parked workflow task, so the workflow advances on its next decision.
/// Timers that came due while paused fire on the next decision, in their
/// original order. Signals queued during the pause are delivered in order.
///
/// A resume of an execution that is *not* paused is a **success no-op**
/// (issue #609, AC7). This covers `RUNNING` and every terminal state. Nothing
/// is mutated and no event is appended. The result reports
/// `newly_resumed: false` with a zero pause duration. Rationale: idempotent
/// operator retry. A resume retried after the run already resumed, or
/// completed after resume, must not error. This mirrors the Phase 3.32
/// terminate `newly_terminated: false` no-op precedent.
///
/// # Errors
///
/// - [`HarvestError::NotFound`] when the execution does not exist (→ 404).
/// - [`HarvestError::Database`] for persistence failures.
#[allow(clippy::too_many_lines)]
pub async fn resume_workflow_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    actor: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<ResumedWorkflowExecution> {
    let actor = if actor.trim().is_empty() {
        "anonymous".to_string()
    } else {
        actor.trim().to_string()
    };

    let resumed_at = Timestamp::now();
    let result = Box::pin(
        conn.transaction::<ResumedWorkflowExecution, HarvestError, _>(async |conn| {
            let actor = actor.clone();
            let execution = harvest_workflow_executions::table
                .find(exec_id.as_uuid())
                .select(WorkflowExecution::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?
                .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

            if execution.state != "PAUSED" {
                // Success no-op (issue #609, AC7): idempotent operator
                // retry — see the function doc comment.
                return Ok(ResumedWorkflowExecution {
                    exec_id,
                    state: execution.state,
                    actor,
                    pause_duration_secs: 0.0,
                    newly_resumed: false,
                    workflow_name: execution.workflow_name,
                    queue_name: execution.queue_name,
                });
            }

            let ResumeDeadlineShifts {
                pause_span,
                pause_duration_secs,
                new_deadline_at,
                new_sla_deadline_at,
            } = resume_deadline_shifts(&execution, resumed_at);

            // Undecoded: this reads `next_event_id` only (see the loader's docs).
            let history = store::load_history_undecoded(conn, exec_id).await?;
            store::append_events(
                conn,
                exec_id,
                &[WorkflowEvent::WorkflowExecutionResumed {
                    resumed_at,
                    actor: actor.clone(),
                }],
                history.next_event_id,
            )
            .await?;

            let updated =
                diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                    .filter(harvest_workflow_executions::state.eq("PAUSED"))
                    .set((
                        harvest_workflow_executions::state.eq("RUNNING"),
                        harvest_workflow_executions::paused_at
                            .eq(None::<crate::time::sql::SqlTimestamp>),
                        harvest_workflow_executions::pause_reason.eq(None::<String>),
                        harvest_workflow_executions::pause_actor.eq(None::<String>),
                        harvest_workflow_executions::deadline_at.eq(new_deadline_at.to_diesel()),
                        SetExt(
                            harvest_workflow_executions_ext::sla_deadline_at
                                .eq(new_sla_deadline_at.to_diesel()),
                        ),
                    ))
                    .execute(conn)
                    .await
                    .map_err(database_error)?;

            if updated == 0 {
                return Err(HarvestError::Config(format!(
                    "workflow execution {exec_id} is no longer paused"
                )));
            }

            // Refresh any durable-mutex leases this holder owns (issue
            // #691). A PAUSED holder runs no decision cycles, so it stops
            // renewing its leases. The lease-reclaim scanner skips PAUSED
            // holders, but on resume the lease may be stale. So push it
            // forward now, in the transaction that flips PAUSED->RUNNING, to
            // keep mutual exclusion. A no-op when the mutex tables are
            // absent (guarded). The terminal sweep in
            // `evaluate_triggers_for_execution` covers cancel/terminate.
            // Best-effort, like the per-cycle renewal at the top of
            // `process_workflow_task`. A transient renewal failure is logged
            // and tolerated, and does not roll back the resume. The TTL
            // exceeds several decision cycles, and the reclaim path
            // re-checks under the advisory lock. So a lease renewal hiccup
            // never fails a healthy resume. The resumed holder renews again
            // on its next cycle.
            if let Err(e) = crate::mutex::renew_leases_for_holder(
                conn,
                exec_id,
                crate::mutex::effective_mutex_lease_ttl(),
            )
            .await
            {
                tracing::warn!(
                    exec_id = %exec_id,
                    error = %e,
                    "failed to renew durable-mutex leases on resume (best-effort)"
                );
            }

            shift_schedule_to_close_for_resume(conn, exec_id, pause_span).await?;

            // Re-arm the executor: wake the parked workflow task so the
            // workflow advances on its next decision attempt. Any timer that
            // fired while paused, or signal queued during the pause, is
            // processed when the woken task is claimed.
            queue::wake_workflow_task(conn, exec_id).await?;

            Ok(ResumedWorkflowExecution {
                exec_id,
                state: "RUNNING".to_string(),
                actor,
                pause_duration_secs,
                newly_resumed: true,
                workflow_name: execution.workflow_name,
                queue_name: execution.queue_name,
            })
        }),
    )
    .await?;

    // A no-op resume never actually resumed anything: skip the duration
    // histogram so zero-length phantom samples do not skew percentiles
    // (mirrors pause gating `record_workflow_paused` on `newly_paused`).
    if result.newly_resumed {
        metrics.record_workflow_pause_duration(
            &result.workflow_name,
            &result.queue_name,
            result.pause_duration_secs,
        );
    }

    Ok(result)
}

/// Auto-resume executions that have been paused longer than `max_pause_duration`
/// (issue #383, bounded pause).
///
/// Scans `PAUSED` executions whose `paused_at` exceeds the ceiling and resumes
/// each with `actor = "auto-resume(timeout)"`. This prevents orphaned-pause
/// backlogs when an operator pauses during an incident and forgets to resume.
///
/// Returns the number of executions auto-resumed.
///
/// # Errors
///
/// Returns the first database or persistence error encountered. Per-execution
/// races (an execution resumed or cancelled concurrently) are skipped, not
/// treated as fatal.
pub async fn auto_resume_expired_pauses(
    conn: &mut AsyncPgConnection,
    max_pause_duration: std::time::Duration,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<usize> {
    let Some(cutoff) = auto_resume_cutoff(Timestamp::now(), max_pause_duration) else {
        return Ok(0);
    };

    let expired: Vec<ExecutionId> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::state.eq("PAUSED"))
        .filter(harvest_workflow_executions::paused_at.is_not_null())
        .filter(harvest_workflow_executions::paused_at.le(Some(cutoff).to_diesel()))
        .select(harvest_workflow_executions::id)
        .load::<Uuid>(conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .map(ExecutionId::from_uuid)
        .collect();

    let mut resumed = 0;
    for exec_id in expired {
        match resume_workflow_execution(conn, exec_id, "auto-resume(timeout)", metrics).await {
            Ok(r) if r.newly_resumed => {
                resumed += 1;
                tracing::warn!(
                    exec_id = %exec_id,
                    "auto-resumed workflow execution after exceeding max pause duration"
                );
            }
            // The execution was resumed or cancelled between the scan and the
            // claim. Since issue #609 this is a `newly_resumed: false` no-op.
            // It is not fatal for the sweep.
            Ok(_) | Err(HarvestError::Config(_) | HarvestError::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
    }

    Ok(resumed)
}

#[cfg(test)]
mod pause_helper_tests {
    use super::{
        MAX_PAUSE_SHIFT_MICROS, auto_resume_cutoff, clamped_pause_shift_micros,
        pause_timeout_exceeded, resume_deadline_shifts,
        shift_external_schedule_to_close_on_resume_query, shift_schedule_to_close_on_resume_query,
        shift_sla_for_pause,
    };
    use jiff::{SignedDuration, Timestamp};
    use std::time::Duration;

    #[test]
    fn pause_shift_micros_clamps_unrepresentable_span_to_finite_bound() {
        // An i64::MAX fallback bound into the `* INTERVAL '1 microsecond'`
        // shift SQL would raise a PostgreSQL "timestamp/interval out of range"
        // error and roll back the resume transaction. So a span too long for
        // `num_microseconds` must clamp to the finite cap.
        assert_eq!(
            clamped_pause_shift_micros(SignedDuration::MAX),
            MAX_PAUSE_SHIFT_MICROS
        );
        // A representable-but-absurd span beyond the cap clamps too.
        assert_eq!(
            clamped_pause_shift_micros(crate::time::days(200 * 365)),
            MAX_PAUSE_SHIFT_MICROS
        );
    }

    #[test]
    fn pause_shift_micros_passes_normal_spans_through_untouched() {
        assert_eq!(
            clamped_pause_shift_micros(SignedDuration::from_mins(30)),
            30 * 60 * 1_000_000
        );
        assert_eq!(clamped_pause_shift_micros(SignedDuration::ZERO), 0);
        // Non-positive spans pass through; the caller skips the shift for
        // them (`pause_span_micros > 0` guard).
        assert_eq!(
            clamped_pause_shift_micros(SignedDuration::from_secs(-5)),
            -5_000_000
        );
    }

    /// A clamped chrono-era deadline reads as `Timestamp::MAX`. A resume then
    /// keeps it at `MAX` and does not panic.
    #[test]
    fn resume_shift_saturates_a_deadline_at_the_end_of_the_range() {
        let mut execution = crate::reset::tests::execution_in_state("PAUSED");
        let resumed_at = jiff::Timestamp::constant(1_700_000_000, 0);
        execution.paused_at = Some(resumed_at - SignedDuration::from_hours(1));
        execution.deadline_at = Some(jiff::Timestamp::MAX);
        execution.sla_deadline_at = Some(jiff::Timestamp::MAX);
        let shifts = resume_deadline_shifts(&execution, resumed_at);
        assert_eq!(shifts.pause_span, SignedDuration::from_hours(1));
        assert_eq!(shifts.new_deadline_at, Some(jiff::Timestamp::MAX));
        assert_eq!(shifts.new_sla_deadline_at, Some(jiff::Timestamp::MAX));
    }

    /// Cancel and terminate of a paused run shift a saturated SLA deadline.
    /// The shift keeps it at `MAX` and does not panic.
    #[test]
    fn pause_shift_saturates_a_saturated_sla_deadline() {
        let at = Timestamp::constant(1_700_000_000, 0);
        let paused_at = Some(at - SignedDuration::from_hours(1));
        // Postgres keeps microseconds, so a stored `MAX` reads back 999 ns early.
        let stored_max = Timestamp::MAX - SignedDuration::from_nanos(999);
        assert_eq!(
            shift_sla_for_pause(stored_max, paused_at, at),
            Timestamp::MAX
        );
        assert_eq!(
            shift_sla_for_pause(Timestamp::MAX, paused_at, at),
            Timestamp::MAX
        );
        let ahead = at + SignedDuration::from_hours(2);
        assert_eq!(
            shift_sla_for_pause(ahead, paused_at, at),
            ahead + SignedDuration::from_hours(1)
        );
        let elapsed = at - SignedDuration::from_hours(2);
        assert_eq!(shift_sla_for_pause(elapsed, paused_at, at), elapsed);
        assert_eq!(shift_sla_for_pause(ahead, None, at), ahead);
    }

    /// A ceiling that `chrono` held, or refused, resumes nothing and does
    /// not panic.
    #[test]
    fn auto_resume_cutoff_is_none_for_a_ceiling_past_the_jiff_range() {
        let now = Timestamp::constant(1_700_000_000, 0);
        let hour = Duration::from_secs(3_600);
        assert_eq!(
            auto_resume_cutoff(now, hour),
            Some(now - SignedDuration::from_hours(1))
        );
        let far = Duration::from_secs(1_000_000_000_000);
        assert_eq!(auto_resume_cutoff(now, far), None);
        assert_eq!(auto_resume_cutoff(now, Duration::MAX), None);
    }

    #[test]
    fn resume_shift_query_targets_open_deadline_bearing_tasks_only() {
        // AC5 (issue #609) × #378: on resume, still-open task rows carrying a
        // cross-retry deadline are shifted forward by the pause span.
        let sql = shift_schedule_to_close_on_resume_query();
        assert!(sql.contains("UPDATE harvest_task_queue"));
        assert!(
            sql.contains("schedule_to_close_at = schedule_to_close_at +"),
            "must shift the existing deadline, not overwrite it"
        );
        assert!(
            sql.contains("'PENDING'") && sql.contains("'RUNNING'"),
            "only open tasks are shifted; terminal rows stay untouched"
        );
        assert!(
            sql.contains("schedule_to_close_at IS NOT NULL"),
            "tasks without a deadline must not be touched"
        );
        assert!(
            sql.contains("workflow_exec_id = $2"),
            "the shift is scoped to the resumed execution"
        );
    }

    #[test]
    fn resume_shift_query_restores_scheduled_at_for_frozen_rows_only() {
        // Finding 3 (issue #609 post-review hardening), option (b). The
        // pre-shift schedule_to_close_at of a pause-frozen PENDING row
        // already elapsed, so it was unclaimable for the rest of the pause.
        // Its scheduled_at also shifts forward. That restores its
        // schedule_to_start budget and retry-backoff position. Unfrozen
        // PENDING rows (still claimable during the pause) and RUNNING rows
        // must keep scheduled_at untouched.
        let sql = shift_schedule_to_close_on_resume_query();
        assert!(
            sql.contains("scheduled_at = CASE"),
            "scheduled_at must be shifted conditionally, never unconditionally"
        );
        assert!(
            sql.contains("WHEN state = 'PENDING' AND schedule_to_close_at <= NOW()"),
            "the frozen predicate is PENDING + pre-shift deadline already elapsed"
        );
        assert!(
            sql.contains("THEN scheduled_at + ($1::bigint * INTERVAL '1 microsecond')"),
            "frozen rows shift scheduled_at by exactly the pause span"
        );
        assert!(
            sql.contains("ELSE scheduled_at END"),
            "non-frozen rows must keep their scheduled_at"
        );
    }

    #[test]
    fn external_resume_shift_query_targets_open_external_tasks_only() {
        // Finding 2 (issue #609 post-review hardening): resume also shifts
        // the execution's still-open external tasks' wall-clock deadline by
        // the pause span, mirroring the task-queue treatment.
        let sql = shift_external_schedule_to_close_on_resume_query();
        assert!(sql.contains("UPDATE harvest_external_tasks"));
        assert!(
            sql.contains("schedule_to_close_at = schedule_to_close_at +"),
            "must shift the existing deadline, not overwrite it"
        );
        assert!(
            sql.contains("state = 'PENDING'"),
            "only PENDING external tasks are open; terminal rows stay untouched"
        );
        assert!(
            sql.contains("workflow_exec_id = $2"),
            "the shift is scoped to the resumed execution"
        );
        assert!(
            sql.contains("updated_at = NOW()"),
            "external-task mutations stamp updated_at"
        );
    }

    #[test]
    fn external_resume_shift_query_never_waits_on_a_locked_task_row() {
        // Issue #609 post-review hardening: the harvest_external_tasks lock
        // convention is task row → execution row (completion paths, timeout
        // scanner). But this shift runs with the execution row lock already
        // held, which is the inverted order. So it must never *wait* on a
        // task row (SKIP LOCKED). Otherwise a concurrent completion/scanner
        // that holds the task row and waits on this execution lock would
        // ABBA-deadlock. Skipped rows are safe by construction (see the doc
        // comment of the query).
        let sql = shift_external_schedule_to_close_on_resume_query();
        assert!(
            sql.contains("FOR UPDATE SKIP LOCKED"),
            "the shift must skip, not wait on, concurrently locked task rows"
        );
        assert!(
            sql.contains("WHERE id IN ("),
            "locking happens in the subselect so the outer UPDATE only \
             touches rows this transaction actually holds"
        );
    }

    #[test]
    fn pause_not_expired_within_ceiling() {
        let now = Timestamp::now();
        let paused_at = now - SignedDuration::from_mins(30);
        assert!(
            !pause_timeout_exceeded(paused_at, now, Duration::from_secs(3600)),
            "a 30-minute pause must not exceed a 1-hour ceiling"
        );
    }

    #[test]
    fn pause_expired_past_ceiling() {
        let now = Timestamp::now();
        let paused_at = now - SignedDuration::from_hours(25);
        assert!(
            pause_timeout_exceeded(paused_at, now, Duration::from_hours(24)),
            "a 25-hour pause must exceed the 24-hour ceiling"
        );
    }

    #[test]
    fn pause_expired_exactly_at_ceiling() {
        let now = Timestamp::now();
        let paused_at = now - SignedDuration::from_hours(24);
        assert!(
            pause_timeout_exceeded(paused_at, now, Duration::from_hours(24)),
            "a pause exactly at the ceiling is expired (>=)"
        );
    }

    #[test]
    fn zero_ceiling_expires_immediately() {
        let now = Timestamp::now();
        assert!(
            pause_timeout_exceeded(now, now, Duration::ZERO),
            "a zero ceiling must not strand a paused execution"
        );
    }
}
