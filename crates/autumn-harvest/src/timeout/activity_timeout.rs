//! Enforcement of one activity task timeout.

use super::classify::TimeoutReason;
use super::locks::ActivityTimeoutOutcome;
use super::locks::TaskTimeoutDisposition;
use super::locks::TimeoutEnforcement;
use super::locks::expected_task_states_for_timeout;
use super::locks::lock_task_for_timeout;
use super::locks::lock_workflow_execution_row_and_load_history;
use super::locks::pause_suppresses_timeout_enforcement;
use super::locks::pending_activity_id_for_task;
use super::locks::schedule_to_start_still_expired;
use super::locks::schedule_to_start_still_expired_unlocked;
use super::locks::task_timeout_disposition;
use super::locks::timeout_error;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::models::TaskQueueItem;
use crate::queue;
use crate::store;
use crate::telemetry::MetricsRecorder;
use crate::types::ExecutionId;
use diesel_async::AsyncPgConnection;
use jiff::Timestamp;

// The `dispatch::buffered_settled` wrap (issue #1429) added two lines over
// the 100-line cap. The transaction below is one atomic unit; splitting it
// would only move lines around, not shrink the function.
#[allow(clippy::too_many_lines)]
pub(super) async fn enforce_activity_timeout(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: crate::types::ExecutionId,
    reason: &TimeoutReason,
    circuit_breakers: Option<&crate::circuit_breaker::CircuitBreakerRegistry>,
    metrics: &(dyn MetricsRecorder + Send + Sync),
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    let Some(activity_name) = task.activity_name.as_deref() else {
        return queue::fail_task(conn, task.id, &timeout_error("activity", reason)).await;
    };
    let error = timeout_error(activity_name, reason);

    // Did the task time out (vs. a no-op because the task already moved on)?
    // Only a real enforcement can count toward the breaker.
    //
    // Pinned `READ COMMITTED`, not the session default (issue #619). The
    // queue advisory lock taken below is a `SELECT`, so it fixes the
    // snapshot of this transaction and *then* waits for an in-flight pause.
    // Under `REPEATABLE READ` that snapshot is the only one. After the pause
    // commits and releases the lock, `is_queue_paused` still reads pre-pause
    // state and returns false. This enforcer then fails the task *after the
    // hold was acknowledged*. That defeats the whole point of queue pause.
    // `queue::claim_task` pins the same level for the same reason. An
    // inherited level would let `default_transaction_isolation = repeatable
    // read` on the database or the role disable the guarantee from outside.
    let mut tx = conn.build_transaction().read_committed();
    // Mark the claim before the transaction can requeue it (issue #1809).
    // The handler can return as soon as the requeue commits. A result that
    // arrives while the mark is provisional is held. The code after the
    // transaction confirms the mark, which drops the held result, or rolls
    // it back, which applies the held result.
    let claim_key = crate::circuit_breaker::ClaimKey {
        task_id: task.id,
        attempt: task.attempt,
        started_at: task.started_at,
    };
    // The guard rolls the mark back on every exit that does not confirm it,
    // including a dropped future. A mark left provisional would hold a late
    // result, and with it a probe slot, for good.
    let mut provisional =
        ProvisionalTimeoutMark::new(circuit_breakers, activity_name, claim_key, metrics);
    // A schedule-to-close timeout can end a later claim than the scanned
    // one. The transaction marks that claim under its row lock, so the
    // owner cannot see its loss before the mark. This guard rolls the mark
    // back on every exit that does not confirm it.
    let current_mark = std::sync::Mutex::new(None::<ProvisionalTimeoutMark<'_>>);
    // `wake_workflow_task` below raises a dispatch hint (issue #1429). The
    // scope ties its publish to this transaction's commit.
    //
    // `enforce_timeouts_once_on_conn_shard` calls this once per timed-out
    // activity task in its own sweep loop (issue #1429). A
    // synchronous per-row publish (`buffered_settled`) would pay a Redis
    // round trip once per row. It would stall the sweep when the channel
    // is slow, even though Postgres already committed. Hand hints to the
    // background publisher instead, the same fix already applied to the
    // outbox sweeps in this file.
    let enforced = crate::dispatch::buffered_settled_in_background(Box::pin(
        tx.run::<TimeoutEnforcement, HarvestError, _>(async |conn| {
            let error = error.clone();

            // Authoritative QUEUE-pause re-check (issue #619). The scan predicate
            // is a non-locking snapshot. A queue pause that commits after the scan
            // would otherwise let this transaction fail, on schedule-to-start, the
            // very task the hold protects.
            //
            // The execution-pause re-check further down is authoritative because
            // both sides lock the *execution row*. `pause_queue` shares no row
            // with this transaction, so a bare re-read would not serialize. A
            // pause could commit between the read and the commit of this
            // transaction. So both sides take the same queue-scoped advisory
            // lock. A pause is then either fully visible here or blocked until
            // this enforcement commits.
            //
            // LOCK ORDERING (load-bearing): this runs FIRST, before the execution
            // and task row locks below. `resume_queue` takes the same advisory
            // lock, and *then* its `scheduled_at` shift row-locks every PENDING
            // task on the queue. Rows first and the advisory lock after would
            // invert that order. Enforcement would hold a task row and wait on the
            // advisory lock. Resume would hold the advisory lock and wait on that
            // task row. Postgres would abort one of them, and fail either the
            // timeout pass or the resume of the operator. Both paths now take
            // advisory-then-rows. `enforce_external_task_timeouts` documents the
            // same convention for its `harvest_external_tasks` task-row ->
            // execution-row order.
            //
            // `queue_pause_suppresses_timeout` scopes this to `ScheduleToStart`
            // only. The absolute `schedule_to_close` deadline keeps ticking during
            // a queue pause. Heartbeat and start-to-close apply to RUNNING rows
            // that a pause never touches. So the far more common in-flight timeout
            // paths never take the lock. Bailing here also skips the row locks and
            // history load for a held task.
            //
            // SHARED mode: exclusive would block every claim's
            // `try_lock_queue_for_claim` for this whole transaction, stalling
            // dispatch on a queue that is not paused at all. Shared still mutually
            // excludes the exclusive pause/resume, which is the only ordering this
            // re-check needs. See `lock_queue_for_timeout_recheck`.
            if matches!(reason, TimeoutReason::ScheduleToStart) {
                crate::queue_pause::lock_queue_for_timeout_recheck(conn, &task.queue_name).await?;
                if crate::queue_pause::queue_pause_suppresses_timeout(
                    reason,
                    crate::queue_pause::is_queue_paused(conn, &task.queue_name).await?,
                ) {
                    return Ok(None);
                }
                // ACTIVITY-pause re-check (issue #807), the per-activity-type
                // sibling of the queue re-check above. Same staleness problem,
                // same fix. The scan predicate is a non-locking snapshot. A pause
                // that commits after the scan would otherwise let this
                // transaction fail, on schedule-to-start, a task the hold protects.
                //
                // No advisory lock (unlike the queue path). This copy is an
                // ADVISORY FAST PATH: it lets a held task bail before paying for the
                // execution row lock and history load below. It is NOT the
                // guarantee. The very next statement,
                // `lock_workflow_execution_row_and_load_history`, can block for an
                // UNBOUNDED period behind any other holder of that row.
                // `pause_activity` shares no row with this transaction, so it
                // commits freely during that wait (issue #807). The authoritative
                // re-check therefore runs AFTER the row locks; see it below.
                // Placed after the queue re-check so the two read coarse-to-fine,
                // and before `schedule_to_start_still_expired_unlocked` so a held
                // task short-circuits on the cheaper condition.
                //
                // Scoped by `task_type = 'activity'` to match the scan predicate
                // exactly. A *workflow* task can carry a non-NULL `activity_name`:
                // the engine stamps the `'mixed_signal_suspension'` sentinel there.
                // Without this scope, an activity paused under that name would
                // suppress the schedule-to-start timeout of a workflow task. Today
                // that is unreachable only because workflow tasks are enqueued with
                // `schedule_to_start: None`, so they never reach this scan. Reliance
                // on that would make the enforcer disagree with its own scan
                // predicate as soon as a workflow task gains one.
                if task.task_type == crate::activity_pause::ACTIVITY_TASK_TYPE
                    && let Some(activity_name) = task.activity_name.as_deref()
                    && crate::activity_pause::activity_pause_suppresses_timeout(
                        reason,
                        crate::activity_pause::is_activity_paused(conn, activity_name).await?,
                    )
                {
                    return Ok(None);
                }
                // A *completed* pause/resume cycle leaves nothing for either check
                // above to suppress on, but resume has already credited the held
                // time back into `scheduled_at`. Re-read the row-current deadline
                // before trusting the scan snapshot, or a task is timed out the
                // instant its deadline was extended. Covers both the queue (#619)
                // and activity (#807) resume paths, which shift the same column.
                //
                // Unlocked here (issue #619): a lock on the task row before the
                // execution row below would invert the documented
                // execution-row -> task-row order. It would deadlock against
                // `resume_workflow_execution`. This fast path skips the execution
                // lock and history load for the common held-task case. The
                // authoritative locked re-read runs after the row locks below.
                if !schedule_to_start_still_expired_unlocked(conn, task.id).await? {
                    return Ok(None);
                }
            }

            let (execution, history) =
                lock_workflow_execution_row_and_load_history(conn, exec_id, codecs).await?;
            let Some(locked) = lock_task_for_timeout(conn, task).await? else {
                return Ok(None);
            };
            if !expected_task_states_for_timeout(reason).contains(&locked.state.as_str()) {
                return Ok(None);
            }
            // A start-to-close or heartbeat timeout judges one claim (issue
            // #1809). When a later claim holds the row, the scan snapshot is
            // stale and the new attempt has its own clock. A heartbeat that
            // landed after the scan also cancels the timeout.
            if reason.retries_per_policy()
                && (!locked.scanned_claim
                    || (matches!(reason, TimeoutReason::Heartbeat) && !locked.heartbeat_expired))
            {
                return Ok(None);
            }
            // Authoritative `schedule_to_start` deadline re-read. It runs here,
            // after the execution row lock above. The transaction already holds
            // the task row from `lock_task_for_timeout`. So the read keeps the
            // execution-row -> task-row lock order. The unlocked fast-path check
            // near the top of this transaction is advisory. Only this one is
            // trusted. Only a lock held across the `scheduled_at` shift of the
            // resume can serialize against that shift.
            if matches!(reason, TimeoutReason::ScheduleToStart)
                && !schedule_to_start_still_expired(conn, task.id).await?
            {
                return Ok(None);
            }
            // Authoritative ACTIVITY-pause re-check, AFTER the blocking row
            // acquisitions above (issue #807).
            //
            // The copy near the top of this transaction is a fast path only. Between
            // it and here sits `lock_workflow_execution_row_and_load_history`, a
            // `FOR UPDATE` that can block for an UNBOUNDED period. Any other
            // transaction that holds the execution row blocks it. `pause_activity`
            // touches neither that row nor this task row. So an operator pause
            // commits during that wait and returns success. Without this re-check,
            // the enforcer appended `ActivityTimedOut` and failed the very task the
            // acknowledged hold protects. That happened seconds after the operator
            // was told the brake had taken.
            //
            // The queue path does not have this problem.
            // `lock_queue_for_timeout_recheck` takes a shared advisory lock at the
            // TOP of this transaction and holds it through COMMIT. So `pause_queue`
            // cannot interleave at all. The activity path takes no advisory lock on
            // purpose. A new keyspace would impose a fleet-wide
            // queue-before-activity ordering rule. It would also add an ABBA hazard
            // on two paths that today take none. So a re-read after the last
            // blocking acquisition buys the same guarantee. That makes the
            // documented residual "bounded by this transaction's own remaining
            // work". Every statement from here to COMMIT touches only rows that
            // this transaction already holds.
            //
            // Cheap by construction: one indexed `EXISTS` on `harvest_activity_pauses`.
            // It runs only on the `ScheduleToStart` path, the rarest of the four.
            // `activity_pause_suppresses_timeout` is false for every other reason.
            if task.task_type == crate::activity_pause::ACTIVITY_TASK_TYPE
                && let Some(activity_name) = task.activity_name.as_deref()
                && crate::activity_pause::activity_pause_suppresses_timeout(
                    reason,
                    crate::activity_pause::is_activity_paused(conn, activity_name).await?,
                )
            {
                return Ok(None);
            }
            // Authoritative PAUSED re-check under the execution row lock
            // (issue #609). The scan snapshot's PAUSED
            // exclusions are non-locking. A pause can commit after the scan, or
            // while this transaction waited on the lock that
            // `pause_workflow_execution` itself holds. This check must honour
            // it, or the timeout lands mid-pause. See
            // `pause_suppresses_timeout_enforcement` for the per-reason
            // scoping (schedule_to_close always; schedule_to_start only
            // for a now-frozen row; heartbeat/start-to-close pause-blind).
            if pause_suppresses_timeout_enforcement(
                reason,
                &execution.state,
                locked.schedule_to_close_at,
                Timestamp::now(),
            ) {
                return Ok(None);
            }
            // A late timeout must not change a sealed run (issue #1870). A
            // workflow can end while its activity still runs. The timeout then
            // fails the orphan task only. It appends no event and wakes nothing,
            // as for a workflow task. A retry would run the handler again.
            match task_timeout_disposition(&execution.state) {
                TaskTimeoutDisposition::Enforce => {}
                TaskTimeoutDisposition::FailTaskOnly => {
                    queue::fail_task(conn, task.id, &error).await?;
                    return Ok(None);
                }
                TaskTimeoutDisposition::Skip => return Ok(None),
            }
            // (The queue-pause re-check runs at the TOP of this transaction, before
            // the row locks above — see the lock-ordering note there.)
            let activity_id =
                match pending_activity_id_for_task(&history.events, task, activity_name) {
                    Ok(Some(activity_id)) => activity_id,
                    Ok(None) => return Ok(None),
                    Err(missing_error) => {
                        let fallback = missing_error.to_string();
                        queue::fail_task(conn, task.id, &fallback).await?;
                        return Ok(None);
                    }
                };
            let outcome = |retried, started_attempt| {
                Some(ActivityTimeoutOutcome {
                    retried,
                    handler_started: locked.handler_started,
                    scanned_claim: locked.scanned_claim,
                    started_attempt,
                    handler_elapsed_secs: locked.current_handler_elapsed_secs,
                })
            };
            // Timeout retry (issue #1809, ADR 0005). A start-to-close or
            // heartbeat timeout retries per the retry policy, as a handler
            // failure does. The check above confirmed the scanned claim, and
            // the requeue is fenced by it too. It appends no event: the
            // workflow sees only the final outcome. It keeps `crash_strikes`,
            // because a timeout does not prove that the attempt ended without
            // a crash.
            //
            // No retry starts after `schedule_to_close`. A paused execution
            // is the exception, because a pause stops that clock. Resume then
            // shifts the deadline, as on the worker retry path.
            if reason.retries_per_policy()
                && let Some(delay) = crate::worker::timeout_retry_delay(task, &error)
                && let Some(claim) = queue::TaskClaim::of(task)
            {
                let past_deadline = execution.state != "PAUSED"
                    && crate::worker::deadline_would_be_exceeded(
                        locked.schedule_to_close_at,
                        queue::db_clock_now(conn).await?,
                        delay,
                    );
                if !past_deadline {
                    return Ok(
                        match queue::requeue_claimed_task_after_timeout(
                            conn,
                            &claim,
                            delay,
                            &error,
                            locked.crash_strikes,
                        )
                        .await?
                        {
                            queue::ClaimWrite::Applied => {
                                let started_attempt =
                                    task.started_at.filter(|_| locked.handler_started);
                                record_timed_out_claim(
                                    conn,
                                    task.id,
                                    task.attempt,
                                    started_attempt,
                                )
                                .await?;
                                outcome(true, started_attempt)
                            }
                            queue::ClaimWrite::LeaseLost => None,
                        },
                    );
                }
            }
            let timeout_event = WorkflowEvent::ActivityTimedOut {
                activity_id,
                timeout_type: reason.timeout_type(),
            };
            store::append_events_with_codecs(
                conn,
                exec_id,
                &[timeout_event],
                history.next_event_id,
                codecs,
            )
            .await?;
            // A schedule-to-close timeout ends the claim that holds the row
            // now, which can be later than the scanned one. Mark and record
            // that claim. The row lock holds until commit, so its owner sees
            // the loss only after the mark.
            if !locked.scanned_claim
                && let Some(started_at) = locked.current_started_claim
            {
                let current = crate::circuit_breaker::ClaimKey {
                    task_id: task.id,
                    attempt: locked.attempt,
                    started_at: Some(started_at),
                };
                *current_mark
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(
                    ProvisionalTimeoutMark::new(circuit_breakers, activity_name, current, metrics),
                );
            }
            queue::fail_task(conn, task.id, &error).await?;
            record_timed_out_claim(conn, task.id, locked.attempt, locked.current_started_claim)
                .await?;
            queue::wake_workflow_task(conn, exec_id).await?;
            Ok(outcome(false, locked.current_started_claim))
        }),
    ))
    .await;
    // No timeout after all: the guard rolls the mark back as it drops, and a
    // result held meanwhile counts now.
    let Some(enforced) = enforced? else {
        return Ok(());
    };
    // Circuit breaker (issues #369, #1809). A timeout against a protected
    // downstream is a retryable, downstream-style failure. The handler-result
    // path never sees it, because the worker may be gone. The confirm counts
    // it out of band, so a hanging downstream trips the breaker as an
    // explicit error does.
    //
    // Only an attempt whose handler started can say anything about the
    // downstream. A task that waited after its claim made no call, and
    // neither did a `PENDING` task that timed out in the queue. Counting
    // them would let a backlog open the circuit and turn overload into
    // failure (#1785). The confirm also fences a late result of this attempt.
    //
    // A schedule-to-close timeout can end a later claim than the scanned
    // one. The scanned mark then rolls back, and the mark on the later claim
    // counts its timeout here. An owner in this process waits for that
    // confirm. An owner elsewhere counts the timeout from its record.
    if enforced.scanned_claim {
        provisional.confirm(enforced.handler_started);
    } else {
        drop(provisional);
        if let Some(mut current) = current_mark
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            current.confirm(true);
        }
    }
    if enforced.retried {
        metrics.record_activity_retried(activity_name, &task.queue_name);
    }
    // The timed-out attempt is a failed attempt (issue #1809). Its handler
    // started, so it belongs in the success-rate denominator. A worker that
    // later reports this attempt finds its record and does not count it.
    //
    // The duration counts from the handler start, as on the worker path. The
    // wait between the claim and the handler start is local setup. The
    // database clock wrote the start, so the same clock measures the run. A
    // marker written without a start time falls back to the claim time.
    if let Some(started_at) = enforced.started_attempt {
        let (error_type, non_retryable, _) = crate::failure::parse_error_payload(&error);
        let duration_secs = enforced.handler_elapsed_secs.map_or_else(
            || {
                std::time::Duration::try_from(Timestamp::now() - started_at)
                    .unwrap_or_default()
                    .as_secs_f64()
            },
            |elapsed| elapsed.max(0.0),
        );
        metrics.record_activity_completed_with_error_type(
            activity_name,
            &task.queue_name,
            duration_secs,
            crate::telemetry::ActivityStatus::Failed,
            Some(&error_type),
        );
        metrics.record_activity_attempt(
            activity_name,
            &task.queue_name,
            crate::telemetry::ActivityStatus::Failed,
        );
        metrics.record_activity_failed(activity_name, "", &error_type, non_retryable);
    }

    Ok(())
}

/// Record the timed-out claim on its row (issue #1809). The worker that held
/// it can then tell this timeout from any other loss of its claim.
///
/// The caller passes `started_at` only for a claim whose handler started.
/// Any other timeout feeds no breaker, so its owner must not count it
/// either. A `PENDING` task holds no claim and records nothing.
async fn record_timed_out_claim(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    attempt: i32,
    started_at: Option<jiff::Timestamp>,
) -> HarvestResult<()> {
    match started_at {
        Some(started_at) => queue::record_timed_out_claim(conn, task_id, attempt, started_at).await,
        None => Ok(()),
    }
}

/// A provisional timeout mark on one claim (issue #1809).
///
/// [`confirm`](Self::confirm) settles it as a timeout. Any other exit,
/// including a dropped enforcement future, rolls it back. A held result then
/// counts as usual. Each settle records the breaker transition it causes.
pub(super) struct ProvisionalTimeoutMark<'a> {
    breakers: Option<&'a crate::circuit_breaker::CircuitBreakerRegistry>,
    activity_name: &'a str,
    claim: crate::circuit_breaker::ClaimKey,
    metrics: &'a (dyn MetricsRecorder + Send + Sync),
}

impl<'a> ProvisionalTimeoutMark<'a> {
    pub(super) fn new(
        breakers: Option<&'a crate::circuit_breaker::CircuitBreakerRegistry>,
        activity_name: &'a str,
        claim: crate::circuit_breaker::ClaimKey,
        metrics: &'a (dyn MetricsRecorder + Send + Sync),
    ) -> Self {
        if let Some(breakers) = breakers {
            breakers.mark_claim_timed_out(activity_name, claim);
        }
        Self {
            breakers,
            activity_name,
            claim,
            metrics,
        }
    }

    /// The enforcer timed the claim out. A timed-out probe re-opens the
    /// breaker here, which releases its slot. The trip is recorded only when
    /// the handler started, since `on_external_failure` skips a breaker that
    /// is already open. An unstarted probe made no downstream call, so its
    /// timeout is local congestion, not a failed probe.
    pub(super) fn confirm(&mut self, handler_started: bool) {
        if let Some(breakers) = self.breakers.take() {
            // Only a started handler counts against the downstream.
            let transition = breakers.confirm_claim_timed_out(
                self.activity_name,
                self.claim,
                handler_started,
                std::time::Instant::now(),
            );
            if handler_started {
                self.record(transition);
            }
        }
    }

    fn record(&self, transition: Option<crate::circuit_breaker::CircuitTransition>) {
        match transition {
            Some(crate::circuit_breaker::CircuitTransition::Tripped) => {
                self.metrics.record_circuit_tripped(self.activity_name);
            }
            Some(crate::circuit_breaker::CircuitTransition::Closed) => {
                self.metrics.record_circuit_closed(self.activity_name);
            }
            None => {}
        }
    }
}

impl Drop for ProvisionalTimeoutMark<'_> {
    fn drop(&mut self) {
        if let Some(breakers) = self.breakers.take() {
            let transition = breakers.unmark_claim_timed_out(
                self.activity_name,
                self.claim,
                std::time::Instant::now(),
            );
            self.record(transition);
        }
    }
}

/// Test seam for the activity timeout enforcer (issue #1809).
///
/// [`enforce_timeouts_once`] scans and enforces in one call, so a test cannot
/// hand it a stale scan snapshot. This enforces `reason` for `task` as the
/// scanner would.
///
/// # Errors
///
/// Returns the error of the enforcement transaction.
#[doc(hidden)]
pub async fn enforce_activity_timeout_for_test(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    reason: &TimeoutReason,
    circuit_breakers: Option<&crate::circuit_breaker::CircuitBreakerRegistry>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    let exec_uuid = task.workflow_exec_id.ok_or_else(|| {
        HarvestError::NotFound(format!("task queue item {} has no execution", task.id))
    })?;
    enforce_activity_timeout(
        conn,
        task,
        ExecutionId::from_uuid(exec_uuid),
        reason,
        circuit_breakers,
        &crate::telemetry::NoOpMetrics,
        codecs,
    )
    .await
}
